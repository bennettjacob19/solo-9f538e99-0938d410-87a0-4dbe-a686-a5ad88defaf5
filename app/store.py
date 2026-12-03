"""轮次状态与核心汇总逻辑（内存实现）。

语义（与既有口径完全一致）：
- 水位（watermark）：未结束的 rank 各自有一个"已越过"阈值（当前已上报的最小分），
  取所有未结束 rank 阈值的最大值。严格大于水位的分数即被所有未结束 rank 越过，视为到齐。
  已结束的 rank 不再设限；有 rank 尚未上报任何批次时没有任何分数到齐。
- 配对得分（pair score）：对到齐的每个分数段 s，
  得分 = P_s * (分数严格低于 s 的到齐负例数) + 0.5 * P_s * N_s。
  同分对（无论跨卡还是同卡）都得半分；各段求和即全量配对总得分。
- 收齐（complete）：所有 rank 都报了末批。此时全量配对平均得分即 ROC AUC；
  缺正例或缺负例时给出无法计算的说明。

实现要点（本次优化）：
- 每轮一把锁，轮次之间互不阻塞；轮次表由独立的 meta 锁保护。
- 每次上报/换发在锁内只维护本卡分段与累计计数，并发布一个**不可变快照视图**
  RoundView：视图只包含按当前水位截取的"已到齐"分段（各卡的高分前缀），
  不含任何未到齐分数。慢卡下探产生的大量低分只留在该卡自己的 segments 里，
  水位不降就永不进入视图，查询既不逐条扫描也不复制它们。
- 查询无锁读取当前视图指针：同一回包的水位、各卡进度、到齐分段与配对输入
  全部来自同一个不可变对象（同一时点）；配对计算在锁外进行，期间同轮的
  上报/换发以及其他轮次的操作都不会被阻塞。
- 各卡 reported_pos/reported_neg 为累计计数，始终包含全部已接收样本
  （含未到齐的低分）；换发撤下旧尝试时一并清零。
"""
from __future__ import annotations

import threading
import uuid
from dataclasses import dataclass, field


class RoundError(Exception):
    """业务规则冲突，由上层映射为 HTTP 响应。"""

    def __init__(self, status_code: int, detail: str) -> None:
        super().__init__(detail)
        self.status_code = status_code
        self.detail = detail


@dataclass
class RankState:
    rank: int
    attempt: int = 1
    done: bool = False
    min_score: float | None = None  # 当前 attempt 已上报的最小分数
    # 当前 attempt 的分段：score -> [pos, neg]；未到齐低分也只存放在这里
    segments: dict[float, list[int]] = field(default_factory=dict)
    # segments 的分数键，按降序维护。上报只允许降序/同分续报，新分数严格更小，
    # 因此新键只会追加到末尾，截取到齐前缀时无需排序。
    scores_desc: list[float] = field(default_factory=list)
    # 当前 attempt 累计已接收样本数（含未到齐低分），换发时清零
    reported_pos: int = 0
    reported_neg: int = 0


@dataclass(frozen=True)
class RankView:
    """某张卡在某一时点的进度（不可变）。"""

    rank: int
    attempt: int
    done: bool
    min_score: float | None
    reported_pos: int
    reported_neg: int


@dataclass(frozen=True)
class RoundView:
    """一轮在某一时点的不可变快照：查询回包的全部输入都取自它。

    arrived 只含已到齐分段（各卡高分前缀合并后的结果），值为不可变元组。
    """

    round_id: str
    num_ranks: int
    complete: bool
    watermark: float | None
    ranks: tuple[RankView, ...]
    arrived: dict[float, tuple[int, int]]


@dataclass
class RoundState:
    round_id: str
    num_ranks: int
    ranks: list[RankState]
    lock: threading.Lock
    view: RoundView

    @property
    def complete(self) -> bool:
        return all(r.done for r in self.ranks)


class Store:
    """进程内轮次存储。

    - 轮次表（创建/查找）走 meta 锁，临界区只做字典操作。
    - 每轮数据走该轮自己的锁，不同轮次的上报/换发/快照发布互不阻塞。
    - 查询不持锁：读取当前不可变 RoundView 指针后在锁外计算配对。
    """

    def __init__(self) -> None:
        self._meta_lock = threading.Lock()
        self._rounds: dict[str, RoundState] = {}

    # ---- 轮次管理 ----

    def create_round(self, num_ranks: int) -> dict:
        round_id = uuid.uuid4().hex[:12]
        ranks = [RankState(rank=i) for i in range(num_ranks)]
        with self._meta_lock:
            rnd = RoundState(
                round_id=round_id,
                num_ranks=num_ranks,
                ranks=ranks,
                lock=threading.Lock(),
                view=self._build_view(round_id, num_ranks, ranks),
            )
            self._rounds[round_id] = rnd
        return {
            "round_id": round_id,
            "num_ranks": num_ranks,
            "attempts": {str(i): 1 for i in range(num_ranks)},
        }

    def list_rounds(self) -> list[dict]:
        with self._meta_lock:
            rounds = list(self._rounds.values())
        # 视图不可变，直接无锁读取即可；不与任何轮次锁嵌套，避免死锁
        return [
            {"round_id": r.round_id, "num_ranks": r.num_ranks, "complete": r.view.complete}
            for r in rounds
        ]

    # ---- 批次上报 ----

    def ingest(self, round_id: str, rank: int, attempt: int, entries, done: bool) -> dict:
        rnd = self._get_round(round_id)
        with rnd.lock:
            rs = self._get_rank(rnd, rank)
            if attempt != rs.attempt:
                raise RoundError(
                    409,
                    f"rank {rank} 当前 attempt={rs.attempt}，拒收 attempt={attempt} 的迟到批次",
                )
            if rs.done:
                raise RoundError(409, f"rank {rank} 已标记末批结束；如需重跑请先换发 attempt")
            scores = [e.score for e in entries]
            for a, b in zip(scores, scores[1:]):
                if a < b:
                    raise RoundError(400, f"批内分数必须降序排列：{a} 之后出现 {b}")
            if scores and rs.min_score is not None and scores[0] > rs.min_score:
                raise RoundError(
                    400,
                    f"本批最高分 {scores[0]} 高于上批最小分 {rs.min_score}：只允许同分跨批，不允许回升",
                )
            for e in entries:
                seg = rs.segments.get(e.score)
                if seg is None:
                    # 降序约束保证新分数严格小于已有全部分数，直接追加到降序表末尾
                    rs.segments[e.score] = [e.pos, e.neg]
                    rs.scores_desc.append(e.score)
                else:
                    seg[0] += e.pos
                    seg[1] += e.neg
                rs.reported_pos += e.pos
                rs.reported_neg += e.neg
            if scores:
                rs.min_score = scores[-1]
            if done:
                rs.done = True
            # 锁内发布新视图：只截取到齐前缀，慢卡未到齐低分不参与、不复制
            rnd.view = self._build_view(rnd.round_id, rnd.num_ranks, rnd.ranks)
            return {
                "round_id": round_id,
                "rank": rank,
                "attempt": attempt,
                "accepted_entries": len(entries),
                "done": rs.done,
                "min_score": rs.min_score,
                "round_complete": rnd.complete,
            }

    # ---- 换发 attempt ----

    def reissue(self, round_id: str, rank: int) -> dict:
        rnd = self._get_round(round_id)
        with rnd.lock:
            if rnd.complete:
                raise RoundError(409, "本轮已收齐，不能再换发 attempt")
            rs = self._get_rank(rnd, rank)
            rs.attempt += 1
            rs.done = False
            rs.min_score = None
            rs.segments = {}
            rs.scores_desc = []
            rs.reported_pos = 0
            rs.reported_neg = 0
            # 重新发布视图：该卡旧尝试贡献整体撤下，其他卡已报数据原样保留
            rnd.view = self._build_view(rnd.round_id, rnd.num_ranks, rnd.ranks)
            return {
                "round_id": round_id,
                "rank": rank,
                "attempt": rs.attempt,
                "note": "旧批次已撤下，其他 rank 无需重报；旧 attempt 的迟到批次将被拒收",
            }

    # ---- 汇总查询 ----

    def summary(self, round_id: str) -> dict:
        rnd = self._get_round(round_id)
        # 无锁读取不可变视图指针：水位、各卡进度、到齐分段严格来自同一时点；
        # 随后的合并/配对计算在锁外进行，不阻塞同轮上报换发，也不阻塞其他轮次。
        view = rnd.view
        return build_summary(view)

    # ---- 内部 ----

    def _get_round(self, round_id: str) -> RoundState:
        with self._meta_lock:
            rnd = self._rounds.get(round_id)
        if rnd is None:
            raise RoundError(404, f"round {round_id} 不存在")
        return rnd

    @staticmethod
    def _get_rank(rnd: RoundState, rank: int) -> RankState:
        if not 0 <= rank < rnd.num_ranks:
            raise RoundError(404, f"rank {rank} 超出范围 [0, {rnd.num_ranks})")
        return rnd.ranks[rank]

    @staticmethod
    def _arrived_cutoff(scores_desc: list[float], watermark: float) -> int:
        """降序分数表中，返回首个 <= watermark 的位置；其左侧即严格大于水位的到齐前缀。"""
        lo, hi = 0, len(scores_desc)
        while lo < hi:
            mid = (lo + hi) // 2
            if scores_desc[mid] > watermark:
                lo = mid + 1
            else:
                hi = mid
        return lo

    @classmethod
    def _build_view(cls, round_id: str, num_ranks: int, ranks: list[RankState]) -> RoundView:
        """在轮次锁内构造不可变视图。

        只遍历/复制各卡的到齐高分前缀；未到齐低分既不扫描计数也不复制。
        """
        complete = all(r.done for r in ranks)

        # 水位：所有未结束 rank 的"已越过"阈值的最大值；严格大于水位即全员越过、到齐
        watermark: float | None = None
        if not complete:
            thresholds = []
            silent = False
            for r in ranks:
                if r.done:
                    continue
                if r.min_score is None:
                    silent = True  # 有 rank 尚未上报任何批次
                else:
                    thresholds.append(r.min_score)
            if not silent and thresholds:
                watermark = max(thresholds)

        # 合并各卡"已到齐"分段（未收齐时只取高分前缀，收齐时全量）
        merged: dict[float, list[int]] = {}
        for r in ranks:
            if complete:
                prefix = r.scores_desc
            elif watermark is None:
                prefix = ()
            else:
                prefix = r.scores_desc[: cls._arrived_cutoff(r.scores_desc, watermark)]
            for s in prefix:
                p, n = r.segments[s]
                m = merged.get(s)
                if m is None:
                    merged[s] = [p, n]
                else:
                    m[0] += p
                    m[1] += n

        return RoundView(
            round_id=round_id,
            num_ranks=num_ranks,
            complete=complete,
            watermark=watermark,
            ranks=tuple(
                RankView(
                    rank=r.rank,
                    attempt=r.attempt,
                    done=r.done,
                    min_score=r.min_score,
                    reported_pos=r.reported_pos,
                    reported_neg=r.reported_neg,
                )
                for r in ranks
            ),
            arrived={s: (v[0], v[1]) for s, v in merged.items()},
        )


def build_summary(view: RoundView) -> dict:
    """由不可变视图计算汇总响应（纯函数，无锁、无副作用）。

    配对口径不变：段 s = P_s * (更低分负例数) + 0.5 * P_s * N_s（同分对均半分）。
    低分段新到齐时，本函数在当前视图上重算全部到齐段，高分段配对得分自然把
    新到齐负例计入。
    """
    arrived = view.arrived

    # 升序遍历累计更低分负例，再倒序输出（高分段在前），与历史响应顺序一致
    segments = []
    cum_neg = 0
    for s in sorted(arrived):
        p, n = arrived[s]
        segments.append({"score": s, "pos": p, "neg": n, "pair_score": p * cum_neg + 0.5 * p * n})
        cum_neg += n
    segments.sort(key=lambda row: -row["score"])

    pos_total = sum(row["pos"] for row in segments)
    neg_total = sum(row["neg"] for row in segments)
    pair_score_total = sum(row["pair_score"] for row in segments)
    pair_count = pos_total * neg_total
    mean_pair_score = pair_score_total / pair_count if pair_count else None

    auc = None
    auc_note = None
    if view.complete:
        if pos_total == 0 and neg_total == 0:
            auc_note = "无法计算：全量数据缺少正例和负例"
        elif pos_total == 0:
            auc_note = "无法计算：全量数据缺少正例"
        elif neg_total == 0:
            auc_note = "无法计算：全量数据缺少负例"
        else:
            auc = mean_pair_score

    return {
        "round_id": view.round_id,
        "num_ranks": view.num_ranks,
        "complete": view.complete,
        "watermark": view.watermark,
        "arrived": {
            "segments": segments,
            "pos_total": pos_total,
            "neg_total": neg_total,
            "pair_count": pair_count,
            "pair_score_total": pair_score_total,
            "mean_pair_score": mean_pair_score,
        },
        "auc": auc,
        "auc_note": auc_note,
        "ranks": [
            {
                "rank": rv.rank,
                "attempt": rv.attempt,
                "done": rv.done,
                "min_score": rv.min_score,
                "reported_pos": rv.reported_pos,
                "reported_neg": rv.reported_neg,
            }
            for rv in view.ranks
        ],
    }
