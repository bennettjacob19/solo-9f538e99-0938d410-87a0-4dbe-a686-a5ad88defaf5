# 验证集 ROC AUC 汇总服务

质检模型分卡发版前的验证集 ROC AUC 汇总接口。各 rank 按分数降序分批上报
`(分数, 正例数, 负例数)`，服务维护"到齐水位"，查询返回已到齐高分段、段内正负例数
与配对得分；全部 rank 末批结束后，以全量配对平均得分输出 AUC。

## 实现

### 结构

```
app/
  main.py     FastAPI 路由与异常映射
  schemas.py  请求体校验（Pydantic）
  store.py    轮次状态、水位/配对得分核心逻辑（内存实现，每轮独立锁 + 不可变视图）
tests/test_auc.py   端到端测试（TestClient，含慢卡积压/查询途中换发/新到齐负例重算）
scripts/demo.py     实跑演示脚本（同分跨批 / 中途重跑 / 缺负例）
scripts/perf_demo.py 性能与并发核验脚本（慢卡积压 / 查询途中换发 / 轮次间不阻塞）
Dockerfile, docker-compose.yml
```

### 查询性能与并发模型（`GET /rounds/{id}/summary` 优化）

问题背景：慢卡迟迟不把水位降下来时，快卡已上报的大量低分都是"未到齐"数据。
旧实现每次查询都在全局锁内深拷贝**所有卡的全部分段**（含海量未到齐低分），
合并后才按水位过滤——慢卡积压越大，查询越慢，且全局锁会阻塞同轮及其他轮次的
报批与换发。

现在的实现：

- **锁按轮次拆分**：轮次表由 meta 锁保护（只做字典读写），每轮一把独立锁。
  不同轮次的上报/换发/查询互不阻塞；同轮写入的临界区只更新本卡状态并发布视图。
- **不可变视图 `RoundView`**：每次上报/换发在轮次锁内重建一个不可变快照，
  视图只包含按当前水位截取的**到齐高分前缀**（各卡 `scores_desc` 降序表二分
  截取），未到齐低分只留在该卡自己的 `segments` 里，**查询既不逐条扫描也不复制**。
- **查询无锁**：`summary` 只读取当前视图指针，配对计算在锁外进行。同一回包的
  水位、各卡进度、到齐分段与配对输入全部来自同一个不可变对象，严格同一时点；
  查询计算期间同轮的报批/换发以及其他轮次的操作都能继续进行。
- **各卡已接收计数**：`reported_pos/reported_neg` 在上报时增量累计，包含全部
  已接收样本（含未到齐低分）；换发撤下旧尝试时连同分段一起清零。
- **配对口径不变**：每次查询在当前视图上重算全部到齐段
  `P_s × 更低分负例数 + 0.5 × P_s × N_s`，低分段新到齐、负例增多时，
  高分段配对得分自然把新到齐负例计入。
- **换发语义不变**：撤下该卡旧尝试的全部贡献（分段、计数、视图），其他卡已报
  数据继续有效；旧 attempt 的迟到批次仍返回 409。

### 规则与语义

- **开一轮**：`POST /rounds` 填 `num_ranks`，返回 `round_id`；各 rank 初始 `attempt=1`。
- **分批上报**：`POST /rounds/{rid}/batches`，体为 `{rank, attempt, entries:[{score,pos,neg}], done}`。
  - 批内分数必须降序；跨批只允许同分续报，不允许回升（违反 → 400）。
  - `pos/neg` 均 ≥ 0 且不同时为 0（违反 → 422）。
  - `done=true` 为末批标记；结束后该 rank 再报 → 409。
- **到齐水位**：未结束的 rank 以"当前已上报的最小分"为已越过阈值，水位 = 所有未结束
  rank 阈值的最大值。**严格大于水位的分数即被所有未结束 rank 越过，记为到齐**；
  有 rank 尚未上报任何批次时无到齐分数（响应中 `watermark=null`）；全部末批结束
  （`complete=true`）后全量到齐。
- **配对得分**：对到齐的每个分数段 s（各 rank 同分已合并），
  `pair_score = P_s × (分数严格低于 s 的到齐负例数) + 0.5 × P_s × N_s`。
  同分对无论跨卡还是同卡都得半分；各段求和 = 全量配对总得分，
  `mean_pair_score = 总得分 / (正例总数 × 负例总数)`。
- **AUC**：收齐后 `auc = 全量配对平均得分`；缺正例、缺负例或两者皆缺时 `auc=null`，
  `auc_note` 说明"无法计算：…"。
- **中途重跑**：收齐前 `POST /rounds/{rid}/ranks/{rank}/reissue` 换发 attempt（自增），
  该 rank 旧批次全部撤下，其他 rank 数据保留、无需重报；旧 attempt 的迟到批次 → 409。
  已收齐的轮次拒绝换发（409）。
- **一致性**：轮次表走 meta 锁、每轮数据走各自的轮次锁；写入在锁内发布不可变
  视图，查询无锁读取同一视图后在锁外计算，回包内各字段严格来自同一时点。

### 接口一览

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| POST | `/rounds` | 开一轮（填 rank 数） |
| GET | `/rounds` | 列出轮次 |
| POST | `/rounds/{rid}/batches` | 上报一个批次（降序，末批 `done=true`） |
| POST | `/rounds/{rid}/ranks/{rank}/reissue` | 换发 attempt 并撤下旧批 |
| GET | `/rounds/{rid}/summary` | 到齐分段、配对得分、AUC |
| GET | `/docs` | Swagger UI 交互演示 |

### 查询响应要点

```json
{
  "complete": false,
  "watermark": 0.7,                  // 严格大于它才到齐；null=已收齐或有 rank 未上报
  "arrived": {
    "segments": [{"score": 0.9, "pos": 1, "neg": 0, "pair_score": 2.0}],
    "pos_total": 6, "neg_total": 3,
    "pair_count": 18, "pair_score_total": 6.5,
    "mean_pair_score": 0.3611        // 到齐部分的平均配对得分
  },
  "auc": null, "auc_note": null,     // 收齐后给出；缺正/负例时说明无法计算
  "ranks": [{"rank": 0, "attempt": 1, "done": false, "min_score": 0.7,
             "reported_pos": 4, "reported_neg": 2}]
}
```

## 运行

```bash
# Docker Compose（推荐）
docker compose up --build
# 打开 http://127.0.0.1:8000/docs 交互演示

# 本地开发
pip install -r requirements-dev.txt
uvicorn app.main:app --port 8000
pytest -q                      # 测试
python scripts/demo.py         # 实跑演示（需服务已启动）
```

## 实测

交付前在 Python 3.11 环境实际执行（本沙箱无 docker 守护进程，
Compose 未实跑，见"待补项"；依赖通过隔离的用户态 pip 安装，未改动系统环境）：

- `pytest -q`：**13 passed**。在原有 10 个用例（水位推进、段配对精确值、中途重跑、
  迟到拒收、校验、无法计算、随机对拍、并发冒烟、`/docs`）之外新增 3 个：
  - `test_slow_rank_backlog_skips_not_arrived_scan_and_copy`：快卡积压 20000 段
    （4 万正/6 万负）、慢卡把水位顶在 0.95002，回包只含 1000 个到齐高分段，
    未到齐低分不出现；`reported_*` 仍含全部已接收样本；慢卡下探后到齐前缀扩大；
    收齐 AUC 与排序法 Mann-Whitney 对拍一致。
  - `test_reissue_during_concurrent_queries`：3 个查询线程持续轮询期间两次换发、
    旧 attempt 迟到批次 409，全程无异常且每个回包自洽；最终仅保留新尝试贡献、
    他卡数据有效，AUC 与暴力对拍一致。
  - `test_newly_arrived_low_negatives_recompute_high_pair_scores`：低分段带 5 个
    负例新到齐后，高分段 0.9 的 `pair_score` 由 0 重算为 10.0。
- **新旧实现同进程基准对拍**（相同 20000 段积压数据，各 20 次查询取均值）：
  旧实现平均 **13.39ms**（每次深拷贝全量分段再过滤），新实现平均 **0.45ms**，
  **约 30 倍**提速；两者回包字段、计数、`pair_score_total`、`ranks` 完全一致。
  另对 5 轮随机完整轮次（2~5 卡、含中途换发）交叉对拍，AUC 差异 < 1e-12。
- `uvicorn` 实跑 + `python scripts/demo.py`：场景 A/B/C 全部通过，AUC
  0.68367…/0.6875/缺负例说明，与历史结果一致。
- `python scripts/perf_demo.py`（实跑核验）：
  - 慢卡积压：快卡 20000 段上报 0.15s；连续 20 次 summary 平均 **5.8ms**、
    最大 7.1ms（HTTP 全链路，含序列化）；慢卡下探后到齐 12251 段、单次 27.7ms，
    耗时只随到齐量增长，与未到齐积压量无关。
  - 查询途中换发：3 个并发查询线程轮询期间完成两次换发与重报，异常数 0，
    旧 attempt 批次 409；收齐后他卡旧数据保留、换发卡只留 attempt=3 贡献，
    AUC=0.5667 与暴力对拍一致。
  - 轮次间不阻塞：A 轮大批量上报/查询期间，B 轮在独立线程照常收齐（AUC=0.7）。
  - `GET /docs` 与 `GET /openapi.json` 均返回 200。

## 待补项

- **Docker Compose 未在本环境实跑**：沙箱无 docker 守护进程/CLI。`Dockerfile` 与
  `docker-compose.yml` 未改动，为标准 `pip install + uvicorn` 启动，与已验证的
  本地启动命令一致；请在有 docker 的机器上 `docker compose up --build` 后打开
  http://127.0.0.1:8000/docs 复核，并可跑 `python scripts/perf_demo.py`。
- **同轮锁内建视图的成本**：每次上报/换发会在轮次锁内重建到齐视图，复杂度与
  "当前到齐分段总数"成正比（未到齐低分不计入）。到齐分段本身极多时，可进一步
  改为结构共享（只增量更新受影响分段）或视图缓存。
- **持久化**：状态在内存中，进程重启即丢失。生产需落盘（如 Redis/Postgres）或
  定期快照恢复。
- **幂等去重**：网络重试导致的同批重复上报目前会重复计数（靠降序校验只能挡住
  乱序）。可加客户端批次号做去重。
- **鉴权与限流**：接口无认证，仅限内网/流水线内使用；对外需加鉴权。
- **规模**：分段按分数值聚合，内存随"不同分数个数"增长；超高基数（如每样本一个
  唯一分数）场景需评估分桶或外部存储。
- **多实例**：单进程内存态，不能水平扩展；如需多副本需共享存储或一致性哈希路由。
