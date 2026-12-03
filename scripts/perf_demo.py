"""本次优化的实跑核验：慢卡积压查询性能 + 查询途中换发 + 同轮次不互相阻塞。

用法：先启动服务（uvicorn app.main:app --port 8000 或 docker compose up），再执行
    python scripts/perf_demo.py [base_url]
"""
from __future__ import annotations

import json
import sys
import threading
import time

import httpx

BASE = sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:8000"
C = httpx.Client(base_url=BASE, timeout=60)


def e(score, pos, neg):
    return {"score": score, "pos": pos, "neg": neg}


def post_batch(rid, rank, attempt, entries, done=False):
    r = C.post(
        f"/rounds/{rid}/batches",
        json={"rank": rank, "attempt": attempt, "entries": entries, "done": done},
    )
    r.raise_for_status()
    return r.json()


def summary(rid):
    r = C.get(f"/rounds/{rid}/summary")
    r.raise_for_status()
    return r.json()


def open_round(num_ranks):
    return C.post("/rounds", json={"num_ranks": num_ranks}).json()["round_id"]


print("########## 场景 1：慢卡迟迟不降水位，快卡海量低分积压 ##########")
rid = open_round(2)

# 快卡 rank0 一次报 20000 个分段（4 万正 / 6 万负），分数从 0.99 一路下探
t0 = time.perf_counter()
fast = [e(0.99 - 0.00004 * i, 2, 3) for i in range(20000)]
post_batch(rid, 0, 1, fast)
print(f"快卡 20000 段上报完成，耗时 {time.perf_counter() - t0:.3f}s")

# 慢卡 rank1 只越过 0.95002 → 水位被顶在高位，快卡近 1.9 万低分全部未到齐
post_batch(rid, 1, 1, [e(0.95002, 5, 7)])

latencies = []
for _ in range(20):
    t0 = time.perf_counter()
    s = summary(rid)
    latencies.append(time.perf_counter() - t0)
print(
    f"连续 20 次 summary：平均 {sum(latencies) / len(latencies) * 1000:.2f}ms，"
    f"最大 {max(latencies) * 1000:.2f}ms"
)
print(
    f"  watermark={s['watermark']}，到齐分段数={len(s['arrived']['segments'])}"
    f"（快卡共 20000 段，未到齐低分不进回包、不被复制）"
)
ranks = {r["rank"]: r for r in s["ranks"]}
print(
    f"  各卡已接收计数仍含全部低分：rank0 reported=({ranks[0]['reported_pos']},"
    f"{ranks[0]['reported_neg']})，rank1 reported=({ranks[1]['reported_pos']},"
    f"{ranks[1]['reported_neg']})"
)
assert len(s["arrived"]["segments"]) == 1000
assert all(x["score"] > s["watermark"] for x in s["arrived"]["segments"])
assert (ranks[0]["reported_pos"], ranks[0]["reported_neg"]) == (40000, 60000)

# 慢卡下探 → 水位下降，到齐前缀扩大；查询耗时只随到齐量增长
post_batch(rid, 1, 1, [e(0.50003, 1, 1)])
t0 = time.perf_counter()
s2 = summary(rid)
dt = (time.perf_counter() - t0) * 1000
print(f"慢卡下探到 0.50003 后：到齐分段数={len(s2['arrived']['segments'])}，单次查询 {dt:.2f}ms")
assert len(s2["arrived"]["segments"]) == 12251

print("\n########## 场景 2：查询途中换发，同轮回包始终自洽 ##########")
rid2 = open_round(2)
post_batch(rid2, 0, 1, [e(0.9, 2, 1), e(0.6, 1, 1)], done=True)
post_batch(rid2, 1, 1, [e(0.8, 3, 2), e(0.5, 1, 1)])

errors = []
stop = threading.Event()


def reader():
    while not stop.is_set():
        try:
            r = C.get(f"/rounds/{rid2}/summary")
            assert r.status_code == 200
            body = r.json()
            segs = body["arrived"]["segments"]
            assert sum(x["pos"] for x in segs) == body["arrived"]["pos_total"]
            assert sum(x["neg"] for x in segs) == body["arrived"]["neg_total"]
            if body["watermark"] is not None:
                assert all(x["score"] > body["watermark"] for x in segs)
        except Exception as exc:  # noqa: BLE001
            errors.append(exc)


threads = [threading.Thread(target=reader) for _ in range(3)]
for t in threads:
    t.start()

for new_attempt in (2, 3):
    rr = C.post(f"/rounds/{rid2}/ranks/1/reissue")
    assert rr.status_code == 200, rr.text
    late = post_batch  # 旧 attempt 迟到批次
    r = C.post(
        f"/rounds/{rid2}/batches",
        json={"rank": 1, "attempt": new_attempt - 1,
              "entries": [e(0.7, 1, 0)], "done": False},
    )
    assert r.status_code == 409, r.text
    if new_attempt == 2:
        post_batch(rid2, 1, 2, [e(0.8, 1, 1), e(0.5, 0, 1)])
    else:
        post_batch(rid2, 1, 3, [e(0.8, 2, 2), e(0.4, 1, 1)], done=True)

time.sleep(1.0)
stop.set()
for t in threads:
    t.join()
print(f"换发期间 3 个并发查询线程持续轮询，异常数={len(errors)}")
assert not errors

final = summary(rid2)
ranks = {r["rank"]: r for r in final["ranks"]}
print(
    f"收齐后：rank0 旧数据保留 attempt={ranks[0]['attempt']} "
    f"reported_pos={ranks[0]['reported_pos']}；"
    f"rank1 只留新尝试 attempt={ranks[1]['attempt']} "
    f"reported=({ranks[1]['reported_pos']},{ranks[1]['reported_neg']})"
)
# 最终数据：rank0 正[0.9,0.9,0.6] 负[0.9,0.6]；rank1(attempt3) 正[0.8,0.8,0.4] 负[0.8,0.8,0.4]
pos = [0.9, 0.9, 0.6, 0.8, 0.8, 0.4]
neg = [0.9, 0.6, 0.8, 0.8, 0.4]
expected = sum(
    1.0 if p > n else 0.5 if p == n else 0.0 for p in pos for n in neg
) / (len(pos) * len(neg))
print(f"  complete={final['complete']}，auc={final['auc']}（暴力对拍期望 {expected}）")
assert final["auc"] == expected

print("\n########## 场景 3：其他轮次在同轮查询/写入期间不受阻塞 ##########")
rid_a = open_round(1)
rid_b = open_round(1)
# A 轮灌入大批数据并反复查询，同时 B 轮正常完成报批
b_done = threading.Event()


def round_b():
    post_batch(rid_b, 0, 1, [e(0.7, 4, 2), e(0.3, 1, 3)], done=True)
    b_done.set()


tb = threading.Thread(target=round_b)
tb.start()
stream = [e(0.99 - 0.0001 * i, 1, 1) for i in range(10000)]  # 一条严格降序流
chunks = [stream[i:i + 2000] for i in range(0, len(stream), 2000)]
for chunk in chunks:
    post_batch(rid_a, 0, 1, chunk)
    summary(rid_a)
tb.join()
sb = summary(rid_b)
print(f"A 轮大批量上报/查询期间，B 轮照常收齐：complete={sb['complete']}，auc={sb['auc']}")
assert b_done.is_set() and sb["complete"]

print("\n全部核验通过。")
print(json.dumps({"final_summary_rid2": final["complete"], "auc": final["auc"]}, ensure_ascii=False))
