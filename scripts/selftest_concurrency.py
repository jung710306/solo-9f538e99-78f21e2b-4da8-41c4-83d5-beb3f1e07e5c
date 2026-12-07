#!/usr/bin/env python3
"""共享读闸门并发争用自测脚本（仅依赖 Python 标准库）。

对运行中的 FastAPI 服务实测三类需求场景：
  1. 并发争用：多笔 /api/query 同时跑，明细读取共用一个进程级上限，
     /health 与回包 concurrency 可见 active/max_active_seen 不超过上限；
  2. 等位改判：维表迟到时预读排队，分片到达后入选 -> 晋升 confirmed、
     排除 -> 撤单（withdrawn_reads，均不扣额度）；
  3. 读失败后名额复用：未入选坏文件预读失败，名额立刻释放，查询仍成功，
     闸门 total_acquired 持续增长且无残留 active/waiting。

用法：python3 scripts/selftest_concurrency.py [BASE_URL]
"""
from __future__ import annotations

import json
import sys
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor


def call(base: str, method: str, path: str, payload: dict | None = None) -> tuple[int, dict]:
    data = None
    headers = {"Accept": "application/json"}
    if payload is not None:
        data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(base + path, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=60) as resp:
            raw = resp.read().decode("utf-8")
            return resp.status, json.loads(raw) if raw else {}
    except urllib.error.HTTPError as exc:
        return exc.code, json.loads(exc.read().decode("utf-8"))


def wait_health(base: str) -> dict:
    for _ in range(60):
        try:
            st, body = call(base, "GET", "/health")
            if st == 200 and body.get("status") == "ok":
                return body
        except Exception:
            pass
        time.sleep(0.5)
    raise RuntimeError("服务未就绪")


def check(name: str, ok: bool, detail: str) -> None:
    print(f"[{'PASS' if ok else 'FAIL'}] {name}: {detail}")
    if not ok:
        raise SystemExit(f"自测失败：{name}")


def main(base: str) -> int:
    health = wait_health(base)
    limit = health["detail_read_limiter"]["max_concurrency"]
    print(f"[info] 服务就绪，明细读取并发上限 = {limit}")

    # ------------------------------------------------ 场景 1：并发争用
    call(base, "POST", "/control/reset")
    call(base, "PUT", "/control/read-concurrency", {"max_concurrency": 1})
    call(base, "PUT", "/control/default-detail-delay", {"delay_ms": 120})

    t0 = time.perf_counter()
    with ThreadPoolExecutor(max_workers=3) as pool:
        futures = [
            pool.submit(call, base, "POST", "/api/query",
                        {"region": region, "preload_quota": 0})
            for region in ("华东", "华北", "华南")
        ]
        results = [f.result() for f in futures]
    wall_ms = (time.perf_counter() - t0) * 1000
    bodies = [b for _, b in results]
    assert all(st == 200 for st, _ in results), results

    total_reads = sum(len(b["detail_reads"]) for b in bodies)  # 4+2+2 = 8
    observed_peak = max(b["concurrency"]["max_active_seen"] for b in bodies)
    check("并发查询全部成功且共发起 8 次读取",
          total_reads == 8, f"total_reads={total_reads}, wall={wall_ms:.0f}ms")
    check("观测峰值并发从未超过上限 1", observed_peak == 1,
          f"max_active_seen={observed_peak}")
    check("串行争用产生真实排队时间",
          min(d["queue_wait_ms"] for b in bodies for d in b["detail_reads"]) >= 0
          and max(d["queue_wait_ms"] for b in bodies for d in b["detail_reads"]) > 50,
          "max_queue_wait_ms="
          f"{max(d['queue_wait_ms'] for b in bodies for d in b['detail_reads']):.1f}")
    check("墙钟时间体现串行化（>= 8 次读取 * 120ms 的一半）",
          wall_ms >= 8 * 120 * 0.5, f"wall={wall_ms:.0f}ms")

    # ------------------------------------------------ 场景 2：等位改判
    call(base, "POST", "/control/reset")
    call(base, "PUT", "/control/read-concurrency", {"max_concurrency": 1})
    # shard1 先到：S008（华东）预读排队 -> 晋升 confirmed；S002/S006（华北）-> 撤单。
    call(base, "PUT", "/control/shards/0", {"delay_ms": 900})
    call(base, "PUT", "/control/shards/1", {"delay_ms": 120})
    call(base, "PUT", "/control/default-detail-delay", {"delay_ms": 150})

    st, body = call(base, "POST", "/api/query",
                    {"region": "华东", "preload_quota": 8})
    assert st == 200, body
    wd = {w["store_id"]: w for w in body["withdrawn_reads"]}
    check("S008 预读排队期间入选 -> 晋升 confirmed",
          "S008" in wd and wd["S008"]["final_state"] == "promoted_confirmed"
          and wd["S008"]["quota_charged"] is False,
          f"withdrawn={body['withdrawn_reads']}")
    s008 = next(d for d in body["detail_reads"] if d["store_id"] == "S008")
    check("晋升后沿用同一次读取且不扣预读额度",
          s008["phase"] == "confirmed" and s008["quota_charged"] is False
          and s008["queue_wait_ms"] > 0,
          f"s008={s008}")
    check("S002/S006 排队期间排除 -> 撤单且无读取记录、不扣额度",
          all(sid in wd and wd[sid]["final_state"] == "withdrawn_rejected"
              and wd[sid]["quota_charged"] is False for sid in ("S002", "S006"))
          and all(d["store_id"] not in ("S002", "S006")
                  for d in body["detail_reads"]),
          f"withdrawn_ids={sorted(wd)}")
    check("汇总金额不受改判影响",
          body["selected_count"] == 4 and body["total_sales_amount"] > 0,
          f"selected={body['selected_count']}, total={body['total_sales_amount']}")

    # ------------------------------------------------ 场景 3：失败后名额复用
    call(base, "POST", "/control/reset")
    call(base, "PUT", "/control/read-concurrency", {"max_concurrency": 1})
    # 维表迟到，保证 8 家店都先进入预读队列，S007 才会真正读到坏文件。
    call(base, "PUT", "/control/shards/0", {"delay_ms": 700})
    call(base, "PUT", "/control/shards/1", {"delay_ms": 700})
    call(base, "PUT", "/control/default-detail-delay", {"delay_ms": 80})
    call(base, "PUT", "/control/details/S007", {"fail": True})
    before = call(base, "GET", "/control/read-concurrency")[1]["detail_read_limiter"]

    st, body = call(base, "POST", "/api/query",
                    {"region": "华东", "preload_quota": 8})
    check("未入选坏文件失败但查询成功", st == 200, f"http={st}")
    s007 = next(d for d in body["detail_reads"] if d["store_id"] == "S007")
    check("失败预读照扣额度且审计为失败",
          s007["ok"] is False and s007["quota_charged"] is True,
          f"s007={s007}")
    after = call(base, "GET", "/control/read-concurrency")[1]["detail_read_limiter"]
    check("失败读取释放名额：闸门 active/waiting 归零且累计放行继续增长",
          after["active"] == 0 and after["waiting"] == 0
          and after["total_acquired"] > before["total_acquired"],
          f"before={before['total_acquired']}, after={after}")

    # 入选店失败 -> 502，且名额同样归还，后续查询不受影响。
    call(base, "POST", "/control/reset")
    call(base, "PUT", "/control/details/S003", {"fail": True})
    st, body = call(base, "POST", "/api/query",
                    {"region": "华东", "preload_quota": 0})
    check("入选店 S003 失败 -> 502", st == 502 and "S003" in body["failed_targets"],
          f"http={st}, targets={body.get('failed_targets')}")
    snap = call(base, "GET", "/control/read-concurrency")[1]["detail_read_limiter"]
    check("502 后名额无泄漏", snap["active"] == 0 and snap["waiting"] == 0,
          f"snapshot={snap}")
    call(base, "POST", "/control/reset")
    st, body = call(base, "POST", "/api/query",
                    {"region": "华北", "preload_quota": 0})
    check("名额复用后后续查询正常", st == 200
          and [s["store_id"] for s in body["stores"]] == ["S002", "S006"],
          f"http={st}")

    call(base, "POST", "/control/reset")
    print("\n全部并发自测通过 ✅")
    return 0


if __name__ == "__main__":
    base_url = sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:8000"
    raise SystemExit(main(base_url.rstrip("/")))
