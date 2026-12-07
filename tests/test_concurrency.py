"""端到端：共享读闸门下的并发争用、等位改判（晋升/撤单）与失败后名额复用。

直接驱动 QueryOrchestrator（asyncio 原生并发），每用例使用独立闸门，
避免与进程单例的累计计数互相干扰。
"""
from __future__ import annotations

import asyncio

import pytest

from app.faults import FaultRegistry
from app.limiter import DetailReadLimiter
from app.orchestrator import (
    PROMOTED_CONFIRMED,
    WITHDRAWN_REJECTED,
    QueryFailed,
    QueryOrchestrator,
)

HUADONG = ["S001", "S003", "S005", "S008"]
ALL_STORES = [f"S00{i}" for i in range(1, 9)]


@pytest.fixture()
def registry() -> FaultRegistry:
    reg = FaultRegistry()
    yield reg
    reg.reset()


async def _run(region: str, quota: int, registry: FaultRegistry,
               limiter: DetailReadLimiter) -> dict:
    orch = QueryOrchestrator(region=region, quota=quota,
                             registry=registry, limiter=limiter)
    try:
        resp = await orch.run()
        return {"status": 200, "body": resp.model_dump()}
    except QueryFailed as failed:
        return {"status": 502, "body": failed.body.model_dump()}


def _reads_by_store(body: dict) -> dict[str, dict]:
    return {d["store_id"]: d for d in body["detail_reads"]}


# --------------------------------------------------------------- 1. 跨请求并发争用
@pytest.mark.asyncio
async def test_concurrent_queries_share_single_global_slot(registry: FaultRegistry) -> None:
    # 上限 1：每份明细读 80ms；两个查询各自要读 4 家入选店，共 8 次读取必须串行。
    registry.set_default_detail_delay(80)
    limiter = DetailReadLimiter(max_concurrency=1)

    t0 = asyncio.get_event_loop().time()
    r1, r2 = await asyncio.gather(
        _run("华东", 0, registry, limiter),
        _run("华北", 0, registry, limiter),
    )
    wall_ms = (asyncio.get_event_loop().time() - t0) * 1000

    assert r1["status"] == 200 and r2["status"] == 200
    assert [s["store_id"] for s in r1["body"]["stores"]] == HUADONG
    assert [s["store_id"] for s in r2["body"]["stores"]] == ["S002", "S006"]

    # 两个查询入选门店共 6 家且无重叠，每店读一次；6 次读取在同一闸门内串行
    # （每次 >=80ms）。维表加载与首批明细并行，墙钟下限按串行读取的一半以上把握。
    assert wall_ms >= 6 * 80 * 0.5
    snap = limiter.snapshot()
    assert snap["total_acquired"] == 6
    assert snap["max_active_seen"] == 1  # 从未同时出现两个读取

    # 后启动查询的读取必然在闸门处排队，排队时间为正且不占预读额度。
    for body in (r1["body"], r2["body"]):
        for read in body["detail_reads"]:
            assert read["phase"] == "confirmed"
            assert read["quota_charged"] is False
            assert read["queue_wait_ms"] >= 0
        assert body["concurrency"]["max_concurrency"] == 1


@pytest.mark.asyncio
async def test_confirmed_reads_take_priority_over_other_queries_preloads(
    registry: FaultRegistry,
) -> None:
    # 上限 1：查询 A 用大额度预读占住闸门；查询 B 的确认读取后到，必须插到 A 的预读前面。
    registry.set_default_detail_delay(60)
    registry.set_shard(0, delay_ms=500)
    registry.set_shard(1, delay_ms=500)
    limiter = DetailReadLimiter(max_concurrency=1)

    task_a = asyncio.create_task(_run("华东", 8, registry, limiter))
    # 等 A 的第一份预读拿到名额并出现排队票据。
    await asyncio.sleep(0.12)
    assert limiter.snapshot()["waiting_preload"] >= 1

    task_b = asyncio.create_task(_run("华北", 0, registry, limiter))
    ra, rb = await asyncio.gather(task_a, task_b)
    assert ra["status"] == 200 and rb["status"] == 200

    # B 的确认读取排队时间应短于 A 中后段预读的排队时间（优先放行的直接证据）。
    b_waits = [d["queue_wait_ms"] for d in rb["body"]["detail_reads"]]
    a_preload_waits = [
        d["queue_wait_ms"] for d in ra["body"]["detail_reads"]
        if d["phase"] == "preload"
    ]
    assert min(b_waits) < max(a_preload_waits)
    assert limiter.snapshot()["waiting_confirmed"] == 0


# --------------------------------------------------------------- 2. 等位期间改判
@pytest.mark.asyncio
async def test_preload_promoted_to_confirmed_while_waiting(registry: FaultRegistry) -> None:
    # 上限 1 + 慢明细制造排队；shard1 先到，S008（华东）在预读排队期间被确认入选。
    registry.set_default_detail_delay(120)
    registry.set_shard(0, delay_ms=800)
    registry.set_shard(1, delay_ms=150)
    limiter = DetailReadLimiter(max_concurrency=1)

    result = await _run("华东", 8, registry, limiter)
    assert result["status"] == 200, result["body"]
    body = result["body"]

    promoted = [w for w in body["withdrawn_reads"]
                if w["final_state"] == PROMOTED_CONFIRMED]
    assert any(w["store_id"] == "S008" for w in promoted)
    s008_promo = next(w for w in promoted if w["store_id"] == "S008")
    assert s008_promo["quota_charged"] is False
    assert s008_promo["queue_wait_ms"] > 0  # 确实排过队

    # 沿用同一次读取：S008 只有一条读取记录，阶段已是 confirmed，未扣预读额度。
    s008 = _reads_by_store(body)["S008"]
    assert s008["phase"] == "confirmed"
    assert s008["quota_charged"] is False
    assert s008["queue_wait_ms"] >= s008_promo["queue_wait_ms"] - 1.0
    assert body["preload_summary"]["promoted_while_waiting"] >= 1
    # 总额度只扣给真正拿到名额的预读。
    assert body["preload_summary"]["quota_used"] == sum(
        1 for d in body["detail_reads"] if d["phase"] == "preload"
    )


@pytest.mark.asyncio
async def test_preload_withdrawn_when_rejected_while_waiting(registry: FaultRegistry) -> None:
    # 上限 1 + 慢明细：shard1 先到时，S002/S006（华北）的预读应在排队中被撤单。
    registry.set_default_detail_delay(150)
    registry.set_shard(0, delay_ms=900)
    registry.set_shard(1, delay_ms=100)
    limiter = DetailReadLimiter(max_concurrency=1)

    result = await _run("华东", 8, registry, limiter)
    assert result["status"] == 200, result["body"]
    body = result["body"]

    withdrawn = {w["store_id"]: w for w in body["withdrawn_reads"]
                 if w["final_state"] == WITHDRAWN_REJECTED}
    assert {"S002", "S006"} <= set(withdrawn)
    for sid in ("S002", "S006"):
        w = withdrawn[sid]
        assert w["quota_charged"] is False
        assert w["queue_wait_ms"] > 0
        # 撤单门店没有实际读取记录、不进 attempts。
        assert sid not in _reads_by_store(body)
        assert all(a["target"] != sid for a in body["attempts"])

    assert body["preload_summary"]["withdrawn_while_waiting"] >= 2
    # 撤单不扣额度：实际扣减额 = 实际发起且阶段仍为 preload 的读取数
    # （排队中晋升为 confirmed 的读取不占预读额度）。
    preload_reads = [d for d in body["detail_reads"] if d["phase"] == "preload"]
    assert body["preload_summary"]["quota_used"] == len(preload_reads)
    assert all(d["quota_charged"] for d in preload_reads)


# --------------------------------------------------------------- 3. 失败后名额复用
@pytest.mark.asyncio
async def test_failed_read_releases_slot_and_query_still_succeeds(
    registry: FaultRegistry,
) -> None:
    # 上限 1：未入选店 S007 的预读失败，名额必须立刻释放，后续读取继续，查询仍成功。
    registry.set_default_detail_delay(80)
    registry.set_shard(0, delay_ms=600)
    registry.set_shard(1, delay_ms=600)
    registry.set_detail("S007", delay_ms=0, fail=True)
    limiter = DetailReadLimiter(max_concurrency=1)

    result = await _run("华东", 8, registry, limiter)
    assert result["status"] == 200, result["body"]
    body = result["body"]

    s007 = _reads_by_store(body)["S007"]
    assert s007["ok"] is False and s007["phase"] == "preload"
    assert s007["quota_charged"] is True  # 发起即扣，失败照扣
    # 失败后名额复用：全部 8 家店最终都拿到过名额，闸门无残留排队。
    assert limiter.snapshot()["total_acquired"] == len(ALL_STORES)
    assert limiter.snapshot()["active"] == 0 and limiter.snapshot()["waiting"] == 0
    assert [s["store_id"] for s in body["stores"]] == HUADONG


@pytest.mark.asyncio
async def test_selected_read_failure_fails_query_and_frees_global_slot(
    registry: FaultRegistry,
) -> None:
    # 入选店 S003 坏文件：查询 502，但它占用的名额必须释放，不影响后续查询。
    registry.set_detail("S003", delay_ms=40, fail=True)
    limiter = DetailReadLimiter(max_concurrency=1)

    failed = await _run("华东", 0, registry, limiter)
    assert failed["status"] == 502
    assert "S003" in failed["body"]["failed_targets"]
    assert limiter.snapshot()["active"] == 0  # 名额已归还闸门

    registry.reset()
    ok = await _run("华北", 0, registry, limiter)
    assert ok["status"] == 200
    assert [s["store_id"] for s in ok["body"]["stores"]] == ["S002", "S006"]
