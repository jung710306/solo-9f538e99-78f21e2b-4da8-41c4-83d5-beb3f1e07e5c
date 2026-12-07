"""进程级明细读闸门 DetailReadLimiter 的调度规则单测（不依赖 HTTP）。"""
from __future__ import annotations

import asyncio

import pytest

from app.limiter import (
    PRIORITY_CONFIRMED,
    PRIORITY_PRELOAD,
    DetailReadLimiter,
)


class Clock:
    def __init__(self) -> None:
        self.now = 0.0

    def __call__(self) -> float:
        return self.now


@pytest.mark.asyncio
async def test_confirmed_reads_jump_ahead_of_waiting_preloads() -> None:
    limiter = DetailReadLimiter(max_concurrency=1)
    clock = Clock()
    order: list[str] = []
    preloads_queued = asyncio.Event()

    async def reader(name: str, priority: str, hold_ms: float,
                     signal: asyncio.Event | None = None) -> None:
        ticket = limiter.make_ticket(priority, "q", name, clock(), clock)
        await limiter.enqueue(ticket)
        if signal is not None:
            signal.set()
        await limiter.wait_grant(ticket)
        async with limiter.slot(ticket):
            order.append(f"{name}:start")
            await asyncio.sleep(hold_ms / 1000.0)
            order.append(f"{name}:end")

    # p1 先占住唯一名额；p2/p3 预读排队后再放 c1 入队，c1 必须插到最前。
    t1 = asyncio.create_task(reader("p1", PRIORITY_PRELOAD, 50))
    t2 = asyncio.create_task(reader("p2", PRIORITY_PRELOAD, 1, preloads_queued))
    t3 = asyncio.create_task(reader("p3", PRIORITY_PRELOAD, 1))
    await preloads_queued.wait()
    await asyncio.sleep(0.005)  # 等 p3 也完成入队
    c1 = asyncio.create_task(reader("c1", PRIORITY_CONFIRMED, 1))
    await asyncio.gather(t1, t2, t3, c1)

    starts = [x for x in order if x.endswith(":start")]
    assert starts == ["p1:start", "c1:start", "p2:start", "p3:start"]
    snap = limiter.snapshot()
    assert snap["active"] == 0 and snap["waiting"] == 0
    assert snap["total_acquired"] == 4
    assert snap["max_active_seen"] == 1


@pytest.mark.asyncio
async def test_promotion_keeps_queue_position_and_skips_requeue() -> None:
    limiter = DetailReadLimiter(max_concurrency=1)
    clock = Clock()
    order: list[str] = []
    b_queued = asyncio.Event()
    d_queued = asyncio.Event()

    async def hold(name: str) -> None:
        ticket = limiter.make_ticket(PRIORITY_PRELOAD, "q", name, clock(), clock)
        await limiter.enqueue(ticket)
        await limiter.wait_grant(ticket)
        async with limiter.slot(ticket):
            order.append(name)
            await asyncio.sleep(0.02)

    async def promoted(name: str, signal: asyncio.Event) -> None:
        ticket = limiter.make_ticket(PRIORITY_PRELOAD, "q", name, clock(), clock)
        await limiter.enqueue(ticket)
        signal.set()
        await limiter.promote(ticket)  # 排队期间改判确认
        assert ticket.priority == PRIORITY_CONFIRMED
        await limiter.wait_grant(ticket)
        async with limiter.slot(ticket):
            order.append(name)
            await asyncio.sleep(0.02)

    t0 = asyncio.create_task(hold("a"))
    t1 = asyncio.create_task(promoted("b", b_queued))
    await b_queued.wait()
    t2 = asyncio.create_task(hold("c"))      # 仍是预读
    t3 = asyncio.create_task(promoted("d", d_queued))
    await d_queued.wait()
    await asyncio.gather(t0, t1, t2, t3)

    # b 比 d 先入队：晋升后确认读取之间仍按入队 FIFO，预读 c 排最后。
    assert order == ["a", "b", "d", "c"]


@pytest.mark.asyncio
async def test_cancel_while_waiting_releases_without_acquire() -> None:
    limiter = DetailReadLimiter(max_concurrency=1)
    clock = Clock()
    acquired: list[str] = []

    async def reader(name: str, *, cancel: bool = False) -> None:
        ticket = limiter.make_ticket(PRIORITY_PRELOAD, "q", name, clock(), clock)
        await limiter.enqueue(ticket)
        if cancel:
            await limiter.cancel(ticket)
        try:
            await limiter.wait_grant(ticket)
        except asyncio.CancelledError:
            return  # 撤单：未拿名额，直接退出
        async with limiter.slot(ticket):
            acquired.append(name)
            await asyncio.sleep(0.01)

    t1 = asyncio.create_task(reader("a"))
    await asyncio.sleep(0.002)
    t2 = asyncio.create_task(reader("b", cancel=True))  # 排队即撤单
    t3 = asyncio.create_task(reader("c"))
    await asyncio.gather(t1, t2, t3)

    assert acquired == ["a", "c"]
    snap = limiter.snapshot()
    assert snap["total_acquired"] == 2
    assert snap["total_cancelled"] == 1


@pytest.mark.asyncio
async def test_failed_read_frees_slot_for_next_waiter() -> None:
    limiter = DetailReadLimiter(max_concurrency=1)
    clock = Clock()
    finished: list[str] = []

    async def reader(name: str, fail: bool = False) -> None:
        ticket = limiter.make_ticket(PRIORITY_CONFIRMED, "q", name, clock(), clock)
        await limiter.enqueue(ticket)
        await limiter.wait_grant(ticket)
        try:
            async with limiter.slot(ticket):
                await asyncio.sleep(0.005)
                if fail:
                    raise RuntimeError("boom")
        except RuntimeError:
            pass
        finally:
            finished.append(name)

    t1 = asyncio.create_task(reader("a", fail=True))
    t2 = asyncio.create_task(reader("b"))
    await asyncio.gather(t1, t2)
    # 失败读取释放名额后，排队者立刻拿到名额继续。
    assert finished == ["a", "b"]
    assert limiter.snapshot()["active"] == 0


@pytest.mark.asyncio
async def test_set_max_concurrency_dispatches_waiters_immediately() -> None:
    limiter = DetailReadLimiter(max_concurrency=1)
    clock = Clock()
    active_now = 0
    peak = 0

    async def reader(name: str) -> None:
        nonlocal active_now, peak
        ticket = limiter.make_ticket(PRIORITY_PRELOAD, "q", name, clock(), clock)
        await limiter.enqueue(ticket)
        await limiter.wait_grant(ticket)
        async with limiter.slot(ticket):
            active_now += 1
            peak = max(peak, active_now)
            await asyncio.sleep(0.02)
            active_now -= 1

    tasks = [asyncio.create_task(reader(f"r{i}")) for i in range(3)]
    await asyncio.sleep(0.005)
    assert limiter.snapshot()["active"] == 1
    await limiter.set_max_concurrency(3)
    await asyncio.gather(*tasks)
    assert peak == 3
