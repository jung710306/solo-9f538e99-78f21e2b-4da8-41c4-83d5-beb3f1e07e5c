"""进程级明细读取并发闸门。

同一服务进程内的所有 ``/api/query`` 请求共享同一个明细读取并发上限
（``DetailReadLimiter`` 单例）。一次明细读取从拿到名额到读取（含故障注入的
模拟延迟与在线程池里的真实读盘）结束都占用名额。

调度规则（与需求逐条对应）：

- 读取分两类优先级：``confirmed``（维表已确认入选）与 ``preload``（预读）；
- 名额空出时，只要还有确认读取在排队，就只放确认读取，预读继续等；
- 预读排队期间被“改判”为确认读取时，直接把队列里的票据优先级提升为
  ``confirmed``，不用重新排队（保留原排队位置）；
- 预读排队期间被确认排除（撤单）时，对其票据调用 ``cancel``：它不再参与名额
  竞争，等待协程立刻被唤醒并收到 ``CancelledError``，且不扣任何额度。

上限通过环境变量 ``DETAIL_READ_CONCURRENCY`` 配置（Docker Compose 注入），
也可用 ``PUT /control/read-concurrency`` 在演练时动态调整。
"""
from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from typing import AsyncIterator

PRIORITY_PRELOAD = "preload"
PRIORITY_CONFIRMED = "confirmed"
# 排序键越小越先出队：确认读取优先于预读，同优先级按入队 seq FIFO。
_PRIORITY_ORDER = {PRIORITY_CONFIRMED: 1, PRIORITY_PRELOAD: 2}
_TICKET_SEQ = 0


def _next_ticket_seq() -> int:
    global _TICKET_SEQ
    _TICKET_SEQ += 1
    return _TICKET_SEQ


class ReadTicket:
    """一次明细读取在闸门处的排队票据。

    ``priority`` 可在排队期间被提升（预读改判确认）；``cancel`` 用于预读撤单。
    已拿到名额或已取消的票据是终态，后续变更全部忽略。
    """

    __slots__ = ("seq", "priority", "event", "granted", "cancelled", "queued_offset_ms",
                 "granted_offset_ms", "queue_wait_ms", "query_id", "store_id",
                 "clock")

    def __init__(self, priority: str, query_id: str, store_id: str,
                 queued_offset_ms: float, clock):
        self.seq = _next_ticket_seq()
        self.priority = priority
        self.query_id = query_id
        self.store_id = store_id
        self.event = asyncio.Event()
        self.granted = False
        self.cancelled = False
        self.queued_offset_ms = queued_offset_ms
        self.granted_offset_ms: float | None = None
        self.queue_wait_ms: float | None = None
        self.clock = clock

    # 只应在持有 limiter._cond 锁时调用
    def _fire(self) -> None:
        self.event.set()

    def promote(self) -> bool:
        """预读改判确认：提升优先级并保留排队位置。返回是否实际发生了提升。"""
        if self.granted or self.cancelled or self.priority == PRIORITY_CONFIRMED:
            return False
        self.priority = PRIORITY_CONFIRMED
        return True

    def cancel(self) -> bool:
        """撤单：票据作废。返回是否实际发生了取消。"""
        if self.granted or self.cancelled:
            return False
        self.cancelled = True
        return True

    def __lt__(self, other: "ReadTicket") -> bool:
        # 同优先级按入队先后（FIFO）；不同优先级确认读取在前。
        own = (_PRIORITY_ORDER[self.priority], self.seq)
        other_key = (_PRIORITY_ORDER[other.priority], other.seq)
        return own < other_key


class DetailReadLimiter:
    """全进程共享的明细读取名额调度器。"""

    def __init__(self, max_concurrency: int):
        self._cond = asyncio.Condition()
        self._active = 0
        self._waiting: list[ReadTicket] = []
        self._max_concurrency = max(1, int(max_concurrency))
        # 观测计数（仅用于 /health 与响应里的调度审计）。
        self.total_acquired = 0
        self.total_cancelled = 0
        self.max_active_seen = 0

    @property
    def max_concurrency(self) -> int:
        return self._max_concurrency

    def snapshot(self) -> dict[str, int]:
        return {
            "max_concurrency": self._max_concurrency,
            "active": self._active,
            "waiting": len(self._waiting),
            "waiting_confirmed": sum(
                1 for t in self._waiting if t.priority == PRIORITY_CONFIRMED
            ),
            "waiting_preload": sum(
                1 for t in self._waiting if t.priority == PRIORITY_PRELOAD
            ),
            "total_acquired": self.total_acquired,
            "total_cancelled": self.total_cancelled,
            "max_active_seen": self.max_active_seen,
        }

    async def set_max_concurrency(self, value: int) -> None:
        async with self._cond:
            self._max_concurrency = max(1, int(value))
            self._dispatch_locked()

    def make_ticket(self, priority: str, query_id: str, store_id: str,
                    queued_offset_ms: float, clock) -> ReadTicket:
        return ReadTicket(priority, query_id, store_id, queued_offset_ms, clock)

    async def enqueue(self, ticket: ReadTicket) -> None:
        """登记排队票据并立即尝试一轮派发（例如确认读取可能直接拿空名额）。"""
        async with self._cond:
            if ticket.granted or ticket.cancelled:
                return
            self._waiting.append(ticket)
            self._dispatch_locked()

    async def wait_grant(self, ticket: ReadTicket) -> None:
        """阻塞到拿到名额；撤单时抛 ``CancelledError``。"""
        while not ticket.granted and not ticket.cancelled:
            await ticket.event.wait()
            ticket.event.clear()
        if ticket.cancelled:
            raise asyncio.CancelledError()

    async def promote(self, ticket: ReadTicket) -> None:
        """排队中的预读改判确认：提优先级并立即重新派发。"""
        async with self._cond:
            changed = ticket.promote()
            if changed:
                self._waiting.sort()
                self._dispatch_locked()

    async def cancel(self, ticket: ReadTicket) -> None:
        """排队中的预读撤单：移出竞争并唤醒等待者。"""
        async with self._cond:
            if not ticket.cancel():
                return
            self.total_cancelled += 1
            if ticket in self._waiting:
                self._waiting.remove(ticket)
            ticket._fire()

    @asynccontextmanager
    async def slot(self, ticket: ReadTicket) -> AsyncIterator[None]:
        """票据拿到名额后的占用上下文：退出（含异常/取消）时释放名额并续派。"""
        if not ticket.granted or ticket.cancelled:
            raise asyncio.CancelledError()
        try:
            yield
        finally:
            async with self._cond:
                self._active -= 1
                self._dispatch_locked()

    # ---------------------------------------------------------------- 内部
    def _dispatch_locked(self) -> None:
        """按“确认优先、同优先级 FIFO”尽可能多地放排队票据拿名额。"""
        while self._active < self._max_concurrency and self._waiting:
            self._waiting.sort()
            ticket = self._waiting.pop(0)
            if ticket.cancelled:
                ticket._fire()
                continue
            ticket.granted = True
            ticket.granted_offset_ms = ticket.clock()
            ticket.queue_wait_ms = max(0.0, ticket.granted_offset_ms
                                       - ticket.queued_offset_ms)
            self._active += 1
            self.total_acquired += 1
            self.max_active_seen = max(self.max_active_seen, self._active)
            ticket._fire()


# 进程级单例：所有 /api/query 请求共用同一个明细读取并发上限。
def _configured_concurrency() -> int:
    import os

    raw = os.getenv("DETAIL_READ_CONCURRENCY", "2").strip()
    try:
        value = int(raw)
    except ValueError:
        value = 2
    return max(1, value)


detail_read_limiter = DetailReadLimiter(_configured_concurrency())
