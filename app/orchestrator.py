"""查询编排：共享读闸门下的维表加载、预读排队、等位改判与失败语义。

时序与规则（与需求逐条对应）：

1. 查询开始即并发发起两片维表读取（各自带独立延迟/故障），同时启动预读循环。
2. 所有明细读取（预读与确认读取）都先在进程级共享闸门
   :class:`~app.limiter.DetailReadLimiter` 处排队拿名额；模拟延迟与真实读盘
   全程占用名额。确认读取优先于预读，同优先级 FIFO。
3. 预读循环只挑选状态为 ``unknown`` 且尚未登记过的门店入队；额度只在预读票据
   **拿到名额**时扣减，读取失败也扣（扣减发生在读取发起时）；排队即撤单不扣。
4. 维表分片到达后逐店改判：
   - 入选：预读还在排队 -> 就地晋升为确认读取（保留排队位置，不重新排队、不扣
     额度）；预读已在途 -> 沿用同一次读取；尚未发起 -> 立即入队确认读取。
   - 排除：预读还在排队 -> 撤单（移出闸门、不扣额度、不进读取审计）；预读已在途
     -> 任其读完，结果弃用。
5. 两片维表都成功后：补齐没有维表记录的明细店（按未入选处理，排队中的预读撤单），
   等待全部已发起读取。
6. 任一片维表失败，或任一“最终入选”门店的明细读取失败 -> 整次查询报错（502）。
   未入选门店的坏文件只进审计，不影响成功结果。
"""
from __future__ import annotations

import asyncio
import time
import uuid
from dataclasses import dataclass

from . import dim as dim_mod
from . import sales as sales_mod
from .config import SHARD_IDS
from .faults import FaultRegistry
from .limiter import (
    PRIORITY_CONFIRMED,
    PRIORITY_PRELOAD,
    DetailReadLimiter,
    ReadTicket,
    detail_read_limiter,
)
from .models import (
    AttemptEvent,
    ConcurrencyInfo,
    DetailReadInfo,
    PreloadSummary,
    QueryErrorResponse,
    QueryResponse,
    StoreSales,
    WithdrawnRead,
)

STATUS_UNKNOWN = "unknown"
STATUS_SELECTED = "selected"
STATUS_REJECTED = "rejected"

# 预读排队期间的改判结果。
WITHDRAWN_REJECTED = "withdrawn_rejected"
PROMOTED_CONFIRMED = "promoted_confirmed"


class QueryFailed(Exception):
    """整次查询失败：维表分片或入选明细读取失败。"""

    def __init__(self, body: QueryErrorResponse):
        super().__init__(body.error)
        self.body = body


@dataclass
class DetailOutcome:
    store_id: str
    phase: str  # preload | confirmed —— 该店唯一一次读取的发起阶段
    quota_charged: bool
    enqueue_offset_ms: float
    ticket: ReadTicket
    task: asyncio.Task
    ok: bool = False
    agg: sales_mod.SalesAggregate | None = None
    error: str | None = None
    duration_ms: float = 0.0
    started_offset_ms: float = 0.0
    queue_wait_ms: float = 0.0


class QueryOrchestrator:
    def __init__(self, region: str, quota: int, registry: FaultRegistry,
                 limiter: DetailReadLimiter | None = None):
        self.query_id = uuid.uuid4().hex[:12]
        self.region = region
        self.quota_limit = max(0, quota)
        self.registry = registry
        self.limiter = limiter if limiter is not None else detail_read_limiter

        self._t0 = time.perf_counter()
        self._seq = 0
        # Condition 兼作本查询的状态锁；状态变更后 notify 唤醒预读循环。
        self._cond = asyncio.Condition()

        # 候选全集 = 磁盘上实际存在的明细文件；初始状态全部“尚未确认”。
        self.status: dict[str, str] = {
            sid: STATUS_UNKNOWN for sid in sales_mod.list_detail_store_ids()
        }
        # 维表行里的门店元数据（store_name 等）。
        self.dim_meta: dict[str, dict[str, str]] = {}

        self.outcomes: dict[str, DetailOutcome] = {}
        self.attempts: list[AttemptEvent] = []
        self.withdrawn: list[WithdrawnRead] = []

        self.quota_used = 0
        self.dims_done = False
        self.dim_barrier_ms = 0.0
        self.preload_wall_ms = 0.0

        self._dim_tasks: list[asyncio.Task] = []
        self._preload_task: asyncio.Task | None = None

    # ---------------------------------------------------------------- 计时/审计
    def _elapsed_ms(self) -> float:
        return (time.perf_counter() - self._t0) * 1000.0

    def _next_seq(self) -> int:
        self._seq += 1
        return self._seq

    def _record_attempt(self, *, target_type: str, target: str, phase: str,
                        quota_charged: bool, ok: bool, enqueue_offset_ms: float,
                        start_offset_ms: float, queue_wait_ms: float,
                        duration_ms: float, error: str | None) -> None:
        self.attempts.append(AttemptEvent(
            seq=self._next_seq(),
            target_type=target_type,
            target=target,
            phase=phase,  # type: ignore[arg-type]
            quota_charged=quota_charged,
            ok=ok,
            enqueue_offset_ms=round(enqueue_offset_ms, 2),
            start_offset_ms=round(start_offset_ms, 2),
            queue_wait_ms=round(queue_wait_ms, 2),
            duration_ms=round(duration_ms, 2),
            error=error,
        ))

    # ------------------------------------------------------------ 明细读取（每店一次）
    async def _start_detail_read_locked(self, store_id: str, phase: str,
                                        charge_quota: bool) -> DetailOutcome:
        """登记并发起某店的唯一一次明细读取；调用方必须持有 self._cond。

        预读的额度扣减发生在票据拿到名额（读取真正发起）时；排队期间被撤单则
        任务以 CancelledError 结束，不扣额度、不产生读取审计。
        """
        existing = self.outcomes.get(store_id)
        if existing is not None:
            return existing

        enqueue_offset = self._elapsed_ms()
        priority = (PRIORITY_PRELOAD if phase == "preload" else PRIORITY_CONFIRMED)
        ticket = self.limiter.make_ticket(
            priority=priority, query_id=self.query_id, store_id=store_id,
            queued_offset_ms=enqueue_offset, clock=self._elapsed_ms,
        )
        outcome = DetailOutcome(
            store_id=store_id,
            phase=phase,
            quota_charged=False,
            enqueue_offset_ms=enqueue_offset,
            ticket=ticket,
            task=asyncio.create_task(self._run_detail_read(
                store_id, ticket, phase, charge_quota,
            )),
        )
        self.outcomes[store_id] = outcome
        await self.limiter.enqueue(ticket)
        return outcome

    async def _run_detail_read(self, store_id: str, ticket: ReadTicket,
                               phase: str, charge_quota: bool) -> None:
        start_perf = time.perf_counter()
        try:
            await self.limiter.wait_grant(ticket)
        except asyncio.CancelledError:
            # 排队期间撤单：不扣额度、不发读取、不写读取审计，由撤单方登记 withdrawn。
            return

        # 拿到名额 = 读取正式发起；是否扣预读额度按此刻的阶段重新判定：
        # 排队期间若已被晋升为 confirmed，则该读取不占预读额度。
        outcome = self.outcomes[store_id]
        outcome.started_offset_ms = ticket.granted_offset_ms or self._elapsed_ms()
        outcome.queue_wait_ms = ticket.queue_wait_ms or 0.0
        async with self._cond:
            should_charge = charge_quota and outcome.phase == "preload"
            if should_charge:
                outcome.quota_charged = True
                self.quota_used += 1
            self._cond.notify_all()

        try:
            async with self.limiter.slot(ticket):
                # 模拟延迟与真实读盘都在名额上下文内，均占用读盘名额。
                agg = await sales_mod.read_sales_detail(store_id, self.registry)
            outcome.agg = agg
            outcome.ok = True
        except asyncio.CancelledError:
            outcome.error = "读取被取消（查询因维表失败而中止）"
            raise
        except Exception as exc:  # 任何读取失败都固化到 outcome，由最终判定决定是否报错
            outcome.ok = False
            outcome.error = f"{type(exc).__name__}: {exc}"
        finally:
            outcome.duration_ms = (time.perf_counter() - start_perf) * 1000.0
            self._record_attempt(
                target_type="detail", target=store_id,
                phase=outcome.phase, quota_charged=outcome.quota_charged,
                ok=outcome.ok, enqueue_offset_ms=outcome.enqueue_offset_ms,
                start_offset_ms=outcome.started_offset_ms,
                queue_wait_ms=outcome.queue_wait_ms,
                duration_ms=outcome.duration_ms, error=outcome.error,
            )

    # ---------------------------------------------------------------- 维表分片
    async def _load_and_apply_shard(self, shard_id: int) -> list[dict[str, str]]:
        start_perf = time.perf_counter()
        start_offset = self._elapsed_ms()
        try:
            rows = await dim_mod.load_dim_shard(shard_id, self.registry)
        except Exception as exc:
            duration = (time.perf_counter() - start_perf) * 1000.0
            self._record_attempt(
                target_type="dim_shard", target=str(shard_id), phase="dim",
                quota_charged=False, ok=False, enqueue_offset_ms=0.0,
                start_offset_ms=start_offset, queue_wait_ms=0.0,
                duration_ms=duration, error=f"{type(exc).__name__}: {exc}",
            )
            raise

        duration = (time.perf_counter() - start_perf) * 1000.0
        self._record_attempt(
            target_type="dim_shard", target=str(shard_id), phase="dim",
            quota_charged=False, ok=True, enqueue_offset_ms=0.0,
            start_offset_ms=start_offset, queue_wait_ms=0.0,
            duration_ms=duration, error=None,
        )
        await self._apply_shard_rows(rows)
        return rows

    async def _apply_shard_rows(self, rows: list[dict[str, str]]) -> None:
        """分片到达后一次性改判该片门店：入选走晋升/复用/新确认，排除走撤单。"""
        async with self._cond:
            for row in rows:
                sid = (row.get("store_id") or "").strip()
                if not sid:
                    continue
                self.dim_meta[sid] = row
                if sid not in self.status:
                    # 维表中存在但磁盘上没有明细文件的门店：先登记，后续按无明细处理。
                    self.status[sid] = STATUS_UNKNOWN

                if (row.get("region") or "").strip() == self.region:
                    self.status[sid] = STATUS_SELECTED
                    outcome = self.outcomes.get(sid)
                    if outcome is None:
                        # 尚未发起：立即入队确认读取（不占预读额度，闸门内优先）。
                        await self._start_detail_read_locked(
                            sid, phase="confirmed", charge_quota=False,
                        )
                    elif not outcome.ticket.granted and not outcome.ticket.cancelled:
                        # 预读还在排队：就地改判确认，保留排队位置，不重新排队。
                        outcome.phase = "confirmed"
                        await self.limiter.promote(outcome.ticket)
                        self._record_withdrawn_locked(
                            sid, PROMOTED_CONFIRMED, outcome,
                            reason="预读排队期间维表确认入选，票据晋升为确认读取，沿用原排队位置",
                        )
                    # 已在途/已读完的预读：沿用同一次读取（每店只读一次）。
                else:
                    self.status[sid] = STATUS_REJECTED
                    await self._reject_store_locked(
                        sid, reason="维表确认该店不属于查询地区，预读排队撤单",
                    )
            self._cond.notify_all()

    async def _reject_store_locked(self, sid: str, *, reason: str) -> None:
        """确认排除：排队中的预读撤单（不扣额度）；已在途的任其读完、结果弃用。"""
        outcome = self.outcomes.get(sid)
        if outcome is None or outcome.ticket.granted or outcome.ticket.cancelled:
            return
        await self.limiter.cancel(outcome.ticket)
        self._record_withdrawn_locked(sid, WITHDRAWN_REJECTED, outcome, reason=reason)

    def _record_withdrawn_locked(self, sid: str, final_state: str,
                                 outcome: DetailOutcome, *, reason: str) -> None:
        resolved_offset = self._elapsed_ms()
        queued = outcome.enqueue_offset_ms
        self.withdrawn.append(WithdrawnRead(
            store_id=sid,
            requested_phase="preload",
            final_state=final_state,  # type: ignore[arg-type]
            enqueue_offset_ms=round(queued, 2),
            resolved_offset_ms=round(resolved_offset, 2),
            queue_wait_ms=round(max(0.0, resolved_offset - queued), 2),
            quota_charged=False,
            reason=reason,
        ))

    # ---------------------------------------------------------------- 预读循环
    def _pick_candidate_locked(self) -> str | None:
        """按文件名确定性顺序挑选一个“未确认且尚未登记读取”的门店。"""
        for sid in sorted(self.status):
            if self.status[sid] == STATUS_UNKNOWN and sid not in self.outcomes:
                return sid
        return None

    async def _preload_loop(self) -> None:
        # 预读只负责把 unknown 门店登记入队；名额由共享闸门统一调度。
        # 已扣额度 + 仍在途/排队的预读票据合计不超过本次额度。
        start_perf = time.perf_counter()
        try:
            while True:
                async with self._cond:
                    # 退出条件优先：维表已齐（改判/撤单已处理）或额度已全部扣减。
                    if self.dims_done or self.quota_used >= self.quota_limit:
                        return
                    # 预算（已扣 + 排队中）用尽时，等改判/撤单/放行引发状态变化后再评估。
                    await self._cond.wait_for(self._can_enqueue_preload_locked)
                    if self.dims_done or self.quota_used >= self.quota_limit:
                        return
                    # 等待期间维表协程可能已经改判/登记，候选必须在锁内重新挑选。
                    candidate = self._pick_candidate_locked()
                    if candidate is None:
                        return
                    await self._start_detail_read_locked(
                        candidate, phase="preload", charge_quota=True,
                    )
        finally:
            # 只统计预读循环自身的运行时长（不含主流程等待两片维表屏障的时间）。
            self.preload_wall_ms = (time.perf_counter() - start_perf) * 1000.0

    def _can_enqueue_preload_locked(self) -> bool:
        """谓词：仍有候选，且全部未撤单预读票据（排队 + 在途，含已扣）未超额度。"""
        if self.dims_done:
            return True
        if self._pick_candidate_locked() is None:
            return True
        preload_tickets = sum(
            1 for o in self.outcomes.values()
            if o.phase == "preload" and not o.ticket.cancelled
        )
        return preload_tickets < self.quota_limit

    # ---------------------------------------------------------------- 主流程
    async def run(self) -> QueryResponse:
        self._dim_tasks = [
            asyncio.create_task(self._load_and_apply_shard(shard_id))
            for shard_id in SHARD_IDS
        ]
        self._preload_task = asyncio.create_task(self._preload_loop())

        # 两片维表都等待（return_exceptions 保证失败时另一片也走完，审计完整）。
        dim_results = await asyncio.gather(*self._dim_tasks, return_exceptions=True)
        self.dim_barrier_ms = self._elapsed_ms()
        dim_errors = [r for r in dim_results if isinstance(r, Exception)]

        async with self._cond:
            self.dims_done = True
            # 维表中从未出现的明细店无法入选：按未入选处理，排队中的预读一律撤单。
            for sid, status in list(self.status.items()):
                if status == STATUS_UNKNOWN:
                    self.status[sid] = STATUS_REJECTED
                    await self._reject_store_locked(
                        sid, reason="两片维表均无该店记录，按未入选处理，排队预读撤单",
                    )
            self._cond.notify_all()

        if self._preload_task is not None:
            await self._preload_task

        if dim_errors:
            await self._abort_inflight_reads()
            failed_targets = [
                a.target for a in self.attempts
                if not a.ok and a.target_type == "dim_shard"
            ]
            body = self._error_body(
                message="维表分片读取失败，整次查询中止："
                        + "；".join(str(e) for e in dim_errors),
                failed_targets=failed_targets or ["dim_shard"],
            )
            raise QueryFailed(body)

        # 等待所有已拿名额的明细读取结束（含未入选店的预读，用于审计）。
        pending_tasks = [
            o.task for o in self.outcomes.values()
            if not o.task.done() and (o.ticket.granted or not o.ticket.cancelled)
        ]
        if pending_tasks:
            await asyncio.gather(*pending_tasks, return_exceptions=True)

        selected_ids = sorted(
            sid for sid, status in self.status.items() if status == STATUS_SELECTED
        )

        # 入选门店必须有一次成功读取，否则整次查询报错。
        failed_selected: list[str] = []
        stores: list[StoreSales] = []
        for sid in selected_ids:
            outcome = self.outcomes.get(sid)
            if outcome is None or not outcome.ok or outcome.agg is None:
                failed_selected.append(sid)
                continue
            meta = self.dim_meta.get(sid, {})
            stores.append(StoreSales(
                store_id=sid,
                store_name=meta.get("store_name", sid),
                region=self.region,
                sales_amount=outcome.agg.sales_amount,
                order_count=outcome.agg.order_count,
                detail_file=outcome.agg.path,
                file_name=outcome.agg.file_name,
                read_phase=outcome.phase,  # type: ignore[arg-type]
                quota_charged=outcome.quota_charged,
                queue_wait_ms=round(outcome.queue_wait_ms, 2),
                read_duration_ms=round(outcome.duration_ms, 2),
                cache_hit=(outcome.phase == "preload" and outcome.ok),
            ))

        if failed_selected:
            body = self._error_body(
                message=f"入选门店明细读取失败，整次查询报错：{', '.join(failed_selected)}",
                failed_targets=failed_selected,
            )
            raise QueryFailed(body)

        return self._build_success(stores, selected_ids)

    async def _abort_inflight_reads(self) -> None:
        """维表失败：撤掉排队票据、取消在途读取，保证名额尽快释放给其他请求。"""
        async with self._cond:
            for outcome in self.outcomes.values():
                ticket = outcome.ticket
                if ticket.cancelled:
                    continue
                if not ticket.granted:
                    await self.limiter.cancel(ticket)
                elif not outcome.task.done():
                    outcome.task.cancel()
        await asyncio.gather(
            *(o.task for o in self.outcomes.values()),
            return_exceptions=True,
        )

    # ---------------------------------------------------------------- 结果组装
    def _concurrency_info(self) -> ConcurrencyInfo:
        return ConcurrencyInfo(**self.limiter.snapshot())

    def _detail_read_infos(self) -> list[DetailReadInfo]:
        infos: list[DetailReadInfo] = []
        for sid in sorted(self.outcomes):
            outcome = self.outcomes[sid]
            if outcome.ticket.cancelled and not outcome.ticket.granted:
                continue  # 撤单的读取未实际发起，只在 withdrawn_reads 中体现
            infos.append(DetailReadInfo(
                store_id=sid,
                file_name=sales_mod.detail_path(sid).name,
                detail_file=str(sales_mod.detail_path(sid)),
                phase=outcome.phase,  # type: ignore[arg-type]
                quota_charged=outcome.quota_charged,
                ok=outcome.ok,
                selected_after_dim=(self.status.get(sid) == STATUS_SELECTED),
                enqueue_offset_ms=round(outcome.enqueue_offset_ms, 2),
                start_offset_ms=round(outcome.started_offset_ms, 2),
                queue_wait_ms=round(outcome.queue_wait_ms, 2),
                duration_ms=round(outcome.duration_ms, 2),
                error=outcome.error,
            ))
        return infos

    def _preload_summary(self) -> PreloadSummary:
        preload_outcomes = [
            o for o in self.outcomes.values()
            if o.ticket.granted and o.phase == "preload"
        ]
        preload_ok = sum(1 for o in preload_outcomes if o.ok)
        preload_failed = len(preload_outcomes) - preload_ok
        useful = sum(
            1 for o in preload_outcomes
            if o.ok and self.status.get(o.store_id) == STATUS_SELECTED
        )
        wasted = sum(
            1 for o in preload_outcomes
            if self.status.get(o.store_id) != STATUS_SELECTED
        )
        promoted = sum(1 for w in self.withdrawn
                       if w.final_state == PROMOTED_CONFIRMED)
        withdrawn = sum(1 for w in self.withdrawn
                        if w.final_state == WITHDRAWN_REJECTED)
        return PreloadSummary(
            quota_limit=self.quota_limit,
            quota_used=self.quota_used,
            preload_attempts=len(preload_outcomes),
            preload_ok=preload_ok,
            preload_failed=preload_failed,
            useful_preloads=useful,
            wasted_attempts=wasted,
            promoted_while_waiting=promoted,
            withdrawn_while_waiting=withdrawn,
            quota_remaining=max(0, self.quota_limit - self.quota_used),
        )

    def _build_success(self, stores: list[StoreSales],
                       selected_ids: list[str]) -> QueryResponse:
        detail_infos = self._detail_read_infos()
        total = round(sum(s.sales_amount for s in stores), 2)
        return QueryResponse(
            query_id=self.query_id,
            region=self.region,
            preload_quota=self.quota_limit,
            elapsed_ms=round(self._elapsed_ms(), 2),
            dim_barrier_ms=round(self.dim_barrier_ms, 2),
            preload_wall_ms=round(self.preload_wall_ms, 2),
            selected_count=len(selected_ids),
            total_sales_amount=total,
            stores=stores,
            read_files=sorted({d.file_name for d in detail_infos}),
            detail_reads=detail_infos,
            withdrawn_reads=list(self.withdrawn),
            attempts=self.attempts,
            preload_summary=self._preload_summary(),
            concurrency=self._concurrency_info(),
        )

    def _error_body(self, message: str, failed_targets: list[str]) -> QueryErrorResponse:
        return QueryErrorResponse(
            query_id=self.query_id,
            region=self.region,
            preload_quota=self.quota_limit,
            elapsed_ms=round(self._elapsed_ms(), 2),
            error=message,
            failed_targets=failed_targets,
            attempts=self.attempts,
            detail_reads=self._detail_read_infos(),
            withdrawn_reads=list(self.withdrawn),
            quota_used=self.quota_used,
            concurrency=self._concurrency_info(),
        )
