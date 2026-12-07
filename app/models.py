"""API 请求/响应模型。"""
from __future__ import annotations

from typing import Literal

from pydantic import BaseModel, Field


class QueryRequest(BaseModel):
    region: str = Field(
        ..., min_length=1, max_length=32,
        description="要筛选的地区，例如 华东 / 华北 / 华南（与维表 region 列精确匹配）",
        examples=["华东"],
    )
    preload_quota: int = Field(
        default=0, ge=0, le=100,
        description="预读额度：维表未齐时，最多主动尝试打开多少份“尚未确认是否入选”的明细；"
                    "每发起一次尝试扣 1，打开失败也扣。维表确认后的入选读取不占用额度。",
        examples=[3],
    )


class ShardFaultUpdate(BaseModel):
    delay_ms: float | None = Field(default=None, ge=0, le=120_000,
                                   description="该维表分片每次读取额外注入的延迟毫秒数")
    fail: bool | None = Field(default=None, description="为 true 时该分片读取直接失败")


class DetailFaultUpdate(BaseModel):
    delay_ms: float | None = Field(default=None, ge=0, le=120_000,
                                   description="该门店明细每次读取额外注入的扫描延迟毫秒数")
    fail: bool | None = Field(default=None, description="为 true 时该明细读取直接失败")


class DefaultDetailDelayUpdate(BaseModel):
    delay_ms: float = Field(ge=0, le=120_000, description="所有未单独配置的明细文件的默认扫描延迟")


class ReadConcurrencyUpdate(BaseModel):
    max_concurrency: int = Field(
        ge=1, le=64,
        description="进程内全部 /api/query 请求共享的明细读取并发上限（持久配置仍走"
                    "环境变量 DETAIL_READ_CONCURRENCY / docker-compose.yml）",
    )


class StoreSales(BaseModel):
    store_id: str
    store_name: str
    region: str
    sales_amount: float = Field(description="该店销售明细 amount 合计（元，保留两位）")
    order_count: int
    detail_file: str = Field(description="实际读取的明细文件绝对路径")
    file_name: str
    read_phase: Literal["preload", "confirmed"] = Field(
        description="该店唯一一次读取是在维表确认前的预读阶段发起，还是维表确认入选后发起"
    )
    quota_charged: bool = Field(description="这次读取发起时是否扣减了预读额度")
    queue_wait_ms: float = Field(description="在进程共享读闸门处排队等待名额的毫秒数")
    read_duration_ms: float
    cache_hit: bool = Field(description="入选结果是否直接复用了预读成功的结果（无需二次读取）")


class DetailReadInfo(BaseModel):
    """一次明细读取的审计记录（每店最多一条，因为每店只读一次、只汇总一次）。"""
    store_id: str
    file_name: str
    detail_file: str
    phase: Literal["preload", "confirmed"]
    quota_charged: bool
    ok: bool
    selected_after_dim: bool = Field(description="两片维表齐后该店是否被判定为入选")
    enqueue_offset_ms: float = Field(description="进入读闸门排队的时刻（相对查询开始）")
    start_offset_ms: float = Field(description="拿到名额、读取实际开始的时刻（相对查询开始）")
    queue_wait_ms: float = Field(description="排队等待读名额的毫秒数")
    duration_ms: float
    error: str | None = None


class WithdrawnRead(BaseModel):
    """预读排队期间被改判的门店审计：改判确认（晋升，不重新排队）或确认排除（撤单）。"""
    store_id: str
    requested_phase: Literal["preload"] = "preload"
    final_state: Literal["promoted_confirmed", "withdrawn_rejected"]
    enqueue_offset_ms: float
    resolved_offset_ms: float = Field(description="改判发生时刻（相对查询开始）")
    queue_wait_ms: float = Field(description="改判前已排队等待的毫秒数")
    quota_charged: bool = Field(description="撤单/晋升时是否已扣预读额度（均应为 false）")
    reason: str


class AttemptEvent(BaseModel):
    seq: int
    target_type: Literal["dim_shard", "detail"]
    target: str
    phase: Literal["dim", "preload", "confirmed"]
    quota_charged: bool
    ok: bool
    enqueue_offset_ms: float = Field(
        default=0.0,
        description="明细读取进入共享读闸门排队的时刻（相对查询开始；维表事件为 0）",
    )
    start_offset_ms: float = Field(description="拿到名额实际开始读取的时刻（相对查询开始）")
    queue_wait_ms: float = Field(
        default=0.0, description="在共享读闸门排队等名额的毫秒数（维表事件为 0）"
    )
    duration_ms: float
    error: str | None = None


class ConcurrencyInfo(BaseModel):
    """进程共享明细读闸门的配置与观测快照（回包时刻）。"""
    max_concurrency: int
    active: int = Field(description="回包时刻仍占用名额的读取数")
    waiting: int = Field(description="回包时刻排队中的读取数（全进程所有请求合计）")
    waiting_confirmed: int
    waiting_preload: int
    total_acquired: int = Field(description="服务启动以来闸门累计放行的读取数")
    total_cancelled: int = Field(description="服务启动以来排队中撤单的读取数")
    max_active_seen: int = Field(description="服务启动以来观测到的最大同时占用数")


class PreloadSummary(BaseModel):
    quota_limit: int
    quota_used: int = Field(description="实际扣减的预读额度（含失败尝试；排队即撤单不扣）")
    preload_attempts: int
    preload_ok: int
    preload_failed: int
    useful_preloads: int = Field(description="预读成功且最终入选、被直接复用的门店数")
    wasted_attempts: int = Field(description="预读发起后该店最终未入选（含读取失败）的次数")
    promoted_while_waiting: int = Field(description="预读排队期间改判入选、晋升为确认读取的门店数")
    withdrawn_while_waiting: int = Field(description="预读排队期间确认排除、撤单且未扣额度的门店数")
    quota_remaining: int


class QueryResponse(BaseModel):
    ok: bool = True
    query_id: str
    region: str
    preload_quota: int
    elapsed_ms: float = Field(description="整次查询端到端耗时")
    dim_barrier_ms: float = Field(description="两片维表都加载完成的时刻（相对查询开始）")
    preload_wall_ms: float = Field(description="预读循环自身运行时长")
    selected_count: int
    total_sales_amount: float
    stores: list[StoreSales]
    read_files: list[str] = Field(description="本次查询实际发起过读取的全部明细文件名（含未入选/失败）")
    detail_reads: list[DetailReadInfo]
    withdrawn_reads: list[WithdrawnRead] = Field(
        default_factory=list,
        description="预读已排队但未拿到名额就被改判的门店：晋升确认或撤单排除",
    )
    attempts: list[AttemptEvent]
    preload_summary: PreloadSummary
    concurrency: ConcurrencyInfo = Field(description="进程共享明细读闸门的配置与观测快照")


class QueryErrorResponse(BaseModel):
    ok: bool = False
    query_id: str
    region: str
    preload_quota: int
    elapsed_ms: float
    error: str
    failed_targets: list[str]
    attempts: list[AttemptEvent]
    detail_reads: list[DetailReadInfo]
    withdrawn_reads: list[WithdrawnRead] = Field(default_factory=list)
    quota_used: int
    concurrency: ConcurrencyInfo | None = None
