"""FastAPI 应用：门店维表迟到时的销售明细预读额度演练。

启动（本地）：
    python scripts/generate_data.py
    uvicorn app.main:app --host 0.0.0.0 --port 8000
启动（Compose）：
    docker compose up --build
然后打开 http://localhost:8000/docs ，在 POST /api/query 里填 region=华东、
preload_quota=3 执行即可。
"""
from __future__ import annotations

from dataclasses import asdict

from fastapi import FastAPI, HTTPException
from fastapi.responses import JSONResponse, RedirectResponse

from . import dim as dim_mod
from . import sales as sales_mod
from .config import API_HOST, API_PORT, DATA_DIR, DETAIL_READ_CONCURRENCY, DIM_SHARDS
from .faults import fault_registry
from .limiter import detail_read_limiter
from .models import (
    DefaultDetailDelayUpdate,
    DetailFaultUpdate,
    QueryErrorResponse,
    QueryRequest,
    QueryResponse,
    ReadConcurrencyUpdate,
    ShardFaultUpdate,
)
from .orchestrator import QueryFailed, QueryOrchestrator
from .scenarios import SCENARIO_DESCRIPTIONS, apply_scenario

app = FastAPI(
    title="门店维表迟到 · 销售明细预读额度演练",
    version="1.0.0",
    description=(
        "门店维表拆成两片、每店一份销售明细。在 **POST /api/query** 填写地区与预读额度：\n\n"
        "- 同一进程内所有请求共用一个明细读取并发上限（环境变量 "
        "`DETAIL_READ_CONCURRENCY`，Compose 配置）；模拟延迟与真实读盘都占名额；\n"
        "- 名额空出时确认入选的读取优先于预读，同优先级 FIFO；预读排队期间入选则"
        "就地改判确认（不重新排队），确认排除则撤单（不扣额度、不发读取）；\n"
        "- 预读拿到名额才扣 1 额度，读取失败也扣；已发起过预读的门店后来入选，沿用同一次读取；\n"
        "- 任一分片或入选明细失败 -> 整次查询 502；未入选坏文件不影响结果。\n\n"
        "回包 `detail_reads`/`attempts` 列出实际发起的读取及各自排队时间，"
        "`withdrawn_reads` 列出等位期间的改判/撤单，`concurrency` 给出闸门观测快照。\n\n"
        "可用 `/control/*` 独立设置两片维表或任一明细的延迟/故障，或直接套用场景预设。"
    ),
)


@app.get("/", include_in_schema=False)
async def root() -> RedirectResponse:
    return RedirectResponse(url="/docs")


@app.get("/health", tags=["运维"], summary="健康检查")
async def health() -> dict[str, object]:
    return {
        "status": "ok",
        "data_dir": str(DATA_DIR),
        "dim_shards": {str(i): str(p) for i, p in DIM_SHARDS.items()},
        "detail_store_ids": sales_mod.list_detail_store_ids(),
        "detail_read_limiter": detail_read_limiter.snapshot(),
        "detail_read_concurrency_env": DETAIL_READ_CONCURRENCY,
    }


@app.get("/api/catalog", tags=["查询演练"], summary="查看维表两片内容与明细文件清单")
async def catalog() -> dict[str, object]:
    shards: dict[str, object] = {}
    for shard_id in (0, 1):
        try:
            rows = dim_mod.read_dim_rows(shard_id)
            error = None
        except FileNotFoundError:
            rows, error = [], f"分片文件不存在: {DIM_SHARDS[shard_id]}"
        shards[str(shard_id)] = {
            "file": str(DIM_SHARDS[shard_id]),
            "stores": rows,
            "error": error,
        }
    return {
        "data_dir": str(DATA_DIR),
        "dim_shards": shards,
        "sales_files": [str(sales_mod.detail_path(sid))
                        for sid in sales_mod.list_detail_store_ids()],
        "faults": fault_registry.snapshot(sales_mod.list_detail_store_ids()),
        "scenarios": SCENARIO_DESCRIPTIONS,
    }


@app.post(
    "/api/query",
    tags=["查询演练"],
    summary="按地区筛选门店并按预读额度执行一次查询演练",
    response_model=QueryResponse,
    responses={
        502: {"model": QueryErrorResponse,
              "description": "任一片维表或任一入选门店明细读取失败，整次查询报错（含审计）"},
        422: {"description": "参数校验失败（地区为空、额度超出 0..100）"},
    },
    response_description="入选门店销售额、实际读取的明细文件与全链路耗时/审计",
)
async def run_query(req: QueryRequest) -> JSONResponse:
    orchestrator = QueryOrchestrator(
        region=req.region.strip(),
        quota=req.preload_quota,
        registry=fault_registry,
    )
    try:
        result = await orchestrator.run()
    except QueryFailed as failed:
        return JSONResponse(status_code=502, content=failed.body.model_dump())
    return JSONResponse(status_code=200, content=result.model_dump())


# ---------------------------------------------------------------- 故障注入控制
@app.get("/control/faults", tags=["故障注入"], summary="查看当前全部延迟/故障配置")
async def get_faults() -> dict[str, object]:
    return fault_registry.snapshot(sales_mod.list_detail_store_ids())


@app.put("/control/shards/{shard_id}", tags=["故障注入"],
         summary="独立设置某一片维表的读取延迟或故障")
async def update_shard_fault(shard_id: int, body: ShardFaultUpdate) -> dict[str, object]:
    if shard_id not in (0, 1):
        raise HTTPException(status_code=404, detail=f"维表分片只有 0 和 1，收到 {shard_id}")
    fault = fault_registry.set_shard(shard_id, body.delay_ms, body.fail)
    return {"shard_id": shard_id, "fault": asdict(fault),
            "faults": fault_registry.snapshot(sales_mod.list_detail_store_ids())}


@app.put("/control/details/{store_id}", tags=["故障注入"],
         summary="设置某一家门店明细文件的读取延迟或故障")
async def update_detail_fault(store_id: str, body: DetailFaultUpdate) -> dict[str, object]:
    if store_id not in sales_mod.list_detail_store_ids():
        raise HTTPException(
            status_code=404,
            detail=f"没有门店 {store_id} 的明细文件；可选：{sales_mod.list_detail_store_ids()}",
        )
    fault = fault_registry.set_detail(store_id, body.delay_ms, body.fail)
    return {"store_id": store_id, "fault": asdict(fault),
            "faults": fault_registry.snapshot(sales_mod.list_detail_store_ids())}


@app.put("/control/default-detail-delay", tags=["故障注入"],
         summary="设置未单独配置的明细文件的默认扫描延迟")
async def update_default_detail_delay(body: DefaultDetailDelayUpdate) -> dict[str, object]:
    fault_registry.set_default_detail_delay(body.delay_ms)
    return {"default_detail_delay_ms": body.delay_ms,
            "faults": fault_registry.snapshot(sales_mod.list_detail_store_ids())}


@app.get("/control/read-concurrency", tags=["故障注入"],
         summary="查看进程共享的明细读取并发上限与排队观测")
async def get_read_concurrency() -> dict[str, object]:
    return {"detail_read_limiter": detail_read_limiter.snapshot(),
            "configured_by_env": DETAIL_READ_CONCURRENCY}


@app.put("/control/read-concurrency", tags=["故障注入"],
         summary="运行时调整明细读取并发上限（持久配置仍走 Compose 环境变量）")
async def update_read_concurrency(body: ReadConcurrencyUpdate) -> dict[str, object]:
    await detail_read_limiter.set_max_concurrency(body.max_concurrency)
    return {"detail_read_limiter": detail_read_limiter.snapshot(),
            "configured_by_env": DETAIL_READ_CONCURRENCY}


@app.post("/control/reset", tags=["故障注入"], summary="清空全部延迟与故障配置")
async def reset_faults() -> dict[str, object]:
    fault_registry.reset()
    return {"reset": True,
            "faults": fault_registry.snapshot(sales_mod.list_detail_store_ids())}


@app.post("/control/scenarios/{name}", tags=["故障注入"],
          summary="一键应用演练场景预设",
          description="可选：" + "；".join(f"`{k}`（{v}）" for k, v in SCENARIO_DESCRIPTIONS.items()))
async def apply_named_scenario(name: str) -> dict[str, object]:
    if name not in SCENARIO_DESCRIPTIONS:
        raise HTTPException(
            status_code=404,
            detail=f"未知场景 {name}，可选：{sorted(SCENARIO_DESCRIPTIONS)}",
        )
    info = apply_scenario(name, fault_registry)
    info["faults"] = fault_registry.snapshot(sales_mod.list_detail_store_ids())
    return info


if __name__ == "__main__":
    import uvicorn

    uvicorn.run("app.main:app", host=API_HOST, port=API_PORT, reload=False)
