# 收尾报告：多查询并发下的共享读盘闸门 × 预读等位改判演练

日期：2026-12-07 ｜ 项目目录：`/workspace` ｜ 分支：`main`（改动均在工作区，未自动提交）

## 一、任务与交付

在既有“维表迟到 × 预读额度”演练上实现新的并发争用规则：

- 几笔日结查询同时跑时，预读与确认明细争抢读盘资源；**同一服务进程内的
  `/api/query` 请求共用一个明细读取并发上限**，模拟延迟与真实读盘都占名额；
- 名额空出时，**确认入选的读取优先**于预读；
- 门店在**预读排队期间确认入选 → 改排确认读取（就地晋升，不重新排队）**；
  确认排除 → **撤单**（不占名额、不扣额度）；
- **发起预读（拿到名额）才扣本次查询额度，失败照扣**；已发起过预读的门店后来入选，
  **沿用同一次读取**；
- 汇总/报错规则不变，回包列出**实际发起的读取及各自排队时间**；
- 通过 **Docker Compose 配置上限并启动服务**，在 `/docs` 自测并发争用、等位改判、
  读失败后名额复用；交付前核对改动，说明实现、实测与待补。

已交付：新增进程级读闸门 `app/limiter.py`，重写编排器接入闸门，扩展审计模型与
控制接口，更新 Compose 配置，并新增 11 个测试与 1 个运行中服务自测脚本。

## 二、实际改动核对

| 文件 | 改动 |
|---|---|
| `app/limiter.py`（新增） | 进程级 `DetailReadLimiter` 单例：票据排队、确认优先（同优先级 FIFO）、排队中晋升/撤单、占用即计数、失败/取消释放名额、观测快照 |
| `app/orchestrator.py`（重写） | 所有明细读取先入共享闸门拿名额，再在名额上下文内“模拟延迟+真实读盘”；预读循环改为登记入队（拿名额才扣额度）；分片到达做晋升/撤单/复用；维表失败撤单+取消并归还名额；审计排队时间与改判记录 |
| `app/models.py` | `DetailReadInfo/AttemptEvent/StoreSales` 增加 `enqueue_offset_ms/start_offset_ms/queue_wait_ms`；新增 `WithdrawnRead`、`ConcurrencyInfo`；`PreloadSummary` 增加晋升/撤单计数；两个响应体增加 `withdrawn_reads/concurrency` |
| `app/config.py` | 新增 `DETAIL_READ_CONCURRENCY`（环境变量，默认 2，最小 1） |
| `app/main.py` | `/health` 暴露闸门快照；新增 `GET/PUT /control/read-concurrency`；更新接口描述 |
| `docker-compose.yml` | `drill-api` 注入 `DETAIL_READ_CONCURRENCY=2`（注释说明调小可复现争用） |
| `tests/test_limiter.py`（新增） | 5 个闸门单测：确认优先、晋升保位、撤单不占名额、失败释放、动态调上限即时派发 |
| `tests/test_concurrency.py`（新增） | 6 个 asyncio 端到端用例：跨请求共享上限、确认读取跨查询插队、等位晋升、等位撤单、坏文件失败后名额复用、入选失败 502 且名额无泄漏 |
| `tests/test_query_flow.py` | 旧 10 用例适配新调度（`bad_unselected` 场景额度 4→6，使 S007 在新闸门下仍能真正读到坏文件） |
| `scripts/selftest_concurrency.py`（新增） | 纯标准库，对运行中服务实测三类场景共 14 项检查 |
| `scripts/drill_matrix.py` | 未入选坏文件用例额度 4→6，断言与新调度对齐 |
| `pytest.ini`（新增）、`requirements.txt` | `asyncio_mode=auto`；补充 pytest / pytest-asyncio 锁定版本 |
| `README.md`、本报告 | 语义、配置、自测与复现说明 |

核对命令与结果：

- `python3 -m compileall app scripts tests` → OK；
- `python3 -m pytest tests/ -q` → **21 passed**（10 HTTP 端到端 + 5 闸门单测 + 6 并发编排）；
- 实启 `uvicorn app.main:app`（即 Dockerfile 的 CMD），`GET /docs` → 200，
  `/openapi.json` 含 10 个路径（新增 `/control/read-concurrency`）与
  `ConcurrencyInfo/WithdrawnRead` 模型；
- `python3 scripts/selftest_concurrency.py` → **14/14 PASS**；
- `python3 scripts/drill_matrix.py` → **7/7 PASS**。

> **环境限制（如实说明）**：本沙箱没有 `docker`/`docker compose` 二进制与守护进程，
> Compose 未能在本机实际构建。已用与 `requirements.txt` 相同的锁定依赖、以同一
> uvicorn 入口实跑服务并完成全部测试与自测；`docker-compose.yml` 仅做了 YAML 结构
> 与环境变量核对。在有 Docker 的机器上 `docker compose up --build` 即可复现。

## 三、已实现语义（需求映射）

1. **进程级共享上限**：`detail_read_limiter` 为模块级单例，所有请求的明细读取共用；
   上限来自 `DETAIL_READ_CONCURRENCY`，Compose 注入。`read_sales_detail` 的故障
   `sleep` 与 `asyncio.to_thread` 真实解析都在 `limiter.slot()` 上下文内，全程占名额。
2. **确认优先 + FIFO**：票据带优先级与全局入队序号，每次名额空出按
   `(confirmed<preload, seq)` 排序派发；预读再多也不会越过排队中的确认读取。
3. **等位改判**：
   - 入选且预读在排队 → `limiter.promote()` 提优先级、保留原 seq（位置），不重新排队；
     回包 `withdrawn_reads[].final_state=promoted_confirmed`；
   - 排除且预读在排队 → `limiter.cancel()` 撤单，等待协程收 `CancelledError` 退出，
     不扣额度、不写读取审计，记 `withdrawn_rejected`；
   - 入选且预读已在途 → 直接复用该 outcome/task，每店只读一次（`cache_hit=true`）。
4. **额度时机**：预读入队不扣费，票据**拿到名额**瞬间按当前 phase 判定扣 1；
   排队中晋升为 confirmed 的不扣；读取失败也扣。预读循环以
   “未撤单预读票据总数 ≤ quota”为预算，杜绝超额入队。
5. **失败与名额复用**：未入选坏文件失败只审计、查询仍 200，名额读完即释放，后续
   读取继续；入选店失败 → 502；维表失败 → 撤排队票据、取消在途读取并归还全部名额。
6. **回包审计**：每次实际读取带 `enqueue_offset_ms/start_offset_ms/queue_wait_ms/
   duration_ms`；顶层 `withdrawn_reads` 列改判，`concurrency` 给闸门
   `max_concurrency/active/waiting/total_acquired/total_cancelled/max_active_seen`。
7. **动态控制**：`PUT /control/read-concurrency` 可运行时调上限并立即派发排队者
   （持久配置仍以 Compose 环境变量为准），便于在 `/docs` 切换争用强度。

## 四、实测结果（2026-12-07，本机 uvicorn 实跑）

### 4.1 自动化测试

```
python3 -m pytest tests/ -q
21 passed
```

### 4.2 运行中服务并发自测（`scripts/selftest_concurrency.py`，14/14 PASS）

- **并发争用**：上限临时设 1，同时发华东/华北/华南三个查询（共 8 次明细读取），
  墙钟 **1044ms**（串行化特征明显），回包 `concurrency.max_active_seen=1`，
  最大排队 **907ms**，证明所有请求的读取被同一闸门限流；
- **等位晋升**：shard1 延迟 120ms、shard0 延迟 900ms、上限 1，S008 预读排队
  **120ms** 后随 shard1 到达被晋升，最终读取 `phase=confirmed, quota_charged=false,
  queue_wait_ms≈159ms`（沿用原票据，无二次读取）；
- **等位撤单**：同场景 S002/S004/S006 排队中被确认排除，出现在 `withdrawn_reads`
  且 `quota_charged=false`，`detail_reads/attempts` 中无这些店的读取记录；
- **失败后名额复用**：维表迟到 700ms + S007 坏文件，S007 预读失败仍扣额度
  （`ok=false, quota_charged=true`），闸门 `active/waiting` 归零、
  `total_acquired` 从 30 增至 38，后续读取全部拿到名额，查询 200、销售额不变；
- **502 不泄漏名额**：S003 入选失败 → 502 后闸门 `active=0, waiting=0`，
  紧随的华北查询正常 200。

### 4.3 旧演练矩阵回归（`scripts/drill_matrix.py`，7/7 PASS）

`dim_late` 额度矩阵 q=0..6 全部 200，经验拐点仍为 **q\*=3**（~1501ms，维表屏障
下限）；入选失败 502、预读失败扣额度、未入选坏文件无害、分片失败 502、基线成功
等核对全部通过；华东合计销售额仍与地面真值 **770936.28** 分毫不差。新调度下
`attempts` 额外带出排队时间（例：S003 预读 `queue_wait_ms≈320ms`）。

## 五、待补项 / 已知限制

1. **Compose 未在本沙箱实跑**（无 Docker 守护进程）；需在 Docker 环境补
   `docker compose config` + build/up 冒烟，并可加一条 CI 校验。
2. **闸门为单进程 asyncio 信号量模型**：多 uvicorn worker/多副本之间不共享上限；
   跨进程限流需换 Redis/外部信号量，当前定位为单进程演练。
3. **线程池容量未纳入闸门**：真实读盘走默认 `asyncio` 线程池，极端并发下线程池排队
   与读名额是两层队列；如需精确模拟磁盘队列，应自定义受限线程池并与闸门统一。
4. **候选排序仍按文件名**：预读先后未结合分片归属/地区概率/历史热度；华南实验已
   表明排序显著影响有效预读率，值得优先演进。
5. **动态调上限为内存态**：`PUT /control/read-concurrency` 重启失效，持久配置以
   Compose 环境变量为准；控制面无鉴权，仅限本地演练。
6. **金额用 float 求和**：当前规模与生成端同序求和核对一致；生产建议 Decimal/整数分。
7. **压测覆盖有限**：测试以功能语义与确定性时序为主，长时间高压、票据泄漏的长稳
   测试可再补（闸门已暴露累计计数便于断言）。

## 六、复现实验的命令

```bash
# 方式一：Docker Compose（在有 Docker 的环境）
python3 scripts/generate_data.py
docker compose up --build -d drill-api          # 上限由 DETAIL_READ_CONCURRENCY 配置
python3 scripts/selftest_concurrency.py http://localhost:8000
python3 scripts/drill_matrix.py http://localhost:8000
# 浏览器打开 http://localhost:8000/docs

# 方式二：本机（本次报告即由此方式实测）
python3 -m pip install -r requirements.txt
python3 scripts/generate_data.py
python3 -m pytest tests/ -q
DETAIL_READ_CONCURRENCY=2 python3 -m uvicorn app.main:app --host 127.0.0.1 --port 8000 &
python3 scripts/selftest_concurrency.py http://127.0.0.1:8000
python3 scripts/drill_matrix.py http://127.0.0.1:8000
```
