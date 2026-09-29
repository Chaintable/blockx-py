# blockx-py API 参考

> ChainTable blockX Python SDK —— 任务层 API 文档。
> 一个 Task = 一个 CallConfig（算什么）+ 一个 ResultHandler（结果怎么处理）。
> 只想跑一条「源表 → 函数 → 目标表」的流水线，直接看 [`Pipeline`](#pipeline--trigger--source_row--上层封装推荐)，
> 底下这些手搭的东西都不用碰。

---

## 顶层导出 (`blockx`)

```python
from blockx import (
    SOURCE_ROW,                 # params 里的「源表行」占位符
    BlockTableCallConfig,       # 实时：在某 block 上按 trigger 源表跑函数
    InputsCallConfig,           # 批处理 / dry-run：一批 positional args 批量跑
    BlockBundleCallConfig,      # 回填：按 bundle（1000 块）跑
    BlockBundleCallConfigTemplate,
    BlockTableWriteHandler,     # 结果写入 L2 块表（block= 单块 / block_bundle= 一个 bundle）
    NormalTableWriteHandler,    # 结果写入 L1 普通表
    TimeTableWriteHandler,      # 结果写入时间表（id/time_at/value 时序点）
    ReturnValueHandler,         # 结果直接回传（不写表）
    TaskBuilder, Task, TaskResult,
    Function,                   # 业务函数封装
    backfill_block_bundles, BackfillSummary,    # 按 bundle 区间批量回填
    bundle_height_range,        # bundle 号 ↔ 高度区间
    Pipeline, Trigger, BackfillResult,          # 上层封装
)

# worker 函数体内的同步子调用：function.call("space.name", *args, timeout=5)
from blockx import function

# 数据来源 / 区块对象来自 blockdb-py（公共 API 全部从包根导入）
from blockdb import BlockTable, Block, Table, Subscribe, Aligned

# 底层 dispatcher（进阶 / 定制化才用）
from blockx._grpc_client import blockx as c
```

---

## `BlockTableCallConfig` — 实时区块任务配置

```python
from blockx import BlockTableCallConfig, SOURCE_ROW
```

### `BlockTableCallConfig(block=None, triggerSources=None)`

| 参数 | 类型 | 说明 |
|------|------|------|
| `block` | `Block \| dict \| None` | 当前区块信息 |
| `triggerSources` | `list[dict]` | 源表 + 转换函数配置列表 |

**`triggerSources` 每项的字段：**

| 字段 | 类型 | 说明 |
|------|------|------|
| `table` | `BlockTable \| str` | 源表（取 `.name` 或 str 原值作为 table_id） |
| `func` | `callable \| Function \| str \| None` | 转换函数（callable 自动抓源码并补 `_ = <函数名>` 别名；str 当 functionId） |
| `functionId` | `str` | 直接传 functionId（可替代 func） |
| `code` | `str \| dict` | 直接传源码（可替代 func），dict 形如 `{"sourceCode": "..."}` |
| `params` | `list` | 函数位置参数；源表行的位置写 `SOURCE_ROW`（老写法 `"${表名}"` 仍有效） |
| `operator` | `Operator \| dict \| str` | Operator 预处理管道（可选），对象直接传即可 |

### 方法

| 方法 | 返回 | 说明 |
|------|------|------|
| `to_dict()` | `dict` | 序列化为 wire schema |
| `to_proto_config()` | `bytes` | 序列化为 JSON bytes（`datetime` → RFC3339，`bytes` → `0x<hex>`） |
| `to_proto_type()` | `str` | 返回 `"BlockTableCallConfig"` |

```python
src = BlockTable("chain.trace.eth")
cc = BlockTableCallConfig(block=block, triggerSources=[
    dict(table=src, func=to_token_transfer, params=[SOURCE_ROW, "eth"]),
])
```

---

## `InputsCallConfig` — 批处理 / dry-run 配置

```python
from blockx import InputsCallConfig
```

### `InputsCallConfig(func=None, callList=None)`

| 参数 | 类型 | 说明 |
|------|------|------|
| `func` | `callable \| Function \| str` | 业务函数（解析规则同 `BlockTableCallConfig.func`） |
| `callList` | `list[list]` | 每行一组 positional args |

wire 字段是 `function`（不是 `functionId`），序列化时做了一次重命名。

> ⚠️ **它默认路由到 bundle 集群**（见 [`Task.submit` 的 `cluster`](#tasksubmitpoll_intervalnone-timeoutnone-ttl_msnone-use_watchnone-clusternone--taskresult)），
> 所以配 `BlockTableWriteHandler` 时要传 `block_bundle=n`——传 `block=` 是 block 集群那套
> 写入实现的形状，发到 bundle 集群服务端会等所有 call 都算完才在 writer 阶段拒，白烧一遍算力
> （SDK 提交前会先 `ValueError` 拦下）。真要逐块写就显式 `submit(cluster="block")`；
> 配 `ReturnValueHandler` 则自动走 block 集群，不用管。

---

## `BlockBundleCallConfig` / `BlockBundleCallConfigTemplate` — 回填任务配置

```python
from blockx import BlockBundleCallConfig, BlockBundleCallConfigTemplate
```

### `BlockBundleCallConfigTemplate(triggerSources=None)`

`backfill_block_bundles` / `Pipeline.backfill` 用的配置模板，不含 bundle 号；框架对每个 bundle 调
`for_bundle(n)` 注入号码，**纯本地操作、不做任何 IO**。

**`triggerSources` 条目键：**

| 键 | 必填 | 说明 |
|----|------|------|
| `table` | ✅ | trigger 表名（`str` 或有 `.name` 的对象） |
| `code` / `func` | ✅ | inline function 源码串（`def _(record): ...`）或 callable / functionId |
| `params` | ✅ | 参数列表，源表行的位置写 `SOURCE_ROW`（或 `f"${{{trigger_table}}}"`） |
| `operator` | ❌ | `blockdb.operator.filter(...)` 过滤条件，原样透传给后端执行 |

### `BlockBundleCallConfig(number=None, triggerSources=None)`

`for_bundle(n)` 之后的样子（多一个 bundle 号）；只想单发某一个 bundle 的 task 时可以直接构造它。

wire schema：

```json
{"blockBundle": {"number": 10},
 "triggerSources": [{"tableId": "chain.block.op", "function": "", "code": {"sourceCode": "..."},
                     "param": ["${chain.block.op}"], "operator": {"relations": [...]}}]}
```

> 每条 triggerSource 只报**源表身份**（`tableId`），blockx 后端按 `(tableId, blockBundle.number)`
> 自己解析该 bundle 的数据文件。**SDK 不碰 S3** —— 早期版本由 SDK 用 iceberg 解析出 parquet 路径塞进
> `bundleBucket`，那条路（连同 SDK 侧的预解析、Spark 预过滤）已整体下线。

---

## `BlockTableWriteHandler` — 写 L2 块表结果处理器

```python
from blockx import BlockTableWriteHandler
```

### `BlockTableWriteHandler(targetTable=None, block=None, block_bundle=None, debug=None)`

| 参数 | 类型 | 说明 |
|------|------|------|
| `targetTable` | `str \| BlockTable` | 写入目标表名 |
| `block` | `Block \| dict \| None` | 单块写：区块信息，锚定写入高度 |
| `block_bundle` | `int \| None` | bundle 写：bundle 号 |
| `debug` | `bool \| None` | 调试开关（None 时读 `BLOCKDB_DEBUG` 环境变量） |

一个协议名对应服务端两套写入实现（按 worker 部署形态装配），**config 形状必须跟集群走**：

| 传法 | 落哪个集群 | 服务端行为 |
|---|---|---|
| `block=<Block>` | block | 逐块写，更新该块的共识高度 |
| `block_bundle=<int>` | bundle | 调 blockdb `UpsertBlockBundle`：一次原子更新该 bundle 的共识高度区间与 bundle hash |

`block` 与 `block_bundle` **互斥**，两个都传当场 `ValueError`；两个都不传是**模板态**——
`backfill_block_bundles` / `Pipeline` 拿它逐 bundle 调 `for_bundle(n)`（或逐块 `for_block(blk)`）
实例化，模板直接提交会报错而不是发出一份服务端拒收的 config。

> ⚠️ **bundle 写按设计不发订阅事件**（只有逐块 `upsert_block` 才发）。所以下游如果靠 `Subscribe` /
> `Aligned` 驱动，回填过的高度它收不到，得自己按高度补。

`to_proto_type()` → `"BlockTableWriteHandler"`。

---

## `ReturnValueHandler` — 结果回传处理器

不写表，把 function 全部返回值收集到 `PluginResult.result` 回传给客户端。dry-run / 探查用。

> ⚠️ 只有 block 集群的 worker 注册了这个 plugin，所以带它的 task **一律路由到 block 集群**（哪怕
> config 是 CallList）；`backfill_block_bundles` 传它会**当场 `ValueError`**——回填必须用写表 handler。

---

## `NormalTableWriteHandler` — 写普通表（L1）结果处理器

```python
from blockx import NormalTableWriteHandler
```

把 function 返回的 dict 异步批量 upsert 进一张**普通表（L1）**。补齐 trigger 是 block table、
目标是普通表的链路（`BlockTableWriteHandler` 只能写 block table / L2）。不需要 `block`。

### `NormalTableWriteHandler(targetTable=None, condition=None, debug=None)`

| 参数 | 类型 | 说明 |
|------|------|------|
| `targetTable` | `str \| Table` | 写入目标普通表名 |
| `condition` | `tuple \| dict \| None` | 可选条件更新策略；不传则普通 upsert（按 id 覆盖） |
| `debug` | `bool \| None` | 调试开关（None 时读 `BLOCKDB_DEBUG` 环境变量） |

**`condition` 写法**（任选其一）：

```python
condition=("first_seen_at", "UpdateIfSmaller")            # tuple
condition={"column": "first_seen_at", "policy": "UpdateIfLarger"}  # dict
```

- policy 取 `UpdateIfSmaller` / `UpdateIfLarger`；兼容 `if_smaller` / `if_larger` / `smaller` / `larger`。
- 列不能为空、不能是主键 `id`；非法值在**构造时**即抛 `ValueError`。
- 序列化时 `condition` 仅在传了的情况下出现在 wire JSON 里（不传则字段完全缺席）。
- 与 blockdb-py `Table.upsert_rows(condition=...)` 是同一套语义。

`to_proto_type()` → `"NormalTableWriteHandler"`。

---

## `TimeTableWriteHandler` — 写时间表结果处理器

```python
from blockx import TimeTableWriteHandler
```

把 function 返回的**时序点**写进一张**时间表**（blockdb-py 的 `TimeTable`：记录某个 id 的值
沿物理时间的变化，而不是沿区块高度）。

### `TimeTableWriteHandler(targetTable=None, debug=None)`

| 参数 | 类型 | 说明 |
|------|------|------|
| `targetTable` | `str \| TimeTable` | 写入目标时间表名 |
| `debug` | `bool \| None` | 调试开关（None 时读 `BLOCKDB_DEBUG` 环境变量） |

两边集群都注册了它，**config 完全一样**（没有 block / bundle 身份，也就没有模板态），走哪条
写入路径由集群决定、调用方不用管：

| 集群 | 服务端行为 | PluginResult |
|---|---|---|
| block | 一次 `TimeWriteService.UpsertTimeRows(sync=false)` | `{written_rows, finish_time}` |
| bundle | 一个 BatchWrite `time_upsert` job（Init → PUT → Commit） | `{written_rows, finish_time, job_id}` |

**没有 `condition` / `sync` / `writeMode` / `timeAt` 这些配置**：时间表的 BatchWrite strategy
不支持条件更新，写入方式跟集群走，时间属于每一行数据而不属于 handler。

**行契约在 function 的返回值上**，服务端在写任何东西之前统一校验
（blockx `internal/plugin/event/batchwrite.ValidateTimeUpsertRow`）：

```python
return {"id": "0xabc", "time_at": "2026-08-31T10:15:00Z", "value": 123.45}   # 一行
```

- 每行**恰好** `id` / `time_at` / `value` 三个字段，且都非 `null`；
- `time_at` 必须是 **RFC3339 字符串**（`"2026-08-31T10:15:00Z"`），epoch int / datetime 会被拒；
- `value` 必须是 JSON 数字；
- **一个 task 的所有行必须是同一个 `time_at`**——block 集群拿第一行的时间填到 request 上，
  某一行不一致整个 task 失败（两边集群实测都是 `PLUGIN_FAILED`，写之前就拦下）。一个 task
  只表达一个时间点，多个时间点拆成多个 task。
- 返回 `None` = 这次 call 没有输出；一个 task 所有 call 都没输出则直接成功，不调 BlockDB。
- 多带字段是契约里唯一「没人拦」的违规：bundle 按表 schema 编码直接丢掉，实时路径实测也是忽略
  （prod 实测 2026-09-03，两条路都写成功）。但这不是协议的一部分，别依赖，老实只返回三个字段。

> ⚠️ **成功 ≠ 点已按原样存下**：服务端还会按**数据年龄**分桶（3 天内按分钟、100 天内按小时、更早
> 按天），同一个桶只留 `time_at` 最大的那个点。所以回填老数据分辨率会被静默吃掉。真实结果看
> `<表>._write`。

`to_proto_type()` → `"TimeTableWriteHandler"`。

---

## `TaskBuilder` / `Task` — 任务构造与提交

```python
from blockx import TaskBuilder, Task
```

### `TaskBuilder.build(call_config, handler) → Task`

静态方法，组装 call_config + handler 为 `Task`。`task_id` 内部 uuid4 生成，不暴露给用户。

### `Task`

| 属性 | 类型 | 说明 |
|------|------|------|
| `task_id` | `str` | 内部生成的 uuid（每次 build 全新） |
| `call_config` | 鸭子类型 | 要求 `to_proto_type()` / `to_proto_config()` |
| `handler` | 鸭子类型 | 同上 |

### `Task.submit(poll_interval=None, timeout=None, ttl_ms=None, use_watch=None, cluster=None) → TaskResult`

提交任务并等待终态返回。

| 参数 | 类型 | 默认值 | 说明 |
|------|------|--------|------|
| `poll_interval` | `float \| None` | None | 降级轮询时的间隔（秒） |
| `timeout` | `float \| None` | None | **任务在 worker 上的执行上限（秒）** → `TaskInput.task_timeout_ms`，由 worker enforce（到点 kill、返回 `TIMED_OUT`）。**不是客户端等待时长**；None = worker 默认。上限受 worker `maxTaskTimeoutMs` 限制（当前部署 8h），超限被拒（`InvalidArgument`） |
| `ttl_ms` | `int \| None` | None | slot TTL（毫秒） |
| `use_watch` | `bool \| None` | None | 是否用 `WatchTasks` stream（异常 / 流意外结束自动降级轮询） |
| `cluster` | `str \| None` | None | 抢 slot 走哪套 coordinator，见下 |

**执行流程：** `Coordinator.ReserveWorkerSlot` → `Worker.SubmitTask` → `Worker.WatchTasks`
（兜底 `GetTaskResult` 轮询）。抢不到 slot 会一直退避重试（slot 耗尽是暂时状态，不算失败），
期间往 stderr 打排队提示。

**`cluster` 自动判定**（`_route_cluster`）：

| 条件 | 落到 |
|------|------|
| handler 是 `ReturnValueHandler`（结果要回传客户端） | `block` |
| `BlockTableCallConfig`（实时 / 单块） | `block` |
| `InputsCallConfig` / `BlockBundleCallConfig` | `bundle`（回填集群） |
| 其它 / 未知 | `bundle` |

显式传 `cluster="block"` / `"bundle"` 可覆盖。

> ⚠️ 旧签名里的 `coordinator_addr` / `worker_addr` **已移除**：worker 地址由 coordinator 在分配 slot
> 时给出，SDK 不再暴露「直连 worker」那条路径。

### `await Task.submit_async(timeout=None, cluster=None, gate=None) → TaskResult`

`submit` 的异步版，语义相同但不占线程（一个在飞 task 一个协程）。回填批量提交走它。
`gate` 是只给「抢 slot」限流的闸门（`SlotGate`），None = 不限。

### `Task.to_dict() → dict`

序列化整个 task 结构（`{task_id, functionCallConfig, resultHandler}`）。

---

## `TaskResult` — 任务结果

| 属性 | 类型 | 说明 |
|------|------|------|
| `task_result.success` | `bool` | 是否成功 |
| `task_result.failure_code` | `str` | 失败码 |
| `task_result.retryable` | `bool` | 是否可重试 |
| `handler_result` | `dict \| list \| bytes \| None` | 结果处理器的 plugin payload（UTF-8 JSON 的 bytes 自动 `json.loads`） |
| `error` | `str \| None` | 等价于 `failure_code` 的便捷字段；成功时 `None` |
| `raw` | `Any` | 原始 gRPC 响应 |

**handler_result 匹配规则**：先按 `plugin_name == handler.to_proto_type()` 匹配（task 没 handler 时
回退常量 `"BlockTableWriteHandler"`）；没匹配上取 plugins 列表第一项的非空 payload。

> ⚠️ `success` 只代表 worker 受理并跑完了这个 task，**写库是后台异步的**——这一刻数据不一定已经进表。
> 真实落库进度看目标表的 `_write` 表。

---

## `Function` — 函数封装 & `function.call` — 子调用

```python
from blockx import Function, function
```

### `Function(source_code=None, function_id="", name="", mode="inline")`

| 参数 | 类型 | 说明 |
|------|------|------|
| `source_code` | `str \| None` | 内联函数源码；worker 入口约定为 `_` |
| `function_id` | `str` | 远端已注册 functionId（Function service 上线后用） |
| `name` | `str` | 函数名（当前仅作元信息保存） |
| `mode` | `str` | 目前仅支持 `"inline"`，其它值抛 `NotImplementedError` |

`to_trigger_dict()` → `{"functionId": <id>}`，有源码时再带 `"code": {"sourceCode": <src>}`。
`source_code` 和 `function_id` 至少传一个，否则 `ValueError`。

### `function.call(function_id, *args, timeout=5.0) → Any`

同步执行一个已注册的 function，返回它的返回值；失败抛 `FunctionInvokeError`
（带 `code` / `message` / `retryable` / `call_id`）。

- 在 **worker 里**跑（`BLOCKX_EXECUTOR_RUNTIME=1`）：走同一个 task 内的子调用，留在同一棵 task tree
  里，不重新发 RPC；deadline 继承，**不可放宽**。
- 在本地 / notebook 里跑：走 sync-invoker RPC。

```python
from blockx import function
result = function.call("yangzichao.zctest4", record, "eth", timeout=5)
```

---

## `backfill_block_bundles` — 批量 bundle 回填

```python
from blockx import backfill_block_bundles
```

对 `[start_bundle_id, end_bundle_id]` 闭区间逐 bundle 提交 task：**一个 bundle 一个协程**（不占线程），
抢不到 slot 就无限退避、不失败——真实并发自动等于「后端此刻给得出的 slot 数」。
单 bundle 失败自动重试，跑完返回 `BackfillSummary`。

```python
backfill_block_bundles(
    start_bundle_id: int,
    end_bundle_id: int,
    config: BlockBundleCallConfigTemplate,
    handler,                             # 落 L2 用 BlockTableWriteHandler(targetTable=...)
                                         #   —— 不带 block_bundle 的模板态，逐 bundle for_bundle(n)
                                         # 落 L1 用 NormalTableWriteHandler
                                         # 落时间表用 TimeTableWriteHandler
    *,
    retry: int = 2,
    timeout: float | None = None,
    progress = None,
    abort_if_first_fails: bool = True,
    concurrency: int | None = None,      # DEPRECATED，默认不设上限
) -> BackfillSummary
```

| 参数 | 默认值 | 说明 |
|------|--------|------|
| `retry` | `2` | 单 bundle **当场**重试次数（最多尝试 3 次）。`Pipeline.backfill` 传 0，它是整段跑完再统一扫 |
| `timeout` | `None` | 单 task 在 worker 上的执行上限（秒），worker enforce；不是客户端等待时长 |
| `progress` | `None` | None = 默认进度打到 **stdout**（每约 1% 一行，带 elapsed / 速率 / ETA / 预计完成时刻）；`callable(done, total, bundle_id, ok)` = 自定义；`lambda *a: None` = 静默 |
| `abort_if_first_fails` | `True` | 第一个 bundle 重试后仍失败就整段中止（第一个就挂基本是配置问题，别让后面几百个撞同一堵墙）。传 False 恢复「收集失败继续跑」 |
| `concurrency` | `None` | **已废弃**：默认不设上限。以前那个 200 天花板是客户端线程 / pid 额度，改协程后不存在了。显式传值仍生效，但只会限得比后端能给的更少 |

### `BackfillSummary`

```python
summary.total            # int      总 bundle 数
summary.succeeded        # int      已提交成功数
summary.failed           # int      失败数
summary.failed_bundles   # list[int]
summary.failure_codes    # Counter  失败码分布
summary.failure_details  # list[BackfillFailure]  (bundle_id, code, message)
summary.written_rows     # int      worker 报告的写入行数汇总
summary.wall_seconds     # float
summary.ok               # bool     failed == 0
print(summary)           # 人读摘要
```

> ⚠️ 汇总里说的是「**已提交**」：task 成功只代表 worker 受理了这段活儿，写库是后台异步做的。
> 真实进度到前端 table 页面看目标表的 `_write` 表。

> ⚠️ **开跑前确认上游的 S3 副本是最新的**：回填读的是 trigger 表的 S3 副本（现在由后端解析），
> 而副本是异步同步的；上游刚写入 / 刚修复后需等约 1 小时，或内部确认副本水位后再跑。

---

## `bundle_height_range` — bundle 号 ↔ 高度区间

```python
from blockx import bundle_height_range

bundle_height_range(0)    # → (0, 0)
bundle_height_range(1)    # → (1, 1000)
bundle_height_range(2)    # → (1001, 2000)
bundle_height_range(100)  # → (99001, 100000)
```

闭区间。规则：`bundle=0` 仅含高度 0；`bundle=N`(N≥1) → `((N-1)×1000+1, N×1000)`。

---

## `Pipeline` / `Trigger` / `SOURCE_ROW` — 上层封装（推荐）

```python
from blockx import Pipeline, Trigger, SOURCE_ROW
```

把「CallConfig + Handler + Task + 订阅 + 对齐 + bundle 换算」整套包起来：一条「源表 → 函数 → 目标表」
的流水线只用两个动词，bundle / 集群 / slot / watch / 并发都不用管，你只管区块高度。

```python
pipe = Pipeline(
    triggers=[Trigger(table="chain.trace.op", func=to_token_transfer,
                      params=[SOURCE_ROW, "op"])],
    target_table="token.token_transfer.op",
    # depends=["token.token.op"],        # 可选：函数里要点查、需高度对齐的严格依赖表
    # condition=("ts", "if_larger"),     # 可选：写 L1 普通表时的幂等条件
    # readiness=Committed,               # 默认 RowsReady：上游一"可读"就提交任务，不等落库
)

pipe.backfill(block_start=25_000_001, block_end=25_100_000)   # 历史回填
# pipe.update()                                               # 实时，长驻不退出
```

### `Pipeline(triggers, target_table, depends=None, condition=None, readiness=RowsReady)`

| 参数 | 说明 |
|------|------|
| `triggers` | `list[Trigger]`（或等价 dict），至少一个。`Trigger(table, func=None, params=None, operator=None, code=None)` |
| `target_table` | 目标表名。**是 L2 块表、时间表还是 L1 普通表自动判定**（`_target_kind`），内部选对应 handler（`BlockTableWriteHandler` / `TimeTableWriteHandler` / `NormalTableWriteHandler`）。写时间表时函数要返回 `{id, time_at, value}` 点 |
| `depends` | 严格依赖的上游表——不触发函数、也不当入参，但函数会在 worker 里点查它，**它没就绪的高度一律不处理**。实时段由 `Aligned` 的 `strict_align` 把关；回填 / 补块段和 trigger 源一起纳入高度门槛 |
| `condition` | 只在写 L1 普通表时有意义，透传给 `NormalTableWriteHandler`（写块表 / 时间表都没有条件更新，忽略） |
| `readiness` | `RowsReady`（默认，早读）：上游块一"可读"就提交任务，不等它落库，早几百毫秒；`Committed`：只等落库。都从 blockdb 导入：`from blockdb import Committed, RowsReady`（或 `Readiness.Committed`）。见下方说明 |

> **两栖表**：同一张表可以既在 `triggers` 又在 `depends`（既要它的新行触发、又要在函数里点查它自己
> 处理好的历史行）。两个位置职责不同，写一边不顶另一边。**要求 blockdb-py >= v0.1.23**。

> **早读（`readiness=RowsReady`，默认）**：上游会先通知"这块可读了"、几百毫秒后再通知"落库了"，按先到的那个提交任务。
> `readiness` 是从 `early_read` 硬改名来的，**blockdb-py 要同步升到带 `readiness` 的版本**，老版本上 `update()` 会直接报错。
>
> 早读**不放宽依赖检查**：`depends` 里的表仍然卡在共识高度上（`Aligned` 的 Check B 只认落库事件），
> 所以一个高度还是要等所有声明的 depends 都落库才处理，函数里读它们和以前一样安全。
>
> 它变大的是另一个窗口：函数要是读了**没写进 `depends`** 的表，它本来就在跟上游抢跑，提前几百毫秒
> 只会抢得更凶。**函数读谁就把谁写进 `depends`**——这条一直是前提，不是早读新加的要求。拿不准的管线
> 传 `readiness=Committed` 关掉。
>
> 收益落在哪：depends 落后的管线一点收益没有（Check B 照样拦着），既是 trigger 又是 depends 的表也
> 没有（它自己的水位还是只认落库）。**完整收益只有单触发、无 depends 的管线拿得到**。

### `Pipeline.backfill(block_start, block_end=None, *, progress=None) → BackfillResult`

- **精确到高度**：整段 bundle 用 bundle task 跑（快），首 / 尾不满一个 bundle 的零头用 block task
  跑（慢但精确，不会多算区间外的高度）。
- `block_end` 不填 = 上游的**严格共识高度**（trigger + depends 取 min）；填得比它高直接 `ValueError`，
  一个 task 都不提交。起点也不能低于相关表的 `start_height`（target / 各上游 / `chain.block.<链>`
  三方取 max）。
- **失败不在中途重试**：先记下来，整段跑完歇 30 秒再统一扫最多 2 轮，救回多少都会打印。写入幂等，
  成功过的不会重跑。
- 并发 / 重试 / timeout 不暴露给用户（用内部默认）。进度与汇总自动打印，平时不用接返回值。

```python
result = pipe.backfill(block_start=25_000_001, block_end=25_100_000)

result.ok             # bool  是否全部提交成功
result.written_rows   # int   worker 报告的写入行数（bundle 段 + 首尾 block 段）
result.done_blocks    # int   已提交的块数
result.failed_ranges  # [(lo, hi, code, message), ...] 失败的高度区间，按高度升序

for lo, hi, code, msg in result.failed_ranges:
    pipe.backfill(block_start=lo, block_end=hi)   # 重跑（写入幂等，重跑安全）
```

### `Pipeline.update(*, l1_lookback_s=...)`

实时，**长驻不退出**。分两段且**单向**：

1. 【补块】只在开跑时跑一次，把 target 追到上游共识（block task 逐块补，洞驱动：已覆盖的段整段跳过）。
   速度按块的新旧定：**24 小时内的块取「3 倍出块速度」和「每 0.5 秒一块」中较快的**，更早的块为 2 倍出块速度；
   同时跑几块 = 目标速度 × 实测单块耗时（至少 1、上限 32，blockdb 写队列满时自动减半）。例：eth 近 24h 约 2 块/秒，
   hood 近 24h 约 30 块/秒。预计追平要超过 30 分钟时会打印一条 `pipe.backfill(...)` 建议，
   **但照常继续补**，不会留洞；另开的 backfill 补上的段下一轮重扫时自动跳过。
2. 【实时】追平后转 `Subscribe`，**从此一直实时、不再回到补块段**。流断了就重连。实时的块都算「24 小时内」，按上面的近期速度。

- **实时段顺带补洞**（独立后台线程，不占实时主线程）：每 1 分钟扫一次 target 的 `_height`
  （跳过最近 1 分钟，`_height` 登记比写入晚约 20s），**大洞小洞都补**，从低往高，
  **速度规则和补块一样**（24 小时内的洞取 3 倍出块速度 / 每 0.5 秒一块中较快的，更早的 2 倍），但只用实时没占满的并发名额。
  按这个速度补要超过 30 分钟的大洞，另外打印 `pipe.backfill(...)` 建议
  （洞在缩小时不再提示，连续 3 轮没缩小再提示一次）。失败下次扫描再试、不影响实时；
  **补洞永远不放弃**：同一高度连续 3 轮失败（含 `chain.block` 缺块）后改为每 5 分钟重试一次，
  每次失败都打印 `⚠` 提示（错误码 + 次数），直到补上为止（补上时也会打印一行）。
- **实时段积压**：同一时刻最多只把"并发上限"个块交给执行器；上游成段逐块补写时事件会远快于出块（hood 实测约 100 个/秒），
  内存里最多存 1000 个事件，超出的只记高度，有空位时再按高度从低到高去 `chain.block` 取出来补，重新订阅也不丢；
  积压也按近期速度（3 倍出块速度 / 每 0.5 秒一块中较快的）来消化。
- 实时段看到高度一跳一大截是正常的：bundle 写按设计不发订阅事件。
- L1 / 时间表 target 没有高度进度，跳过补块直接进实时（`start_at = now - l1_lookback_s`，默认 20min）。
- 全程自动打印状态：在补块还是实时、处理到哪个高度、闲着时在等谁。

---

## 调试模式（debug）

通过环境变量 `BLOCKDB_DEBUG=1`（`1 / true / yes / on` 均可）开启，与 blockdb-py 共用同一开关
（notebook 前端的 debug 开关也是它）。开启后 worker **不再真正写目标表**，而是把「会写什么」
（目标表、行数、样本行）作为调试日志送进日志通道。读 / 算逻辑照常跑。

```bash
export BLOCKDB_DEBUG=1
```

三个写表 handler（`BlockTableWriteHandler` / `NormalTableWriteHandler` /
`TimeTableWriteHandler`）还各自收一个 `debug=True|False|None`：不传跟随环境变量，传了以参数为准。

blockdb 侧被拦下的是 7 个写操作（`upsert_rows` / `batch_upsert_rows` / `upsert_block` /
`upsert_block_bundle` / `batch_upsert_block_bundle` / `upsert_time_rows` / `delete_rows`），
日志写进 env `TABLE_WRITE_FIFO_PATH` 指向的 FIFO。

---

## 底层 Dispatcher（Coordinator / Worker）

```python
from blockx._grpc_client import blockx as c
```

> 进阶接口——日常用 `Task.submit()` 或 `Pipeline` 就够了。需要定制超时、独立观察 worker 状态、
> 或调试 fixture 时才直接调。

| 函数 | 返回 | 说明 |
|------|------|------|
| `c.reserve_worker_slot(task_id, timeout=..., retry_interval=..., cluster="block")` | resp（含 `worker_addr` / `slot_id`） | 连 Coordinator 拿 slot。**slot 耗尽（空 `slot_id` / `RESOURCE_EXHAUSTED`）会一直退避重试、不受 `timeout` 约束**；只有 coordinator 真出问题才在 `timeout` 内有限重试 |
| `c.submit_task(task_input, slot_id, slot_worker_addr=None)` | resp | 把 `TaskInputDTO`（或已是 pb2 的 `TaskInput`）提交给 Worker |
| `c.get_task_result(task_id, slot_worker_addr=None)` | `GetTaskResultResponse` | 单次拉结果 |
| `c.watch_tasks(task_ids, rpc_timeout=None, slot_worker_addr=None)` | stream of `TaskUpdate` | server-streaming，遇 `is_terminal / SUCCEEDED / FAILED` 终止 |
| `c.submit_and_wait(task_input, poll_interval=None, timeout=None, ttl_ms=None, use_watch=None, cluster=None)` | `GetTaskResultResponse` | 上面这些的组合，即 `Task.submit()` 的底层实现 |
| `await c.submit_and_wait_async(task_input, timeout=None, cluster=None, gate=None)` | `GetTaskResultResponse` | 异步版，回填批量提交走它 |

> 旧的 `c.request_task_slot`（跳过 Coordinator 直连 Worker 申请 slot）**已移除**，slot 一律由
> coordinator 分配。

### `TaskInputDTO`

`Task._to_dto()` 产出的 dataclass：

```python
TaskInputDTO(
    task_id: str,
    function_call_config: _ConfigDTO(type: str, config: bytes),
    result_handler:      _ConfigDTO(type: str, config: bytes),
)
```

real 路径在 grpc_client 层把 DTO 转 `blockx_pb2.TaskInput`；上层只持有 dataclass DTO，不依赖 pb2。

---

## 实时 vs 回填 对照

| 维度 | 实时 | 回填 |
|------|------|------|
| 输入 | `Subscribe.listen()` 推区块 | 按 bundle 号切分（1 bundle = 1000 块） |
| CallConfig | `BlockTableCallConfig` | `BlockBundleCallConfig(Template)` |
| Handler | `BlockTableWriteHandler(block=)`（写 L2）/ `NormalTableWriteHandler`（写 L1）/ `TimeTableWriteHandler`（写时间表） | `BlockTableWriteHandler(block_bundle=)`（写 L2）/ `NormalTableWriteHandler`（写 L1）/ `TimeTableWriteHandler`（写时间表） |
| 集群 | `block` | `bundle` |
| 单 task 触发 | 一个 block | 一个 bundle |
| 并发 | 单流按 block 顺序 | 一个 task 一个协程（并发上限由后端 slot 决定，客户端不设） |
| 上层封装 | `Pipeline.update()` | `Pipeline.backfill()` |

`InputsCallConfig` 是第三种：手里已经有一批 records 时的小批量验证 / dry-run，不适合大区间回填。

---

## Mock 模式

```python
from blockx._grpc_client import mode
mode.set_mock(True)
```

Mock 下 `task.submit()` 直接返回 success；subscribe 提供假 stream。
