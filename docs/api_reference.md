# blockx-py API 参考

> ChainTable blockX Python SDK —— 任务层 API 文档。
> 一个 Task = 一个 CallConfig（算什么）+ 一个 ResultHandler（结果怎么处理）。
> 只想跑一条「源表 → 函数 → 目标表」的管道，直接看 [`Pipeline`](#pipeline--上层封装推荐)，
> 底下这些手搭的东西都不用碰。
> 每个类 / 方法的完整说明也在 docstring 里：`help(Pipeline.backfill)`。

---

## 顶层导出 (`blockx`)

```python
from blockx import (
    Pipeline, BackfillResult,               # 上层封装（推荐）
    ROW,                                    # args_tmpl 里「源表行」的占位符
    BlockCallConfig,                        # 一个块：逐块任务，block 集群
    BundleCallConfig,                       # 一个 bundle（1000 块）：回填任务，bundle 集群
    BundleCallConfigTemplate,               # 还没填 bundle 号的 BundleCallConfig
    DirectCallConfig,                       # 不读链上数据，直接给参数列表
    BlockTableWriteHandler,                 # 结果写区块表（L2）
    NormalTableWriteHandler,                # 结果写普通表（L1）
    TimeTableWriteHandler,                  # 结果写时间表
    ReturnValueHandler,                     # 结果回传给调用方，不写表
    TaskBuilder, Task, TaskResult,
    backfill_block_bundles, BackfillSummary,
    bundle_height_range,                    # bundle 号 -> 高度区间
)
from blockx import function                 # function.call(...)：同步调用已注册的函数

# 表和订阅来自 blockdb-py
from blockdb import EventTable, StateTable, NormalTable, TimeTable, Subscribe
```

---

## `Pipeline` — 上层封装（推荐）

```python
from blockx import Pipeline, ROW

pipe = Pipeline(
    sources=[{
        "table_id":  "chain.trace.op",
        "func_id":   "token.trace_to_token_transfer",   # 已注册的 function id
        "args_tmpl": [ROW, "op"],                       # ROW 放源行的位置
    }],
    target="token.token_transfer.op",
)
pipe.backfill(start=25_000_001, end=25_100_000)   # 历史回填
pipe.update()                                     # 实时，长驻不退出
```

### `Pipeline(sources, target, requires=None, condition=None, readiness=None)`

| 参数 | 说明 |
|------|------|
| `sources` | 源表和要跑的函数，至少一个。每项和 CallConfig 的 source 同形：`{"table_id", "func_id", "args_tmpl", "operator"?}` |
| `target` | 目标表名（或带 `.name` 的表对象）。是区块表、时间表还是普通表自动判定，据此选写入 handler |
| `requires` | 严格依赖表：不触发、不当参数，但函数里会去查它们，所以没就绪的高度不处理。一张表或一个列表 |
| `condition` | 只对普通表目标有意义：`(列名, IF_SMALLER \| IF_LARGER)`，传给 `NormalTableWriteHandler` |
| `readiness` | `None` = `RowsReady`（上游「可读」就提交，早几百毫秒）；`Committed` = 等上游落库（`from blockdb import Committed`） |

- 一张表可以同时在 `sources` 和 `requires` 里：既用它的新块触发，又要求它的高度已经处理完。
- **函数里读到的表都应该写进 `requires`**。没写的表在 `RowsReady` 下会被抢跑得更厉害；拿不准就用 `Committed`。

### `Pipeline.backfill(start, end=None, *, mode=None, progress=None) → BackfillResult`

回填闭区间 `[start, end]`（区块高度）。

- `end` 不传 = 所有上游（sources + requires）都连续处理到的最高高度。
- 整个 bundle 的部分走 bundle 任务（快），首尾不满一个 bundle 的部分逐块跑（慢但精确）。
- `end` 超过上游已就绪的高度直接 `ValueError`，一个任务都不提交（不然下游会被写成空、标记已处理）。
- `start` 低于表的起始高度会被抬到起始高度，并打印一行说明。
- 范围落到链的 `online_start_height`（从链的 trace 表读，大约一周前）以下时，`start` 自动挪到所在 bundle 的第一个块、`end` 挪到所在 bundle 的最后一个块，并打印扩之后的范围。那以下的块只能整个 bundle 算，逐块任务必失败。管道起点在 bundle 中间时同样从这个 bundle 的第一个块开始，把起点覆盖进去（BlockDB 接受跨起点的 bundle 写入）。`end` 扩完超过上游已就绪的高度时，停在上游已有的最后一个整 bundle，并打印上游就绪后补剩下那个 bundle 要跑的 `pipe.backfill(...)`（硬跑会把目标表那一段写成空的并标记已处理，以后补不回来）。
- 离上游已就绪高度不到 `BUNDLE_HEAD_MARGIN`（10）块的整 bundle 改成逐块跑：表最新的几个高度 BlockDB 还没合并进 bundle。最后一块出块不到 `BUNDLE_HEAD_EXPORT_S`（15 分钟）的整 bundle 也逐块跑：BlockDB 要在 bundle 写满几分钟后才把它导出成湖文件，导出前跑 bundle 任务会报 `bundle file not found`。线以下的 bundle 不受影响。
- 中途失败不重试，整段跑完后统一再扫两轮（因低于 `online_start_height` 被拒的块不重试，重试也必失败）；仍失败的列在汇总里，附可直接重跑的 `pipe.backfill(start=..., end=...)`。
- 首尾逐块段如果 `chain.block.<链>` 缺某个高度，记为 `CHAIN_BLOCK_MISSING` 失败（不会被悄悄跳过）。
- 进度和汇总自动打印，返回值给程序化判断用。
- `mode`（只对写区块表的 Pipeline 有效，否则 `ValueError`）：取值同 `BlockTableWriteHandler`，默认 `direct` 行为不变。
  - 整 bundle：`if_changed` 比较后不同才写，`verify_only` 只比较不写。
  - 逐块部分无法比较：`if_changed` 跑完的表与 `direct` 一样，所以逐块部分照常写；`verify_only` 不写库，所以逐块部分不跑。
  - 返回值 `is_matched`：全部比较过且一致为 `True`，有不一致为 `False`，`direct` 或有没比较到的部分为 `None`；`mismatched_ranges`：不一致的高度区间。
  - 汇总里重跑失败部分的提示带上原来的 `mode`。
  - 开了 debug（`BLOCKDB_DEBUG`）时什么都不写，汇总按「关掉 debug 真跑会怎样」来说；worker 没返回比较结果的 bundle 单独列为没比较，此时 `is_matched` 为 `None`。

### `Pipeline.update(lookback=100)`

实时，长驻不退出。

1. **补块**：启动时先把目标表补到上游共识高度（逐块，速度按块龄定）；补得太慢会提示改跑 `pipe.backfill(...)`，但继续补。
2. **实时**：补齐后转订阅，之后不再回到补块阶段。断流自动重连；漏掉的高度由后台补洞线程每分钟扫一次目标表 `_height` 补上。

- `lookback` 是区块数，重启时重放最近这么多块（写入幂等，重放无副作用）。BlockDB 订阅最多回放 1 小时。慢链上这么多块超过 1 小时时（如 metis），服务端会拒绝订阅；之后的那次重连只重放 1 小时内（留 30 秒余量）的块，并打印一行说明，再往后的重连仍先按原块数订阅。区块表目标裁掉的高度里如果有没处理的，由补洞补上；普通表和时间表目标不会再处理这些高度（不裁的话，服务端会一直拒绝订阅，直到窗口滑过这些高度，结果一样）。
- 普通表 / 时间表目标没有 `_height`，跳过补块直接实时。
- 低于链的 `online_start_height`（从链的 trace 表读，大约一周前；上游全是用户表也按这条线）的块不逐块算：启动补块和实时阶段的补洞都跳过这条线以下的洞，打印要跑的 `pipe.backfill(...)`，线以上的照常补、不报错。洞在，目标表的共识高度就停在洞前，依赖它的下游会一直等，直到用 bundle 回填补上。
- 一个高度连续失败：逐块重试最多 15 分钟后进程退出，由调度重启后的补块阶段补上；函数自身报错（服务端标不可重试）3 分钟就放弃。
- 实时阶段同一高度来了新的块（分叉）：旧块不再重试、它的失败也不让进程退出，改算新块；正在跑的那次不中断。新块自己失败仍按上一条处理。

### `BackfillResult`

| 属性 | 说明 |
|------|------|
| `ok` | 全部提交成功 |
| `done_blocks` | 提交成功的块数 |
| `written_rows` | worker 报告的写入行数 |
| `failed_ranges` | `[(lo, hi, code, message), ...]`，按高度排序 |
| `print(result)` | 人读汇总（backfill 结束时已自动打印） |

> ⚠️ 「成功」= worker 受理并把写入派出去了，写库是后台异步的。真实落库进度看目标表的 `_write` 表。

---

## CallConfig — 算什么

一个 source 的格式：

```python
{
    "table_id":  "chain.trace.eth",   # 源表（表对象也行，取 .name）
    "func_id":   "space.func_name",   # 已注册的 function id
    "args_tmpl": [ROW, "eth"],        # 位置参数；ROW 放源行的位置
    "operator":  op,                  # 可选：blockdb.operator 的 filter / dedup
}
```

| 类 | 构造 | 集群 | 说明 |
|----|------|------|------|
| `BlockCallConfig` | `BlockCallConfig(block_id, sources)` | block | 一个块。`block_id` 是字符串（如订阅事件的 `.block_id`） |
| `BundleCallConfig` | `BundleCallConfig(bundle_id, sources)` | bundle | 一个 bundle，读源表的导出副本 |
| `BundleCallConfigTemplate` | `BundleCallConfigTemplate(sources)` | — | `.for_bundle(n)` 得到 `BundleCallConfig` |
| `DirectCallConfig` | `DirectCallConfig(func_id, args_list)` | 默认 block，批量写表选 bundle | 不读链上数据，`args_list` 每项是一次调用的位置参数 |

- **三种 CallConfig 的 `func_id` 都只收已注册的 id**，传 callable 当场 `TypeError`。服务端正式集群不执行请求里带的源码。

---

## ResultHandler — 结果怎么处理

**都只填 `target=`**：写哪个块 / 哪个 bundle 由同一个 task 的 CallConfig 决定。

| 类 | 构造 | 说明 |
|----|------|------|
| `BlockTableWriteHandler` | `(target, debug=None, mode=None)` | 写区块表。block 集群逐块写，bundle 集群整个 bundle 写；`mode` 见下 |
| `NormalTableWriteHandler` | `(target, condition=None, debug=None)` | 写普通表（按 id upsert）。`condition=(列, IF_SMALLER \| IF_LARGER)` 做条件更新 |
| `TimeTableWriteHandler` | `(target, debug=None)` | 写时间表。函数每行恰好返回 `id` / `time_at`（RFC3339 字符串）/ `value`；**一个 task 的所有行同一个 `time_at`** |
| `ReturnValueHandler` | `()` | 不写表，结果放在 `TaskResult.handler_result`。只有 block 集群有 |

- `BlockTableWriteHandler` 不能配 `DirectCallConfig`（没有块可写），提交前就会 `ValueError`。
- `BlockTableWriteHandler` 的 `mode`（写模式，**只对 bundle task 生效**）：
  - `"direct"`（默认，不填、`None`、`""` 都是它）：直接写，和以前一样。SDK 不会把 `mode` 字段发出去。
  - `"if_changed"`（比较写）：先和目标表里这个 bundle 现有的数据比，不同才写，相同就跳过。
  - `"verify_only"`（仅校验）：只比较、不写库。
  - 后两种模式下 `TaskResult.handler_result["is_matched"]` 表示是否相同；没写库时没有 `written_rows` / `job_id`。
  - 「相同」= 目标表里这个 bundle 的 1000 个高度都已登记，且 hash 和新结果（按 BlockDB 的规则去重后）一致。
  - 只有带 `block_timestamp` 列的 event / state 表能比较；其他表在函数运行前就失败，重跑没用，请用默认模式。
  - 读不到目标表已存的 hash 时任务失败，`if_changed` 不会退回去直接写。
  - 比较相关的失败码都是 `PLUGIN_FAILED`，回填打印的说明会按报错内容区分。
  - 开了 debug 时不写库：比较模式照样比较（`if_changed` 也只比较），`is_matched` 和预览的 `written_rows` 一起返回。blockx v1.0.120 及以前 debug 下只预览，不比较，没有 `is_matched`。
  - 配 `BlockCallConfig` 时提交前 `ValueError`（block task 只能直接写）。
  - worker 还不支持写模式时会忽略 mode 照常写，此时任务记为失败，`failure_code` 为 `WRITE_MODE_UNSUPPORTED`。
- `condition` 也兼容字符串写法 `"UpdateIfSmaller"` / `"if_smaller"` / `"smaller"` 等，推荐用 blockdb-py 的常量。
- 时间表写入成功后服务端还会按数据年龄分桶（3 天内分钟、100 天内小时、更早按天），同桶只留 `time_at` 最大的点。

---

## `TaskBuilder` / `Task` — 提交

```python
from blockx import TaskBuilder

task = TaskBuilder.build(call_config, handler)
result = task.submit()
```

### `Task.submit(poll_interval=None, timeout=None, ttl_ms=None, use_watch=None, cluster=None) → TaskResult`

流程：抢 slot（`ReserveWorkerSlot`）→ 提交（`SubmitTask`）→ 等结果（`WatchTasks`，流断了改轮询 `GetTaskResult`）。

| 参数 | 说明 |
|------|------|
| `timeout` | **任务在 worker 上的执行时限（秒）**，不是客户端等多久。None = worker 默认；上限 8h，超过被拒 |
| `use_watch` | 默认 True；False = 只轮询 |
| `poll_interval` | 轮询间隔（秒） |
| `cluster` | 默认按 CallConfig 自动选：`BundleCallConfig` → bundle，其它 → block。`DirectCallConfig` 批量写表时传 `"bundle"`，见下 |

- 抢不到 slot（集群满 / 账号限流 / proxy 每秒限流）一直排队等，不报错；超过 1 分钟开始打印排队提示。
- 客户端最多等「执行时限 + 30 秒」；不传执行时限时最多等 8 小时 30 秒。
- `task_id` 每次 `build` 内部生成，从 `task.task_id` 读。

#### `DirectCallConfig` 写表时选哪个集群

`DirectCallConfig` 配 `NormalTableWriteHandler` / `TimeTableWriteHandler` 时两个集群都能跑，SDK 从任务上看不出急不急，要自己选：

| | block（默认） | `cluster="bundle"` |
|---|---|---|
| 适合 | 新数据一来就要算，每次只处理变化的行 | 定时重算、全表刷新，晚几分钟没关系 |
| 每个 task 的行数 | 几百行以内 | 几千行起（每个 task 是一次批量写作业，太小会产生大量小作业） |
| 数据何时可读 | 很快 | 等异步导入完成，进度看目标表的 `_write` 表 |

```python
config = DirectCallConfig(func_id="space.func_name", args_list=args_list[i:i + 2000])
handler = NormalTableWriteHandler(target="space.table_name")
result = TaskBuilder.build(config, handler).submit(cluster="bundle")
```

- block 集群和实时管道共用，批量任务放上去会挤占实时任务。
- bundle 集群写普通表时，同一个 task 的所有行字段必须一致；带 `condition` 时各字段都不能为 `null`。
- `ReturnValueHandler` 只有 block 集群有，不能传 `cluster="bundle"`。

### `await Task.submit_async(timeout=None, cluster=None, gate=None) → TaskResult`

`submit` 的协程版，回填批量提交用。

---

## `TaskResult`

| 属性 | 说明 |
|------|------|
| `task_result.success` | 是否成功 |
| `task_result.failure_code` | 失败码，如 `CALL_FAILED` / `PLUGIN_FAILED` / `TIMED_OUT` |
| `task_result.failure_message` | worker 给的失败说明（函数抛的异常、被拒的写入……） |
| `task_result.retryable` | 服务端认为重跑是否可能成功 |
| `error` | `"CODE: 说明"`，没有说明时只有失败码；成功时 `None` |
| `handler_result` | 结果处理器的返回（JSON 自动解析） |
| `raw` | 原始 gRPC 响应 |

> 判断失败类型用 `task_result.failure_code`，不要解析 `error` 字符串。

---

## `backfill_block_bundles` — 按 bundle 区间回填（手搭）

```python
backfill_block_bundles(
    start_bundle_id, end_bundle_id,
    config,                         # BundleCallConfigTemplate
    handler,                        # 三个写表 handler 之一
    *, retry=2, timeout=None, progress=None, abort_if_first_fails=True,
) -> BackfillSummary
```

- 一个 bundle 一个协程，并发由后端给得出的 slot 数决定，客户端不设上限。
- `retry`：单个 bundle 当场重试次数。
- `abort_if_first_fails`：第一个 bundle 就失败（且不是函数自身报错 `CALL_FAILED`）时整段中止，通常是配置问题。
- `progress`：None = 默认每 ~1% 打一行；`callable(done, total, bundle_id, ok)` 自定义；`lambda *a: None` 静默。
- 传 `ReturnValueHandler` 当场 `ValueError`（bundle 集群没有它）。

`BackfillSummary`：`total` / `succeeded` / `failed` / `failed_bundles` / `failure_codes` / `failure_details` / `written_rows` / `wall_seconds` / `ok`。

> `Pipeline.backfill` 已经包了这层，并处理首尾不满一个 bundle 的部分，一般用它就行。

---

## `bundle_height_range`

```python
bundle_height_range(0)    # (0, 0)
bundle_height_range(1)    # (1, 1000)
bundle_height_range(100)  # (99001, 100000)
```

闭区间：`bundle 0` 只有高度 0；`bundle N`（N ≥ 1）= `((N-1)*1000+1, N*1000)`。

---

## `function.call` — 同步调用已注册的函数

```python
from blockx import function
value = function.call("space.func_name", arg1, arg2, timeout=5)
```

失败抛 `FunctionInvokeError`（带 `code` / `message` / `retryable` / `call_id` / `origin`）。在 worker 里调用时走同一个 task 内的子调用；在 notebook 里走 sync-invoker，`timeout` 上限 5 秒。

---

## 调试模式

```bash
export BLOCKDB_DEBUG=1      # 1 / true / yes / on
```

和 blockdb-py 共用一个开关（notebook 前端的 debug 开关也是它）。开启后写表 handler 不真正写表，只把「会写什么」送进调试日志；读和计算照常。三个写表 handler 的 `debug=True/False` 参数优先于环境变量。

---

## 环境变量

| 变量 | 作用 |
|------|------|
| `PROXY_SOCKET_PATH` | **必须**。proxy 的 Unix socket，所有 RPC 都经它走；没设直接 `RuntimeError` |
| `INSTANCE_ID` | notebook 实例 id，每次 RPC 透传（`x-instance-id`），按它查日志 |
| `BLOCKDB_DEBUG` | 调试模式，见上 |
| `BLOCKDB_CLIENT_MODE=mock` | 离线 mock：`task.submit()` 直接返回成功 |
| `BLOCKX_GRPC_MAX_RETRY` | 遇到 `UNAVAILABLE` 时单次 RPC 最多尝试几次（默认 3），对所有非流式 RPC 生效 |
| `BLOCKX_TASK_CLIENT_WAIT_CEILING` | 不传执行时限时客户端最多等多久（秒），默认 8h30s |
| `BLOCKX_READ_THROTTLE_WAIT_S` | Pipeline 自己的读被限流时最多等多久（秒），默认 0 = 一直等 |
| `BLOCKX_RESERVE_WARN_S` | 抢 slot 排队多久开始打印提示（秒），默认 60 |
