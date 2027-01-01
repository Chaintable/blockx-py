# blockx-py

ChainTable blockX Python SDK —— 任务层。

## 包

- `blockx/` —— 用户 API：
  - 上层封装（推荐）：`Pipeline` / `ROW` / `BackfillResult`
  - CallConfig：`BlockCallConfig`（单块，实时）/ `BundleCallConfig(Template)`（整包，回填）/
    `DirectCallConfig`（直接给参数列表，批处理、dry-run）
  - ResultHandler：`BlockTableWriteHandler`（写 L2）/ `NormalTableWriteHandler`（写 L1）/
    `TimeTableWriteHandler`（写时间表）/ `ReturnValueHandler`（不落库）。
    **都只填 `target=`**——写哪个块 / 哪个 bundle 由同一个 task 的 CallConfig 决定，
    handler 不再自带一份，两边也就不可能对不上
  - 其它：`TaskBuilder` / `Task` / `TaskResult` / `function.call` / `function.call_many`（同步函数调用）/
    `backfill_block_bundles` / `BackfillSummary` / `bundle_height_range`
- `blockx/_grpc_client/` —— 内部 gRPC 客户端（Coordinator + Worker），用户一般不直接 import
- `skills/chaintable-sdk/` —— 给 AI 看的 SDK skill：Function 和 Notebook 里各能用什么、怎么写，带示例。改了接口要同步改它，`tests/unit/test_skill_examples.py` 会检查示例里的名字和参数；文档站 `docs.chaintable.com/.well-known/skills/` 每周自动同步一份

## 安装

```bash
pip install git+https://github.com/Chaintable/blockx-py.git@main
```

需配套 `blockdb-py`（用于 `EventTable` / `Subscribe` 等，`Pipeline` 运行时也要它）：

```bash
pip install git+https://github.com/Chaintable/blockdb-py.git@main
```

## 配置

所有 RPC 都经 **UDS 走 notebook 执行引擎的 proxy**：`sdk --UDS--> proxy --TCP--> blockx`。
唯一必须的配置就是 socket 路径：

```bash
export PROXY_SOCKET_PATH=/tmp/chaintable-proxy.sock
```

- 在 notebook / function 运行时里由平台自动注入；本地调试自己起 proxy 再指过去。
- **没设会直接 `RuntimeError`**（不会静默降级）。
- **直连 ELB / 内网 endpoint 已经不支持了**：老的 `BLOCKX_ENV` / `CHAINTABLE_ENV` /
  `BLOCKX_COORDINATOR_ADDR` / `BLOCKX_WORKER_ADDR` / `BLOCKX_SYNC_INVOKER_ADDR` 都不再被读取；
  函数签名里的 `worker_addr` 之类只剩调试用途。

其它可选环境变量：

| 变量 | 作用 |
|------|------|
| `BLOCKDB_CLIENT_MODE=mock` | 离线 mock（也可运行时 `from blockx._grpc_client import mode; mode.set_mock(True)`） |
| `BLOCKDB_DEBUG=1` | 调试模式：不落库，只把「会写什么」打进调试日志（与 blockdb-py 共用） |
| `INSTANCE_ID` | notebook 实例 id，SDK 每次 RPC 透传给 blockx（`x-instance-id`），排查日志时按它捞 |
| `BLOCKX_GRPC_MAX_RETRY` | 遇到 `UNAVAILABLE` 时单次 RPC 最多尝试几次（默认 3）。适用于常规非流式 RPC，包括 `ReserveWorkerSlot` / `SubmitTask`。 `InvokeMany` 遇到传输错误时直接返回，避免重放已经执行的项 |

## 并行调用已注册函数

```python
from blockx import function

first, second = function.call_many([
    ("space.fn1", a, b),
    ("space.fn2", c),
])
```

- 支持在 notebook 以及**同步调用的 function**（console 调试、`function debug` / `invoke`、OpenAPI）里调用，函数内不可嵌套 `call_many`；Pipeline 或 BlockX Worker 任务内的 function 不可用，只能用 `function.call`。
- 每批最多 10 项，超过直接报 `ValueError`，不发请求。每项的入参和 `function.call` 相同。
- 一次请求提交整批，blockx 并行执行，结果按输入顺序返回。`timeout` 整批共用：notebook 下默认且上限为 5 秒（与 `function.call` 一致）；同步调用的 function 内默认继承父调用剩余 deadline，传入 `timeout` 仅可缩短而不能延长。
- 默认任一项失败就立即抛 `FunctionInvokeError`，带从 0 开始的 `index` 和 `function_id`，其余还在跑的调用由 blockx 取消。
- `raise_on_error=False`：失败位置放 `FunctionInvokeError` 对象，其余位置照常返回结果。
- 错误分三种，按 `code` 处理时注意区别：
  - 执行阶段失败（函数自己抛错、超时等）：和 `function.call` 一致，例如 `FAILURE_CODE_CALL_FAILED` + `FAILURE_ORIGIN_USER`。
  - 单项准入失败（函数不存在、容量不足等）：`function.call` 拿到的是 gRPC 状态，`call_many` 拿到的是服务端转换后的单项错误。例如函数不存在时，`function.call` 是 `NOT_FOUND`、`origin` 为空，`call_many` 是 `FAILURE_CODE_CODE_LOAD_FAILED` + `FAILURE_ORIGIN_USER`；容量不足时，`call_many` 是 `FAILURE_CODE_EXECUTOR_CAPACITY_EXHAUSTED` + `FAILURE_ORIGIN_CAPACITY`（`retryable=True`）。直接照搬判断 `NOT_FOUND` 的代码会漏掉这类错误。
  - 整批请求失败（如服务不可用、整批参数错误）：两种模式都抛异常，`code` 是 gRPC 状态名，`origin` 为空。整批不自动重试，避免已执行的项重跑。

## 快速上手

§1.0 一条「源表 → 函数 → 目标表」的管道（**推荐**，`Pipeline` 把下面 §1.1 那套全包了）：

```python
from blockx import Pipeline, ROW

pipe = Pipeline(
    sources=[{
        "table_id":  "chain.trace.op",
        "func_id":   "token.trace_to_token_transfer",   # 已注册的 function id
        "args_tmpl": [ROW, "op"],                       # ROW 放源行的位置
    }],
    target="token.token_transfer.op",
    # requires=[...],                 # 可选：函数里要点查、需高度对齐的严格依赖表
    # condition=("ts", IF_LARGER),    # 可选：写 L1 普通表时的幂等条件（from blockdb import IF_LARGER）
    # readiness=Committed,            # 默认 RowsReady：上游一"可读"就提交任务，不等落库，早几百毫秒（from blockdb import Committed）
)

pipe.backfill(start=25_000_001, end=25_100_000)   # 历史回填（整段 bundle + 首尾逐块）
# pipe.update(lookback=100)                       # 实时，长驻不退出；lookback 是区块数
```

`sources` 的条目跟 CallConfig 的完全同形，所以两层读起来是一套东西。
**`func_id` 只收已注册的 function id**，所有 CallConfig 都一样，不收内联代码。

**回填老数据会自动扩到 bundle 边界。** 链上大约一周前的块只能整个 bundle（1000 块）算，
这条线是链的 `online_start_height`（从链的 trace 表读）。范围落到线以下时，`backfill` 把 `start`
挪到所在 bundle 的第一个块、`end` 挪到所在 bundle 的最后一个块，并打印扩之后的范围；两头多算的块只是重算一遍。
线以上的高度不受限制。另外，离上游最新高度不到 10 块的那个整 bundle 也改成逐块跑（这些高度 BlockDB 还没合并）。

目标是 L2 块表、时间表还是 L1 普通表自动判定，bundle 换算 / 集群路由 / 抢 slot / 多表对齐都不用管。
参数细节见 [`docs/api_reference.md`](docs/api_reference.md)，或 docstring：`help(Pipeline.backfill)`。

§1.1 手搭：单源表 → 单目标表（实时订阅 + 任务下发）：

```python
from blockx import ROW, BlockCallConfig, BlockTableWriteHandler, TaskBuilder
from blockdb import EventTable, Subscribe


# 已注册为 token.trace_to_token_transfer 的函数体，仅示意：它在 worker 里跑，不在这里调用
def trace_to_token_transfer(record, chain_id):
    # 注意：worker 当前把 FLOAT 列以 str 传入，先 float 转一次再比较
    raw_v = record.get('value')
    try:
        v = float(raw_v) if raw_v not in (None, "") else 0.0
    except (TypeError, ValueError):
        v = 0.0
    if v <= 0 or not record.get('tx_id'):
        return None
    return dict(
        id=record['id'],
        token_id="0x000000000000000000000000000000000000EEEE",
        from_addr=record.get('from_addr'),
        to_addr=record.get('to_addr'),
        value=v,
        tx_id=record['tx_id'],
    )


trace_table = EventTable('chain.trace.eth')
sub = Subscribe(tables=trace_table)

for block in sub.listen():
    call_config = BlockCallConfig(
        block_id=block.block_id,
        sources=[{
            "table_id":  trace_table,
            "func_id":   "token.trace_to_token_transfer",
            "args_tmpl": [ROW, "eth"],
        }],
    )
    handler = BlockTableWriteHandler(target='token.token_transfer.eth')
    task = TaskBuilder.build(call_config=call_config, handler=handler)

    result = task.submit()
    if not result.task_result.success:
        print(f"h={block.block_height} failed: {result.error}")
```

`task.submit()` 走完整流程：`Coordinator.ReserveWorkerSlot` → `Worker.SubmitTask` →
`Worker.WatchTasks`（兜底 `GetTaskResult` 轮询）。`task_id` 由 SDK 内部 uuid 生成，
用户不需要也不能传。

§1.2 写入【普通表（L1）】：`NormalTableWriteHandler`

`BlockTableWriteHandler` 只能写 block table（L2）。当 trigger 是 block table、但目标是一张
**普通表**时，换用 `NormalTableWriteHandler`——把函数返回的 dict 异步批量 upsert 进 L1 表。
它只填 `target=`（handler 一律不带锚点）：

```python
from blockx import BlockCallConfig, NormalTableWriteHandler, TaskBuilder

# 普通 upsert：按主键 id 覆盖
handler = NormalTableWriteHandler(target='token.token_transfer.eth')
```

**可选的条件更新（`condition`）**——只有新值在某列上比库里现存值更小 / 更大才覆盖，
乱序 / 重放写入下天然幂等（与 `blockdb-py` 的 `NormalTable.write(rows, condition=...)` 同一套语义）：

```python
from blockdb import IF_SMALLER

# 只保留更早的 first_seen_at：晚到的更大时间戳不会覆盖
handler = NormalTableWriteHandler(
    target='token.token_transfer.eth',
    condition=('first_seen_at', IF_SMALLER),   # 或 IF_LARGER
)
```

- `condition` **可选**：不传则 wire 里完全没有这个字段，就是普通 upsert。
- 推荐用 blockdb-py 的常量 `IF_SMALLER` / `IF_LARGER`，和 `NormalTable.write` 写法一致；字符串 `UpdateIfSmaller` / `if_smaller` / `smaller` 等也兼容。
- `condition` 列不能为空、不能是主键 `id`，非法值在构造 handler 时立即报错。
- 整条任务的搭法和 §1.1 完全一样，只是把 handler 从 `BlockTableWriteHandler` 换成 `NormalTableWriteHandler`。

§1.3 写入【时间表】：`TimeTableWriteHandler`

目标是一张**时间表**（某个 id 的值沿物理时间变化，blockdb-py 的 `TimeTable`）时用它。
config 只有 `target`，两边集群都注册、形状一样——block 集群走一次实时 `UpsertTimeRows`，
bundle 集群走一个 BatchWrite `time_upsert` job，调用方不用管：

```python
from blockx import TimeTableWriteHandler

handler = TimeTableWriteHandler(target='chaintabledev.price_token')
```

契约在**函数返回值**上，服务端写之前统一校验：

```python
def price_at(block):
    return {"id": "0xabc", "time_at": "2026-08-31T10:15:00Z", "value": 123.45}
```

- 每行**恰好** `id` / `time_at` / `value` 三个字段且都非 `null`；`time_at` 是 RFC3339 **字符串**
  （epoch int / datetime 会被拒），`value` 是数字。
- **一个 task 的所有行必须同一个 `time_at`**（block 集群拿第一行的时间填 request，行不一致整个
  task `PLUGIN_FAILED`，写之前就拦下）。要写多个时间点就拆成多个 task。
- 成功只代表请求被受理 / job 已 commit：服务端还会按数据年龄分桶（3 天内按分钟、100 天内按小时、
  更早按天），同桶只留 `time_at` 最大的点——**回填老数据分辨率会被静默吃掉**。真实结果看 `<表>._write`。

## 已知约束 / 注意事项

- **不收内联代码**：`Pipeline` 和三种 CallConfig 的 `func_id` 都只认已注册的 function id，传函数对象
  当场 `TypeError`。服务端正式集群拒绝执行请求里带的源码，测试运行函数代码请走平台的函数调试页面。
  `Function` 类已删除。
- **函数只管算，不管写**：返回 `dict` / `list[dict]`（`None` = 丢弃该行），由 ResultHandler 统一落库，别在函数里自己写表。
- **数据列类型还原**：worker 当前把 `FLOAT` 等数值列以 `str` 传给函数，做比较 / 算术前需自行 `float()`。
- **两套集群，默认由 CallConfig 决定**：`BlockCallConfig` / `DirectCallConfig` 走 block 集群，
  `BundleCallConfig` 走 bundle 集群。**定时或全表的批量任务用 `DirectCallConfig` 写表时，要自己传
  `submit(cluster="bundle")`**，否则会和实时管道抢资源，用法见 `docs/api_reference.md`。
  `BlockTableWriteHandler` 仍是同名两套实现（block 集群逐块写、
  bundle 集群按 bundle 批量写），但**两边 config 一样**——写哪个块 / 哪个 bundle 从同一个 task 的
  CallConfig 上读，所以 handler 不再需要跟集群对形状。
  唯一还会配错的组合是 `BlockTableWriteHandler` + `DirectCallConfig`：没有锚点可读，服务端要等所有
  call 算完才在写入阶段拒，SDK 已在提交前拦一道（见 `_check_handler_cluster`）。
  `ReturnValueHandler` 只有 block 集群有，会被自动路由过去；`backfill_block_bundles` 传它则当场
  `ValueError`。
- **"成功" ≠ 已落表**：`task_result.success` 只代表 worker 受理并跑完了，写库是后台异步的。
  真实落库进度看目标表的 `_write` 表。
- **`task_id` 内部生成**：每次 `TaskBuilder.build` 都拿到全新的 uuid。需要 trace 时从 `task.task_id` 读。
- **mock 模式**：`task_mock` 直接返回 success；blockdb-py 的 `subscribe_mock` 提供假 stream，开发可全程离线。

## 相关 proto

仓库内 `blockx/_grpc_client/proto/`：

- `blockx.proto` —— `worker.v1.WorkerService`（`RequestTaskSlot` / `SubmitTask` /
  `GetTaskResult` / `WatchTasks`），block 集群
- `coordinator.proto` —— `coordinator.v1.CoordinatorService.ReserveWorkerSlot`，block 集群
- `bundle_worker.proto` / `bundle_coordinator.proto` —— bundle 集群的同一套接口
  （`bundleworker.v1` / `bundlecoordinator.v1`，复用 worker.v1 的消息）
- `sync_invoker.proto` —— `function.call` 和 `function.call_many` 同步函数调用

`make proto` 用 `grpcio-tools` 重新生成 `_generated/*_pb2*.py`。

## 设计文档

- `docs/blockx-grpc-tutorial.md` —— 服务端调用流程 / 状态机
