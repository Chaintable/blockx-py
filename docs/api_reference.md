# blockx-py API 参考

> ChainTable blockX Python SDK —— 任务层 API 文档。

---

## 顶层导出 (`blockx`)

```python
from blockx import (
    BlockTableCallConfig,
    CallListCallConfig,
    BlockWriteHandler,
    ReturnValueResultHandler,
    TableUpsertsResultHandler,
    TaskBuilder,
    Task,
    TaskResult,
    Function,
    callFunction,
)
```

---

## `BlockTableCallConfig` — 实时区块任务配置

```python
from blockx import BlockTableCallConfig
```

### `BlockTableCallConfig(block=None, triggerSources=None)`

| 参数 | 类型 | 说明 |
|------|------|------|
| `block` | `Block \| dict \| None` | 当前区块信息 |
| `triggerSources` | `list[dict]` | 源表 + 转换函数配置列表 |

**`triggerSources` 每项的字段：**

| 字段 | 类型 | 说明 |
|------|------|------|
| `table` | `BlockTable \| str` | 源表 |
| `func` | `callable \| Function \| str \| None` | 转换函数（callable 自动抓源码；str 当 functionId） |
| `functionId` | `str` | 直接传 functionId（可替代 func） |
| `code` | `str \| dict` | 直接传源码（可替代 func） |
| `params` | `list` | 函数额外参数（支持 `${table.name}` 占位符） |
| `operator` | `str \| dict` | Operator 管道 JSON（可选） |

`func`、非空 `functionId`、非空 `code` 表示三种函数来源，只能选择一种。远端函数的 wire schema 可能包含 `code.sourceCode=""` 空占位；空占位不算 inline code。

### 方法

| 方法 | 返回 | 说明 |
|------|------|------|
| `to_dict()` | `dict` | 序列化为 wire schema |
| `to_proto_config()` | `bytes` | 序列化为 JSON bytes |
| `to_proto_type()` | `str` | 返回 `"BlockTableCallConfig"` |

---

## `CallListCallConfig` — 回填/批处理配置

```python
from blockx import CallListCallConfig
```

### `CallListCallConfig(func=None, callList=None)`

| 参数 | 类型 | 说明 |
|------|------|------|
| `func` | `callable \| Function \| str` | 业务函数 |
| `callList` | `list[list]` | 每行一组 positional args |

### 方法

| 方法 | 返回 | 说明 |
|------|------|------|
| `to_dict()` | `dict` | 序列化（`function` / `code` / `callList`） |
| `to_proto_config()` | `bytes` | JSON bytes |
| `to_proto_type()` | `str` | 返回 `"CallListCallConfig"` |

---

## `BlockWriteHandler` — 写表结果处理器

```python
from blockx import BlockWriteHandler
```

### `BlockWriteHandler(targetTable=None, block=None, debug=None)`

| 参数 | 类型 | 说明 |
|------|------|------|
| `targetTable` | `str \| BlockTable` | 写入目标表名 |
| `block` | `Block \| dict \| None` | 区块信息 |
| `debug` | `bool \| None` | 调试开关（None 时读 `BLOCKDB_DEBUG` 环境变量） |

### 方法

| 方法 | 返回 | 说明 |
|------|------|------|
| `to_dict()` | `dict` | 序列化 |
| `to_proto_config()` | `bytes` | JSON bytes |
| `to_proto_type()` | `str` | 返回 `"BlockWriteResultHandler"` |

---

## `ReturnValueResultHandler` — 结果回传处理器

```python
from blockx import ReturnValueResultHandler
```

不写表，把 function 全部返回值收集到 `PluginResult.result`，回传给客户端。主要用于探查 / debug。

### 方法

| 方法 | 返回 | 说明 |
|------|------|------|
| `to_dict()` | `dict` | 返回 `{}` |
| `to_proto_type()` | `str` | 返回 `"ReturnValueResultHandler"` |

---

## `TableUpsertsResultHandler` — 写普通表（L1）结果处理器

```python
from blockx import TableUpsertsResultHandler
```

把 function 返回的 dict 异步批量 upsert 进一张**普通表（L1）**。补齐 trigger 是 block table、
目标是普通表的链路（`BlockWriteHandler` 只能写 block table / L2）。不需要 `block`。

### `TableUpsertsResultHandler(targetTable=None, condition=None, debug=None)`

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

### 方法

| 方法 | 返回 | 说明 |
|------|------|------|
| `to_dict()` | `dict` | 序列化：`{"targetTable", "condition"?}` |
| `to_proto_config()` | `bytes` | JSON bytes |
| `to_proto_type()` | `str` | 返回 `"TableUpsertsResultHandler"` |

---

## `TaskBuilder` / `Task` — 任务构造与提交

```python
from blockx import TaskBuilder, Task
```

### `TaskBuilder.build(call_config, handler) → Task`

静态方法，组装 call_config + handler 为 `Task`。

### `Task`

| 属性 | 类型 | 说明 |
|------|------|------|
| `task_id` | `str` | 内部生成的 uuid（每次 build 全新） |
| `call_config` | `BlockTableCallConfig \| CallListCallConfig` | 调用配置 |
| `handler` | `BlockWriteHandler \| TableUpsertsResultHandler \| ReturnValueResultHandler` | 结果处理器 |

### `Task.submit(...)` → `TaskResult`

提交任务并等待结果。

| 参数 | 类型 | 默认值 | 说明 |
|------|------|--------|------|
| `poll_interval` | `float \| None` | None | 轮询间隔秒 |
| `timeout` | `float \| None` | None | 超时秒 |
| `ttl_ms` | `int \| None` | None | Slot TTL 毫秒 |
| `coordinator_addr` | `str \| None` | None | 覆盖 Coordinator 地址 |
| `worker_addr` | `str \| None` | None | 直连 Worker 地址 |
| `use_watch` | `bool \| None` | None | 是否用 WatchTasks stream |

**执行流程：** `Coordinator.ReserveWorkerSlot` → `Worker.SubmitTask` → `Worker.WatchTasks`（兜底 `GetTaskResult` 轮询）

### `Task.to_dict() → dict`

序列化整个 task 结构（含 `functionCallConfig` 和 `resultHandler`）。

---

## `TaskResult` — 任务结果

```python
from blockx import TaskResult
```

| 属性 | 类型 | 说明 |
|------|------|------|
| `task_result.success` | `bool` | 是否成功 |
| `task_result.failure_code` | `str` | 失败码 |
| `task_result.retryable` | `bool` | 是否可重试 |
| `handler_result` | `dict \| list \| bytes \| None` | 结果处理器的 plugin payload |
| `error` | `str \| None` | 错误信息 |
| `raw` | `Any` | 原始 gRPC 响应 |

---

## `Function` — 函数封装

```python
from blockx import Function
```

### `Function(source_code=None, function_id="", name="", mode="inline")`

| 参数 | 类型 | 说明 |
|------|------|------|
| `source_code` | `str \| None` | 内联函数源码 |
| `function_id` | `str` | 远端 functionId（Function service 上线后用） |
| `name` | `str` | 函数名（可选） |
| `mode` | `str` | 目前仅支持 `"inline"` |

### 方法

| 方法 | 返回 | 说明 |
|------|------|------|
| `to_trigger_dict()` | `dict` | 渲染为 `functionId` 或 `code` 片段 |

> ⚠️ 当前只支持 `mode="inline"`。`source_code` 和 `function_id` 必须且只能传一个。

---

## `callFunction` — 远端函数调用

```python
from blockx import callFunction
```

### `callFunction(function_id: str, arguments: list = None) → Any`

在 blockX 引擎环境内调用已注册的远端函数（通过 domain socket 代理）。

| 参数 | 说明 |
|------|------|
| `function_id` | 远端已注册的 functionId |
| `arguments` | 传给函数的参数列表 |

> ⚠️ 需在 blockX Worker 执行环境（如 Chaintable Notebook）中使用。

---

## 实时 vs 回填 对照

| 维度 | 实时 | 回填 |
|------|------|------|
| 输入 | `Subscribe.listen()` 推区块 | `blockdb.scan()` 拉历史数据 |
| CallConfig | `BlockTableCallConfig` | `CallListCallConfig` |
| Handler | `BlockWriteHandler`（写 L2）/ `TableUpsertsResultHandler`（写 L1） | `BlockWriteHandler` 或 `ReturnValueResultHandler` |
| 单 task 触发 | 一个 block | 一段 callList |
| 并发 | 单流按 block 顺序 | ThreadPool 多 task 并行 |

---

## Mock 模式

```python
from blockx._grpc_client import mode
mode.set_mock(True)
```

Mock 下 `task.submit()` 直接返回 success；subscribe 提供假 stream。
