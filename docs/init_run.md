# 回填（init batch backfill）SDK 用法草案

> 本文是用户原始草案 + 与现有 SDK 对齐后的修订版。完整设计与 phase 见 `backfill_plan.md`。
>
> 修订要点：
> 1. 去掉 `taskKind="offline_batch"`（proto 已废）
> 2. `task.submit()` 返回字段对齐到实际 SDK：`result.task_result.success` / `result.handler_result["results"]` / `result.error`
> 3. callList 来源补一段 blockdb scan 示例（不再硬编码）
> 4. 入口函数命名约定：源码里入口名 `_`，SDK `_callable_to_source` 会自动 alias
> 5. 补 `BlockWriteHandler` 示例（实际回填用这个，`ReturnValueResultHandler` 主要用于探查）
> 6. `failureCode` 语义说明（待 Q-B9 服务端确认 "0" 是不是错误码）

---

## 一、典型用法（驱动脚本）

```python
import time
from concurrent.futures import ThreadPoolExecutor

from blockdb import Table
from blockdb._grpc_client import blockdb as _client
from blockx import (
    CallListCallConfig,
    ReturnValueResultHandler,    # 结果回传
    BlockWriteHandler,           # 直接写表（真回填用）
    TaskBuilder,
)


# 1. 业务函数（入口推荐命名 _，否则 SDK 会自动 alias 普通名 → _）
def trace_to_token_transfer(chain_id, row):
    return {
        "id": row["id"],
        "token_id": "0x000000000000000000000000000000000000EEEE",
        "from_addr": row.get("from_addr"),
        "to_addr": row.get("to_addr"),
        "value": float(row.get("value") or 0),
        "tx_id": row.get("tx_id") or "0x",
    }


# 2. 用 blockdb scan 拉源数据（重点用 filters 按 height 段拉）
rows = list(_client.scan(
    "chaintable.trace.eth",
    by_column="block_height",
    filters="block_height >= 25015000 AND block_height < 25015010",
))
call_list = [["eth", r] for r in rows]


# 3. 切 chunk + 并行（不抽 SDK 类，压测脚本自己控）
chunk_size = 200
max_workers = 10
chunks = [call_list[i:i+chunk_size] for i in range(0, len(call_list), chunk_size)]

# 选一种 handler：探查用 ReturnValueResultHandler；真回填用 BlockWriteHandler
handler = ReturnValueResultHandler()
# 或：handler = BlockWriteHandler(targetTable="token.token_transfer.eth", block=...)
#     block 字段在 callList 路径下怎么填见 backfill_plan.md A.7（实测三种）

tasks = [
    TaskBuilder.build(
        call_config=CallListCallConfig(func=trace_to_token_transfer, callList=ch),
        handler=handler,
    )
    for ch in chunks
]


# 4. 提交
t0 = time.monotonic()
with ThreadPoolExecutor(max_workers=max_workers) as pool:
    futures = [pool.submit(t.submit, timeout=120) for t in tasks]
    results = [f.result() for f in futures]
dt = time.monotonic() - t0


# 5. 处理结果
all_results = []
failures = []
for i, r in enumerate(results):
    if r.task_result.success:
        # ReturnValueResultHandler: r.handler_result == {"results": [...]}
        # BlockWriteHandler:        r.handler_result 通常 {"written_rows": N}
        payload = r.handler_result
        if isinstance(payload, dict) and "results" in payload:
            all_results.extend(payload["results"])
    else:
        failures.append({
            "chunk_index": i,
            "task_id": tasks[i].task_id,
            "failure_code": r.task_result.failure_code,
            "error": r.error,
        })

print(f"ok: {len(all_results)} rows, {len(tasks)} subtasks, dt={dt:.2f}s, "
      f"failures={len(failures)}")
```

---

## 二、CallListCallConfig wire schema

```json
{
  "task_id": "demo-calllist-001",
  "functionCallConfig": {
    "type": "CallListCallConfig",
    "config": {
      "function": "",
      "code": {
        "sourceCode": "\ndef _(tx_hash, value, from_addr, to_addr):\n    return {\n        \"tx_hash\":   tx_hash,\n        \"value\":     value,\n        \"from_addr\": from_addr,\n        \"to_addr\":   to_addr,\n        \"tag\":       \"demo\",\n    }\n"
      },
      "callList": [
        ["0xabc123", "1000000000000000000", "0xAlice", "0xBob"],
        ["0xdef456", "500000000000000000",  "0xCarol", "0xDave"]
      ]
    }
  },
  "resultHandler": {
    "type": "ReturnValueResultHandler",
    "config": {}
  }
}
```

字段说明：
- `function`：留空走 `code.sourceCode`；非空时走 functionId（待 Function 模块上线）
- `code.sourceCode`：完整 Python 源码，入口函数名必须 `_`（SDK 自动 alias）
- `callList`：每行一组 positional args，按 `_` 函数签名顺序

---

## 三、ResultHandler 二选一

### 3.1 `ReturnValueResultHandler`（结果回传，用于探查 / debug）

服务端把 function 全部返回值收集到 `PluginResult.result`：

```json
{
  "failureCode": "0",
  "handlerResult": {
    "handlerName": "ReturnValueResultHandler",
    "success": true,
    "results": [
      {"tx_hash": "0x5c5...", "from": "0x742...", "to": "0x32B...",
       "value": "1.5 ETH", "block_number": 19560200},
      {"tx_hash": "0x8d9...", "from": "0x32B...", "to": "0x123...",
       "value": "0.25 ETH", "block_number": 19560201}
    ]
  }
}
```

> ⚠️ `failureCode == "0"` 在样例里是字符串 "0"。当前 SDK `_parse_response` 把空串当 success；"0" 会被识别为错误码。**待服务端确认（Q-B9）**——如果真用 "0" 表示成功，SDK 要补一行映射。

> ⚠️ 单 PluginResult.result 是 bytes，gRPC 默认 4MB。chunk_size × 单行结果体积要预估，超 4MB 调 channel options（`grpc.max_receive_message_length`）。

### 3.2 `BlockWriteHandler`（直接写表，真回填用）

和实时同款：

```python
handler = BlockWriteHandler(
    targetTable="contract.contract.eth",
    block=...,   # ⚠️ 回填没有自然 block，怎么填见 backfill_plan.md Q-B0
)
```

回填路径 `block` 字段填法**还在实测**（Phase A.7）：
- (a) `block=None`
- (b) callList 第一行所在的 block
- (c) `block={}` 空 dict

实测结果会落 `backfill_progress.md` decision log，到时 init_run.md 这一段会改成确定写法。

---

## 四、与实时路径的差异

| 维度 | 实时 | 回填 |
| --- | --- | --- |
| 输入 | `Subscribe(tables=[...])` 推 block 事件 | `blockdb.scan(filters="block_height ...")` 拉 |
| CallConfig | `BlockTableCallConfig(block=, triggerSources=[...])` | `CallListCallConfig(func=, callList=)` |
| Handler | `BlockWriteHandler(targetTable=, block=)` | `BlockWriteHandler` 或 `ReturnValueResultHandler` |
| 单 task 触发 | 一个 block | 一段 callList |
| 并发 | 单流，按 block 顺序 | 客户端 ThreadPool fan-out N 个 task |
| 失败 | task 失败一个 block 的回放 | 单 chunk 失败，其他 chunk 不受影响 |

---

## 五、未决项

见 `backfill_progress.md` § Open Questions。最影响本草案最终形态的两条：

- **Q-B0** `BlockWriteHandler.block` 在 callList 下怎么填（Phase A.7 实测）
- **Q-B9** `failureCode == "0"` 是不是错误码（一行修，但要先确认）
