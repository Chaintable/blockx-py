# trace→contract task 在 dev2 已跑通（解决记录）

## 最终结果

```
state          = SUCCEEDED
task_result.success = true
plugin_results = [
  { plugin_name = "BlockWriteResultHandler", success = true, failure_code = "", result = <empty> }
]
```

## 关键修复

`result_handler.config` 里写 block 信息的字段名一开始用了 `blockInfo`，server 实际 unmarshal 的 JSON tag 是 `block`。改完立刻 SUCCEEDED。

## 现场迭代过程

| # | 改动 | 结果 |
| - | --- | --- |
| 1 | 初版（`def _(args)` 或 `def _(record, code_hash)`，`params=["${chaintable.trace.eth}"]`） | `CALL_FAILED, plugins=0` |
| 2 | `params` 加上第二个占位 `"code_hash_placeholder"` | `PLUGIN_FAILED, plugins=1`（BlockWriteResultHandler success=false） |
| 3 | 换 block：`0x66beb7da... height=24980061 ts=1777368575` | 同 #2 |
| 4 | `result_handler.config` 的 `blockInfo` → `block` | **SUCCEEDED** ✅ |

## 调用环境

- coordinator：`172.24.163.216:8080`（dev2，`CoordinatorService.ReserveWorkerSlot`）
- 流程：`ReserveWorkerSlot(task_id)` → `SubmitTask(task, slot_id)` @ `worker_addr` → `WatchTasks([task_id])` 直到 `is_terminal=true`

## 提交的 TaskInput（最终通过版）

proto 视角：

```
TaskInput {
  task_id              = "task-eth-24977810-trace-to-contract"
  function_call_config = { type = "BlockTableCallConfig",    config = <JSON A> }
  result_handler       = { type = "BlockWriteResultHandler", config = <JSON B> }
}
```

### JSON A — `function_call_config.config`

```json
{
  "block": {
    "id": "0x66beb7daf7d9897c228a58e3b50f8da62a22adca06f7805ba9728c0eec036dff",
    "height": 24980061,
    "timestamp": 1777368575
  },
  "triggerSources": [
    {
      "table": "chaintable.trace.eth",
      "functionId": "",
      "code": {
        "sourceCode": "\ndef _(record, code_hash):\n    print(\"[trace→contract] record:\", record, \"code_hash:\", code_hash)\n    if record.get('type') != 'create':\n        return None\n    return dict(\n        id=record['id'],\n        creator=record.get('from_addr'),\n        trace_id=record['id'],\n        tx_id=record.get('tx_id'),\n        code_hash=code_hash,\n        code_features=None,\n        logic_contract_id=record.get('to_addr'),\n    )\n"
      },
      "params": ["${chaintable.trace.eth}", "code_hash_placeholder"]
    }
  ]
}
```

### JSON B — `result_handler.config`（注意：`block` 不是 `blockInfo`）

```json
{
  "targetTable": "contract.contract.eth",
  "block": {
    "id": "0x66beb7daf7d9897c228a58e3b50f8da62a22adca06f7805ba9728c0eec036dff",
    "height": 24980061,
    "timestamp": 1777368575
  }
}
```

## 还想顺便确认的点

1. `BlockWriteResultHandler` 成功时 `result` payload 是空（0 bytes）—— 是预期没 payload 还是会返回写入的行数 / id 列表？想确认我这边解析逻辑该不该兜空。
2. `params` 里的 `"code_hash_placeholder"` 现在我塞了个固定字符串走通流程，正经场景里这个 code_hash 你们期望由 SDK 怎么填？是上游 task 注入还是用某种 `${...}` 占位？
3. `functionId=""` + 内联 `code.sourceCode` 这条路径之后会不会被 function service 替代？现在 SDK 默认走内联，等 service 出来再改也行。
