# blockx-py

ChainTable blockX Python SDK —— 任务层。

## 包

- `blockx/` —— 用户 API：`BlockTableCallConfig` / `BlockWriteHandler` /
  `TaskBuilder` / `Task` / `TaskResult` / `Function`
- `blockx/_grpc_client/` —— 内部 gRPC 客户端（Coordinator + Worker），用户一般不直接 import

## 安装

```bash
pip install git+https://github.com/Chaintable/blockx-py.git@main
```

需配套 `blockdb-py`（用于 `BlockTable` / `Subscribe` 等）：

```bash
pip install git+https://github.com/Chaintable/blockdb-py.git@main
```

## 配置

SDK **默认连生产环境**，零配置即可用。需要连 dev/test 时，设一个环境变量即可：

```bash
export BLOCKX_ENV=dev         # 只切 blockx-py
# 或
export CHAINTABLE_ENV=dev     # 共享变量：blockx-py / blockdb-py 一起切（本包专属 BLOCKX_ENV 优先）
```

- 取值不分大小写：`prod` / `production` → 生产（默认）；`dev` / `test` / `testing` / `staging` → dev/test。
- 不设置即生产；给到无法识别的值会直接报错，不会静默连错环境。
- coordinator / worker / sync-invoker 生产 endpoint 已内置为默认值。

endpoint 解析优先级（高 → 低）：

1. 显式参数（如 `worker_addr`）
2. 单服务覆盖 `BLOCKX_COORDINATOR_ADDR` / `BLOCKX_WORKER_ADDR` / `BLOCKX_SYNC_INVOKER_ADDR`（临时调试用）
3. `BLOCKX_ENV` / `CHAINTABLE_ENV` 选定环境的默认 ELB

也支持运行时切 mock 模式（`from blockx._grpc_client import mode; mode.set_mock(True)`）。

## 快速上手

§1.1 单源表 → 单目标表（实时订阅 + 任务下发，参考 `notes/update_tutorial.md`）：

```python
from blockx import BlockTableCallConfig, BlockWriteHandler, TaskBuilder
from blockdb import BlockTable
from blockdb.block_table import Subscribe   # L2 Subscribe（区分 blockdb.table.Subscribe）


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


trace_table = BlockTable('chaintable.trace.eth')
sub = Subscribe(tables=[trace_table])

for table_id, block in sub.listen():
    call_config = BlockTableCallConfig(
        block=block,
        triggerSources=[dict(
            table=trace_table,
            func=trace_to_token_transfer,
            params=[f"${{{trace_table.name}}}", "eth"],
        )],
    )
    handler = BlockWriteHandler(targetTable='token.token_transfer.eth', block=block)
    task = TaskBuilder.build(call_config=call_config, handler=handler)

    result = task.submit()
    if not result.task_result.success:
        print(f"h={block.height} failed: {result.error}")
```

`task.submit()` 走完整流程：`Coordinator.ReserveWorkerSlot` → `Worker.SubmitTask` →
`Worker.WatchTasks`（兜底 `GetTaskResult` 轮询）。`task_id` 由 SDK 内部 uuid 生成，
用户不需要也不能传。

## 已知约束 / 注意事项

- **Function 暂只支持 inline 模式**：`func=callable` 会用 `inspect.getsource`
  抓函数体并自动 `_ = <name>` 别名给 worker（worker 入口约定为 `_`）。函数体内**不能引用模块全局名**，常量/辅助变量请直接内联。Function service 未上线前 `Function(mode='remote')` 不可用。
- **数据列类型还原**：worker 当前把 `FLOAT` 等数值列以 `str` 传给函数，做比较 / 算术前需自行 `float()`。
- **`task_id` 内部生成**：每次 `TaskBuilder.build` 都拿到全新的 uuid。需要 trace 时从 `task.task_id` 读。
- **mock 模式**：`task_mock` 直接返回 success；`subscribe_mock` 提供假 stream。Phase 2–6 的开发可全程离线。

## 相关 proto

仓库内 `blockx/_grpc_client/proto/`：

- `blockx.proto` —— `worker.v1.WorkerService`（`RequestTaskSlot` / `SubmitTask` /
  `GetTaskResult` / `WatchTasks`）
- `coordinator.proto` —— `coordinator.v1.CoordinatorService.ReserveWorkerSlot`

`make proto` 用 `grpcio-tools` 重新生成 `_generated/*_pb2*.py`。

## 设计文档

- `docs/blockx-grpc-tutorial.md` —— 服务端调用流程 / 状态机
- `docs/repro_call_failed.md` —— task fixture 联调记录（含 SUCCEEDED 通过版的 JSON）
