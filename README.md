# blockx-py

ChainTable blockX Python SDK — 任务层（v1）。

## 包结构

- `blockx/` —— 用户 API：`BlockTableCallConfig` / `BlockWriteHandler` / `TaskBuilder` / `Task` / `TaskResult` / `Function`（占位）
- `grpc_client/` —— blockX gRPC client，mock + real 双实现，按 `BLOCKDB_CLIENT_MODE=mock` 或 `grpc_client.mode.set_mock(True)` 切换

## 开发

```bash
make proto                         # 生成 pb2 / pb2_grpc 到 grpc_client/proto/_generated/
python -m pytest test/             # mock 模式 smoke test
```

## 与 blockdb-py 的关系

blockx 包对外只读 `block.id/.height/.timestamp` 和 `table.name` 这两组 duck-type 属性，
运行时不强依赖 blockdb-py；用户在生产代码里通常会同时安装两者。
