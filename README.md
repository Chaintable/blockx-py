# blockx-py

ChainTable blockX Python SDK —— 任务层。

## 包

- `blockx/` —— 用户 API：`BlockTableCallConfig` / `BlockWriteHandler` / `TaskBuilder` / `Task` / `TaskResult`

## 安装

```bash
pip install git+https://github.com/Chaintable/blockx-py.git@main
```

## 快速上手

```python
from blockx import BlockTableCallConfig, BlockWriteHandler, TaskBuilder

call_config = BlockTableCallConfig(block=block, triggerSources=[...])
handler = BlockWriteHandler(targetTable="token.token_transfer.eth", block=block)
task = TaskBuilder.build(call_config=call_config, handler=handler)
result = task.submit()
```
