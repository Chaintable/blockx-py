"""blockx — 任务层（v1 骨架，Phase 0）.

公共 API 从包根导入（`from blockx import ...`）。实现模块以下划线开头
（`_call_config` / `_handler` / `_task`），不对外暴露。
`function` 模块保持暴露：worker 函数体内用 `function.call(...)` 同步子调用。
"""

from blockx._call_config import BlockTableCallConfig, CallListCallConfig
from blockx._handler import BlockWriteHandler, ReturnValueResultHandler
from blockx._task import TaskBuilder, Task, TaskResult
from blockx.function import Function

__all__ = [
    "BlockTableCallConfig",
    "CallListCallConfig",
    "BlockWriteHandler",
    "ReturnValueResultHandler",
    "TaskBuilder",
    "Task",
    "TaskResult",
    "Function",
]
