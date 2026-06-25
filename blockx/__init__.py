"""blockx — 任务层（v1 骨架，Phase 0）."""

from importlib.metadata import version as _pkg_version, PackageNotFoundError

try:
    __version__ = _pkg_version("blockx-py")
except PackageNotFoundError:  # 源码树里没装时（未 build）
    __version__ = "0+unknown"

from blockx.call_config import BlockTableCallConfig, CallListCallConfig
from blockx.handler import (
    BlockWriteHandler,
    ReturnValueResultHandler,
    TableUpsertsResultHandler,
)
from blockx.task import TaskBuilder, Task, TaskResult
from blockx.function import Function

__all__ = [
    "__version__",
    "BlockTableCallConfig",
    "CallListCallConfig",
    "BlockWriteHandler",
    "ReturnValueResultHandler",
    "TableUpsertsResultHandler",
    "TaskBuilder",
    "Task",
    "TaskResult",
    "Function",
]
