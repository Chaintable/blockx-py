"""blockx — 任务层（v1 骨架，Phase 0）.

公共 API 从包根导入（`from blockx import ...`）。实现模块以下划线开头
（`_call_config` / `_handler` / `_task` / `_backfill` / `_bundle`），不对外暴露。
`function` 模块保持暴露：worker 函数体内用 `function.call(...)` 同步子调用。
"""

from importlib.metadata import version as _pkg_version, PackageNotFoundError

try:
    __version__ = _pkg_version("blockx-py")
except PackageNotFoundError:  # 源码树里没装时（未 build）
    __version__ = "0+unknown"

from blockx._call_config import (
    BlockTableCallConfig,
    CallListCallConfig,
    BlockBundleCallConfig,
    BlockBundleCallConfigTemplate,
    Trigger,
)
from blockx._handler import (
    # 新 Pythonic 面（doc §三）
    BlockTableWriteHandler,
    NormalTableWriteHandler,
    ReturnValueHandler,
    # 旧名保留（过渡期，wire 与新类一致）
    BlockWriteHandler,
    ReturnValueResultHandler,
    BlockBundleWriteResultHandler,
    BlockBundleWriteResultHandlerTemplate,
    TableUpsertsResultHandler,
)
from blockx._task import TaskBuilder, Task, TaskResult
from blockx.function import Function
from blockx._backfill import backfill_block_bundles, BackfillSummary
from blockx._bundle import bundle_height_range

__all__ = [
    "__version__",
    # config
    "BlockTableCallConfig",
    "CallListCallConfig",
    "BlockBundleCallConfig",
    "BlockBundleCallConfigTemplate",
    "Trigger",
    # handler —— 新面
    "BlockTableWriteHandler",
    "NormalTableWriteHandler",
    "ReturnValueHandler",
    # handler —— 旧名（过渡）
    "BlockWriteHandler",
    "ReturnValueResultHandler",
    "BlockBundleWriteResultHandler",
    "BlockBundleWriteResultHandlerTemplate",
    "TableUpsertsResultHandler",
    # task
    "TaskBuilder",
    "Task",
    "TaskResult",
    "Function",
    # backfill / bundle
    "backfill_block_bundles",
    "BackfillSummary",
    "bundle_height_range",
]


def __getattr__(name):
    # 懒导出 resolve_bundle_file：避免在没装 pyiceberg 的环境下 import blockx 就失败。
    # 经 IO 边界层（current_io），将来 IO 走 proxy 时此导出零改动。
    if name == "resolve_bundle_file":
        from blockx._internal.io import resolve_bundle_file
        return resolve_bundle_file
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
