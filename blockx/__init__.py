"""blockx — 任务层（v1 骨架，Phase 0）."""

from blockx.call_config import (
    BlockTableCallConfig,
    CallListCallConfig,
    BlockBundleCallConfig,
    BlockBundleCallConfigTemplate,
)
from blockx.handler import (
    BlockWriteHandler,
    ReturnValueResultHandler,
    BlockBundleWriteResultHandler,
    BlockBundleWriteResultHandlerTemplate,
)
from blockx.task import TaskBuilder, Task, TaskResult
from blockx.function import Function
from blockx.backfill import backfill_block_bundles, BackfillSummary
from blockx.bundle import bundle_height_range
from blockx import bundle

__all__ = [
    "BlockTableCallConfig",
    "CallListCallConfig",
    "BlockBundleCallConfig",
    "BlockBundleCallConfigTemplate",
    "BlockWriteHandler",
    "ReturnValueResultHandler",
    "BlockBundleWriteResultHandler",
    "BlockBundleWriteResultHandlerTemplate",
    "TaskBuilder",
    "Task",
    "TaskResult",
    "Function",
    "backfill_block_bundles",
    "BackfillSummary",
    "bundle_height_range",
    "bundle",
]


def __getattr__(name):
    # 懒导出 resolve_bundle_file：避免在没装 pyiceberg 的环境下 import blockx 就失败。
    # 经 IO 边界层（current_io），将来 IO 走 proxy 时此导出零改动。
    if name == "resolve_bundle_file":
        from blockx._internal.io import resolve_bundle_file
        return resolve_bundle_file
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
