"""blockx — task layer (v1 skeleton, Phase 0).

Public API is imported from the package root (`from blockx import ...`). Implementation
modules are underscore-prefixed (`_call_config` / `_handler` / `_task` / `_backfill` /
`_bundle`) and are not part of the public surface.
The `function` module stays public: worker function bodies use `function.call(...)` for
synchronous sub-calls.
"""

from importlib.metadata import version as _pkg_version, PackageNotFoundError

try:
    __version__ = _pkg_version("blockx-py")
except PackageNotFoundError:  # running from a source tree with no install (not built)
    __version__ = "0+unknown"

from blockx._call_config import (
    SOURCE_ROW,
    BlockTableCallConfig,
    InputsCallConfig,
    BlockBundleCallConfig,
    BlockBundleCallConfigTemplate,
)
from blockx._handler import (
    BlockTableWriteHandler,
    ReturnValueHandler,
    NormalTableWriteHandler,
    TimeTableWriteHandler,
)
from blockx._task import TaskBuilder, Task, TaskResult
from blockx.function import Function
from blockx._backfill import backfill_block_bundles, BackfillSummary
from blockx._bundle import bundle_height_range
from blockx._pipeline import Pipeline, Trigger, BackfillResult
from blockx.localtest import LocalTestService
# Router is a testing-phase capability, deliberately kept out of __all__: BLOCKX_EXPORTS
# mirrors blockx.__all__, so adding it here means updating the five audit tables in the
# blockx repo (see docs/capability-backend-guide.md §4), or the assertions there go red.
# `from blockx import Router` is unaffected either way.
from blockx.router import Router

__all__ = [
    "__version__",
    "SOURCE_ROW",
    "BlockTableCallConfig",
    "InputsCallConfig",
    "BlockBundleCallConfig",
    "BlockBundleCallConfigTemplate",
    "BlockTableWriteHandler",
    "ReturnValueHandler",
    "NormalTableWriteHandler",
    "TimeTableWriteHandler",
    "TaskBuilder",
    "Task",
    "TaskResult",
    "Function",
    "backfill_block_bundles",
    "BackfillSummary",
    "bundle_height_range",
    "Pipeline",
    "Trigger",
    "BackfillResult",
    "LocalTestService",
]
