"""TaskBuilder / Task / TaskResult.

Call flow, see docs/blockx-grpc-tutorial.md:
  1. Coordinator.ReserveWorkerSlot(task_id) → {worker_addr, slot_id}
  2. Worker.SubmitTask(task=TaskInput, slot_id=...)  at worker_addr
  3. Worker.WatchTasks([task_id]) (preferred), or poll GetTaskResult until terminal

The new proto TaskInput only has {task_id, function_call_config, result_handler};
chain_id / block_info moved down into functionCallConfig.config and resultHandler.config.

Public TaskResult fields:
    .task_result.success     bool
    .task_result.failure_code str
    .handler_result          dict | list | bytes | None  -- the resultHandler's plugin payload
    .error                   str | None
    .raw                     the raw response (GetTaskResultResponse / an adapted TaskUpdate)
"""

import json
import uuid
from dataclasses import dataclass, field
from typing import Optional, Any

from blockx._grpc_client import blockx as _client

from blockx._call_config import (
    BlockTableCallConfig,
    BlockBundleCallConfig,
)


# The server-side plugin_name is usually == handler.to_proto_type(). With no match, fall back
# to the first non-empty plugin. The fallback constant is kept for older callers: it is used
# for matching when a task has no handler.
_HANDLER_PLUGIN_NAME = "BlockTableWriteHandler"


@dataclass
class _ConfigDTO:
    type: str = ""
    config: bytes = b""


@dataclass
class TaskInputDTO:
    """Python-side TaskInput; the real path converts it to proto in the grpc_client layer."""
    task_id: str = ""
    function_call_config: _ConfigDTO = field(default_factory=_ConfigDTO)
    result_handler: _ConfigDTO = field(default_factory=_ConfigDTO)


@dataclass
class _TaskResultView:
    """Wrapper around proto/mock TaskResult exposing `.success`."""
    success: bool = False
    failure_code: str = ""
    retryable: bool = False


class TaskResult:
    def __init__(self, task_result: _TaskResultView, handler_result: Any,
                 error: Optional[str], raw: Any):
        self.task_result = task_result
        self.handler_result = handler_result
        self.error = error
        self.raw = raw


def _decode_payload(payload):
    if isinstance(payload, (bytes, bytearray)) and payload:
        try:
            return json.loads(payload.decode("utf-8"))
        except (UnicodeDecodeError, ValueError):
            return bytes(payload)
    return payload or None


def _parse_response(resp, handler_plugin_name: str) -> TaskResult:
    inner = getattr(resp, "result", None)
    if inner is None:
        return TaskResult(
            task_result=_TaskResultView(success=False),
            handler_result=None,
            error="no_result",
            raw=resp,
        )

    success = bool(getattr(inner, "success", False))
    exec_res = getattr(inner, "execute_result", None)
    failure_code = getattr(exec_res, "failure_code", "") if exec_res else ""
    retryable = bool(getattr(exec_res, "retryable", False)) if exec_res else False
    plugins = list(getattr(exec_res, "plugin_results", []) or []) if exec_res else []

    handler_result = None
    for p in plugins:
        if getattr(p, "plugin_name", "") == handler_plugin_name:
            handler_result = _decode_payload(getattr(p, "result", b""))
            break
    if handler_result is None and plugins:
        handler_result = _decode_payload(getattr(plugins[0], "result", b""))

    return TaskResult(
        task_result=_TaskResultView(
            success=success, failure_code=failure_code, retryable=retryable,
        ),
        handler_result=handler_result,
        error=failure_code or None,
        raw=resp,
    )


# The bundle cluster's worker only registers the BlockTableWrite / NormalTableWrite /
# TimeTableWrite plugins (see the profile allowlist in blockx cmd/bundle_worker/main.go);
# ReturnValue exists on the block cluster only.
BLOCK_ONLY_HANDLERS = frozenset({"ReturnValueHandler"})

# The block-table write handler has two implementations under one name: the block cluster's
# wants a config carrying block, the bundle cluster's wants blockBundle (see blockx
# internal/plugin/event/{blockdbwrite,bundlewrite}).
_BLOCK_TABLE_WRITE_HANDLER = "BlockTableWriteHandler"


def handler_proto_type(handler) -> str:
    """A handler's resultHandler.type; returns "" when handler is None or is a template class
    without to_proto_type."""
    to_proto_type = getattr(handler, "to_proto_type", None)
    return to_proto_type() if to_proto_type is not None else ""


def _route_cluster(call_config, handler=None) -> str:
    """Decide which backend cluster a task lands on (block / bundle) from its config type.

    blockx has two coordinators: block (the original cluster, realtime / single block) and
    bundle (the backfill cluster, deployed separately); the proxy splits traffic by gRPC method
    path (see CLUSTER_* in blockx/_grpc_client/blockx/task.py).

    **The config decides**, and the handler only speaks up when the config cannot:

      - handler in BLOCK_ONLY_HANDLERS       -> block
        The bundle cluster's worker does not register ReturnValue, so landing there always
        fails -- and not at submit time: every call runs first and only the writer stage reports
        "plugin not registered", burning the compute for nothing. So any task that wants its
        results handed back to the client goes to block, even with an InputsCallConfig.
      - BlockTableCallConfig                 -> block (realtime / single block)
      - BlockBundleCallConfig                -> bundle (only the bundle cluster can read
                                                bundle-partitioned data)
      - InputsCallConfig / unknown config    -> **either cluster works**, the config cannot
        decide: both worker profiles register this builder. The tie-break is then the shape an
        already bound BlockTableWriteHandler carries -- with block it wants per-block writes
        (only the block cluster's implementation does that), with block_bundle or still as a
        template it follows the backfill path to bundle. Other handlers (NormalTableWrite and
        TimeTableWrite, registered on both sides with the same config, or no handler at all)
        default to bundle.

    The handler only breaks ties, it never overrides a choice the config already fixed; a shape
    that does not match the final cluster is caught before submission by _check_handler_cluster.
    """
    if handler_proto_type(handler) in BLOCK_ONLY_HANDLERS:
        return "block"
    if isinstance(call_config, BlockTableCallConfig):
        return "block"
    if isinstance(call_config, BlockBundleCallConfig):
        return "bundle"
    # Either cluster works for this config -- let the handler shape break the tie
    if (handler_proto_type(handler) == _BLOCK_TABLE_WRITE_HANDLER
            and getattr(handler, "block", None) is not None):
        return "block"
    return "bundle"


def _check_handler_cluster(handler, cluster) -> None:
    """A BlockTableWriteHandler's config shape must match the target cluster; if it does not,
    raise right here.

    Since the blockx "plugin protocol rename", block writes and bundle writes share the single
    protocol name BlockTableWriteHandler, and the server assembles the implementation by worker
    deployment shape: the block cluster's wants a config with block, the bundle cluster's wants
    blockBundle. The server does reject a mismatch, but only in the **writer stage** -- after
    all several hundred thousand calls of a bundle have run, it reports missing block / missing
    blockBundle just before the write. Hence this check before the RPC goes out.

    Automatic routing never produces a contradictory combination (_route_cluster breaks ties by
    shape whenever the config cannot decide), so this check really catches two cases: an
    explicit cluster= overriding the automatic choice, and submitting an unfilled template
    directly.

    Only this one handler is checked: ReturnValue is pinned to block by BLOCK_ONLY_HANDLERS, and
    NormalTableWrite / TimeTableWrite are registered on both clusters with the same config, so
    they have no shapes to tell apart.
    """
    if handler is None or handler_proto_type(handler) != _BLOCK_TABLE_WRITE_HANDLER:
        return
    has_bundle = getattr(handler, "block_bundle", None) is not None
    has_block = getattr(handler, "block", None) is not None
    if cluster == "bundle" and not has_bundle:
        raise ValueError(
            "This task targets the bundle cluster, but its BlockTableWriteHandler carries no "
            "block_bundle"
            + (" (it is bound to a single block)" if has_block else " (it is still an unfilled template)")
            + ". The bundle cluster's write implementation writes a bundle at a time, so "
            "block_bundle=<int> is required -- or hand the template to backfill / Pipeline to be "
            "instantiated per bundle."
        )
    if cluster == "block" and not has_block:
        raise ValueError(
            "This task targets the block cluster, but its BlockTableWriteHandler carries no block"
            + (" (it is bound to a block_bundle)" if has_bundle else " (it is still an unfilled template)")
            + ". The block cluster's write implementation writes block by block, so block=<Block> "
            "is required."
        )


class Task:
    def __init__(self, call_config, handler):
        """call_config / handler are duck-typed: they must provide to_proto_type() /
        to_proto_config().

        Typical combinations:
          - realtime:        BlockTableCallConfig + BlockTableWriteHandler(block=blk)
          - one-off with a result: InputsCallConfig + ReturnValueHandler (goes to the block
            cluster, see _route_cluster)
          - backfill:        BlockBundleCallConfig + BlockTableWriteHandler(block_bundle=n)
            or NormalTableWriteHandler
        """
        # task_id is generated inside the SDK and never exposed; every build gets a fresh uuid.
        self.call_config = call_config
        self.handler = handler
        self.task_id = uuid.uuid4().hex

    def to_dict(self) -> dict:
        d = {"task_id": self.task_id}
        if self.call_config is not None:
            d["functionCallConfig"] = {
                "type": self.call_config.to_proto_type(),
                "config": self.call_config.to_dict(),
            }
        if self.handler is not None:
            d["resultHandler"] = {
                "type": self.handler.to_proto_type(),
                "config": self.handler.to_dict(),
            }
        return d

    def _to_dto(self) -> TaskInputDTO:
        fcc = _ConfigDTO(
            type=self.call_config.to_proto_type() if self.call_config else "",
            config=self.call_config.to_proto_config() if self.call_config else b"",
        )
        rh = _ConfigDTO(
            type=self.handler.to_proto_type() if self.handler else "",
            config=self.handler.to_proto_config() if self.handler else b"",
        )
        return TaskInputDTO(
            task_id=self.task_id,
            function_call_config=fcc,
            result_handler=rh,
        )

    def submit(self, poll_interval: Optional[float] = None,
               timeout: Optional[float] = None,
               ttl_ms: Optional[int] = None,
               use_watch: Optional[bool] = None,
               cluster: Optional[str] = None) -> TaskResult:
        """timeout: how long the task may run on the worker (seconds), enforced by the worker;
        None uses the worker default.

        The ceiling is the worker's maxTaskTimeoutMs (8h in the current deployment); above that
        the worker rejects it with InvalidArgument.

        cluster: which coordinator to reserve the slot from. None (default) picks it
        automatically from the config/handler type (see _route_cluster); passing "block" /
        "bundle" explicitly overrides that.
        """
        target_cluster = (cluster if cluster is not None
                          else _route_cluster(self.call_config, self.handler))
        _check_handler_cluster(self.handler, target_cluster)
        dto = self._to_dto()
        resp = _client.submit_and_wait(
            dto,
            poll_interval=poll_interval,
            timeout=timeout,
            ttl_ms=ttl_ms,
            use_watch=use_watch,
            cluster=target_cluster,
        )
        return _parse_response(resp, self._plugin_name())

    async def submit_async(self, timeout: Optional[float] = None,
                           cluster: Optional[str] = None,
                           gate=None) -> TaskResult:
        """Async flavour of submit (used by batched backfill submission; see
        blockx/_async_engine.py).

        Semantically identical to submit, it just does not tie up a thread: one in-flight task
        occupies one coroutine.

        gate: the gate (SlotGate) that throttles and counts **slot reservation only**; None =
              unlimited. Waiting after a slot has been won does not hold the gate, so the
              in-flight count naturally equals the number of slots the backend can hand out.
        """
        target_cluster = (cluster if cluster is not None
                          else _route_cluster(self.call_config, self.handler))
        _check_handler_cluster(self.handler, target_cluster)
        dto = self._to_dto()
        resp = await _client.submit_and_wait_async(
            dto, timeout=timeout, cluster=target_cluster, gate=gate,
        )
        return _parse_response(resp, self._plugin_name())

    def _plugin_name(self) -> str:
        return (self.handler.to_proto_type()
                if self.handler is not None
                else _HANDLER_PLUGIN_NAME)


class TaskBuilder:
    @staticmethod
    def build(call_config, handler) -> Task:
        return Task(call_config=call_config, handler=handler)
