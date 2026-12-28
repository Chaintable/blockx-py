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
    .task_result.failure_message str  -- the worker's own account of the failure ("" on success)
    .handler_result          dict | list | bytes | None  -- the resultHandler's plugin payload
    .error                   str | None  -- "CODE: message", or just the code when there is no message
    .raw                     the raw response (GetTaskResultResponse / an adapted TaskUpdate)
"""

import json
import uuid
from dataclasses import dataclass, field
from typing import Optional, Any

from blockx._grpc_client import blockx as _client

from blockx._call_config import (
    BlockCallConfig,
    BundleCallConfig,
    DirectCallConfig,
)
from blockx._errors import explained_submit
from blockx._handler import DIRECT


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
    failure_message: str = ""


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
    # The worker's description of what went wrong (the function's exception, the rejected write,
    # ...). The SDK's copy of the proto lacked this field, so every failure reached the user as a
    # bare code.
    failure_message = getattr(exec_res, "failure_message", "") if exec_res else ""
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
            failure_message=failure_message,
        ),
        handler_result=handler_result,
        error=(f"{failure_code}: {failure_message}" if failure_code and failure_message
               else failure_code or None),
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
    """Decide which backend cluster a task lands on (block / bundle).

    blockx has two coordinators: block (realtime, one block at a time) and bundle (backfill,
    deployed separately); the proxy splits traffic by gRPC method path (see CLUSTER_* in
    blockx/_grpc_client/blockx/task.py).

    **The call config decides, on its own.** Now that a write handler carries no anchor there is
    nothing left for it to break a tie with:

      - BlockCallConfig   -> block
      - BundleCallConfig  -> bundle  (only that cluster can read bundle-partitioned data)
      - DirectCallConfig  -> block   (the only cluster that runs it with every handler it can be
                            paired with: the bundle worker registers no ReturnValue. Normal and
                            time table writes run on both, and nothing in the task tells a live
                            update from a full-table refresh, so batch jobs have to ask for
                            cluster="bundle" themselves)
    """
    if isinstance(call_config, BundleCallConfig):
        return "bundle"
    return "block"


def _check_handler_cluster(handler, cluster, call_config=None) -> None:
    """Reject a handler/config pairing the worker would only reject after every call has run.

    `BlockTableWriteHandler` reads its anchor off the call config, so it needs one that has an
    anchor to give. Paired with a `DirectCallConfig` there is none, and the worker finds that out
    in the **writer stage** -- after all the calls of the task have executed. Catching it here
    costs nothing and saves the compute.

    Only this handler is checked: ReturnValue is pinned to block by routing, and NormalTableWrite
    / TimeTableWrite are registered on both clusters with the same config.
    """
    if handler is None or handler_proto_type(handler) != _BLOCK_TABLE_WRITE_HANDLER:
        return
    if not isinstance(call_config, (BlockCallConfig, BundleCallConfig)):
        raise ValueError(
            "BlockTableWriteHandler takes the block or bundle it writes from the task's call "
            f"config, but this task's config is {type(call_config).__name__}, which has no anchor "
            "to give. Pair it with BlockCallConfig(block_id=...) or "
            "BundleCallConfig(bundle_id=...); DirectCallConfig can only be paired with "
            "ReturnValueHandler / NormalTableWriteHandler / TimeTableWriteHandler."
        )
    mode = _write_mode(handler)
    if mode != DIRECT and not isinstance(call_config, BundleCallConfig):
        # A current block worker rejects the mode, but one that predates write modes ignores it
        # and writes -- for verify_only, the one thing the caller asked not to happen.
        raise ValueError(
            f"BlockTableWriteHandler(mode={mode!r}) only works on bundle tasks: a block task "
            "can only write the block directly. Pair it with BundleCallConfig(bundle_id=...), "
            "or leave mode out for a block task."
        )


def _write_mode(handler) -> str:
    """The write mode a BlockTableWriteHandler asks for; "direct" for every other handler."""
    if handler is None or handler_proto_type(handler) != _BLOCK_TABLE_WRITE_HANDLER:
        return DIRECT
    return getattr(handler, "mode", DIRECT) or DIRECT


WRITE_MODE_UNSUPPORTED = "WRITE_MODE_UNSUPPORTED"


def _check_write_mode_result(handler, result: "TaskResult") -> "TaskResult":
    """Turn a success without `is_matched` into a failure when a write mode was asked for.

    A worker that predates write modes ignores unknown config fields, so it runs the task as a
    direct write and reports a plain success: verify_only would look like it verified while the
    bundle was in fact written. The missing `is_matched` is the only sign of that, so it is made
    a failure here instead of passing for a successful comparison. Debug runs are left alone:
    debug never writes, and a worker up to blockx v1.0.120 only previews under debug, so it
    returns no `is_matched` there.
    """
    mode = _write_mode(handler)
    if mode == DIRECT or getattr(handler, "debug", False):
        return result
    if not result.task_result.success:
        return result
    handler_result = result.handler_result
    if isinstance(handler_result, dict) and "is_matched" in handler_result:
        return result
    message = (f"the worker returned no is_matched for mode={mode!r}, so it ignored the mode and "
               "ran a direct write")
    result.task_result = _TaskResultView(
        success=False, failure_code=WRITE_MODE_UNSUPPORTED, retryable=False,
        failure_message=message,
    )
    result.error = f"{WRITE_MODE_UNSUPPORTED}: {message}"
    return result


class Task:
    def __init__(self, call_config, handler):
        """call_config / handler are duck-typed: they must provide to_proto_type() /
        to_proto_config().

        Typical combinations:
          - realtime:  BlockCallConfig(block_id=...) + BlockTableWriteHandler(target=...)
          - backfill:  BundleCallConfig(bundle_id=n) + BlockTableWriteHandler(target=...)
                       or NormalTableWriteHandler(target=...)
          - one-off with a result: DirectCallConfig + ReturnValueHandler (goes to the block
            cluster, see _route_cluster)
          - scheduled / full-table refresh: DirectCallConfig + NormalTableWriteHandler or
            TimeTableWriteHandler, submitted with cluster="bundle"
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

    @explained_submit("Task.submit")
    def submit(self, poll_interval: Optional[float] = None,
               timeout: Optional[float] = None,
               ttl_ms: Optional[int] = None,
               use_watch: Optional[bool] = None,
               cluster: Optional[str] = None) -> TaskResult:
        """timeout: how long the task may run on the worker (seconds), enforced by the worker;
        None uses the worker default.

        The ceiling is the worker's maxTaskTimeoutMs (8h in the current deployment); above that
        the worker rejects it with InvalidArgument.

        cluster: "block" (realtime) or "bundle" (batch). None (default) picks it from the call
        config: BundleCallConfig goes to bundle, everything else to block.

        Pass cluster="bundle" for a scheduled or full-table job that writes a normal or time
        table through DirectCallConfig; otherwise it competes with live pipelines on the block
        cluster. Use a few thousand entries per task there: each task is one asynchronous batch
        write job, and success means the job was submitted, not that the rows are readable yet.
        """
        target_cluster = (cluster if cluster is not None
                          else _route_cluster(self.call_config, self.handler))
        _check_handler_cluster(self.handler, target_cluster, self.call_config)
        dto = self._to_dto()
        resp = _client.submit_and_wait(
            dto,
            poll_interval=poll_interval,
            timeout=timeout,
            ttl_ms=ttl_ms,
            use_watch=use_watch,
            cluster=target_cluster,
        )
        return _check_write_mode_result(self.handler,
                                        _parse_response(resp, self._plugin_name()))

    @explained_submit("Task.submit_async")
    async def submit_async(self, timeout: Optional[float] = None,
                           cluster: Optional[str] = None,
                           gate=None) -> TaskResult:
        """Async flavour of submit (used by batched backfill submission; see
        blockx/_async_engine.py).

        Semantically identical to submit, it just does not tie up a thread: one in-flight task
        occupies one coroutine.

        cluster: same as submit; pass "bundle" for a scheduled or full-table job that writes a
        table through DirectCallConfig.

        gate: the gate (SlotGate) that throttles and counts **slot reservation only**; None =
              unlimited. Waiting after a slot has been won does not hold the gate, so the
              in-flight count naturally equals the number of slots the backend can hand out.
        """
        target_cluster = (cluster if cluster is not None
                          else _route_cluster(self.call_config, self.handler))
        _check_handler_cluster(self.handler, target_cluster, self.call_config)
        dto = self._to_dto()
        resp = await _client.submit_and_wait_async(
            dto, timeout=timeout, cluster=target_cluster, gate=gate,
        )
        return _check_write_mode_result(self.handler,
                                        _parse_response(resp, self._plugin_name()))

    def _plugin_name(self) -> str:
        return (self.handler.to_proto_type()
                if self.handler is not None
                else _HANDLER_PLUGIN_NAME)


class TaskBuilder:
    @staticmethod
    def build(call_config, handler) -> Task:
        return Task(call_config=call_config, handler=handler)
