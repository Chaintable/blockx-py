"""Function — the Function service is not ready yet, so for now the code is inlined into the
task and shipped along for execution.

An entry in triggerSources prefers functionId (metadata already stored in the remote function
service) and falls back to the inline code.sourceCode when that is empty. See the task JSON
examples in docs/blockx-grpc-tutorial.md.

Usage (v1.0 first cut):
    fn = Function(source_code='''
def _(record, code_hash):
    ...
''')
    BlockTableCallConfig(
        block=blk,
        triggerSources=[{"table": "...", "func": fn, "params": [...]}],
    )

Once the function service exists, mode='remote' will be added:
    Function(name='trace_to_contract', mode='remote') -- functionId assigned by the service.
"""

import json
import os
import time
from typing import Any, Optional

# Default timeout (seconds) for a plain call; the gRPC RPC deadline leaves a little more
# buffer than the business deadline. Note: the blockx sync-invoker currently caps the
# business deadline at 5s, so keep the default at or below that.
_DEFAULT_TIMEOUT = 5.0
_RPC_TIMEOUT_BUFFER = 5.0


class Function:
    def __init__(self,
                 source_code: Optional[str] = None,
                 function_id: str = "",
                 name: str = "",
                 mode: str = "inline"):
        # mode only allows inline for now; other values raise NotImplementedError as a hint
        # that this is where future modes plug in
        if mode not in ("inline",):
            raise NotImplementedError(
                f"blockx.Function mode={mode!r} not implemented; only 'inline' supported in v1.0"
            )
        if not source_code and not function_id:
            raise ValueError("Function needs source_code (inline mode) or function_id (remote mode)")
        self.source_code = source_code or ""
        self.function_id = function_id or ""
        self.name = name
        self.mode = mode

    def to_trigger_dict(self) -> dict:
        """Render the combined functionId / code fields of a triggerSources[i] entry."""
        d = {"functionId": self.function_id}
        if self.source_code:
            d["code"] = {"sourceCode": self.source_code}
        return d


# ===========================================================================
# Synchronous calls into an already registered function (sync-invoker)
#
#   from blockx import function
#   function.call("yangzichao.zctest4", 1, 2, 3)        # -> return value, raises on failure
#
# The integration contract is in docs/function_invoker/sync_invoker.md; the gRPC plumbing
# lives in blockx/_grpc_client/blockx/sync_invoker.py.
# ===========================================================================


class FunctionInvokeError(Exception):
    """Raised for every function.call failure (admission-layer non-OK status or execution-layer
    success=False).

    Same feel as the old SDK's FunctionCallError: a caller either gets the return value or an
    exception. Do not infer control flow from the message text -- branch on the code /
    retryable fields instead (see sync_invoker.md §4.3).

    origin says who the failure belongs to (FAILURE_ORIGIN_USER = the function's own code,
    _SYSTEM = blockx, _CAPACITY = no room to run it right now, _UNKNOWN). It is empty against a
    sync-invoker old enough not to set the field, and empty for admission-layer failures, which
    carry a gRPC status instead.
    """

    def __init__(self, code: str, message: str, retryable: bool = False,
                 call_id: str = "", origin: str = ""):
        self.code = code
        self.message = message
        self.retryable = retryable
        self.call_id = call_id
        self.origin = origin
        suffix = f" (call_id={call_id})" if call_id else ""
        super().__init__(f"[{code}] {message}{suffix}")


def _encode_args(args) -> bytes:
    """Business arguments -> raw bytes of a JSON array (datetime/bytes fall back to
    call_config._json_default)."""
    from blockx._call_config import _json_default
    return json.dumps(list(args), ensure_ascii=False, default=_json_default).encode("utf-8")


def _deadline_ms(timeout) -> int:
    """Business timeout (seconds) -> absolute deadline_unix_ms; falsy or <=0 -> 0, meaning the
    server default."""
    if not timeout or timeout <= 0:
        return 0
    return int((time.time() + timeout) * 1000)


def _rpc_timeout(timeout):
    if not timeout or timeout <= 0:
        return None
    return timeout + _RPC_TIMEOUT_BUFFER


def _decode_result(raw: bytes):
    if not raw:
        return None
    return json.loads(raw.decode("utf-8") if isinstance(raw, (bytes, bytearray)) else raw)


def _status_retryable(code) -> bool:
    """Whether an admission-layer gRPC status is retryable: RESOURCE_EXHAUSTED / UNAVAILABLE
    (see sync_invoker.md §4.1)."""
    import grpc
    return code in (grpc.StatusCode.RESOURCE_EXHAUSTED, grpc.StatusCode.UNAVAILABLE)


# This environment variable tells the SDK whether it is currently running inside BlockX.
def _in_executor_runtime() -> bool:
    return os.getenv("BLOCKX_EXECUTOR_RUNTIME") == "1"


# When SDK code runs inside BlockX, function calls go through the interface BlockX provides.
def _executor_subcall(function_id: str, args) -> Any:
    # BLOCKX_EXECUTOR_RUNTIME is only set by the BlockX executor. At that point the current
    # call is already owned by the Worker, so a nested function.call() has to stay in the same
    # task tree via the injected blockx_sdk provider instead of firing a fresh sync-invoker RPC.
    # The import stays lazy so ordinary blockx-py users need not install the executor package
    # or its dependencies.
    try:
        from blockx_sdk import runtime
    except ModuleNotFoundError as exc:
        raise RuntimeError(
            "BLOCKX_EXECUTOR_RUNTIME is set but blockx_sdk is not available"
        ) from exc

    return runtime.get_provider().subcall(function_id, list(args))


def call(function_id: str, *args, timeout: float = _DEFAULT_TIMEOUT) -> Any:
    """Run a registered function synchronously and return its value; raises FunctionInvokeError
    on failure.

    Args:
        function_id: id of a registered function, e.g. "yangzichao.zctest4" (space.name).
        *args:       business arguments, passed positionally to the target function
                     (serialised as a JSON array).
        timeout:     seconds; converted to an absolute deadline that sub-calls inherit and
                     cannot widen. 0/None uses the server default.
    """
    # When SDK code runs inside BlockX, dispatch to BlockX's own execution path for the call.
    if _in_executor_runtime():
        return _executor_subcall(function_id, args)

    import grpc  # noqa: F401  # deferred to call time so importing Function stays cheap
    from blockx._grpc_client.blockx import sync_invoker

    args_json = _encode_args(args)
    deadline_ms = _deadline_ms(timeout)
    try:
        resp = sync_invoker.invoke(function_id, args_json, deadline_ms,
                                   rpc_timeout=_rpc_timeout(timeout))
    except grpc.RpcError as e:  # admission layer: non-OK status, never folded into success=False
        code = e.code()
        raise FunctionInvokeError(
            code=code.name if code is not None else "RPC_ERROR",
            message=e.details() or str(e),
            retryable=_status_retryable(code),
            call_id=sync_invoker.call_id_from_rpc_error(e),
        ) from e

    if not resp.success:  # execution layer: gRPC OK + success=False + Failure
        raise FunctionInvokeError(
            code=sync_invoker.failure_code_name(resp.failure.code),
            message=resp.failure.message,
            retryable=resp.failure.retryable,
            call_id=resp.call_id,
            origin=sync_invoker.failure_origin_name(resp.failure.origin),
        )
    return _decode_result(resp.result_json)
