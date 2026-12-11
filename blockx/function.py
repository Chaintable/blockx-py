"""function — synchronous calls into a registered function (sync-invoker).

    from blockx import function
    function.call("space.name", 1, 2, 3)

Every way of running a function names it by its registered id: nothing in the SDK ships source
code to the server, which refuses inline code outside its dedicated function-testing deployment.
"""

import json
import math
import os
import time
from typing import Any

# Default timeout (seconds) for a plain call; the gRPC RPC deadline leaves a little more
# buffer than the business deadline. Note: the blockx sync-invoker currently caps the
# business deadline at 5s, so keep the default at or below that.
_DEFAULT_TIMEOUT = 5.0
_RPC_TIMEOUT_BUFFER = 5.0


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
                 call_id: str = "", origin: str = "", *, index=None, function_id: str = ""):
        self.code = code
        self.message = message
        self.retryable = retryable
        self.call_id = call_id
        self.origin = origin
        self.index = index
        self.function_id = function_id
        if index is not None:
            target = f" ({function_id})" if function_id else ""
            message = f"call_many[{index}]{target}: {message}"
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

    import grpc  # noqa: F401  # deferred to call time so importing blockx stays cheap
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


def call_many(calls, *, timeout=None, raise_on_error: bool = True) -> list:
    """Run registered functions concurrently and return results in input order.

    Each item is a (function_id, *args) tuple or list. timeout is a shared
    deadline in seconds. With raise_on_error=False, failed slots contain
    FunctionInvokeError instances.
    """
    if _in_executor_runtime():
        from blockx_runtime.restricted import _subcall_call_many

        return _subcall_call_many(calls, timeout=timeout, raise_on_error=raise_on_error)

    if not isinstance(raise_on_error, bool):
        raise TypeError("raise_on_error must be a bool")
    if timeout is not None:
        if isinstance(timeout, bool) or not isinstance(timeout, (int, float)):
            raise TypeError("timeout must be a positive number or None")
        if not 0 < timeout <= (2**63 - 1) // 1000 or not math.isfinite(timeout):
            raise ValueError("timeout must be a positive finite number")
        deadline_ms = min(_deadline_ms(timeout), 2**63 - 1)
    else:
        deadline_ms = 0
    if isinstance(calls, (str, bytes, bytearray, dict)):
        raise TypeError("calls must be an iterable of (function_id, *args) tuples")

    encoded = []
    for index, entry in enumerate(calls):
        if not isinstance(entry, (list, tuple)):
            raise TypeError(f"call_many[{index}] must be a (function_id, *args) tuple or list")
        if not entry or not isinstance(entry[0], str) or not entry[0].strip():
            raise ValueError(f"call_many[{index}] must start with a non-empty function_id string")
        if index == 256:
            raise ValueError("call_many batch size exceeds 256")
        encoded.append((entry[0], _encode_args(entry[1:])))
    if not encoded:
        return []

    import grpc
    from blockx._grpc_client.blockx import sync_invoker

    try:
        resp = sync_invoker.invoke_many(encoded, deadline_ms, raise_on_error, _rpc_timeout(timeout))
    except grpc.RpcError as exc:
        code = exc.code()
        origin = {
            grpc.StatusCode.INVALID_ARGUMENT: "USER",
            grpc.StatusCode.RESOURCE_EXHAUSTED: "CAPACITY",
            grpc.StatusCode.UNAVAILABLE: "SYSTEM",
            grpc.StatusCode.INTERNAL: "SYSTEM",
            grpc.StatusCode.UNIMPLEMENTED: "SYSTEM",
        }.get(code, "UNKNOWN")
        raise FunctionInvokeError(
            code=code.name if code is not None else "RPC_ERROR",
            message=exc.details() or str(exc),
            retryable=_status_retryable(code),
            call_id=sync_invoker.call_id_from_rpc_error(exc),
            origin=origin,
        ) from exc

    if len(resp.items) != len(encoded) or any(item.index != i for i, item in enumerate(resp.items)):
        raise FunctionInvokeError("CALL_FAILED", "invalid multicall response", origin="SYSTEM")

    results = []
    for item in resp.items:
        if item.success:
            results.append(_decode_result(item.result_json))
        else:
            failure = item.failure
            results.append(FunctionInvokeError(
                code=sync_invoker.failure_code_name(failure.code).split("FAILURE_CODE_")[-1],
                message=failure.message,
                retryable=failure.retryable,
                call_id=item.call_id,
                origin=sync_invoker.failure_origin_name(failure.origin).split("FAILURE_ORIGIN_")[-1] or "UNKNOWN",
                index=item.index,
                function_id=item.function_id,
            ))
    if raise_on_error:
        if 0 <= resp.first_error_index < len(results):
            exc = results[resp.first_error_index]
            if isinstance(exc, FunctionInvokeError):
                raise exc
        for result in results:
            if isinstance(result, FunctionInvokeError):
                raise result
    return results
