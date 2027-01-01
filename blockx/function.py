"""function — synchronous calls into a registered function (sync-invoker).

    from blockx import function
    function.call("space.name", 1, 2, 3)
    a, b = function.call_many([("space.fn1", 1), ("space.fn2", 2)])   # notebook or sync function, <= 10

Every way of running a function names it by its registered id: nothing in the SDK ships source
code to the server, which refuses inline code outside its dedicated function-testing deployment.
"""

import itertools
import json
import os
import time
from typing import Any

# Default timeout (seconds) for a plain call; the gRPC RPC deadline leaves a little more
# buffer than the business deadline. Note: the blockx sync-invoker currently caps the
# business deadline at 5s, so keep the default at or below that.
_DEFAULT_TIMEOUT = 5.0
_RPC_TIMEOUT_BUFFER = 5.0

# Largest batch function.call_many accepts. BlockX itself takes more; 10 is the product limit.
CALL_MANY_MAX_CALLS = 10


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
    """A function.call or function.call_many failure. Batch item failures include
    the zero-based index and function_id, including when returned as values.

    Use code and retryable for control flow (see sync_invoker.md §4.3).
    The message field preserves the original error text.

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


def _rpc_error(exc) -> FunctionInvokeError:
    import grpc
    from blockx._grpc_client.blockx import sync_invoker

    code = exc.code()
    return FunctionInvokeError(
        code=code.name if code is not None else "RPC_ERROR",
        message=exc.details() or str(exc),
        retryable=code in (grpc.StatusCode.RESOURCE_EXHAUSTED, grpc.StatusCode.UNAVAILABLE),
        call_id=sync_invoker.call_id_from_rpc_error(exc),
    )


def _execution_error(result, *, index=None, function_id="") -> FunctionInvokeError:
    from blockx._grpc_client.blockx import sync_invoker

    failure = result.failure
    return FunctionInvokeError(
        code=sync_invoker.failure_code_name(failure.code),
        message=failure.message,
        retryable=failure.retryable,
        call_id=result.call_id,
        origin=sync_invoker.failure_origin_name(failure.origin),
        index=index,
        function_id=function_id,
    )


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
    except grpc.RpcError as exc:
        raise _rpc_error(exc) from exc

    if not resp.success:
        raise _execution_error(resp)
    return _decode_result(resp.result_json)


def call_many(calls, *, timeout: float = _DEFAULT_TIMEOUT, raise_on_error: bool = True) -> list:
    """Run up to 10 registered functions in parallel; returns their values in input order.

    Callable from a notebook (or script) and from a function invoked synchronously (console
    test, function debug/invoke, or OpenAPI — where sync-invoker provides the in-function
    implementation). Nested call_many batches inside a function are not allowed. Functions
    running in a Pipeline or BlockX Worker task do not support call_many and must use
    function.call.

    Args:
        calls:          (function_id, *args) tuples, at most 10; each one takes the same arguments
                        as function.call.
        timeout:        seconds shared by the whole batch. From a notebook, defaults to 5s
                        (also the server cap; 0/None uses the server default). Inside a
                        synchronously invoked function, inherits the caller's remaining deadline
                        by default and can only shorten it.
        raise_on_error: True raises the first failed item's FunctionInvokeError (its index and
                        function_id say which one) as soon as it fails; BlockX cancels the rest.
                        False puts a FunctionInvokeError in each failed slot and keeps the other
                        values.
    """
    if _in_executor_runtime():
        raise RuntimeError(
            "function.call_many can only be called from a notebook; "
            "inside a function use function.call"
        )

    if not isinstance(raise_on_error, bool):
        raise TypeError("raise_on_error must be a bool")
    if isinstance(calls, (str, bytes, bytearray, dict)):
        raise TypeError("calls must be a list of (function_id, *args) tuples")
    size = len(calls) if hasattr(calls, "__len__") else None
    # Read at most one past the limit, so an endless generator is refused instead of filling
    # memory.
    calls = list(itertools.islice(calls, CALL_MANY_MAX_CALLS + 1))
    if len(calls) > CALL_MANY_MAX_CALLS:
        got = size if size is not None else f"more than {CALL_MANY_MAX_CALLS}"
        raise ValueError(f"function.call_many takes at most {CALL_MANY_MAX_CALLS} calls, got {got}")

    encoded = []
    for index, entry in enumerate(calls):
        if not isinstance(entry, (list, tuple)):
            raise TypeError(f"call_many[{index}] must be a (function_id, *args) tuple or list")
        if not entry or not isinstance(entry[0], str) or not entry[0].strip():
            raise ValueError(f"call_many[{index}] must start with a non-empty function_id string")
        encoded.append((entry[0], _encode_args(entry[1:])))
    if not encoded:
        return []

    import grpc
    from blockx._grpc_client.blockx import sync_invoker

    try:
        resp = sync_invoker.invoke_many(encoded, _deadline_ms(timeout), raise_on_error,
                                        _rpc_timeout(timeout))
    except grpc.RpcError as exc:
        raise _rpc_error(exc) from exc

    if len(resp.items) != len(encoded) or any(item.index != i for i, item in enumerate(resp.items)):
        raise FunctionInvokeError("FAILURE_CODE_CALL_FAILED", "invalid multicall response", origin="FAILURE_ORIGIN_SYSTEM")

    results = []
    for item in resp.items:
        if item.success:
            results.append(_decode_result(item.result_json))
        else:
            results.append(_execution_error(item, index=item.index, function_id=item.function_id))
    if raise_on_error:
        if 0 <= resp.first_error_index < len(results):
            exc = results[resp.first_error_index]
            if isinstance(exc, FunctionInvokeError):
                raise exc
        for result in results:
            if isinstance(result, FunctionInvokeError):
                raise result
    return results
