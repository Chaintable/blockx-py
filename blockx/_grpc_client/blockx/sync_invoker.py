"""Real implementation: sync-invoker synchronous function calls (gRPC unary via the proxy).

One Invoke = function_id + args_json -> the same RPC returns result_json / call_id / the
attributed duration. The integration contract is in docs/function_invoker/sync_invoker.md,
the proto in blockx/_grpc_client/proto/sync_invoker.proto (package syncinvoker.v1).

Callers above (blockx/function.py) only pass native types; building pb2 messages and calling
the stub is confined to this module.
"""

import blockx._grpc_client as grpc_client  # noqa: F401  # injects the pb2 path

import sync_invoker_pb2  # noqa: E402
import sync_invoker_pb2_grpc  # noqa: E402

from blockx._grpc_client import connection  # noqa: E402

# On an admission-layer failure the call_id travels in a trailer (see sync_invoker.md §4.1).
_CALL_ID_TRAILER = "x-blockx-sync-call-id"


def _stub():
    return sync_invoker_pb2_grpc.SyncInvokerServiceStub(
        connection.sync_invoker_channel()
    )


def invoke(function_id: str, args_json: bytes, deadline_unix_ms: int,
           rpc_timeout: float = None):
    """Open-API path: run function_id and return the InvokeResponse (no stdout/stderr)."""
    req = sync_invoker_pb2.InvokeRequest(
        function_id=function_id,
        args_json=args_json or b"",
        deadline_unix_ms=int(deadline_unix_ms or 0),
    )
    return _stub().Invoke(req, timeout=rpc_timeout)


def invoke_many(calls, deadline_unix_ms: int, fail_fast: bool, rpc_timeout: float = None):
    req = sync_invoker_pb2.InvokeManyRequest(
        calls=[
            sync_invoker_pb2.InvokeManyCall(function_id=function_id, args_json=args_json)
            for function_id, args_json in calls
        ],
        deadline_unix_ms=deadline_unix_ms,
        fail_fast=fail_fast,
    )
    return _stub().InvokeMany(req, timeout=rpc_timeout)


def failure_code_name(code) -> str:
    """Execution-layer FailureCode enum value -> name (e.g. FAILURE_CODE_CALL_FAILED); falls
    back to the number when it cannot be resolved."""
    try:
        return sync_invoker_pb2.FailureCode.Name(code)
    except Exception:  # noqa: BLE001
        return str(code)


def failure_origin_name(origin) -> str:
    """Failure.origin enum value -> name (FAILURE_ORIGIN_USER / _SYSTEM / _CAPACITY / _UNKNOWN);
    empty string for UNSPECIFIED, which is what an older sync-invoker that never sets the field
    decodes to."""
    try:
        if not origin:
            return ""
        return sync_invoker_pb2.FailureOrigin.Name(origin)
    except Exception:  # noqa: BLE001
        return str(origin)


def call_id_from_rpc_error(err) -> str:
    """Pull the call_id out of an admission-layer RpcError's trailing metadata (empty string
    when absent)."""
    try:
        for k, v in (err.trailing_metadata() or []):
            if k == _CALL_ID_TRAILER:
                return v
    except Exception:  # noqa: BLE001
        pass
    return ""
