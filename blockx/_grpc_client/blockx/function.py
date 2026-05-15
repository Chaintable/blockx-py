"""Function Call RPC wrapper."""

import blockx._grpc_client as grpc_client  # noqa: F401  # inject pb2 path
import function_pb2
import function_pb2_grpc
from blockx._grpc_client import connection

def call_function(function_id: str, arguments: bytes) -> dict:
    """Call function via FunctionCallService (over domain socket)."""
    channel = connection.function_channel()
    stub = function_pb2_grpc.FunctionCallServiceStub(channel)
    req = function_pb2.CallRequest(
        function_id=function_id,
        arguments=arguments,
    )
    resp = stub.Call(req)
    
    # Parse resp (CallResponse)
    # blockdb-py's value_to_py is used as a runtime dependency
    # to avoid strict dependency on blockdb-py if not installed.
    try:
        from blockdb._grpc_client.blockdb._serde import value_to_py
    except ImportError:
        def value_to_py(val):
            kind = val.WhichOneof("kind")
            if kind is None:
                return None
            return getattr(val, kind)
    
    return {
        "success": resp.success,
        "error_message": resp.error_message,
        "failure_code": resp.failure_code,
        "retryable": resp.retryable,
        "trace_id": resp.trace_id,
        "return_value": value_to_py(resp.return_value) if resp.HasField("return_value") else None,
    }
