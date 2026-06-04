"""Real 实现：sync-invoker 同步函数调用（gRPC unary 直打实例）。

一次 Invoke / DebugInvoke = function_id + args_json → 同一次 RPC 返回
result_json / call_id / 归因时长。接入契约见 docs/function_invoker/sync_invoker.md，
proto 见 blockx/_grpc_client/proto/sync_invoker.proto（package syncinvoker.v1）。

上层（blockx/function.py）只传原生类型；pb2 构造 / 调 stub 收在这里。
"""

import blockx._grpc_client as grpc_client  # noqa: F401  # pb2 path 注入

import sync_invoker_pb2  # noqa: E402
import sync_invoker_pb2_grpc  # noqa: E402

from blockx._grpc_client import connection  # noqa: E402

# 准入层失败时 call_id 通过 trailer 携带（见 sync_invoker.md §4.1）。
_CALL_ID_TRAILER = "x-blockx-sync-call-id"


def _stub(addr=None):
    return sync_invoker_pb2_grpc.SyncInvokerServiceStub(
        connection.sync_invoker_channel(addr)
    )


def invoke(function_id: str, args_json: bytes, deadline_unix_ms: int,
           addr: str = None, rpc_timeout: float = None):
    """Open-API 路径：执行 function_id，返回 InvokeResponse（不含 stdout/stderr）。"""
    req = sync_invoker_pb2.InvokeRequest(
        function_id=function_id,
        args_json=args_json or b"",
        deadline_unix_ms=int(deadline_unix_ms or 0),
    )
    return _stub(addr).Invoke(req, timeout=rpc_timeout)


def debug_invoke(function_id: str, args_json: bytes, deadline_unix_ms: int,
                 addr: str = None, rpc_timeout: float = None):
    """页面 debug 路径：与 Invoke 语义一致，额外回传 debug_output（stdout/stderr/traceback）。"""
    req = sync_invoker_pb2.DebugInvokeRequest(
        function_id=function_id,
        args_json=args_json or b"",
        deadline_unix_ms=int(deadline_unix_ms or 0),
    )
    return _stub(addr).DebugInvoke(req, timeout=rpc_timeout)


def failure_code_name(code) -> str:
    """执行层 FailureCode 枚举值 → 名字（如 FAILURE_CODE_CALL_FAILED）；解析不出回退数字。"""
    try:
        return sync_invoker_pb2.FailureCode.Name(code)
    except Exception:  # noqa: BLE001
        return str(code)


def call_id_from_rpc_error(err) -> str:
    """从准入层 RpcError 的 trailing metadata 里捞 call_id（拿不到回退空串）。"""
    try:
        for k, v in (err.trailing_metadata() or []):
            if k == _CALL_ID_TRAILER:
                return v
    except Exception:  # noqa: BLE001
        pass
    return ""
