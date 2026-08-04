"""Function — Function service 还没好，本轮把代码内联到 task 里直接传过去执行.

triggerSources 里的 entry 必须在 functionId（远端 function service 已存的元信息）
与 code.sourceCode（内联代码）之间二选一。详见 docs/blockx-grpc-tutorial.md
里的 task JSON 例子。

用法（v1.0 first cut）：
    fn = Function(source_code='''
def _(record, code_hash):
    ...
''')
    BlockTableCallConfig(
        block=blk,
        triggerSources=[{"table": "...", "func": fn, "params": [...]}],
    )

未来 function service 可用时新增 mode='remote'：
    Function(name='trace_to_contract', mode='remote') —— functionId 由 service 分配。
"""

import json
import os
import time
from typing import Any, Optional

# 普通调用 timeout（秒）默认值；gRPC RPC deadline 比业务 deadline 多留一点 buffer。
# 注意：blockx sync-invoker 当前业务 deadline 上限是 5s，默认值不要超过它。
_DEFAULT_TIMEOUT = 5.0
_RPC_TIMEOUT_BUFFER = 5.0


class Function:
    def __init__(self,
                 source_code: Optional[str] = None,
                 function_id: str = "",
                 name: str = "",
                 mode: str = "inline"):
        # mode 暂时只允许 inline；其余值留 NotImplementedError 提示后续扩展
        if mode not in ("inline",):
            raise NotImplementedError(
                f"blockx.Function mode={mode!r} not implemented; only 'inline' supported in v1.0"
            )
        if not source_code and not function_id:
            raise ValueError("Function 需要 source_code（内联模式）或 function_id（远端模式）")
        if source_code and function_id:
            raise ValueError("source_code 和 function_id 互斥，只能传一个")
        self.source_code = source_code or ""
        self.function_id = function_id or ""
        self.name = name
        self.mode = mode

    def to_trigger_dict(self) -> dict:
        """渲染为 triggerSources[i] 里的 functionId 或 code 片段。"""
        d = {"functionId": self.function_id}
        if self.source_code:
            d["code"] = {"sourceCode": self.source_code}
        return d


# ===========================================================================
# 同步调用已注册 function（sync-invoker）
#
#   from blockx import function
#   function.call("yangzichao.zctest4", 1, 2, 3)        # -> 返回值，失败抛异常
#
# 接入契约见 docs/function_invoker/sync_invoker.md；gRPC plumbing 在
# blockx/_grpc_client/blockx/sync_invoker.py。
# ===========================================================================


class FunctionInvokeError(Exception):
    """function.call 失败（准入层 non-OK status 或执行层 success=False）统一抛这个。

    对齐旧 SDK 的 FunctionCallError 手感：调用方拿到结果就是返回值，出错就是异常。
    不要从 message 文本推断控制流，按 code / retryable 字段判断（见 sync_invoker.md §4.3）。
    """

    def __init__(self, code: str, message: str, retryable: bool = False,
                 call_id: str = ""):
        self.code = code
        self.message = message
        self.retryable = retryable
        self.call_id = call_id
        suffix = f" (call_id={call_id})" if call_id else ""
        super().__init__(f"[{code}] {message}{suffix}")


def _encode_args(args) -> bytes:
    """业务参数 → JSON array 原始 bytes（datetime/bytes 兜底复用 call_config._json_default）。"""
    from blockx._call_config import _json_default
    return json.dumps(list(args), ensure_ascii=False, default=_json_default).encode("utf-8")


def _deadline_ms(timeout) -> int:
    """业务 timeout（秒）→ 绝对 deadline_unix_ms；假/<=0 → 0（用服务端默认）。"""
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
    """准入层 gRPC status 是否可重试：RESOURCE_EXHAUSTED / UNAVAILABLE（见 sync_invoker.md §4.1）。"""
    import grpc
    return code in (grpc.StatusCode.RESOURCE_EXHAUSTED, grpc.StatusCode.UNAVAILABLE)


# 通过此环境变量，判断 SDK 此时是否在 BlockX 内运行。
def _in_executor_runtime() -> bool:
    return os.getenv("BLOCKX_EXECUTOR_RUNTIME") == "1"


# 当 SDK 代码在 BlockX 内运行时，使用 BlockX 提供的接口执行 function call。
def _executor_subcall(function_id: str, args) -> Any:
    # BLOCKX_EXECUTOR_RUNTIME 只由 BlockX executor 设置。此时当前调用已经被
    # Worker 接管，嵌套的 function.call() 必须通过注入的 blockx_sdk provider
    # 留在同一个 task tree 里，而不是重新发起一次 sync-invoker RPC。
    # 这里保持 lazy import，避免普通 blockx-py 用户安装 executor 包或它的依赖。
    try:
        from blockx_sdk import runtime
    except ModuleNotFoundError as exc:
        raise RuntimeError(
            "BLOCKX_EXECUTOR_RUNTIME is set but blockx_sdk is not available"
        ) from exc

    return runtime.get_provider().subcall(function_id, list(args))


def call(function_id: str, *args, timeout: float = _DEFAULT_TIMEOUT) -> Any:
    """同步执行已注册 function，返回其返回值；失败抛 FunctionInvokeError。

    Args:
        function_id: 已注册的 function id，如 "yangzichao.zctest4"（space.name）。
        *args:       业务参数，按位置传给目标函数（序列化为 JSON array）。
        timeout:     秒；换算成绝对 deadline，子调用继承不可放宽。0/None 用服务端默认。
    """
    # 如果 SDK 代码在 BlockX 内运行，则分流到 BlockX 的运行逻辑执行 function call。
    if _in_executor_runtime():
        return _executor_subcall(function_id, args)

    import grpc  # noqa: F401  # 延迟到调用时，保持 Function 类 import 轻量
    from blockx._grpc_client.blockx import sync_invoker

    args_json = _encode_args(args)
    deadline_ms = _deadline_ms(timeout)
    try:
        resp = sync_invoker.invoke(function_id, args_json, deadline_ms,
                                   rpc_timeout=_rpc_timeout(timeout))
    except grpc.RpcError as e:  # 准入层：non-OK status，不降级成 success=False
        code = e.code()
        raise FunctionInvokeError(
            code=code.name if code is not None else "RPC_ERROR",
            message=e.details() or str(e),
            retryable=_status_retryable(code),
            call_id=sync_invoker.call_id_from_rpc_error(e),
        ) from e

    if not resp.success:  # 执行层：gRPC OK + success=False + Failure
        raise FunctionInvokeError(
            code=sync_invoker.failure_code_name(resp.failure.code),
            message=resp.failure.message,
            retryable=resp.failure.retryable,
            call_id=resp.call_id,
        )
    return _decode_result(resp.result_json)
