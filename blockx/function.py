"""Function — Function service 还没好，本轮把代码内联到 task 里直接传过去执行.

triggerSources 里的 entry 优先看 functionId（远端 function service 已存的元信息），
为空时退而求其次用 code.sourceCode 内联代码。详见 docs/blockx-grpc-tutorial.md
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
import time
from dataclasses import dataclass
from typing import Any, Optional

# 普通调用 timeout（秒）默认值；gRPC RPC deadline 比业务 deadline 多留一点 buffer。
_DEFAULT_TIMEOUT = 30.0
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
        self.source_code = source_code or ""
        self.function_id = function_id or ""
        self.name = name
        self.mode = mode

    def to_trigger_dict(self) -> dict:
        """渲染为 triggerSources[i] 里 functionId / code 两个字段的合体片段."""
        d = {"functionId": self.function_id}
        if self.source_code:
            d["code"] = {"sourceCode": self.source_code}
        return d


# ===========================================================================
# 同步调用已注册 function（sync-invoker）
#
#   from blockx import function
#   function.call("yangzichao.zctest4", 1, 2, 3)        # -> 返回值，失败抛异常
#   function.debug_call("yangzichao.zctest4", 1, 2, 3)  # -> DebugResult（含 stdout/traceback）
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


@dataclass
class DebugResult:
    """function.debug_call 的返回：成功/失败都不抛，诊断信息都放这里。"""
    success: bool
    result: Any = None                 # success=True 时为解码后的返回值
    failure_code: str = ""             # success=False 时的 FailureCode 名
    failure_message: str = ""
    retryable: bool = False
    call_id: str = ""
    execution_duration_ms: int = 0
    stdout_stderr: str = ""            # 捕获的 stdout/stderr 尾部
    truncated: bool = False
    error_stack: str = ""             # 失败时用户代码 traceback
    local_vars: Optional[dict] = None  # 出错行局部变量


def _encode_args(args) -> bytes:
    """业务参数 → JSON array 原始 bytes（datetime/bytes 兜底复用 call_config._json_default）。"""
    from blockx.call_config import _json_default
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


def call(function_id: str, *args, timeout: float = _DEFAULT_TIMEOUT) -> Any:
    """同步执行已注册 function，返回其返回值；失败抛 FunctionInvokeError。

    Args:
        function_id: 已注册的 function id，如 "yangzichao.zctest4"（space.name）。
        *args:       业务参数，按位置传给目标函数（序列化为 JSON array）。
        timeout:     秒；换算成绝对 deadline，子调用继承不可放宽。0/None 用服务端默认。
    """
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


def debug_call(function_id: str, *args, timeout: float = _DEFAULT_TIMEOUT) -> DebugResult:
    """同 call，但走 DebugInvoke：额外回传 stdout/stderr 尾部、traceback、出错行局部变量。

    成功/失败都返回 DebugResult（不抛执行层异常）；仅准入层失败抛 FunctionInvokeError。
    """
    import grpc
    from blockx._grpc_client.blockx import sync_invoker

    args_json = _encode_args(args)
    deadline_ms = _deadline_ms(timeout)
    try:
        resp = sync_invoker.debug_invoke(function_id, args_json, deadline_ms,
                                         rpc_timeout=_rpc_timeout(timeout))
    except grpc.RpcError as e:
        code = e.code()
        raise FunctionInvokeError(
            code=code.name if code is not None else "RPC_ERROR",
            message=e.details() or str(e),
            retryable=_status_retryable(code),
            call_id=sync_invoker.call_id_from_rpc_error(e),
        ) from e

    dbg = resp.debug_output
    local_vars = None
    if dbg.local_vars_json:
        try:
            local_vars = json.loads(dbg.local_vars_json)
        except (ValueError, TypeError):
            local_vars = None

    if resp.success:
        return DebugResult(
            success=True,
            result=_decode_result(resp.result_json),
            call_id=resp.call_id,
            execution_duration_ms=resp.execution_duration_ms,
            stdout_stderr=_decode_tail(dbg.stdout_stderr_tail),
            truncated=dbg.truncated,
        )
    return DebugResult(
        success=False,
        failure_code=_failure_code_name(resp.failure.code),
        failure_message=resp.failure.message,
        retryable=resp.failure.retryable,
        call_id=resp.call_id,
        execution_duration_ms=resp.execution_duration_ms,
        stdout_stderr=_decode_tail(dbg.stdout_stderr_tail),
        truncated=dbg.truncated,
        error_stack=dbg.error_stack,
        local_vars=local_vars,
    )


def _decode_tail(raw: bytes) -> str:
    if not raw:
        return ""
    if isinstance(raw, (bytes, bytearray)):
        return raw.decode("utf-8", errors="replace")
    return str(raw)


def _failure_code_name(code) -> str:
    from blockx._grpc_client.blockx import sync_invoker
    return sync_invoker.failure_code_name(code)
