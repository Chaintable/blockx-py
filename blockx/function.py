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

from typing import Optional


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


def callFunction(function_id: str, arguments: list = None):
    """调用 blockX 引擎中的远端 Function。

    参数将通过 JSON 序列化，作为单次调用发往 blockX Go 代理 (domain socket)。
    如果是在非 blockX 引擎环境（例如直接本地运行的 notebook），若没有配 socket，将会直接报错。
    
    Args:
        function_id: 远端已注册的 functionId，例如 "scope.my_func"
        arguments: 传给远端 function 的参数列表
    """
    import json
    import grpc
    from blockx._grpc_client.blockx import call_function
    
    args = arguments or []
    # 单 call 用 [[arg1, arg2]] 包装成 callList 形式
    args_bytes = json.dumps([args], ensure_ascii=False).encode("utf-8")
    
    try:
        resp = call_function(function_id, args_bytes)
    except grpc.RpcError as e:
        raise RuntimeError(f"调用 Function 代理失败 (gRPC {e.code().name}): {e.details()}") from e
        
    if not resp["success"]:
        err_msg = resp.get("error_message", "Unknown error")
        fail_code = resp.get("failure_code", "")
        raise RuntimeError(f"Function call failed: [{fail_code}] {err_msg}")
        
    return resp.get("return_value")

