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
