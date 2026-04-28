"""BlockTableCallConfig — 对应 task functionCallExpression.config.

triggerSources schema（来自 update_tutorial.md）：
    [{
        table: BlockTable | str,         # 表名（序列化为 .name）
        func:  Callable | str,           # 业务函数（序列化为 module.qualname）
        operator: str | dict,            # filter() 输出的 condition AST（v1 暂不测试，可空）
        params: list,                    # 业务函数的额外参数（v1 暂不测试，可空）
    }, ...]

序列化产物（to_dict）：
    {
        "block": {"id", "height", "timestamp"},
        "triggerSources": [{"table", "function", "operator", "params"}, ...]
    }

to_proto_type() 返回 "BlockTableCallConfig"（对应 tutorial §1.5 task JSON 的 functionCallExpression.type）。
"""

import json


def _block_to_dict(block) -> dict:
    if block is None:
        return {}
    if isinstance(block, dict):
        return dict(block)
    return {
        "id": getattr(block, "id", ""),
        "height": getattr(block, "height", 0),
        "timestamp": getattr(block, "timestamp", 0),
    }


def _func_ref(f) -> str:
    if isinstance(f, str):
        return f
    if f is None:
        return ""
    mod = getattr(f, "__module__", "")
    qn = getattr(f, "__qualname__", getattr(f, "__name__", ""))
    return f"{mod}.{qn}" if mod else qn


def _trigger_to_dict(t: dict) -> dict:
    table = t.get("table")
    table_name = getattr(table, "name", table) if table is not None else ""
    return {
        "table": table_name,
        "function": _func_ref(t.get("func")),
        "operator": t.get("operator", ""),
        "params": list(t.get("params") or []),
    }


class BlockTableCallConfig:
    def __init__(self, block=None, triggerSources=None):
        self.block = block
        self.triggerSources = list(triggerSources or [])

    def to_dict(self) -> dict:
        return {
            "block": _block_to_dict(self.block),
            "triggerSources": [_trigger_to_dict(t) for t in self.triggerSources],
        }

    def to_proto_config(self) -> bytes:
        return json.dumps(self.to_dict()).encode("utf-8")

    def to_proto_type(self) -> str:
        return "BlockTableCallConfig"
