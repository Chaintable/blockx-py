"""BlockTableCallConfig — 对应 task functionCallConfig.config.

triggerSources schema（v1.0，对齐 docs/blockx-grpc-tutorial.md 的 task JSON 例子）：
    [{
        table:  BlockTable | str,        # 表名（序列化为 .name）
        func:   Function | str | None,   # 业务函数；Function 内联代码 / 字符串当 functionId / None 留空
        functionId: str,                 # 也可直接传 functionId 跳过 func
        code:   str | None,              # 直接传 source_code 也行
        params: list,                    # 业务函数额外参数；含 ${chaintable.trace.eth} 之类 placeholder
        operator: str | dict,            # filter() 输出的 condition AST（v1 暂不测试，可空）
    }, ...]

序列化产物（to_dict）：
    {
        "block": {"id", "height", "timestamp"},
        "triggerSources": [
            {
                "table":      str,
                "functionId": str,
                "code":       {"sourceCode": str},
                "params":     [...],
            }, ...
        ]
    }

to_proto_type() 返回 "BlockTableCallConfig"（task JSON 的 functionCallConfig.type）。
"""

import datetime as _dt
import inspect
import json
import textwrap

from blockx.bundle import bundle_bucket
from blockx.function import Function


def _json_default(o):
    """blockdb 行常带 datetime / bytes，序列化时帮用户兜底转可 JSON 类型。"""
    if isinstance(o, _dt.datetime):
        return int(o.timestamp())
    if isinstance(o, (bytes, bytearray)):
        return "0x" + o.hex()
    raise TypeError(f"Type {type(o).__name__} is not JSON serializable")


def _json_dumps(d) -> bytes:
    return json.dumps(d, ensure_ascii=False, default=_json_default).encode("utf-8")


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


def _callable_to_source(func) -> str:
    """把 python callable 源码取出来 + 加一行 `_ = <name>` 别名.

    服务端约定以名为 `_` 的函数为入口（见 docs/blockx-grpc-tutorial.md
    sample task），所以原函数叫什么名都补一个别名指过去；遇到本来就叫
    `_` 的就跳过。
    """
    src = inspect.getsource(func)
    src = textwrap.dedent(src)
    name = getattr(func, "__name__", "")
    if name and name != "_":
        src = src.rstrip() + f"\n\n_ = {name}\n"
    return src


def _resolve_func(t: dict) -> dict:
    """从 trigger entry 抽取 functionId / code，多种来源：func / functionId / code."""
    func = t.get("func")
    if isinstance(func, Function):
        return func.to_trigger_dict()
    if isinstance(func, str):
        return {"functionId": func}
    if callable(func):
        return {"functionId": "", "code": {"sourceCode": _callable_to_source(func)}}

    function_id = t.get("functionId", "") or ""
    code = t.get("code")
    if isinstance(code, dict):
        source_code = code.get("sourceCode", "")
    else:
        source_code = code or ""

    out = {"functionId": function_id}
    if source_code:
        out["code"] = {"sourceCode": source_code}
    return out


def _trigger_to_dict(t: dict) -> dict:
    table = t.get("table")
    table_name = getattr(table, "name", table) if table is not None else ""
    entry = {"table": table_name}
    entry.update(_resolve_func(t))
    if "code" not in entry:  # 服务端解析需要 code 字段；空 source 也补一个
        entry["code"] = {"sourceCode": ""}
    entry["params"] = list(t.get("params") or [])
    if t.get("operator"):
        entry["operator"] = t["operator"]
    return entry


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
        return _json_dumps(self.to_dict())

    def to_proto_type(self) -> str:
        return "BlockTableCallConfig"


class CallListCallConfig:
    """对应 task functionCallConfig.type = "CallListCallConfig"。

    回填 / 离线批处理用：直接传 func + 一组 callList，每行是一组 positional args。

    wire schema（服务端确认，见 docs/init_run.md）：
        {"function": "",                                    # functionId 留空走 sourceCode
         "code": {"sourceCode": "def _(...):\n    ..."},    # 入口函数名 _
         "callList": [[arg1, arg2, ...], ...]}
    """

    def __init__(self, func=None, callList=None):
        self.func = func
        self.callList = list(callList or [])

    def to_dict(self) -> dict:
        # _resolve_func 给出 {"functionId": ..., "code": {"sourceCode": ...}}
        # 这里 wire 字段是 "function"，做一次重命名
        entry = _resolve_func({"func": self.func})
        function_id = entry.get("functionId", "")
        code = entry.get("code") or {"sourceCode": ""}
        return {
            "function": function_id,
            "code": code,
            "callList": list(self.callList),
        }

    def to_proto_config(self) -> bytes:
        return _json_dumps(self.to_dict())

    def to_proto_type(self) -> str:
        return "CallListCallConfig"


def _bundle_trigger_to_dict(t: dict) -> dict:
    """bundle 触发源 → wire dict。

    输入 entry（用户视角）：
        {table, func/functionId/code, params, operator?}
    输出 wire（对齐 docs/block_bundle/block_bundle文档.md 的 BlockBundleCallConfig）：
        {"bundleBucket": "s3://<base>/<table>/data/",
         "function": <functionId>, "code"?: {"sourceCode": ...},
         "param": [...], "operator"?: {...}}

    - bundleBucket 由 bundle.bundle_bucket(table) 拼到表 data 前缀，partition 由后端按
      number 拼；number 在 BlockBundleCallConfig 顶层 blockBundle.number。
    - func 解析复用 _resolve_func；wire key 用 doc 的 function/param 单数（同 CallListCallConfig
      对 functionId→function 的重命名）。
    """
    table = t.get("table")
    table_name = getattr(table, "name", table) if table is not None else ""
    entry = {"bundleBucket": bundle_bucket(table_name)}

    resolved = _resolve_func(t)
    entry["function"] = resolved.get("functionId", "")
    if "code" in resolved:
        entry["code"] = resolved["code"]

    entry["param"] = list(t.get("params") or t.get("param") or [])

    op = t.get("operator")
    if op:
        entry["operator"] = op.to_dict() if hasattr(op, "to_dict") else op
    return entry


class BlockBundleCallConfig:
    """对应 task functionCallConfig.type = "BlockBundleCallConfig"。

    bundle 粒度批量计算：每条 triggerSource 指向 trigger 表的 S3 副本（bundleBucket），
    blockx 后端按 blockBundle.number 下载该 bundle 的 parquet 跑 function。

    wire schema（见 docs/block_bundle/block_bundle文档.md）：
        {"blockBundle": {"number": n},
         "triggerSources": [{"bundleBucket", "function"/"code", "param", "operator"?}, ...]}
    """

    def __init__(self, number=None, triggerSources=None):
        self.number = number
        self.triggerSources = list(triggerSources or [])

    def to_dict(self) -> dict:
        return {
            "blockBundle": {"number": self.number},
            "triggerSources": [_bundle_trigger_to_dict(t) for t in self.triggerSources],
        }

    def to_proto_config(self) -> bytes:
        return _json_dumps(self.to_dict())

    def to_proto_type(self) -> str:
        return "BlockBundleCallConfig"


class BlockBundleCallConfigTemplate:
    """无 number 的 BlockBundleCallConfig 模板。

    用户填 triggerSources（source 表 / function / param / operator?），
    backfill_block_bundles 对每个 bundle 调 for_bundle(n) 实例化出带 number 的 config。
    """

    def __init__(self, triggerSources=None):
        self.triggerSources = list(triggerSources or [])

    def for_bundle(self, number: int) -> BlockBundleCallConfig:
        return BlockBundleCallConfig(number=number, triggerSources=self.triggerSources)
