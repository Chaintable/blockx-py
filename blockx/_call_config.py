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
from dataclasses import dataclass, field
from typing import Any, List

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


def _normalize_operator(op):
    """统一 operator 字段，避免 filter() 的 JSON 字符串被再 json.dumps 一次而双重编码。

    接受三种写法，结果一致（都嵌成 wire 里的嵌套对象）：
      - filter() 输出的 JSON 字符串       → json.loads 解析回 dict
      - 已 json.loads 过 / 手写的 dict     → 原样（保持既有可用写法不变）
      - 带 to_dict() 的对象（如 Operator） → 调 to_dict()
    """
    if not op:
        return None
    if hasattr(op, "to_dict"):
        return op.to_dict()
    if isinstance(op, str):
        return json.loads(op)
    return op


def _trigger_to_dict(t: dict) -> dict:
    table = t.get("table")
    table_name = getattr(table, "name", table) if table is not None else ""
    entry = {"table": table_name}
    entry.update(_resolve_func(t))
    if "code" not in entry:  # 服务端解析需要 code 字段；空 source 也补一个
        entry["code"] = {"sourceCode": ""}
    entry["params"] = list(t.get("params") or [])
    op = _normalize_operator(t.get("operator"))
    if op is not None:
        entry["operator"] = op
    return entry


@dataclass
class Trigger:
    """一个源触发：源表 + 业务函数 + 参数 + 可选预处理算子（typed，取代裸 dict）。

    - table:       BlockTable | str，源表。
    - func:        Function | callable | str | None，内联函数 / 已注册 functionId / None。
    - function_id: 直接给已注册函数 id（等价 func 传 str）。
    - code:        直接给源码（字符串或 {"sourceCode": ...}）。
    - params:      追加给函数的参数，含 ${源表} 占位；行由后端按占位注入。
    - operator:    可选，filter/dedup 预处理算子（filter() 的 JSON / dict / 带 to_dict 的对象）。

    序列化成与旧 triggerSources[i] 完全一致的 dict（wire 不变），交给 _trigger_to_dict /
    _bundle_trigger_to_dict 走既有路径。
    """

    table: Any = None
    func: Any = None
    function_id: str = ""
    code: Any = None
    params: List[Any] = field(default_factory=list)
    operator: Any = None

    def to_source_dict(self) -> dict:
        d: dict = {"table": self.table, "params": list(self.params or [])}
        if self.func is not None:
            d["func"] = self.func
        if self.function_id:
            d["functionId"] = self.function_id
        if self.code is not None:
            d["code"] = self.code
        if self.operator is not None:
            d["operator"] = self.operator
        return d


def _normalize_triggers(triggers, triggerSources) -> list:
    """triggers（Trigger|dict 列表）优先；否则回退 legacy triggerSources（dict 列表）。"""
    if triggers:
        return [t.to_source_dict() if isinstance(t, Trigger) else dict(t) for t in triggers]
    return list(triggerSources or [])


class BlockTableCallConfig:
    def __init__(self, block=None, triggers=None, triggerSources=None):
        self.block = block
        self.triggerSources = _normalize_triggers(triggers, triggerSources)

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
    """bundle 触发源 → wire dict（要求 bundleBucket 已是解析好的完整文件路径）。

    输入 entry（已被 for_bundle 解析过）：
        {bundleBucket, func/functionId/code, params, operator?}
    输出 wire（对齐 docs/block_bundle/block_bundle文档.md 的 BlockBundleCallConfig）：
        {"bundleBucket": "s3://.../bundle=N/bundle-data-<uuid>.parquet",
         "function": <functionId>, "code"?: {"sourceCode": ...},
         "param": [...], "operator"?: {...}}

    - bundleBucket 是 iceberg 解析出的该 bundle 当前 snapshot 唯一 parquet 文件路径
      （见 blockx/iceberg.py），由 BlockBundleCallConfigTemplate.for_bundle 注入。
    - func 解析复用 _resolve_func；wire key 用 doc 的 function/param 单数（同 CallListCallConfig
      对 functionId→function 的重命名）。
    """
    entry = {"bundleBucket": t.get("bundleBucket", "")}

    resolved = _resolve_func(t)
    entry["function"] = resolved.get("functionId", "")
    if "code" in resolved:
        entry["code"] = resolved["code"]

    entry["param"] = list(t.get("params") or t.get("param") or [])

    op = _normalize_operator(t.get("operator"))
    if op is not None:
        entry["operator"] = op
    return entry


class BlockBundleCallConfig:
    """对应 task functionCallConfig.type = "BlockBundleCallConfig"。

    bundle 粒度批量计算：每条 triggerSource 的 bundleBucket 指向 trigger 表该 bundle 的
    具体 parquet 文件，blockx 后端下载它跑 function。triggerSources 里的 bundleBucket
    须是解析好的完整文件路径（一般通过 BlockBundleCallConfigTemplate.for_bundle 注入）。

    wire schema（见 docs/block_bundle/block_bundle文档.md）：
        {"blockBundle": {"number": n},
         "triggerSources": [{"bundleBucket", "function"/"code", "param", "operator"?}, ...]}
    """

    def __init__(self, number=None, triggerSources=None, *, bundle=None, triggers=None):
        # bundle 是 number 的新名（doc §三）；两者取其一。
        self.number = number if number is not None else bundle
        self.triggerSources = _normalize_triggers(triggers, triggerSources)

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
    for_bundle 会用 resolver 把每条 source 的 trigger 表解析成该 bundle 的具体 parquet
    文件路径，写进 bundleBucket。
    """

    def __init__(self, triggerSources=None, *, triggers=None):
        self.triggerSources = _normalize_triggers(triggers, triggerSources)

    def for_bundle(self, number: int, resolver=None) -> BlockBundleCallConfig:
        """实例化带 number 的 config。

        resolver(table_name, number) -> bundleBucket(完整文件路径)。默认用 SDK 侧
        blockx._internal.io.resolve_bundle_file（懒导入，避免硬依赖 pyiceberg；它负责
        bundle→高度区间换算后再调 IO 边界 resolve_data_file，将来走 proxy 时此处零改动）。
        """
        if resolver is None:
            from blockx._internal.io import resolve_bundle_file as resolver
        resolved = []
        for s in self.triggerSources:
            table = s.get("table")
            table_name = getattr(table, "name", table) if table is not None else ""
            rs = dict(s)
            rs["bundleBucket"] = resolver(table_name, number)
            resolved.append(rs)
        return BlockBundleCallConfig(number=number, triggerSources=resolved)
