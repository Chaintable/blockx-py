"""BlockWriteHandler — 对应 task resultHandler.config.

新版 schema（对齐 blockx 后端 fixture）：
    {"targetTable": str, "block": {"id", "height", "timestamp"}}

resultHandler.type = "BlockWriteResultHandler".

debug 解析：显式 True/False 优先；未传（None）时读 env `BLOCKDB_DEBUG`，
与 blockdb-py 共用同一开关，env=1 一键覆盖整条 SDK 链路。
"""

import os

from blockx._call_config import _block_to_dict, _json_dumps
from blockx._bundle import BUNDLE_SIZE, bundle_height_range


def _env_debug() -> bool:
    return os.environ.get("BLOCKDB_DEBUG", "").lower() in ("1", "true", "yes", "on")


def _table_name(t):
    return getattr(t, "name", t) if t else ""


# condition.policy 别名 → wire 枚举值（PascalCase，对齐后端）。
# 接受裸的 UpdateIfSmaller / UpdateIfLarger，也接受与 blockdb-py
# upsert_rows(condition=("col","if_smaller")) 一致的 if_smaller / smaller 写法。
_POLICY_ALIASES = {
    "updateifsmaller": "UpdateIfSmaller",
    "ifsmaller": "UpdateIfSmaller",
    "smaller": "UpdateIfSmaller",
    "updateiflarger": "UpdateIfLarger",
    "iflarger": "UpdateIfLarger",
    "larger": "UpdateIfLarger",
}


def _normalize_policy(policy) -> str:
    key = "".join(ch for ch in str(policy).lower() if ch.isalnum())
    if key not in _POLICY_ALIASES:
        raise ValueError(
            "condition.policy 只能是 UpdateIfSmaller / UpdateIfLarger"
            f"（或别名 if_smaller / if_larger），收到 {policy!r}"
        )
    return _POLICY_ALIASES[key]


def _normalize_condition(condition):
    """condition → {"column", "policy"} | None。

    接受三种写法：
      - None                      → None（wire 里完全没有 condition 字段）
      - (column, policy)           tuple / list
      - {"column":.., "policy":..} dict
    """
    if condition is None:
        return None
    if isinstance(condition, dict):
        column = condition.get("column")
        policy = condition.get("policy")
    elif isinstance(condition, (tuple, list)) and len(condition) == 2:
        column, policy = condition
    else:
        raise ValueError(
            "condition 需为 (column, policy) 或 {'column':.., 'policy':..}，"
            f"收到 {condition!r}"
        )
    if not column:
        raise ValueError("condition.column 不能为空")
    if column == "id":
        raise ValueError("condition.column 不能是主键 'id'")
    return {"column": column, "policy": _normalize_policy(policy)}


class BlockWriteHandler:
    def __init__(self, targetTable=None, block=None, debug=None):
        self.targetTable = getattr(targetTable, "name", targetTable) if targetTable else ""
        self.block = block
        self.debug = _env_debug() if debug is None else bool(debug)

    def to_dict(self) -> dict:
        d = {
            "targetTable": self.targetTable,
            "block": _block_to_dict(self.block),
        }
        if self.debug:
            d["debug"] = True
        return d

    def to_proto_config(self) -> bytes:
        return _json_dumps(self.to_dict())

    def to_proto_type(self) -> str:
        return "BlockWriteResultHandler"


class ReturnValueResultHandler:
    """对应 task resultHandler.type = "ReturnValueResultHandler"。

    回填 / 离线批处理用：把 function 全部 return 值收集到 PluginResult.result，
    回传给客户端（不写表）。config 为空。
    """

    def to_dict(self) -> dict:
        return {}

    def to_proto_config(self) -> bytes:
        return b"{}"

    def to_proto_type(self) -> str:
        return "ReturnValueResultHandler"


class BlockBundleWriteResultHandler:
    """对应 task resultHandler.type = "BlockBundleWriteResultHandler"。

    对接 blockdb UpsertBlockBundle：按 bundle 一次写入 + 更新 bundle hash / 共识高度区间。

    wire schema（见 docs/block_bundle/block_bundle文档.md）：
        {"targetTable": str, "blockBundle": {"number": n}}
    """

    def __init__(self, targetTable=None, number=None, debug=None):
        self.targetTable = getattr(targetTable, "name", targetTable) if targetTable else ""
        self.number = number
        self.debug = _env_debug() if debug is None else bool(debug)

    def to_dict(self) -> dict:
        d = {
            "targetTable": self.targetTable,
            "blockBundle": {"number": self.number},
        }
        if self.debug:
            d["debug"] = True
        return d

    def to_proto_config(self) -> bytes:
        return _json_dumps(self.to_dict())

    def to_proto_type(self) -> str:
        return "BlockBundleWriteResultHandler"


class BlockBundleWriteResultHandlerTemplate:
    """无 number 的 BlockBundleWriteResultHandler 模板。

    用户填 targetTable，backfill_block_bundles 对每个 bundle 调 for_bundle(n) 实例化。
    """

    def __init__(self, targetTable=None, debug=None):
        self.targetTable = targetTable
        self.debug = debug

    def for_bundle(self, number: int) -> BlockBundleWriteResultHandler:
        return BlockBundleWriteResultHandler(
            targetTable=self.targetTable, number=number, debug=self.debug,
        )


class TableUpsertsResultHandler:
    """对应 task resultHandler.type = "TableUpsertsResultHandler"。

    异步批量把 function 返回的 dict upsert 进一张【普通表（L1）】——补齐
    trigger 是 block table、目标是普通表的链路（BlockWriteHandler 只能写
    block table / L2，写不了 L1）。

    wire schema：
        {"targetTable": str,
         "condition"?: {"column": str, "policy": "UpdateIfSmaller"|"UpdateIfLarger"}}

    condition 可选：
      - 不传 → wire 里完全没有 condition 字段，普通 upsert（按 id 覆盖）。
      - 传了 → 条件更新：只有新值在该列上比库里现存值更小 / 更大才覆盖，
        天然适配乱序 / 重放写入的幂等（与 blockdb-py
        upsert_rows(condition=("col","if_smaller")) 同一套语义）。

    condition 写法（任选其一，policy 大小写 / if_ 前缀都兼容）：
        condition=("ts", "UpdateIfSmaller")
        condition=("ts", "if_smaller")
        condition={"column": "ts", "policy": "UpdateIfLarger"}

    L2 → L1 回填：本 handler 与 bundle 无关（配置不带 number），可直接把同一个
    实例传给 backfill_block_bundles —— 源仍按 bundle 切分读 L2，每个 bundle 的
    function 结果 upsert 进同一张 L1 表（多 bundle 并发写靠 id 覆盖 + condition
    幂等）。backfill 逐 bundle 调 for_bundle(n)，这里直接返回自身。
    """

    def __init__(self, targetTable=None, condition=None, debug=None):
        self.targetTable = getattr(targetTable, "name", targetTable) if targetTable else ""
        # 构造时即规整 + 校验，错误尽早暴露在用户的建表代码里
        self.condition = _normalize_condition(condition)
        self.debug = _env_debug() if debug is None else bool(debug)

    def to_dict(self) -> dict:
        d = {"targetTable": self.targetTable}
        if self.condition is not None:
            d["condition"] = dict(self.condition)
        if self.debug:
            d["debug"] = True
        return d

    def to_proto_config(self) -> bytes:
        return _json_dumps(self.to_dict())

    def for_bundle(self, number: int) -> "TableUpsertsResultHandler":
        """与 bundle 无关，逐 bundle 复用同一份配置；返回自身以满足 backfill 的
        handler.for_bundle(n) 协议（对照 BlockBundleWriteResultHandlerTemplate）。"""
        return self

    def to_proto_type(self) -> str:
        return "TableUpsertsResultHandler"


# ===========================================================================
# 新 Pythonic 结果处理器（doc §三）——命名/类型拍平，wire 与后端契约不变：
#   BlockTableWriteHandler   合并 BlockWriteHandler + BlockBundleWriteResultHandler(+Template)
#   NormalTableWriteHandler  = TableUpsertsResultHandler（targetTable→table）
#   ReturnValueHandler       = ReturnValueResultHandler
# 旧类保留（过渡期不破坏现有 notebook / 脚本）；新类只是更像 Python 的入口，
# to_proto_type() 各自回到既有 plugin 名，后端零改动。
# ===========================================================================


def _overwrite_block_dict(overwrite) -> dict:
    """单块 overwrite → wire 的 block dict。int=只给高度；block 对象=全量 {id,height,timestamp}。"""
    if overwrite is None:
        return {}
    if isinstance(overwrite, dict):
        return dict(overwrite)
    if isinstance(overwrite, int) and not isinstance(overwrite, bool):
        return {"height": overwrite}
    return _block_to_dict(overwrite)


class BlockTableWriteHandler:
    """block 表结果处理器——单块或多块（一个 bundle / 区间）都用它，按区块高度覆盖写。

    `overwrite` 一个参数区分粒度（约定：**单值 = 单块，二元组 = 范围**）：
      - `overwrite=h`（int）或 block 对象 → 单块，wire 同旧 `BlockWriteHandler`
        （type `BlockWriteResultHandler`）。
      - `overwrite=(start, end)` 二元组   → 区间 / 一个 bundle，wire 同旧
        `BlockBundleWriteResultHandler`（type `BlockBundleWriteResultHandler`，`number=end//1000`）。
      - 回填时传 `overwrite=None`：`for_bundle(n)` 逐 bundle 填 `bundle_height_range(n)`。

    合并旧的 `BlockWriteHandler` + `BlockBundleWriteResultHandler`（+Template），wire 类型不变。
    """

    def __init__(self, table=None, overwrite=None, debug=None, *,
                 targetTable=None, block=None):
        self.targetTable = _table_name(table if table is not None else targetTable)
        # block= 是旧 BlockWriteHandler 的参数名，等价单块 overwrite（向后兼容）
        self.overwrite = overwrite if overwrite is not None else block
        self.debug = _env_debug() if debug is None else bool(debug)

    def _is_range(self) -> bool:
        return isinstance(self.overwrite, (tuple, list)) and len(self.overwrite) == 2

    def to_dict(self) -> dict:
        if self._is_range():
            _, hi = self.overwrite
            d = {"targetTable": self.targetTable,
                 "blockBundle": {"number": int(hi) // BUNDLE_SIZE}}
        else:
            d = {"targetTable": self.targetTable,
                 "block": _overwrite_block_dict(self.overwrite)}
        if self.debug:
            d["debug"] = True
        return d

    def to_proto_config(self) -> bytes:
        return _json_dumps(self.to_dict())

    def to_proto_type(self) -> str:
        # 单块 / 区间各回到既有 plugin 名，后端按类型分流不变
        return "BlockBundleWriteResultHandler" if self._is_range() else "BlockWriteResultHandler"

    def for_bundle(self, number: int) -> "BlockTableWriteHandler":
        """满足 backfill 的 handler.for_bundle(n) 协议。overwrite 已定则复用自身；
        未定（回填典型用法）则逐 bundle 填 bundle_height_range(n)（即 number=n）。"""
        if self.overwrite is not None:
            return self
        h = BlockTableWriteHandler(table=self.targetTable, debug=self.debug)
        h.overwrite = bundle_height_range(number)
        return h


class NormalTableWriteHandler:
    """普通表（L1）upsert 结果处理器——即旧 `TableUpsertsResultHandler`，改名 + `table=` 参数。

    condition 不变：`(列, policy)`，policy 与 blockdb-py `upsert_rows` 同款
    （`if_smaller` / `if_larger`，`UpdateIfSmaller` 等别名也接受）；不传 = 按 id 普通 upsert。
    wire 类型仍是 `TableUpsertsResultHandler`。
    """

    def __init__(self, table=None, condition=None, debug=None, *, targetTable=None):
        self.targetTable = _table_name(table if table is not None else targetTable)
        self.condition = _normalize_condition(condition)
        self.debug = _env_debug() if debug is None else bool(debug)

    def to_dict(self) -> dict:
        d = {"targetTable": self.targetTable}
        if self.condition is not None:
            d["condition"] = dict(self.condition)
        if self.debug:
            d["debug"] = True
        return d

    def to_proto_config(self) -> bytes:
        return _json_dumps(self.to_dict())

    def for_bundle(self, number: int) -> "NormalTableWriteHandler":
        return self

    def to_proto_type(self) -> str:
        return "TableUpsertsResultHandler"


class ReturnValueHandler:
    """只回传函数返回值、不写表——即旧 `ReturnValueResultHandler` 改名。wire 类型不变。"""

    def to_dict(self) -> dict:
        return {}

    def to_proto_config(self) -> bytes:
        return b"{}"

    def for_bundle(self, number: int) -> "ReturnValueHandler":
        return self

    def to_proto_type(self) -> str:
        return "ReturnValueResultHandler"
