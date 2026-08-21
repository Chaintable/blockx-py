"""result handler —— 对应 task 的 resultHandler.type / resultHandler.config。

三个协议名（与 blockx 服务端注册表一一对应）：
    BlockTableWriteHandler   写块表（L2）。block 集群逐块写 / bundle 集群按 bundle 批量写，
                             同名两套实现，config 带 block 还是 blockBundle 必须跟集群走。
    NormalTableWriteHandler  写普通表（L1），两个集群都有。
    ReturnValueHandler       结果回传客户端不写表，只有 block 集群有。

debug 解析：显式 True/False 优先；未传（None）时读 env `BLOCKDB_DEBUG`，
与 blockdb-py 共用同一开关，env=1 一键覆盖整条 SDK 链路。
"""

import os

from blockx._call_config import _block_to_dict, _json_dumps


def _env_debug() -> bool:
    return os.environ.get("BLOCKDB_DEBUG", "").lower() in ("1", "true", "yes", "on")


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


class BlockTableWriteHandler:
    """对应 task resultHandler.type = "BlockTableWriteHandler"。

    写【块表（L2）】。同一个协议名在两个集群是两套写入实现，**服务端按 worker 部署形态
    装配**（blockx internal/worker/app/app.go newPluginRegistry），config 形状必须跟着走：

      - `block=<Block>`      → block 集群逐块写
        wire: {"targetTable": str, "block": {"id", "height", "timestamp"}}
      - `block_bundle=<int>` → bundle 集群按 bundle 批量写（BatchWrite job）
        wire: {"targetTable": str, "blockBundle": {"number": n}}

    两个都传 → 构造时报错。两个都不传 = **模板态**，给 backfill / pipeline 用
    `for_bundle(n)` / `for_block(blk)` 逐块或逐 bundle 实例化；模板直接提交会在
    to_dict() 报错，而不是发出一份服务端拒收的 config。

    ⚠ 形状发错集群不是提交时被拒，是所有 call 都算完了才在 writer 阶段报
    "missing block" / "config missing blockBundle"，白烧一遍算力 —— 所以
    `Task.submit` 会在发 RPC 之前先校验形状和目标集群是否对得上（见 _task.py）。
    """

    def __init__(self, targetTable=None, block=None, block_bundle=None, debug=None):
        if block is not None and block_bundle is not None:
            raise ValueError(
                "BlockTableWriteHandler 的 block 与 block_bundle 互斥："
                "block=<Block> 走 block 集群逐块写，block_bundle=<int> 走 bundle 集群"
                "批量写，只能给一个。"
            )
        self.targetTable = getattr(targetTable, "name", targetTable) if targetTable else ""
        self.block = block
        self.block_bundle = block_bundle
        self.debug = _env_debug() if debug is None else bool(debug)

    def to_dict(self) -> dict:
        if self.block is None and self.block_bundle is None:
            raise ValueError(
                "BlockTableWriteHandler 还是模板态（block / block_bundle 都没填），不能直接"
                "提交：实时写块表传 block=<Block>，回填传 block_bundle=<int>，"
                "或者交给 backfill / Pipeline 用 for_bundle(n) / for_block(blk) 实例化。"
            )
        d = {"targetTable": self.targetTable}
        if self.block_bundle is not None:
            d["blockBundle"] = {"number": self.block_bundle}
        else:
            d["block"] = _block_to_dict(self.block)
        if self.debug:
            d["debug"] = True
        return d

    def to_proto_config(self) -> bytes:
        return _json_dumps(self.to_dict())

    def for_bundle(self, number: int) -> "BlockTableWriteHandler":
        """按 bundle 号实例化（backfill 逐 bundle 调）。"""
        if self.block is not None:
            raise ValueError(
                "这个 BlockTableWriteHandler 已经绑定了单块 block，不能再 for_bundle()："
                "回填请传模板 BlockTableWriteHandler(targetTable=...)（不带 block）。"
            )
        return BlockTableWriteHandler(
            targetTable=self.targetTable, block_bundle=number, debug=self.debug,
        )

    def for_block(self, block) -> "BlockTableWriteHandler":
        """按单块实例化（实时 / 补块逐块调）。"""
        if self.block_bundle is not None:
            raise ValueError(
                "这个 BlockTableWriteHandler 已经绑定了 block_bundle，不能再 for_block()。"
            )
        return BlockTableWriteHandler(
            targetTable=self.targetTable, block=block, debug=self.debug,
        )

    def to_proto_type(self) -> str:
        return "BlockTableWriteHandler"


class ReturnValueHandler:
    """对应 task resultHandler.type = "ReturnValueHandler"。

    回填 / 离线批处理用：把 function 全部 return 值收集到 PluginResult.result，
    回传给客户端（不写表）。config 为空。

    ⚠ 只有 block 集群注册了它（bundle worker 的 profile 没有），所以带它的 task
    一律路由到 block 集群，见 _task.py BLOCK_ONLY_HANDLERS。
    """

    def to_dict(self) -> dict:
        return {}

    def to_proto_config(self) -> bytes:
        return b"{}"

    def to_proto_type(self) -> str:
        return "ReturnValueHandler"


class NormalTableWriteHandler:
    """对应 task resultHandler.type = "NormalTableWriteHandler"。

    异步批量把 function 返回的 dict upsert 进一张【普通表（L1）】——补齐
    trigger 是 block table、目标是普通表的链路（BlockTableWriteHandler 只能写
    block table / L2，写不了 L1）。

    两个集群都注册了它，config 也一样（不带块/bundle 身份），差别只在服务端实现：
    block 集群走 TableWriteService.UpsertRows，bundle 集群走 BatchWrite。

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

    def for_bundle(self, number: int) -> "NormalTableWriteHandler":
        """与 bundle 无关，逐 bundle 复用同一份配置；返回自身以满足 backfill 的
        handler.for_bundle(n) 协议（对照 BlockTableWriteHandler）。"""
        return self

    def to_proto_type(self) -> str:
        return "NormalTableWriteHandler"
