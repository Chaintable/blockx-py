"""BlockWriteHandler — 对应 task resultHandler.config.

新版 schema（对齐 blockx 后端 fixture）：
    {"targetTable": str, "block": {"id", "height", "timestamp"}}

resultHandler.type = "BlockWriteResultHandler".

debug 解析：显式 True/False 优先；未传（None）时读 env `BLOCKDB_DEBUG`，
与 blockdb-py 共用同一开关，env=1 一键覆盖整条 SDK 链路。
"""

import os

from blockx._call_config import _block_to_dict, _json_dumps


def _env_debug() -> bool:
    return os.environ.get("BLOCKDB_DEBUG", "").lower() in ("1", "true", "yes", "on")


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
