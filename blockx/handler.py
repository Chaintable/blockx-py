"""BlockWriteHandler — 对应 task resultHandler.config.

新版 schema（对齐 blockx 后端 fixture）：
    {"targetTable": str, "block": {"id", "height", "timestamp"}}

resultHandler.type = "BlockWriteResultHandler".
"""

from blockx.call_config import _block_to_dict, _json_dumps


class BlockWriteHandler:
    def __init__(self, targetTable=None, block=None):
        self.targetTable = getattr(targetTable, "name", targetTable) if targetTable else ""
        self.block = block

    def to_dict(self) -> dict:
        return {
            "targetTable": self.targetTable,
            "block": _block_to_dict(self.block),
        }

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
