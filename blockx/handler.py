"""BlockWriteHandler — 对应 task resultHandler.config.

新版 schema（对齐 blockx 后端 fixture）：
    {"targetTable": str, "block": {"id", "height", "timestamp"}}

resultHandler.type = "BlockWriteResultHandler".
"""

import json

from blockx.call_config import _block_to_dict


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
        return json.dumps(self.to_dict(), ensure_ascii=False).encode("utf-8")

    def to_proto_type(self) -> str:
        return "BlockWriteResultHandler"
