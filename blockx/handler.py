"""BlockWriteHandler — 对应 task resultHandler.config.

序列化产物：{"targetTable": str, "block": {id, height, timestamp}}.
to_proto_type() 返回 "BlockWriteEventHandler"（对应 tutorial §1.5 task JSON 的 resultHandler.type）。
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
        return json.dumps(self.to_dict()).encode("utf-8")

    def to_proto_type(self) -> str:
        return "BlockWriteEventHandler"
