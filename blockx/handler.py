"""BlockWriteHandler — 对应 task resultHandler.config.

新版 schema（对齐 blockx 后端 fixture）：
    {"targetTable": str, "block": {"id", "height", "timestamp"}}

resultHandler.type = "BlockWriteResultHandler".
"""

from blockx.call_config import _block_to_dict, _json_dumps


class BlockWriteHandler:
    def __init__(self, targetTable=None, block=None, debug: bool = False):
        self.targetTable = getattr(targetTable, "name", targetTable) if targetTable else ""
        self.block = block
        self.debug = bool(debug)

    def to_dict(self) -> dict:
        # debug=False（默认）时不输出该字段——后端未实现，默认请求不应被打挂。
        # 仅在用户显式 debug=True 时塞入，由用户承担后端报错风险。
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
