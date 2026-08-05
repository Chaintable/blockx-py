"""localtest — LocalTestService：能力后端通用链路的最小验证件（gRPC client）.

wire 契约 = ``localtestservice.proto`` 的 gRPC 服务定义（真相源在 blockx 仓库
``internal/sdk/localtestservice/proto/``，此处为逐字拷贝）。本模块与 blockdb-py
同款：**纯 gRPC client**，stub 从 ``connection.localtest_channel()`` 拿
channel，对底下的传输零感知——executor 启动时经 ``set_channel_factory`` 注入
桥接 channel（请求 protobuf 经 UDS 二进制 sidecar 截回 worker 内同名 backend）。

只在 BlockX executor 运行时内可用：本地/notebook 环境没有 worker 可查，调用
方法直接报错。未来该能力成为独立 gRPC 服务时，connection 层路由到真实
endpoint —— stub 与本类零改动。
"""

import json
from typing import Any

from blockx.function import _in_executor_runtime

# 生成代码（pb2_grpc）与 connection 顶上都 import grpc，而本模块经 __init__.py
# 在每次 ``import blockx`` 时被加载 —— 放模块顶层等于让所有调用方都付一遍 grpc
# 的加载开销（实测 import blockx 0.04s → 0.11s），而绝大多数人根本用不到能力
# 服务。故一律惰性导入，同 function.py 对 grpc 的处理。
#
# int64 范围外的整数 row_id 降级为字符串（与平台侧 blockdb Value 对
# json.Number 的处理一致：UINT256 这类超宽整数按字符串键查行）。
_INT64_MIN = -(2**63)
_INT64_MAX = 2**63 - 1


def _pb2():
    import blockx._grpc_client  # noqa: F401  # pb2 path 注入
    import localtestservice_pb2

    return localtestservice_pb2


def _stub():
    # channel 工厂由 executor 运行时注入，stub 必须逐调用构造（sync_invoker 同款）。
    import blockx._grpc_client  # noqa: F401  # pb2 path 注入
    import localtestservice_pb2_grpc

    from blockx._grpc_client import connection

    return localtestservice_pb2_grpc.LocalTestServiceStub(
        connection.localtest_channel()
    )


def _require_executor_runtime() -> None:
    if not _in_executor_runtime():
        raise RuntimeError(
            "LocalTestService is only available inside the BlockX executor runtime"
        )


def _row_id_value(row_id: Any):
    pb2 = _pb2()
    if isinstance(row_id, bool):  # bool 是 int 子类，必须先判
        return pb2.RowId(bool_value=row_id)
    if isinstance(row_id, int):
        if _INT64_MIN <= row_id <= _INT64_MAX:
            return pb2.RowId(int_value=row_id)
        return pb2.RowId(string_value=str(row_id))
    if isinstance(row_id, float):
        return pb2.RowId(double_value=row_id)
    if isinstance(row_id, (bytes, bytearray)):
        return pb2.RowId(bytes_value=bytes(row_id))
    if isinstance(row_id, str):
        return pb2.RowId(string_value=row_id)
    raise TypeError(f"unsupported row_id type: {type(row_id).__name__}")


class LocalTestService:
    """能力后端接入模板：构造器 + 实例方法（真实能力的常见形态）。

    ``helloworld`` 走纯进程内路径；``blockdb_get_row`` 是组合示范——能力后端在
    worker 侧借用 blockdb 后端完成一次单行读，返回其 rows 载荷。
    """

    def helloworld(self, name: str = "world") -> str:
        _require_executor_runtime()
        resp = _stub().HelloWorld(_pb2().HelloWorldRequest(name=name))
        return str(resp.message)

    def blockdb_get_row(self, table_id: str, row_id: Any) -> Any:
        """经 localtestservice 后端读 blockdb 单行，返回 rows 载荷。

        真实 blockdb 下是行数组；dev stub 下是 stub 的固定对象——调用方拿到的
        是 worker 侧 blockdb 后端的原样 JSON（rows_json 解码）。"""
        _require_executor_runtime()
        resp = _stub().BlockDBGetRow(
            _pb2().BlockDBGetRowRequest(
                table_id=table_id, row_id=_row_id_value(row_id)
            )
        )
        if not resp.rows_json:
            return None
        return json.loads(resp.rows_json)
