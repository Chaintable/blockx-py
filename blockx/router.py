"""router — Router 能力后端：函数发现服务 (gRPC client).

wire 契约 = ``router.proto`` 的 gRPC 服务定义（真相源在 router 仓库
``proto/router.proto``，此处为逐字拷贝）。本模块与 localtest.py 同款：
**纯 gRPC client**，stub 从 ``connection.router_channel()`` 拿 channel，
对底下的传输零感知——executor 启动时经 ``set_channel_factory`` 注入
桥接 channel（请求 protobuf 经 UDS 二进制 sidecar 截回 worker 内同名 backend）。

只在 BlockX executor 运行时内可用。
"""

from typing import Optional

from blockx.function import _in_executor_runtime

# 惰性导入，同 localtest.py 的处理。
def _pb2():
    import blockx._grpc_client  # noqa: F401  # pb2 path 注入
    import router_pb2

    return router_pb2


def _stub():
    import blockx._grpc_client  # noqa: F401  # pb2 path 注入
    import router_pb2_grpc

    from blockx._grpc_client import connection

    return router_pb2_grpc.RouterStub(connection.router_channel())


def _require_executor_runtime() -> None:
    if not _in_executor_runtime():
        raise RuntimeError(
            "Router is only available inside the BlockX executor runtime"
        )


class Router:
    """Router 能力后端：按参数发现匹配的函数名列表。

    用于在 executor 运行时内根据 contract_id / tx_id 等参数查询
    平台侧注册的可调用函数。
    """

    def find_functions(self, params: Optional[dict[str, str]] = None) -> list[str]:
        """查询匹配给定参数的函数名列表。

        Args:
            params: 查询参数字典，典型键包括 contract_id、tx_id 等。

        Returns:
            匹配的函数名列表。
        """
        _require_executor_runtime()
        if params is None:
            params = {}
        req = _pb2().FindFunctionsRequest()
        for k, v in params.items():
            req.params[k] = v
        resp = _stub().FindFunctions(req)
        return list(resp.functions)
