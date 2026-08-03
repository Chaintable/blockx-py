"""capability_channel —— 能力后端二进制（proto over UDS）传输的通用桥接 channel.

重能力样式的 SDK 半边模板：生成的 gRPC stub 挂在本 channel 上，每个 unary
调用被截下改走 ``provider.capability_req(binary_payload=...)`` —— 请求
protobuf 经 UDS 二进制 sidecar 到 worker 侧同名 capability backend，响应
bytes 原路返回后由 stub 的 deserializer 还原。能力调用默认不缓存
（cache_key=""，worker 侧不可缓存旁路）。

与 blockdb 的 BridgeChannel（executor 侧、劫持既有 gRPC SDK 的传输）不同，
本 channel 生在 SDK 里：能力 SDK 直接用它构造 stub，不需要 executor 注入
channel factory —— provider 槽是唯一接缝。只在 executor 运行时内可用；
流式方法不支持。
"""

from typing import Any, Callable

_DATA_ENCODING = "uds-binary-v1"


def _provider() -> Any:
    # blockx_sdk 随 executor 部署，普通 blockx-py 用户不安装；保持 lazy import。
    try:
        from blockx_sdk import runtime
    except ModuleNotFoundError as exc:
        raise RuntimeError(
            "BLOCKX_EXECUTOR_RUNTIME is set but blockx_sdk is not available"
        ) from exc
    return runtime.get_provider()


class _CapabilityUnaryCallable:
    """Returned by CapabilityBridgeChannel.unary_unary; acts as the gRPC
    MultiCallable."""

    def __init__(
        self,
        backend: str,
        method: str,
        request_serializer: Callable,
        response_deserializer: Callable,
    ) -> None:
        self._backend = backend
        self._method = method
        self._request_serializer = request_serializer
        self._response_deserializer = response_deserializer

    def __call__(
        self,
        request,
        timeout=None,
        metadata=None,
        credentials=None,
        wait_for_ready=None,
        compression=None,
    ):
        provider = _provider()
        if not getattr(provider, "supports_binary_payload", False):
            raise RuntimeError(
                "capability binary transport requires a provider with binary "
                "payload support (supports_binary_payload)"
            )
        request_bytes = self._request_serializer(request)
        resp = provider.capability_req(
            self._backend,
            self._method,
            {"grpc_method": self._method, "data_encoding": _DATA_ENCODING},
            binary_payload=request_bytes,
        )
        if resp is None:
            resp = b""
        if not isinstance(resp, (bytes, bytearray)):
            # 契约是原始响应 protobuf 字节；其他类型说明 provider 实现不符，
            # 宁可 fail loud 也不猜测编码。
            raise TypeError(
                f"capability_req binary transport must return bytes, got {type(resp).__name__}"
            )
        return self._response_deserializer(bytes(resp))

    def with_call(self, request, **kwargs):
        raise NotImplementedError("with_call is not supported in capability bridge mode")

    def future(self, request, **kwargs):
        raise NotImplementedError("future is not supported in capability bridge mode")


class CapabilityBridgeChannel:
    """gRPC-channel-like object that routes unary calls through the installed
    provider's capability_req. Streaming calls raise NotImplementedError."""

    def __init__(self, backend: str) -> None:
        self._backend = backend

    def unary_unary(
        self,
        method: str,
        request_serializer=None,
        response_deserializer=None,
        **_kwargs,
    ) -> _CapabilityUnaryCallable:
        return _CapabilityUnaryCallable(
            self._backend,
            method,
            request_serializer or (lambda x: x),
            response_deserializer or (lambda x: x),
        )

    def unary_stream(self, method: str, **_kwargs):
        raise NotImplementedError(
            f"Streaming gRPC ({method}) is not supported in capability bridge mode."
        )

    def stream_unary(self, method: str, **_kwargs):
        raise NotImplementedError(
            f"stream_unary gRPC ({method}) is not supported in capability bridge mode."
        )

    def stream_stream(self, method: str, **_kwargs):
        raise NotImplementedError(
            f"stream_stream gRPC ({method}) is not supported in capability bridge mode."
        )

    def subscribe(self, connectivity_observer) -> None:
        pass

    def close(self) -> None:
        pass
