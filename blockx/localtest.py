"""localtest — LocalTestService：能力后端通用链路的最小验证件.

只在 BlockX executor 运行时内可用：helloworld 经注入的 blockx_sdk provider 走
capability_req("localtestservice", ...) 到 worker 侧同名 backend。本地/notebook
环境没有 worker 可查，调用方法直接报错。
"""

from typing import Any

from blockx.function import _in_executor_runtime

_BACKEND = "localtestservice"


def _provider() -> Any:
    # blockx_sdk 随 executor 部署，普通 blockx-py 用户不安装；保持 lazy import。
    try:
        from blockx_sdk import runtime
    except ModuleNotFoundError as exc:
        raise RuntimeError(
            "BLOCKX_EXECUTOR_RUNTIME is set but blockx_sdk is not available"
        ) from exc
    return runtime.get_provider()


class LocalTestService:
    """能力后端接入模板：构造器 + 实例方法（真实能力的常见形态）。"""

    def helloworld(self, name: str = "world") -> str:
        if not _in_executor_runtime():
            raise RuntimeError(
                "LocalTestService is only available inside the BlockX executor runtime"
            )
        resp = _provider().capability_req(_BACKEND, "helloworld", {"name": name})
        return str(resp["message"])
