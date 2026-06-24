"""环境选择（prod / dev）—— 数据湖配置按此切换：iceberg namespace、spark staging 桶。

与 blockx/_grpc_client/connection.py 的 endpoint 环境开关**同源同语义**：默认连
**生产**；设 `BLOCKX_ENV=dev`（仅本包）或共享 `CHAINTABLE_ENV=dev`（blockx-py /
blockdb-py 一起切）回 dev。本包专属变量优先。取值不分大小写。

故意与 connection.py 各留一份实现（一个管 RPC endpoint、一个管数据湖资源），但
token 集保持一致 —— 一个开关切全套（endpoint + iceberg + staging）。
"""

import os

_ENV_VAR = "BLOCKX_ENV"
_SHARED_ENV_VAR = "CHAINTABLE_ENV"
_PROD_TOKENS = frozenset({"prod", "production"})
_DEV_TOKENS = frozenset({"dev", "test", "testing", "staging"})


def blockx_env() -> str:
    """返回 'prod' 或 'dev'（默认 prod）。每次现读，便于进程内临时切换 / 测试。"""
    raw = (
        os.environ.get(_ENV_VAR)
        or os.environ.get(_SHARED_ENV_VAR)
        or "prod"
    ).strip().lower()
    if raw in _PROD_TOKENS:
        return "prod"
    if raw in _DEV_TOKENS:
        return "dev"
    raise ValueError(
        f"未知环境 {raw!r}（{_ENV_VAR} / {_SHARED_ENV_VAR}）："
        f"prod 用 {sorted(_PROD_TOKENS)}，dev/test 用 {sorted(_DEV_TOKENS)}"
    )
