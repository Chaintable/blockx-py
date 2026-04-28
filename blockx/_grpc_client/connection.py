"""gRPC channel 工厂. auth / TLS 留到 Phase 8 (Q6)。

endpoint 解析顺序：
  显式参数 > 环境变量 BLOCKX_ENDPOINT > 默认 localhost:50051
"""

import os
import grpc

_DEFAULT_ENDPOINT = "localhost:50051"
_BLOCKX_ENV = "BLOCKX_ENDPOINT"


def _resolve(endpoint, env_var):
    if endpoint:
        return endpoint
    return os.environ.get(env_var, _DEFAULT_ENDPOINT)


def blockx_channel(endpoint: str = None) -> "grpc.Channel":
    # TODO(Q6 / phase 8): auth / mTLS
    return grpc.insecure_channel(_resolve(endpoint, _BLOCKX_ENV))
