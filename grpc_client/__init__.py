"""grpc_client — blockDB / blockX 共享 gRPC 客户端.

Phase 1 提供 mock + real 双实现。切换：
    export BLOCKDB_CLIENT_MODE=mock   # 环境变量
    grpc_client.mode.set_mock(True)   # 运行时 API

pb2 模块位于 proto/_generated/，此处把路径注入 sys.path，保证 real 实现
能通过裸名 `import common_pb2` 找到生成代码（protoc 的默认 import 风格）。
"""

import os as _os
import sys as _sys

_GEN_DIR = _os.path.join(_os.path.dirname(__file__), "proto", "_generated")
if _os.path.isdir(_GEN_DIR) and _GEN_DIR not in _sys.path:
    _sys.path.insert(0, _GEN_DIR)
