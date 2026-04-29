"""blockx._grpc_client —— blockx 内部 gRPC 客户端.

pb2 模块位于 proto/_generated/，此处把路径注入 sys.path，让 real 实现
能通过裸名 `import blockx_pb2` 找到生成代码（protoc 默认 import 风格）。
"""

import os as _os
import sys as _sys

_GEN_DIR = _os.path.join(_os.path.dirname(__file__), "proto", "_generated")
if _os.path.isdir(_GEN_DIR) and _GEN_DIR not in _sys.path:
    _sys.path.insert(0, _GEN_DIR)
