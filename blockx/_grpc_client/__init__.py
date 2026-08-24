"""blockx._grpc_client -- blockx internal gRPC client.

The pb2 modules live in proto/_generated/; that path is injected into sys.path here so the
real implementation can find the generated code by bare name (`import blockx_pb2`), which
is protoc's default import style.
"""

import os as _os
import sys as _sys

_GEN_DIR = _os.path.join(_os.path.dirname(__file__), "proto", "_generated")
if _os.path.isdir(_GEN_DIR) and _GEN_DIR not in _sys.path:
    _sys.path.insert(0, _GEN_DIR)
