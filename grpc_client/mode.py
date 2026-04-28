"""mock vs real 模式切换。Phase 1 完整实现。

读取顺序：运行时 set_mock(bool) > 环境变量 BLOCKDB_CLIENT_MODE=mock > 默认 real。
"""

import os

_ENV = "BLOCKDB_CLIENT_MODE"
_runtime_mock = None  # None=未设置；走环境变量


def set_mock(enabled: bool) -> None:
    global _runtime_mock
    _runtime_mock = bool(enabled)


def is_mock() -> bool:
    if _runtime_mock is not None:
        return _runtime_mock
    return os.environ.get(_ENV, "").lower() == "mock"
