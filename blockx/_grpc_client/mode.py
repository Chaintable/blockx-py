"""mock vs real mode switch. Fully implemented in Phase 1.

Resolution order: runtime set_mock(bool) > env var BLOCKDB_CLIENT_MODE=mock > real (default).
"""

import os

_ENV = "BLOCKDB_CLIENT_MODE"
_runtime_mock = None  # None = unset; fall back to the env var


def set_mock(enabled: bool) -> None:
    global _runtime_mock
    _runtime_mock = bool(enabled)


def is_mock() -> bool:
    if _runtime_mock is not None:
        return _runtime_mock
    return os.environ.get(_ENV, "").lower() == "mock"
