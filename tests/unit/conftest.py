"""Shared defaults for the offline unit tests."""

import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from blockx import _pipeline as P

REAL_ONLINE_START_HEIGHT = P._online_start_height


@pytest.fixture(autouse=True)
def no_online_start_height(monkeypatch):
    """No table has an online start height unless a test says so.

    backfill, catch-up and the hole repair all ask BlockDB for it, which offline would fail on
    the missing proxy. Tests about the online start height put `REAL_ONLINE_START_HEIGHT` back
    and fake the table meta underneath it.
    """
    monkeypatch.setattr(P, "_online_start_height", lambda name, **k: 0)
