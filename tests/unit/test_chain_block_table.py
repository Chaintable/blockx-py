"""The pipeline reads a chain's block table from BlockDB's chain registry instead of spelling
`chain.block.<chain>` itself: per-block submission scans it, the origin height counts its start
height, and the block pacer samples its `_height`.

The registry's answer here deliberately differs from the naming convention, so a code path still
spelling the name itself fails. Stubs only, no backend.
"""

import grpc
import pytest

import blockdb
import blockdb._grpc_client.blockdb as bdb
from blockx import _pipeline as P

REGISTERED = "chain.block_v2.eth"


class FakeRpcError(grpc.RpcError):
    def __init__(self, code, details):
        self._code = code
        self._details = details

    def code(self):
        return self._code

    def details(self):
        return self._details


@pytest.fixture
def registry(monkeypatch):
    """A registry holding eth only; records every lookup."""
    lookups = []

    def get_chain(chain_id):
        lookups.append(chain_id)
        if chain_id != "eth":
            raise FakeRpcError(grpc.StatusCode.NOT_FOUND, f"chain {chain_id} not found")
        return {"id": "eth", "block_tid": REGISTERED, "tx_tid": "chain.tx.eth",
                "trace_tid": "chain.trace.eth", "event_tid": "chain.event.eth", "state": "ready"}

    monkeypatch.setattr(bdb, "get_chain", get_chain, raising=False)
    monkeypatch.setattr(P, "_chain_block_table_cache", {})
    return lookups


def _pipe(monkeypatch, source_chain):
    """A pipeline whose source is a block table on `source_chain` (None: a plain L1 table)."""
    source = "s.src.eth"
    meta = {"id": source, "type": "event", "chain_id": source_chain} if source_chain else None
    monkeypatch.setattr(P, "_block_table_meta", lambda name: meta if name == source else None)
    return P.Pipeline(sources=[{"table_id": source}], target="t.tt.eth")


def test_block_table_comes_from_the_registry_and_is_cached(registry):
    assert P._chain_block_table("eth") == REGISTERED
    assert P._chain_block_table("eth") == REGISTERED
    assert registry == ["eth"]


def test_unregistered_chain_raises_instead_of_guessing(registry):
    with pytest.raises(RuntimeError, match="'bsc' is not in BlockDB's chain registry"):
        P._chain_block_table("bsc")
    assert P._chain_block_table_cache == {}


def test_triples_are_scanned_from_the_registered_table(registry, monkeypatch):
    scanned = []

    class FakeTable:
        def __init__(self, name):
            self.name = name

        def scan(self, sql):
            scanned.append((self.name, sql))
            return [{"block_id": "0xb", "block_height": 2, "block_timestamp": ""},
                    {"block_id": "0xa", "block_height": 1, "block_timestamp": ""}]

    monkeypatch.setattr(blockdb, "NormalTable", FakeTable)
    triples = P._fetch_block_triples("eth", 1, 2)
    assert [t["height"] for t in triples] == [1, 2]
    (name, sql), = scanned
    assert name == REGISTERED
    assert f"FROM `{REGISTERED}`" in sql


def test_origin_height_counts_the_registered_block_table(registry, monkeypatch):
    pipe = _pipe(monkeypatch, "eth")
    starts = {REGISTERED: 500, "chain.block.eth": 900}
    monkeypatch.setattr(P, "_start_height", lambda name: starts.get(name, 0))
    assert pipe._origin_height() == 500


def test_origin_height_of_an_l1_pipeline_does_not_ask_the_registry(registry, monkeypatch):
    pipe = _pipe(monkeypatch, None)
    monkeypatch.setattr(P, "_start_height", lambda name: 0)
    assert pipe._origin_height() == 0
    assert registry == []


def test_origin_height_reports_an_unregistered_chain(registry, monkeypatch):
    """The L1 case above swallows a RuntimeError from `_chain()`; the registry's must not be."""
    pipe = _pipe(monkeypatch, "bsc")
    monkeypatch.setattr(P, "_start_height", lambda name: 0)
    with pytest.raises(RuntimeError, match="chain registry"):
        pipe._origin_height()


def test_block_interval_samples_the_registered_table(registry, monkeypatch):
    pipe = _pipe(monkeypatch, "eth")
    read = []
    monkeypatch.setattr(P, "_covered_intervals",
                        lambda name, wait_out_throttle=True: read.append(name) or [])
    assert pipe._block_interval() is None
    assert read == [REGISTERED]


def test_messages_name_the_registered_table_without_a_lookup(registry):
    assert P._missing_msg("eth").startswith("chain.block.eth ")
    assert registry == []
    P._chain_block_table("eth")
    assert P._missing_msg("eth").startswith(f"{REGISTERED} ")
