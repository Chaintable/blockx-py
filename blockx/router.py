"""router — Router capability backend: function discovery service (gRPC client) + contract feature encoding.

The wire contract = the gRPC service definition in ``router.proto`` (the source
of truth lives in the router repo at ``proto/router.proto``; this is a verbatim
copy). Like localtest.py, this module is a **pure gRPC client**: the stub takes
its channel from ``connection.router_channel()`` and has zero awareness of the
transport underneath — on executor startup a bridging channel is injected via
``set_channel_factory`` (request protobufs are intercepted via a UDS binary
sidecar and routed back to the same-named backend inside the worker).

Only available inside the BlockX executor runtime.
"""

from __future__ import annotations

import json
from typing import Any, Optional

from blockx.function import _in_executor_runtime


# Lazy import, same treatment as localtest.py.
def _pb2():
    import blockx._grpc_client  # noqa: F401  # pb2 path injection
    import router_pb2

    return router_pb2


def _stub():
    import blockx._grpc_client  # noqa: F401  # pb2 path injection
    import router_pb2_grpc

    from blockx._grpc_client import connection

    return router_pb2_grpc.RouterStub(connection.router_channel())


def _require_executor_runtime() -> None:
    if not _in_executor_runtime():
        raise RuntimeError(
            "Router is only available inside the BlockX executor runtime"
        )


# ---------------------------------------------------------------------------
# blockdb row-decoding helpers
# ---------------------------------------------------------------------------
# A row returned by blockdb.Table.get_row(...) is ``dict[str, Any]`` where each
# column is already the Python value restored per its LogicalType (see
# ``restore_value`` in blockdb-py/blockdb/_logical_type.py:96-148). DICT / LIST /
# OBJECT / JSON columns are Python objects after json.loads; STRING columns are
# plain str.
#
# The compatibility layer only keeps the JSON-string fallback: mock fixtures or
# older SDKs may bypass the restore_value path (storing a JSON str in a DICT
# column), which the encode path needs to tolerate.

def _row_first(row: Optional[dict], *keys: str) -> Any:
    """When row is a dict, return the first non-None value among keys in order; return None when row / all keys are None."""
    if not row:
        return None
    for k in keys:
        v = row.get(k)
        if v is not None:
            return v
    return None


def _extract_code_hash(row: Optional[dict]) -> Optional[str]:
    v = _row_first(row, "code_hash", "codehash", "codeHash")
    return None if v is None else str(v)


def _extract_dict_column(row: Optional[dict], *keys: str) -> dict[str, int]:
    """Extract a dict column from row; falls back on a DICT column or a JSON str."""
    raw = _row_first(row, *keys)
    if raw is None:
        return {}
    if isinstance(raw, dict):
        return {str(k): int(v) for k, v in raw.items()}
    if isinstance(raw, str):
        try:
            obj = json.loads(raw)
        except (ValueError, TypeError):
            return {}
        if isinstance(obj, dict):
            return {str(k): int(v) for k, v in obj.items()}
    return {}


def _extract_list_column(row: Optional[dict], *keys: str) -> list[str]:
    """Extract a list[str] column from row; falls back on a LIST column or a JSON str."""
    raw = _row_first(row, *keys)
    if raw is None:
        return []
    if isinstance(raw, list):
        return [str(x) for x in raw]
    if isinstance(raw, tuple):
        return [str(x) for x in raw]
    if isinstance(raw, str):
        try:
            obj = json.loads(raw)
        except (ValueError, TypeError):
            return []
        if isinstance(obj, list):
            return [str(x) for x in obj]
    return []


# ---------------------------------------------------------------------------
# Router
# ---------------------------------------------------------------------------
# Production defaults are k=128, seed=42 (matching debugK=128 / debugSeed=42 in
# chaintable/router go/source_debug.go; production k/seed are configured via the
# MySQL router_config table, see source_mysql.go). The Encoder is stateless (its
# MinHash (a, b) coefficients and opcode vocabulary are all fixed at
# construction), so sharing a single instance across Router instances / requests
# both matches the Go side's "build at startup" shape and avoids re-running the
# 607-step LFG initialization (~545us) on every encode().
_ENCODER_SINGLETON = None


def _get_encoder():
    global _ENCODER_SINGLETON
    if _ENCODER_SINGLETON is None:
        from blockx._encoder import Encoder
        _ENCODER_SINGLETON = Encoder(k=128, seed=42)
    return _ENCODER_SINGLETON


class Router:
    """Router capability backend: discover matching function-name lists by params + map contract address → feature vector.

    A ``router_id`` **must** be passed at construction — it is forced into
    ``find_functions``' params, overriding any same-named key supplied by the
    caller.
    """

    def __init__(self, router_id: str) -> None:
        if not router_id:
            raise ValueError("router_id is required")
        self._router_id: str = router_id

    # Server-side query inputs: code_hash (Debug path), contract_id / query
    # (Contract path). find_functions needs at least one of them; without one the
    # backend has nothing to search for.
    _QUERY_INPUT_KEYS = ("code_hash", "contract_id", "query")

    # Similarity threshold: keep only hits with score >= 0.8 (score = 1 - distance,
    # higher = more similar, self-match ≈ 1). Noisy hits below the threshold are
    # simply dropped.
    _MIN_SCORE = 0.8

    def find_functions(self, params: Optional[dict[str, str]] = None) -> list[str]:
        """Query the list of function names matching the given params.

        Under the hood it calls chaintable/router's ``FindFunctionsWithScores``
        RPC; this method keeps only hits with ``score >= self._MIN_SCORE`` (0.8)
        and returns their ``function_id`` list (list[str], in hit order,
        duplicates removed).

        Args:
            params: query parameter dict. Expected keys:
                - ``code_hash``: the query key for a Debug router (the selector
                  hash); the backend returns an empty list when it's missing;
                - ``contract_id`` / ``query``: query keys for a Contract router
                  — the former is the contract identifier, the latter is an
                  **already-encoded feature vector** (a JSON float-array string —
                  pass ``encode(chain, contract_id)`` directly, which returns
                  ``json.dumps`` of the vector by default); when ``query`` is
                  passed the backend skips the encode path and searches the HNSW
                  index directly;
                - ``router_id``: taken from construction time; any same-named key
                  from the caller is overridden.

            At least one of code_hash / contract_id / query is required.

        Returns:
            The list of matching function names.
        """
        return [
            fid
            for fid, _score in self.find_functions_scored(params)
            if _score >= self._MIN_SCORE
        ]

    def find_functions_scored(
        self, params: Optional[dict[str, str]] = None
    ) -> list[tuple[str, float]]:
        """Query the (function_id, score) list matching the given params, **without the 0.8 threshold filter**.

        ``find_functions`` drops hits below ``self._MIN_SCORE`` (0.8) and returns
        only function names; this method returns the full list of
        ``(function_id, score)`` tuples with scores preserved as-is, leaving the
        threshold decision to the caller (e.g. full ranking, inspecting
        low-score approximate hits).

        Args:
            params: exactly the same query param dict as ``find_functions``,
                requiring at least one of ``code_hash`` / ``contract_id`` /
                ``query``; ``router_id`` is taken from construction time and any
                same-named key is overridden.

        Returns:
            ``[(function_id, score), ...]``, in hit order. ``score`` is a
            ``float`` in [0, 1], higher = more similar (self-match ≈ 1).
        """
        _require_executor_runtime()
        if params is None:
            params = {}
        if not any(k in params for k in self._QUERY_INPUT_KEYS):
            raise ValueError("one of code_hash/contract_id/query is required")
        # Forced override: router_id is taken from the value passed when constructing the Router; the caller can't change it
        params["router_id"] = self._router_id
        req = _pb2().FindFunctionsRequest()
        for k, v in params.items():
            req.params[k] = v
        resp = _stub().FindFunctionsWithScores(req)
        return [(s.function_id, s.score) for s in resp.scores]

    def encode(
        self, chain: str, contract_id: str, as_json: bool = True
    ) -> str | list[float]:
        """Contract id → feature vector.

        Read path (the same one used by the chaintable/router blockdb fallback):
          1. read ``code_hash`` from the blockdb table
             ``contract.contract.{chain}._archive`` (FilterRows
             ``original_id = contract_id`` with ``block_height DESC LIMIT 1``
             for the contract's most recent archive row; the path locates the
             contract by original_id only and needs no block-height identifier);
          2. read ``opcode_counter`` / ``function_selectors`` /
             ``event_selectors`` from the blockdb table
             ``contract.code_features`` (keyed by ``id`` = code_hash);
          3. encode with the same Encoder as chaintable/router (MinHash k=128 +
             L2-normalized opcode counts) into a 384-dimension vector.

        Args:
            chain: chain name (e.g. ``"eth"``), used to build
                ``contract.contract.{chain}._archive``.
            contract_id: contract identifier (an EVM contract address,
                0x-prefixed hex).
            as_json: when True (default), return the vector wrapped in
                ``json.dumps`` as a JSON float-array string, ready to pass as
                the ``query`` key of ``find_functions``; when False, return the
                raw ``list[float]``.

        Returns:
            When ``as_json`` is True, a JSON string of the float vector. When
            False, a float list. Either way the vector has length
            128 + 256 = 384; each element is float32-truncated (bit-exact equal
            to chaintable/router/encoder on the Go side and directly feedable
            into an HNSW index for nearest neighbor search).

        Raises:
            LookupError: missing blockdb row (contract not registered or no
                features).
        """
        _require_executor_runtime()

        # Lazy import of blockdb: avoids a hard dependency on blockdb-py just from importing blockx
        from blockdb import Table as _BlockdbTable

        # 1) contract.contract.{chain}._archive: original_id = contract_id
        #    → code_hash (block_height DESC LIMIT 1 for the most recent archive row)
        archive_table = f"contract.contract.{chain}._archive"
        archive_rows = _BlockdbTable(archive_table).filter_rows(
            filters=f"original_id = '{contract_id}'",
            order_by="block_height DESC",
            limit=1,
        )
        code_hash = _extract_code_hash(archive_rows[0]) if archive_rows else None
        if code_hash is None:
            raise LookupError(
                f"{archive_table} has no archive row for original_id={contract_id}"
            )

        # 2) contract.code_features: id = code_hash → opcode/selectors
        feature_row = _BlockdbTable("contract.code_features").get_row(code_hash)
        if feature_row is None:
            raise LookupError(
                f"contract.code_features has no row for id={code_hash}"
            )

        # 3) encode
        from blockx._encoder import Candidate

        cand = Candidate(
            id=code_hash,
            opcode_counter=_extract_dict_column(feature_row, "opcode_counter"),
            function_selectors=_extract_list_column(feature_row, "function_selectors"),
            event_selectors=_extract_list_column(feature_row, "event_selectors"),
        )
        vec = _get_encoder().encode(cand)
        if as_json:
            return json.dumps(vec)
        return vec
