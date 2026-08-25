"""router — Router capability backend: function discovery service (gRPC client) + contract
feature encoding.

The wire contract is the gRPC service definition in ``router.proto`` (source of truth lives
in the router repo under ``proto/router.proto``; this is a verbatim copy). Same shape as
localtest.py: a **pure gRPC client** whose stub takes its channel from
``connection.router_channel()`` and knows nothing about the transport underneath -- at
startup the executor injects a bridging channel via ``set_channel_factory`` (the request
protobuf is routed over a UDS binary sidecar back into the same-named backend inside the
worker).

Only usable inside the BlockX executor runtime.
"""

from __future__ import annotations

import json
from typing import Any, Optional

from blockx.function import _in_executor_runtime


# Lazy imports, same as in localtest.py.
def _pb2():
    import blockx._grpc_client  # noqa: F401  # injects the pb2 path
    import router_pb2

    return router_pb2


def _stub():
    import blockx._grpc_client  # noqa: F401  # injects the pb2 path
    import router_pb2_grpc

    from blockx._grpc_client import connection

    return router_pb2_grpc.RouterStub(connection.router_channel())


def _require_executor_runtime() -> None:
    if not _in_executor_runtime():
        raise RuntimeError(
            "Router is only available inside the BlockX executor runtime"
        )


# ---------------------------------------------------------------------------
# blockdb row decoding helpers
# ---------------------------------------------------------------------------
# The row returned by blockdb.Table.get_row(...) is a ``dict[str, Any]`` -- every column is
# already the Python value restored per LogicalType (see ``restore_value`` in
# blockdb-py/blockdb/_logical_type.py:96-148). DICT / LIST / OBJECT / JSON columns are the
# Python objects produced by json.loads; STRING columns are plain str.
#
# The compatibility layer only keeps a JSON-string fallback: mock fixtures and older SDKs may
# not have gone through restore_value (a DICT column holding a JSON str), and the encode path
# has to tolerate that.

def _row_first(row: Optional[dict], *keys: str) -> Any:
    """When row is a dict, return the first non-None value among keys; None when row is empty
    or all keys are None."""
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
    """Extract a dict column from a row; accepts a DICT column or a JSON str fallback."""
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
    """Extract a list[str] column from a row; accepts a LIST column or a JSON str fallback."""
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
# chaintable/router go/source_debug.go; in production k/seed come from the MySQL
# router_config table, see source_mysql.go). The Encoder is stateless (the MinHash (a, b)
# coefficients and the opcode vocabulary are frozen at construction), so sharing one instance
# across Router instances and requests matches the Go side's "build at startup" shape and
# avoids rerunning the 607-step LFG init (~545us) on every encode().
_ENCODER_SINGLETON = None


def _get_encoder():
    global _ENCODER_SINGLETON
    if _ENCODER_SINGLETON is None:
        from blockx._encoder import Encoder
        _ENCODER_SINGLETON = Encoder(k=128, seed=42)
    return _ENCODER_SINGLETON


class Router:
    """Router capability backend: discover matching function names by parameters, and turn a
    contract address into a feature vector.

    ``router_id`` **must** be passed at construction -- it is force-written into the
    ``find_functions`` params, overriding any same-named key supplied by the caller.
    """

    def __init__(self, router_id: str) -> None:
        if not router_id:
            raise ValueError("router_id is required")
        self._router_id: str = router_id

    # Server-side query inputs: code_hash (Debug path), contract_id / query (Contract path).
    # find_functions needs at least one of them, otherwise the backend has nothing to search on.
    _QUERY_INPUT_KEYS = ("code_hash", "contract_id", "query")

    # Similarity threshold: keep only hits with score >= 0.8 (score = 1 - distance, higher is
    # more similar, a self-match is ~1). Noise hits below the threshold are dropped.
    _MIN_SCORE = 0.8

    def find_functions(self, params: Optional[dict[str, str]] = None) -> list[str]:
        """Look up the function names matching the given parameters.

        Calls chaintable/router's ``FindFunctionsWithScores`` RPC underneath; this method keeps
        only hits with ``score >= self._MIN_SCORE`` (0.8) and returns their ``function_id``
        values (list[str], in hit order, de-duplicated).

        Args:
            params: query parameter dict. Agreed keys:
                - ``code_hash``: query key of the Debug router (selector hash); when missing
                  the backend simply returns an empty list;
                - ``contract_id`` / ``query``: query keys of the Contract router -- the former
                  is a contract identifier, the latter an **already encoded feature vector**
                  (a JSON float-array string -- ``encode(chain, contract_id)`` already
                  returns it via ``json.dumps`` by default); passing
                  ``query`` makes the backend skip the encode path and search HNSW directly;
                - ``router_id``: taken from the constructor; a same-named key from the caller
                  is overwritten.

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
            ``float`` in [0, 1], higher = more similar (self-match ~1).
        """
        _require_executor_runtime()
        if params is None:
            params = {}
        if not any(k in params for k in self._QUERY_INPUT_KEYS):
            raise ValueError("one of code_hash/contract_id/query is required")
        # Forced override: router_id always comes from the Router constructor, callers cannot
        # rewrite it
        params["router_id"] = self._router_id
        req = _pb2().FindFunctionsRequest()
        for k, v in params.items():
            req.params[k] = v
        resp = _stub().FindFunctionsWithScores(req)
        return [(s.function_id, s.score) for s in resp.scores]

    def encode(self, chain: str, contract_id: str, as_json: bool = True) -> str | list[float]:
        """Contract id -> feature vector.

        Read path:
          1. blockdb table ``contract.contract.{chain}`` supplies ``code_hash`` (looked up by
             ``id`` = contract id);
          2. blockdb table ``contract.code_features`` supplies ``opcode_counter`` /
             ``function_selectors`` / ``event_selectors`` (looked up by ``id`` = code_hash);
          3. the same Encoder as chaintable/router (MinHash k=128 + L2-normalised opcode
             counts) turns those into a 384-dimension vector.

        Args:
            chain: chain name (e.g. ``"eth"``), used to build ``contract.contract.{chain}``.
            contract_id: contract identifier (EVM contract address, 0x-prefixed hex).
            as_json: when True (default), return the vector wrapped via ``json.dumps`` as a
                JSON float-array string, ready to pass as the ``query`` key of
                ``find_functions``; when False, return the raw ``list[float]``.

        Returns:
            When ``as_json`` is True, a JSON string of the float vector. When False, a float
            list. Either way it has length 128 + 256 = 384; every element is a float32-truncated
            value (bit-exact with the Go chaintable/router/encoder, so it can be fed straight
            into an HNSW index for nearest-neighbour search).

        Raises:
            LookupError: the blockdb row is missing (contract not registered, or no features).
        """
        _require_executor_runtime()

        # Import blockdb lazily so `import blockx` does not hard-depend on blockdb-py
        from blockdb import Table as _BlockdbTable

        # 1) contract.contract.{chain}: id = contract_id -> code_hash
        contract_row = _BlockdbTable(f"contract.contract.{chain}").get_row(contract_id)
        code_hash = _extract_code_hash(contract_row)
        if code_hash is None:
            raise LookupError(
                f"contract.contract.{chain} has no row for id={contract_id}"
            )

        # 2) contract.code_features: id = code_hash -> opcode/selectors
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
