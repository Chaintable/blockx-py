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
# avoids rerunning the 607-step LFG init (~545us) on every _encode().
_ENCODER_SINGLETON = None


def _get_encoder():
    global _ENCODER_SINGLETON
    if _ENCODER_SINGLETON is None:
        from blockx._encoder import Encoder
        _ENCODER_SINGLETON = Encoder(k=128, seed=42)
    return _ENCODER_SINGLETON


class Router:
    """Router capability backend: discover matching function names for a contract, and turn a
    contract address into a feature vector.

    ``router_id`` **must** be passed at construction -- it is force-written into the
    ``find_functions`` params; callers cannot override it.

    The business-facing entry point is ``find_functions(chain_id, contract_id)``: it encodes
    the contract's feature vector in-process (via the private ``_encode``) and hands it to the
    backend as an already-encoded ``query``, shielding the caller from the encode / HNSW /
    wire-detail machinery.
    """

    def __init__(self, router_id: str) -> None:
        if not router_id:
            raise ValueError("router_id is required")
        self._router_id: str = router_id
        self._get_router()

    def _get_router(self) -> None:
        """Validate the router_id against the backend at construction time.

        Unconditionally issues a ``GetRouter`` RPC so a nonexistent router_id fails fast
        instead of surfacing only later via ``find_functions``. Outside the executor the
        bridge ``connection.router_channel()`` raises ``RuntimeError`` -- that is left to
        propagate unchanged. Stores the response's name/space/type/function_parameters/
        function_return_type for convenience.
        """
        req = _pb2().GetRouterRequest(router_id=self._router_id)
        try:
            resp = _stub().GetRouter(req)
        except Exception as exc:
            msg = str(exc)
            if "NotFound" in msg or "not found" in msg.lower():
                # The bridge does not classify backend errors; NotFound arrives as a generic
                # error whose message mentions the code / description. Match on the string.
                raise ValueError(
                    f"router {self._router_id!r} not found"
                ) from exc
            raise
        self.name = resp.name
        self.space = resp.space
        self.type = resp.type
        self.function_parameters = resp.function_parameters
        self.function_return_type = resp.function_return_type

    def find_functions(
        self, chain_id: str, contract_id: str, selector: Optional[str] = None
    ) -> list[dict[str, str | float]]:
        """Find the functions similar to the given contract, with scores.

        Encodes the contract's feature vector in-process (private ``_encode``), then
        passes it to the router service as the ``query`` key of
        ``FindFunctionsWithScores`` -- the backend searches HNSW directly. Returns the
        full top-hit list (no threshold filter), each entry
        ``{"id": <function_id>, "score": <float>}`` where score is in [0,1]
        (1-distance, higher = more similar, self-match ~1).

        Args:
            chain_id: chain name (e.g. ``"eth"``); used to read the contract feature
                table ``contract.contract.{chain_id}`` during encoding.
            contract_id: contract identifier (EVM contract address, 0x-prefixed hex).
            selector: reserved. Accepted for API compatibility with future Debug-router
                code-hash lookups; not used yet.

        Returns:
            list[dict]: all matching hits as ``{"id": ..., "score": ...}`` in hit order.
        """
        _require_executor_runtime()
        query = json.dumps(self._encode(chain_id, contract_id))
        params: dict[str, str] = {
            "router_id": self._router_id,
            "query": query,
        }
        req = _pb2().FindFunctionsRequest()
        for k, v in params.items():
            req.params[k] = v
        resp = _stub().FindFunctionsWithScores(req)
        return [{"id": s.function_id, "score": s.score} for s in resp.scores]

    def _encode(self, chain_id: str, contract_id: str) -> list[float]:
        """Encode a contract's feature vector (private).

        Read path:
          1. blockdb ``contract.contract.{chain_id}._archive`` -> ``code_hash`` (latest row by
             ``block_height``, filtered on ``original_id`` = contract_id; the archive row ``id``
             is a 32-byte hash, so it is keyed by ``original_id``, not the address);
          2. blockdb ``contract.code_features`` -> ``opcode_counter`` / ``function_selectors`` /
             ``event_selectors`` (by ``id`` = code_hash);
          3. chaintable/router-aligned Encoder (MinHash k=128 + L2-normalised opcode counts)
             into a 384-dimension float32-truncated vector.

        Returns the raw ``list[float]`` of length 128 + 256 = 384; JSON serialization is left
        to the single consumer ``find_functions``.

        Raises:
            LookupError: the blockdb row is missing (contract not registered, or no features).
        """
        _require_executor_runtime()

        # Import blockdb lazily so `import blockx` does not hard-depend on blockdb-py
        from blockdb import Table as _BlockdbTable

        # 1) contract.contract.{chain_id}._archive: latest code_hash by original_id.
        #    The archive row id is a 32-byte hash while the address lives in original_id,
        #    so filter on original_id and take the highest block_height (mirrors blockdb's
        #    L2 state-till semantics).
        archive_rows = _BlockdbTable(f"contract.contract.{chain_id}._archive").filter_rows(
            filters=f"original_id = '{contract_id}'",
            order_by="block_height DESC",
            limit=1,
        )
        contract_row = archive_rows[0] if archive_rows else None
        code_hash = _extract_code_hash(contract_row)
        if code_hash is None:
            raise LookupError(
                f"contract.contract.{chain_id}._archive has no row for original_id={contract_id}"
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
        return _get_encoder().encode(cand)
