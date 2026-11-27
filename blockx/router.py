"""router — Router capability backend: function discovery service (gRPC client) + contract
feature encoding.

The wire contract is the gRPC service definition in ``router.proto`` (source of truth lives
in the router repo under ``proto/router.proto``; this is a verbatim copy). Same shape as
localtest.py: a **pure gRPC client** whose stub takes its channel from
``connection.router_channel()`` and knows nothing about the transport underneath -- at
startup the executor injects a bridging channel via ``set_channel_factory`` (the request
protobuf is routed over a UDS binary sidecar back into the same-named backend inside the
worker).

Router requires the BlockX executor runtime. Candidate and Encoder can be used standalone.
"""

from __future__ import annotations

import json
import os
import threading
from collections import OrderedDict
from string import hexdigits
from typing import Any, Optional

from blockdb import C, NormalTable

from blockx._encoder import Candidate, Encoder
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
# The row returned by blockdb.NormalTable.get(...) is a ``dict[str, Any]`` -- every column is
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


def _is_valid_code_hash(v) -> bool:
    """Plausibility check: str + 32-char MD5 hex (code_hash comes from hash_md5().hexdigest())."""
    return isinstance(v, str) and len(v) == 32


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


def _extract_vector_column(row: Optional[dict], *keys: str) -> Optional[list[float]]:
    """Extract a pre-encoded feature vector from a row; accepts a LIST/DICT column of numbers
    or a JSON-str fallback.

    Returns ``None`` when the column is absent, empty, or not numeric so callers can fall
    back to in-process encoding.
    """
    raw = _row_first(row, *keys)
    if raw is None:
        return None
    if isinstance(raw, list):
        nums = raw
    elif isinstance(raw, tuple):
        nums = list(raw)
    elif isinstance(raw, str):
        try:
            obj = json.loads(raw)
        except (ValueError, TypeError):
            return None
        if isinstance(obj, list):
            nums = obj
        else:
            return None
    else:
        return None
    if not nums:
        return None  # present but empty == not usable as a query vector
    try:
        return [float(x) for x in nums]
    except (TypeError, ValueError):
        return None


class _LruCache:
    """Thread-safe bounded LRU cache, keyed by code_hash -> list[float].

    ``get`` refreshes recency on a hit and returns a copy so callers can't corrupt a cached
    vector; ``put`` inserts and evicts the least-recently-used entry once capacity is
    exceeded.
    """

    def __init__(self, capacity: int) -> None:
        if capacity <= 0:
            raise ValueError("_LruCache: capacity must be > 0")
        self._cap = capacity
        self._order: "OrderedDict[Any, None]" = OrderedDict()
        self._data: dict[Any, list[float]] = {}
        self._lock = threading.Lock()

    def get(self, key: Any) -> Optional[list[float]]:
        with self._lock:
            if key not in self._data:
                return None
            self._order.move_to_end(key)  # refresh recency
            return list(self._data[key])  # copy, protect the cached vector

    def put(self, key: Any, value: list[float]) -> None:
        with self._lock:
            if key in self._data:
                self._order.move_to_end(key)
            self._data[key] = value
            self._order[key] = None
            while len(self._order) > self._cap:
                oldest = next(iter(self._order))
                del self._order[oldest]
                del self._data[oldest]


_DEFAULT_FEATURE_VEC_LRU_CAP = 10000


def _lru_capacity_from_env() -> int:
    """Read ROUTER_FF_LRU_CAP, falling back to the default on anything unusable.

    This runs at import time and ``blockx/__init__.py`` imports Router, so a malformed value
    must never turn into an ``import blockx`` failure for everything else in the SDK.
    """
    raw = os.environ.get("ROUTER_FF_LRU_CAP")
    if raw is None:
        return _DEFAULT_FEATURE_VEC_LRU_CAP
    try:
        cap = int(raw)
    except (TypeError, ValueError):
        return _DEFAULT_FEATURE_VEC_LRU_CAP
    return cap if cap > 0 else _DEFAULT_FEATURE_VEC_LRU_CAP


# Bounded in-memory LRU for resolved feature vectors. Writes from the encode path (and LRU
# hits) land here, so code_hashes whose feature_vector is NOT persisted to db still avoid
# re-encoding on subsequent lookups. Capacity defaults to 10k code_hashes, overridable via
# ROUTER_FF_LRU_CAP.
_FEATURE_VEC_LRU = _LruCache(_lru_capacity_from_env())


# ---------------------------------------------------------------------------
# Router
# ---------------------------------------------------------------------------
# Minimum similarity score (1-distance) for a HNSW hit to be returned to the caller.
# find_functions only returns matching function_ids whose score >= _MIN_SCORE.
_MIN_SCORE = 0.8
_BASE_RESULTS = 3
_MAX_RESULTS = 10
_SCORE_GAP = 0.02

# Keep in sync with multicallSelectors in chaintable/router/router/trace_input.go.
_TRACE_CALLDATA_SELECTORS = frozenset({"0xac9650d8", "0x3593564c"})


def _ranked_function_ids(scores) -> list[str]:
    """Keep eligible hits in backend order and extend near ties from third place."""
    eligible = [hit for hit in scores if hit.score >= _MIN_SCORE]
    selected = eligible[:_BASE_RESULTS]
    if len(eligible) > _BASE_RESULTS:
        # Each RPC score is rounded to float32. Allow one ULP at the inclusive boundary.
        cutoff = selected[-1].score - _SCORE_GAP - 2 ** -24
        for hit in eligible[_BASE_RESULTS:_MAX_RESULTS]:
            if hit.score < cutoff:
                break
            selected.append(hit)
    return [hit.function_id for hit in selected]

# Production defaults are k=128, seed=42 (matching debugK=128 / debugSeed=42 in
# chaintable/router go/source_debug.go; in production k/seed come from the MySQL
# router_config table, see source_mysql.go). The Encoder is stateless (the MinHash (a, b)
# coefficients and the opcode vocabulary are frozen at construction), so sharing one instance
# across Router instances and requests matches the Go side's "build at startup" shape and
# avoids rerunning the 607-step LFG init (~545us) on every _encode_contract().
_ENCODER_SINGLETON = None


def _get_encoder():
    global _ENCODER_SINGLETON
    if _ENCODER_SINGLETON is None:
        _ENCODER_SINGLETON = Encoder(k=128, seed=42)
    return _ENCODER_SINGLETON


def _is_prefixed_hex(value) -> bool:
    return (
        isinstance(value, str)
        and value[:2].lower() == "0x"
        and len(value) % 2 == 0
        and all(char in hexdigits for char in value[2:])
    )


class _ContractFeaturesMissing(LookupError):
    """The target contract or its code features have no BlockDB row."""


class Router:
    """Router capability backend: discover matching function names for a contract, and turn a
    contract address into a feature vector.

    ``router_id`` **must** be passed at construction -- it is force-written into the
    ``find_functions`` params; callers cannot override it.

    The business-facing entry point is ``find_functions(chain_id, feature_object)``: it
    dispatches by router ``type``, encodes the contract's feature vector in-process (via the
    private ``_encode_contract``) and hands it to the backend as an already-encoded ``query``,
    shielding the caller from the encode / HNSW / wire-detail machinery.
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
        # GetRouterResponse.config (bytes, field 7) is intentionally NOT consumed or
        # exposed: it is kept in the verbatim proto copy (matching router source-of-truth),
        # but it carries no client meaning here and SDK users never read or rely on it.
        # Do not surface it as an instance attribute; the ^find_functions^ flow does
        # not use config at all.

    def find_functions(self, chain_id: str, feature_object: dict) -> list[str]:
        """Public entry point: find function_ids similar to a feature object.

        Dispatches by ``self.type`` to the matching ``find_{type}_functions`` handler.
        Supports contract records, Trace calls, and Event records.

        Args:
            chain_id: chain name (e.g. ``"eth"``); used to read the contract feature
                table ``contract.contract.{chain_id}`` during encoding.
            feature_object: a contract record with ``id`` and optional ``code_hash``,
                a ``chain.trace.<chain>`` call with ``selector``, ``to_addr`` for
                contract fallback, and ``data`` for eligible calldata matches, or
                an Event record with ``contract_id`` and the full event ``selector``.

        Returns:
            Up to three IDs for Trace calldata matches, in Router order. Contract-ranked
            lookups must score at least 0.8 and may extend near ties from third place.
        """
        _require_executor_runtime()
        handler = getattr(self, f"find_{self.type}_functions", None)
        if handler is None:
            raise NotImplementedError(
                f"router type {self.type!r} has no find dispatcher "
                f"(router_id={self._router_id!r})"
            )
        return handler(chain_id, feature_object)

    def find_contract_functions(self, chain_id: str, feature_object: dict) -> list[str]:
        """Find contract functions similar to ``feature_object``.

        Encodes the contract's feature vector in-process (private ``_encode_contract``), then passes
        it to the router service as the ``query`` key of ``FindFunctionsWithScores`` -- the
        backend searches HNSW directly. Returns only the function_ids whose score is at
        least ``_MIN_SCORE`` (0.8), with scores filtered out.

        Args:
            chain_id: chain name (e.g. ``"eth"``); used to read the contract feature
                table ``contract.contract.{chain_id}`` during encoding.
            feature_object: a contract record dict (``id`` = 0x contract address).

        Returns:
            list[str]: the matching function_ids in hit order (score >= ``_MIN_SCORE``).
            ``[]`` (no functions) is returned as a normal, non-erroring skip for either of
            two cases signalled by ``_encode_contract``:

            - self-destructed contract: no ``code_hash`` (``_encode_contract`` returns ``code_hash``
              ``None``);
            - featureless contract: no event/function selectors (``_encode_contract`` returns
              ``vector`` ``None``) -- it may still carry a real ``code_hash``, but there is
              nothing to build a selector fingerprint from.
        """
        encoded = self._encode_contract(chain_id, feature_object)  # -> {"vector": [...], "code_hash": ...}
        if encoded["code_hash"] is None:
            # Self-destructed contract: no code_hash to encode against. Treat as normal --
            # skip the lookup and return no matching functions rather than failing the task.
            return []
        if encoded["vector"] is None:
            # No selectors -> no functions to match against. Treat as normal -- skip the
            # lookup and return no matching functions rather than failing the task.
            return []
        # Today only the float-array vector is sent on the wire (the backend's
        # parseQueryParam expects a JSON float array). Future versions may send the whole
        # encoded dict, at which point the backend changes too.
        query = json.dumps(encoded["vector"])
        params: dict[str, str] = {
            "router_id": self._router_id,
            "query": query,
            "code_hash": encoded["code_hash"],
        }
        req = _pb2().FindFunctionsRequest()
        for k, v in params.items():
            req.params[k] = v
        resp = _stub().FindFunctionsWithScores(req)
        return _ranked_function_ids(resp.scores)

    def find_trace_functions(self, chain_id: str, feature_object: dict) -> list[str]:
        """Rank eligible Trace calls by calldata, with contract lookup as a fallback."""
        _require_executor_runtime()
        selector = feature_object.get("selector")
        if selector in (None, "") or feature_object.get("type") not in (None, "", "call"):
            return []
        if not _is_prefixed_hex(selector) or len(selector) > 10:
            raise ValueError("Trace selector must be a 0x-prefixed four-byte function selector")
        if len(selector) < 10:
            return []
        selector = selector.lower()

        params = {"router_id": self._router_id, "selector": selector}
        calldata = None
        if selector in _TRACE_CALLDATA_SELECTORS:
            # Trace tables store calldata in data. Some callers supply the input alias.
            for field in ("data", "input"):
                value = feature_object.get(field)
                if (
                    isinstance(value, str)
                    and len(value) > 10
                    and value[:10].lower() == selector
                    and _is_prefixed_hex(value)
                ):
                    calldata = value.lower()
                    break
            if calldata is not None:
                request = _pb2().FindFunctionsRequest()
                request.params.update(params)
                request.params["input"] = calldata
                matches = _stub().FindFunctions(request).functions
                if matches:
                    return list(matches)

        to_addr = feature_object.get("to_addr")
        if calldata is not None and to_addr in (None, ""):
            return []
        if not _is_prefixed_hex(to_addr) or len(to_addr) != 42:
            raise ValueError("Trace to_addr must be a 0x-prefixed contract address")

        try:
            vector = self._encode_contract(chain_id, {"id": to_addr.lower()})["vector"]
        except _ContractFeaturesMissing:
            if calldata is None:
                raise
            return []
        if not vector:
            return []

        request = _pb2().FindFunctionsRequest()
        request.params.update(params)
        request.params["query"] = json.dumps(vector)
        response = _stub().FindFunctionsWithScores(request)
        return _ranked_function_ids(response.scores)

    def find_event_functions(self, chain_id: str, feature_object: dict) -> list[str]:
        """Find functions for an Event using the emitting contract and event signature."""
        _require_executor_runtime()
        selector = feature_object.get("selector")
        if selector in (None, "", "0x", "0X"):
            return []
        if not _is_prefixed_hex(selector) or len(selector) != 66:
            raise ValueError("Event selector must be a 0x-prefixed 32-byte event signature")

        contract_id = feature_object.get("contract_id")
        if not _is_prefixed_hex(contract_id) or len(contract_id) != 42:
            raise ValueError("Event contract_id must be a 0x-prefixed contract address")

        vector = self._encode_contract(chain_id, {"id": contract_id.lower()})["vector"]
        if not vector:
            return []

        req = _pb2().FindFunctionsRequest()
        req.params.update({
            "router_id": self._router_id,
            "selector": selector.lower(),
            "query": json.dumps(vector),
        })
        resp = _stub().FindFunctionsWithScores(req)
        return [s.function_id for s in resp.scores if s.score >= _MIN_SCORE]

    def _encode_contract(self, chain_id: str, contract: dict) -> dict:
        """Encode a contract record into a vector and code hash.

        Contract read path:
          1. ``code_hash``: if ``contract`` carries a plausibly valid ``code_hash``
             (a 32-char MD5 hex string, as produced by ``hash_md5().hexdigest()``), it is
             used directly and the blockdb archive query is skipped. Otherwise the hash is
             re-read from blockdb ``contract.contract.{chain_id}._archive`` (latest row by
             ``block_height``, filtered on ``original_id`` = ``contract["id"]``; the
             archive row ``id`` is a 32-byte hash, so it is keyed by ``original_id``, not
             the address);
          2. blockdb ``contract.code_features`` -> run by ``id`` = code_hash; if the row
             carries a pre-encoded ``feature_vector`` column it is returned directly (the
             whole encode is skipped); otherwise the raw ``opcode_counter`` /
             ``function_selectors`` / ``event_selectors`` are read and encoded in-process;
          3. pre-encoded ``feature_vector`` fast path (when present), else the
             chaintable/router-aligned Encoder (MinHash k=128 + L2-normalised opcode counts)
             into a 384-dimension float32-truncated vector.

        Note: "valid" is a format check only. A caller-provided code_hash that passes it is
        used as-is even if ``contract.code_features`` lacks the row (that surfaces as
        ``LookupError``, no archive fallback).

        Returns a dict ``{"vector": <list[float]>, "code_hash": <str>}``; the consumer decides
        what to send on the wire. Two "skip" cases return a signal the caller treats as a normal,
        non-erroring no-match (no functions) rather than erroring:

        - self-destructed contract: the archive row carries no usable ``code_hash`` (a 0-byte
          HASH would be rejected by blockdb), so it returns ``{"vector": [], "code_hash": None}``;
        - featureless contract: the ``code_features`` row has neither ``event_selectors`` nor
          ``function_selectors`` (after column extraction). It still has a real ``code_hash``,
          which is preserved, but there is nothing to build a selector fingerprint from, so it
          returns ``{"vector": None, "code_hash": <real hash>}``. Note this guard only fires when
          a vector would otherwise be encoded in-process -- a pre-encoded ``feature_vector``
          column or a memoised LRU hit is still honoured.

        Raises:
            LookupError: the blockdb row is missing (contract not registered, or no features).
        """
        _require_executor_runtime()

        contract_id = contract["id"]  # 0x contract address, blockdb original_id filter

        # 1) code_hash: prefer the caller-provided value when it is plausibly valid
        #    (32-char MD5 hex); only fall back to a blockdb archive query otherwise.
        code_hash = _extract_code_hash(contract)
        if not _is_valid_code_hash(code_hash):
            # contract.contract.{chain_id}._archive: latest code_hash by original_id.
            #    The archive row id is a 32-byte hash while the address lives in original_id,
            #    so filter on original_id and take the highest block_height (mirrors blockdb's
            #    L2 state-till semantics).
            archive_rows = (
                NormalTable(f"contract.contract.{chain_id}._archive")
                .filter(C.original_id == contract_id)
                .query(order_by="block_height DESC", limit=1)
            )
            contract_row = archive_rows[0] if archive_rows else None
            if contract_row is None:
                raise _ContractFeaturesMissing(
                    "contract.contract."
                    f"{chain_id}._archive has no row for original_id={contract_id}"
                )
            code_hash = _extract_code_hash(contract_row)
            if not code_hash:
                # Self-destructed contract: the archive row carries no usable code_hash.
                # Never query contract.code_features with an empty id -- blockdb rejects a
                # 0-byte HASH ("invalid HASH value length: got 0, want 32"). Signal "no
                # result" so the caller skips the request instead of failing the task.
                return {"vector": [], "code_hash": None}

        # 2) contract.code_features: id = code_hash -> opcode/selectors
        feature_row = NormalTable("contract.code_features").get(code_hash)
        if feature_row is None:
            raise _ContractFeaturesMissing(
                f"contract.code_features has no row for id={code_hash}"
            )

        # 3) Resolve the query vector: db feature_vector -> mem LRU -> in-process encode.
        #
        #    note: get_row on code_features is always read above (db-first), so the db's
        #    precomputed feature_vector is naturally available when present. Only when it
        #    is absent do we fall through to the mem LRU, and only when that misses do we
        #    encode in-process. Whatever we resolved is written back to the LRU so the
        #    next lookup for this code_hash is served from memory (no re-read, no
        #    re-encode -- the "db has no write-back" gap).
        _vec = _extract_vector_column(feature_row, "feature_vector")
        if _vec is None:
            _vec = _FEATURE_VEC_LRU.get(code_hash)  # mem cache (refreshes recency)
            if _vec is None:
                opcode_counter = _extract_dict_column(feature_row, "opcode_counter")
                function_selectors = _extract_list_column(feature_row, "function_selectors")
                event_selectors = _extract_list_column(feature_row, "event_selectors")
                if not function_selectors and not event_selectors:
                    return {"vector": None, "code_hash": code_hash}  # no selectors -> no functions
                cand = Candidate(
                    id=code_hash,
                    opcode_counter=opcode_counter,
                    function_selectors=function_selectors,
                    event_selectors=event_selectors,
                )
                _vec = _get_encoder().encode(cand)
            _FEATURE_VEC_LRU.put(code_hash, _vec)  # write back (encode result or mem hit)
        return {
            "vector": _vec,
            "code_hash": code_hash,
        }
