import json
from types import SimpleNamespace

import pytest
from blockdb._grpc_client import blockdb as blockdb_client

from blockx import router as router_module


ADDRESS = "0x" + "a" * 40
MULTICALL = "0xac9650d8"
TRANSFER = "0xa9059cbb"


@pytest.fixture
def trace_router(monkeypatch):
    code_hash = "b" * 32
    state = SimpleNamespace(
        vector=[0.25] * 384,
        feature_state="available",
        queries=[],
        blockdb_reads=[],
        calldata_matches=[],
    )
    api = router_module._pb2()
    monkeypatch.setattr(api, "FindFunctionsRequest", lambda: SimpleNamespace(params={}))

    def filter_rows(table_id, filters, order_by, limit, offset):
        assert table_id == "contract.contract.eth._archive"
        assert filters == f"`original_id` = '{ADDRESS}'"
        assert (order_by, limit, offset) == ("block_height DESC", 1, 0)
        state.blockdb_reads.append("archive")
        return [] if state.feature_state == "no_contract" else [{"code_hash": code_hash}]

    def get_row(table_id, row_id):
        assert (table_id, row_id) == ("contract.code_features", code_hash)
        state.blockdb_reads.append("features")
        if state.feature_state == "no_features":
            return None
        if state.feature_state == "featureless":
            return {"id": code_hash}
        return {"feature_vector": state.vector}

    def find_with_scores(request):
        state.queries.append(("scored", dict(request.params)))
        return api.FindFunctionsWithScoresResponse(scores=[
            api.FunctionScore(function_id=f"trace.{i}", score=score)
            for i, score in enumerate([.96, .94, .92, .90, .89, .79], 1)
        ])

    def find(request):
        state.queries.append(("unscored", dict(request.params)))
        return api.FindFunctionsResponse(functions=state.calldata_matches)

    stub = SimpleNamespace(
        GetRouter=lambda req: api.GetRouterResponse(id=req.router_id, type="trace"),
        FindFunctionsWithScores=find_with_scores,
        FindFunctions=find,
    )
    monkeypatch.setattr(blockdb_client, "filter_rows", filter_rows)
    monkeypatch.setattr(blockdb_client, "get_row", get_row)
    monkeypatch.setattr(router_module, "_FEATURE_VEC_LRU", router_module._LruCache(1))
    monkeypatch.setattr(router_module, "_in_executor_runtime", lambda: True)
    monkeypatch.setattr(router_module, "_stub", lambda: stub)
    state.client = router_module.Router("trace.test")
    return state


def trace_call(trace_router, selector=MULTICALL, **fields):
    trace = {
        "type": "call",
        "selector": selector.upper(),
        "to_addr": ADDRESS.upper(),
        "params": {"unused": True},
        "block_height": 123,
    }
    trace.update(fields)
    return trace_router.client.find_functions("eth", trace)


def expected_params(selector, **params):
    return {"router_id": "trace.test", "selector": selector, **params}


@pytest.mark.parametrize(("selector", "data"), [
    (MULTICALL, "0XAC9650D81234"),
    ("0x3593564c", "0x3593564c1234"),
])
def test_trace_ranks_allowlisted_calldata_before_contract_lookup(trace_router, selector, data):
    trace_router.calldata_matches = ["trace.3", "trace.2", "trace.1"]
    trace_router.feature_state = "no_features"

    assert trace_call(trace_router, selector, to_addr=None, data=data) == trace_router.calldata_matches
    assert trace_router.queries == [("unscored", expected_params(selector, input=data.lower()))]
    assert trace_router.blockdb_reads == []


@pytest.mark.parametrize(("selector", "bodies"), [
    (TRANSFER, ("00000001", "00000002")),
    ("0x18160ddd", ("",)),
])
def test_ordinary_trace_probes_calldata_and_falls_back_to_contract(trace_router, selector, bodies):
    for body in bodies:
        assert trace_call(trace_router, selector, data=selector + body) == [
            "trace.1", "trace.2", "trace.3", "trace.4",
        ]

    query = json.dumps(trace_router.vector)
    assert trace_router.queries == [
        call
        for body in bodies
        for call in (
            ("unscored", expected_params(selector, input=selector + body)),
            ("scored", expected_params(selector, query=query)),
        )
    ]


@pytest.mark.parametrize("fields", [
    {},
    {"data": TRANSFER + "1234"},
    {"data": MULTICALL + "a"},
    {"data": MULTICALL + "zz"},
    {"input": MULTICALL + "1234"},
])
def test_trace_with_no_valid_calldata_uses_contract_scores(trace_router, fields):
    assert trace_call(trace_router, **fields) == ["trace.1", "trace.2", "trace.3", "trace.4"]
    assert trace_router.queries == [
        ("scored", expected_params(MULTICALL, query=json.dumps(trace_router.vector))),
    ]


def test_calldata_miss_falls_back_to_contract_ranking(trace_router):
    calldata = MULTICALL + "1234"

    assert trace_call(trace_router, data=calldata) == ["trace.1", "trace.2", "trace.3", "trace.4"]
    assert trace_router.queries == [
        ("unscored", expected_params(MULTICALL, input=calldata)),
        ("scored", expected_params(MULTICALL, query=json.dumps(trace_router.vector))),
    ]
    assert trace_router.blockdb_reads == ["archive", "features"]


@pytest.mark.parametrize("feature_state", ["featureless", "no_contract", "no_features"])
def test_calldata_miss_without_contract_features_returns_empty(trace_router, feature_state):
    trace_router.feature_state = feature_state
    calldata = MULTICALL + "1234"

    assert trace_call(trace_router, data=calldata) == []
    assert trace_router.queries == [("unscored", expected_params(MULTICALL, input=calldata))]


def test_ordinary_trace_with_no_selectors_returns_empty(trace_router):
    trace_router.feature_state = "featureless"
    calldata = TRANSFER + "1234"

    assert trace_call(trace_router, TRANSFER, data=calldata) == []
    assert trace_router.queries == [("unscored", expected_params(TRANSFER, input=calldata))]
