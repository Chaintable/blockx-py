import json
from types import SimpleNamespace

import pytest
from blockdb._grpc_client import blockdb as blockdb_client

from blockx import router as router_module


@pytest.mark.parametrize(("has_code_hash", "has_vector"), [(True, True), (True, False), (False, False)])
@pytest.mark.parametrize(("selector", "advertised", "fields", "expected_input"), [
    ("0xa9059cbb", False, {}, None),
    ("0xa9059cbb", False, {"data": "0xa9059cbb00000001"}, None),
    ("0xa9059cbb", True, {"data": "0xa9059cbb00000001"}, "0xa9059cbb00000001"),
    ("0xac9650d8", False, {"data": "0xac9650d81234"}, None),
    ("0xac9650d8", True, {"data": "0XAC9650D81234"}, "0XAC9650D81234"),
    ("0xac9650d8", True, {"data": "0xac9650d8"}, "0xac9650d8"),
    ("0xac9650d8", True, {"data": "0xa9059cbb1234"}, None),
    ("0xac9650d8", True, {"data": "0xac9650d8zz"}, None),
    ("0xac9650d8", True, {"input": "0xac9650d81234"}, None),
])
def test_trace_routes_with_the_contract_vector(
    monkeypatch, has_code_hash, has_vector, selector, advertised, fields, expected_input,
):
    address = "0x" + "a" * 40
    code_hash = "b" * 32 if has_code_hash else ""
    vector = [0.25] * 384
    queries = []
    rows_read = []
    api = router_module._pb2()
    monkeypatch.setattr(api, "FindFunctionsRequest", lambda: SimpleNamespace(params={}))

    def filter_rows(*_args):
        pytest.fail("contract lookup must use GetRow")

    def get_row(table_id, row_id):
        rows_read.append((table_id, row_id))
        if table_id == "contract.contract.eth":
            return {"code_hash": code_hash}
        assert (table_id, row_id) == ("contract.code_features", code_hash)
        return {"feature_vector": vector} if has_vector else {"id": code_hash}

    def find_with_scores(request):
        queries.append(dict(request.params))
        return api.FindFunctionsWithScoresResponse(scores=[
            api.FunctionScore(function_id="trace.transfer", score=0.9),
            api.FunctionScore(function_id="trace.other", score=0.7),
        ])

    stub = SimpleNamespace(
        GetRouter=lambda req: api.GetRouterResponse(
            id=req.router_id, type="trace", trace_input_selectors=[selector] if advertised else [],
        ),
        FindFunctionsWithScores=find_with_scores,
    )
    monkeypatch.setattr(blockdb_client, "filter_rows", filter_rows)
    monkeypatch.setattr(blockdb_client, "get_row", get_row)
    monkeypatch.setattr(router_module, "_FEATURE_VEC_LRU", router_module._LruCache(1))
    monkeypatch.setattr(router_module, "_in_executor_runtime", lambda: True)
    monkeypatch.setattr(router_module, "_stub", lambda: stub)

    result = router_module.Router("trace.test").find_functions("eth", {
        "to_addr": address.upper(),
        "selector": selector.upper(),
        "type": "call",
        "block_height": "ignored",
        **fields,
    })

    expected_reads = [("contract.contract.eth", address)]
    if has_code_hash:
        expected_reads.append(("contract.code_features", code_hash))
    assert rows_read == expected_reads
    assert result == (["trace.transfer"] if has_vector else [])
    expected_params = {
        "router_id": "trace.test",
        "selector": selector,
        "query": json.dumps(vector),
    }
    if expected_input is not None:
        expected_params["input"] = expected_input
    assert queries == ([expected_params] if has_vector else [])
