import json
from types import SimpleNamespace

import pytest
from blockdb._grpc_client import blockdb as blockdb_client

from blockx import router as router_module


@pytest.mark.parametrize("has_vector", [True, False])
@pytest.mark.parametrize("calldata_fields, expected_input", [
    ({}, None),
    ({"data": "0xac9650d81234", "input": "0xac9650d85678"}, "0xac9650d81234"),
    ({"data": "", "input": "0xac9650d85678"}, "0xac9650d85678"),
])
def test_trace_routes_with_the_contract_vector(
    monkeypatch, has_vector, calldata_fields, expected_input,
):
    address = "0x" + "a" * 40
    code_hash = "b" * 32
    selector = "0xac9650d8"
    vector = [0.25] * 384
    queries = []
    api = router_module._pb2()
    monkeypatch.setattr(api, "FindFunctionsRequest", lambda: SimpleNamespace(params={}))

    def filter_rows(table_id, filters, order_by, limit, offset):
        assert table_id == "contract.contract.eth._archive"
        assert filters == f"`original_id` = '{address}'"
        assert (order_by, limit, offset) == ("block_height DESC", 1, 0)
        return [{"code_hash": code_hash}]

    def get_row(table_id, row_id):
        assert (table_id, row_id) == ("contract.code_features", code_hash)
        return {"feature_vector": vector} if has_vector else {"id": code_hash}

    def find_with_scores(request):
        queries.append(("scored", dict(request.params)))
        return api.FindFunctionsWithScoresResponse(scores=[
            api.FunctionScore(function_id="trace.transfer", score=0.9),
            api.FunctionScore(function_id="trace.other", score=0.7),
        ])

    def find(request):
        queries.append(("unscored", dict(request.params)))
        return api.FindFunctionsResponse(functions=["trace.other", "trace.transfer"])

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

    result = router_module.Router("trace.test").find_functions("eth", {
        "to_addr": address.upper(),
        "selector": selector.upper(),
        "type": "call",
        "block_height": "ignored",
        **calldata_fields,
    })

    if not has_vector:
        assert result == []
        assert queries == []
        return

    expected_params = {
        "router_id": "trace.test",
        "selector": selector,
        "query": json.dumps(vector),
    }
    if expected_input:
        assert result == ["trace.other", "trace.transfer"]
        expected_params.update(input=expected_input, min_contract_score="0.8")
        assert queries == [("unscored", expected_params)]
    else:
        assert result == ["trace.transfer"]
        assert queries == [("scored", expected_params)]
