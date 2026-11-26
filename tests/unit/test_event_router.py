import json
from types import SimpleNamespace

import pytest

from blockx import router as router_module


ADDRESS = "0x" + "a" * 40
SELECTOR = "0x" + "ab" * 32


def test_event_routes_with_full_signature_and_filters_scores(monkeypatch):
    api = router_module._pb2()
    vector = [0.25] * 384
    calls = []

    def encode(_, chain_id, contract):
        assert (chain_id, contract) == ("eth", {"id": ADDRESS})
        return {"vector": vector}

    def find_with_scores(request):
        calls.append(dict(request.params))
        return api.FindFunctionsWithScoresResponse(scores=[
            api.FunctionScore(function_id="events.transfer", score=0.9),
            api.FunctionScore(function_id="events.below_cutoff", score=0.79),
        ])

    stub = SimpleNamespace(
        GetRouter=lambda req: api.GetRouterResponse(id=req.router_id, type="event"),
        FindFunctionsWithScores=find_with_scores,
    )
    monkeypatch.setattr(router_module, "_stub", lambda: stub)
    monkeypatch.setattr(router_module, "_in_executor_runtime", lambda: True)
    monkeypatch.setattr(router_module.Router, "_encode_contract", encode)
    router = router_module.Router("events.router")

    result = router.find_functions("eth", {
        "contract_id": ADDRESS.upper(),
        "selector": SELECTOR.upper(),
        "topics": ["0x" + "ff" * 32],
    })

    assert result == ["events.transfer"]
    assert calls == [{"router_id": "events.router", "selector": SELECTOR, "query": json.dumps(vector)}]


@pytest.mark.parametrize("event", [{}, {"selector": None}, {"selector": ""}, {"selector": "0x"}])
def test_event_without_signature_returns_empty_without_encoding(monkeypatch, event):
    monkeypatch.setattr(router_module, "_in_executor_runtime", lambda: True)
    router = object.__new__(router_module.Router)
    assert router.find_event_functions("eth", {**event, "topics": [SELECTOR]}) == []


@pytest.mark.parametrize("selector", ["0xa9059cbb", "ab" * 32, "0x" + "zz" * 32, 1])
def test_event_rejects_invalid_signature(monkeypatch, selector):
    monkeypatch.setattr(router_module, "_in_executor_runtime", lambda: True)
    router = object.__new__(router_module.Router)
    with pytest.raises(ValueError, match="32-byte event signature"):
        router.find_event_functions("eth", {"contract_id": ADDRESS, "selector": selector})


def test_event_uses_the_emitting_contract_field(monkeypatch):
    monkeypatch.setattr(router_module, "_in_executor_runtime", lambda: True)
    router = object.__new__(router_module.Router)
    with pytest.raises(ValueError, match="Event contract_id"):
        router.find_event_functions("eth", {"to_addr": ADDRESS, "selector": SELECTOR})
