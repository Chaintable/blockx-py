from types import SimpleNamespace

import pytest

from blockx import router as router_module


@pytest.fixture(params=["contract", "trace"])
def lookup(request, monkeypatch):
    kind = request.param
    api = router_module._pb2()
    address = "0x" + "a" * 40
    feature = {"id": address} if kind == "contract" else {"to_addr": address, "selector": "0xa9059cbb"}
    response = api.FindFunctionsWithScoresResponse()
    stub = SimpleNamespace(
        GetRouter=lambda _: api.GetRouterResponse(type=kind),
        FindFunctionsWithScores=lambda _: response,
    )
    monkeypatch.setattr(router_module, "_stub", lambda: stub)
    monkeypatch.setattr(router_module, "_in_executor_runtime", lambda: True)
    router = router_module.Router("ranking.test")
    monkeypatch.setattr(router, "_encode_contract", lambda *_: {"vector": [1.0], "code_hash": "a" * 32})

    def run(scores, **options):
        for rank, score in enumerate(scores, 1):
            response.scores.add(function_id=str(rank), score=score)
        return router.find_functions("eth", feature, **options)

    return run


@pytest.mark.parametrize("scores, options, count", [
    ([], {}, 0),
    ([.9, .8, .79], {}, 2),
    ([1, .98, .92, .89], {}, 3),
    # .90 is at the inclusive boundary. .89 is close to fourth, but too far from third.
    ([1, .98, .92, .90, .89], {}, 4),
    ([1, .98, .92, .91, .90, .89], {}, 5),
    ([1, .92, .81, .799], {}, 3),
    ([1, .98, .95, .95, .94999994], {"score_gap": 0}, 4),
    ([1, .98, .92, .88], {"score_gap": .05}, 4),
    ([.9] * 12, {}, 10),
])
def test_ranked_matches(lookup, scores, options, count):
    assert lookup(scores, **options) == [str(i) for i in range(1, count + 1)]


@pytest.mark.parametrize("score_gap", [-0.1, 1.1, float("nan")])
def test_invalid_gap(lookup, score_gap):
    with pytest.raises(ValueError, match="score_gap"):
        lookup([], score_gap=score_gap)
