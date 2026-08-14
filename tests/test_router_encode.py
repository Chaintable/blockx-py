"""Router.encode 离线单测：合约地址 → 384 维特征向量（blockdb 两跳解码 + 编码管线）。

Router.encode 读路径（见 blockx/router.py）：
  1. blockdb 表 ``contract.contract.{chain}`` 按 id=合约地址 取 ``code_hash``；
  2. blockdb 表 ``contract.code_features`` 按 id=code_hash 取 ``opcode_counter`` /
     ``function_selectors`` / ``event_selectors``；
  3. 组装 ``Candidate`` → ``Encoder(k=128, seed=1)`` 编码成 384 维向量。

本测试把 ``blockdb.Table.get_row`` 用 fixture mock 掉，离线跑通整条链路；
Router 编码器与 Go 端的 bit-exact 互操作性已由 test_encoder_parity.py 覆盖，
这里只验证「blockdb 解码 → Candidate → encode」的组装正确性。
"""
from __future__ import annotations

import contextlib
import json
import unittest
from unittest import mock

import blockdb
from blockx._grpc_client.proto._generated import router_pb2

from blockx._encoder import Candidate, Encoder
from blockx.router import Router


# --- fixture：与 mock 的 blockdb 行一一对应 ---
ADDRESS = "0x1234567890abcdef1234567890abcdef12345678"
CODE_HASH = "0xabcdef1234567890"
FEATURES_ROW = {
    "opcode_counter": {"0x60": 5, "0x50": 3, "0x55": 1},
    "function_selectors": ["0x1234", "0x5678"],
    "event_selectors": ["0xabcdef"],
}

# --- 回归锁：Encoder(k=128, seed=42) 对该 fixture 编码结果的前 8 个值（Go 端
# bit-exact，改动任何 PRNG/FNV/词表/归一化逻辑都会触发此断言）。seed=42 与
# chaintable/router go/source_debug.go 的 debugSeed 一致。---
EXPECTED_FIRST8 = [
    0.014823381789028645,
    0.3730281889438629,
    0.016263067722320557,
    0.049195319414138794,
    0.7982552647590637,
    0.19818806648254395,
    0.08055134117603302,
    0.6091077327728271,
]

# encode 默认 k=128 + 256 维 opcode 词表
DIM = 128 + 256
OPCODE_START = 128


def _fake_get_row(self, row_id):
    """mock blockdb.Table.get_row：按 table name + row_id 返回 fixture 行。"""
    table = self.name
    if table == "contract.contract.eth":
        return {"code_hash": CODE_HASH} if row_id == ADDRESS else None
    if table == "contract.code_features":
        return FEATURES_ROW if row_id == CODE_HASH else None
    return None


@contextlib.contextmanager
def _patched_get_row():
    """mock blockdb 读路径 + 放行 executor runtime 检查（离线可跑）。"""
    with mock.patch.object(
        blockdb.Table, "get_row", autospec=True, side_effect=_fake_get_row
    ), mock.patch("blockx.router._require_executor_runtime"):
        yield


def _reference_vector() -> list[float]:
    """同 fixture 直接用 Encoder(k=128, seed=42) 编码的参考向量。"""
    cand = Candidate(
        id=CODE_HASH,
        opcode_counter=FEATURES_ROW["opcode_counter"],
        function_selectors=FEATURES_ROW["function_selectors"],
        event_selectors=FEATURES_ROW["event_selectors"],
    )
    return Encoder(k=128, seed=42).encode(cand)


class RouterEncodeTest(unittest.TestCase):
    def test_encode_dimension(self):
        with _patched_get_row():
            v = Router("test_router").encode("eth", ADDRESS)
        self.assertEqual(len(v), DIM)

    def test_encode_matches_reference_encoder(self):
        """Router.encode 的解码→Candidate→编码管线必须与直接用
        Encoder(k=128, seed=42).encode(Candidate(同 fixture)) 逐值一致。"""
        with _patched_get_row():
            v = Router("test_router").encode("eth", ADDRESS)
        ref = _reference_vector()
        self.assertEqual(len(v), len(ref))
        for i, (got, want) in enumerate(zip(v, ref)):
            self.assertEqual(
                got, want,
                f"vector[{i}] mismatch: Router.encode={got!r}, Encoder={want!r}",
            )

    def test_encode_first8_regression_lock(self):
        """前 8 个 selector facet 值做回归锁（改动 PRNG/FNV/归一化即触发）。"""
        with _patched_get_row():
            v = Router("test_router").encode("eth", ADDRESS)
        self.assertEqual(v[:8], EXPECTED_FIRST8)

    def test_encode_opcode_segment_l2_normalized(self):
        """opcode 段（idx 128..384）平方和 ≈ 1.0（仅该段做 L2 归一化）。"""
        with _patched_get_row():
            v = Router("test_router").encode("eth", ADDRESS)
        sum_sq = sum(x * x for x in v[OPCODE_START:])
        self.assertLess(abs(sum_sq - 1.0), 0.0002)
        # selector facet（前 128）是 MinHash 归一化后的签名，每个分量在 [0,1)
        for x in v[:OPCODE_START]:
            self.assertGreaterEqual(x, 0.0)
            self.assertLess(x, 1.0)

    def test_encode_missing_contract_row_raises(self):
        """contract.contract.{chain} 无 row（合约未注册）→ LookupError。"""
        def _no_contract_row(self, row_id):
            if self.name == "contract.contract.eth":
                return None
            return FEATURES_ROW if row_id == CODE_HASH else None

        with mock.patch.object(
            blockdb.Table, "get_row", autospec=True, side_effect=_no_contract_row
        ), mock.patch("blockx.router._require_executor_runtime"):
            with self.assertRaises(LookupError):
                Router("test_router").encode("eth", ADDRESS)

    def test_encode_missing_feature_row_raises(self):
        """contract.code_features 无 row（无特征数据）→ LookupError。"""
        def _no_feature_row(self, row_id):
            if self.name == "contract.contract.eth":
                return {"code_hash": CODE_HASH} if row_id == ADDRESS else None
            return None

        with mock.patch.object(
            blockdb.Table, "get_row", autospec=True, side_effect=_no_feature_row
        ), mock.patch("blockx.router._require_executor_runtime"):
            with self.assertRaises(LookupError):
                Router("test_router").encode("eth", ADDRESS)


class _FakeStub:
    """捕获请求、按预定 scores 回包的 fake gRPC stub。"""

    def __init__(self, scores: list[tuple[str, float]]):
        self.scores = scores
        self.calls: list = []

    def FindFunctionsWithScores(self, req):
        self.calls.append(req)
        resp = router_pb2.FindFunctionsWithScoresResponse()
        for function_id, score in self.scores:
            s = resp.scores.add()
            s.function_id = function_id
            s.score = score
        return resp


class RouterFindFunctionsTest(unittest.TestCase):
    """find_functions 底层走 FindFunctionsWithScores，但输出保持 list[str]。"""

    def test_projects_scores_to_names_and_injects_router_id(self):
        stub = _FakeStub([("func_a", 0.99), ("func_b", 0.87)])
        with mock.patch("blockx.router._require_executor_runtime"), mock.patch(
            "blockx.router._stub", return_value=stub
        ):
            names = Router("test_router").find_functions({"code_hash": "0xabc"})
        # 输出与旧版 FindFunctions 一致：只有函数名，顺序即命中序
        self.assertEqual(names, ["func_a", "func_b"])
        # 底层必须调用 FindFunctionsWithScores
        self.assertEqual(len(stub.calls), 1)
        req = stub.calls[0]
        self.assertEqual(req.params["code_hash"], "0xabc")
        # router_id 以构造时为准
        self.assertEqual(req.params["router_id"], "test_router")

    def test_accepts_vector_without_code_hash(self):
        stub = _FakeStub([("func_a", 0.5)])
        with mock.patch("blockx.router._require_executor_runtime"), mock.patch(
            "blockx.router._stub", return_value=stub
        ):
            names = Router("test_router").find_functions({"vector": "[0.1, 0.2]"})
        self.assertEqual(names, ["func_a"])
        self.assertEqual(stub.calls[0].params["vector"], "[0.1, 0.2]")

    def test_requires_at_least_one_query_key(self):
        with mock.patch("blockx.router._require_executor_runtime"):
            with self.assertRaises(ValueError):
                Router("test_router").find_functions({})

    def test_encode_vector_roundtrips_into_find_functions(self):
        """encode 出的 384 维向量 json 化后，可原样作为 find_functions 的
        vector 参数（服务端 HNSW 直接检索，无需再 encode）。"""
        with _patched_get_row():
            v = Router("test_router").encode("eth", ADDRESS)
        stub = _FakeStub([("func_a", 0.5)])
        with mock.patch("blockx.router._require_executor_runtime"), mock.patch(
            "blockx.router._stub", return_value=stub
        ):
            names = Router("test_router").find_functions({"vector": json.dumps(v)})
        self.assertEqual(names, ["func_a"])
        sent = json.loads(stub.calls[0].params["vector"])
        self.assertEqual(len(sent), DIM)
        self.assertEqual(sent, v)


if __name__ == "__main__":
    unittest.main()
