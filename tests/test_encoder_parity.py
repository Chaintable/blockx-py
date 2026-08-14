"""MinHash + Encoder bit-exact parity tests with chaintable/router (Go 端).

所有 hardcoded 值都来自 Go 1.26.4 的一次性 ground-truth 程序：

    cd chaintable/router && cat > cmd/groundtruth_main.go <<'EOF'
    //go:build groundtruth
    package main
    import (
        "fmt"; "math"; "math/rand"
        "github.com/chaintable/router/encoder"
        "github.com/chaintable/router/minhash"
    )
    func main() {
        r := rand.New(rand.NewSource(1))
        for i := 0; i < 5; i++ {
            fmt.Printf("%d\n", r.Int63())
        }
        mh := minhash.NewMinHash(16, 99)
        // ...
    }
    EOF
    go run -tags=groundtruth ./cmd/groundtruth_main.go

bit pattern 直接打 float32 的 uint32 表示，方便和 Python struct.pack('<f', ...) 对齐。

PRNG 算法细节：
  - Go 的 `math/rand.NewSource(seed)` 内部用 Lagged Fibonacci Generator (LFG)
    （rngLen=607, rngTap=273），并以 Park-Miller LCG（A=48271, Q=44488, R=3399）
    + rngCooked[607] 表初始化；
  - Go 的 MinHash 在循环里交错调用 a[i] / b[i]（不是先全 a 后全 b）；
  - 签名归一化：`float32(v) * (float32(1) / float32(2^61-1))`。
"""
from __future__ import annotations

import math
import struct
import unittest

from blockx._encoder import (
    BIG_PRIME,
    Candidate,
    Encoder,
    GoCompatRand,
    MinHash,
    fnv1a_64,
    _to_float32,
)


# --- Ground-truth：math/rand.NewSource(1).Int63() 前 5 个值（Go 1.26.4 实测）---
GO_LFG_SEED1_FIRST5 = [
    5577006791947779410,
    8674665223082153551,
    6129484611666145821,
    4037200794235010051,
    3916589616287113937,
]

# --- Ground-truth：FNV-1a 64-bit 标准向量（与 Go hash/fnv 一致）---
FNV1A_EMPTY = 0xCBF29CE484222325
FNV1A_A = 0xAF63DC4C8601EC8C
FNV1A_FOOBAR = 0x85944171F73967E8

# --- Ground-truth：MinHash k=16, seed=99 的 (a, b) 系数（int63 交错消费）---
MH_K16_S99_A = [
    125231390510345591, 1584836346805082645, 1849100545497636891,
    628714103606636363, 1485203512935528753, 841947414823965145,
    1836317849238457373, 785295407437822083, 1112668129731201651,
    1315861546307979487, 1822468946744552235, 1383277396979519797,
    457702734102124009, 932668934201137439, 1596769197594055375,
    1448923407981243521,
]
MH_K16_S99_B = [
    1252693523176515355, 1186175731040111316, 1902556554234847031,
    1297391220305198219, 947343654871041209, 79876466084125000,
    1773505578038892518, 1240500817510611881, 628160781279283708,
    637072299495207830, 1167840724935581795, 435559745919391697,
    253234627035387168, 2113371373800894654, 1877237615658552543,
    2104208540387340597,
]

# --- Ground-truth：candidate {events:["0xabc"], funcs:["0x1234"]} 的 MinHash 签名
# （k=16, seed=99，float32 bit pattern，与 Go encoder.go:Sign 一致）---
MH_K16_S99_SIGN_BITS = [
    1050750566, 1045954115, 1053262412, 1051449700, 1055431353,
    1044187611, 1056432101, 1057477359, 1053645137, 1000526420,
    1050007832, 1023811400, 1055857034, 1047389760, 1052836629,
    1035444753,
]

# --- Ground-truth：Encoder(k=16, seed=99, opcode "0x60":5,"0x50":3,"0x55":1) 的
# 非零 opcode 位置 + bit pattern（与 Go encoder.go:Encode 完全一致）---
# 全向量长度 16 + 256 = 272；index = 16 + opcode_byte_value
ENCODER_K16_S99_OPS_BITS = {
    96: 1057083601,   # op 0x50（原始值 3，归一化后）
    101: 1043142252,  # op 0x55（原始值 1）
    112: 1062755335,  # op 0x60（原始值 5）
}


def _f32_bits(x: float) -> int:
    return struct.unpack("<I", struct.pack("<f", x))[0]


class FNV1a64ParityTest(unittest.TestCase):
    def test_known_vectors(self):
        """FNV-1a 64-bit 对标准输入的结果必须与 Go `hash/fnv.New64a()` 一致。"""
        self.assertEqual(fnv1a_64(""), FNV1A_EMPTY)
        self.assertEqual(fnv1a_64("a"), FNV1A_A)
        self.assertEqual(fnv1a_64("foobar"), FNV1A_FOOBAR)

    def test_python_int_preserves_all_bits(self):
        """返回值是 Python int，可以是负数（最高位置 1）但不应被截断。"""
        h = fnv1a_64("")
        self.assertEqual(h, FNV1A_EMPTY)
        self.assertGreaterEqual(h, 0)


class GoCompatRandParityTest(unittest.TestCase):
    def test_lfg_seed1(self):
        """Go `math/rand.NewSource(1).Int63()` 前 5 个值。

        PRNG 复刻的 ground-truth 测试。如果 Python 这边输出与 Go 不一致，说明
        Park-Miller 初始化或 rngCooked 表错位了——所有 MinHash (a, b) 都会跟着错。
        """
        r = GoCompatRand(1)
        got = [r.int63() for _ in range(5)]
        self.assertEqual(got, GO_LFG_SEED1_FIRST5)

    def test_lfg_seed99_distinct_from_seed1(self):
        """不同 seed 必须产生不同序列（最基本的正确性）。"""
        r1 = GoCompatRand(1)
        r99 = GoCompatRand(99)
        seq1 = [r1.int63() for _ in range(8)]
        seq99 = [r99.int63() for _ in range(8)]
        self.assertNotEqual(seq1, seq99)

    def test_int63_in_range(self):
        """Int63 必须返回 [0, 2^63) 内的值（最高位始终为 0）。"""
        r = GoCompatRand(42)
        for _ in range(100):
            v = r.int63()
            self.assertGreaterEqual(v, 0)
            self.assertLess(v, 1 << 63)


class MinHashParityTest(unittest.TestCase):
    def test_ab_k16_seed99(self):
        """MinHash k=16, seed=99 的 (a, b) 系数必须与 Go 端一致。

        Go 在 `for i := range a` 循环里交错调用 int63()：a[0], b[0], a[1], b[1], ...
        Python 必须以同样的顺序消费 int63()，否则所有 (a, b) 错位 → 签名错位。
        """
        mh = MinHash(16, 99)
        self.assertEqual(mh.a, MH_K16_S99_A)
        self.assertEqual(mh.b, MH_K16_S99_B)

    def test_a_always_odd(self):
        """Go `a[i] = (... % bigPrime) | 1` 保证 a[i] 为奇数；这保证了 hash
        函数族在素数域上是一个 permutation family。"""
        mh = MinHash(128, 1)
        for v in mh.a:
            self.assertEqual(v & 1, 1, f"a value {v} is not odd")
            self.assertGreater(v, 0)

    def test_sign_deterministic(self):
        """相同 (k, seed, tokens) 两次调用必须产出 bit-exact 相同的结果。"""
        mh = MinHash(64, 7)
        tokens = ["a", "b", "c", "0x60", "0x61"]
        s1 = mh.sign(tokens)
        s2 = mh.sign(tokens)
        self.assertEqual(s1, s2)
        for v in s1:
            self.assertGreaterEqual(v, 0.0)
            self.assertLess(v, 1.0)

    def test_sign_empty_tokens_near_one(self):
        """空 token 集时 min_vals 保持 bigPrime，归一化后接近 1.0（每个分量是）。"""
        mh = MinHash(16, 1)
        sig = mh.sign([])
        for v in sig:
            self.assertGreater(v, 0.99, f"expected ~1.0 for empty tokens, got {v}")

    def test_sign_k16_seed99_bit_exact(self):
        """**核心**：MinHash 签名必须与 Go 端 float32 bit pattern 一致。

        tokens = events ×3 + functions ×7 = ["0xabc"]*3 + ["0x1234"]*7。
        """
        mh = MinHash(16, 99)
        tokens = ["0xabc"] * 3 + ["0x1234"] * 7
        sig = mh.sign(tokens)
        bits = [_f32_bits(v) for v in sig]
        self.assertEqual(bits, MH_K16_S99_SIGN_BITS)


class CandidateParityTest(unittest.TestCase):
    def test_selectors_order(self):
        """Selectors() 顺序必须与 Go Candidate 一致：events ×3 + functions ×7。"""
        c = Candidate(
            event_selectors=["E1", "E2"],
            function_selectors=["F1", "F2", "F3"],
        )
        sel = c.selectors()
        # events: 2 × 3 = 6; functions: 3 × 7 = 21; total 27
        self.assertEqual(len(sel), 27)
        # 前 6 个应是 E1, E2 重复 3 遍
        for i in range(3):
            self.assertEqual(sel[i * 2], "E1")
            self.assertEqual(sel[i * 2 + 1], "E2")
        # 后 21 个应是 F1, F2, F3 重复 7 遍
        for i in range(7):
            base = 6 + i * 3
            self.assertEqual(sel[base], "F1")
            self.assertEqual(sel[base + 1], "F2")
            self.assertEqual(sel[base + 2], "F3")

    def test_selectors_empty(self):
        c = Candidate()
        self.assertEqual(c.selectors(), [])


class EncoderParityTest(unittest.TestCase):
    def test_dimensions(self):
        """Encoder 维度必须 = k + len(vocab)；与 Go NewEncoderWithVocab 一致。"""
        enc = Encoder(64, 1)
        self.assertEqual(enc.k, 64)
        self.assertEqual(enc.selectors_dim, 64)
        self.assertEqual(enc.opcodes_dim, 256)
        self.assertEqual(enc.dim, 320)

    def test_vocab_sorted_deduped(self):
        """传入 vocab 必须被内部 sort + dedupe（与 Go NewEncoderWithVocab 一致）。"""
        enc = Encoder(16, 1, vocab=["0xff", "0x00", "0x10", "0x00"])
        self.assertEqual(enc.opcode_vocab, ["0x00", "0x10", "0xff"])
        self.assertEqual(enc.opcodes_dim, 3)
        self.assertEqual(enc.dim, 16 + 3)
        # op 在 vocab 中必须有索引
        self.assertEqual(enc.opcode_index["0x10"], 1)

    def test_encode_deterministic(self):
        """相同 Candidate 两次 encode 必须 bit-exact 一致。"""
        enc = Encoder(16, 99)
        c = Candidate(
            id="1",
            event_selectors=["0xabc"],
            function_selectors=["0x1234"],
            opcode_counter={"0x60": 5},
        )
        v1 = enc.encode(c)
        v2 = enc.encode(c)
        self.assertEqual(v1, v2)

    def test_opcodes_l2_normalized(self):
        """opcode 段的 sum-of-of-squares 必须 ≈ 1.0（与 Go float32 精度对齐）。"""
        enc = Encoder(16, 1)
        c = Candidate(id="1", opcode_counter={"0x60": 3, "0x50": 4})
        vec = enc.encode(c)
        sel_dim = enc.selectors_dim
        sum_sq = sum(v * v for v in vec[sel_dim:])
        # 与 Go TestEncoderEncodeOpcodesL2Normalized 同款容忍度
        self.assertGreater(sum_sq, 0)
        self.assertLess(abs(sum_sq - 1.0), 0.0002)

    def test_opcode_segment_zero_when_empty(self):
        """opcode 段全 0 → sum_sq == 0 → 不归一化（保持全 0）。"""
        enc = Encoder(16, 1)
        c = Candidate(id="1")  # 无 opcodes
        vec = enc.encode(c)
        for v in vec[enc.selectors_dim:]:
            self.assertEqual(v, 0.0)

    def test_unknown_opcode_ignored(self):
        """vocab 外的 opcode 必须被静默忽略（与 Go Encode 行为一致）。"""
        enc = Encoder(16, 1)
        c = Candidate(id="1", opcode_counter={"0x60": 5, "0xZZ": 999})
        vec = enc.encode(c)
        op_start = enc.selectors_dim
        # 0x60 必有值；其它位置应该全是 0
        self.assertGreater(vec[op_start + 0x60], 0)
        # 所有非 0x60 位置
        all_zero_except = all(
            vec[op_start + i] == 0.0 for i in range(256) if i != 0x60
        )
        self.assertTrue(all_zero_except)

    def test_encode_reference_bit_exact(self):
        """**核心**：Encoder 输出必须与 Go 端 float32 bit pattern 一致。

        全向量长度 = k + vocab_len = 16 + 256 = 272。selDim=16 的 MinHash 段必须
        与 test_sign_k16_seed99_bit_exact 一致；opDim=256 的 opcode 段中只有
        0x50/0x55/0x60 三个位置非零，且按 L2 归一化后与 Go bit-exact 相等。
        """
        enc = Encoder(16, 99)
        c = Candidate(
            id="test",
            event_selectors=["0xabc"],
            function_selectors=["0x1234"],
            opcode_counter={"0x60": 5, "0x50": 3, "0x55": 1},
        )
        vec = enc.encode(c)

        # 维度
        self.assertEqual(len(vec), 272)
        self.assertEqual(enc.selectors_dim, 16)

        # MinHash 段（[0..15]）：bit-exact 一致
        for i in range(16):
            self.assertEqual(
                _f32_bits(vec[i]),
                MH_K16_S99_SIGN_BITS[i],
                f"MinHash facet mismatch at [{i}]: "
                f"got {vec[i]!r}, expected bits={MH_K16_S99_SIGN_BITS[i]}",
            )

        # Opcode 段（[16..271]）：只有 0x50/0x55/0x60 非零
        op_start = 16
        for i in range(256):
            idx = op_start + i
            if idx in ENCODER_K16_S99_OPS_BITS:
                expected_bits = ENCODER_K16_S99_OPS_BITS[idx]
                got_bits = _f32_bits(vec[idx])
                self.assertEqual(
                    got_bits,
                    expected_bits,
                    f"opcode 0x{i:02x} at vec[{idx}] mismatch: "
                    f"got {vec[idx]!r} bits={got_bits}, expected bits={expected_bits}",
                )
            else:
                self.assertEqual(
                    vec[idx], 0.0,
                    f"unexpected non-zero at vec[{idx}] = {vec[idx]} (op=0x{i:02x})",
                )

    def test_encode_all(self):
        enc = Encoder(16, 1)
        cs = [
            Candidate(id="1", event_selectors=["E1"]),
            Candidate(id="2", function_selectors=["F1"]),
        ]
        vecs = enc.encode_all(cs)
        self.assertEqual(len(vecs), 2)
        self.assertEqual(len(vecs[0]), enc.dim)
        self.assertEqual(len(vecs[1]), enc.dim)


class Float32TruncateTest(unittest.TestCase):
    """_to_float32 截断的精确性。"""

    def test_zero_in_zero_out(self):
        self.assertEqual(_to_float32(0.0), 0.0)

    def test_one_in_one_out(self):
        self.assertEqual(_to_float32(1.0), 1.0)

    def test_small_value_truncates(self):
        # 1/(2^61) 在 float32 里精确（=2^-61）
        v = 1.0 / BIG_PRIME
        out = _to_float32(v)
        # 必须等于 2^-61（精确 float32）
        self.assertEqual(out, 2 ** -61)

    def test_round_to_nearest_even(self):
        # Python `struct <f` 走 round-half-to-even，与 Go float32 cast 一致
        # 0.1 + 0.2 = 0.30000000000000004（float64），在 float32 中最近的是
        # 0.30000001192092896（float32 0.3 的实际位模式）。验证我们对同一个值
        # 的两次截断结果一致即可，不必和 Python float64 字面量相等。
        once = _to_float32(0.30000000000000004)
        twice = _to_float32(once)
        self.assertEqual(once, twice)
        # 也和通过 float32 字面量构造的位模式一致
        self.assertEqual(_f32_bits(once), _f32_bits(float("0.3")))


if __name__ == "__main__":
    unittest.main()