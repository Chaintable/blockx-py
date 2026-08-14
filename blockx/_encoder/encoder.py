"""Encoder — 合约特征向量编码器（与 chaintable/router/encoder.Encoder 1:1 对齐）。

算法：
  1. MinHash facet：合并后的 selectors（events ×3 + functions ×7）经 MinHash
     签名，长度 k。
  2. Opcode facet：固定词表计数向量，长度 len(vocab)，**仅该段**做 L2 归一化。
  3. 两段拼接为总长 k + len(vocab) 的向量，可直接灌 HNSW 索引。

为什么必须用 float32：
  Go 端 `Encode()` 的中间值全部走 float32 通路（`float32(v) * invPrime`、
  `float32(count)`、`float32(1.0/math.Sqrt(...))`）。Python 这边用 `struct`
  `<f` 模拟 round-to-nearest-even，避免 1 ULP 漂移导致跨语言向量错位。
"""

from __future__ import annotations

import math

from blockx._encoder.candidate import Candidate
from blockx._encoder.minhash import MinHash, _to_float32

# 默认 256 维 EVM opcode 词表：位置 i 对应字节值 0x%02x。所有标准 EVM opcode
# (PUSH1..PUSH32 / DUP1..DUP16 / SWAP1..SWAP16 / LOG0..LOG4) 都在单字节范围。
DEFAULT_OPCODE_VOCAB: list[str] = [f"0x{i:02x}" for i in range(256)]


class Encoder:
    """合约特征向量编码器。"""

    def __init__(
        self,
        k: int = 128,
        seed: int = 42,
        vocab: list[str] | None = None,
    ) -> None:
        """构建编码器。

        Args:
            k: 每个 facet 的 MinHash 签名长度（生产默认 128）。
            seed: PRNG 种子（生产默认 42，与 chaintable/router go/source_debug.go
                的 debugSeed 一致，保证向量可复现 / 与 Go 端对齐；生产 k/seed 由
                MySQL router_config 表配置）。
            vocab: opcode 词表；默认 `[f"0x{i:02x}" for i in range(256)]`。
                传入的词表会被内部 sort + dedupe（与 Go NewEncoderWithVocab 一致）。
        """
        if k <= 0:
            raise ValueError("Encoder: k must be > 0")

        v = list(vocab) if vocab is not None else list(DEFAULT_OPCODE_VOCAB)
        v = sorted(set(v))

        self.k: int = k
        self.seed: int = seed
        self.minhash: MinHash = MinHash(k, seed)
        self.opcode_vocab: list[str] = v
        self.opcode_index: dict[str, int] = {s: i for i, s in enumerate(v)}
        self.selectors_dim: int = k
        self.opcodes_dim: int = len(v)
        self.dim: int = k + len(v)

    def encode(self, c: Candidate) -> list[float]:
        """编码单个 Candidate，返回长度 `dim` 的 float 列表。

        返回值的每个元素都是 float32 截断后的值，与 Go `Encoder.Encode()` 的
        输出 bit-exact 相等（除了 Python 包装成 float64 容器之外）。
        """
        out: list[float] = [0.0] * self.dim

        # 1) selector facet：MinHash 签名（float32 数组）
        sig = self.minhash.sign(c.selectors())
        out[: self.selectors_dim] = sig

        # 2) opcode facet：固定词表计数向量，float32 截断（与 Go 一致）
        op_start = self.selectors_dim
        for op, count in c.opcode_counter.items():
            i = self.opcode_index.get(op)
            if i is None:
                continue
            out[op_start + i] = _to_float32(float(count))

        # 3) 仅 opcode 段做 L2 归一化；inv 用 float32 精度，避免 1 ULP 漂移
        sum_sq = 0.0
        for v in out[op_start:]:
            sum_sq += v * v
        if sum_sq > 0:
            inv = _to_float32(1.0 / math.sqrt(sum_sq))
            for i in range(op_start, self.dim):
                out[i] = _to_float32(out[i] * inv)
        return out

    def encode_all(self, cs: list[Candidate]) -> list[list[float]]:
        """批量封装。"""
        return [self.encode(c) for c in cs]