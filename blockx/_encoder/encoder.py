"""Encoder — contract feature vector encoder (1:1 with chaintable/router/encoder.Encoder).

Algorithm:
  1. MinHash facet: the merged selectors (events x3 + functions x7) are turned into a
     MinHash signature of length k.
  2. Opcode facet: a fixed-vocabulary count vector of length len(vocab); **only this part**
     is L2-normalised.
  3. The two parts are concatenated into a vector of length k + len(vocab), ready to be fed
     into an HNSW index.

Why float32 is mandatory:
  Every intermediate value in the Go `Encode()` goes through float32 (`float32(v) * invPrime`,
  `float32(count)`, `float32(1.0/math.Sqrt(...))`). Here we use `struct` `<f` to emulate
  round-to-nearest-even, so a 1 ULP drift cannot misalign vectors across languages.
"""

from __future__ import annotations

import math

from blockx._encoder.candidate import Candidate
from blockx._encoder.minhash import MinHash, _to_float32

# Default 256-dimension EVM opcode vocabulary: position i maps to byte value 0x%02x. Every
# standard EVM opcode (PUSH1..PUSH32 / DUP1..DUP16 / SWAP1..SWAP16 / LOG0..LOG4) fits in
# a single byte.
DEFAULT_OPCODE_VOCAB: list[str] = [f"0x{i:02x}" for i in range(256)]


class Encoder:
    """Contract feature vector encoder."""

    def __init__(
        self,
        k: int = 128,
        seed: int = 42,
        vocab: list[str] | None = None,
    ) -> None:
        """Build an encoder.

        Args:
            k: MinHash signature length per facet (128 in production).
            seed: PRNG seed (42 in production, matching debugSeed in
                chaintable/router go/source_debug.go, which keeps vectors reproducible and
                aligned with the Go side; in production k/seed come from the MySQL
                router_config table).
            vocab: opcode vocabulary; defaults to `[f"0x{i:02x}" for i in range(256)]`.
                A supplied vocabulary is sorted and de-duplicated internally (same as the Go
                NewEncoderWithVocab).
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
        """Encode a single Candidate and return a list of floats of length `dim`.

        Every element of the result is a float32-truncated value, bit-exact with the output
        of the Go `Encoder.Encode()` (apart from Python wrapping them in float64 containers).
        """
        out: list[float] = [0.0] * self.dim

        # 1) selector facet: the MinHash signature (float32 values)
        sig = self.minhash.sign(c.selectors())
        out[: self.selectors_dim] = sig

        # 2) opcode facet: fixed-vocabulary count vector, float32-truncated (same as Go)
        op_start = self.selectors_dim
        for op, count in c.opcode_counter.items():
            i = self.opcode_index.get(op)
            if i is None:
                continue
            out[op_start + i] = _to_float32(float(count))

        # 3) L2-normalise the opcode part only; inv uses float32 precision to avoid 1 ULP drift
        sum_sq = 0.0
        for v in out[op_start:]:
            sum_sq += v * v
        if sum_sq > 0:
            inv = _to_float32(1.0 / math.sqrt(sum_sq))
            for i in range(op_start, self.dim):
                out[i] = _to_float32(out[i] * inv)
        return out

    def encode_all(self, cs: list[Candidate]) -> list[list[float]]:
        """Batch wrapper."""
        return [self.encode(c) for c in cs]