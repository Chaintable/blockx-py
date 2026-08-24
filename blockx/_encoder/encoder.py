"""Encoder — contract feature vector encoder (1:1 aligned with chaintable/router/encoder.Encoder).

Algorithm:
  1. MinHash facet: the merged selectors (events ×3 + functions ×7) are MinHash
     signed down to length k.
  2. Opcode facet: a fixed-vocabulary count vector of length len(vocab), and
     **only this segment** is L2-normalized.
  3. The two segments are concatenated into a single vector of length
     k + len(vocab), ready to be fed straight into an HNSW index.

Why float32 is required:
  On the Go side every intermediate value of `Encode()` goes through the float32
  path (`float32(v) * invPrime`, `float32(count)`,
  `float32(1.0/math.Sqrt(...))`). Here we use `struct` with `<f` to emulate
  round-to-nearest-even, avoiding cross-language vector drift from a 1 ULP
  mismatch.
"""

from __future__ import annotations

import math

from blockx._encoder.candidate import Candidate
from blockx._encoder.minhash import MinHash, _to_float32

# Default 256-dimension EVM opcode vocabulary: position i maps to byte value
# 0x%02x. All standard EVM opcodes (PUSH1..PUSH32 / DUP1..DUP16 /
# SWAP1..SWAP16 / LOG0..LOG4) fall within the single-byte range.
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
                chaintable/router go/source_debug.go so vectors are reproducible
                and align with the Go side; production k/seed are configured via
                the MySQL router_config table).
            vocab: opcode vocabulary; defaults to
                `[f"0x{i:02x}" for i in range(256)]`. The supplied vocabulary is
                internally sorted and de-duplicated (same as Go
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
        """Encode a single Candidate, returning a float list of length `dim`.

        Every element of the result is float32-truncated and bit-exact equal to
        the output of Go `Encoder.Encode()` (apart from Python wrapping values
        in a float64 container).

        Strict validation (1:1 with ``validate`` in
        chaintable/router/encoder.go:150): when selectors (at least one of
        events/functions) or the opcode counter are missing it raises
        ``ValueError`` instead of silently producing a zero vector — an empty
        fingerprint lacking features would only pollute the HNSW index/query
        results.
        """
        self._validate(c)
        out: list[float] = [0.0] * self.dim

        # 1) selector facet: MinHash signature (float32 array)
        sig = self.minhash.sign(c.selectors())
        out[: self.selectors_dim] = sig

        # 2) opcode facet: fixed-vocabulary count vector, float32-truncated (matches Go)
        op_start = self.selectors_dim
        for op, count in c.opcode_counter.items():
            i = self.opcode_index.get(op)
            if i is None:
                continue
            out[op_start + i] = _to_float32(float(count))

        # 3) only the opcode segment is L2-normalized. To stay bit-exact with Go
        #    (encoder/encoder.go:122 - sumSq is a float32 accumulator where each
        #    `sumSq += v*v` rounds the running sum to float32 while v*v is computed
        #    at full precision, it must NOT be pre-rounded), round only the += to
        #    float32 — not the v*v product.
        sum_sq = 0.0
        for v in out[op_start:]:
            sum_sq = _to_float32(sum_sq + v * v)  # float32 running-accumulator
        if sum_sq > 0:
            inv = _to_float32(1.0 / math.sqrt(sum_sq))
            for i in range(op_start, self.dim):
                out[i] = _to_float32(out[i] * inv)
        return out

    def encode_all(self, cs: list[Candidate]) -> list[list[float]]:
        """Batch wrapper. Raises if validation of any candidate fails."""
        return [self.encode(c) for c in cs]

    @staticmethod
    def _validate(c: Candidate) -> None:
        """Validate that a candidate has a complete, encodable fingerprint (1:1 with Go's validate).

        Both selectors (at least one of events/functions) and the opcode counter
        must be non-empty to be valid; a missing one is treated as invalid
        features. Matches chaintable/router/encoder.go:150.
        """
        if c is None:
            raise ValueError("encoder: nil candidate")
        if not c.event_selectors and not c.function_selectors:
            raise ValueError(
                "encoder: candidate %r: missing selectors "
                "(event_selectors=%d function_selectors=%d)"
                % (c.id, len(c.event_selectors), len(c.function_selectors))
            )
        if not c.opcode_counter:
            raise ValueError("encoder: candidate %r: missing opcode counter" % c.id)
