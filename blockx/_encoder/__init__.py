"""blockx._encoder — the same MinHash + opcode encoder used by chaintable/router.

A pure-Python implementation with **no runtime dependencies** (it only imports
the stdlib's struct/math). No heavy deps such as PyTorch / numpy / sklearn.

Downstream public API:
  - Encoder: the main encoder class
  - Candidate: the contract feature fingerprint dataclass
  - DEFAULT_OPCODE_VOCAB: the default 256-dimension EVM opcode vocabulary
"""

from blockx._encoder.candidate import Candidate
from blockx._encoder.encoder import DEFAULT_OPCODE_VOCAB, Encoder
from blockx._encoder.minhash import (
    BIG_PRIME,
    GoCompatRand,
    MinHash,
    _to_float32,
    fnv1a_64,
)

__all__ = [
    "BIG_PRIME",
    "Candidate",
    "DEFAULT_OPCODE_VOCAB",
    "Encoder",
    "GoCompatRand",
    "MinHash",
    "_to_float32",
    "fnv1a_64",
]