"""blockx._encoder — the same MinHash + opcode encoder used by chaintable/router.

Currently pure Python -- only the stdlib struct/math are imported. numpy is a declared SDK
dependency and may be used here for the vector math; heavyweight deps such as PyTorch / sklearn
still are not pulled in.

Public API for downstream users:
  - Encoder: the main encoder class
  - Candidate: contract feature fingerprint dataclass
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