"""blockx._encoder — 与 chaintable/router 同款 MinHash + opcode 编码器。

纯 Python 实现，**无任何运行时依赖**（只 import 标准库 struct/math）。
不引入 PyTorch / numpy / sklearn 之类的重型依赖。

下游公开 API：
  - Encoder：主编码器类
  - Candidate：合约特征指纹 dataclass
  - DEFAULT_OPCODE_VOCAB：默认 256 维 EVM opcode 词表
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