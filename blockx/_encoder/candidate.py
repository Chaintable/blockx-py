"""Candidate — 合约特征候选（与 chaintable/router/encoder.Candidate 1:1 对齐）。

只放 MinHash 编码需要的字段（id / event_selectors / function_selectors /
opcode_counter）。
"""

from __future__ import annotations

from dataclasses import dataclass, field


# 与 chaintable/router/encoder/types.go:90-102 一致：events 重复 3 遍、functions
# 重复 7 遍。MinHash 顺序无关，所以这两个 magic number 命名后悬在源里，
# 改任一都必须同步改 Go 端 + 重跑 parity 测试。
EVENT_REPEAT: int = 3
FUNCTION_REPEAT: int = 7


@dataclass
class Candidate:
    """单合约的特征指纹。

    Attributes:
        id: 稳定 opaque ID；序列化时必须 round-trip 同一字符串，HNSW 的查找键
            依赖它。
        event_selectors: 0x-prefixed 32-byte event topic hash 列表，顺序不重要。
        function_selectors: 0x-prefixed 4-byte ABI selector 列表，顺序不重要。
        opcode_counter: EVM opcode（0x-prefixed 小写 hex）→ 在该合约 bytecode 中
            出现次数。未知 opcode 会被 encoder 静默忽略。
    """

    id: str = ""
    event_selectors: list[str] = field(default_factory=list)
    function_selectors: list[str] = field(default_factory=list)
    opcode_counter: dict[str, int] = field(default_factory=dict)

    def selectors(self) -> list[str]:
        """合并 events + functions 给 MinHash 签名。

        与 chaintable/router/encoder/types.go:90-102 一致：事件重复
        ``EVENT_REPEAT`` 遍、函数重复 ``FUNCTION_REPEAT`` 遍。MinHash 顺序无关。
        """
        out: list[str] = []
        for _ in range(EVENT_REPEAT):
            out.extend(self.event_selectors)
        for _ in range(FUNCTION_REPEAT):
            out.extend(self.function_selectors)
        return out