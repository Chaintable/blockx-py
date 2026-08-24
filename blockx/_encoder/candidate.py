"""Candidate — contract feature candidate (1:1 aligned with chaintable/router/encoder.Candidate).

Only holds the fields needed for MinHash encoding (id / event_selectors /
function_selectors / opcode_counter).
"""

from __future__ import annotations

from dataclasses import dataclass, field


# Matches chaintable/router/encoder/types.go:90-102: events repeated 3 times,
# functions repeated 7 times. MinHash is order-independent, so these two magic
# numbers sit named in the source; changing either requires updating the Go side
# and re-running the parity tests.
EVENT_REPEAT: int = 3
FUNCTION_REPEAT: int = 7


@dataclass
class Candidate:
    """Feature fingerprint of a single contract.

    Attributes:
        id: stable opaque ID; it must round-trip to the same string when
            serialized, since HNSW relies on it as the lookup key.
        event_selectors: list of 0x-prefixed 32-byte event topic hashes; order is
            irrelevant.
        function_selectors: list of 0x-prefixed 4-byte ABI selectors; order is
            irrelevant.
        opcode_counter: EVM opcode (0x-prefixed lowercase hex) → number of
            occurrences in the contract's bytecode. Unknown opcodes are silently
            ignored by the encoder.
    """

    id: str = ""
    event_selectors: list[str] = field(default_factory=list)
    function_selectors: list[str] = field(default_factory=list)
    opcode_counter: dict[str, int] = field(default_factory=dict)

    def selectors(self) -> list[str]:
        """Merge events + functions for the MinHash signature.

        Matches chaintable/router/encoder/types.go:90-102: events repeated
        ``EVENT_REPEAT`` times, functions repeated ``FUNCTION_REPEAT`` times.
        MinHash is order-independent.
        """
        out: list[str] = []
        for _ in range(EVENT_REPEAT):
            out.extend(self.event_selectors)
        for _ in range(FUNCTION_REPEAT):
            out.extend(self.function_selectors)
        return out