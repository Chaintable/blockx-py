"""Candidate — a contract feature candidate (1:1 with chaintable/router/encoder.Candidate).

Holds only the fields MinHash encoding needs (id / event_selectors / function_selectors /
opcode_counter).
"""

from __future__ import annotations

from dataclasses import dataclass, field


# Matches chaintable/router/encoder/types.go:90-102: events are repeated 3 times and
# functions 7 times. MinHash is order-independent, so these two magic numbers are named
# and kept in the source; changing either requires the same change on the Go side plus a
# rerun of the parity tests.
EVENT_REPEAT: int = 3
FUNCTION_REPEAT: int = 7


@dataclass
class Candidate:
    """Feature fingerprint of a single contract.

    Attributes:
        id: stable opaque ID; serialisation must round-trip the exact same string because
            the HNSW lookup key depends on it.
        event_selectors: list of 0x-prefixed 32-byte event topic hashes, order irrelevant.
        function_selectors: list of 0x-prefixed 4-byte ABI selectors, order irrelevant.
        opcode_counter: EVM opcode (0x-prefixed lowercase hex) -> number of occurrences in
            this contract's bytecode. Unknown opcodes are silently ignored by the encoder.
    """

    id: str = ""
    event_selectors: list[str] = field(default_factory=list)
    function_selectors: list[str] = field(default_factory=list)
    opcode_counter: dict[str, int] = field(default_factory=dict)

    def selectors(self) -> list[str]:
        """Merge events + functions into the token list for the MinHash signature.

        Matches chaintable/router/encoder/types.go:90-102: events are repeated
        ``EVENT_REPEAT`` times and functions ``FUNCTION_REPEAT`` times. MinHash is
        order-independent.
        """
        out: list[str] = []
        for _ in range(EVENT_REPEAT):
            out.extend(self.event_selectors)
        for _ in range(FUNCTION_REPEAT):
            out.extend(self.function_selectors)
        return out