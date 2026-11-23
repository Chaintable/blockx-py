"""Candidate — a contract feature candidate (1:1 with chaintable/router/encoder.Candidate).

Holds only the fields MinHash encoding needs (id / event_selectors / function_selectors /
opcode_counter).
"""

from __future__ import annotations

from dataclasses import dataclass, field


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
        """Return event and function selectors for MinHash signing.

        Repeating a selector cannot change the minimum hash in any dimension.
        """
        return [*self.event_selectors, *self.function_selectors]
