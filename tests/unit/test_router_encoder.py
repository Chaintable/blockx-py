"""Offline checks for the contract router's feature encoding."""

from dataclasses import replace
import struct

from blockx._encoder import Candidate, Encoder


def test_selector_merge_preserves_legacy_vector():
    candidate = Candidate(
        event_selectors=["0x" + "11" * 32, "0x" + "22" * 32],
        function_selectors=["0x095ea7b3", "0xa9059cbb"],
        opcode_counter={"0x60": 3, "0x55": 4},
    )
    assert candidate.selectors() == candidate.event_selectors + candidate.function_selectors

    repeated = replace(
        candidate,
        event_selectors=candidate.event_selectors * 3,
        function_selectors=candidate.function_selectors * 7,
    )
    encoder = Encoder(k=128, seed=42)
    vector = encoder.encode(candidate)
    legacy_vector = encoder.encode(repeated)
    assert struct.pack("<384f", *vector) == struct.pack("<384f", *legacy_vector)
