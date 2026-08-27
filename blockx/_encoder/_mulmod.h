#ifndef _BLOCKX_NATIVE_MULMOD_H
#define _BLOCKX_NATIVE_MULMOD_H

#include <stdint.h>

/*
 * (a * b) mod (2^61 - 1), bit-identical to the pure-Python `_mul_mod` in
 * blockx/_encoder/minhash.py. Both operands are < 2^61 so the 122-bit product
 * fits in a GCC/Clang __uint128_t; the remainder matches Python int semantics
 * exactly (non-negative). This is the hot primitive of the MinHash signature.
 */
static inline uint64_t mulmod64(uint64_t a, uint64_t b) {
    const uint64_t BIG_PRIME = (uint64_t)((1ULL << 61) - 1);
    return (uint64_t)(((__uint128_t)a * (__uint128_t)b) % (__uint128_t)BIG_PRIME);
}

#endif /* _BLOCKX_NATIVE_MULMOD_H */