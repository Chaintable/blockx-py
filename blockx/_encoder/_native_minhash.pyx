# cython: language_level=3, boundscheck=False, wraparound=False, cdivision=True
"""Native MinHash.sign kernel — bit-exact with the pure-Python go.

The pure-Python `MinHash.sign` is ~99% of Encoder.encode's cost (O(tokens * k)
Python-arbitrary-precision multiply-mod). This module reimplements exactly the
same integer + float32 arithmetic in Cython so `(a*b) % (2^61-1)` runs on native
uint64 instead of CPython big ints.

.~*~ BIT-EXACTNESS CONTRACT ~*~.
Every output float must be bit-identical to the Python path:
  * fnv1a_64      => FNV-1a 64-bit (same as Go hash/fnv), overflow wraps uint64.
  * mulmod64      => (a*b) % (2^61-1) with Python-int semantics (non-negative).
  * normalize     => float32(v) then float32(v_f32 * inv_prime), where each cast
                     is round-to-nearest-even -- identical to struct "<f".
Holding the GIL here is fine: the tokens are few (~35-170) and hashing is cheap;
the win is entirely in the k=128 native multiply-mod loop.
"""

from libc.stdint cimport uint64_t, uint8_t, intptr_t
from libc.stdlib cimport malloc, free
from cpython.bytes cimport PyBytes_AS_STRING, PyBytes_GET_SIZE
from cython cimport Py_ssize_t

cdef extern from "_mulmod.h":
    uint64_t mulmod64(uint64_t a, uint64_t b) noexcept


cdef inline uint64_t fnv1a64(const uint8_t* p, Py_ssize_t n) noexcept:
    cdef uint64_t h = 0xCBF29CE484222325ULL
    cdef Py_ssize_t i
    for i in range(n):
        h ^= p[i]
        h *= 0x100000001B3ULL
    return h


cpdef list sign(
    list tokens,
    const uint64_t[::1] a,
    const uint64_t[::1] b,
    uint64_t k,
    double inv_prime,
):
    """Compute the MinHash signature of ``tokens``.

    Mirrors `MinHash.sign` line-for-line:
      min_vals[i] = min over tokens of ( (a[i]*fnv(t) + b[i]) mod (2^61-1) )
      signature    = float32( float32(min_vals[i]) * inv_prime )

    Args:
        tokens:     list of selector strings (already events*3 + functions*7).
        a, b:       the per-hash-function coefficients (uint64 views, k long).
        k:          number of hash functions (= self.k).
        inv_prime:  float32(1.0 / (2^61-1)) = 2^-61 (exact float32).
    Returns:
        list[float] of length k, bit-identical to the pure-Python path.
    """
    cdef uint64_t bp = (1ULL << 61) - 1
    cdef uint64_t* minv = <uint64_t*>malloc(k * sizeof(uint64_t))
    if minv == NULL:
        raise MemoryError("native minhash: out of memory")
    cdef Py_ssize_t i, t, n, m
    cdef uint64_t h, v
    cdef bytes tokb
    cdef double dv, prod
    cdef float vf
    cdef list out
    try:
        for i in range(k):
            minv[i] = bp
        n = len(tokens)
        for t in range(n):
            tok = tokens[t]
            tokb = (tok.encode("utf-8") if isinstance(tok, str) else <bytes>tok)
            h = fnv1a64(<const uint8_t*>PyBytes_AS_STRING(tokb), PyBytes_GET_SIZE(tokb))
            for i in range(k):
                v = mulmod64(a[i], h) + b[i]
                if v >= bp:
                    v -= bp
                if v < minv[i]:
                    minv[i] = v
        out = []
        for i in range(k):
            # float32(minv[i]) then float32(vf * inv_prime), each round-to-nearest-even.
            dv = <double>minv[i]
            vf = <float>dv
            prod = <double>vf * inv_prime
            out.append(<double><float>prod)
        return out
    finally:
        free(minv)


def parity_check(tokens, a, b, k, inv_prime):
    """Return the pure-Python result for one-shot parity testing (debug helper)."""
    from blockx._encoder.minhash import MinHash
    mh = MinHash(k, 42)
    mh.a = list(a)
    mh.b = list(b)
    mh._inv_prime = inv_prime
    return mh.sign(tokens)