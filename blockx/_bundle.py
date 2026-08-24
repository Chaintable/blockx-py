"""Block bundle helpers: bundle id <-> block height range.

Bundle semantics (see docs/block_bundle/):
  bundle = 0  -> block height 0 (a bundle of its own)
  bundle = N  -> block heights (N-1)*1000+1 .. N*1000

A task config only carries the source table name plus the bundle id; the blockx backend
resolves that bundle's data files itself. The SDK never reads S3, so only arithmetic is
left here.
"""

BUNDLE_SIZE = 1000


def bundle_height_range(n: int):
    """bundle id -> (lo_height, hi_height), inclusive on both ends."""
    if n < 0:
        raise ValueError(f"bundle id must not be negative: {n}")
    if n == 0:
        return (0, 0)
    return ((n - 1) * BUNDLE_SIZE + 1, n * BUNDLE_SIZE)
