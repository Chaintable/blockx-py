"""Block bundle 工具：bundle ↔ 高度区间换算。

bundle 语义（见 docs/block_bundle/block_bundle文档.md）：
  bundle = 0  → 区块高度 0（单独成 bundle）
  bundle = N  → 区块高度 (N-1)*1000+1 .. N*1000

task config 里只报源表名 + bundle 号，该 bundle 的数据文件由 blockx 后端自己去解析；
SDK 不读 S3，故这里只剩纯算术。
"""

BUNDLE_SIZE = 1000


def bundle_height_range(n: int):
    """bundle id → (lo_height, hi_height) 闭区间。"""
    if n < 0:
        raise ValueError(f"bundle id 不能为负: {n}")
    if n == 0:
        return (0, 0)
    return ((n - 1) * BUNDLE_SIZE + 1, n * BUNDLE_SIZE)
