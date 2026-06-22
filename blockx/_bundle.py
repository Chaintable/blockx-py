"""Block bundle 工具：bundle ↔ 高度区间换算。

bundle 语义（见 docs/block_bundle/block_bundle文档.md）：
  bundle = 0  → 区块高度 0（单独成 bundle）
  bundle = N  → 区块高度 (N-1)*1000+1 .. N*1000

trigger 表 S3 副本是 Glue 上的 iceberg 表。bundleBucket 后端要的是**该 bundle 当前
snapshot 的完整 parquet 文件路径**（不是目录前缀）；解析在 blockx/_internal/iceberg.py，按
block_height 区间命中文件（区间由 bundle_height_range 给出）。
"""

BUNDLE_SIZE = 1000

# 空 bundle 哨兵（与 blockx 后端对过）：某 bundle 在 trigger 表当前 snapshot 没有 data
# 文件 → 当作「空数据」处理，bundleBucket 填这个值，后端按空 bundle 空写（hash + 共识
# 高度），不报错。组长定调：没文件就当没数据（离线计算惯例）；真正回填「不存在的 block」
# （未来 bundle、算不出 hash）由 blockdb 写入时自己提前报错，SDK 这边不预判。
NO_BUNDLE_FILE = "NO_BUNDLE_FILE"


def bundle_height_range(n: int):
    """bundle id → (lo_height, hi_height) 闭区间。"""
    if n < 0:
        raise ValueError(f"bundle id 不能为负: {n}")
    if n == 0:
        return (0, 0)
    return ((n - 1) * BUNDLE_SIZE + 1, n * BUNDLE_SIZE)
