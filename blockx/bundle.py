"""Block bundle 工具：bundle ↔ 高度区间换算 + S3 bundleBucket 拼接。

bundle 语义（见 docs/block_bundle/block_bundle文档.md）：
  bundle = 0  → 区块高度 0（单独成 bundle）
  bundle = N  → 区块高度 (N-1)*1000+1 .. N*1000

真实 S3 副本是 Glue 上的 iceberg 表，物理布局：
  s3://<bucket>/<warehouse>/<db>/<table>/data/bundle=<N>/bundle-data-<uuid>.parquet
SDK 只负责拼到 **表 data 前缀** `s3://<base>/<table>/data/`（base = bucket+warehouse+db），
partition `bundle=<N>/` 由 blockx 后端用单独传的 number 拼。base 缺省读 env
BLOCKX_BUNDLE_BUCKET（如 s3://chaintable-emr/warehouse/chaintable_dev）。
"""

import os

BUNDLE_SIZE = 1000
_BUCKET_ENV = "BLOCKX_BUNDLE_BUCKET"


def bundle_height_range(n: int):
    """bundle id → (lo_height, hi_height) 闭区间。"""
    if n < 0:
        raise ValueError(f"bundle id 不能为负: {n}")
    if n == 0:
        return (0, 0)
    return ((n - 1) * BUNDLE_SIZE + 1, n * BUNDLE_SIZE)


def bundle_bucket(table_name: str, base: str = None) -> str:
    """拼出 trigger 表的 S3 副本表级 data 前缀 `s3://<base>/<table>/data/`。

    base 缺省读 env BLOCKX_BUNDLE_BUCKET；可带或不带 `s3://`、首尾 `/`，统一规整。
    partition（bundle=<N>/）不在这里拼，由后端按 number 处理。
    """
    base = base if base is not None else os.environ.get(_BUCKET_ENV, "")
    if not base:
        raise ValueError(
            f"缺少 S3 bucket base：传 base= 或设 env {_BUCKET_ENV}"
            f"（如 s3://chaintable-emr/warehouse/chaintable_dev）"
        )
    if not table_name:
        raise ValueError("trigger source 缺少 table 名，无法拼 bundleBucket")
    base = base.strip()
    if base.startswith("s3://"):
        base = base[len("s3://"):]
    base = base.strip("/")
    return f"s3://{base}/{table_name}/data/"
