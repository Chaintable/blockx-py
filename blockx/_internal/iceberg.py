"""Iceberg(Glue) 解析：bundle → 当前 snapshot 唯一 data 文件路径。

blockx 后端的 BlockBundleCallConfig.bundleBucket 要的是**完整 parquet 文件路径**
（option C），不是目录前缀。一个 `bundle=N/` 物理目录下可能有多个文件（覆盖写留下
的旧文件），但 iceberg 当前 snapshot 内每个 bundle 只有 1 个 live 文件——读 iceberg
天然排掉孤儿旧文件。

trigger 表是 **unpartitioned** iceberg 表（没有 bundle 列，`bundle=N/` 只是物理目录
布局），所以不能按分区过滤；改按 **block_height 区间**过滤，iceberg 用每文件的
min/max 统计裁剪，正好命中该 bundle 的那一个文件。

连接 = AWS Glue Data Catalog。dev 机 instance role 自带 Glue + S3 读权限，无需额外
凭证。配置（都有默认值 / 可从 env 推导）：
  catalog 别名 : env BLOCKX_ICEBERG_CATALOG，默认 "lakehouse"（Glue 下只是本地别名）
  region       : env BLOCKX_ICEBERG_REGION / AWS_DEFAULT_REGION，默认 "ap-northeast-1"
  namespace    : env BLOCKX_ICEBERG_NAMESPACE > 从 BLOCKX_BUNDLE_BUCKET 末段推导 >
                 按环境默认（prod=chaintable_prod / dev=chaintable_dev，见 blockx/_env.py：
                 默认 prod，BLOCKX_ENV/CHAINTABLE_ENV=dev 切 dev，与 endpoint 同步）。
                 catalog/region prod 与 dev 一致 —— 表的 S3 位置（prod 在
                 chaintable-datalake-prod、dev 在 chaintable-emr）由 Glue 内部记录，
                 resolve 不需要知道桶，只认 namespace。

依赖：pyiceberg[glue] + s3fs（仅本地直连 Glue/Iceberg resolver 需要；proxy 模式不需要）。
"""

import os
from functools import lru_cache

from blockx._bundle import NO_BUNDLE_FILE

_CATALOG_ENV = "BLOCKX_ICEBERG_CATALOG"
_REGION_ENV = "BLOCKX_ICEBERG_REGION"
_NAMESPACE_ENV = "BLOCKX_ICEBERG_NAMESPACE"
_BUCKET_ENV = "BLOCKX_BUNDLE_BUCKET"

_DEFAULT_CATALOG = "lakehouse"
_DEFAULT_REGION = "ap-northeast-1"

# 按环境的 Glue namespace 默认（与 endpoint 同一个 BLOCKX_ENV/CHAINTABLE_ENV 开关）。
_NAMESPACE_BY_ENV = {"prod": "chaintable_prod", "dev": "chaintable_dev"}


def _default_namespace() -> str:
    # 优先级：显式 BLOCKX_ICEBERG_NAMESPACE > BLOCKX_BUNDLE_BUCKET 末段 > 环境默认（prod/dev）。
    ns = os.environ.get(_NAMESPACE_ENV)
    if ns:
        return ns
    base = os.environ.get(_BUCKET_ENV, "").rstrip("/")
    if base:
        return base.rsplit("/", 1)[-1]
    from blockx._env import blockx_env
    return _NAMESPACE_BY_ENV[blockx_env()]


@lru_cache(maxsize=None)
def _load_table(namespace: str, table_name: str, catalog: str, region: str):
    try:
        from pyiceberg.catalog import load_catalog
    except ImportError as e:  # pragma: no cover - 环境缺依赖时的提示
        raise _missing_pyiceberg_error() from e
    cat = load_catalog(catalog, **{"type": "glue", "glue.region": region})
    # 表名带点（chaintable.block.eth），iceberg identifier 必须用 tuple 传，避免按点拆分
    return cat.load_table((namespace, table_name))


def _missing_pyiceberg_error() -> RuntimeError:
    return RuntimeError(
        "当前未设置 PROXY_SOCKET_PATH，SDK 会使用本地 Glue/Iceberg resolver；"
        "请设置 PROXY_SOCKET_PATH 走 proxy，或安装本地依赖："
        "pip install 'blockx-py[iceberg]'"
    )


def resolve_data_file(
    table_name: str,
    lo_height: int,
    hi_height: int,
    *,
    namespace: str = None,
    catalog: str = None,
    region: str = None,
) -> str:
    """返回 trigger 表在 [lo_height, hi_height] 区间、当前 snapshot 的唯一 data 文件 S3 路径。

    只收**区块高度区间**（bundle→区间换算在 SDK 侧 io.resolve_bundle_file 里完成，这里不碰
    bundle 概念）。一个 bundle 的高度区间天然只命中一个文件（iceberg 按文件 min/max 统计裁剪）。

    - 正好 1 个 live 文件 → 返回该文件路径。
    - 0 个 → 该区间没有 data 文件，当作**空 bundle** → 返回 NO_BUNDLE_FILE 哨兵
      （后端空写 hash + 共识高度，不报错）。组长定调：没文件就当没数据；真正回填
      「不存在的 block」由 blockdb 写入时自己算不出 hash 提前报错，这里不预判。
    - >1 个 → 单 snapshot 内该区间应只 1 个 live 文件，多个是异常 → 抛错。
    """
    namespace = namespace or _default_namespace()
    if not namespace:
        raise ValueError(
            "iceberg namespace 缺失：设 BLOCKX_ICEBERG_NAMESPACE，"
            "或设 BLOCKX_BUNDLE_BUCKET（末段当 namespace）"
        )
    catalog = catalog or os.environ.get(_CATALOG_ENV, _DEFAULT_CATALOG)
    region = (
        region
        or os.environ.get(_REGION_ENV)
        or os.environ.get("AWS_DEFAULT_REGION")
        or _DEFAULT_REGION
    )

    files = resolve_data_files(
        table_name, lo_height, hi_height,
        namespace=namespace, catalog=catalog, region=region,
    )
    if not files:
        return NO_BUNDLE_FILE  # 没文件 = 空 bundle，后端空写
    if len(files) > 1:
        raise RuntimeError(
            f"{table_name} 高度区间 [{lo_height}, {hi_height}] 单 snapshot 应只 1 个 live "
            f"data 文件，实得 {len(files)}：{files}"
        )
    return files[0]


def resolve_data_files(
    table_name: str,
    lo_height: int,
    hi_height: int,
    *,
    namespace: str = None,
    catalog: str = None,
    region: str = None,
) -> list:
    """返回 [lo_height, hi_height] 区间当前 snapshot 的**全部** live data 文件路径（原始列表）。

    resolve_data_file 是它「区间恰好一个 bundle」的单文件特例。回填预解析走这个，一次高度
    区间 plan_files 拿回整段所有文件。
    """
    namespace = namespace or _default_namespace()
    if not namespace:
        raise ValueError(
            "iceberg namespace 缺失：设 BLOCKX_ICEBERG_NAMESPACE，"
            "或设 BLOCKX_BUNDLE_BUCKET（末段当 namespace）"
        )
    catalog = catalog or os.environ.get(_CATALOG_ENV, _DEFAULT_CATALOG)
    region = (
        region
        or os.environ.get(_REGION_ENV)
        or os.environ.get("AWS_DEFAULT_REGION")
        or _DEFAULT_REGION
    )

    try:
        from pyiceberg.expressions import And, GreaterThanOrEqual, LessThanOrEqual
    except ImportError as e:  # pragma: no cover - 环境缺依赖时的提示
        raise _missing_pyiceberg_error() from e

    tbl = _load_table(namespace, table_name, catalog, region)
    expr = And(
        GreaterThanOrEqual("block_height", lo_height),
        LessThanOrEqual("block_height", hi_height),
    )
    return [t.file.file_path for t in tbl.scan(row_filter=expr).plan_files()]
