"""生成 Phase 2 spark filter 任务的 SQL（读 iceberg + operator 过滤 + 打 bundle 标签）。

runner 拿到这段 SQL 直接 `spark.sql()` 执行，再 `partitionBy("bundle")` 写出，所以
bundle 计算列在 SQL 里就算好（runner 保持通用、不需要知道 bundle 区间）。

bundle 计算：高度 0 → bundle 0；否则 (height-1) DIV 1000 + 1（见 bundle.py）。
读表用 spark 注册的 Glue catalog 别名 `glue_catalog`（runner 的 SparkSession 配置），
表名带点（chaintable.block.eth）必须反引号包裹，否则 spark 按 库.表 拆分。
"""

from blockx._bundle import BUNDLE_SIZE
from blockx._internal.iceberg import _default_namespace

# runner 的 SparkSession 里把 Glue catalog 注册成这个别名（见冒烟 job / v0.2-main 配方）
DEFAULT_SPARK_CATALOG = "glue_catalog"


def spark_table_identifier(table_name, *, catalog=None, namespace=None) -> str:
    """trigger 表名 → spark iceberg 表标识 ``glue_catalog.<ns>.`<table>` ``。"""
    catalog = catalog or DEFAULT_SPARK_CATALOG
    namespace = namespace or _default_namespace()
    if not namespace:
        raise ValueError(
            "iceberg namespace 缺失：设 BLOCKX_ICEBERG_NAMESPACE 或 BLOCKX_BUNDLE_BUCKET"
        )
    if not isinstance(table_name, str) or "`" in table_name:
        raise ValueError(f"非法表名: {table_name!r}")
    return f"{catalog}.{namespace}.`{table_name}`"


def bundle_column_expr() -> str:
    """高度 → bundle 号的 SQL 计算列（含 `AS bundle`）。"""
    return (
        "CASE WHEN block_height = 0 THEN 0 "
        f"ELSE CAST((block_height - 1) DIV {BUNDLE_SIZE} + 1 AS INT) END AS bundle"
    )


def build_bundle_query(table_identifier, lo_height, hi_height, where=None) -> str:
    """拼一条 读 iceberg + 限定高度区间 + (可选)operator 过滤 + 打 bundle 标签 的 SELECT。

    Args:
        table_identifier: spark_table_identifier(...) 的产物。
        lo_height / hi_height: 整个回填区间的高度上下界（闭区间）。
        where: operator_to_where(...) 的 SQL 子句；空 / None 则不加过滤。
    """
    sql = (
        f"SELECT *, {bundle_column_expr()}\n"
        f"FROM {table_identifier}\n"
        f"WHERE block_height BETWEEN {int(lo_height)} AND {int(hi_height)}"
    )
    if where:
        sql += f"\n  AND ({where})"
    return sql
