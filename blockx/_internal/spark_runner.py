"""通用 bundle filter runner —— EMR-on-EKS 的固定 entryPoint；不被 SDK import。

这份是「源」：改动后需手工上传到固定 S3 路径
（s3://chaintable-datalake-prod/block-sdk/runner/spark_runner.py，= io.py _SPARK_RUNNER_URI），
SDK 提交时用它作 entryPoint、不再随任务上传。argv/SQL 契约要保持稳定，因它与 SDK 版本解耦。

argv: <query_s3_uri> <output_s3_uri> [dedup_keys]
  dedup_keys：可选，逗号分隔的列名；非空则按 ["bundle"] + 这些列 dropDuplicates
  （= operator 的 deduplicate step，spark drop_duplicates 语义：按 key 任意留一条，
  bundle 内去重，与后端 spark 逻辑一致）。

职责刻意最小：从 S3 读 query.sql（完整 filter SQL，无模板传参）→ spark.sql() 执行 →
（可选）dropDuplicates → 按 bundle 列 repartition + partitionBy 写 parquet。bundle 区间
/ operator filter 都已在 SQL 里写死（blockx/_internal/spark_query.py 生成），runner 不感知业务。

repartition("bundle") 让同一 bundle 的行落同一个 task → 每个 bundle=N/ 目录正好
1 个 part 文件（bundleBucket 契约 = 单文件）。partitionBy 会把 bundle 列从文件中
剥掉，所以输出 parquet 的 schema 与 trigger 表源文件一致。

iceberg/Glue 配置与 blockx v0.2-main filter_spark.py 同款，可 env 覆盖；jar 由提交
方用 --packages 注入（见 blockx/_internal/io.py 的 _spark_submit_params）。
"""

import os
import sys


def _parse_s3(uri):
    if not uri.startswith("s3://"):
        raise ValueError("expect s3:// uri, got: %s" % uri)
    rest = uri[len("s3://"):]
    bucket, _, key = rest.partition("/")
    if not bucket or not key:
        raise ValueError("bad s3 uri: %s" % uri)
    return bucket, key


def main():
    if len(sys.argv) < 3:
        print("Usage: spark_runner.py <query_s3_uri> <output_s3_uri> [dedup_keys]")
        sys.exit(1)
    query_uri, output_uri = sys.argv[1], sys.argv[2]
    dedup_keys = [c for c in (sys.argv[3].split(",") if len(sys.argv) > 3 else []) if c]

    import boto3
    from pyspark.sql import SparkSession

    bucket, key = _parse_s3(query_uri)
    sql = boto3.client("s3").get_object(Bucket=bucket, Key=key)["Body"].read().decode("utf-8")
    print("BUNDLE_FILTER query:\n%s" % sql, flush=True)

    catalog = os.environ.get("ICEBERG_CATALOG_NAME", "glue_catalog")
    warehouse = os.environ.get("ICEBERG_WAREHOUSE", "s3://chaintable-emr/warehouse/")
    region = os.environ.get("AWS_REGION", "ap-northeast-1")
    p = "spark.sql.catalog.%s" % catalog
    spark = (
        SparkSession.builder.appName("bundle-filter")
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config(p, "org.apache.iceberg.spark.SparkCatalog")
        .config("%s.catalog-impl" % p, "org.apache.iceberg.aws.glue.GlueCatalog")
        .config("%s.warehouse" % p, warehouse)
        .config("%s.io-impl" % p, "org.apache.iceberg.aws.s3.S3FileIO")
        .config("%s.glue.skip-name-validation" % p, "true")
        .config("%s.aws.region" % p, region)
        .config("spark.sql.iceberg.handle-timestamp-without-timezone", "true")
        # 锁死 parquet 物理时间戳为毫秒 int64（默认微秒，blockx 侧读不了）
        .config("spark.sql.parquet.outputTimestampType", "TIMESTAMP_MILLIS")
        .getOrCreate()
    )

    df = spark.sql(sql)
    if dedup_keys:
        # bundle 内去重：bundle 进 subset，跨 bundle 同 key 不算重复（对齐 Phase 1
        # 后端逐 bundle 处理的语义）。drop_duplicates 任意留一条。
        print("BUNDLE_FILTER dropDuplicates keys=%s" % (["bundle"] + dedup_keys), flush=True)
        df = df.dropDuplicates(["bundle"] + dedup_keys)
    (
        df.repartition("bundle")
        .write.mode("overwrite")
        .partitionBy("bundle")
        .parquet(output_uri)
    )
    print("BUNDLE_FILTER_DONE output=%s" % output_uri, flush=True)
    spark.stop()


if __name__ == "__main__":
    main()
