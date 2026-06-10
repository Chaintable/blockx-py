"""通用 bundle filter runner —— 上传到 spark_staging 后由 EMR-on-EKS 执行，不被 SDK import。

argv: <query_s3_uri> <output_s3_uri>

职责刻意最小：从 S3 读 query.sql（完整 SQL，无模板传参）→ spark.sql() 执行 →
按 bundle 列 repartition + partitionBy 写 parquet。bundle 区间 / operator 过滤都已
在 SQL 里写死（blockx/spark_query.py 生成），runner 不感知业务。

repartition("bundle") 让同一 bundle 的行落同一个 task → 每个 bundle=N/ 目录正好
1 个 part 文件（bundleBucket 契约 = 单文件）。partitionBy 会把 bundle 列从文件中
剥掉，所以输出 parquet 的 schema 与 trigger 表源文件一致。

iceberg/Glue 配置与 blockx v0.2-main filter_spark.py 同款，可 env 覆盖；jar 由提交
方用 --packages 注入（见 blockx/spark_submit.py）。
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
        print("Usage: bundle_filter_runner.py <query_s3_uri> <output_s3_uri>")
        sys.exit(1)
    query_uri, output_uri = sys.argv[1], sys.argv[2]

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
