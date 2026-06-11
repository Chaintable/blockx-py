"""Phase 2 spark 预过滤：提交 EMR-on-EKS 任务，把 trigger 表按 operator 过滤进临时 S3。

backfill_block_bundles 在「bundle 数 >= spark_threshold 且 config 带 operator」时调
run_spark_filter(config, start, end)，拿回 (operator 已剥离的 config, 新 resolver)，
之后照常走 Phase 1 的滑动提交编排。

流程（dev 直连模式；proxy 模式后续另做）：
  1. 整个回填区间生成一条 SQL（blockx/_internal/spark_query.py），上传
     <staging>/<task-id>/_query/<table>.sql；通用 runner（blockx/_internal/spark_runner.py）
     上传 <staging>/<task-id>/runner.py —— 每次随任务上传，免版本漂移，随任务目录一起清。
  2. 每条带 operator 的 trigger source 一个 EMR job：spark.sql 读 iceberg →
     repartition("bundle") 写 <staging>/<task-id>/<table>/bundle=N/（每 bundle 单文件）。
     输出路径让 bundle= 的上一级目录正好是 <table>，后端按此解析 trigger 表名。
  3. job 轮询到终态；FAILED/CANCELLED → 抛 RuntimeError 整批 abort（不进 per-bundle 重试）。
  4. 列一次 output/ 建 bundle→文件 映射。被过滤表的 resolver：命中 → spark 产物文件；
     缺失（过滤后 0 行，spark 不会建空分区目录）→ "NO_BUNDLE_FILE"（与 blockx 对过的
     哨兵值，后端见到它写空 bundle hash）。未带 operator 的表照旧走 iceberg 解析
     （iceberg 那边 0 文件也返回 NO_BUNDLE_FILE，没文件一律当空 bundle，不报错）。
  5. resolver.cleanup()（backfill 全部 task 结束后调用）删 <staging>/<task-id>/ 整目录。
     S3 lifecycle（spark_staging/ 前缀 1 天过期）作进程崩溃时的兜底。

infra 常量沿用已验证的冒烟配方（2026-06-10，job 000000037lh440ok2ct COMPLETED）：
不带 executor pod template（它钉死 dedicated=aws-emr-test spot 池，常无节点可调）。
"""

import os
import re
import time
import uuid

from blockx.bundle import NO_BUNDLE_FILE, bundle_height_range
from blockx._internal.operator_sql import operator_dedup_keys, operator_to_where
from blockx._internal.spark_query import build_bundle_query, spark_table_identifier

# NO_BUNDLE_FILE 哨兵定义在 blockx.bundle，这里 re-export 兼容旧 import 路径。

_STAGING_ENV = "BLOCKX_SPARK_STAGING"
_DEFAULT_STAGING = "s3://chaintable-emr/spark_staging"

_VIRTUAL_CLUSTER = os.environ.get(
    "BLOCKX_EMR_VIRTUAL_CLUSTER", "h9nhipv4kga01bgjj8lv5dgi2"
)
_EXECUTION_ROLE = os.environ.get(
    "BLOCKX_EMR_EXECUTION_ROLE",
    "arn:aws:iam::294354037686:role/ChainTableEMRJobExecutionRole",
)
_IMAGE = os.environ.get(
    "BLOCKX_EMR_IMAGE",
    "294354037686.dkr.ecr.ap-northeast-1.amazonaws.com/tispark-emr:3.2.3-6.11.0",
)
_RELEASE_LABEL = os.environ.get("BLOCKX_EMR_RELEASE_LABEL", "emr-6.11.0-latest")
_LOG_URI = os.environ.get("BLOCKX_EMR_LOG_URI", "s3://chaintable-emr/log/")
_ICEBERG_PACKAGES = (
    "org.apache.iceberg:iceberg-spark-runtime-3.3_2.12:1.4.3,"
    "org.apache.iceberg:iceberg-aws-bundle:1.4.3"
)

_DEFAULT_SPARK_TIMEOUT = 3600.0  # spark job 等待上限（秒）
_POLL_INTERVAL = 15.0

_BUNDLE_KEY_RE = re.compile(r"/bundle=(\d+)/[^/]+$")


def _region() -> str:
    return (
        os.environ.get("BLOCKX_ICEBERG_REGION")
        or os.environ.get("AWS_DEFAULT_REGION")
        or "ap-northeast-1"
    )


def _split_s3(uri: str):
    if not uri.startswith("s3://"):
        raise ValueError(f"expect s3:// uri, got: {uri}")
    bucket, _, key = uri[len("s3://"):].partition("/")
    if not bucket:
        raise ValueError(f"bad s3 uri: {uri}")
    return bucket, key


def _spark_submit_params() -> str:
    instances = os.environ.get("BLOCKX_SPARK_EXECUTOR_INSTANCES", "2")
    memory = os.environ.get("BLOCKX_SPARK_EXECUTOR_MEMORY", "4G")
    cores = os.environ.get("BLOCKX_SPARK_EXECUTOR_CORES", "2")
    return (
        f"--packages {_ICEBERG_PACKAGES} "
        f"--conf spark.executor.instances={instances} "
        f"--conf spark.executor.memory={memory} "
        f"--conf spark.executor.cores={cores} "
        f"--conf spark.driver.cores=1"
    )


def _submit_job(emr, name: str, entry_point: str, args) -> str:
    resp = emr.start_job_run(
        name=name,
        virtualClusterId=_VIRTUAL_CLUSTER,
        executionRoleArn=_EXECUTION_ROLE,
        releaseLabel=_RELEASE_LABEL,
        jobDriver={
            "sparkSubmitJobDriver": {
                "entryPoint": entry_point,
                "entryPointArguments": list(args),
                "sparkSubmitParameters": _spark_submit_params(),
            }
        },
        configurationOverrides={
            "applicationConfiguration": [
                {
                    "classification": "spark-defaults",
                    "properties": {
                        "spark.kubernetes.container.image": _IMAGE,
                        "spark.dynamicAllocation.enabled": "false",
                        "spark.kubernetes.executor.deleteOnTermination": "true",
                    },
                }
            ],
            "monitoringConfiguration": {
                "s3MonitoringConfiguration": {"logUri": _LOG_URI}
            },
        },
    )
    return resp["id"]


def _wait_job(emr, job_id: str, timeout: float) -> None:
    deadline = time.monotonic() + timeout
    while True:
        state = emr.describe_job_run(
            virtualClusterId=_VIRTUAL_CLUSTER, id=job_id
        )["jobRun"]
        s = state["state"]
        if s == "COMPLETED":
            return
        if s in ("FAILED", "CANCELLED", "CANCEL_PENDING"):
            raise RuntimeError(
                f"spark filter job {job_id} {s}: "
                f"{state.get('failureReason', '')} {state.get('stateDetails', '')}"
            )
        if time.monotonic() >= deadline:
            try:
                emr.cancel_job_run(virtualClusterId=_VIRTUAL_CLUSTER, id=job_id)
            finally:
                pass
            raise RuntimeError(
                f"spark filter job {job_id} 超时（>{timeout:.0f}s，state={s}），已发 cancel"
            )
        time.sleep(_POLL_INTERVAL)


def _list_bundle_files(s3, bucket: str, prefix: str) -> dict:
    """列 output/ 一次 → {bundle_number: s3 文件路径}。每 bundle 必须 <=1 个文件。"""
    found = {}
    paginator = s3.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        for obj in page.get("Contents", []):
            key = obj["Key"]
            if not key.endswith(".parquet"):
                continue  # _SUCCESS 等
            m = _BUNDLE_KEY_RE.search(key)
            if not m:
                continue
            n = int(m.group(1))
            found.setdefault(n, []).append(f"s3://{bucket}/{key}")
    multi = {n: fs for n, fs in found.items() if len(fs) > 1}
    if multi:
        raise RuntimeError(
            f"spark 输出每 bundle 应只有 1 个文件（runner repartition 保证），异常：{multi}"
        )
    return {n: fs[0] for n, fs in found.items()}


def _delete_prefix(s3, bucket: str, prefix: str) -> None:
    paginator = s3.get_paginator("list_objects_v2")
    batch = []
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        for obj in page.get("Contents", []):
            batch.append({"Key": obj["Key"]})
            if len(batch) == 1000:
                s3.delete_objects(Bucket=bucket, Delete={"Objects": batch})
                batch = []
    if batch:
        s3.delete_objects(Bucket=bucket, Delete={"Objects": batch})


def run_spark_filter(config, start_bundle_id: int, end_bundle_id: int, *, timeout=None):
    """对 config 里带 operator 的 trigger 表跑 spark 过滤，返回 (新 config 模板, resolver)。

    返回的 config 中被过滤源的 operator 已剥离（数据已过滤，不能再传给后端重复过滤）；
    resolver(table, n)：被过滤表 → spark 产物文件 / NO_BUNDLE_FILE，其余表 → iceberg 解析。
    resolver.cleanup() 删本次 staging 目录（调用方在全部 task 完成后调用）。
    """
    import boto3

    sources = list(getattr(config, "triggerSources", None) or [])
    filtered = []  # (idx, source, where, dedup_keys)
    for i, s in enumerate(sources):
        op = s.get("operator") if isinstance(s, dict) else None
        if not op:
            continue
        where = operator_to_where(op)        # filter → SQL WHERE
        dedup_keys = operator_dedup_keys(op)  # deduplicate → runner dropDuplicates
        if where or dedup_keys:
            filtered.append((i, s, where, dedup_keys))
    if not filtered:
        return config, None  # operator 里既无 filter 也无 dedup，照旧 Phase 1

    names = []
    for i, s, *_ in filtered:
        t = s.get("table")
        name = getattr(t, "name", t) or ""
        if name in names:
            raise ValueError(f"同一 trigger 表带多个 operator 暂不支持：{name}")
        names.append(name)

    lo = bundle_height_range(start_bundle_id)[0]
    hi = bundle_height_range(end_bundle_id)[1]

    staging = os.environ.get(_STAGING_ENV, _DEFAULT_STAGING).rstrip("/")
    task_id = f"bundlebf-{uuid.uuid4().hex[:12]}"
    task_prefix_uri = f"{staging}/{task_id}"
    bucket, task_prefix = _split_s3(task_prefix_uri)

    region = _region()
    s3 = boto3.client("s3", region_name=region)
    emr = boto3.client("emr-containers", region_name=region)

    # runner 随任务上传（几 KB），与任务目录同生命周期
    runner_path = os.path.join(os.path.dirname(__file__), "spark_runner.py")
    runner_key = f"{task_prefix}/runner.py"
    with open(runner_path, "rb") as f:
        s3.put_object(Bucket=bucket, Key=runner_key, Body=f.read())
    runner_uri = f"s3://{bucket}/{runner_key}"

    jobs = []  # (table_name, job_id, output_prefix)
    for seq, (i, s, where, dedup_keys) in enumerate(filtered):
        table_name = names[seq]
        if "/" in table_name:
            raise ValueError(f"表名不能含 '/'（要作 S3 路径段）：{table_name}")
        sql = build_bundle_query(spark_table_identifier(table_name), lo, hi, where=where)
        query_key = f"{task_prefix}/_query/{table_name}.sql"
        s3.put_object(Bucket=bucket, Key=query_key, Body=sql.encode("utf-8"))
        # 输出到 <task-id>/<table_name>/，让 bundle= 的上一级目录正好是表名 ——
        # 后端按「bundle= 前一段」解析 trigger 表名（对齐 warehouse 路径语义）。
        output_uri = f"{task_prefix_uri}/{table_name}/"
        args = [f"s3://{bucket}/{query_key}", output_uri]
        if dedup_keys:  # deduplicate step → runner 第 3 个参数
            args.append(",".join(dedup_keys))
        job_id = _submit_job(emr, f"{task_id}-{i}", runner_uri, args)
        jobs.append((table_name, job_id, f"{task_prefix}/{table_name}/"))

    wait = float(timeout) if timeout else _DEFAULT_SPARK_TIMEOUT
    maps = {}
    for table_name, job_id, output_prefix in jobs:
        _wait_job(emr, job_id, wait)
        maps[table_name] = _list_bundle_files(s3, bucket, output_prefix)

    stripped_sources = []
    for s in sources:
        ns = dict(s)
        t = ns.get("table")
        if (getattr(t, "name", t) or "") in maps:
            ns.pop("operator", None)
        stripped_sources.append(ns)
    stripped = type(config)(triggerSources=stripped_sources)

    resolver = _make_resolver(maps)

    def cleanup():
        _delete_prefix(s3, bucket, f"{task_prefix}/")

    resolver.cleanup = cleanup
    resolver.task_prefix = task_prefix_uri  # 调试用：staging 位置
    return stripped, resolver


def _make_resolver(maps: dict):
    """spark 产物映射 → bundleBucket resolver（拆出来便于单测）。

    被过滤表：命中 → spark 产物文件；缺失（过滤后 0 行，spark 不建空分区目录）→
    NO_BUNDLE_FILE，当空 bundle 提交。未被过滤的表照旧 iceberg 解析（iceberg 0 文件
    也返回 NO_BUNDLE_FILE）。
    组长定调：没文件就当没数据、不报错——所以这里不再区分「真空」vs「未同步」，
    一律 NO_BUNDLE_FILE；真正回填不存在的 block 由 blockdb 写入时自己报错。
    """

    def resolver(table_name, number):
        from blockx._internal.iceberg import resolve_bundle_file

        if table_name in maps:
            return maps[table_name].get(number) or NO_BUNDLE_FILE
        return resolve_bundle_file(table_name, number)

    return resolver
