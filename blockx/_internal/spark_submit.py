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

from blockx._bundle import NO_BUNDLE_FILE, bundle_height_range
from blockx._internal.io import current_io, split_s3_uri as _split_s3
from blockx._internal.operator_sql import operator_dedup_keys, operator_to_where
from blockx._internal.spark_query import build_bundle_query, spark_table_identifier

# NO_BUNDLE_FILE 哨兵定义在 blockx._bundle，这里 re-export 兼容旧 import 路径。
# _split_s3 从 blockx._internal.io re-export，兼容旧 import 路径（debug 脚本用）。
# 所有 boto3 / emr / pyiceberg 调用都搬到 blockx._internal.io（IO 边界层），本模块只剩
# 编排：决定过滤哪些源、拼 SQL、布局输出路径、解析 bundle→文件映射、轮询策略、resolver。

_STAGING_ENV = "BLOCKX_SPARK_STAGING"
# spark 过滤产物的临时落地前缀，按环境切（与 iceberg namespace / endpoint 同一开关）。
# 收在 block-sdk/ 命名空间下（与 blockdb/ 前缀并列），便于按前缀 scoped 授权 / 配 lifecycle。
# prod 写 chaintable-datalake-prod（prod 数据留在 prod 桶），dev 写 chaintable-emr。
# 注：该 block-sdk/staging 前缀需 SRE ① 给 EMR 执行角色授 Put/List/Get/Delete
# ② 配 1 天 lifecycle 兜底（cleanup 正常会删，lifecycle 防进程崩溃留孤儿）。
_STAGING_BY_ENV = {
    "prod": "s3://chaintable-datalake-prod/block-sdk/staging",
    "dev": "s3://chaintable-emr/block-sdk/staging",
}


def _staging_base() -> str:
    from blockx._env import blockx_env
    return os.environ.get(_STAGING_ENV) or _STAGING_BY_ENV[blockx_env()]

_DEFAULT_SPARK_TIMEOUT = 3600.0  # spark job 等待上限（秒）
_POLL_INTERVAL = 15.0

_BUNDLE_KEY_RE = re.compile(r"/bundle=(\d+)/[^/]+$")


def _wait_job(io, job_id: str, timeout: float) -> None:
    """轮询 spark job 到终态（编排策略，IO 走 io.describe_job / io.cancel_job）。"""
    deadline = time.monotonic() + timeout
    while True:
        state = io.describe_job(job_id)
        s = state["state"]
        if s == "COMPLETED":
            return
        if s in ("FAILED", "CANCELLED", "CANCEL_PENDING"):
            raise RuntimeError(
                f"spark filter job {job_id} {s}: {state.get('reason', '')}"
            )
        if time.monotonic() >= deadline:
            try:
                io.cancel_job(job_id)
            finally:
                pass
            raise RuntimeError(
                f"spark filter job {job_id} 超时（>{timeout:.0f}s，state={s}），已发 cancel"
            )
        time.sleep(_POLL_INTERVAL)


def _bundle_file_map(uris) -> dict:
    """spark 输出 uri 列表 → {bundle_number: s3 文件路径}。每 bundle 必须 <=1 个文件。"""
    found = {}
    for uri in uris:
        if not uri.endswith(".parquet"):
            continue  # _SUCCESS 等
        m = _BUNDLE_KEY_RE.search(uri)
        if not m:
            continue
        n = int(m.group(1))
        found.setdefault(n, []).append(uri)
    multi = {n: fs for n, fs in found.items() if len(fs) > 1}
    if multi:
        raise RuntimeError(
            f"spark 输出每 bundle 应只有 1 个文件（runner repartition 保证），异常：{multi}"
        )
    return {n: fs[0] for n, fs in found.items()}


def run_spark_filter(config, start_bundle_id: int, end_bundle_id: int, *, timeout=None):
    """对 config 里带 operator 的 trigger 表跑 spark 过滤，返回 (新 config 模板, resolver)。

    返回的 config 中被过滤源的 operator 已剥离（数据已过滤，不能再传给后端重复过滤）；
    resolver(table, n)：被过滤表 → spark 产物文件 / NO_BUNDLE_FILE，其余表 → iceberg 解析。
    resolver.cleanup() 删本次 staging 目录（调用方在全部 task 完成后调用）。
    """
    io = current_io()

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

    staging = _staging_base().rstrip("/")
    task_id = f"bundlebf-{uuid.uuid4().hex[:12]}"
    task_prefix_uri = f"{staging}/{task_id}"
    _split_s3(task_prefix_uri)  # 早失败：staging 必须是合法 s3:// uri

    # runner 随任务上传（几 KB），与任务目录同生命周期
    runner_path = os.path.join(os.path.dirname(__file__), "spark_runner.py")
    runner_uri = f"{task_prefix_uri}/runner.py"
    with open(runner_path, "rb") as f:
        io.put_object(runner_uri, f.read())

    jobs = []  # (table_name, job_id, output_uri)
    for seq, (i, s, where, dedup_keys) in enumerate(filtered):
        table_name = names[seq]
        if "/" in table_name:
            raise ValueError(f"表名不能含 '/'（要作 S3 路径段）：{table_name}")
        sql = build_bundle_query(spark_table_identifier(table_name), lo, hi, where=where)
        query_uri = f"{task_prefix_uri}/_query/{table_name}.sql"
        io.put_object(query_uri, sql.encode("utf-8"))
        # 输出到 <task-id>/<table_name>/，让 bundle= 的上一级目录正好是表名 ——
        # 后端按「bundle= 前一段」解析 trigger 表名（对齐 warehouse 路径语义）。
        output_uri = f"{task_prefix_uri}/{table_name}/"
        args = [query_uri, output_uri]
        if dedup_keys:  # deduplicate step → runner 第 3 个参数
            args.append(",".join(dedup_keys))
        job_id = io.submit_spark_job(f"{task_id}-{i}", runner_uri, args)
        jobs.append((table_name, job_id, output_uri))

    wait = float(timeout) if timeout else _DEFAULT_SPARK_TIMEOUT
    maps = {}
    for table_name, job_id, output_uri in jobs:
        _wait_job(io, job_id, wait)
        maps[table_name] = _bundle_file_map(io.list_objects(output_uri))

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
        io.delete_prefix(f"{task_prefix_uri}/")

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
        if table_name in maps:
            return maps[table_name].get(number) or NO_BUNDLE_FILE
        # 未被 spark 过滤的表照旧走 iceberg 解析；经 SDK 侧 io.resolve_bundle_file
        # （它负责 bundle→高度区间换算后再调 IO 边界的 resolve_data_file）
        from blockx._internal import io as _io
        return _io.resolve_bundle_file(table_name, number)

    return resolver
