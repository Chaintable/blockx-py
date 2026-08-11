"""bundle 回填的对外 IO 边界 —— 唯一一层「连接 / 外部资源」代码。

设计目的：把所有 boto3 / pyiceberg / AWS 调用收拢到这一层。业务模块
（spark_submit / call_config / backfill）只调 ``current_io().<op>(...)``，**绝不**直接
碰 boto3 / pyiceberg。发布环境整层切到走 UDS 的 Go proxy 服务时，只需通过
``PROXY_SOCKET_PATH`` 选择 _ProxyIO，其余业务代码零改动。

操作集 = Go proxy 服务要实现的**最小契约**（每个对应一项现有功能）：

  resolve_data_file(table, lo_height, hi_height) -> str   # iceberg/Glue：按区块高度区间命中当前 snapshot 的唯一 data 文件
  put_object(uri, data: bytes)                 # 写临时文件（query.sql）
  list_objects(prefix_uri) -> list[str]        # 列 spark 输出目录（读 S3，返回 s3:// uri）
  delete_prefix(prefix_uri)                    # 删 staging 目录（清理）
  submit_spark_job(name, args) -> job_id       # EMR-on-EKS 提交（entryPoint=固定 runner URI，SDK 发；proxy 后续改为写死并忽略）
  describe_job(job_id) -> {"state", "reason"}  # EMR job 状态轮询
  cancel_job(job_id)                           # EMR job 取消（超时兜底）

注：resolve_data_file 只收**区块高度区间** (lo, hi)，不收 bundle 号 —— bundle→高度区间的
换算（bundle_height_range）是 SDK 本地纯算术，在边界**之上**完成，proxy 无需懂 bundle 语义。
SDK 侧便捷入口 resolve_bundle_file(table, bundle_number) 负责换算后再调本操作。

实现选择：
  默认 = _LocalIO：直接 boto3 / pyiceberg，用 dev 机 instance role 凭证（当前 dev 形态）。
  proxy = _ProxyIO：经 UDS 打到 emulator-proxy 的 S3 / EMRContainers / Glue gRPC service。
         置 env PROXY_SOCKET_PATH=/path/to/proxy.sock 后启用（与 gRPC 主链路 / blockdb 同一 socket）。
  set_io_provider(p) 注入（测试 / 显式切换，传 None 复位）；current_io() 取当前实现。

注：spark_runner.py 跑在 EMR 集群上、不在本进程，其 IO 不经这一层（归 EMR 自身出网）。
"""

import os
import re

# EMR-on-EKS 的 cluster/role/image/log/runner entryPoint 等 infra 配置现由 proxy 侧
# (emulator/proxy) 单独硬编码持有——SDK 不再直连 EMR，也不再复制这份配置，免双份漂移。
_ICEBERG_PACKAGES = (
    "org.apache.iceberg:iceberg-spark-runtime-3.3_2.12:1.4.3,"
    "org.apache.iceberg:iceberg-aws-bundle:1.4.3"
)

# spark 提交/轮询/取消一律走 proxy，故 _LocalIO 的 dev 直连 spark 路径停用；设 PROXY_SOCKET_PATH 启用。
_SPARK_PROXY_ONLY = "spark job 操作只走 proxy（设 PROXY_SOCKET_PATH）；_LocalIO 直连 spark 已停用"

# spark job 的 entryPoint = 手工部署到固定 S3 路径的 runner（源见 spark_runner.py，不随任务上传）。
# SDK 主动发这个固定值，兼容「仍透传 client entry」的当前 proxy —— 故 SDK 可独立先发布。
# proxy 后续会改成写死并忽略此值，届时「禁止 client 指定执行脚本」的安全边界才真正落到 proxy 侧。
_SPARK_RUNNER_URI = os.environ.get(
    "BLOCKX_SPARK_RUNNER_URI",
    "s3://chaintable-datalake-prod/block-sdk/runner/spark_runner.py",
)

# 切到 proxy 实现的 env；不设则用 LocalIO。
# 与 blockdb / blockx gRPC 主链路统一用同一个 PROXY_SOCKET_PATH：emulator-proxy 是单个 UDS
# 上按 gRPC 方法路径多路复用所有 service（blockdb / blockx / S3 / EMRContainers / Glue），
# 所以一个 socket、一个开关即可全切。bundle 这层走 S3/EMR/Glue 三个「操作级」service。
_PROXY_ENV = "PROXY_SOCKET_PATH"

# gRPC 客户端默认 max_receive_message_length = 4MB，而 proxy(Go server) 的发送上限是默认的
# ~2GB —— 所以卡的一律是**客户端接收**这一侧。Glue.ResolveDataFiles 的响应是一条条完整
# S3 路径，条数 = 区间内的 bundle 数（路径约 142B/条），整段预解析 ~29000 个 bundle 就撑破
# 4MB，回填区间一宽必 RESOURCE_EXHAUSTED；而 _build_prefetch_resolver 会把它吞掉、静默退化
# 成逐 bundle 解析（N 次全表 PlanFiles，proxy CPU 打满）。与 blockdb-py 同款处理：抬到 64MB。
_MAX_MSG_BYTES = 64 * 1024 * 1024
_CHANNEL_OPTIONS = [
    ("grpc.max_receive_message_length", _MAX_MSG_BYTES),
    ("grpc.max_send_message_length", _MAX_MSG_BYTES),
]


def split_s3_uri(uri: str):
    """``s3://bucket/key`` -> ``(bucket, key)``。纯函数，无 IO。"""
    if not uri.startswith("s3://"):
        raise ValueError(f"expect s3:// uri, got: {uri}")
    bucket, _, key = uri[len("s3://"):].partition("/")
    if not bucket:
        raise ValueError(f"bad s3 uri: {uri}")
    return bucket, key


def _region() -> str:
    return (
        os.environ.get("BLOCKX_ICEBERG_REGION")
        or os.environ.get("AWS_DEFAULT_REGION")
        or "ap-northeast-1"
    )


def _spark_submit_params() -> str:
    # 仅 LocalIO（dev 直连）用；proxy 侧自己定默认。默认值调大以应对大区间回填
    # （nodegroup 是 8xlarge=32vCPU/128G，留足余量）；可经 env 覆盖。
    instances = os.environ.get("BLOCKX_SPARK_EXECUTOR_INSTANCES", "4")
    memory = os.environ.get("BLOCKX_SPARK_EXECUTOR_MEMORY", "8G")
    cores = os.environ.get("BLOCKX_SPARK_EXECUTOR_CORES", "4")
    parts = [
        f"--packages {_ICEBERG_PACKAGES}",
        f"--conf spark.executor.instances={instances}",
        f"--conf spark.executor.memory={memory}",
        f"--conf spark.executor.cores={cores}",
        "--conf spark.driver.cores=2",
    ]
    # 设了 BLOCKX_SPARK_POD_TEMPLATE（如 s3://chaintable-emr/test-pod-template.yaml）时，
    # 把 executor 钉到专用节点池（节点带 dedicated=aws-emr-test NoSchedule 污点，pod template
    # 内含对应 toleration+nodeSelector）。不设则不加，executor 走共享节点（默认行为不变）。
    # 注意：用专用池前需先扩容该节点组（见 code/scripts/emr_spark.sh），否则作业会一直 Pending。
    pod_template = os.environ.get("BLOCKX_SPARK_POD_TEMPLATE")
    if pod_template:
        parts.append(f"--conf spark.kubernetes.executor.podTemplateFile={pod_template}")
    return " ".join(parts)


class BundleIO:
    """对外 IO 边界契约。子类 _LocalIO 直连 AWS；_ProxyIO 走 UDS Go 服务。

    业务代码只依赖这 7 个方法的语义，不关心底下是 boto3 还是 UDS。
    """

    def resolve_data_file(self, table_name: str, lo_height: int, hi_height: int) -> str:
        raise NotImplementedError

    def resolve_data_files(self, table_name: str, lo_height: int, hi_height: int) -> list:
        """返回 [lo_height, hi_height] 区间当前 snapshot 的**全部** live data 文件路径。

        resolve_data_file 是它的单文件特例（区间恰好覆盖一个 bundle）。回填预解析
        （resolve_bundle_file_map）用它一次拿回整段所有文件，省掉逐 bundle 各来一次。
        """
        raise NotImplementedError

    def put_object(self, uri: str, data: bytes) -> None:
        raise NotImplementedError

    def list_objects(self, prefix_uri: str) -> list:
        raise NotImplementedError

    def delete_prefix(self, prefix_uri: str) -> None:
        raise NotImplementedError

    def submit_spark_job(self, name: str, args) -> str:
        raise NotImplementedError

    def describe_job(self, job_id: str) -> dict:
        raise NotImplementedError

    def cancel_job(self, job_id: str) -> None:
        raise NotImplementedError


class _LocalIO(BundleIO):
    """dev 形态：直接 boto3 / pyiceberg 读写 S3 + Glue，凭 dev 机 instance role 权限。

    只覆盖 iceberg 解析 / S3 读写；spark job 三件套已停用（一律走 proxy）。
    boto3 client 懒建（构造本对象不触发 boto3/pyiceberg import，便于无依赖环境下 import）。
    """

    def __init__(self):
        self._s3 = None

    def _s3c(self):
        if self._s3 is None:
            import boto3
            self._s3 = boto3.client("s3", region_name=_region())
        return self._s3

    def resolve_data_file(self, table_name, lo_height, hi_height):
        # 本地后端在 iceberg.py（单测直接打它 + monkeypatch；故按模块属性 call-time 取）
        from blockx._internal import iceberg
        return iceberg.resolve_data_file(table_name, lo_height, hi_height)

    def resolve_data_files(self, table_name, lo_height, hi_height):
        from blockx._internal import iceberg
        return iceberg.resolve_data_files(table_name, lo_height, hi_height)

    def put_object(self, uri, data):
        bucket, key = split_s3_uri(uri)
        self._s3c().put_object(Bucket=bucket, Key=key, Body=data)

    def list_objects(self, prefix_uri):
        bucket, prefix = split_s3_uri(prefix_uri)
        s3 = self._s3c()
        uris = []
        for page in s3.get_paginator("list_objects_v2").paginate(
            Bucket=bucket, Prefix=prefix
        ):
            for obj in page.get("Contents", []):
                uris.append(f"s3://{bucket}/{obj['Key']}")
        return uris

    def delete_prefix(self, prefix_uri):
        bucket, prefix = split_s3_uri(prefix_uri)
        s3 = self._s3c()
        batch = []
        for page in s3.get_paginator("list_objects_v2").paginate(
            Bucket=bucket, Prefix=prefix
        ):
            for obj in page.get("Contents", []):
                batch.append({"Key": obj["Key"]})
                if len(batch) == 1000:
                    s3.delete_objects(Bucket=bucket, Delete={"Objects": batch})
                    batch = []
        if batch:
            s3.delete_objects(Bucket=bucket, Delete={"Objects": batch})

    # spark job 三件套（提交/轮询/取消）在直连模式下停用——一律走 proxy（见 _SPARK_PROXY_ONLY）。
    def submit_spark_job(self, name, args):
        raise NotImplementedError(_SPARK_PROXY_ONLY)

    def describe_job(self, job_id):
        raise NotImplementedError(_SPARK_PROXY_ONLY)

    def cancel_job(self, job_id):
        raise NotImplementedError(_SPARK_PROXY_ONLY)


class _ProxyIO(BundleIO):
    """经 UDS 打到 Go proxy 服务（emulator-proxy）的 gRPC 客户端。

    proxy 暴露三个 gRPC service：S3（put/list/delete）、EMRContainers（start/describe/
    cancel）、Glue（ResolveDataFiles）。部署配置都在 proxy 侧（bucket 经 s3:// uri 传，EMR
    cluster/role/image/log 硬编码，iceberg namespace 经 ICEBERG_NAMESPACE 启动配置），SDK
    只发每调用数据 + spark_submit_parameters（含 iceberg --packages，proxy 原样转发）。entryPoint
    发固定 runner URI（_SPARK_RUNNER_URI，非客户端上传）——proxy 后续改成写死并忽略之，安全边界
    最终落在 proxy 侧。方法签名与 _LocalIO 完全一致，业务侧切换零改动——7 个 op 全覆盖。
    """

    # proxy JobRunState 枚举名 → AWS 风格大写（_wait_job 按 AWS 串判终态）。
    _STATE_MAP = {
        "Pending": "PENDING",
        "Submitted": "SUBMITTED",
        "Running": "RUNNING",
        "Failed": "FAILED",
        "Cancelled": "CANCELLED",
        "CancelPending": "CANCEL_PENDING",
        "Completed": "COMPLETED",
    }

    def __init__(self, socket_path: str):
        self._sock = socket_path
        self._chan = None
        self._s3 = None
        self._emr = None
        self._glue = None

    def _stubs(self):
        if self._chan is None:
            import grpc
            from blockx._internal._proxy_grpc import (
                s3_pb2_grpc,
                emr_containers_pb2_grpc,
                glue_pb2_grpc,
            )
            # 文件系统 UDS：unix:<abs-path>（无 authority）
            self._chan = grpc.insecure_channel(
                f"unix:{self._sock}", options=_CHANNEL_OPTIONS)
            self._s3 = s3_pb2_grpc.S3Stub(self._chan)
            self._emr = emr_containers_pb2_grpc.EMRContainersStub(self._chan)
            self._glue = glue_pb2_grpc.GlueStub(self._chan)
        return self._s3, self._emr

    def resolve_data_files(self, table_name, lo_height, hi_height):
        # proxy 侧 Glue.ResolveDataFiles = _load_table + scan(block_height 区间).plan_files()，
        # 回 file_paths 列表（当前 snapshot 的全部 live 文件）。namespace 是 proxy 启动配置
        # （ICEBERG_NAMESPACE），不经 wire 传。语义判定（0/1/>1）留给上层。
        from blockx._internal._proxy_grpc import glue_pb2
        self._stubs()
        resp = self._glue.ResolveDataFiles(
            glue_pb2.ResolveDataFilesRequest(
                table_name=table_name,
                low_block_height=lo_height,
                high_block_height=hi_height,
            )
        )
        return list(resp.file_paths)

    def resolve_data_file(self, table_name, lo_height, hi_height):
        # 单 bundle 特例：区间恰好覆盖一个 bundle，当前 snapshot 内应只 1 个 live 文件。
        from blockx._bundle import NO_BUNDLE_FILE
        files = self.resolve_data_files(table_name, lo_height, hi_height)
        if not files:
            return NO_BUNDLE_FILE  # 没文件 = 空 bundle，后端空写
        if len(files) > 1:
            raise RuntimeError(
                f"{table_name} 高度区间 [{lo_height}, {hi_height}] 单 snapshot 应只 1 个 live "
                f"data 文件，实得 {len(files)}：{files}"
            )
        return files[0]

    def put_object(self, uri, data):
        from blockx._internal._proxy_grpc import s3_pb2
        bucket, key = split_s3_uri(uri)
        s3, _ = self._stubs()
        s3.PutObject(s3_pb2.PutObjectRequest(bucket=bucket, key=key, body=data))

    def list_objects(self, prefix_uri):
        from blockx._internal._proxy_grpc import s3_pb2
        bucket, prefix = split_s3_uri(prefix_uri)
        s3, _ = self._stubs()
        resp = s3.ListObjects(s3_pb2.ListObjectRequest(bucket=bucket, prefix=prefix))
        return [f"s3://{bucket}/{o.key}" for o in resp.contents]

    def delete_prefix(self, prefix_uri):
        from blockx._internal._proxy_grpc import s3_pb2
        bucket, prefix = split_s3_uri(prefix_uri)
        s3, _ = self._stubs()
        resp = s3.ListObjects(s3_pb2.ListObjectRequest(bucket=bucket, prefix=prefix))
        objs = [s3_pb2.ObjectIdentifier(key=o.key) for o in resp.contents]
        for i in range(0, len(objs), 1000):
            batch = objs[i:i + 1000]
            s3.DeleteObjects(
                s3_pb2.DeleteObjectsRequest(
                    bucket=bucket, delete=s3_pb2.Delete(objects=batch)
                )
            )

    def submit_spark_job(self, name, args):
        # entry_point 发固定 runner URI（非客户端上传）：兼容当前透传 entry 的 proxy，故 SDK 可
        # 独立先发布。proxy 后续改成写死并忽略此值，安全边界（禁 client 指定执行脚本）最终在 proxy。
        from blockx._internal._proxy_grpc import emr_containers_pb2 as e
        _, emr = self._stubs()
        resp = emr.StartJobRun(
            e.StartJobRunRequest(
                name=name,
                spark_submit_job_driver=e.SparkSubmitJobDriver(
                    entry_point=_SPARK_RUNNER_URI,
                    entry_point_arguments=list(args),
                    spark_submit_parameters=_spark_submit_params(),
                ),
            )
        )
        return resp.id

    def describe_job(self, job_id):
        from blockx._internal._proxy_grpc import emr_containers_pb2 as e
        _, emr = self._stubs()
        jr = emr.DescribeJobRun(e.DescribeJobRunRequest(id=job_id)).job_run
        state = self._STATE_MAP.get(
            e.JobRunState.Name(jr.state), e.JobRunState.Name(jr.state).upper()
        )
        # FailureReason 枚举无 "none" 值（0=InternalError），仅 FAILED 时才有意义；
        # CANCELLED/正常态不带它，避免误显 "InternalError"。
        reason = jr.state_details or ""
        if state == "FAILED":
            reason = f"{e.FailureReason.Name(jr.failure_reason)} {reason}".strip()
        return {"state": state, "reason": reason}

    def cancel_job(self, job_id):
        from blockx._internal._proxy_grpc import emr_containers_pb2 as e
        _, emr = self._stubs()
        emr.CancelJobRun(e.CancelJobRunRequest(id=job_id))


# ── provider 选择（默认 LocalIO；set_io_provider 注入；env 切 ProxyIO） ──
_provider = None


def set_io_provider(provider) -> None:
    """注入 BundleIO 实现（测试 / 显式切换）。传 None 复位为默认（按 env 重新决定）。"""
    global _provider
    _provider = provider
    _effective_table_cache.clear()  # 换 IO 实现 = 换环境，表布局判定跟着作废


def current_io() -> BundleIO:
    """取当前 IO 实现（首次按 env 决定并缓存）。"""
    global _provider
    if _provider is None:
        _provider = _default_io()
    return _provider


def _default_io() -> BundleIO:
    sock = os.environ.get(_PROXY_ENV)
    if sock:
        return _ProxyIO(sock)
    return _LocalIO()


def resolve_bundle_file(table_name: str, bundle_number: int) -> str:
    """便捷入口（SDK 侧，IO 边界之上）：bundle 号 → 高度区间 → 经当前 IO 实现解析文件路径。

    bundle→高度区间换算（bundle_height_range）在这里完成，IO 边界（resolve_data_file）只收
    高度区间、不碰 bundle 概念。供 __init__ 公共导出 / call_config / spark_submit 调用。

    用户一律传原表名，event/state 的布局差异在这里吸收（见 _resolve_with_archive_fallback）。
    """
    from blockx._bundle import bundle_height_range
    lo, hi = bundle_height_range(bundle_number)
    return _resolve_with_archive_fallback(table_name, lo, hi)


# 整段预解析的分批粒度（每批最多几个 bundle）。
#
# Glue.ResolveDataFiles 的响应是一条条完整 S3 路径，条数 = 该批的 bundle 数，**响应大小由
# 客户端要多宽的区间说了算**。而服务端的**成本与区间宽窄无关**（每次都是 LoadTable + 全表
# PlanFiles，把 47MB manifest 整个翻一遍），所以一批取得越宽，同一次回填要翻的遍数就越少。
# 批大小唯一的约束就是响应别撑爆链路上的 gRPC 消息上限。
#
# 这个数原本是 10_000，按 4MB 倒推的（prod 实测路径约 145B/条 → 1.45MB，2.7x 余量）：当时
# proxy 转发去上游 glue 那一跳（emulator proxy/egress/glue/client.go）没设上限，吃 Go 默认的
# 4MB。该跳已在 emulator 06df442 抬到 64MB（proxy/egress/interceptor.go），SDK 侧收发也是
# 64MB（_CHANNEL_OPTIONS），约束没了 —— 10 万条 ≈ 14.5MB，对 64MB 仍有 4.4x 余量，而 op 链
# 全链才 15.5 万个 bundle，于是整条链的回填从 16 次翻账降到 2 次。
#
# 别贴着上限取：145B 不是常量（表名更长、S3 前缀更深都会涨）。
#
# 线上 proxy 未必都带了 06df442，所以不赌：撞上限（RESOURCE_EXHAUSTED）就把批大小减半重试，
# 见 resolve_bundle_file_map。老 proxy 上多花几次探测，之后进程内沿用降下来的值；不会像以前
# 那样整表退化成逐 bundle。
_RESOLVE_CHUNK_BUNDLES = 100_000

# 减半重试的下限：再小就不如认命（每批 2500 条 ≈ 0.36MB，比原来的 4MB 预算还保守一截）。
_MIN_RESOLVE_CHUNK_BUNDLES = 2_500

# 进程内实际生效的批大小。撞上限会自降，降下来之后同进程后续批次沿用，不再重复探测。
_resolve_chunk_bundles = _RESOLVE_CHUNK_BUNDLES

# data 文件物理路径里的 bundle 分区目录：.../bundle=<N>/bundle-data-*.parquet。
# 表在 iceberg 视角是 unpartitioned（按 block_height 统计裁剪），但写入布局仍把每个
# bundle 落在独立的 bundle=N/ 目录，故可从路径反解出该文件属于哪个 bundle。
_BUNDLE_DIR_RE = re.compile(r"/bundle=(\d+)/")

# ── 原表名 → ._archive 回退 ──────────────────────────────────────────────
# 用户一律传原表名，不用区分 event/state；两种表的 S3 布局差异在 resolve 层吸收：
#   event 表：原表名的 iceberg 副本就是 bundle=N/ 布局 → 直接命中，零额外开销。
#   state 表：原表名副本是扁平全表快照（多文件、无 bundle=，按高度区间扫会命中全部
#            文件），历史版本在派生表 <表名>._archive（bundle=N/ 布局）→ 回退解析它。
# 判据用**路径形状**（命中文件是否在 /bundle=N/ 目录下）而非"是否报错"：state 表快照
# 恰好单文件时原表名不报错，但那不是 bundle 布局，按报错判会把整张当前态静默当成一个
# bundle 传给后端；按路径判则正确回退 archive。两个名字都解析失败才真正报错。
# 决策结果按表缓存（进程级）：拿到结构性证据（原名命中 bundle= 文件 / archive 派生表
# 存在）才写入，之后每 bundle 只解析一次有效名，不重复双查。
_ARCHIVE_SUFFIX = "._archive"
_effective_table_cache = {}

# archive 回退只对付**布局差异**（原表名不是 bundle= 布局 / 该派生表不存在）。链路本身出问题
# 时再去试 archive 是白试：archive 走同一条链路，同样会挂，最后拼出一条「原表名与 xxx._archive
# 都解析失败」——把真因（链路）埋在后半句的 table does not exist 里，读的人全被带偏。故这些
# 状态码直接抛原错。UNKNOWN / NOT_FOUND **不在**表里：proxy 侧「表不存在」正是 UNKNOWN 回来的，
# 那恰恰是该走 archive 回退的情形。
_TRANSPORT_ERROR_CODES = frozenset({
    "RESOURCE_EXHAUSTED",
    "UNAVAILABLE",
    "DEADLINE_EXCEEDED",
    "CANCELLED",
    "UNAUTHENTICATED",
    "PERMISSION_DENIED",
})


def _is_transport_error(e) -> bool:
    """grpc 错误里属于「链路问题」的那批（换个表名重试也没用）。非 grpc 异常一律 False。"""
    code = getattr(e, "code", None)
    if not callable(code):
        return False
    try:
        name = getattr(code(), "name", None)
    except Exception:  # noqa: BLE001 —— 拿不到状态码就按「不是链路错」处理，走原回退
        return False
    return name in _TRANSPORT_ERROR_CODES


def _resolve_with_archive_fallback(table_name: str, lo: int, hi: int) -> str:
    from blockx._bundle import NO_BUNDLE_FILE

    io = current_io()
    effective = _effective_table_cache.get(table_name)
    if effective is not None:
        return io.resolve_data_file(effective, lo, hi)

    try:
        base = io.resolve_data_file(table_name, lo, hi)
        base_err = None
    except Exception as e:  # noqa: BLE001 —— 多文件（state 快照）等，记下来试 archive
        base, base_err = None, e

    if base is not None and base != NO_BUNDLE_FILE and _BUNDLE_DIR_RE.search(base):
        _effective_table_cache[table_name] = table_name
        return base

    if base_err is not None and _is_transport_error(base_err):
        raise base_err

    # 显式传了 ._archive 名：没有再上一层的派生表，原名结果就是最终结果
    if table_name.endswith(_ARCHIVE_SUFFIX):
        if base_err is not None:
            raise base_err
        return base

    archive = table_name + _ARCHIVE_SUFFIX
    try:
        resolved = io.resolve_data_file(archive, lo, hi)
    except Exception as arch_err:  # noqa: BLE001
        if base_err is None and base == NO_BUNDLE_FILE:
            # 原表名可解析且该区间无文件、又没有 archive 派生表 → event 表空 bundle
            return NO_BUNDLE_FILE
        raise RuntimeError(
            f"{table_name} 原表名与 {archive} 都解析失败；"
            f"原表名: {base_err or f'非 bundle= 布局文件 {base}'}；archive: {arch_err}"
        ) from arch_err

    # archive 派生表存在 ⇒ state 表，此后以 archive 为准（文件或空 bundle 都是权威结果）
    _effective_table_cache[table_name] = archive
    return resolved


def resolve_chunk_count(start_bundle: int, end_bundle: int) -> int:
    """整段预解析 [start, end] 要几次 ResolveDataFiles（每张 trigger 表）。

    调用方拿它跟「逐 bundle 各解析一次」的次数比大小：两者**单次成本相同**（都是一趟
    LoadTable+PlanFiles，与区间宽窄无关），所以谁的次数少谁划算。整段连续回填时预解析小
    几个数量级；但对零散的少数几个 bundle（收尾重试），跨度仍是整段，预解析反而更贵。

    按进程内当前生效的批大小算（撞过上限自降后会变大），估的是接下来真要发几次。
    """
    span = end_bundle - start_bundle + 1
    if span <= 0:
        return 0
    return -(-span // _resolve_chunk_bundles)


def _is_msg_too_large(e) -> bool:
    """响应撑爆了链路上某一跳的 gRPC 单条消息上限（= 这批取得太宽）。

    只认状态码。RESOURCE_EXHAUSTED 偶尔也用来表示服务端限流，误判的代价只是批取小一点，
    无害；而漏判的代价是整表退化成逐 bundle，几百倍。
    """
    code = getattr(e, "code", None)
    if not callable(code):
        return False
    try:
        return getattr(code(), "name", None) == "RESOURCE_EXHAUSTED"
    except Exception:  # noqa: BLE001 —— 拿不到状态码就当不是
        return False


def resolve_bundle_file_map(table_name: str, start_bundle: int, end_bundle: int):
    """解析 [start_bundle, end_bundle] 全区间，返回 ({bundle_number: file_path}, complete)。

    对逐 bundle 各调一次 resolve 的替代：一次 resolve_data_files 拿回一大段的所有 live
    文件，再按路径里的 bundle=N 分桶。proxy 侧 Glue.ResolveDataFiles 对大 trigger 表每次都要
    LoadTable+PlanFiles（~1.5s 且并发扩展性差），一段区间一次调用同样 ~1.5s —— 于是 N 个
    bundle 的解析从 N×1.5s 降到 ceil(N/_RESOLVE_CHUNK_BUNDLES)×1.5s。

    区间按 _RESOLVE_CHUNK_BUNDLES 分批解析（见该常量），各批结果合并；bundle 号在批之间不重
    叠，合并不会互相覆盖。某一批把链路上的 gRPC 消息上限撑爆时，批大小减半重来这一批，降下来
    的值同进程后续沿用 —— 于是批大小可以按"新 proxy 的 64MB"来定，老 proxy 上也只是多探测
    几次，不会像以前那样整表退化成逐 bundle。

    返回的 map 只含解析到 bundle= 目录、且高度落在 [start, end] 内的文件。

    第二个返回值 complete 说的是**未命中该怎么解释**：
      True  —— 这一整段是在 bundle=N/ 布局下权威扫过的，map 里没有的 bundle 就是空 bundle，
               调用方直接当 NO_BUNDLE_FILE，别再逐 bundle 问一遍。稀疏表、或回填区间超出该表
               已有高度时，未命中才是常态，逐个回头问等于把整段解析退化回 N 次全表 PlanFiles。
      False —— 布局存疑：扫到的文件不在 bundle=N/ 目录下（state 快照），又没有 ._archive
               派生表可回退。此时未命中项必须交回逐 bundle 权威解析，由它给出与
               _resolve_with_archive_fallback 一致的结论（多半是报错）。

    与 resolve_bundle_file 同一套原表名→._archive 回退：原表名整段无 bundle= 命中（state
    快照 / 解析报错）时改解析 archive 派生表；两者都不可用时返回空 map 或抛错。第一批解析完
    就把有效表名记进 _effective_table_cache，后续批次只解析一个名字，不重复双查。
    """
    global _resolve_chunk_bundles
    result = {}
    complete = True
    lo_b = start_bundle
    while lo_b <= end_bundle:
        hi_b = min(lo_b + _resolve_chunk_bundles - 1, end_bundle)
        try:
            chunk, chunk_complete = _resolve_bundle_file_map_chunk(table_name, lo_b, hi_b)
        except Exception as e:  # noqa: BLE001 —— 只接「这批太宽」，其余原样抛
            if (not _is_msg_too_large(e)
                    or _resolve_chunk_bundles <= _MIN_RESOLVE_CHUNK_BUNDLES):
                raise
            _resolve_chunk_bundles = max(
                _resolve_chunk_bundles // 2, _MIN_RESOLVE_CHUNK_BUNDLES
            )
            print(
                f"[backfill] ⚠ 预解析响应撑爆链路上的 gRPC 消息上限，批大小降到 "
                f"{_resolve_chunk_bundles:,} 个 bundle 重试"
                f"（多半是 proxy 还没带 emulator 06df442 的 64MB egress 上限）",
                flush=True,
            )
            continue    # lo_b 不动，用新批大小重来这一批
        result.update(chunk)
        complete = complete and chunk_complete
        lo_b = hi_b + 1
    return result, complete


def _resolve_bundle_file_map_chunk(table_name: str, start_bundle: int, end_bundle: int):
    """resolve_bundle_file_map 的单批实现：一次 resolve_data_files + 按 bundle= 分桶。

    返回 (map, complete)，complete 的含义见 resolve_bundle_file_map。
    """
    from blockx._bundle import bundle_height_range
    lo, _ = bundle_height_range(start_bundle)
    _, hi = bundle_height_range(end_bundle)
    io = current_io()

    effective = _effective_table_cache.get(table_name)
    if effective is not None:
        # 有效表名已有结构性证据（原名命中过 bundle= / archive 派生表存在），这一段扫出
        # 什么就是什么：没扫到的 bundle 就是空 bundle，不必再逐个回头问。
        files = io.resolve_data_files(effective, lo, hi)
        return _bundle_map_from_files(effective, files, start_bundle, end_bundle)

    try:
        files = io.resolve_data_files(table_name, lo, hi)
        base_err = None
    except Exception as e:  # noqa: BLE001 —— 记下来试 archive
        files, base_err = None, e
    result, layout_ok = _bundle_map_from_files(
        table_name, files or [], start_bundle, end_bundle
    )
    if result:
        _effective_table_cache[table_name] = table_name
        return result, layout_ok

    if base_err is not None and _is_transport_error(base_err):
        raise base_err

    if table_name.endswith(_ARCHIVE_SUFFIX):
        if base_err is not None:
            raise base_err
        # 就是 archive 表本身，没有再上一层派生表可回退：空即是空
        return {}, layout_ok

    archive = table_name + _ARCHIVE_SUFFIX
    try:
        archive_files = io.resolve_data_files(archive, lo, hi)
    except Exception as arch_err:  # noqa: BLE001
        if base_err is None:
            # 原表名可读、整段无 bundle= 命中，又没有 archive 派生表。两种情形靠 layout_ok
            # 分开：一个文件都没扫到 → 区间真空，是权威结论（complete 保持 True，未命中
            # 直接当空 bundle）；扫到了文件但不在 bundle=N/ 目录 → 布局存疑
            # （layout_ok=False），交回逐 bundle 兜底给权威结论。
            return {}, layout_ok
        raise RuntimeError(
            f"{table_name} 原表名与 {archive} 都解析失败；"
            f"原表名: {base_err}；archive: {arch_err}"
        ) from arch_err

    _effective_table_cache[table_name] = archive
    return _bundle_map_from_files(archive, archive_files, start_bundle, end_bundle)


def _bundle_map_from_files(table_name, files, start_bundle, end_bundle):
    """按路径里的 bundle=N 把文件列表分桶成 {bundle: file}；重复命中同 bundle 抛错。

    返回 (map, layout_ok)。layout_ok=False 表示扫到的文件里有不在 bundle=N/ 目录下的
    （非该布局），这一段的「未命中」就不能当空 bundle 看 —— 见 resolve_bundle_file_map 的
    complete。落在 [start, end] 之外的 bundle= 文件是区间边界的正常富余项，不影响 layout_ok。
    """
    result = {}
    layout_ok = True
    for f in files:
        mo = _BUNDLE_DIR_RE.search(f)
        if mo is None:
            layout_ok = False  # 非 bundle=N/ 布局 → 交回逐 bundle 兜底
            continue
        n = int(mo.group(1))
        if not (start_bundle <= n <= end_bundle):
            continue  # 区间边界文件的富余项，忽略
        if n in result and result[n] != f:
            raise RuntimeError(
                f"{table_name} bundle={n} 当前 snapshot 命中多个 live 文件："
                f"{result[n]} / {f}"
            )
        result[n] = f
    return result, layout_ok
