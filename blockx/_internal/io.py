"""bundle 回填的对外 IO 边界 —— 唯一一层「连接 / 外部资源」代码。

设计目的：把所有 boto3 / pyiceberg / AWS 调用收拢到这一层。业务模块
（spark_submit / call_config / backfill）只调 ``current_io().<op>(...)``，**绝不**直接
碰 boto3 / pyiceberg。发布环境整层切到走 UDS 的 Go proxy 服务时，只需通过
``PROXY_SOCKET_PATH`` 选择 _ProxyIO，其余业务代码零改动。

操作集 = Go proxy 服务要实现的**最小契约**（每个对应一项现有功能）：

  resolve_data_file(table, lo_height, hi_height) -> str   # iceberg/Glue：按区块高度区间命中当前 snapshot 的唯一 data 文件
  put_object(uri, data: bytes)                 # 写临时文件（runner.py / query.sql）
  list_objects(prefix_uri) -> list[str]        # 列 spark 输出目录（读 S3，返回 s3:// uri）
  delete_prefix(prefix_uri)                    # 删 staging 目录（清理）
  submit_spark_job(name, entry_point_uri, args) -> job_id   # EMR-on-EKS 提交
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

# ── EMR-on-EKS 提交所需的 infra 常量（从 spark_submit 迁来，属「连接配置」非业务） ──
# 沿用已验证的冒烟配方（2026-06-10，job 000000037lh440ok2ct COMPLETED）。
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

# 切到 proxy 实现的 env；不设则用 LocalIO。
# 与 blockdb / blockx gRPC 主链路统一用同一个 PROXY_SOCKET_PATH：emulator-proxy 是单个 UDS
# 上按 gRPC 方法路径多路复用所有 service（blockdb / blockx / S3 / EMRContainers / Glue），
# 所以一个 socket、一个开关即可全切。bundle 这层走 S3/EMR/Glue 三个「操作级」service。
_PROXY_ENV = "PROXY_SOCKET_PATH"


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

    def put_object(self, uri: str, data: bytes) -> None:
        raise NotImplementedError

    def list_objects(self, prefix_uri: str) -> list:
        raise NotImplementedError

    def delete_prefix(self, prefix_uri: str) -> None:
        raise NotImplementedError

    def submit_spark_job(self, name: str, entry_point_uri: str, args) -> str:
        raise NotImplementedError

    def describe_job(self, job_id: str) -> dict:
        raise NotImplementedError

    def cancel_job(self, job_id: str) -> None:
        raise NotImplementedError


class _LocalIO(BundleIO):
    """dev 形态：直接 boto3 / pyiceberg，凭 dev 机 instance role 的 Glue+S3+EMR 权限。

    boto3 client 懒建（构造本对象不触发 boto3/pyiceberg import，便于无依赖环境下 import）。
    """

    def __init__(self):
        self._s3 = None
        self._emr = None

    def _s3c(self):
        if self._s3 is None:
            import boto3
            self._s3 = boto3.client("s3", region_name=_region())
        return self._s3

    def _emrc(self):
        if self._emr is None:
            import boto3
            self._emr = boto3.client("emr-containers", region_name=_region())
        return self._emr

    def resolve_data_file(self, table_name, lo_height, hi_height):
        # 本地后端在 iceberg.py（单测直接打它 + monkeypatch；故按模块属性 call-time 取）
        from blockx._internal import iceberg
        return iceberg.resolve_data_file(table_name, lo_height, hi_height)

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

    def submit_spark_job(self, name, entry_point_uri, args):
        resp = self._emrc().start_job_run(
            name=name,
            virtualClusterId=_VIRTUAL_CLUSTER,
            executionRoleArn=_EXECUTION_ROLE,
            releaseLabel=_RELEASE_LABEL,
            jobDriver={
                "sparkSubmitJobDriver": {
                    "entryPoint": entry_point_uri,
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

    def describe_job(self, job_id):
        jr = self._emrc().describe_job_run(
            virtualClusterId=_VIRTUAL_CLUSTER, id=job_id
        )["jobRun"]
        reason = f"{jr.get('failureReason', '')} {jr.get('stateDetails', '')}".strip()
        return {"state": jr["state"], "reason": reason}

    def cancel_job(self, job_id):
        self._emrc().cancel_job_run(virtualClusterId=_VIRTUAL_CLUSTER, id=job_id)


class _ProxyIO(BundleIO):
    """经 UDS 打到 Go proxy 服务（emulator-proxy）的 gRPC 客户端。

    proxy 暴露三个 gRPC service：S3（put/list/delete）、EMRContainers（start/describe/
    cancel）、Glue（ResolveDataFiles）。部署配置都在 proxy 侧（bucket 经 s3:// uri 传，EMR
    cluster/role/image/log 硬编码，iceberg namespace 经 ICEBERG_NAMESPACE 启动配置），SDK
    只发每调用数据 + spark_submit_parameters（含 iceberg --packages，proxy 原样转发）。方法
    签名与 _LocalIO 完全一致，业务侧切换零改动——7 个 op 全覆盖。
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
            self._chan = grpc.insecure_channel(f"unix:{self._sock}")
            self._s3 = s3_pb2_grpc.S3Stub(self._chan)
            self._emr = emr_containers_pb2_grpc.EMRContainersStub(self._chan)
            self._glue = glue_pb2_grpc.GlueStub(self._chan)
        return self._s3, self._emr

    def resolve_data_file(self, table_name, lo_height, hi_height):
        # proxy 侧 Glue.ResolveDataFiles = _load_table + scan(block_height 区间).plan_files()，
        # 回 file_paths 列表；0/1/>1 的语义判定在 SDK 这边（与 _LocalIO/iceberg.py 一致）。
        # namespace 是 proxy 启动配置（ICEBERG_NAMESPACE），不经 wire 传。
        from blockx._internal._proxy_grpc import glue_pb2
        from blockx._bundle import NO_BUNDLE_FILE
        self._stubs()
        resp = self._glue.ResolveDataFiles(
            glue_pb2.ResolveDataFilesRequest(
                table_name=table_name,
                low_block_height=lo_height,
                high_block_height=hi_height,
            )
        )
        files = list(resp.file_paths)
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

    def submit_spark_job(self, name, entry_point_uri, args):
        from blockx._internal._proxy_grpc import emr_containers_pb2 as e
        _, emr = self._stubs()
        resp = emr.StartJobRun(
            e.StartJobRunRequest(
                name=name,
                spark_submit_job_driver=e.SparkSubmitJobDriver(
                    entry_point=entry_point_uri,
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
    """
    from blockx._bundle import bundle_height_range
    lo, hi = bundle_height_range(bundle_number)
    return current_io().resolve_data_file(table_name, lo, hi)
