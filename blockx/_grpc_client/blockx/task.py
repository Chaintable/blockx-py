"""Real 实现：通过 Coordinator 分配 + WorkerService 提交 / 等待结果.

所有连接经 UDS proxy（PROXY_SOCKET_PATH 必须设置），未设时 raise RuntimeError。

submit_and_wait 流程：
  1. CoordinatorService.ReserveWorkerSlot(task_id) → {worker_addr, slot_id}
  2. WorkerService.SubmitTask(task=TaskInput, slot_id=...) via proxy
     proxy 按 x-blockx-worker-addr header 路由到 slot 所在 pod
  3. 终态：优先 WatchTasks（推荐），否则 GetTaskResult 轮询

DTO -> proto 转换在这里完成（上层只持有 dataclass DTO，不依赖 pb2）。
"""

import os
import sys
import time

import grpc  # noqa: E402
import blockx._grpc_client as grpc_client  # noqa: F401  # pb2 path 注入

import blockx_pb2  # noqa: E402
import blockx_pb2_grpc  # noqa: E402
import coordinator_pb2  # noqa: E402
import coordinator_pb2_grpc  # noqa: E402
import bundle_coordinator_pb2  # noqa: E402
import bundle_coordinator_pb2_grpc  # noqa: E402

from blockx._grpc_client import connection  # noqa: E402

DEFAULT_TTL_MS = 30_000
DEFAULT_POLL_INTERVAL = 1.0
DEFAULT_RESERVE_TIMEOUT = 30.0
DEFAULT_RESERVE_RETRY_INTERVAL = 0.1

# 等 slot 期间的"还在排队"提示。抢不到 slot 是常态不是故障（集群满了就得排队），但一直没动静
# 又必须让用户知道 —— 实测过一次 bundle 集群被占满：coordinator 1ms 就回，回的全是
# RESOURCE_EXHAUSTED，150s 只漏出 6 个 slot。那种时候这行提示是唯一的线索，所以第一条不能太晚。
# 治噪音靠另外两条规则（原先是"每 60s 每协程一行"，几百个协程排队时刷屏）：
#   1. 间隔递增：第一条等满 RESERVE_WARN_FIRST_S，之后每打一条就翻倍，封顶 RESERVE_WARN_MAX_S。
#      满一小时约 7 行，而不是 480 行。
#   2. 按集群全局去重：这行说的是"集群满了"，是集群的事不是某个 task 的事 —— 多少协程一起等，
#      到点也只由撞上的那一个打一行。
RESERVE_WARN_FIRST_S = float(os.environ.get("BLOCKX_RESERVE_WARN_S", "60"))
RESERVE_WARN_MAX_S = float(os.environ.get("BLOCKX_RESERVE_WARN_MAX_S", "900"))
# 间隔下限：first 被调成 0（"立刻告诉我"）时，只该让第一条来得早，不该退化成每次重试
# 都打 —— 退避是 0.1s 一次的。
RESERVE_WARN_MIN_INTERVAL_S = 1.0

# cluster -> [下一条允许打印的时刻(monotonic), 当前间隔]。sync / async 两条路共用这一份，
# 所以时钟统一用 time.monotonic()（不用 loop.time()，两者 epoch 不保证一致）。
_reserve_warn_state = {}


def _maybe_warn_waiting(cluster: str, waited_s: float,
                        first: float = None, cap: float = None) -> None:
    """按集群全局节流地打一行"还在排队"；调用方只管报自己连续等了多久。"""
    first = RESERVE_WARN_FIRST_S if first is None else first
    cap = RESERVE_WARN_MAX_S if cap is None else cap
    if waited_s < first:            # 自己还没等够，先不吭声
        return
    now = time.monotonic()
    start = max(first, RESERVE_WARN_MIN_INTERVAL_S)
    due, interval = _reserve_warn_state.get(cluster, (0.0, start))
    if due and now - due > 2 * cap:  # 上次提示是很久以前的事了，重新从头起算
        due, interval = 0.0, start
    if now < due:
        return
    _reserve_warn_state[cluster] = (now + interval, min(interval * 2, cap))
    print(f"[reserve] 排队等 slot 中：{cluster} 集群暂时没有空闲 slot，已等 "
          f"{int(waited_s)}s。这是正常排队不是错误，会一直重试；若长时间不动，"
          f"多半是后端算力被占满，需要扩容。", file=sys.stderr)


# submit 的 timeout 现在是「任务在 worker 上的执行上限」（秒）→ TaskInput.task_timeout_ms，
# 由 worker enforce（到点 kill、返回 TIMED_OUT），不再是「客户端等多久」。
# 客户端自己仍需一个等待上限，纯防 proxy/worker 异常时 SDK 永久挂死：SDK 走本地 UDS proxy，
# gRPC keepalive 探不到上游死连接，app 层 deadline 是唯一防挂手段，所以不能无限等。
#   - 有执行上限 T：客户端等 T + GRACE —— 留出 worker kill→发终态→过 proxy 的时间，让 worker 的
#     TIMED_OUT 终态赢过客户端超时（否则拿不到干净的失败结果，只剩难看的 TimeoutError）。
#   - 无执行上限（task_timeout_ms=0 走 worker 默认，SDK 不知其值）：退回固定 CEILING。
CLIENT_WAIT_GRACE = 30.0
CLIENT_WAIT_CEILING = float(os.environ.get("BLOCKX_TASK_CLIENT_WAIT_CEILING", "3600"))

_TERMINAL_STATES = {"SUCCEEDED", "FAILED"}


# ---------- proto helpers ----------

def _to_proto_task_input(dto, task_timeout_ms: int = 0) -> "blockx_pb2.TaskInput":
    fcc = blockx_pb2.FunctionCallConfig(
        type=getattr(dto.function_call_config, "type", "") or "",
        config=getattr(dto.function_call_config, "config", b"") or b"",
    )
    rh = blockx_pb2.ResultHandler(
        type=getattr(dto.result_handler, "type", "") or "",
        config=getattr(dto.result_handler, "config", b"") or b"",
    )
    return blockx_pb2.TaskInput(
        task_id=dto.task_id,
        function_call_config=fcc,
        result_handler=rh,
        task_timeout_ms=int(task_timeout_ms or 0),  # 0 = worker 默认
    )


# ---------- coordinator ----------

# 两套 coordinator：block 走原 CoordinatorService，bundle 走独立的 BundleCoordinatorService。
# 二者请求/响应消息体一致，只有 gRPC service 身份（method path）不同 —— proxy 挂在同一个
# UDS 上按 method path 把请求分流到 block / bundle 两个后端集群（见 bundle_coordinator.proto）。
# 所以同一个 coordinator_channel() 即可，选哪个 stub 就是选哪个集群。worker 侧不受影响：
# bundle coordinator 返回的 worker_addr 本就是 bundle 集群的 pod，后续 worker RPC 靠
# x-blockx-worker-addr 直连过去。
CLUSTER_BLOCK = "block"
CLUSTER_BUNDLE = "bundle"
_COORDINATOR_STUBS = {
    CLUSTER_BLOCK: (coordinator_pb2_grpc.CoordinatorServiceStub,
                    coordinator_pb2.ReserveWorkerSlotRequest),
    CLUSTER_BUNDLE: (bundle_coordinator_pb2_grpc.BundleCoordinatorServiceStub,
                     bundle_coordinator_pb2.ReserveWorkerSlotRequest),
}


def reserve_worker_slot(task_id: str,
                        timeout: float = DEFAULT_RESERVE_TIMEOUT,
                        retry_interval: float = DEFAULT_RESERVE_RETRY_INTERVAL,
                        cluster: str = CLUSTER_BLOCK):
    """连 coordinator 获取 (worker_addr, slot_id)。

    **slot 耗尽是【暂时】状态**——正在跑的任务会陆续完成、释放 slot——coordinator 用两种方式
    表达：空 `slot_id`，或 `RESOURCE_EXHAUSTED`（实测：抢满后第 N 次直接返回这个错误码）。对这
    两种**一直退避重试、不受 `timeout` 约束**（backfill 的 reserve 因此不会因"一时抢不到"失败，
    任务/整段 backfill 多长都无所谓）。只有**别的错误**（coordinator 真出问题）才在 `timeout`
    内有限重试、超时后 raise。

    等 slot 期间往 stderr 打"还在排队"，节流规则见 _maybe_warn_waiting，免得"无限退避"
    看着像卡死。

    cluster: CLUSTER_BLOCK 走 CoordinatorService，CLUSTER_BUNDLE 走 BundleCoordinatorService
             （proxy 按 gRPC method path 分流到对应集群）。
    """
    try:
        stub_cls, request_cls = _COORDINATOR_STUBS[cluster]
    except KeyError:
        raise ValueError(
            f"unknown cluster {cluster!r}; expected one of {sorted(_COORDINATOR_STUBS)}"
        )
    stub = stub_cls(connection.coordinator_channel())
    deadline = time.monotonic() + timeout
    last_err = None
    waiting_since = None
    while True:
        transient = False
        try:
            resp = stub.ReserveWorkerSlot(request_cls(task_id=task_id))
            if resp.slot_id:
                return resp
            transient = True  # 空 slot_id = 暂时没 slot
        except grpc.RpcError as e:
            if e.code() == grpc.StatusCode.RESOURCE_EXHAUSTED:
                transient = True  # slot 占满 = 暂时（任务完成会释放）
            else:
                last_err = e
        except Exception as e:  # noqa: BLE001
            last_err = e

        if transient:
            # slot 耗尽 → 无限退避，不看 deadline
            now = time.monotonic()
            if waiting_since is None:
                waiting_since = now
            _maybe_warn_waiting(cluster, now - waiting_since)
        else:
            # 非暂时错误 → 在 timeout 内有限重试，超时 raise
            waiting_since = None
            if time.monotonic() >= deadline:
                if last_err is not None:
                    raise last_err
                raise TimeoutError(f"reserve slot timeout for task {task_id}")
        time.sleep(retry_interval)


# ---------- worker ----------

def submit_task(task_input, slot_id: str,
                rpc_timeout: float = 10.0, slot_worker_addr: str = None):
    """提交 task 到 worker via proxy。

    slot_worker_addr: coordinator 返回的 slot.worker_addr（slot 所在 pod 的集群内网地址），
                      经 x-blockx-worker-addr header 透传，proxy 据此路由到该 pod。
    """
    stub = blockx_pb2_grpc.WorkerServiceStub(connection.worker_channel())
    proto_task = task_input if not hasattr(task_input, "function_call_config") or \
        isinstance(task_input, blockx_pb2.TaskInput) else _to_proto_task_input(task_input)
    return stub.SubmitTask(
        blockx_pb2.SubmitTaskRequest(task=proto_task, slot_id=slot_id),
        timeout=rpc_timeout,
        metadata=connection.worker_route_metadata(slot_worker_addr),
    )


def get_task_result(task_id: str,
                    rpc_timeout: float = 5.0, slot_worker_addr: str = None):
    stub = blockx_pb2_grpc.WorkerServiceStub(connection.worker_channel())
    return stub.GetTaskResult(
        blockx_pb2.GetTaskResultRequest(task_id=task_id),
        timeout=rpc_timeout,
        metadata=connection.worker_route_metadata(slot_worker_addr),
    )


def watch_tasks(task_ids, rpc_timeout: float = None, slot_worker_addr: str = None):
    stub = blockx_pb2_grpc.WorkerServiceStub(connection.worker_channel())
    req = blockx_pb2.WatchTasksRequest(task_ids=list(task_ids))
    return stub.WatchTasks(
        req, timeout=rpc_timeout,
        metadata=connection.worker_route_metadata(slot_worker_addr),
    )


# ---------- high-level submit_and_wait ----------

def submit_and_wait(task_input,
                    poll_interval: float = DEFAULT_POLL_INTERVAL,
                    timeout: float = None,
                    ttl_ms: int = DEFAULT_TTL_MS,
                    use_watch: bool = True,
                    cluster: str = CLUSTER_BLOCK):
    """三段：Coordinator.ReserveWorkerSlot → Worker.SubmitTask → Watch/Poll。

    所有连接经 UDS proxy（PROXY_SOCKET_PATH 必须设置）。
    proxy 按 x-blockx-worker-addr header 把 worker RPC 路由到 slot 所在 pod。

    timeout：任务在 worker 上的执行上限（秒）→ TaskInput.task_timeout_ms，由 worker enforce；
    None/<=0 用 worker 默认。客户端等待由此派生（见 CLIENT_WAIT_*），不单独暴露。

    cluster：抢 slot 走哪套 coordinator（CLUSTER_BLOCK / CLUSTER_BUNDLE），只影响
    ReserveWorkerSlot；worker 段仍按 slot.worker_addr 路由，不受影响。
    """
    task_id = task_input.task_id

    # timeout = 执行上限（秒）→ wire 的 task_timeout_ms（ms）；None/<=0 → 0＝worker 默认。
    task_timeout_ms = int(timeout * 1000) if timeout and timeout > 0 else 0
    # 客户端等待兜底：有执行上限用 T+grace，否则退回 ceiling（见常量注释）。
    client_wait = (timeout + CLIENT_WAIT_GRACE) if timeout and timeout > 0 else CLIENT_WAIT_CEILING

    # 抢 slot 是控制面开销，用它自己的 DEFAULT_RESERVE_TIMEOUT，不复用执行上限。
    slot = reserve_worker_slot(task_id, cluster=cluster)
    if not slot.worker_addr:
        raise RuntimeError(
            f"coordinator returned empty worker_addr for slot {slot.slot_id}, "
            f"task {task_id}; cannot route worker RPCs to the correct pod"
        )
    slot_id = slot.slot_id
    # slot.worker_addr 是 slot 所在 pod 的集群内网地址，经 x-blockx-worker-addr header
    # 透传给 proxy，由 proxy 直连到该 pod（避免 ELB 轮询打到别的 pod 触发
    # FAILED_PRECONDITION "slot not in ALLOCATED state"）。
    slot_worker_addr = slot.worker_addr

    proto_task = _to_proto_task_input(task_input, task_timeout_ms=task_timeout_ms)
    submit_task(proto_task, slot_id, slot_worker_addr=slot_worker_addr)

    deadline = time.monotonic() + client_wait

    if use_watch:
        try:
            for upd in watch_tasks([task_id], rpc_timeout=client_wait,
                                    slot_worker_addr=slot_worker_addr):
                if upd.error:
                    raise RuntimeError(f"task {task_id} unknown to worker: {upd.error}")
                if upd.is_terminal or upd.state in _TERMINAL_STATES:
                    return _adapt_update_to_get_result(upd)
            # 流意外结束，落到轮询兜底
        except grpc.RpcError:
            # gRPC 传输层错误（连接断开/超时等）→ fallback 到 get_task_result 轮询。
            # 业务语义错误（RuntimeError）放行，让调用方直接看到。
            pass

    while True:
        resp = get_task_result(task_id, slot_worker_addr=slot_worker_addr)
        state = getattr(resp, "state", "")
        if resp.HasField("result") or state in _TERMINAL_STATES:
            return resp
        if time.monotonic() >= deadline:
            exec_desc = f"{timeout:.0f}s" if timeout and timeout > 0 else "worker default"
            raise TimeoutError(
                f"client gave up after {client_wait:.0f}s waiting for task {task_id} result "
                f"(exec limit={exec_desc}; task may still be terminating on worker)"
            )
        time.sleep(poll_interval)


def _adapt_update_to_get_result(upd) -> "blockx_pb2.GetTaskResultResponse":
    """把 TaskUpdate 包成 GetTaskResultResponse 让上层只用一种结构."""
    resp = blockx_pb2.GetTaskResultResponse(
        task_id=upd.task_id,
        state=upd.state,
    )
    if upd.HasField("result"):
        resp.result.CopyFrom(upd.result)
    return resp
