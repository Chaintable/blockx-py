"""task.py 的异步孪生（grpc.aio）——回填的提交路径用。

和同步版一模一样的三段：ReserveWorkerSlot → SubmitTask → WatchTasks/轮询，一样的退避与
超时语义，区别只有两处：
  1. 用 grpc.aio 的 stub 和 `await`，`time.sleep` 换成 `await asyncio.sleep` —— 一个在飞
     task 占一个协程而不是一个线程，所以并发不再撞容器的线程/pid 额度；
  2. reserve 和「submit + 等结果」拆成两个函数（`reserve_slot` / `run_on_slot`），让上层
     能只给 reserve 加闸（见 blockx/_async_engine.py 的 SlotGate）：抢 slot 是唯一该限流的
     动作，抢到之后的等待纯粹是挂着，不需要限。

proto 转换、常量、终态判断全部复用同步版（task.py），避免两份定义漂移。
"""

import asyncio
import sys

import grpc

from blockx._grpc_client import connection
from blockx._grpc_client.blockx.task import (  # 复用同步版的定义，别再写一遍
    CLIENT_WAIT_CEILING,
    CLIENT_WAIT_GRACE,
    CLUSTER_BLOCK,
    CLUSTER_BUNDLE,  # noqa: F401  —— 转出给上层用
    DEFAULT_POLL_INTERVAL,
    DEFAULT_RESERVE_RETRY_INTERVAL,
    DEFAULT_RESERVE_TIMEOUT,
    DEFAULT_TTL_MS,
    _COORDINATOR_STUBS,
    _TERMINAL_STATES,
    _adapt_update_to_get_result,
    _to_proto_task_input,
)

import blockx_pb2          # noqa: E402  （task.py 已注入 pb2 路径）
import blockx_pb2_grpc     # noqa: E402


class _NullGate:
    """不限流也不记数的默认闸门（上层没传 gate 时用）。"""

    def reserving(self):
        return self

    def running(self):
        return self

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False


NULL_GATE = _NullGate()


# ---------- coordinator ----------

async def reserve_slot(task_id: str,
                       timeout: float = DEFAULT_RESERVE_TIMEOUT,
                       retry_interval: float = DEFAULT_RESERVE_RETRY_INTERVAL,
                       cluster: str = CLUSTER_BLOCK):
    """连 coordinator 拿 (worker_addr, slot_id)；语义与同步版 reserve_worker_slot 完全一致。

    **slot 耗尽是【暂时】状态**（空 slot_id 或 RESOURCE_EXHAUSTED）→ 一直退避重试、不受
    `timeout` 约束；只有别的错误（coordinator 真出问题）才在 `timeout` 内有限重试、超时 raise。
    等 slot 期间每 ~60s 打一行 stderr，免得"无限退避"看着像卡死。
    """
    try:
        stub_cls, request_cls = _COORDINATOR_STUBS[cluster]
    except KeyError:
        raise ValueError(
            f"unknown cluster {cluster!r}; expected one of {sorted(_COORDINATOR_STUBS)}"
        )
    stub = stub_cls(connection.coordinator_channel_async())
    deadline = asyncio.get_running_loop().time() + timeout
    last_err = None
    waiting_since = None
    last_warn = 0.0
    while True:
        transient = False
        try:
            resp = await stub.ReserveWorkerSlot(request_cls(task_id=task_id))
            if resp.slot_id:
                return resp
            transient = True  # 空 slot_id = 暂时没 slot
        except grpc.RpcError as e:
            if e.code() == grpc.StatusCode.RESOURCE_EXHAUSTED:
                transient = True  # slot 占满 = 暂时（任务完成会释放）
            else:
                last_err = e
        except asyncio.CancelledError:
            raise
        except Exception as e:  # noqa: BLE001
            last_err = e

        now = asyncio.get_running_loop().time()
        if transient:
            # slot 耗尽 → 无限退避，不看 deadline
            if waiting_since is None:
                waiting_since = now
                last_warn = now  # 从现在起算，等满 ~60s 才第一次提示
            elif now - last_warn >= 60.0:
                last_warn = now
                print(f"[reserve] 仍在等 slot（{cluster} 集群 slot 占满，已等 "
                      f"{int(now - waiting_since)}s，继续退避）", file=sys.stderr)
        else:
            # 非暂时错误 → 在 timeout 内有限重试，超时 raise
            waiting_since = None
            if now >= deadline:
                if last_err is not None:
                    raise last_err
                raise TimeoutError(f"reserve slot timeout for task {task_id}")
        await asyncio.sleep(retry_interval)


# ---------- worker ----------

async def submit_task(task_input, slot_id: str,
                      rpc_timeout: float = 10.0, slot_worker_addr: str = None):
    """提交 task 到 worker via proxy（slot_worker_addr 经 header 让 proxy 路由到该 pod）。"""
    stub = blockx_pb2_grpc.WorkerServiceStub(connection.worker_channel_async())
    return await stub.SubmitTask(
        blockx_pb2.SubmitTaskRequest(task=task_input, slot_id=slot_id),
        timeout=rpc_timeout,
        metadata=connection.worker_route_metadata(slot_worker_addr),
    )


async def get_task_result(task_id: str,
                          rpc_timeout: float = 5.0, slot_worker_addr: str = None):
    stub = blockx_pb2_grpc.WorkerServiceStub(connection.worker_channel_async())
    return await stub.GetTaskResult(
        blockx_pb2.GetTaskResultRequest(task_id=task_id),
        timeout=rpc_timeout,
        metadata=connection.worker_route_metadata(slot_worker_addr),
    )


def watch_tasks(task_ids, rpc_timeout: float = None, slot_worker_addr: str = None):
    """返回 server-streaming call（用 `async for` 消费；调用方负责 cancel）。"""
    stub = blockx_pb2_grpc.WorkerServiceStub(connection.worker_channel_async())
    return stub.WatchTasks(
        blockx_pb2.WatchTasksRequest(task_ids=list(task_ids)),
        timeout=rpc_timeout,
        metadata=connection.worker_route_metadata(slot_worker_addr),
    )


# ---------- 提交 + 等结果 ----------

async def run_on_slot(task_input, slot,
                      poll_interval: float = DEFAULT_POLL_INTERVAL,
                      timeout: float = None,
                      use_watch: bool = True):
    """已经抢到 slot 之后的两段：SubmitTask → WatchTasks（断了退回轮询）。

    timeout：任务在 worker 上的执行上限（秒）→ TaskInput.task_timeout_ms，由 worker enforce；
    None/<=0 用 worker 默认。客户端自己的等待上限由此派生（见 task.py 的 CLIENT_WAIT_*）。
    """
    task_id = task_input.task_id
    if not slot.worker_addr:
        raise RuntimeError(
            f"coordinator returned empty worker_addr for slot {slot.slot_id}, "
            f"task {task_id}; cannot route worker RPCs to the correct pod"
        )
    slot_worker_addr = slot.worker_addr

    task_timeout_ms = int(timeout * 1000) if timeout and timeout > 0 else 0
    client_wait = (timeout + CLIENT_WAIT_GRACE) if timeout and timeout > 0 else CLIENT_WAIT_CEILING

    proto_task = _to_proto_task_input(task_input, task_timeout_ms=task_timeout_ms)
    await submit_task(proto_task, slot.slot_id, slot_worker_addr=slot_worker_addr)

    deadline = asyncio.get_running_loop().time() + client_wait

    if use_watch:
        call = watch_tasks([task_id], rpc_timeout=client_wait,
                           slot_worker_addr=slot_worker_addr)
        try:
            async for upd in call:
                if upd.error:
                    raise RuntimeError(f"task {task_id} unknown to worker: {upd.error}")
                if upd.is_terminal or upd.state in _TERMINAL_STATES:
                    return _adapt_update_to_get_result(upd)
            # 流意外结束，落到轮询兜底
        except grpc.RpcError:
            # 传输层错误（连接断开/超时等）→ 退回 GetTaskResult 轮询。
            # 业务语义错误（RuntimeError）放行，让调用方直接看到。
            pass
        finally:
            call.cancel()   # 提前 return / 出错时不要把流挂在那儿（协程模型下没人替我们收）

    while True:
        resp = await get_task_result(task_id, slot_worker_addr=slot_worker_addr)
        state = getattr(resp, "state", "")
        if resp.HasField("result") or state in _TERMINAL_STATES:
            return resp
        if asyncio.get_running_loop().time() >= deadline:
            exec_desc = f"{timeout:.0f}s" if timeout and timeout > 0 else "worker default"
            raise TimeoutError(
                f"client gave up after {client_wait:.0f}s waiting for task {task_id} result "
                f"(exec limit={exec_desc}; task may still be terminating on worker)"
            )
        await asyncio.sleep(poll_interval)


async def submit_and_wait(task_input,
                          poll_interval: float = DEFAULT_POLL_INTERVAL,
                          timeout: float = None,
                          ttl_ms: int = DEFAULT_TTL_MS,
                          use_watch: bool = True,
                          cluster: str = CLUSTER_BLOCK,
                          gate=None):
    """三段合一：抢 slot → 提交 → 等终态（同步版 submit_and_wait 的异步孪生）。

    gate: 只给「抢 slot」这一段限流/记数的闸门（见 _async_engine.SlotGate）；None = 不限。
          抢到之后的等待不占闸门 —— 在飞数量因此自然等于"后端此刻给得出的 slot 数"。
    """
    gate = gate if gate is not None else NULL_GATE
    async with gate.reserving():
        slot = await reserve_slot(task_input.task_id, cluster=cluster)
    async with gate.running():
        return await run_on_slot(task_input, slot, poll_interval=poll_interval,
                                 timeout=timeout, use_watch=use_watch)
