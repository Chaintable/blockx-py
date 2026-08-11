"""TaskBuilder / Task / TaskResult.

调用流程见 docs/blockx-grpc-tutorial.md：
  1. Coordinator.ReserveWorkerSlot(task_id) → {worker_addr, slot_id}
  2. Worker.SubmitTask(task=TaskInput, slot_id=...)  at worker_addr
  3. Worker.WatchTasks([task_id])（推荐）或 GetTaskResult 轮询直到 terminal

新版 proto TaskInput 只有 {task_id, function_call_config, result_handler}；
chain_id / block_info 已下沉到 functionCallConfig.config 与 resultHandler.config。

对外 TaskResult 字段：
    .task_result.success     bool
    .task_result.failure_code str
    .handler_result          dict | list | bytes | None  —— resultHandler 的 plugin payload
    .error                   str | None
    .raw                     原始响应（GetTaskResultResponse / 适配的 TaskUpdate）
"""

import json
import uuid
from dataclasses import dataclass, field
from typing import Optional, Any

from blockx._grpc_client import blockx as _client

from blockx._call_config import (
    BlockTableCallConfig,
    CallListCallConfig,
    BlockBundleCallConfig,
)
from blockx._handler import BlockWriteHandler


# 服务端 plugin_name 通常 == handler.to_proto_type()。匹配不到回退第一条非空 plugin。
# 兜底常量给老调用方留：当 task 没 handler 时用这个匹配。
_HANDLER_PLUGIN_NAME = "BlockWriteResultHandler"


@dataclass
class _ConfigDTO:
    type: str = ""
    config: bytes = b""


@dataclass
class TaskInputDTO:
    """Python 侧 TaskInput；real 路径在 grpc_client 层转 proto."""
    task_id: str = ""
    function_call_config: _ConfigDTO = field(default_factory=_ConfigDTO)
    result_handler: _ConfigDTO = field(default_factory=_ConfigDTO)


@dataclass
class _TaskResultView:
    """Wrapper around proto/mock TaskResult exposing `.success`."""
    success: bool = False
    failure_code: str = ""
    retryable: bool = False


class TaskResult:
    def __init__(self, task_result: _TaskResultView, handler_result: Any,
                 error: Optional[str], raw: Any):
        self.task_result = task_result
        self.handler_result = handler_result
        self.error = error
        self.raw = raw


def _decode_payload(payload):
    if isinstance(payload, (bytes, bytearray)) and payload:
        try:
            return json.loads(payload.decode("utf-8"))
        except (UnicodeDecodeError, ValueError):
            return bytes(payload)
    return payload or None


def _parse_response(resp, handler_plugin_name: str) -> TaskResult:
    inner = getattr(resp, "result", None)
    if inner is None:
        return TaskResult(
            task_result=_TaskResultView(success=False),
            handler_result=None,
            error="no_result",
            raw=resp,
        )

    success = bool(getattr(inner, "success", False))
    exec_res = getattr(inner, "execute_result", None)
    failure_code = getattr(exec_res, "failure_code", "") if exec_res else ""
    retryable = bool(getattr(exec_res, "retryable", False)) if exec_res else False
    plugins = list(getattr(exec_res, "plugin_results", []) or []) if exec_res else []

    handler_result = None
    for p in plugins:
        if getattr(p, "plugin_name", "") == handler_plugin_name:
            handler_result = _decode_payload(getattr(p, "result", b""))
            break
    if handler_result is None and plugins:
        handler_result = _decode_payload(getattr(plugins[0], "result", b""))

    return TaskResult(
        task_result=_TaskResultView(
            success=success, failure_code=failure_code, retryable=retryable,
        ),
        handler_result=handler_result,
        error=failure_code or None,
        raw=resp,
    )


# bundle 集群的 worker 只注册了 BlockBundleWrite / TableUpserts 两个 plugin（见 blockx
# cmd/bundle_worker/main.go 的 profile 白名单），ReturnValue 只有 block 集群有。
BLOCK_ONLY_HANDLERS = frozenset({"ReturnValueResultHandler"})


def handler_proto_type(handler) -> str:
    """handler 的 resultHandler.type；handler 为 None 或模板类（无 to_proto_type）返回 ""。"""
    to_proto_type = getattr(handler, "to_proto_type", None)
    return to_proto_type() if to_proto_type is not None else ""


def _route_cluster(call_config, handler=None) -> str:
    """按 task 的 handler / config 类型判断落哪个后端集群（block / bundle）。

    blockx 有两套 coordinator：block（原集群，实时 / 单块）与 bundle（backfill 集群，独立
    部署）；proxy 按 gRPC method path 分流（见 blockx/_grpc_client/blockx/task.py 的
    CLUSTER_*）。

    **handler 先判**：bundle 集群的 worker 只注册了写表那两个 plugin，
    ReturnValueResultHandler 落过去必挂 —— 而且不是提交时被拒，是所有 call 都算完了才在
    writer 阶段报 "plugin not registered"，白烧一遍算力。所以「要把结果取回客户端」的 task
    一律走 block，哪怕 config 是 CallList。

      - handler 在 BLOCK_ONLY_HANDLERS 里          -> block（结果回传客户端）
      - BlockTableCallConfig                       -> block（实时 / 单块）
      - CallListCallConfig / BlockBundleCallConfig  -> bundle（回填 / 离线批处理）
      - 其它 / 未知 config                         -> bundle（默认按 backfill 处理）
    """
    if handler_proto_type(handler) in BLOCK_ONLY_HANDLERS:
        return "block"
    if isinstance(call_config, BlockTableCallConfig):
        return "block"
    if isinstance(call_config, (CallListCallConfig, BlockBundleCallConfig)):
        return "bundle"
    return "bundle"


class Task:
    def __init__(self, call_config, handler):
        """call_config / handler 鸭子类型：要求 to_proto_type() / to_proto_config()。

        典型组合：
          - 实时：BlockTableCallConfig + BlockWriteHandler
          - 单发取结果：CallListCallConfig + ReturnValueResultHandler（走 block 集群，
            见 _route_cluster）
          - 回填：BlockBundleCallConfig + BlockBundleWriteResultHandler / TableUpsertsResultHandler
        """
        # task_id 由 SDK 内部生成；不暴露给用户. 每次 build 都是新 uuid.
        self.call_config = call_config
        self.handler = handler
        self.task_id = uuid.uuid4().hex

    def to_dict(self) -> dict:
        d = {"task_id": self.task_id}
        if self.call_config is not None:
            d["functionCallConfig"] = {
                "type": self.call_config.to_proto_type(),
                "config": self.call_config.to_dict(),
            }
        if self.handler is not None:
            d["resultHandler"] = {
                "type": self.handler.to_proto_type(),
                "config": self.handler.to_dict(),
            }
        return d

    def _to_dto(self) -> TaskInputDTO:
        fcc = _ConfigDTO(
            type=self.call_config.to_proto_type() if self.call_config else "",
            config=self.call_config.to_proto_config() if self.call_config else b"",
        )
        rh = _ConfigDTO(
            type=self.handler.to_proto_type() if self.handler else "",
            config=self.handler.to_proto_config() if self.handler else b"",
        )
        return TaskInputDTO(
            task_id=self.task_id,
            function_call_config=fcc,
            result_handler=rh,
        )

    def submit(self, poll_interval: Optional[float] = None,
               timeout: Optional[float] = None,
               ttl_ms: Optional[int] = None,
               use_watch: Optional[bool] = None,
               cluster: Optional[str] = None) -> TaskResult:
        """timeout：任务在 worker 上的执行上限（秒），worker enforce；None 用 worker 默认。

        上限受 worker maxTaskTimeoutMs 限制（当前部署 8h），超限被 worker 拒（InvalidArgument）。

        cluster：抢 slot 走哪套 coordinator。默认 None → 按 config/handler 类型自动判定
        （见 _route_cluster）；显式传 "block" / "bundle" 可覆盖自动判定。
        """
        dto = self._to_dto()
        target_cluster = (cluster if cluster is not None
                          else _route_cluster(self.call_config, self.handler))
        resp = _client.submit_and_wait(
            dto,
            poll_interval=poll_interval,
            timeout=timeout,
            ttl_ms=ttl_ms,
            use_watch=use_watch,
            cluster=target_cluster,
        )
        return _parse_response(resp, self._plugin_name())

    async def submit_async(self, timeout: Optional[float] = None,
                           cluster: Optional[str] = None,
                           gate=None) -> TaskResult:
        """submit 的异步版（回填批量提交走这条；见 blockx/_async_engine.py）。

        语义与 submit 完全一致，只是不占线程：一个在飞 task 占一个协程。

        gate: 只给「抢 slot」限流/记数的闸门（SlotGate），None = 不限。抢到 slot 之后的
              等待不占闸门，所以在飞数量自然等于后端此刻给得出的 slot 数。
        """
        dto = self._to_dto()
        target_cluster = (cluster if cluster is not None
                          else _route_cluster(self.call_config, self.handler))
        resp = await _client.submit_and_wait_async(
            dto, timeout=timeout, cluster=target_cluster, gate=gate,
        )
        return _parse_response(resp, self._plugin_name())

    def _plugin_name(self) -> str:
        return (self.handler.to_proto_type()
                if self.handler is not None
                else _HANDLER_PLUGIN_NAME)


class TaskBuilder:
    @staticmethod
    def build(call_config, handler) -> Task:
        return Task(call_config=call_config, handler=handler)
