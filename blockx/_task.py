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
from blockx._handler import BlockWriteHandler, ReturnValueResultHandler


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


def _route_cluster(call_config, handler) -> str:
    """按 task 的 config/handler 类型判断落哪个后端集群（block / bundle）。

    blockx 有两套 coordinator：block（原集群）与 bundle（backfill 集群，独立部署）；
    proxy 按 gRPC method path 分流（见 blockx/_grpc_client/blockx/task.py 的 CLUSTER_*）。
    规则以 **config 为准**（handler 只在 config「两个都行」时才起作用）：

      - BlockBundleCallConfig -> bundle（bundle 分区数据只有 bundle 集群能读）
      - BlockTableCallConfig  -> block（实时 / 单块）
      - CallListCallConfig    -> 「两个都行」：ReturnValueResultHandler 走 block，否则走
                                 bundle（bundle 集群已部署，一律用它）
      - 其它 / 未知 config    -> block（安全兜底）

    冲突以 config 为准，例：BlockBundleCallConfig + ReturnValueResultHandler -> bundle。
    """
    if isinstance(call_config, BlockBundleCallConfig):
        return "bundle"
    if isinstance(call_config, BlockTableCallConfig):
        return "block"
    if isinstance(call_config, CallListCallConfig):
        return "block" if isinstance(handler, ReturnValueResultHandler) else "bundle"
    return "block"


class Task:
    def __init__(self, call_config, handler):
        """call_config / handler 鸭子类型：要求 to_proto_type() / to_proto_config()。

        典型组合：
          - 实时：BlockTableCallConfig + BlockWriteHandler
          - 回填：CallListCallConfig + ReturnValueResultHandler / BlockWriteHandler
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
        plugin_name = (self.handler.to_proto_type()
                       if self.handler is not None
                       else _HANDLER_PLUGIN_NAME)
        return _parse_response(resp, plugin_name)


class TaskBuilder:
    @staticmethod
    def build(call_config, handler) -> Task:
        return Task(call_config=call_config, handler=handler)
