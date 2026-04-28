"""TaskBuilder / Task / TaskResult.

Task.submit 走 grpc_client.blockx.submit_and_wait 三步流程
（RequestTaskSlot → SubmitTask → GetTaskResult 轮询）。

mock 模式下 grpc_client.blockx.task_mock.submit_and_wait 默认返回 success=True。
real 模式下 grpc_client.blockx.task.submit_and_wait 需要 proto TaskInput；
本轮在 grpc_client 层做 DTO → proto 转换（Phase 8 真后端联调时回填，TODO）。

TaskResult 结构（对外）：
    .task_result.success   bool
    .handler_result        dict | list | None  —— 取自 plugin_results 中 plugin_name 匹配的那条
    .error                 str | None  —— 来自 ExecuteResult.failure_code，成功时 None
    .raw                   原始响应对象，调试用
"""

import json
import uuid
from dataclasses import dataclass, field
from typing import Optional, Any

from blockx._grpc_client import blockx as _client

from blockx.call_config import BlockTableCallConfig
from blockx.handler import BlockWriteHandler


_HANDLER_PLUGIN_NAME = "BlockWriteEventHandler"  # Q2 占位（对齐 resultHandler.type）


@dataclass
class _BlockInfoDTO:
    block_id: str = ""
    block_height: int = 0
    block_timestamp: int = 0


@dataclass
class _ConfigDTO:
    type: str = ""
    config: bytes = b""


@dataclass
class TaskInputDTO:
    """Python 侧 TaskInput；real 路径在 grpc_client 层转 proto（Phase 8 TODO）。"""
    task_id: str = ""
    chain_id: str = ""
    block_info: _BlockInfoDTO = field(default_factory=_BlockInfoDTO)
    function_call_config: _ConfigDTO = field(default_factory=_ConfigDTO)
    result_handler: _ConfigDTO = field(default_factory=_ConfigDTO)


def _block_info_from(block) -> _BlockInfoDTO:
    if block is None:
        return _BlockInfoDTO()
    return _BlockInfoDTO(
        block_id=getattr(block, "id", ""),
        block_height=int(getattr(block, "height", 0)),
        block_timestamp=int(getattr(block, "timestamp", 0)),
    )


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

    handler_result = None
    plugins = getattr(exec_res, "plugin_results", []) if exec_res else []
    for p in plugins:
        if getattr(p, "plugin_name", "") == handler_plugin_name:
            payload = getattr(p, "result", b"")
            if isinstance(payload, (bytes, bytearray)) and payload:
                try:
                    handler_result = json.loads(payload.decode("utf-8"))
                except (UnicodeDecodeError, ValueError):
                    handler_result = payload
            elif payload:
                handler_result = payload
            break

    return TaskResult(
        task_result=_TaskResultView(
            success=success, failure_code=failure_code, retryable=retryable,
        ),
        handler_result=handler_result,
        error=failure_code or None,
        raw=resp,
    )


class Task:
    def __init__(self, call_config: BlockTableCallConfig, handler: BlockWriteHandler,
                 chain_id: str = "", task_id: Optional[str] = None):
        self.call_config = call_config
        self.handler = handler
        self.chain_id = chain_id
        self.task_id = task_id or uuid.uuid4().hex

    def to_dict(self) -> dict:
        d = {"task_id": self.task_id}
        if self.chain_id:
            d["chain_id"] = self.chain_id
        if self.call_config is not None:
            d["functionCallExpression"] = {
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
        block = self.call_config.block if self.call_config else None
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
            chain_id=self.chain_id,
            block_info=_block_info_from(block),
            function_call_config=fcc,
            result_handler=rh,
        )

    def submit(self, poll_interval: Optional[float] = None,
               timeout: Optional[float] = None,
               ttl_ms: Optional[int] = None) -> TaskResult:
        dto = self._to_dto()
        resp = _client.submit_and_wait(
            dto, poll_interval=poll_interval, timeout=timeout, ttl_ms=ttl_ms,
        )
        return _parse_response(resp, _HANDLER_PLUGIN_NAME)


class TaskBuilder:
    @staticmethod
    def build(call_config: BlockTableCallConfig, handler: BlockWriteHandler,
              chain_id: str = "", task_id: Optional[str] = None) -> Task:
        return Task(call_config=call_config, handler=handler,
                    chain_id=chain_id, task_id=task_id)
