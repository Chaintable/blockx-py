"""blockx.Task 系列 smoke tests（mock 后端）.

blockx 包的对外 API 接受 block / table 的 duck-type（仅看 .id/.height/.timestamp 和 .name），
所以测试用 dataclass / namedtuple 充当 Block / BlockTable，避免依赖 blockdb-py。
"""

import json
import os
import sys
import unittest
from dataclasses import dataclass

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

from grpc_client import mode  # noqa: E402
from grpc_client.blockx import task_mock  # noqa: E402
from grpc_client.blockx.task_mock import (  # noqa: E402
    MockExecuteResult, MockGetTaskResultResponse, MockPluginResult, MockTaskResult,
)

from blockx import (  # noqa: E402
    BlockTableCallConfig, BlockWriteHandler, TaskBuilder,
)


@dataclass
class Block:
    id: str
    height: int
    timestamp: int


class BlockTable:
    """Duck-type stand-in for blockdb.BlockTable —— blockx 只读 .name."""
    def __init__(self, name):
        self.name = name


def _func_for_test(record, chain_id: str = "eth"):
    return record


class CallConfigSerialization(unittest.TestCase):

    def test_block_serialization(self):
        block = Block(id="0xabc", height=18000000, timestamp=1700000000)
        cfg = BlockTableCallConfig(block=block, triggerSources=[])
        d = cfg.to_dict()
        self.assertEqual(d["block"]["id"], "0xabc")
        self.assertEqual(d["block"]["height"], 18000000)
        self.assertEqual(d["block"]["timestamp"], 1700000000)

    def test_trigger_sources_serialization(self):
        # v1 不测 operator / params，留空
        block = Block(id="b", height=1, timestamp=1)
        trace = BlockTable("ethereum.trace")
        cfg = BlockTableCallConfig(block=block, triggerSources=[
            dict(table=trace, func=_func_for_test, operator="", params=[]),
        ])
        d = cfg.to_dict()
        self.assertEqual(len(d["triggerSources"]), 1)
        ts = d["triggerSources"][0]
        self.assertEqual(ts["table"], "ethereum.trace")
        self.assertIn("_func_for_test", ts["function"])
        self.assertEqual(ts["params"], [])
        self.assertEqual(ts["operator"], "")

    def test_to_proto_config_is_json_bytes(self):
        cfg = BlockTableCallConfig(block=Block("b", 1, 1), triggerSources=[])
        raw = cfg.to_proto_config()
        self.assertIsInstance(raw, bytes)
        decoded = json.loads(raw.decode("utf-8"))
        self.assertIn("block", decoded)
        self.assertIn("triggerSources", decoded)

    def test_to_proto_type_placeholder(self):
        cfg = BlockTableCallConfig()
        self.assertEqual(cfg.to_proto_type(), "BlockTableCallConfig")

    def test_table_passed_as_string(self):
        cfg = BlockTableCallConfig(triggerSources=[
            dict(table="raw.string", func=_func_for_test, operator="", params=[]),
        ])
        self.assertEqual(cfg.to_dict()["triggerSources"][0]["table"], "raw.string")


class HandlerSerialization(unittest.TestCase):

    def test_basic(self):
        block = Block("b", 100, 1700)
        h = BlockWriteHandler(targetTable="token.token_transfer.eth", block=block)
        d = h.to_dict()
        self.assertEqual(d["targetTable"], "token.token_transfer.eth")
        self.assertEqual(d["block"]["height"], 100)

    def test_target_table_accepts_blocktable(self):
        bt = BlockTable("token.token_transfer.eth")
        h = BlockWriteHandler(targetTable=bt, block=Block("b", 1, 1))
        self.assertEqual(h.to_dict()["targetTable"], "token.token_transfer.eth")

    def test_to_proto_type_placeholder(self):
        self.assertEqual(BlockWriteHandler().to_proto_type(), "BlockWriteEventHandler")

    def test_to_proto_config_is_json_bytes(self):
        h = BlockWriteHandler(targetTable="t", block=Block("b", 1, 1))
        raw = h.to_proto_config()
        self.assertIsInstance(raw, bytes)
        self.assertEqual(json.loads(raw.decode("utf-8"))["targetTable"], "t")


class TaskSubmit(unittest.TestCase):

    def setUp(self):
        mode.set_mock(True)
        task_mock.reset()

    def tearDown(self):
        mode.set_mock(False)

    def _make_task(self):
        # v1 不测 operator / params，留空
        block = Block("0xabc", 18000000, 1700)
        cfg = BlockTableCallConfig(block=block, triggerSources=[
            dict(table=BlockTable("ethereum.trace"), func=_func_for_test,
                 operator="", params=[]),
        ])
        handler = BlockWriteHandler(targetTable="token.token_transfer.eth", block=block)
        return TaskBuilder.build(call_config=cfg, handler=handler, chain_id="eth")

    def test_submit_default_success(self):
        result = self._make_task().submit()
        self.assertTrue(result.task_result.success)
        self.assertIsNone(result.error)
        self.assertIsNone(result.handler_result)

    def test_submitted_task_input_captured(self):
        task = self._make_task()
        task.submit()
        submitted = task_mock.get_submitted()
        self.assertEqual(len(submitted), 1)
        dto = submitted[0]
        self.assertEqual(dto.task_id, task.task_id)
        self.assertEqual(dto.chain_id, "eth")
        self.assertEqual(dto.block_info.block_id, "0xabc")
        self.assertEqual(dto.block_info.block_height, 18000000)
        self.assertEqual(dto.function_call_config.type, "BlockTableCallConfig")
        self.assertEqual(dto.result_handler.type, "BlockWriteEventHandler")

    def test_failure_propagates_error(self):
        task_mock.set_next_result(MockGetTaskResultResponse(
            task_id="t", state="FAILED",
            result=MockTaskResult(
                success=False,
                execute_result=MockExecuteResult(failure_code="OUT_OF_GAS", retryable=False),
            ),
        ))
        result = self._make_task().submit()
        self.assertFalse(result.task_result.success)
        self.assertEqual(result.error, "OUT_OF_GAS")

    def test_handler_result_extracted_from_plugin(self):
        payload = json.dumps([{"id": "evt1", "value": 1}]).encode("utf-8")
        task_mock.set_next_result(MockGetTaskResultResponse(
            task_id="t", state="SUCCEEDED",
            result=MockTaskResult(
                success=True,
                execute_result=MockExecuteResult(
                    plugin_results=[
                        MockPluginResult(plugin_name="OtherPlugin", success=True, result=b""),
                        MockPluginResult(plugin_name="BlockWriteEventHandler", success=True,
                                         result=payload),
                    ],
                ),
            ),
        ))
        result = self._make_task().submit()
        self.assertTrue(result.task_result.success)
        self.assertEqual(result.handler_result, [{"id": "evt1", "value": 1}])

    def test_unique_task_id_per_task(self):
        t1 = self._make_task()
        t2 = self._make_task()
        self.assertNotEqual(t1.task_id, t2.task_id)

    def test_explicit_task_id(self):
        block = Block("b", 1, 1)
        cfg = BlockTableCallConfig(block=block, triggerSources=[])
        h = BlockWriteHandler(targetTable="t", block=block)
        task = TaskBuilder.build(call_config=cfg, handler=h, task_id="custom-id-xyz")
        self.assertEqual(task.task_id, "custom-id-xyz")
        task.submit()
        self.assertEqual(task_mock.get_submitted()[0].task_id, "custom-id-xyz")


if __name__ == "__main__":
    unittest.main()
