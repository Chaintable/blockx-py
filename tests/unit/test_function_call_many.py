import itertools
import os
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from unittest.mock import patch

import grpc

from blockx import function
from blockx._grpc_client.blockx import sync_invoker

pb = sync_invoker.sync_invoker_pb2
rpc = sync_invoker.sync_invoker_pb2_grpc


class BatchService(rpc.SyncInvokerServiceServicer):
    def __init__(self):
        self.requests = []

    def Invoke(self, request, context):
        if request.function_id == "transport_failed":
            context.abort(grpc.StatusCode.UNAVAILABLE, "connection lost")
        return pb.InvokeResponse(call_id="test-2", failure=pb.Failure(
            code=pb.FAILURE_CODE_CALL_FAILED,
            origin=pb.FAILURE_ORIGIN_USER,
            message="bad arguments",
        ))

    def InvokeMany(self, request, context):
        self.requests.append(request)
        first, second = request.calls
        if first.function_id == "transport_failed":
            context.abort(grpc.StatusCode.UNAVAILABLE, "connection lost")
        return pb.InvokeManyResponse(first_error_index=1, items=[
            pb.InvokeManyItem(index=0, function_id=first.function_id, success=True, result_json=b"42"),
            pb.InvokeManyItem(
                index=1,
                function_id=second.function_id,
                call_id="test-2",
                failure=pb.Failure(
                    code=pb.FAILURE_CODE_CALL_FAILED,
                    origin=pb.FAILURE_ORIGIN_USER,
                    message="bad arguments",
                ),
            ),
        ])


class TestFunctionCallMany(unittest.TestCase):
    def test_call_many_rejects_executor_calls_before_rpc(self):
        with patch.dict(os.environ, {"BLOCKX_EXECUTOR_RUNTIME": "1"}), patch.object(sync_invoker, "invoke_many") as rpc_call:
            with self.assertRaisesRegex(RuntimeError, "only be called from a notebook"):
                function.call_many([("space.fn",)])
            rpc_call.assert_not_called()

    def test_call_many_rejects_more_than_ten_calls_before_rpc(self):
        def endless():
            for pulled in itertools.count(1):
                if pulled > 11:
                    raise AssertionError("call_many read past the 11th call")
                yield ("space.fn", pulled)

        with patch.object(sync_invoker, "invoke_many") as rpc_call:
            with self.assertRaisesRegex(ValueError, "at most 10 calls, got 11"):
                function.call_many([("space.fn", i) for i in range(11)])
            with self.assertRaisesRegex(ValueError, "at most 10 calls, got more than 10"):
                function.call_many(endless())
            rpc_call.assert_not_called()

    def test_call_many_sends_ten_calls_with_default_timeout(self):
        def fake_invoke_many(calls, deadline_unix_ms, fail_fast, rpc_timeout):
            self.assertGreater(deadline_unix_ms, 0)
            self.assertEqual(rpc_timeout, function._DEFAULT_TIMEOUT + function._RPC_TIMEOUT_BUFFER)
            self.assertTrue(fail_fast)
            return pb.InvokeManyResponse(first_error_index=-1, items=[
                pb.InvokeManyItem(index=i, function_id=fid, success=True, result_json=args)
                for i, (fid, args) in enumerate(calls)
            ])

        with patch.object(sync_invoker, "invoke_many", side_effect=fake_invoke_many):
            results = function.call_many([("space.fn", i) for i in range(10)])
        self.assertEqual(results, [[i] for i in range(10)])

    def test_sdk_uses_one_batch_and_preserves_failures(self):
        with tempfile.TemporaryDirectory() as tmp, ThreadPoolExecutor() as pool:
            sock = os.path.join(tmp, "proxy.sock")
            service = BatchService()
            server = grpc.server(pool)
            rpc.add_SyncInvokerServiceServicer_to_server(service, server)
            server.add_insecure_port(f"unix:{sock}")
            server.start()
            try:
                with patch.dict(os.environ, {"PROXY_SOCKET_PATH": sock, "BLOCKX_EXECUTOR_RUNTIME": "0"}):
                    self.assertEqual(function.call_many([]), [])
                    with self.assertRaises(function.FunctionInvokeError) as single:
                        function.call("space.second")
                    calls = [("space.first", 2**100), ("space.second",)]
                    value, failure = function.call_many(calls, timeout=2, raise_on_error=False)
                    self.assertEqual(value, 42)
                    self.assertEqual(failure.code, "FAILURE_CODE_CALL_FAILED")
                    self.assertEqual(failure.origin, "FAILURE_ORIGIN_USER")
                    for name in ("code", "origin", "message", "call_id", "retryable"):
                        self.assertEqual(getattr(failure, name), getattr(single.exception, name))
                    self.assertEqual(failure.index, 1)
                    self.assertEqual(failure.function_id, "space.second")
                    self.assertEqual(failure.call_id, "test-2")
                    with self.assertRaisesRegex(function.FunctionInvokeError, r"call_many\[1\]") as raised:
                        function.call_many(calls)
                    self.assertEqual(vars(raised.exception), vars(failure))
                    with self.assertRaises(function.FunctionInvokeError) as unavailable:
                        function.call("transport_failed")
                    with self.assertRaises(function.FunctionInvokeError) as batch:
                        function.call_many([("transport_failed",), ("unused",)])
                    self.assertEqual(vars(batch.exception), vars(unavailable.exception))
            finally:
                server.stop(0).wait()

        self.assertEqual(len(service.requests), 3)
        first_request, second_request, _ = service.requests
        self.assertEqual(first_request.calls[0].args_json, b"[1267650600228229401496703205376]")
        self.assertGreater(first_request.deadline_unix_ms, 0)
        self.assertFalse(first_request.fail_fast)
        self.assertTrue(second_request.fail_fast)


if __name__ == "__main__":
    unittest.main()
