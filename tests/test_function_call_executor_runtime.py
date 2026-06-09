import os
import sys
import types
import unittest

from blockx import function


class RecordingProvider:
    def __init__(self):
        self.calls = []

    def subcall(self, function_id, args):
        self.calls.append((function_id, args))
        return {"ok": True, "args": args}


class FunctionCallExecutorRuntimeTest(unittest.TestCase):
    def test_executor_runtime_routes_call_to_sdk_provider_subcall(self):
        previous_env = os.environ.get("BLOCKX_EXECUTOR_RUNTIME")
        previous_blockx_sdk = sys.modules.get("blockx_sdk")
        previous_runtime = sys.modules.get("blockx_sdk.runtime")
        provider = RecordingProvider()

        runtime_module = types.ModuleType("blockx_sdk.runtime")
        runtime_module.get_provider = lambda: provider
        sdk_module = types.ModuleType("blockx_sdk")
        sdk_module.runtime = runtime_module

        os.environ["BLOCKX_EXECUTOR_RUNTIME"] = "1"
        sys.modules["blockx_sdk"] = sdk_module
        sys.modules["blockx_sdk.runtime"] = runtime_module
        try:
            got = function.call("adder", {"left": 1, "right": 2}, timeout=0.1)
        finally:
            if previous_env is None:
                os.environ.pop("BLOCKX_EXECUTOR_RUNTIME", None)
            else:
                os.environ["BLOCKX_EXECUTOR_RUNTIME"] = previous_env
            if previous_blockx_sdk is None:
                sys.modules.pop("blockx_sdk", None)
            else:
                sys.modules["blockx_sdk"] = previous_blockx_sdk
            if previous_runtime is None:
                sys.modules.pop("blockx_sdk.runtime", None)
            else:
                sys.modules["blockx_sdk.runtime"] = previous_runtime

        self.assertEqual(got, {"ok": True, "args": [{"left": 1, "right": 2}]})
        self.assertEqual(provider.calls, [("adder", [{"left": 1, "right": 2}])])


if __name__ == "__main__":
    unittest.main()
