import unittest

from blockx import BlockTableCallConfig, Function
from blockx._call_config import _resolve_func


class FunctionSourceIdentityTest(unittest.TestCase):
    def test_function_rejects_source_and_function_id_together(self):
        with self.assertRaisesRegex(ValueError, "互斥"):
            Function(source_code="def _(): return 1", function_id="registered.fn")

    def test_function_accepts_exactly_one_source(self):
        self.assertEqual(
            Function(function_id="registered.fn").to_trigger_dict(),
            {"functionId": "registered.fn"},
        )
        self.assertEqual(
            Function(source_code="def _(): return 1").to_trigger_dict(),
            {"functionId": "", "code": {"sourceCode": "def _(): return 1"}},
        )

    def test_raw_trigger_rejects_function_id_and_non_empty_code(self):
        config = BlockTableCallConfig(triggerSources=[{
            "table": "events",
            "functionId": "registered.fn",
            "code": {"sourceCode": "def _(): return 1"},
        }])
        with self.assertRaisesRegex(ValueError, "互斥"):
            config.to_dict()

    def test_empty_code_placeholder_does_not_conflict_with_function_id(self):
        self.assertEqual(
            _resolve_func({
                "functionId": "registered.fn",
                "code": {"sourceCode": ""},
            }),
            {"functionId": "registered.fn"},
        )

    def test_func_cannot_be_combined_with_direct_identity_fields(self):
        with self.assertRaisesRegex(ValueError, "互斥"):
            _resolve_func({
                "func": "registered.fn",
                "functionId": "another.fn",
            })

    def test_missing_function_source_is_rejected(self):
        with self.assertRaisesRegex(ValueError, "需要"):
            _resolve_func({})


if __name__ == "__main__":
    unittest.main()
