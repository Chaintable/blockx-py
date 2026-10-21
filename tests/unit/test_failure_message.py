"""The worker's failure message reaches the user.

The SDK's copy of worker.proto lacked ExecuteResult.failure_message (field 4), so the field was
dropped on decode and every failure showed up as a bare code -- "failed (CALL_FAILED)" with no
word about which exception the function raised.
"""

from blockx import _block_backfill as bb
from blockx._failure_codes import SHORT_MESSAGE_CHARS, one_line
from blockx._grpc_client.blockx import task  # noqa: F401  -- injects the pb2 path
from blockx._task import _parse_response

import blockx_pb2

TRACEBACK = ("Traceback (most recent call last):\n  File \"fn.py\", line 3, in _\n"
             "TypeError: block_to_event() takes 1 positional argument but 2 were given")


def failed_response(message):
    resp = blockx_pb2.GetTaskResultResponse(task_id="t1", state="FAILED")
    resp.result.success = False
    resp.result.execute_result.failure_code = "CALL_FAILED"
    resp.result.execute_result.failure_message = message
    return blockx_pb2.GetTaskResultResponse.FromString(resp.SerializeToString())   # over the wire


def test_the_message_survives_decoding_and_is_exposed():
    result = _parse_response(failed_response(TRACEBACK), "BlockTableWriteHandler")
    assert result.task_result.failure_code == "CALL_FAILED"
    assert result.task_result.failure_message == TRACEBACK
    assert result.error == "CALL_FAILED: " + TRACEBACK


def test_without_a_message_error_is_still_the_bare_code():
    result = _parse_response(failed_response(""), "BlockTableWriteHandler")
    assert result.error == "CALL_FAILED"


def test_summaries_carry_it_on_one_line():
    ok, code, msg, _w, _d = bb._judge(_parse_response(failed_response(TRACEBACK), "x"))
    assert (ok, code) == (False, "CALL_FAILED")
    assert "\n" not in msg and msg.endswith("but 2 were given")


def test_a_long_message_is_cut_for_summaries_only():
    long = "x" * 5000
    assert len(one_line(long)) == SHORT_MESSAGE_CHARS and one_line(long).endswith("...")
    result = _parse_response(failed_response(long), "x")
    assert result.task_result.failure_message == long
