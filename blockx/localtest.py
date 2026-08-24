"""localtest — LocalTestService: minimal end-to-end check of the generic capability-backend
path (gRPC client).

The wire contract is the gRPC service definition in ``localtestservice.proto`` (source of
truth lives in the blockx repo under ``internal/sdk/localtestservice/proto/``; this is a
verbatim copy). This module works like blockdb-py: a **pure gRPC client** whose stub takes
its channel from ``connection.localtest_channel()`` and knows nothing about the transport
underneath -- at startup the executor injects a bridging channel via ``set_channel_factory``
(the request protobuf is routed over a UDS binary sidecar back into the same-named backend
inside the worker).

Only usable inside the BlockX executor runtime: local/notebook environments have no worker
to talk to, so the methods raise. Once this capability becomes a standalone gRPC service,
the connection layer will route to the real endpoint -- with no change to the stub or this
class.
"""

import json
from typing import Any

from blockx.function import _in_executor_runtime

# Both the generated code (pb2_grpc) and connection import grpc at the top, and this module
# is loaded by __init__.py on every ``import blockx`` -- putting the import at module level
# would make every caller pay grpc's load cost (measured: import blockx 0.04s -> 0.11s) even
# though almost nobody uses the capability service. Hence the lazy imports, same as what
# function.py does with grpc.
#
# Integer row_ids outside the int64 range degrade to strings (matching how the platform-side
# blockdb Value handles json.Number: very wide integers such as UINT256 look rows up by
# string key).
_INT64_MIN = -(2**63)
_INT64_MAX = 2**63 - 1


def _pb2():
    import blockx._grpc_client  # noqa: F401  # injects the pb2 path
    import localtestservice_pb2

    return localtestservice_pb2


def _stub():
    # The channel factory is injected by the executor runtime, so the stub must be built per
    # call (same as sync_invoker).
    import blockx._grpc_client  # noqa: F401  # injects the pb2 path
    import localtestservice_pb2_grpc

    from blockx._grpc_client import connection

    return localtestservice_pb2_grpc.LocalTestServiceStub(
        connection.localtest_channel()
    )


def _require_executor_runtime() -> None:
    if not _in_executor_runtime():
        raise RuntimeError(
            "LocalTestService is only available inside the BlockX executor runtime"
        )


def _row_id_value(row_id: Any):
    pb2 = _pb2()
    if isinstance(row_id, bool):  # bool subclasses int, so check it first
        return pb2.RowId(bool_value=row_id)
    if isinstance(row_id, int):
        if _INT64_MIN <= row_id <= _INT64_MAX:
            return pb2.RowId(int_value=row_id)
        return pb2.RowId(string_value=str(row_id))
    if isinstance(row_id, float):
        return pb2.RowId(double_value=row_id)
    if isinstance(row_id, (bytes, bytearray)):
        return pb2.RowId(bytes_value=bytes(row_id))
    if isinstance(row_id, str):
        return pb2.RowId(string_value=row_id)
    raise TypeError(f"unsupported row_id type: {type(row_id).__name__}")


class LocalTestService:
    """Template for wiring up a capability backend: constructor + instance methods (the usual
    shape of a real capability).

    ``helloworld`` takes the pure in-process path; ``blockdb_get_row`` shows composition --
    the capability backend borrows the blockdb backend on the worker side to do a single-row
    read and returns its rows payload.
    """

    def helloworld(self, name: str = "world") -> str:
        _require_executor_runtime()
        resp = _stub().HelloWorld(_pb2().HelloWorldRequest(name=name))
        return str(resp.message)

    def blockdb_get_row(self, table_id: str, row_id: Any) -> Any:
        """Read a single blockdb row through the localtestservice backend, returning the rows
        payload.

        Against real blockdb this is an array of rows; against the dev stub it is the stub's
        fixed object -- either way the caller gets the worker-side blockdb backend's JSON
        verbatim (decoded from rows_json)."""
        _require_executor_runtime()
        resp = _stub().BlockDBGetRow(
            _pb2().BlockDBGetRowRequest(
                table_id=table_id, row_id=_row_id_value(row_id)
            )
        )
        if not resp.rows_json:
            return None
        return json.loads(resp.rows_json)
