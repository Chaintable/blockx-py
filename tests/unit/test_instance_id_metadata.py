"""The x-instance-id metadata: taken from the INSTANCE_ID env var, `notebook-unknown` without it.

Offline: the interceptor is fed a fake continuation that captures the metadata it finally sends,
and the test checks x-instance-id is there with the right value and no existing metadata is lost.
"""

import os

from blockx._grpc_client import connection


def _capture_metadata(intercept_method, existing=()):
    """Run the interceptor once with a fake continuation; return the metadata it sent (a dict)."""
    captured = {}

    def continuation(client_call_details, request):
        captured["metadata"] = list(client_call_details.metadata or [])
        return "fake-response"

    details = connection._ClientCallDetails(
        method="/svc/Method", timeout=None,
        metadata=list(existing), credentials=None, wait_for_ready=None,
    )
    intercept_method(continuation, details, object())
    return captured["metadata"]


def _set_env(value):
    if value is None:
        os.environ.pop(connection._INSTANCE_ID_ENV, None)
    else:
        os.environ[connection._INSTANCE_ID_ENV] = value


def test_default_when_env_missing():
    saved = os.environ.get(connection._INSTANCE_ID_ENV)
    try:
        _set_env(None)
        itc = connection._INSTANCE_ID_INTERCEPTOR
        md = dict(_capture_metadata(itc.intercept_unary_unary))
        assert md["x-instance-id"] == "notebook-unknown"
    finally:
        _set_env(saved)


def test_value_from_env():
    saved = os.environ.get(connection._INSTANCE_ID_ENV)
    try:
        _set_env("019e4ee95b1a7dc1802d097a0c5f5403")
        itc = connection._INSTANCE_ID_INTERCEPTOR
        for method in (itc.intercept_unary_unary, itc.intercept_unary_stream):
            md = dict(_capture_metadata(method))
            assert md["x-instance-id"] == "019e4ee95b1a7dc1802d097a0c5f5403"
    finally:
        _set_env(saved)


def test_existing_metadata_preserved():
    saved = os.environ.get(connection._INSTANCE_ID_ENV)
    try:
        _set_env("abc123")
        itc = connection._INSTANCE_ID_INTERCEPTOR
        md = dict(_capture_metadata(itc.intercept_unary_unary,
                                    existing=[("authorization", "bearer x")]))
        assert md["authorization"] == "bearer x"      # existing headers are kept
        assert md["x-instance-id"] == "abc123"
    finally:
        _set_env(saved)


def test_channels_are_intercepted():
    # the channel the factory builds must be wrapped by the interceptor (a grpc._interceptor one)
    saved = os.environ.get(connection._PROXY_ENV)
    try:
        os.environ[connection._PROXY_ENV] = "/tmp/fake-proxy.sock"
        connection._intercepted_channel.cache_clear()
        for factory in (connection.coordinator_channel, connection.worker_channel):
            ch = factory()
            assert type(ch).__module__ == "grpc._interceptor"
            ch.close()
        connection._intercepted_channel.cache_clear()
    finally:
        if saved is None:
            os.environ.pop(connection._PROXY_ENV, None)
        else:
            os.environ[connection._PROXY_ENV] = saved


if __name__ == "__main__":
    test_default_when_env_missing()
    test_value_from_env()
    test_existing_metadata_preserved()
    test_channels_are_intercepted()
    print("ok: all x-instance-id metadata tests passed")
