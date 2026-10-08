"""x-instance-id metadata 注入：来自环境变量 INSTANCE_ID，拿不到回退 notebook-unknown。

离线测：不连 cluster，直接喂 interceptor 一个假 continuation，抓它最终发出的
metadata，断言 x-instance-id 在里面、值对、原有 metadata 不丢。

跑法：
  PYTHONPATH=. pytest test/test_instance_id_metadata.py
  PYTHONPATH=. python test/test_instance_id_metadata.py   # 不装 pytest 也能跑
"""

import os

from blockx._grpc_client import connection


def _capture_metadata(intercept_method, existing=()):
    """用假 continuation 跑一次 interceptor，返回它发出的 metadata（dict）。"""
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
        assert md["authorization"] == "bearer x"      # 原有 header 不丢
        assert md["x-instance-id"] == "abc123"
    finally:
        _set_env(saved)


def test_channels_are_intercepted():
    # 工厂建出来的 channel 应是被 interceptor 包过的（grpc._interceptor 出品）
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
