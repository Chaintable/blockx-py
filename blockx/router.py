"""router — Router 能力后端：函数发现服务 (gRPC client) + 合约特征编码.

wire 契约 = ``router.proto`` 的 gRPC 服务定义（真相源在 router 仓库
``proto/router.proto``，此处为逐字拷贝）。本模块与 localtest.py 同款：
**纯 gRPC client**，stub 从 ``connection.router_channel()`` 拿 channel，
对底下的传输零感知——executor 启动时经 ``set_channel_factory`` 注入
桥接 channel（请求 protobuf 经 UDS 二进制 sidecar 截回 worker 内同名 backend）。

只在 BlockX executor 运行时内可用。
"""

from __future__ import annotations

import json
from typing import Any, Optional

from blockx.function import _in_executor_runtime


# 惰性导入，同 localtest.py 的处理。
def _pb2():
    import blockx._grpc_client  # noqa: F401  # pb2 path 注入
    import router_pb2

    return router_pb2


def _stub():
    import blockx._grpc_client  # noqa: F401  # pb2 path 注入
    import router_pb2_grpc

    from blockx._grpc_client import connection

    return router_pb2_grpc.RouterStub(connection.router_channel())


def _require_executor_runtime() -> None:
    if not _in_executor_runtime():
        raise RuntimeError(
            "Router is only available inside the BlockX executor runtime"
        )


# ---------------------------------------------------------------------------
# blockdb row 解码 helper
# ---------------------------------------------------------------------------
# blockdb.Table.get_row(...) 返回的 row 是 ``dict[str, Any]``——每列直接是按 LogicalType
# 还原后的 Python 值（参考 blockdb-py/blockdb/_logical_type.py:96-148 的
# ``restore_value``）。DICT / LIST / OBJECT / JSON 列是 json.loads 后的 Python
# 对象；STRING 列就是 str。
#
# 兼容层仅保留 JSON 字符串兜底：mock fixture / 老 SDK 可能没走 restore_value
# 路径（DICT 列塞 JSON str），encode 路径需要容忍。

class RouterNotFoundError(RuntimeError):
    """构造 Router 时 router_id 在 router 表中不存在。

    由 ``GetRouter`` RPC 的 ``NotFound`` 映射而来，面向用户报错。
    """


def _is_router_not_found(exc: Exception) -> bool:
    """判断异常是否表示后端 router_id 不存在的 ``NotFound``。

    兼容两种形态：
    - grpc.RpcError：通道直连/代理时 gRPC 状态码结构化可读；
    - RemoteCallError：executor 内能力后端错误回传时，gRPC 状态码拼进了
      message（形如 ``rpc error: code = NotFound desc = ...``），没有结构化
      code 字段，只能从消息里识别。
    """
    import grpc

    if isinstance(exc, grpc.RpcError):
        return exc.code() == grpc.StatusCode.NOT_FOUND
    return "code = NotFound" in str(exc)


def _row_first(row: Optional[dict], *keys: str) -> Any:
    """row 是 dict 时按顺序查 keys 第一个非 None 的值；row / 全键 None 时返回 None。"""
    if not row:
        return None
    for k in keys:
        v = row.get(k)
        if v is not None:
            return v
    return None


def _extract_code_hash(row: Optional[dict]) -> Optional[str]:
    v = _row_first(row, "code_hash", "codehash", "codeHash")
    return None if v is None else str(v)


def _extract_dict_column(row: Optional[dict], *keys: str) -> dict[str, int]:
    """从 row 抽出 dict 列；DICT 列或 JSON str 兜底。"""
    raw = _row_first(row, *keys)
    if raw is None:
        return {}
    if isinstance(raw, dict):
        return {str(k): int(v) for k, v in raw.items()}
    if isinstance(raw, str):
        try:
            obj = json.loads(raw)
        except (ValueError, TypeError):
            return {}
        if isinstance(obj, dict):
            return {str(k): int(v) for k, v in obj.items()}
    return {}


def _extract_list_column(row: Optional[dict], *keys: str) -> list[str]:
    """从 row 抽出 list[str] 列；LIST 列或 JSON str 兜底。"""
    raw = _row_first(row, *keys)
    if raw is None:
        return []
    if isinstance(raw, list):
        return [str(x) for x in raw]
    if isinstance(raw, tuple):
        return [str(x) for x in raw]
    if isinstance(raw, str):
        try:
            obj = json.loads(raw)
        except (ValueError, TypeError):
            return []
        if isinstance(obj, list):
            return [str(x) for x in obj]
    return []


# ---------------------------------------------------------------------------
# Router
# ---------------------------------------------------------------------------
# 生产默认 k=128, seed=42（与 chaintable/router go/source_debug.go 的
# debugK=128 / debugSeed=42 一致；生产环境的 k/seed 由 MySQL router_config 表
# 配置，见 source_mysql.go）。Encoder 是无状态的（MinHash (a, b) 系数、opcode
# 词表都在构造时固化），跨 Router 实例/跨请求共享一份既符合 Go 端"启动期构建"
# 的形态，也避免每次 encode() 重新跑 607 步 LFG 初始化（~545us 开销）。
_ENCODER_SINGLETON = None


def _get_encoder():
    global _ENCODER_SINGLETON
    if _ENCODER_SINGLETON is None:
        from blockx._encoder import Encoder
        _ENCODER_SINGLETON = Encoder(k=128, seed=42)
    return _ENCODER_SINGLETON


class Router:
    """Router 能力后端：按参数发现匹配的函数名列表 + 合约地址 → 特征向量。

    构造时**必须**传入 ``router_id``——它会被强制写入 ``find_functions`` 的
    params，覆盖调用方传入的同名键。

    构造时会经 ``GetRouter`` RPC 校验 ``router_id`` 是否已在 router 表中注册：
    不存在的 id 直接抛 ``RouterNotFoundError``，避免把无效 id 一路带到查询期
    才以空结果集收场。仅在 BlockX executor 运行时内可用。
    """

    def __init__(self, router_id: str) -> None:
        if not router_id:
            raise ValueError("router_id is required")
        self._router_id: str = router_id
        self._validate(router_id)

    def _validate(self, router_id: str) -> None:
        """构造期校验 router_id：走 ``GetRouter`` RPC 确认它已在 router 表中注册。

        后端在 router_id 不存在时返回 ``NotFound``（见 chaintable/router
        go/service.go: errRouterNotFound），这里映射成用户可读的
        ``RouterNotFoundError``。非 NotFound 的 RPC 错误原样上抛；在 executor
        运行时外调用时，``_stub()`` → ``router_channel()`` 会抛 "no reachable
        endpoint" 的 ``RuntimeError``。
        """
        try:
            _stub().GetRouter(_pb2().GetRouterRequest(router_id=router_id))
        except Exception as exc:  # noqa: BLE001  # 需判定 gRPC 状态码
            if _is_router_not_found(exc):
                raise RouterNotFoundError(
                    f"router_id {router_id!r} not found: check that it is valid and registered"
                ) from exc
            raise

    # 服务端查询入参：code_hash（Debug 路径）、contract_id / query（Contract 路径）。
    # find_functions 至少需要其一，缺失时后端无从检索。
    _QUERY_INPUT_KEYS = ("code_hash", "contract_id", "query")

    # 相似度门限：只保留 score >= 0.8 的命中（score = 1 - distance，越大越相似，
    # self-match ≈ 1）。低于门限的噪声命中直接丢弃。
    _MIN_SCORE = 0.8

    def find_functions(self, params: Optional[dict[str, str]] = None) -> list[str]:
        """查询匹配给定参数的函数名列表。

        底层调用 chaintable/router 的 ``FindFunctionsWithScores`` RPC，本方法
        只保留 ``score >= self._MIN_SCORE``（0.8）的命中，返回其中的
        ``function_id`` 列表（list[str]，顺序即命中序，重复已去重）。

        Args:
            params: 查询参数字典。约定键：
                - ``code_hash``：Debug router 的查询键（selector hash），缺失时
                  后端直接返回空列表；
                - ``contract_id`` / ``query``：Contract router 的查询键——前者是
                  合约标识，后者是**已编码的特征向量**（JSON float 数组字符串，
                  如 ``json.dumps(encode(...))``）；传 ``query`` 时后端跳过
                  encode 链路，直接对 HNSW 索引检索；
                - ``router_id``：以构造时为准，调用方传入的同名键会被覆盖。

            至少需要 code_hash / contract_id / query 之一。

        Returns:
            匹配的函数名列表。
        """
        _require_executor_runtime()
        if params is None:
            params = {}
        if not any(k in params for k in self._QUERY_INPUT_KEYS):
            raise ValueError("one of code_hash/contract_id/query is required")
        # 强制覆盖：router_id 以构造 Router 时传入的为准，调用方无法改写
        params["router_id"] = self._router_id
        req = _pb2().FindFunctionsRequest()
        for k, v in params.items():
            req.params[k] = v
        resp = _stub().FindFunctionsWithScores(req)
        return [s.function_id for s in resp.scores if s.score >= self._MIN_SCORE]

    def encode(self, chain: str, contract_id: str) -> list[float]:
        """合约 id → 特征向量。

        读路径：
          1. blockdb 表 ``contract.contract.{chain}`` 取 ``code_hash``（按 ``id``
             = 合约 id 查）；
          2. blockdb 表 ``contract.code_features`` 取 ``opcode_counter`` /
             ``function_selectors`` / ``event_selectors``（按 ``id`` = code_hash）；
          3. 用 chaintable/router 同款 Encoder（MinHash k=128 + opcode 计数
             L2 归一化）编码成 384 维向量。

        Args:
            chain: 链名（如 ``"eth"``），用于拼 ``contract.contract.{chain}``。
            contract_id: 合约标识（EVM 合约地址，0x-prefixed hex）。

        Returns:
            长度 = 128 + 256 = 384 的 float 列表，每个元素是 float32 截断后的
            值（与 Go 端 chaintable/router/encoder bit-exact 相等，可直接灌
            HNSW 索引做最近邻）。

        Raises:
            LookupError: blockdb 行缺失（contract 没注册或没 features）。
        """
        _require_executor_runtime()

        # 惰性 import blockdb：避免 import blockx 就硬依赖 blockdb-py
        from blockdb import Table as _BlockdbTable

        # 1) contract.contract.{chain}: id = contract_id → code_hash
        contract_row = _BlockdbTable(f"contract.contract.{chain}").get_row(contract_id)
        code_hash = _extract_code_hash(contract_row)
        if code_hash is None:
            raise LookupError(
                f"contract.contract.{chain} has no row for id={contract_id}"
            )

        # 2) contract.code_features: id = code_hash → opcode/selectors
        feature_row = _BlockdbTable("contract.code_features").get_row(code_hash)
        if feature_row is None:
            raise LookupError(
                f"contract.code_features has no row for id={code_hash}"
            )

        # 3) 编码
        from blockx._encoder import Candidate

        cand = Candidate(
            id=code_hash,
            opcode_counter=_extract_dict_column(feature_row, "opcode_counter"),
            function_selectors=_extract_list_column(feature_row, "function_selectors"),
            event_selectors=_extract_list_column(feature_row, "event_selectors"),
        )
        return _get_encoder().encode(cand)
