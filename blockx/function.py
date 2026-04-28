"""Function — 本轮（v1.0 first cut）不实现，Phase 6 只写伪代码。

TODO(phase 8): 两种模式
  - local: 从 blockdb.Table(SYSTEM_FUNCTION_TABLE).get_row(name) 拉元信息 → 本地执行
  - remote: 序列化到 task JSON，由 blockX node 调 function service endpoint 执行

本轮依赖都没齐，先不实现：
  - SYSTEM_FUNCTION_TABLE 的 table_id / schema 待定
  - blockX function service 的 proto 还没定义
  - runtime context 注入机制待 chaintable 团队给出
"""


class Function:
    def __init__(self, name: str, mode: str = "local"):
        raise NotImplementedError(
            "blockx.Function not implemented in v1.0 first cut; see Phase 8 TODO"
        )
