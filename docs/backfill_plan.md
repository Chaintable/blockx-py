# 回填能力（init batch backfill）实施计划

> 接 v1.0 实时管道（已上线，4 个 e2e case 通过，见 `blockx_e2e_passed_cases.md`）。本计划只覆盖回填这条新支线。
>
> 进度跟踪在 `backfill_progress.md`。每个 phase 完成后回这个 plan 对照验收点，progress 文件勾选并补 decision log。

---

## Context

实时管道：`Subscribe` → `Task(BlockTableCallConfig + BlockWriteHandler)` → blockx 执行 function → 写回 target 表。

回填需求：从 height=0 / 某段区间把表里历史行批量喂给 function 处理。两种结果消费方式：
- **回传**到客户端（`ReturnValueResultHandler`）—— 用于探查 / debug
- **写表**（`BlockWriteHandler`，和实时同款）—— 真回填（trace_to_contract）

服务端 `CallListCallConfig` + `ReturnValueResultHandler` 已实现。客户端 SDK 把 callConfig + 新 handler 封出来；并行**不抽 SDK 类**，由压测脚本自己 ThreadPool 控制。

新分支：`feat/init-batch-backfill`（基于 main），blockx-py 内。

---

## 关键决策

| 决策点 | 结论 |
| --- | --- |
| 服务端 type 支持 | `CallListCallConfig` / `ReturnValueResultHandler` 已实现，**直接联调真链路** |
| CallListCallConfig wire schema | 服务端样例：`{"function": "", "code": {"sourceCode": "def _(...): ..."}, "callList": [[arg1, ...], ...]}`。入口函数名 `_`，复用现有 `_callable_to_source` 的 alias 逻辑 |
| 输入数据来源 | blockdb `TableScanService.Scan`（端口 8013，proto 已 ready，client wrapper 缺，见 § Phase 0）。**重点验 `filters` 字段**——按 height 段拉的核心能力 |
| Handler 选型 | A.6 用 `ReturnValueResultHandler` 验回传；A.7 用 `BlockWriteHandler` 验写表（同实时）。Phase B 真回填用 `BlockWriteHandler` |
| 并行模型 | **不抽 SDK 类**。压测脚本里直接 `ThreadPoolExecutor + task.submit()`。最多在 `test/` 放一个 ~15 行 helper，不进 `blockx/` |
| 单 task 体量 / 并发数 | 由压测脚本传，不进 SDK 默认值。第一次跑 chunk=200 / workers=10 当锚点，后面拿数据迭代 |
| 失败处理 | SDK 不做。压测脚本自己收 `as_completed` 异常 / `task_result.success=False`。本轮**不做**自动重试（避免压测前掩盖真问题） |
| `taskKind` | 已废弃，不接收 |

---

## Phase 0 —— 准备 + blockdb scan 客户端补全

1. 新分支 `feat/init-batch-backfill` off main（仅 blockx-py）
2. **blockdb-py 独立小 PR**（~30 行）：
   - `blockdb-py/blockdb/_grpc_client/connection.py` 加 `table_scan_channel()`（port 8013，environ `BLOCKDB_TABLE_SCAN_PORT`）
   - `blockdb-py/blockdb/_grpc_client/blockdb/table.py:52` 把 `NotImplementedError` 替换成真实现：`l1_pb2_grpc.TableScanServiceStub` + `ScanRequest(table_id, by_column, range_start, range_end, filters, columns_to_get)`，consume server-streaming `ScanResponse` → 拼 `list[dict]`，**同时给生成器版本**（大表别一次性吃光内存）
   - 确认 `table_mock.py:56` mock 实现还能用
3. **scan 验证脚本**（`blockdb-py/test/scan_smoke.py`）—— **重点测 `filters`**：
   - 等值：`filters="type = 'create'"`
   - 区间：`filters="block_height >= X AND block_height < Y"`
   - 复合：`filters="type IN ('create','create2') AND block_height >= X"`
   - 配合 `by_column + range_start + range_end`（不带 filters）
   - `columns_to_get` 缩列
   - 内存版 + 流式两种消费

> filters 字符串协议是 v1.0 plan Q1，目前没正式定。Phase 0 顺便摸清服务端到底吃哪种语法（SQL-like / JSON / DSL），结果记到 `backfill_progress.md` decision log。

### Phase 0 验收

- `blockdb._grpc_client.blockdb.scan(...)` 不再 raise NotImplementedError
- `scan_smoke.py` 里上述 3 种 filters 都能拉到行
- 流式版本对 1000+ 行不会一次性吃光内存
- decision log 记下 filters 协议的实测结论

---

## Phase A —— SDK 改动 + 通路联调

### A.1 文件改动清单

```
blockx-py/
├── blockx/
│   ├── call_config.py        # 改：新增 CallListCallConfig
│   ├── handler.py            # 改：新增 ReturnValueResultHandler
│   ├── task.py               # 改：放宽 Task 类型注解，plugin_name 跟 handler 走
│   ├── __init__.py           # 改：re-export
└── test/
    ├── repro_batch_backfill_returnvalue.py  # 新：CallList + ReturnValueResultHandler
    └── repro_batch_backfill_blockwrite.py   # 新：CallList + BlockWriteHandler
```

### A.2 `CallListCallConfig`（按服务端真实 wire schema）

```python
class CallListCallConfig:
    """type = "CallListCallConfig"。

    wire schema（服务端确认）:
        {"function": "", "code": {"sourceCode": "def _(...):\n    ..."},
         "callList": [[arg1, arg2, ...], ...]}
    """
    def __init__(self, func, callList):
        self.func = func
        self.callList = list(callList)

    def to_dict(self) -> dict:
        entry = _resolve_func({"func": self.func})
        function_id = entry.pop("functionId", "")
        code = entry.get("code", {"sourceCode": ""})
        return {"function": function_id, "code": code, "callList": self.callList}

    def to_proto_config(self) -> bytes:
        return json.dumps(self.to_dict(), ensure_ascii=False).encode("utf-8")

    def to_proto_type(self) -> str:
        return "CallListCallConfig"
```

> 服务端字段名是 `function`（不是 BlockTableCallConfig trigger 里的 `functionId`）。两边解耦——`_resolve_func` 输出格式不动，CallListCallConfig 自己改名。

### A.3 `ReturnValueResultHandler`

```python
class ReturnValueResultHandler:
    def to_dict(self) -> dict: return {}
    def to_proto_config(self) -> bytes: return b"{}"
    def to_proto_type(self) -> str: return "ReturnValueResultHandler"
```

### A.4 `Task` 解耦

`task.py:109-115` 现在硬绑 `BlockTableCallConfig + BlockWriteHandler`：
- 类型注解放鸭子类型（任意带 `to_proto_type/to_proto_config`）
- `_HANDLER_PLUGIN_NAME = "BlockWriteResultHandler"` 常量改成 `handler.to_proto_type()`，匹配不到回退第一条非空 plugin（已有兜底逻辑保留）

### A.5 `__init__.py` re-export

```python
from blockx._call_config import BlockTableCallConfig, CallListCallConfig
from blockx._handler import BlockWriteHandler, ReturnValueResultHandler
from blockx._task import TaskBuilder, Task, TaskResult
```

### A.6 测试 1：`repro_batch_backfill_returnvalue.py`

trivial function `passthrough(chain_id, row) -> dict` 验回传链路。
- scan 拉 50 行 trace（按 height 段，验 Phase 0 的 filters）
- 5 chunk × 10 行，**直接 `ThreadPoolExecutor`，不抽类**
- 每子任务 success；合并 `handler_result["results"]` id 集合 = 输入集合
- 同时跑 max_workers=1 vs 5，wall-clock 对比，确认并行真在 worker 端调度

### A.7 测试 2：`repro_batch_backfill_blockwrite.py`

function 输出形如 token_transfer dict，handler `BlockWriteHandler(targetTable="token.token_transfer.eth", block=???)`。

**block 字段实测三种填法**（结果记 progress decision log）：
- (a) `block=None`
- (b) callList 第一行所在的 block
- (c) `block={}` 空 dict

取服务端能跑通的那个。blockdb 直查 target 表，断言行数 = 输入行数。

### Phase A 验收

1. `from blockx import CallListCallConfig, ReturnValueResultHandler, BlockWriteHandler, TaskBuilder` 正常
2. `repro_batch_backfill_returnvalue.py` 退 0
3. `repro_batch_backfill_blockwrite.py` 退 0
4. workers=1 vs 5 wall-clock 明显下降
5. 故意子 chunk 抛异常时 `success=False`、其他 chunk 不丢
6. 实时 CASE 1 烟测仍能跑通

---

## Phase B —— `trace_to_contract` 正确性 + 压测

> ⚠️ **本轮不写 function 代码**，等用户给修改后的版本（已在改）。

新版 function 简化范围（用户给的方向）：
- 输入只用 `chaintable.trace.eth` 表 + 读节点 RPC（`ChainState`）
- 暂时直接 import 现有 sdk 里的 ChainState（`from sdk.blockchain import ChainState`），等 leafage 上线再切
- 不再嵌套 `from sdk.function import call`（即 extract_code_features 这块要么 inline、要么用别的 helper —— 等用户给）
- 不再 `OnchainTable.upsert_row`（function 只 return；写入交给 `BlockWriteHandler`）
- 不再反查 `OnlineTable(contract.contract.eth).filter(...)` 自己查自己

剩下要确认的（等用户给新版 function 时一起回）：
- Q-B0 `BlockWriteHandler` 在 callList 下 `block` 字段填什么 —— **A.7 实测可得，不必等 B**
- Q-B1 `from sdk.blockchain import ChainState` 在 worker 环境里是否可用（dev2 sdk module path）
- Q-B4 `chaintable.trace.eth.data` 列是不是预算了 code_hash（实测 1 行即可）

### Phase B 子阶段

- **B.1 stub 版本**：function 跳过 ChainState 调用，只过滤 `type IN (create, create2)` + 直传字段，写到 `contract.contract.eth`，验回填管道端到端
- **B.2 完整版本**：用户新版 function 接进来，跑 1000 行验正确性
- **B.3 压测**：100K 行起步，对照 chunk_size ∈ {20, 50, 200} × max_workers ∈ {1, 5, 20} 跑矩阵，看 throughput / 失败率 / worker CPU

### 压测策略待回（等数据出来再定）

| # | 问题 |
| --- | --- |
| Q-B5 | 单行 function 调几次 ChainState RPC（取决于新版 function），决定 chunk_size 起步 |
| Q-B6 | dev2 worker 数量 / coordinator 并发上限 → max_workers 起点 |
| Q-B7 | 按 height 段切 chunk（缓存命中）vs 按行均匀切 |
| Q-B8 | 1 亿行级别 cursor / 断点续传，本轮做不做？ |
| Q-B9 | `failureCode == "0"` vs 空串语义对齐 |

---

## 不做（scope cut）

- `BatchTask` / `TaskBuilder.build_batch` 抽象（压测脚本自己 ThreadPool）
- `taskKind`（proto 废弃）
- 自动重试 / 退避
- 进度持久化 / cursor（除非 Q-B8 需要）
- mock 链路（真链路联调）
- Phase B function 实现（等用户给新版）

---

## 提交节奏

- **PR1** blockdb-py：scan 客户端 wrapper（独立 review）
- **PR2** blockx-py `feat/init-batch-backfill`：CallListCallConfig + ReturnValueResultHandler + Task 解耦 + 两个 repro 测试
- Phase B 等问题回复后单独 PR

---

## 关键文件路径

**代码改动**：
- `blockdb-py/blockdb/_grpc_client/connection.py`
- `blockdb-py/blockdb/_grpc_client/blockdb/table.py`（line 52 `scan`）
- `blockx-py/blockx/call_config.py`
- `blockx-py/blockx/handler.py`
- `blockx-py/blockx/task.py`
- `blockx-py/blockx/__init__.py`

**新增**：
- `blockdb-py/test/scan_smoke.py`
- `blockx-py/test/repro_batch_backfill_returnvalue.py`
- `blockx-py/test/repro_batch_backfill_blockwrite.py`

**参考**：
- `init_run.md`（用户原稿 + wire schema 样例，已按本计划修订）
- `trace_to_contract_func.md`（旧 function，等用户新版替换）
- `blockx-grpc-tutorial.md`（worker proto + 调用流程）
- `blockx_e2e_passed_cases.md`（实时 4 个 e2e 通路，回填不应破坏）
- `blockdb-py/blockdb/_grpc_client/proto/l1.proto:74-91`（Scan proto）
