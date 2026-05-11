# Backfill Progress

> 配套 `backfill_plan.md`。每个 phase 完成时回 plan 对照验收点，本文勾选 + 在 decision log 补记关键实测结论。

---

## Phase 0 — 准备 + scan client wrapper

- [x] P0.1 ~~blockx-py 分支~~（推迟到 Phase A，本 phase 不动 blockx-py）
- [x] P0.2 blockdb-py: `connection.table_scan_channel()`（port 8013，environ `BLOCKDB_TABLE_SCAN_PORT`）—— `feat/scan-client` 分支
- [x] P0.3 blockdb-py: `table.scan()` + `scan_iter()`（list 版 + 生成器版）；mock 同步；`Table.scan_iter()` 也加上
- [x] P0.4 `blockdb-py/test/scan_smoke.py`：filters 多种 + by_column range + columns_to_get + 错误探测
- [x] P0.5 实测 filters 字符串协议 → 见下方 decision log
- [ ] P0.6 blockdb-py 独立 PR 上线（等 commit + push）

## Phase A — SDK 改动 + 联调

- [x] A.1 `blockx/call_config.py`: `CallListCallConfig`（wire 字段名 `function`）
- [x] A.2 `blockx/handler.py`: `ReturnValueResultHandler`
- [x] A.3 `blockx/task.py`: 解耦类型 + plugin_name 跟 handler 走
- [x] A.4 `blockx/__init__.py`: re-export
- [x] A.5 `test/repro_batch_backfill_returnvalue.py` ✅（50 行 / 5 并行通过）
- [x] A.6 `test/repro_batch_backfill_blockwrite.py` ✅（block 填法 b 唯一可行；30/30 写入；blockdb 验回 20/20）。**2026-05-07 复测**：9 task（6 非空 + 3 空 callList）全 success，14/14 写入 + height 对齐 → Q-A11 服务端已修
- [x] A.7 workers=1 vs 5 wall-clock 对比 ✅ 1.45×（dev2 worker 池只有 ~1-2 个，client fan-out 工作）
- [x] A.8 子 chunk 抛异常 → 其他 chunk 不丢 ✅（4/4 good 保留，bad 单独 CALL_FAILED）
- [x] A.9 实时 CASE 1 烟测不破坏 ✅（subscribe → task → written 10/10，blockdb 验回 10/10）
- [ ] A.10 blockx-py PR 上线

## Phase B — `trace_to_contract`（待用户给新版 function）

- [ ] B.0 用户给修改后的 function 源码（依赖 chaintable.trace.eth + ChainState）
- [ ] B.1 stub 版本：跳过 ChainState，type 过滤 + 直传字段，写到 `contract.contract.eth`
- [ ] B.2 完整版本：用户新版 function 接进来，跑 1000 行验正确性
- [ ] B.3 压测：100K 行起步，chunk_size × max_workers 矩阵
- [ ] B.4 trace.data 列是否预算 code_hash 实测
- [ ] B.5 `from sdk.blockchain import ChainState` 在 worker 环境可用性确认

---

## Decision Log

> 实测结论 / 服务端约定 / 不可逆设计选择都进这里。日期用绝对日期。

### 2026-05-07 Phase 0：blockdb scan filters 协议实测

跑 `blockdb-py/test/scan_smoke.py` + 二轮 inline 探测，结论：

**filters 字符串 = TiDB 上的原生 SQL `WHERE` 子句**（服务端最后一个错误信息暴露内部 query：`... WHERE <filters> ORDER BY \`block_height\` LIMIT ?`）。

**支持**：
- 整数比较：`block_height = X` / `>=` / `<` / `<=` ✅
- 布尔连接：`AND` / `OR` / `NOT (...)` ✅
- `IN (int, int, ...)` ✅
- `BETWEEN X AND Y` ✅
- 反引号包列名：`` `block_height` = X `` ✅
- 单引号字符串字面量：`type='xxx'` ✅（非敏感词）
- 单/双引号本身**不是**禁用字符

**禁用 / 限制**：
- ⚠️ **SQL 关键字 substring 黑名单**（"potentially dangerous SQL"）：filters 字符串里**整词出现 `create` / `create2` / `suicide`** 等 SQL DDL 关键字立刻被拒。`'cre' / 'crea' / 'creat'` 都过；变 `'create'` 立拒。**和引号无关**，纯 substring 匹配
- 服务端 SQL 模板已固定 `ORDER BY block_height LIMIT ?`，外层再加 `LIMIT` 会语法错
- bytes 列（如 `from_addr`）裸 hex 字面量做 `=` 比较会报"binary to utf8mb4"，要 `unhex(...)` 或 `hex(col)=...`
- `LIKE 0x...` 直接语法错（要 quote 成字符串才行）

**对回填的影响**：
- ✅ 按 `block_height` 段拉数据完全 OK（这是回填的主用法）
- ❌ trace_to_contract 想在 scan 里 filter `type IN ('create','create2','suicide')` **不行**——`create` / `suicide` 都被黑名单拦
- → **变通**：scan 时只按 `block_height` 段拉，type 过滤在 Python 客户端做（trace.eth 一段 block 数据 ~10 行/block，不算大）
- → **要问服务端组（新 Q-B10）**：DDL 关键字 substring 黑名单能不能改成 token-aware（只在裸语句而不是字符串字面量内禁），或者给个白名单参数化接口

**4MB gRPC message limit 风险**：
- 单 `block_height = X` 全列 scan 一段 block 的 trace.eth call 类型行就 ~10MB，超过 gRPC 默认 4MB
- 解法：scan 时用 `columns_to_get` 缩列；或调 channel options `grpc.max_receive_message_length`；或用 `scan_iter` 流式（但 stream 内单 message 仍受限）
- Phase A 测试体量小不会触发，Phase B 压测必踩

### 2026-05-07 Phase 0：scan 客户端 API 形状

- 双 API：`scan(...)` 返回 `list[dict]`（buffered），`scan_iter(...)` 是 generator（流式）
- 服务端 stream 是 `ScanResponse` 携 `ResultSet`（含 columns + rows），客户端按 row 逐个 yield
- `Table.scan` / `Table.scan_iter` 也都加上了

### 2026-05-07 Phase A：BlockWriteHandler 在 callList 路径下的 block 字段填法（Q-B0）

**模型决策（最终）**：**回填必须 by-block 切 task** —— 一个 source block 对应一个 task，handler.block 填该 source block。多 block 之间**并行**提交。这跟实时路径完全对称。

详细实测：

1. **handler.block 必须非空**（否则 `PLUGIN_FAILED`）：
   - `block=None` ❌ PLUGIN_FAILED
   - `block={}` ❌ PLUGIN_FAILED
   - `block = 一个有 id/height/timestamp 的对象` ✅

2. **handler.block 给 target 行盖戳**：实测跨 3 个 source heights (25041063/64/65) 的 30 行用同一个 handler.block (h=25041063)，target 表里 30 行 block_height **全部** = 25041063；源 h=64/65 的 20 行被错误盖成 63（`/tmp/_verify_block_attr.py`）。
   - **服务端忽略 function 输出 dict 里的 block_height/block_id**，target 行的 block 信息**只来自 handler.block**
   - 跨 block 拼一个 task 会丢源 block 信息

3. **正确做法**：`groupby(rows, key="block_id")` → 每组一个 task，handler.block = 该 source block。多个 task 用 `ThreadPoolExecutor` 并行提交。
   - 实测 5 个 block 并行：50/50 写入 ✅、target.block_height ↔ source.block_height **逐行对齐** ✅、wall=0.04s
   - 见 `test/repro_batch_backfill_blockwrite.py`（by-block 模型）

4. **同 block 行特别多怎么办**（>4MB gRPC limit 时要拆）：未实测。同一 source block 的多个 chunk 共用同一个 handler.block，但**多次 task 写同一 block 是否覆盖 / 竞争**未知 → 留 Phase B 压测时验

### 2026-05-07 Phase A：CallListCallConfig + ReturnValueResultHandler 通路

`test/repro_batch_backfill_returnvalue.py` ✅：
- 50 行 trace、5 chunk × 10、ThreadPoolExecutor max_workers=5
- `handler_result` 实测**直接是 `list[dict]`**（不是 `{"results": [...]}` 包裹），SDK 兜底两种格式都接
- wall_clock=0.03s（trivial function，几乎全是网络 RTT）

### 2026-05-07 Phase A：空 callList 服务端已支持（Q-A11 closed）

服务端修复后复测 `repro_batch_backfill_blockwrite.py`：
- 9 source block（filter `value>0` 后 6 个有数据 + 3 个空），每 block 一个 task，5 worker 并行
- 全部 9 个 task `task_result.success=True`；3 个空块 `written_rows=0`；6 个非空块共写入 14 行
- target.block_height ↔ source.block_height 全对齐（14/14）
- wall=1.28s

→ 回填 by-block 模型可以放心地为空块也提交 task 做"已处理"标记，不需要客户端跳过。

### 2026-05-07 Phase A：发现 SDK 限制（新增 Q-A1）

**function 体里引用模块级常量（globals / 顶层 const）→ worker 端 NameError → CALL_FAILED + plugins=[]**

原因：`call_config._callable_to_source` 只 `inspect.getsource(func)` 取函数本体，闭包变量 / 模块级 const / 同模块的 helper 函数都不会被打进 sourceCode。

实测：function 引用 `GLOBAL_C = "hello"` 立刻 CALL_FAILED；inline 进函数体后正常。

**变通**：用户写 function 时把所有依赖 inline 进函数体（不能用模块级常量）。

**长期修**：见 Q-A1。trace_to_contract 里大量 helper 函数 / 黑名单 const，这条不解会非常痛。

---

## Open Blockers

> 动态维护。解了划掉但保留，便于追溯。

- _（暂无）_

---

## Open Questions（待问 / 待回）

承接 `backfill_plan.md` § Phase B：

| # | 问题 | 状态 |
| --- | --- | --- |
| Q-A1 | SDK `_callable_to_source` 只取函数本体，模块级 const / helper / 闭包变量都不传给 worker。改进方案：(a) 用 `inspect.getclosurevars` capture + 序列化注入到 sourceCode 头；(b) 用 `dill` 整体 pickle 传值；(c) 让用户传一个完整 module / 文件路径，SDK 整包发。优先级高（trace_to_contract 一定踩） | 待评估 |
| Q-A11 | 服务端当前**拒绝空 callList**（CallListCallConfig 走到 BUILDER_FAILED）。回填里 filter 后某 block 行数=0 时，期望 `callList=[] + handler.block 带 block 信息` 提交一个 task 让 blockx 标记"已处理"，避免漏块。需服务端 task builder 接受空 callList，并写一行带 block 信息的 marker 行 | ✅ 已解（2026-05-07）：服务端已支持空 callList。`repro_batch_backfill_blockwrite.py` 9 task（3 空 + 6 非空）全 success；空块 written=0 + ok=True |
| Q-B0 | `BlockWriteHandler` 在 callList 下 `block` 字段填什么 | ✅ 已解：必须非空 + **必须 by-block 切 task**（handler.block 给 target 行盖戳，跨 block 拼一个 task 会丢源 block 信息） |
| Q-B11 | 同一个 source block 行数超过 4MB gRPC limit 时拆多 task：多次 task 写同 block 是否覆盖 / 竞争？ | 待 Phase B 压测验 |
| Q-B1 | `from sdk.blockchain import ChainState` 在 worker 环境可用否 | 等用户回 |
| Q-B4 | `chaintable.trace.eth.data` 是否预算 code_hash | 等实测 |
| Q-B5 | 单行 function ChainState RPC 次数 → chunk_size 起点 | 等 B.0 |
| Q-B6 | dev2 worker 数 / coordinator 上限 → max_workers 起点 | 等用户回 |
| Q-B7 | height 段切 vs 行切 | 等压测 |
| Q-B8 | 1 亿行 cursor / 断点续传本轮做不做 | 等用户回 |
| Q-B9 | `failureCode == "0"` vs 空串语义 | 等用户回 |
| Q-B10 | scan filters 关键字黑名单（`create`/`suicide` 等被拒）能不能放宽 / token-aware？短期变通：客户端 Python 过滤 type | 等服务端组回 |
