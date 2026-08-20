# §1.2 实时多源 + depends → 单目标 端到端测试（Handoff）

> 这是一份给另一个 AI 的任务交接文档。读完后请先和用户确认 §1 的几个问题，再给出 plan 才动手。

---

## 0. 任务一句话

跑通 `update_tutorial.md` §1.2：在 dev2 实时链路上，把 **trace + event（双 trigger，loose_align）** 加 **token.token.eth（depends，strict_align）** 经 `Aligned` 对齐后触发 function，统一写入 `token.token_transfer.eth` 单目标表，端到端验证至少 N 个 block 真实写入成功。

§1.1（单源 → 单目标）已跑通，参考 `blockx-py/test/repro_tutorial_1_1_token_transfer.py`。

**Scope：只动 `blockx-py` 和 `blockdb-py` 两个仓**，不碰 server 端（blockx Go 后端）。

---

## 1. 开始前请先和用户确认（重要）

读完整篇文档再问，问题尽量打包一次问完：

1. **链 / 表选择**
   - tutorial §1.2 用 eth 的 `chaintable.trace.eth` + `chaintable.event.eth` + `token.token.eth` → `token.token_transfer.eth`
   - 是直接照抄这套，还是要换？dev2 上这几张表都齐吗？

2. **`Table.get(row_id, height=...)` 这条 gap 的处理方式**（详见 §4 Gap-1）
   - 选项 A：SDK 内部用 `filter_rows("id = ? AND height <= ?")` 模拟（快但不一定语义对）
   - 选项 B：等 server 出真接口（阻塞）
   - 选项 C：function 里**不**用 depends 表的精确 height 读，先跑通 Aligned 主链路，depends 调用先写 stub
   - 默认建议：C（先证 Aligned 主链路通），把 A 留作后续

3. **`<table>._height` 子表的 schema 验证**（详见 §4 Gap-2）
   - ✅ 已在 dev2 实测：子表叫 `<table>._height`（下划线，不是 `.height`），
     每行是已处理高度区间 `{id:<uuid>, block_height_start, block_height_end}`，
     共识高度 = 从最低 start 连续覆盖到第一个 gap 前的水位。
     `Aligned._query_consensus_height` 已按此 schema 改好。

4. **跑通验收口径**
   - "跑通"是指至少一个 block 在双 trigger + 一个 depends 都到齐时被 yield、function 执行成功、目标表能查到对应行？
   - 具体要求 N（处理几个 block）和单 block 超时？参考 §1.1 是 `MAX_BLOCKS=3`、`PER_TASK_TIMEOUT=60s`。

5. **测试文件命名 / 放置**
   - 默认 `blockx-py/test/repro_tutorial_1_2_token_transfer.py`，对齐 §1.1 命名风格
   - 通过后是否要更新 `blockx-py/docs/blockx_e2e_passed_cases.md`？

不需要的确认就跳过；不要假设默认值往下做。

---

## 2. 用户视角参考（直接 inline，免得跳转）

来源：`/home/yangzichao/.claude/projects/-home-yangzichao-code-blockx/notes/update_tutorial.md` §1.2 / §1.3 / §1.4。完整文件请直接 Read 上面那条路径。

### §1.2 多源表，单目标表（用户视角期望写法）

```python
from blockx import (
    BlockTableCallConfig,
    BlockTableWriteHandler,
    TaskBuilder,
)
from blockdb import (
    BlockTable,
    Table,           # online 表，L1 接口
    Column,
    Aligned,
    filter,
)
from blockdb.block_table import Subscribe   # L2 Subscribe

# ---------- function 1：原生 ETH 转账 ----------
def trace_to_token_transfer(record, chain_id: str = 'eth'):
    if record['call_type'] == 'delegatecall':
        return None
    if not (record.get('value', 0) > 0 and record.get('tx_id')):
        return None
    return dict(
        id=record['id'],
        token_id='0x000000000000000000000000000000000000EEEE',
        from_addr=record['from_addr'],
        to_addr=record['to_addr'],
        value=record['value'],
        tx_id=record['tx_id'],
    )

# ---------- function 2：ERC20 Transfer 事件 ----------
def event_to_token_transfer(record, chain_id: str = 'eth'):
    if record['name'] != 'Transfer':
        return None
    params = record['params']
    if len(params) != 3:
        return None
    from_addr, to_addr, raw_amount = params

    # depends 表读取，必须限 height 避免读到未来数据
    token_table = Table(f'token.token.{chain_id}')
    token = token_table.get(record['contract_id'], height=record['height'])
    if not token or token['decimals'] is None:
        return None

    return dict(
        id=record['id'],
        token_id=token['id'],
        from_addr=from_addr.lower(),
        to_addr=to_addr.lower(),
        value=raw_amount / 10 ** token['decimals'],
        tx_id=record['tx_id'],
    )

# ---------- 驱动脚本 ----------
trace_table = BlockTable('chaintable.trace.eth')
event_table = BlockTable('chaintable.event.eth')
token_table = BlockTable('token.token.eth')     # depends

sub = Subscribe(
    tables=[trace_table, event_table, token_table],
    start_at=now() - 10 * MINUTES,
)
align = Aligned(
    sub,
    loose_align=[trace_table, event_table],   # 双 trigger
    strict_align=[token_table],               # depends
)

for block in align.listen():
    call_config = BlockTableCallConfig(
        block=block,
        triggerSources=[
            dict(
                table=trace_table,
                func=trace_to_token_transfer,
                operator=(filter(Column('value') > 0)),
            ),
            dict(
                table=event_table,
                func=event_to_token_transfer,
                operator=(filter((Column('name') == 'Transfer') | (Column('name') == 'Deposit'))),
            ),
        ],
    )
    handler = BlockTableWriteHandler(targetTable='token.token_transfer.eth', block=block)
    task = TaskBuilder.build(call_config=call_config, handler=handler)
    result = task.submit()
    if not result.task_result.success:
        print(f'h={block.height} failed: {result.error}')
```

### §1.3 Align 机制（语义规范）

`Subscribe` 监听所有表（loose + strict）的 watch 事件，拿到各自最新高度。`Aligned` 在此基础上做对齐——**所有表都对齐到同一高度 H 时才 yield**。

- **loose_align（trigger 表）**：watch 到达哪个高度，直接记为该表最新高度
- **strict_align（depends 表）**：watch 到达新高度时，**额外**查 blockDB 拿该表共识高度，记为最新
- 每次有表高度更新就检查：`所有 loose 表最新高度 ≥ H` 且 `所有 strict 表共识高度 ≥ H` → yield H

时序例：
```
trace watch 到 18000001  → loose_trace = 18000001
event watch 到 18000001  → loose_event = 18000001
token watch 到 18000000  → 查 gRPC 拿共识 = 18000000
对齐检查 H=18000001：strict_token=18000000 < 18000001 → 不触发
token watch 到 18000001  → 查 gRPC 拿共识 = 18000001
对齐检查 H=18000001：全 ≥ → yield block(h=18000001)
```

### §1.4 Best Practices（Hand-off 时已知坑）

- **空块也要提交**——确保目标表已处理当前高度
- **Function 仅返回 dict / list[dict] / None**，不指定 target table
- **单 Handler**——不支持 handler 列表
- **§1.1 实测踩过的坑（要继承）**：
  - worker 是 Py3.12 容器，function 内**不能引用闭包外全局名**，常量得直接内联
  - worker 把 FLOAT 列以 **str** 传入函数，比较前要 `float(...)` 转一次
  - worker 容器**只装了 blockdb**，没有 sdk / web3 / requests / evmole，function 里别 import

---

## 3. 现状（What's already there）

文件 + 行号都核过最新仓状态（截止本文档生成）：

| 组件 | 路径 | 状态 |
|---|---|---|
| `Aligned` 状态机 | `blockdb-py/blockdb/block_table/aligned.py:48` | **完整实现**。loose 维护 `set[height]` + block 缓存；strict 维护 scalar `currentConHeight`；对齐判定 `_check_aligned` 双 check；同 H 只 yield 一次 |
| `Subscribe(tables, start_at)` | `blockdb-py/blockdb/block_table/subscribe.py` | 多表 watch 已支持，yield `(table_id, Block)`；重连策略简单（见 Gap-4） |
| `BlockTable` / `Table` | `blockdb-py/blockdb/block_table/__init__.py`、`blockdb-py/blockdb/table/table.py` | `BlockTable` 用于 L2 watch；`Table` 是 L1 row 接口（depends 读用） |
| `BlockTableCallConfig.triggerSources` | `blockx-py/blockx/call_config.py:99` | **schema 已是 list**，多 trigger entry 直接传。`triggerSources` 每项支持 `table`/`func`/`functionId`/`code`/`params`/`operator` |
| `BlockTableWriteHandler` | `blockx-py/blockx/handler.py` | `BlockTableWriteHandler(targetTable=..., block=...)`，proto type = `BlockTableWriteHandler` |
| `TaskBuilder.build / submit` | `blockx-py/blockx/task.py` | 已通 §1.1 真链路 |
| §1.1 单源 repro（参考模板） | `blockx-py/test/repro_tutorial_1_1_token_transfer.py` | 已 pass，结构可直接抄 |
| `_query_consensus_height` 实现 | `blockdb-py/blockdb/block_table/aligned.py:115` | ✅ 已 dev2 实测并改好：读 `<table>._height` 区间表，合并连续区间算共识高度（见 Gap-2） |

注意：`triggerSources` 每项里的 `func` 是 callable，SDK 会用 `_callable_to_source` 取源码并加 `_ = <name>` 别名（服务端入口约定 `_`）。详见 `blockx-py/blockx/call_config.py:48-60`。

---

## 4. 已知 Gap（按阻塞优先级）

### Gap-1：`Table.get(row_id, height=...)` 不存在

**症状**：tutorial §1.2 里 `token_table.get(record['contract_id'], height=record['height'])` 这种带 height 的 point read 在 SDK 不存在。

**当前实际可用方法**（`blockdb-py/blockdb/table/table.py:17`）：
```python
def get_row(self, row_id):                                # 无 height
def batch_get_rows(self, row_ids):                        # 无 height
def filter_rows(self, filters, order_by, limit, offset):  # 字符串 filter
def scan(self, by_column, range_start, range_end, filters, columns_to_get):
```

**proto 也没有**：`blockdb-py/blockdb/_grpc_client/proto/l1.proto:17-22` 的 `GetRowRequest` 只有 `table_id` + `row_id`。

**处理方式（待 §1 第 2 条用户回复）**：
- A：SDK 包一层 `Table.get(row_id, height=h) → filter_rows(f"id = '{row_id}' AND height <= {h}", limit=1)`，作为前向兼容；语义需验
- B：等 server 加 proto + 真接口（这条不在我们 scope 内，会阻塞）
- C：先不管 depends 内读，function 里 stub 一个固定 token info，证 Aligned 主链路通；上线再换

### Gap-2：`<table>._height` 子表 schema —— ✅ 已实测并修正

**结论**：子表叫 `<table>._height`（下划线 `_height`，**不是** `.height`）。每行
是一段已处理的高度区间，**不是**单行 `{id:'0', end}`：
```
{id: <uuid>, block_height_start: int, block_height_end: int}
```
共识高度 = 从最低 `block_height_start` 起、合并连续/重叠区间后第一个连续段的
末尾（第一个 gap 之前的最高高度）。`Aligned._query_consensus_height` 已按此改：
```python
rows = Table(f"{table_name}._height").filter_rows(
    filters="", order_by="block_height_start asc", limit=0)
# sort by start, 合并连续区间, 返回第一个 gap 前的 cov_end
```

**dev2 实测值**（截止本次）：
```
token.token.eth        consensus_height = 25098817
contract.contract.eth  consensus_height = 25049438
chaintable.event.eth   consensus_height = 63
```

**复现命令**：
```bash
PYTHONPATH=/home/yangzichao/code/blockdb-py python3 -c "
import os; os.environ['BLOCKDB_HOST']='172.24.163.216'; os.environ['BLOCKDB_CLIENT_MODE']='real'
from blockdb.block_table.aligned import _query_consensus_height
print(_query_consensus_height('token.token.eth'))
"
```

**⚠ 重要陷阱**：派生表如果漏处理中间块（含「空块」没提交 task），`._height`
coverage 会出现 gap，共识高度就卡在 gap 前——这正是 token.token.eth 现在只到
25098817 的原因（回填时跳过了空块，298 行区间有 297 个 gap）。**driver 侧必须
让 depends 表每个块都提交 task（空块提交空 task 推 watermark）**，coverage 才连续。

### Gap-3：`Subscribe.listen()` 重连策略

`blockdb-py/blockdb/block_table/subscribe.py` 的 retry 是 `except Exception: continue`，会热循环。多表订阅 + 长跑期间 dev2 抖一下可能爆 CPU。**短期跑测试可以先不动，遇到问题再加退避**。

### Gap-4：§1.2 repro 测试文件不存在

`blockx-py/test/repro_tutorial_1_2*.py` 没有，需要新建。模板抄 §1.1。

---

## 5. §1.1 repro 模板要点（copy 时注意）

`blockx-py/test/repro_tutorial_1_1_token_transfer.py` 里值得继承的：

- 环境变量 setdefault（line 17-19）：
  ```python
  os.environ.setdefault("BLOCKDB_HOST", "172.24.163.216")
  os.environ.setdefault("BLOCKX_COORDINATOR_ADDR", "172.24.163.216:8080")
  os.environ.setdefault("BLOCKDB_CLIENT_MODE", "real")
  ```
- function 里常量内联 + FLOAT-to-str 防御（line 49-65）
- 主循环结构：`for ... in sub.listen():` → 构 call_config → 构 handler → submit → 收 result → 累计 → 达到 MAX_BLOCKS 退出
- 写入校验：跑完后用 `Table(target).filter_rows(...)` 直查目标表
- 源对账：用 `Table(source).filter_rows(filters=f"block_height = {h}", limit=2000)` 算下限

§1.2 在此基础上要变的：
- `for table_id, block in sub.listen()` → `for block in align.listen()`（Aligned 已经吞了 table_id）
- `triggerSources=[...]` 从 1 项变 2 项
- function 加一个 `event_to_token_transfer`（depends 部分按 §1 第 2 条用户回复决定）

---

## 6. 验收标准

`python3 test/repro_tutorial_1_2_token_transfer.py` 退 0，且：

1. **Aligned 真触发了**：至少 1 个 block 是双 trigger（trace + event）+ 1 个 depends 都到齐后 yield 出来的（看日志能区分）
2. **多 trigger 都生效**：同一 block 下，trace 和 event 各自的 function 都被调用、都有非空输出（plugin_results 里能看到两条）
3. **写目标表成功**：直查 `token.token_transfer.eth` 能看到刚处理的高度的行数 > 0
4. **depends 行为符合预期**（取决于 Gap-1 的处理选项）：选 A/B 时验 height-aware；选 C 时只验主链路通

跑通后更新 `blockx-py/docs/blockx_e2e_passed_cases.md`。

---

## 7. 环境 / 全局约束

- **dev2 联调**：`BLOCKDB_HOST=172.24.163.216`、`BLOCKX_COORDINATOR_ADDR=172.24.163.216:8080`
- **blockdb 端口段**：9201–9214（最近从 8009/15151/19302 等切换过来，commit `7313281`）
- **PYTHONPATH** 跑测试时需要 `/home/yangzichao/code/blockdb-py:/home/yangzichao/code/blockx-py`
- **worker 是 Py3.12**，function 内不可用全局闭包；FLOAT 列以 str 传入；只装 blockdb，没 sdk / web3 / requests / evmole
- **commit / PR / 文档不带 Claude / Co-Authored-By 署名**
- **Scope**：只改 `blockx-py` 和 `blockdb-py`，不动 server
- **分支策略**：从 main 切新分支（参考前一次 dev2 端口切换 PR 的做法），独立 PR
- **不要 amend / 不要 force push / 不要 --no-verify**

---

## 8. 关键路径汇总（一目了然）

### 必读（按重要性）
1. `blockx-py/docs/handoff_align_multi_trigger.md`（本文件）
2. `/home/yangzichao/.claude/projects/-home-yangzichao-code-blockx/notes/update_tutorial.md` —— 用户视角完整 §1.2 / §1.3 / §1.4
3. `blockx-py/test/repro_tutorial_1_1_token_transfer.py` —— §1.1 已通过的真链路 repro，§1.2 复用模板
4. `blockdb-py/blockdb/block_table/aligned.py` —— Aligned 实现（含开头大段语义 docstring）
5. `blockx-py/blockx/call_config.py` —— BlockTableCallConfig schema

### 代码改动 / 检查点
- `blockdb-py/blockdb/block_table/aligned.py:115` —— `_query_consensus_height` 的 row_id / 字段名按 Gap-2 实测结果调
- `blockdb-py/blockdb/block_table/subscribe.py` —— 重连退避（按需）
- `blockdb-py/blockdb/table/table.py:17` —— 如果选 Gap-1 方案 A，在这里加 `get(row_id, height=None)`
- `blockx-py/test/repro_tutorial_1_2_token_transfer.py` —— **新建**

### 参考
- `blockx-py/docs/blockx-grpc-tutorial.md` —— gRPC 协议层 tutorial（task JSON 结构）
- `blockx-py/docs/blockx_e2e_passed_cases.md` —— e2e 通过 case 登记，§1.2 通过后追加
- `blockdb-py/blockdb/_grpc_client/proto/l1.proto` —— L1 表 RPC（GetRow / FilterRows / Scan / Subscribe…）
- `blockdb-py/blockdb/_grpc_client/proto/l2.proto` —— L2 RPC（BlockSubscribeService）
- `blockx-py/blockx/handler.py` —— BlockTableWriteHandler
- `blockx-py/blockx/task.py` —— TaskBuilder / Task / TaskResult
- `blockx-py/blockx/function.py` —— Function（function-id / inline source 二选一）

### 容器 / 环境信息
- 用户记忆：`blockx worker (dev2) Python env` —— Py3.12 容器，只有 blockdb；没 sdk / web3 / requests / evmole

---

## 9. 推荐工作顺序

1. 读完本文档 + `update_tutorial.md` §1.2 + §1.1 repro 源码
2. 把 §1 那五个问题打包问用户
3. 用户答完后写 plan（建议结构：先验 Gap-2 → 决定 Gap-1 选项 → 写 repro → 跑 → 排错）
4. 用户认可 plan 后开始
5. 每完成一个里程碑（Gap-2 验完 / repro 跑通 / 提交 PR）汇报一次

不要：
- 跳过 §1 直接开始
- 假设 Gap-1 / Gap-2 的答案
- 改 server 端代码
- 加 Claude 署名
