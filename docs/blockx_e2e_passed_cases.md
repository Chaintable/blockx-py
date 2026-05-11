# blockx 端到端联调：当前已通过的 case 汇总

环境：dev2（coordinator `172.24.163.216:8080`，blockdb host `172.24.163.216`）
SDK：`blockdb-py @ main` (`e969fd7`) + `blockx-py @ main` (`e4f2a48`)
日期：2026-05-06

下面四个 case 按 **复杂度递增** 排列，**CASE 1** 是完整的"用户视角"主线流程（subscribe → submit → verify），**CASE 2/3/4** 是在主线基础上分别叠加 substrait operator AST、function 内部 import blockdb 这两类增量能力。

| Case | 入口（拿到 block 的方式） | operator | function 内 import blockdb | 写入 |
| --- | --- | --- | --- | --- |
| 1 完整 subscribe 链路 | `Subscribe.listen()` | ❌ | ❌ | ✅ 10→10（blockdb 直查 h=25015223 = 10 行）|
| 2A filter | `filter_rows` 选块 | filter(value>0) | ❌ | ✅ baseline h=25015224 → 10；operator h=25015225 → 2（=value>0 subset）|
| 2B dedup | `filter_rows` 选块 | deduplicate(block_id) | ❌ | ✅ h=25015225 → 1（=distinct block_id 数）|
| 3 channel-factory import | `filter_rows` 选块 | ❌ | ✅ `Table.get_row` 反查 | ✅ h=25015225 → 10（code_hash 字段是真链上 from/to 拼接）|

> **每个 case 都用 `blockdb._grpc_client.blockdb.filter_rows(target, "block_height = N")` 直查 target 表，确认 blockx 的 `BlockWriteResultHandler` 报告的 `written_rows` 与 blockdb 实际可读到的行数完全一致**。

---

## CASE 1 — 完整 subscribe 链路（用户主线流程）

**目的**：跑通最贴近真实用户用法的全链路：
*Subscribe 实时收 block → 用 block 构建 BlockTableCallConfig → 提交 task → blockx 写 target → 用 blockdb 直接查 target 验证。*

**配置**：
- source：`chaintable.trace.eth`（dev2 上有持续写入流）
- target：`token.token_transfer.eth`
- operator：**无**
- function：纯 record 转换，不 import 任何外部包

用户写的代码（一份完整可跑的脚本，去掉了 import os/time 那些八股）：

```python
import time
from blockdb import BlockTable
from blockdb.block_table import Subscribe
from blockx import BlockTableCallConfig, BlockWriteHandler, TaskBuilder

# 1) 用户定义 function：每行 trace → 一行 token_transfer
def trace_to_token_transfer(record, chain_id):
    addr_eeee = "0x000000000000000000000000000000000000EEEE"
    raw_v = record.get('value')
    try:
        v = float(raw_v) if raw_v not in (None, "") else 0.0
    except (TypeError, ValueError):
        v = 0.0
    return dict(
        id=record['id'],
        token_id=addr_eeee,
        from_addr=record.get('from_addr'),
        to_addr=record.get('to_addr'),
        value=v,
        tx_id=record.get('tx_id') or '0x',
    )

# 2) 订阅源表，每来一个 block 就丢一个 task
src = BlockTable("chaintable.trace.eth")
sub = Subscribe(tables=[src], start_at=int(time.time()) - 5)

for table_id, block in sub.listen():
    cc = BlockTableCallConfig(block=block, triggerSources=[
        dict(table=src, func=trace_to_token_transfer,
             params=["${chaintable.trace.eth}", "eth"]),
    ])
    h = BlockWriteHandler(targetTable="token.token_transfer.eth", block=block)
    result = TaskBuilder.build(call_config=cc, handler=h).submit(timeout=120)
    assert result.task_result.success
    break  # demo: 收到一个 block 即停
```

**实测结果**（最近一次跑）：

```
[main] subscribing to chaintable.trace.eth (waiting up to 90s for next block)
[main] subscribe event: table=chaintable.trace.eth h=25015223 id=0x83ba1a0b99d02d32...
[verify-source] block h=25015223 has 10 trace rows
[main] submit task task_id=cdfcd449d5f546acacac76eeed71dc71
[main] result ok=True failure_code='' dt=0.28s
  plugin[0] name='BlockWriteResultHandler' success=True payload=b'{"written_rows":10}'

[verify-target] target rows for this block = 10 (expected 10)
  id=240ab9a3... from=0x000000000004... to=0xc02aaa39b223... tx=0x06b912dc2bda...
  id=34f5ad5e... from=0x000000000004... to=0xdac17f958d2e... tx=0x06b912dc2bda...
  id=3e218797... from=0x000000000004... to=0xc02aaa39b223... tx=0x06b912dc2bda...
  ...
```

链路全段通：
- subscribe yield 真实链上 block `h=25015223`（10 行 trace）
- task submit `dt=0.28s`，`success=True`
- `BlockWriteResultHandler` 报告 `written_rows=10`
- **blockdb 直查**：`filter_rows("token.token_transfer.eth", "block_height = 25015223")` 返回 **10 行**，地址/tx 与 source block 一一对应（同一 tx_id `0x06b912dc2bda...` 切了多行 trace 出去）

**对应脚本**：`test/repro_subscribe_to_blockx.py`

> 备注：subscribe 依赖 dev2 的 trace writer 处于 active 状态。如果 writer 停了，`Subscribe.listen()` 会一直阻塞收不到事件（这种状态下后续 case 改用 `filter_rows` 直接选已落库的 block 跑）。

---

## CASE 2 — 加 operator AST（filter / deduplicate）

**目的**：验证 substrait 风格的 operator 字段能被 blockx 解释，function 收到的是 operator 处理后的子集。

source 选块方式：用 `filter_rows` 拿一个已存在的 block（`block_height` 最新降序取 1，最近一次跑是 `h=25008629`，10 行 trace）。

### 2A — filter

用户写的代码：

```python
from blockdb import BlockTable, Column
from blockdb.operator import filter as op_filter
from blockx import BlockTableCallConfig, BlockWriteHandler, TaskBuilder

src = BlockTable("chaintable.trace.eth")
operator = op_filter(Column('value') > 0)        # → substrait AST

cc = BlockTableCallConfig(block=block, triggerSources=[
    dict(table=src,
         func=trace_to_token_transfer,
         params=["${chaintable.trace.eth}", "eth"],
         operator=operator.to_dict()),           # 关键：把 operator 字典塞进 trigger
])
h = BlockWriteHandler(targetTable="token.token_transfer.eth", block=block)
result = TaskBuilder.build(call_config=cc, handler=h).submit(timeout=60)
assert result.task_result.success
```

`operator.to_dict()` 序列化出来的片段：

```json
"operator": {
  "relations": [
    {
      "read": {
        "common": {"direct": {}},
        "base_schema": {"names": ["value"]},
        "named_table": {"names": ["source_table"]}
      }
    },
    {
      "filter": {
        "common": {"direct": {}},
        "input": {"relation_id": 0},
        "condition": {
          "scalar_function": {
            "function_reference": "gt",
            "arguments": [
              {"selection": {"direct_reference": {"struct_field": {"field": 0}}}},
              {"literal": {"i32": 0}}
            ]
          }
        }
      }
    }
  ]
}
```

**实测**（baseline / operator 各占一个 block，避免 dev2 上 `delete_rows` 当前走 kafka 报错）：

```
[setup] baseline block h=25015224; operator block h=25015225
[ground truth] baseline source rows=10; operator source rows=10, value>0 subset=2

[run #1] no operator on h=25015224
  -> ok=True written=10 dt=0.10s
  [blockdb verify] target rows at h=25015224 = 10

[run #2] WITH operator filter(value > 0) on h=25015225
  -> ok=True written=2 dt=1.03s
  [blockdb verify] target rows at h=25015225 = 2

[verdict]
  ✅ baseline wrote 10 = source(10)
  ✅ operator wrote 2 = expected value>0 subset (2)
  ✅ blockdb 直查 target h=25015225 = 2 行，与 written_rows 一致
```

**blockdb 验证**：`filter_rows("token.token_transfer.eth", "block_height = 25015225")` 返回 **2 行**，与 `BlockWriteResultHandler.written_rows=2` 一致；同 block source 是 10 行，`value>0` 子集恰好 2 行 → operator 被解释、生效。

### 2B — deduplicate

用户写的代码（与 2A 同结构，只换 operator）：

```python
from blockdb import BlockTable, Column
from blockdb.operator import deduplicate

src = BlockTable("chaintable.trace.eth")
operator = deduplicate(Column('block_id'))       # 同 block 的行 block_id 全相同 → 留 1 行

cc = BlockTableCallConfig(block=block, triggerSources=[
    dict(table=src,
         func=trace_to_token_transfer,
         params=["${chaintable.trace.eth}", "eth"],
         operator=operator.to_dict()),
])
result = TaskBuilder.build(
    call_config=cc,
    handler=BlockWriteHandler(targetTable="token.token_transfer.eth", block=block),
).submit(timeout=60)
```

`operator.to_dict()` 序列化出来的片段：

```json
"deduplicate": {
  "common": {"direct": {}},
  "input": {"relation_id": 0},
  "keys": [
    {"selection": {"direct_reference": {"struct_field": {"field": 0}}}}
  ]
}
```

**实测**（block `h=25015225`，10 行 source 全部同 block_id）：

```
[ground truth] source rows=10, distinct(block_id)=1 → 期望 dedup 后 written = 1
[run] operator = deduplicate(block_id)   -> ok=True written=1 dt=0.10s
[blockdb verify] target rows at h=25015225 = 1
  value=0.01608... from=0xea7f2d6e29772a61... to=0xdadb0d80178819f2... tx=0xb2adbdca39a29d90... block_h=25015225
  ✅ exact dedup match: 1 == distinct(block_id)=1
```

**blockdb 验证**：`filter_rows("token.token_transfer.eth", "block_height = 25015225")` 返回 **1 行**（只剩 dedup 后的代表行），与 `written_rows=1` 一致。

**关于 `base_schema.names` 顺序**：SDK 按列首次出现顺序生成（filter 表达式里的列先出现 → 然后 dedup keys 顺序），实测 blockx 按 names 数组动态映射列名，任意顺序均可。

**对应脚本**：
- `test/repro_operator_substrait.py`（filter）
- `test/repro_operator_deduplicate.py`（deduplicate）

---

## CASE 3 — function 内 `from blockdb import Table`（channel-factory 注入）

**目的**：验证 worker 进程内 blockx 自己装的 channel factory 能拦截 function 代码里 `from blockdb import Table` 发起的 gRPC 调用——这是 worker 端把用户函数对 blockdb 的访问劫持到自己 socket 的关键能力。

**配置**：
- source：`chaintable.trace.eth`
- target：`contract.contract.eth`
- operator：**无**
- function：在内部 import blockdb 并用源表 id 反查一行

用户写的代码：

```python
from blockdb import BlockTable
from blockx import BlockTableCallConfig, BlockWriteHandler, TaskBuilder

def trace_to_contract(record, code_hash):
    from blockdb import Table                                      # ← worker 端会被注入的 channel factory 拦截
    row = Table("chaintable.trace.eth").get_row(record['id'])      # ← 通过 worker 自己的 socket 走
    return dict(
        id=record['id'],
        creator=record.get('from_addr'),
        trace_id=record['id'],
        tx_id=record.get('tx_id'),
        code_hash=(row.get("from_addr") or "") + "_" + (row.get("to_addr") or ""),
        code_features=None,
        logic_contract_id=record.get('to_addr'),
    )

src = BlockTable("chaintable.trace.eth")
cc = BlockTableCallConfig(block=block, triggerSources=[
    dict(table=src, func=trace_to_contract,
         params=["${chaintable.trace.eth}", "code_hash_placeholder"]),
])
h = BlockWriteHandler(targetTable="contract.contract.eth", block=block)
result = TaskBuilder.build(call_config=cc, handler=h).submit(timeout=120)
assert result.task_result.success
```

**实测**（block `h=25015225`，10 行 source）：

```
[submit] ok=True failure_code='' dt=0.10s
  plugin[0] name='BlockWriteResultHandler' success=True payload={"written_rows":10}

[blockdb verify] target rows at h=25015225 = 10 (expected 10)
  id=23ca02f2... creator=0xea7f2d6e29772a61... code_hash=0xea7f2d6e..._0xdadb0d80... logic_contract_id=0xdadb0d80...
  id=2626f808... creator=0xf9b6a1eb0190bf76... code_hash=0xf9b6a1eb..._0x68b34658... logic_contract_id=0x68b34658...
  id=3f455cef... creator=0xf9b6a1eb0190bf76... code_hash=0xf9b6a1eb..._0x68b34658... logic_contract_id=0x68b34658...
  ...
```

**blockdb 验证**：`filter_rows("contract.contract.eth", "block_height = 25015225")` 返回 **10 行**，与 `written_rows=10` 一致。`code_hash` 字段是 `from_addr + "_" + to_addr` 的拼接，地址都是真实链上数据，证明：
- worker 端能正确 `import blockdb`
- worker 端注入的 channel factory 把 `Table(...).get_row(...)` 的连接劫持到了它自己的 socket，并真正读到了源表数据
- 反查的源行内容与 trace 表一致（否则 code_hash 会和源 from/to 对不上）

**对应脚本**：`test/repro_function_uses_blockdb.py`

**依赖**：`blockdb-py @ main`（含 `feat/new-channel-factory` 已合并的 commit `2270f9c`），在 `blockdb/_grpc_client/connection.py` 里暴露了 `set_channel_factory()` 钩子，供 worker 端在加载用户代码前把 channel 工厂替换成自己的实现。

---

## 整体小结

到目前为止，blockX worker / blockDB 之间需要 SDK 走通的路径全部验证过：

| 维度 | 状态 |
| --- | --- |
| **block 入口** | Subscribe（CASE 1，真实链上 block）+ filter_rows 选已存在 block（CASE 2/3） |
| **task 三步流程**（RequestSlot → Submit → GetResult） | ✅（4 个 case 都走通） |
| **operator AST 解释**（substrait 子集） | ✅ filter / deduplicate；按 `base_schema.names` 数组动态映射列名 |
| **function 体内 `from blockdb import Table`** | ✅ worker 端 channel factory 拦截成功 |
| **写入 target 表** | ✅ `BlockWriteResultHandler` 返回 `{"written_rows": N}`，blockdb 直查 N 行 |

剩下没在这次跑的：
- operator + function 内 import blockdb 的组合（CASE 2 + CASE 3 叠加）—— 当前 SDK 已支持，没单测过
- 多源 trigger（`triggerSources` 多于一个）
- operator 拓展到 `join` / `aggregate` 等 substrait 关系（目前只支持 filter / deduplicate）

环境抖动备忘（这次踩到的）：
- blockx worker 心跳掉光时 `ReserveWorkerSlot` 直接报 `UNAVAILABLE: worker view stale: all heartbeats timed out` —— SDK 没问题，重试也无用，等 worker 恢复
- `chaintable.trace.eth` writer 停了的话 `Subscribe.listen()` 永远阻塞；CASE 1 是看见 writer 在跑（`_updated_at` 一直在前进）才能跑通
- 沙盒 block 表 `upsert_block(sync=True)` 会挂（没有下游 sink 让 sync 等回执），改 `sync=False` 即可
- `delete_rows` 走 L1 写服务时报 `publish table update: Unknown Topic Or Partition`（kafka topic 缺失）—— dev2 当前清理目标表的 truncate 操作走不通；脚本改成 baseline / operator 各占独立 block_height，用 `block_height = N` 过滤 target 验证写入