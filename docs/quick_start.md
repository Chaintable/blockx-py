# blockx-py 快速上手

> ChainTable blockX Python SDK —— 任务层。基于 `blockdb-py` 构建 ETL 数据管道。

## 安装与配置

```bash
pip install git+https://github.com/Chaintable/blockx-py.git@main
pip install git+https://github.com/Chaintable/blockdb-py.git@main   # 配套依赖
```

```bash
# 唯一必须的配置：proxy 的 Unix socket。两个 SDK 的所有 RPC 都经它走：
#   sdk --UDS--> proxy --TCP--> blockx / blockDB
# 在 notebook / function 运行时里由平台自动注入；本地调试自己起 proxy 再指过去。
export PROXY_SOCKET_PATH=/tmp/chaintable-proxy.sock
```

> ⚠️ **直连 ELB / 内网 endpoint 已经不支持了**：老文档里的 `BLOCKX_COORDINATOR_ADDR`、
> `BLOCKDB_HOST` 都不再被读取，没设 `PROXY_SOCKET_PATH` 会直接 `RuntimeError`。
> 想跑纯本地不连后端：`BLOCKDB_CLIENT_MODE=mock`（或 `mode.set_mock(True)`）。

> 💡 **只想跑一条「源表 → 函数 → 目标表」的管道？** 下面示例 1、2 是手搭
> CallConfig + Handler + Task 的底层用法；日常直接用 [`Pipeline`](./api_reference.md#pipeline--trigger--source_row--上层封装推荐)
> 就够了——`pipe.backfill(...)` 回填、`pipe.update()` 实时，bundle / 集群 / slot / 对齐都不用管。

---

## 示例 1：实时订阅 + 单源表 → 单目标表

最典型的场景：从 `chain.trace.eth` 实时监听新区块，把 native ETH 转账的 trace
转换为 token_transfer 写入目标表。完整可跑脚本见 `test/token_test/trace_to_token_transfer.py`。

```python
from blockx import BlockTableCallConfig, BlockTableWriteHandler, TaskBuilder
from blockdb import BlockTable, Table, Subscribe


# 1. 定义转换函数（worker 入口）
#    - 所有常量 / 辅助逻辑 inline 进函数体（worker 沙箱不带外部 import 上下文）
#    - 返回 dict → 由 BlockTableWriteHandler 写入目标表；返回 None → 该行被过滤
def trace_to_token_transfer(record, chain_id):
    ADDR_EEEE = "0x000000000000000000000000000000000000eeee"

    if record.get("call_type") == "delegatecall":
        return None
    # zksync 的 fee，会与 tx fee 重复计算
    if record.get("to_addr") == "0x0000000000000000000000000000000000008001":
        return None

    raw_v = record.get("value")
    try:
        value = float(raw_v) if raw_v not in (None, "") else 0.0
    except (TypeError, ValueError):
        return None

    if not (value > 0 and record.get("tx_id")
            and record.get("from_addr") and record.get("to_addr")):
        return None

    return dict(
        id=record["id"],
        token_id=ADDR_EEEE,
        from_addr=record["from_addr"],
        to_addr=record["to_addr"],
        value=value,
        tx_id=record["tx_id"],
    )


# 2. 用 blockdb 拿源表 + 订阅
SOURCE = "chain.trace.eth"
TARGET = "token.token_transfer.eth"
src = BlockTable(SOURCE)
sub = Subscribe(tables=[src])

# 3. 每个区块构造一个 task，提交给 blockx
for table_id, block in sub.listen():
    cc = BlockTableCallConfig(
        block=block,
        triggerSources=[dict(
            table=src,
            func=trace_to_token_transfer,
            params=[f"${{{SOURCE}}}", "eth"],   # ${...} 是源表行占位符
        )],
    )
    handler = BlockTableWriteHandler(targetTable=TARGET, block=block)
    task = TaskBuilder.build(call_config=cc, handler=handler)

    res = task.submit(timeout=120.0)
    if res.task_result.success:
        n = (res.handler_result or {}).get("written_rows", 0)
        print(f"h={block.height} ✅ written={n}")
    else:
        print(f"h={block.height} ❌ fc={res.task_result.failure_code!r} err={res.error!r}")
```

**流程说明：**
1. `Subscribe.listen()` 实时推送新区块（单源表无需 `Aligned`）
2. `BlockTableCallConfig` 把 block + 源表 + 转换函数 + 占位符 params 打包
3. `BlockTableWriteHandler` 把 worker 函数返回的 dict 落到目标表
4. `task.submit()` 自动走 Coordinator → Worker → WatchTasks 全流程

---

## 示例 2：worker 内查 Online 表（event → token_transfer）

订阅 `chain.event.eth`，把 ERC20 `Transfer` / wrapped native 的
`Deposit` / `Withdrawal` 事件转成 token_transfer。worker 内通过
`blockdb.Table.get_row(...)` 查在线表 `token.token.eth` 拿 decimals 做精度换算。
完整可跑脚本见 `test/token_test/event_to_token_transfer.py`。

```python
from blockx import BlockTableCallConfig, BlockTableWriteHandler, TaskBuilder
from blockdb import BlockTable, Table, Subscribe


def event_to_token_transfer(record, chain_id):
    import json as _json
    from blockdb import Table as _Table       # worker 内重新 import

    ADDR_ZERO = "0x" + "0" * 40

    # WRAPPED / ERC404 名单：inline 进函数（worker 不带外部模块）
    WRAPPED_TOKEN_UUIDS = {
        "eth:0xc02aaa39b223fe8d0a0e5c4f27ead9083c756cc2",
        # ... 其余条目省略
    }
    ERC404_TOKEN_UUIDS = {
        "eth:0x9e9fbde7c7a83c43913bddc8779158f1368f0413",
        # ... 其余条目省略
    }

    def parse_params(raw):
        return _json.loads(raw) if isinstance(raw, str) else raw

    name = record.get("name")
    contract_id = record.get("contract_id")
    uuid_key = f"{chain_id}:{contract_id}" if contract_id else None

    # 分支 1：wrapped native 的 Deposit / Withdrawal
    if name in {"Deposit", "Withdrawal"} and uuid_key in WRAPPED_TOKEN_UUIDS:
        params = parse_params(record.get("params"))
        if not isinstance(params, list) or len(params) != 2:
            return None
        if name == "Deposit":
            to_addr, raw_amount = params; from_addr = ADDR_ZERO
        else:
            from_addr, raw_amount = params; to_addr = ADDR_ZERO
        return dict(
            id=record["id"],
            from_addr=str(from_addr).lower(),
            to_addr=str(to_addr).lower(),
            token_id=contract_id.lower(),
            value=int(raw_amount) / 1e18,
            tx_id=record.get("tx_id") or "0x",
        )

    # 分支 2：标准 ERC20 Transfer —— 需要查 token.token.eth 拿 decimals
    if name == "Transfer":
        params = parse_params(record.get("params"))
        if not isinstance(params, list) or len(params) != 3:
            return None
        from_addr, to_addr, raw_amount = params
        if not (isinstance(from_addr, str) and isinstance(to_addr, str)
                and isinstance(raw_amount, int)):
            return None
        if uuid_key in ERC404_TOKEN_UUIDS:
            return None

        # ★ 关键：worker 内 Online 表 lookup
        token = _Table(f"token.token.{chain_id}").get_row(contract_id)
        if not token:
            return None
        decimals = token.get("decimals")
        if decimals is None or decimals > 36:
            return None
        return dict(
            id=record["id"],
            from_addr=from_addr.lower(),
            to_addr=to_addr.lower(),
            token_id=token["id"],
            value=raw_amount / 10 ** decimals,
            tx_id=record.get("tx_id") or "0x",
        )

    return None  # 其他事件忽略


# 驱动侧和示例 1 一样：BlockTable → Subscribe → 每 block 一个 task
SOURCE = "chain.event.eth"
TARGET = "token.token_transfer.eth"
src = BlockTable(SOURCE)
sub = Subscribe(tables=[src])

for table_id, block in sub.listen():
    cc = BlockTableCallConfig(
        block=block,
        triggerSources=[dict(
            table=src,
            func=event_to_token_transfer,
            params=[f"${{{SOURCE}}}", "eth"],
        )],
    )
    handler = BlockTableWriteHandler(targetTable=TARGET, block=block)
    task = TaskBuilder.build(call_config=cc, handler=handler)
    res = task.submit(timeout=180.0)
    n = (res.handler_result or {}).get("written_rows", 0)
    print(f"h={block.height} ok={res.task_result.success} written={n}")
```

**Align 直觉：** 这里 “在同一 block 内查在线表” 就是最常见的对齐场景——
本块 event → 实时查 `token.token.eth` 的最新状态。要确保查在线表时上游已经
catch up 到当前高度，可以把多张表喂进 `blockdb.Aligned`（trigger 表
和 depends 表都要放进同一个 `Subscribe(tables=[...])`），让它根据 strict_align
表的共识高度等齐再 yield。

> 共识高度读的是 depends 表的 `<table>._height` 子表（下划线 `_height`，不是
> `.height`）——每行是一段已处理高度区间 `{block_height_start, block_height_end}`，
> 共识高度 = **起始高度最小那行的 `block_height_end`**（第一个连续区间的右边界，
> **不要求从 0 起**）；该表一行都没有时取 `start_height - 1`（`start_height` 是建表时定的
> 起始高度，比它低的高度按定义不存在）。因此 depends 表必须**从 `start_height` 起每个块
> 都提交 task**（空块也要提交空 task 推进 watermark），coverage 才连续、共识高度才会上涨；
> 否则 trigger 会一直 hold 在 gap 处。
>
> ⚠️ 另一个常见的"水位不涨"来源：上游那段是用 **bundle 写**（`upsert_block_bundle` /
> 回填）落的库——bundle 写按设计**不发订阅事件**，trigger 侧压根收不到那些高度。
> 那段要按高度自己回填补（`Pipeline.backfill`）。

> 💡 例子里 `_Table(f"token.token.{chain_id}").get_row(...)` 是直接读 L1 主表的**最新值**，
> 跨不过共识、也拿不到历史快照。规范写法是按当前区块查 L2 状态：
> `BlockTable("token.token.eth").get_state(contract_id, block)`（`block` 从 record 的
> `block_id` / `block_height` / `block_timestamp` 现造一个 `Block`）。

---

## 示例 3：使用 Function 对象传递内联代码

当不想直接传 callable，可以用 `Function` 对象显式管理代码。

```python
from blockx import BlockTableCallConfig, BlockTableWriteHandler, TaskBuilder, Function
from blockdb import BlockTable, Block

fn = Function(source_code='''
def _(record, chain_id):
    if not record.get("tx_id"):
        return None
    return {
        "id": record["id"],
        "from_addr": record.get("from_addr"),
        "to_addr": record.get("to_addr"),
        "value": float(record.get("value") or 0),
        "tx_id": record["tx_id"],
    }
''')

block = Block(id="0xblock...", height=25015000, timestamp="2026-07-21T08:30:00Z")   # timestamp 是 RFC3339 字符串
trace_table = BlockTable("chain.trace.eth")

call_config = BlockTableCallConfig(
    block=block,
    triggerSources=[{"table": trace_table, "func": fn, "params": ["${chain.trace.eth}", "eth"]}],
)
handler = BlockTableWriteHandler(targetTable="token.token_transfer.eth", block=block)
task = TaskBuilder.build(call_config=call_config, handler=handler)
result = task.submit()
print(result.task_result.success)
```

---

## 示例 4：调用另一个已注册的 Function（子调用）

```python
from blockx import function

# function_id = "space.name"；业务参数按位置传
result = function.call("scope.my_func", "arg1", 42, {"key": "value"}, timeout=5)
print(result)
```

- 在 **worker 里**跑（`BLOCKX_EXECUTOR_RUNTIME=1`）：走同一个 task 内的子调用，留在同一棵
  task tree 里，不重新发 RPC；deadline 继承自外层，**不可放宽**。
- 在本地 / notebook 里跑：走 sync-invoker RPC（同样需要 `PROXY_SOCKET_PATH`）。
- 失败抛 `FunctionInvokeError`，带 `code` / `message` / `retryable` / `call_id`。

> ⚠️ 老 API `from blockx import callFunction` 已经**不存在**了，改用 `blockx.function.call`。

---

## 示例 5：使用 Operator 管道做数据预处理

结合 `Operator` 管道，在 triggerSources 中附加 filter/deduplicate 预处理。

```python
from blockdb import Column, BlockTable, Operator
from blockx import BlockTableCallConfig, BlockTableWriteHandler, TaskBuilder

trace_table = BlockTable("chain.trace.eth")

# 构造 Operator 管道：过滤 value > 0 的 Transfer 事件，按 tx_id 去重
# 注意：条件要合并进一个 filter（用 &），不支持级联 .filter(A).filter(B)
op = (
    Operator()
    .filter((Column("value") > 0) & (Column("name") == "Transfer"))
    .deduplicate(Column("tx_id"))
)

def simple_transform(record, chain_id):
    return {"id": record["id"], "value": float(record.get("value") or 0)}

call_config = BlockTableCallConfig(
    block=block,
    triggerSources=[dict(
        table=trace_table,
        func=simple_transform,
        params=["${chain.trace.eth}", "eth"],
        operator=op,            # 附加 operator 管道（对象直接传；dict / JSON 串也认）
    )],
)
handler = BlockTableWriteHandler(targetTable="result.table.eth", block=block)
task = TaskBuilder.build(call_config=call_config, handler=handler)
result = task.submit()
```

bundle 回填也支持：`BlockBundleCallConfigTemplate` 的 `triggerSources[i]["operator"]`，
过滤在后端执行（SDK 侧不再有 Spark 预过滤那条路）。

---

## 示例 6：历史回填（推荐用 Pipeline）

```python
from blockx import Pipeline, Trigger, SOURCE_ROW

pipe = Pipeline(
    triggers=[Trigger(table="chain.trace.op", func=trace_to_token_transfer,
                      params=[SOURCE_ROW, "op"])],
    target_table="token.token_transfer.op",
)

# 历史回填：整段走 bundle（1000 块/个，快），首尾零头走逐块（精确）
pipe.backfill(block_start=25_000_001, block_end=25_100_000)

# 实时：先补一次块追平，然后长驻订阅（不会自己退出）
# pipe.update()
```

- `block_end` 不填 = 追到上游的**严格共识高度**（trigger + depends 取 min）；填得比它高直接报错。
- 进度、失败区间、重跑命令都会自动打印，平时不用接返回值；要程序化判断就接 `BackfillResult`
  （`ok` / `written_rows` / `failed_ranges`）。
- ⚠️ 打印里的「已提交」= worker 受理了，**不等于数据已落表**（写库后台异步），
  真实进度看目标表的 `_write` 表。

不想用 Pipeline、要自己按 bundle 号控制，就用 `backfill_block_bundles(...)`，
细节见 [API 参考](./api_reference.md#backfill_block_bundles--批量-bundle-回填)。

---

## 常见问题

**Q：`func` 参数可以传什么？**

- Python callable（`def xxx(...):`）—— SDK 自动 `inspect.getsource` 抓代码
- `Function` 对象 —— 显式传 `source_code`
- 字符串 —— 当作 `functionId`

**Q：函数体有什么限制？**

函数体不能引用模块全局变量（worker 沙箱执行），常量和辅助逻辑请内联，用到的模块要在函数体内重新
`import`。返回值必须是 `dict` 或 `list[dict]`（或 `None` = 该行丢弃），由 ResultHandler 统一处理，
**不要在函数里自己写表**。`FLOAT` 列会以字符串传入，需自行 `float()` 转换。

**Q：task 报 `plugin not registered`，但函数明明跑完了？**

集群路由不对。blockx 有 block / bundle 两套集群：`BlockTableCallConfig` 走 block，
`InputsCallConfig` / `BlockBundleCallConfig` 走 bundle，而 **bundle 集群的 worker 没注册
`ReturnValueHandler`**，落过去要等所有 call 算完才在写入阶段挂。SDK 已经把带它的 task 自动
路由到 block 集群，会撞上这个报错的多半是显式传了 `submit(cluster="bundle")`。

同理，`BlockTableWriteHandler` 两个集群都注册了但**是两套实现**：block 集群那套只认 `block=`、
bundle 集群那套只认 `block_bundle=`，形状发错集群同样是算完才拒（报的是 `missing block` /
`config missing blockBundle`）。SDK 会在提交前 `ValueError` 拦下，撞上说明绕过了自动路由。

**Q：`task_id` 从哪里来？**

SDK 内部 `uuid4().hex` 自动生成，用户不需要传。如需 trace，从 `task.task_id` 读取。
