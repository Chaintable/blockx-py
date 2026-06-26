# blockx-py 快速上手

> ChainTable blockX Python SDK —— 任务层。基于 `blockdb-py` 构建 ETL 数据管道。

## 安装与配置

```bash
pip install git+https://github.com/Chaintable/blockx-py.git@main
pip install git+https://github.com/Chaintable/blockdb-py.git@main   # 配套依赖
```

```bash
export BLOCKX_COORDINATOR_ADDR=172.24.163.216:8080
export BLOCKDB_HOST=172.24.163.216
export BLOCKDB_CLIENT_MODE=real
```

---

## 示例 1：实时订阅 + 单源表 → 单目标表

最典型的场景：从 `chaintable.trace.eth` 实时监听新区块，把 native ETH 转账的 trace
转换为 token_transfer 写入目标表。完整可跑脚本见 `test/token_test/trace_to_token_transfer.py`。

```python
from blockx import BlockTableCallConfig, BlockWriteHandler, TaskBuilder
from blockdb import BlockTable, Table
from blockdb.block_table import Subscribe


# 1. 定义转换函数（worker 入口）
#    - 所有常量 / 辅助逻辑 inline 进函数体（worker 沙箱不带外部 import 上下文）
#    - 返回 dict → 由 BlockWriteHandler 写入目标表；返回 None → 该行被过滤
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
SOURCE = "chaintable.trace.eth"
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
    handler = BlockWriteHandler(targetTable=TARGET, block=block)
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
3. `BlockWriteHandler` 把 worker 函数返回的 dict 落到目标表
4. `task.submit()` 自动走 Coordinator → Worker → WatchTasks 全流程

---

## 示例 2：worker 内查 Online 表（event → token_transfer）

订阅 `chaintable.event.eth`，把 ERC20 `Transfer` / wrapped native 的
`Deposit` / `Withdrawal` 事件转成 token_transfer。worker 内通过
`blockdb.Table.get_row(...)` 查在线表 `token.token.eth` 拿 decimals 做精度换算。
完整可跑脚本见 `test/token_test/event_to_token_transfer.py`。

```python
from blockx import BlockTableCallConfig, BlockWriteHandler, TaskBuilder
from blockdb import BlockTable, Table
from blockdb.block_table import Subscribe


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
SOURCE = "chaintable.event.eth"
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
    handler = BlockWriteHandler(targetTable=TARGET, block=block)
    task = TaskBuilder.build(call_config=cc, handler=handler)
    res = task.submit(timeout=180.0)
    n = (res.handler_result or {}).get("written_rows", 0)
    print(f"h={block.height} ok={res.task_result.success} written={n}")
```

**Align 直觉：** 这里 “在同一 block 内查在线表” 就是最常见的对齐场景——
本块 event → 实时查 `token.token.eth` 的最新状态。要确保查在线表时上游已经
catch up 到当前高度，可以把多张表喂进 `blockdb.block_table.Aligned`（trigger 表
和 depends 表都要放进同一个 `Subscribe(tables=[...])`），让它根据 strict_align
表的共识高度等齐再 yield。

> 共识高度读的是 depends 表的 `<table>._height` 子表（下划线 `_height`，不是
> `.height`）——每行是一段已处理高度区间 `{block_height_start, block_height_end}`，
> 共识高度 = 从最低 start 起连续覆盖到第一个 gap 前的水位。因此 depends 表
> 必须**每个块都提交 task**（空块也要提交空 task 推进 watermark），coverage
> 才连续、共识高度才会上涨；否则 trigger 会一直 hold 在 gap 处。

---

## 示例 3：使用 Function 对象传递内联代码

当不想直接传 callable，可以用 `Function` 对象显式管理代码。

```python
from blockx import BlockTableCallConfig, BlockWriteHandler, TaskBuilder, Function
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

block = Block(id="0xblock...", height=25015000, timestamp=1717000000)
trace_table = BlockTable("chaintable.trace.eth")

call_config = BlockTableCallConfig(
    block=block,
    triggerSources=[{"table": trace_table, "func": fn, "params": ["${chaintable.trace.eth}", "eth"]}],
)
handler = BlockWriteHandler(targetTable="token.token_transfer.eth", block=block)
task = TaskBuilder.build(call_config=call_config, handler=handler)
result = task.submit()
print(result.task_result.success)
```

---

## 示例 4：在 blockX 引擎内调用远端 Function

在 blockX Worker 执行环境（如 Chaintable Notebook）中，可以调用已注册的远端函数。

```python
from blockx import callFunction

# 调用远端已注册的 function
result = callFunction("scope.my_func", arguments=["arg1", 42, {"key": "value"}])
print(result)
```

> ⚠️ `callFunction` 需要在 blockX 引擎环境内运行（domain socket 可用）。本地直接调用会报错。

---

## 示例 5：使用 Operator 管道做数据预处理

结合 `Operator` 管道，在 triggerSources 中附加 filter/deduplicate 预处理。

```python
from blockdb import Column, BlockTable, Operator
from blockx import BlockTableCallConfig, BlockWriteHandler, TaskBuilder

trace_table = BlockTable("chaintable.trace.eth")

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
        params=["${chaintable.trace.eth}", "eth"],
        operator=op.to_json(),  # 附加 operator 管道
    )],
)
handler = BlockWriteHandler(targetTable="result.table.eth", block=block)
task = TaskBuilder.build(call_config=call_config, handler=handler)
result = task.submit()
```

---

## 常见问题

**Q：`func` 参数可以传什么？**

- Python callable（`def xxx(...):`）—— SDK 自动 `inspect.getsource` 抓代码
- `Function` 对象 —— 显式传 `source_code`
- 字符串 —— 当作 `functionId`

**Q：函数体有什么限制？**

函数体不能引用模块全局变量（worker 沙箱执行），常量和辅助逻辑请内联。`FLOAT` 列会以字符串传入，需自行 `float()` 转换。

**Q：`task_id` 从哪里来？**

SDK 内部 `uuid4().hex` 自动生成，用户不需要传。如需 trace，从 `task.task_id` 读取。
