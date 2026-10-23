# blockx-py 快速上手

> ChainTable blockX Python SDK —— 任务层。配合 `blockdb-py` 搭「源表 → 函数 → 目标表」的数据管道。
> 完整参数见 [API 参考](./api_reference.md)。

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

没设 `PROXY_SOCKET_PATH` 会直接 `RuntimeError`。想纯本地、不连后端：`BLOCKDB_CLIENT_MODE=mock`。

函数要先在平台上注册（得到 `space.name` 形式的 function id），下面的 `func_id` 都是它。

---

## 示例 1：用 Pipeline（推荐）

把 `chain.trace.op` 里的 native 转账转成 token_transfer：

```python
from blockx import Pipeline, ROW

pipe = Pipeline(
    sources=[{
        "table_id":  "chain.trace.op",
        "func_id":   "token.trace_to_token_transfer",
        "args_tmpl": [ROW, "op"],          # 函数的位置参数；ROW 是源表的一行
    }],
    target="token.token_transfer.op",
)

pipe.backfill(start=25_000_001, end=25_100_000)   # 历史回填，跑完自动打印汇总
pipe.update()                                     # 实时，长驻不退出
```

- `backfill` 不传 `end` = 回填到上游已就绪的最高高度；传得比它高会直接报错，一个任务都不提交。
- 整 bundle（1000 块）的部分走快速路径，首尾零头逐块跑；失败的区间和重跑命令都会打印出来。
- `update` 先把目标表补到上游高度，再转实时订阅；漏掉的块后台自动补。
- 汇总里的「已提交」= worker 受理了，写库是后台异步的，真实进度看目标表的 `_write` 表。

函数里还会查别的表？把那些表写进 `requires`，没就绪的高度就不会被处理：

```python
pipe = Pipeline(
    sources=[{"table_id": "chain.event.eth", "func_id": "token.event_to_token_transfer",
              "args_tmpl": [ROW, "eth"]}],
    requires=["token.token.eth"],
    target="token.token_transfer.eth",
)
```

---

## 示例 2：函数长什么样

注册的函数就是普通 Python 函数，参数按 `args_tmpl` 的顺序传进来：

```python
def trace_to_token_transfer(record, chain_id):
    if record.get("call_type") == "delegatecall":
        return None                       # None = 这一行不产出

    value = float(record.get("value") or 0)   # FLOAT 列以字符串传入，先转一次
    if value <= 0 or not record.get("tx_id"):
        return None

    return {
        "id": record["id"],
        "token_id": "0x000000000000000000000000000000000000eeee",
        "from_addr": record["from_addr"],
        "to_addr": record["to_addr"],
        "value": value,
        "tx_id": record["tx_id"],
    }
```

- 返回 `dict` / `list[dict]` / `None`，由结果处理器统一写表，**不要在函数里自己写表**。
- 写区块表时，bundle 回填那条路不会替你补区块字段，返回的每行要自带 `block_id` / `block_height` / `block_timestamp`（从 `record` 里原样拿）。
- 函数里查别的表用 blockdb-py，按当前区块读：

  ```python
  def event_to_token_transfer(record, chain_id):
      from blockdb import StateTable
      token = StateTable(f"token.token.{chain_id}", record["block_id"]).get(record["contract_id"])
      if not token:
          return None
      ...
  ```

---

## 示例 3：手搭实时管道（订阅 + 逐块提交）

Pipeline 底下做的就是这件事，需要自己控制时才这样写：

```python
from blockx import ROW, BlockCallConfig, BlockTableWriteHandler, TaskBuilder
from blockdb import EventTable, Subscribe

trace = EventTable("chain.trace.eth")
sources = [{"table_id": trace, "func_id": "token.trace_to_token_transfer", "args_tmpl": [ROW, "eth"]}]
handler = BlockTableWriteHandler(target="token.token_transfer.eth")

for event in Subscribe(tables=trace).listen():          # 每个高度一次
    task = TaskBuilder.build(BlockCallConfig(block_id=event.block_id, sources=sources), handler)
    result = task.submit()
    if not result.task_result.success:
        print(f"h={event.block_height} failed: {result.error}")   # "CODE: 原因"
```

- handler 只填 `target`；写哪个块由 `BlockCallConfig` 决定。
- 目标是普通表换 `NormalTableWriteHandler`，时间表换 `TimeTableWriteHandler`。

---

## 示例 4：先试一下函数（不注册、不读链上数据）

`DirectCallConfig` 收内联函数和现成的参数，结果直接拿回来，不写表：

```python
from blockx import DirectCallConfig, ReturnValueHandler, TaskBuilder

def add(a, b):
    return {"sum": a + b}

task = TaskBuilder.build(DirectCallConfig(func_id=add, args_list=[[1, 2], [3, 4]]),
                         ReturnValueHandler())
print(task.submit().handler_result)
```

内联函数的函数体不能引用模块级的名字，用到的模块要在函数体内 import。

---

## 示例 5：先过滤再进函数（operator）

```python
from blockdb import C
from blockdb.operator import filter

sources = [{
    "table_id":  "chain.event.eth",
    "func_id":   "token.event_to_token_transfer",
    "args_tmpl": [ROW, "eth"],
    "operator":  filter((C.name == "Transfer") & (C.value > 0)).dedup("tx_id"),
}]
```

过滤在后端执行，`Pipeline` / `BlockCallConfig` / `BundleCallConfig` 的 source 都能带。

---

## 示例 6：在函数里调用另一个已注册的函数

```python
from blockx import function

result = function.call("space.my_func", "arg1", 42, timeout=5)
```

失败抛 `FunctionInvokeError`（带 `code` / `message` / `retryable`）。

---

## 常见问题

**`task_result.success` 是 True，表里却查不到？**
成功只代表 worker 跑完了、写入派出去了，写库是后台异步的，过一会儿才能查到；进度看目标表的 `_write` 表。

**报 `CALL_FAILED`？**
函数自己抛了异常，`result.error` / 回填汇总里带着异常内容。

**报 `PLUGIN_FAILED`？**
写目标表失败，通常是返回的行和表结构对不上（缺列、类型不对），或目标表不存在。

**报 `CHAIN_BLOCK_MISSING`？**
`chain.block.<链>` 里没有这些高度，拿不到区块 id，没法提交；等它补上后重跑这些高度。
