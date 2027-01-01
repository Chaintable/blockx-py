---
name: chaintable-sdk
description: "Write Python for Chaintable Functions and Notebooks with the blockdb, blockx, leafage and chaintable SDKs: parse block data in a Function, build a Pipeline that backfills and keeps a table updated, read and write Normal, Block Event, Block State and Time tables, call other Functions, read contract state at a block, subscribe to new blocks. Use whenever writing, reviewing or fixing code that imports blockdb, blockx, leafage or chaintable."
metadata:
  version: "1.0"
---

# Writing Chaintable SDK code

Chaintable code runs in one of two places, and most mistakes come from using a Notebook-only interface
in a Function. Decide where the code runs first, then follow the rules for that place.

| | Function | Notebook |
| --- | --- | --- |
| What it is | A saved, short computation: one input in, a return value out | A driver script run as an instance |
| Typical job | Parse one event, read one object's state at a block, convert a value | Backfill history, keep a table updated, batch jobs, scheduled refreshes |
| Entry point | `def _(...)`, positional parameters in the declared order | Top-level script |
| Writes tables | Never: return records and let the Pipeline or task write them | Yes, through table objects or a Pipeline |
| Reads tables | `get()` / `get_many()`, `query()`, `find()` | Everything, including `get_block_rows()`, `scan()`, `scan_iter()` |
| Calls other Functions | `function.call()` (`function.call_many()` in sync calls) | `function.call()`, `function.call_many()` |
| Runs Pipelines, tasks, subscriptions | No | Yes |

## IDs and chains

- Every table and Function is addressed by its full ID: `space.name` for Functions, Normal and Time Tables;
  `space.name.<chain>` for block tables, such as `demo.usdc_transfers.eth`.
- The official chain tables are `chain.block.<chain>`, `chain.tx.<chain>`, `chain.event.<chain>` and
  `chain.trace.<chain>`. Chain IDs are short strings such as `eth`, `bsc`, `base`, never EVM numbers.
- For scripts that cover several chains, get the list from `blockdb.list_chains()` instead of hard-coding it.
- Use only the user's own Space for writes. Other accounts' tables and Functions are read-only.

## Rules for Functions

1. The entry point is `def _(...)`. Parameters are positional and match the Function's declared parameters.
   Put `import` statements inside the function body.
2. The runtime is a restricted Python: the standard library (`json`, `math`, `decimal`, `datetime`, `re`,
   `hashlib`, `collections`, `itertools`, ...), `eth_abi` / `eth_utils`, and the four SDKs. No other packages,
   no network, no files, no threads.
3. Never write from a Function. Return one record (a dict), a list of records, or `None` to produce nothing for
   this input. Returned records must match the target table's columns.
4. A record for a block table must carry `block_id`, `block_height` and `block_timestamp`. Copy them from the
   source row the Function received. Bundle backfills fail without them.
5. Read at the block being processed. Pass the source row's `block_id` to `EventTable` / `StateTable` and to
   `leafage.EVM`, so a rerun reads the same data. Without `block_id`, reads return the latest value.
6. Not available in a Function: `get_block_rows()`, `Subscribe(...).listen()`, `Pipeline` and `TaskBuilder`
   (rejected before the code runs), table writes (rejected), and `scan()` / `scan_iter()` (Notebook only).
7. `function.call_many()` works only when the Function itself is called synchronously (console test, OpenAPI).
   A Function running inside a Pipeline or task must use `function.call()` one at a time.
8. Compute only from the arguments and what you read. No module globals across calls, no `time.time()`, no
   random choices: BlockX may run calls in any order, merge identical calls and retry failed ones.
9. Return JSON values. `UINT256` values arrive as Python `int`; return them as `int` for a table column, and as
   strings when the caller is an API client that may lose precision.
10. A child call runs within the caller's remaining time. Inside a Function, `function.call(..., timeout=...)` is
    accepted but ignored, so it cannot give one child call its own limit. From a Notebook, `timeout=` is at most
    5 seconds.

### Example: parse an event for a Pipeline

`chain.event.<chain>` rows have `id`, `contract_id`, `name`, `params` (decoded arguments in order), `topics`,
`data`, `tx_id`, `block_id`, `block_height` and `block_timestamp`.

```python
def _(event):
    sender, recipient, amount = event['params']
    return {
        'id': event['id'],
        'tx_id': event['tx_id'],
        'from_address': sender,
        'to_address': recipient,
        'amount': amount,
        'block_id': event['block_id'],
        'block_height': event['block_height'],
        'block_timestamp': event['block_timestamp'],
    }
```

### Example: read contract state at the event's block

```python
def _(event):
    from leafage import EVM

    pool = event['contract_id']
    evm = EVM('eth', event['block_id'])
    reserve0, reserve1, _ = evm.call(pool, 'getReserves()(uint112,uint112,uint32)', [])
    return {
        'id': pool,
        'reserve0': reserve0,
        'reserve1': reserve1,
        'block_id': event['block_id'],
        'block_height': event['block_height'],
        'block_timestamp': event['block_timestamp'],
    }
```

The method string carries input and output types. For several reads in one round trip, use
`evm.call_many([Call(contract, method, args), ...])` with `Call` from `leafage`.

### Example: read another table at the same block

```python
def _(event):
    from blockdb import StateTable

    token = StateTable('token.token.eth', event['block_id']).get(event['contract_id'])
    if token is None:
        return None
    sender, recipient, amount = event['params']
    return {
        'id': event['id'],
        'symbol': token['symbol'],
        'decimals': token['decimals'],
        'amount': amount,
        'block_id': event['block_id'],
        'block_height': event['block_height'],
        'block_timestamp': event['block_timestamp'],
    }
```

`token.token.eth` is a Block State Table, so it is read with `StateTable` at the event's block. Check the table
type before choosing the class. `get()` returns `None` for a missing record; check before indexing. Reading a
block table at a `block_id` requires that table's Consensus Height to cover the block, so list it in the
Pipeline's `requires`: `requires=['token.token.eth']`.

## Rules for Notebooks

1. Read run arguments with `from chaintable import arguments; arguments.get_arguments()`. Every value is a string.
   Read secrets with `from chaintable import variables; variables.get('NAME')`, never from code or arguments.
2. To fill a table from block data, use a `Pipeline`: `backfill(start, end)` for history (both ends inclusive),
   `update()` to keep following new blocks in a perpetual schedule. Do not write your own block loop.
3. Put every table the Function reads at a block in `requires`, so a height is processed only after those tables
   have it.
4. A Notebook can stop and rerun from the top: keep progress in tables, not in memory.
5. `function.call_many()` takes at most 10 calls per batch; split longer lists into chunks of 10.
6. Writes, by table type:

| Table | Per-call write | Bulk write |
| --- | --- | --- |
| Normal | `NormalTable(tid).write(rows, condition=None)`; each row has `id` | `batch_write(rows)`: same fields in every row |
| Block Event / State | `EventTable(tid).write(rows, block_id)`; the server fills block fields | `batch_write(rows, bundle_id)`: replaces the whole Bundle, every row needs `block_id`, `block_height`, `block_timestamp` |
| Time | `TimeTable(tid).write(rows, time_at)`: rows are `{id, value}` sharing one time | `batch_write(rows)`: each row is `{id, time_at, value}` |

A Bundle is 1000 blocks: Bundle `N` (N ≥ 1) covers heights `(N-1)*1000+1` to `N*1000`, so block `25939925`
is in Bundle `25940`. Use `write` for small online writes and `batch_write` for backfills and imports. Neither
makes the data readable by the time it returns: `write` returns once the server has queued the rows, and
`batch_write` once the job is submitted. If the next step depends on the written data, read it back or check
that it is there first.

### Example: backfill and update with a Pipeline

```python
from blockdb import Column
from blockdb.operator import filter
from blockx import Pipeline, ROW

pipeline = Pipeline(
    sources=[{
        'table_id': 'chain.event.eth',
        'func_id': 'your_space.parse_usdc_transfer',
        'args_tmpl': [ROW],
        'operator': filter(
            (Column('contract_id') == '0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48')
            & (Column('name') == 'Transfer')
        ),
    }],
    target='your_space.usdc_transfers.eth',
    requires=[],
)

result = pipeline.backfill(start=25939001, end=25940000)
print(result.ok, result.done_blocks, result.failed_ranges)
```

For continuous processing, run the same configuration with `pipeline.update()` in a perpetual schedule.

- `ROW` in `args_tmpl` is replaced by the source record; other values pass through unchanged.
- `filter()` comes from `blockdb.operator`. Combine conditions with parenthesised `&` and `|`. `UINT256`
  columns compare as decimal strings: `Column('amount') == '1500000'`.
- Blocks older than the chain's online window are processed only as whole Bundles: `backfill()` widens the
  range and logs the actual one, and `update()` logs the `backfill()` calls it needs for older gaps.

### Example: call Functions in batches

```python
from blockx import function

inputs = [1500000, 2000000, 2500000]
results = []
for i in range(0, len(inputs), 10):
    chunk = inputs[i:i + 10]
    results += function.call_many(
        [('demo.usdc_amount', x) for x in chunk], raise_on_error=False
    )
for x, r in zip(inputs, results):
    if isinstance(r, function.FunctionInvokeError):
        print(x, 'failed:', r.code, r.message)
    else:
        print(x, r)
```

With the default `raise_on_error=True`, the first failure raises `FunctionInvokeError` and its `index`
tells which item failed.

### Example: react to new blocks

```python
from blockdb import Subscribe

sub = Subscribe(tables='chain.block.eth')
for ev in sub.listen():
    try:
        print(ev.block_height, ev.block_id, ev.block_timestamp)
    except Exception as e:
        print('block', ev.block_height, 'failed:', e)
```

`listen()` yields a height after every table in `tables` has it and every table in `requires` has reached it.
A height can come more than once: after a chain reorganization the same `block_height` arrives again with a
new `block_id`. Key results by `block_id`, or let the new block's results replace the old ones; do not skip a
height just because it was seen before. Leave `lookback` out: the default replays recent blocks within the server's one-hour window.

### Example: run a task over many inputs

```python
from blockx import DirectCallConfig, NormalTableWriteHandler, TaskBuilder

config = DirectCallConfig(func_id='your_space.refresh_row', args_list=[[k] for k in ['a', 'b', 'c']])
result = TaskBuilder.build(config, NormalTableWriteHandler('your_space.summary')).submit(cluster='bundle')
if not result.task_result.success:
    raise RuntimeError(result.error)
```

Use `cluster='bundle'` for scheduled full refreshes of thousands of calls and the default `'block'` cluster for
small, immediate work. Results come back in no particular order.

## Names that no longer exist

These come from old code and old documents. They fail when used, and recent SDK releases name the replacement in the error.

<!-- sdk-check: off -->
| Old | Use instead |
| --- | --- |
| `blockdb.Table` | `NormalTable` |
| `blockdb.BlockTable` | `EventTable` for event tables, `StateTable` for state tables |
| `blockdb.Aligned` | `Subscribe(tables=..., requires=...)`, which aligns heights itself |
| `from blockdb import filter`, `blockdb.Operator` | `from blockdb.operator import filter, dedup` |
| `blockdb.Block` | the `block_id` string: `EventTable(table_id, block_id)`, `write(rows, block_id)` |
| `align_time_at(...)` | nothing: `TimeTable` takes any `time_at` |
| `get_row(id)` | `get(id)` |
| `get_event(id, current_block)`, `get_state(id, current_block)` | `EventTable(tid, block_id).get(id)`, `StateTable(tid, block_id).get(id)`: the block goes to the constructor |
| `get_value(id, time_at)` | `TimeTable(tid, time_at).get(id)`: the time goes to the constructor; `TimeTable(tid).get(id)` reads the latest value |
| `batch_get_rows(ids)` | `get_many(ids)` |
| `filter_rows(...)` | `filter(C.col == value).query()` or `find('sql condition')` |
| `upsert_rows(rows)`, `upsert_block(...)`, `upsert_time_rows(...)` | `write(rows)`, `write(rows, block_id)`, `write(rows, time_at)` |
| `batch_upsert_rows(...)`, `upsert_block_bundle(...)`, `batch_upsert_block_bundle(...)`, `batch_upsert_time_rows(...)` | `batch_write(...)` |
| `delete_rows(ids)` | `delete(ids)` |
| `blockx.Function`, inline source code | the saved Function ID string, such as `func_id='space.name'` |
| `SOURCE_ROW` | `ROW` |
| `Trigger(...)` | a source dict in `Pipeline(sources=[...])` |
| `BlockTableCallConfig`, `BlockBundleCallConfig`, `BlockBundleCallConfigTemplate` | `BlockCallConfig`, `BundleCallConfig`, `BundleCallConfigTemplate` |
| `CallListCallConfig`, `InputsCallConfig` | `DirectCallConfig` |
| `BlockWriteHandler(table, block)`, `BlockBundleWriteResultHandler(table, number)` | `BlockTableWriteHandler(target=table)`, with the block in `BlockCallConfig(block_id=...)` or the bundle number in `BundleCallConfig(bundle_id=...)`. Its second argument is `debug`: `BlockTableWriteHandler(table, 123)` only previews and writes nothing |
| `ReturnValueResultHandler`, `TableUpsertsResultHandler` | `ReturnValueHandler`, `NormalTableWriteHandler` |
<!-- sdk-check: on -->

## Before you finish

- The code runs where you put it: no Notebook-only interface (rule 6 above) in a Function.
- All IDs are full IDs; writes go to the user's own Space.
- A Function for a block table returns `block_id`, `block_height` and `block_timestamp` from its input row.
- Reads in a Function pass the input's `block_id`; tables read at a block are in the Pipeline's `requires`.
- `function.call_many()` batches have at most 10 items.
- Test a Function with a real input row before wiring it into a Pipeline; run a short `backfill()` before `update()`.

## Reference

Pages are also available as Markdown by adding `.md` to the URL.

- SDK reference: https://docs.chaintable.com/reference/sdk/blockdb-py, https://docs.chaintable.com/reference/sdk/blockx-py,
  https://docs.chaintable.com/reference/sdk/leafage-py, https://docs.chaintable.com/reference/sdk/chaintable-py
- How Functions work: https://docs.chaintable.com/guides/functions/model
- Build a Pipeline: https://docs.chaintable.com/guides/notebooks/build-pipeline
- How tables work (types, Bundles, Consensus Height): https://docs.chaintable.com/guides/tables/model
- Data types: https://docs.chaintable.com/reference/data-types
- Full page index: https://docs.chaintable.com/llms.txt
