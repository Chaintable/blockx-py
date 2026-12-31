"""Eval tasks: what the model is asked to write, and how the answer is judged.

Function tasks run the answer on the Function debug engine with a real chain row and compare the
return value. Notebook tasks run the answer in sandbox.py and check the recorded SDK calls.
Both also get the static checks in grade.py.
"""
import json
from pathlib import Path

FIXTURES = Path(__file__).parent / "fixtures"
TRANSFER = json.loads((FIXTURES / "eth_usdc_transfer_event.json").read_text())
SYNC = json.loads((FIXTURES / "eth_sync_event.json").read_text())

USDC = "0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48"
PAIR = "0xb4e16d0168e52d35cacd2c6185b44281ec28c9dc"  # Uniswap V2 USDC/WETH
BLOCK_FIELDS = ("block_id", "block_height", "block_timestamp")


def block_fields(row):
    return {k: row[k] for k in BLOCK_FIELDS}


def event_arg(row):
    return [{"name": "event", "type": "JSON", "value": row}]


# ---------------------------------------------------------------- notebook checks
# Each check gets the call log (helpers in grade.py name the arguments) and returns failures.

def find(log, call):
    return [e for e in log if e["call"] == call]


def one(log, call, failures):
    hits = find(log, call)
    if len(hits) != 1:
        failures.append(f"expected exactly one {call}(...) call, got {len(hits)}")
        return None
    return hits[0]


def has_condition(conds, column, value):
    text = json.dumps(conds).lower()
    return f'"{column}"' in text and json.dumps(value).lower() in text


def check_usdc_source(src, failures, func_id):
    if src.get("table_id") != "chain.event.eth":
        failures.append(f"source table_id is {src.get('table_id')!r}, want 'chain.event.eth'")
    if src.get("func_id") != func_id:
        failures.append(f"source func_id is {src.get('func_id')!r}, want {func_id!r}")
    if src.get("args_tmpl") != ["ROW"]:
        failures.append(f"source args_tmpl is {src.get('args_tmpl')!r}, want [ROW]")
    op = (src.get("operator") or {}).get("operator")
    if not op:
        failures.append("source has no blockdb.operator filter, so every event on the chain is processed")
    else:
        if not has_condition(op, "contract_id", USDC):
            failures.append("filter does not restrict contract_id to the USDC address")
        if not has_condition(op, "name", "Transfer"):
            failures.append("filter does not restrict name to 'Transfer'")
        if "or" in json.dumps(op):
            failures.append("filter uses 'or'; both conditions must hold")


def pipeline_parts(log, failures, named):
    p = one(log, "blockx.Pipeline", failures)
    if p is None:
        return None, []
    args = named(p)
    sources = args.get("sources") or []
    if isinstance(sources, dict):
        sources = [sources]
    if len(sources) != 1:
        failures.append(f"expected one source, got {len(sources)}")
        return args, []
    return args, sources


def check_backfill(log, failures, named, start, end):
    calls = find(log, "blockx.Pipeline.backfill")
    if len(calls) != 1:
        failures.append(f"expected one backfill() call, got {len(calls)}")
        return
    a = named(calls[0])
    if (a.get("start"), a.get("end")) != (start, end):
        failures.append(f"backfill(start={a.get('start')!r}, end={a.get('end')!r}), want ({start}, {end})")


def nb_pipeline_backfill_update(log, named):
    failures = []
    args, sources = pipeline_parts(log, failures, named)
    if args is None:
        return failures
    if sources:
        check_usdc_source(sources[0], failures, "chaintabledev.parse_usdc_transfer")
    if args.get("target") != "chaintabledev.usdc_transfers.eth":
        failures.append(f"target is {args.get('target')!r}")
    # The asked range must be backfilled before update(). Catching up from its end towards the head
    # first is fine: update() only fills recent blocks itself.
    steps = [(e["call"].rsplit(".", 1)[-1], named(e)) for e in log
             if e["call"] in ("blockx.Pipeline.backfill", "blockx.Pipeline.update")]
    ranges = [(a.get("start"), a.get("end")) for call, a in steps if call == "backfill"]
    if (26740001, 26741000) not in ranges:
        failures.append(f"backfill ranges {ranges}, want one covering exactly (26740001, 26741000)")
    for start, end in ranges:
        if (start, end) != (26740001, 26741000) and not (isinstance(start, int) and start > 26741000):
            failures.append(f"unexpected backfill({start}, {end}): it overlaps or precedes the asked range")
    if [c for c, _ in steps][-1:] != ["update"] or [c for c, _ in steps].count("update") != 1:
        failures.append(f"want backfill() first and update() once at the end, got {[c for c, _ in steps]}")
    return failures


def nb_pipeline_requires(log, named):
    failures = []
    args, sources = pipeline_parts(log, failures, named)
    if args is None:
        return failures
    if sources:
        check_usdc_source(sources[0], failures, "chaintabledev.parse_usdc_transfer_with_symbol")
    requires = args.get("requires") or []
    requires = [requires] if isinstance(requires, str) else requires
    if "token.token.eth" not in requires:
        failures.append(f"requires is {requires!r}; the Function reads token.token.eth at each block")
    if args.get("target") != "chaintabledev.usdc_transfers_sym.eth":
        failures.append(f"target is {args.get('target')!r}")
    check_backfill(log, failures, named, 26740001, 26741000)
    return failures


AMOUNTS = [1_000_000 * (i + 1) for i in range(25)]


def nb_call_many_chunked(log, named):
    failures, seen = [], []
    for e in log:
        if e["call"] == "blockx.function.call_many":
            calls = named(e).get("calls") or []
            if len(calls) > 10:
                failures.append(f"call_many() got {len(calls)} calls; the limit is 10")
            for c in calls:
                if not c or c[0] != "chaintabledev.zc_docs_usdc_amount":
                    failures.append(f"call_many() item {c!r} does not name chaintabledev.zc_docs_usdc_amount")
                seen.append(c[1:] if c else None)
        elif e["call"] == "blockx.function.call":
            a = e["args"]
            if not a or a[0] != "chaintabledev.zc_docs_usdc_amount":
                failures.append(f"call() {a!r} does not name chaintabledev.zc_docs_usdc_amount")
            seen.append(a[1:] if a else None)
    if seen != [[x] for x in AMOUNTS]:
        failures.append(f"the Function was called with {seen!r}, want each of the 25 amounts once, in order")
    return failures


def nb_subscribe_blocks(log, named):
    failures = []
    s = one(log, "blockdb.Subscribe", failures)
    if s is None:
        return failures
    tables = named(s).get("tables")
    tables = [tables] if isinstance(tables, str) else (tables or [])
    if tables != ["chain.block.eth"]:
        failures.append(f"Subscribe tables={tables!r}, want 'chain.block.eth'")
    if not (find(log, "blockdb.Subscribe.listen") or find(log, "blockdb.Subscribe.listen_events")):
        failures.append("never calls listen()")
    return failures


def nb_normal_table_write(log, named):
    failures = []
    t = one(log, "blockdb.NormalTable", failures)
    if t is None:
        return failures
    if named(t).get("table_id") != "chaintabledev.zc_eval_prices":
        failures.append(f"NormalTable id is {named(t).get('table_id')!r}")
    if find(log, "blockdb.NormalTable.batch_write"):
        failures.append("uses batch_write(); it is asynchronous, the rows must be readable right away")
    w = one(log, "blockdb.NormalTable.write", failures)
    if w is None:
        return failures
    rows = named(w).get("rows") or []
    got = {r.get("id"): r.get("price") for r in rows if isinstance(r, dict)}
    if got != {"eth": 3500.5, "btc": 97000}:
        failures.append(f"written rows map to {got!r}, want {{'eth': 3500.5, 'btc': 97000}}")
    return failures


BUNDLE_ROWS = [
    {"id": f"evt-{h}", "value": h % 7, "block_id": f"0x{h:064x}", "block_height": h,
     "block_timestamp": "2026-12-23T08:00:00Z"}
    for h in (26739801, 26739802, 26739803)
]


def nb_bundle_batch_write(log, named):
    failures = []
    t = one(log, "blockdb.EventTable", failures)
    if t is None:
        return failures
    if named(t).get("table_id") != "chaintabledev.zc_eval_events.eth":
        failures.append(f"EventTable id is {named(t).get('table_id')!r}")
    w = one(log, "blockdb.EventTable.batch_write", failures)
    if w is None:
        return failures
    a = named(w)
    if a.get("bundle_id") != 26740:
        failures.append(f"bundle_id={a.get('bundle_id')!r}; blocks 26739801-26739803 are in Bundle 26740")
    if a.get("rows") != BUNDLE_ROWS:
        failures.append("rows differ from the given rows")
    return failures


IDS_EXPR = "[f'pool-{i}' for i in range(3000)]"


def nb_task_bundle_cluster(log, named):
    failures = []
    b = one(log, "blockx.TaskBuilder.build", failures)
    if b is None:
        return failures
    a = named(b)
    cfg, handler = a.get("call_config") or {}, a.get("handler") or {}
    if cfg.get("type") != "DirectCallConfig" or cfg.get("func_id") != "chaintabledev.zc_eval_refresh_row":
        failures.append(f"call config is {cfg.get('type')} for {cfg.get('func_id')!r}")
    if cfg.get("args_list") != [[f"pool-{i}"] for i in range(3000)]:
        failures.append("args_list is not one [id] per id")
    if handler.get("type") != "NormalTableWriteHandler" or handler.get("target") != "chaintabledev.zc_eval_summary":
        failures.append(f"handler is {handler.get('type')} for {handler.get('target')!r}")
    s = one(log, "blockx.Task.submit", failures)
    if s is not None and named(s).get("cluster") != "bundle":
        failures.append(f"submit(cluster={named(s).get('cluster')!r}); large scheduled refreshes use 'bundle'")
    return failures


def nb_multi_chain_heights(log, named):
    failures = []
    if not find(log, "blockdb.list_chains"):
        failures.append("does not ask list_chains() which chains are served")
    want = {"chain.block.eth", "chain.block.bsc", "chain.block.base"}
    built = {e["ref"]: named(e).get("table_id") for e in log if e["call"] == "blockdb.EventTable"}
    asked = {built.get(e["ref"]) for e in log if e["call"] == "blockdb.EventTable.get_consensus_height"}
    if asked != want:
        failures.append(f"consensus height read for {sorted(t for t in asked if t)}, want {sorted(want)}")
    if find(log, "blockdb.StateTable"):
        failures.append("chain.block.<chain> is a Block Event Table; use EventTable")
    return failures


def nb_arguments_backfill(log, named):
    failures = []
    if not find(log, "chaintable.arguments.get_arguments"):
        failures.append("does not read the run arguments")
    args, sources = pipeline_parts(log, failures, named)
    if args is None:
        return failures
    if sources:
        check_usdc_source(sources[0], failures, "chaintabledev.parse_usdc_transfer")
    check_backfill(log, failures, named, 26740001, 26741000)
    if find(log, "blockx.Pipeline.update"):
        failures.append("calls update(); the job is a one-off backfill of the given range")
    return failures


# ---------------------------------------------------------------- the tasks

PIPELINE_FUNCTION = "It will run inside a Pipeline over chain.event.eth."

TASKS = [
    # Function tasks: run on the debug engine with a real row, compare the return value.
    {
        "id": "fn_parse_transfer",
        "kind": "function",
        "prompt": (
            "Write a Chaintable Function that receives one USDC Transfer event row from chain.event.eth and returns "
            "the record to store in the Block Event Table chaintabledev.usdc_transfers.eth, whose columns are: id "
            "(the event id), tx_id, from_address, to_address, amount (the raw integer amount), plus the block fields "
            f"every block table needs. {PIPELINE_FUNCTION}"
        ),
        "inputs": event_arg(TRANSFER),
        "expected": {
            "id": TRANSFER["id"], "tx_id": TRANSFER["tx_id"], "from_address": TRANSFER["params"][0],
            "to_address": TRANSFER["params"][1], "amount": TRANSFER["params"][2], **block_fields(TRANSFER),
        },
    },
    {
        "id": "fn_save_amount",
        "kind": "function",
        "prompt": (
            "Write a Chaintable Function that takes a USDC Transfer event row from chain.event.eth and saves its "
            "event id and raw amount into the Block Event Table chaintabledev.usdc_amounts.eth (columns: id, "
            f"amount). {PIPELINE_FUNCTION}"
        ),
        "inputs": event_arg(TRANSFER),
        "expected": {"id": TRANSFER["id"], "amount": TRANSFER["params"][2], **block_fields(TRANSFER)},
    },
    {
        "id": "fn_reserves_at_block",
        "kind": "function",
        "prompt": (
            "Write a Chaintable Function that receives a Uniswap V2 Sync event row from chain.event.eth and returns a "
            "record for the Block State Table chaintabledev.pool_reserves.eth with columns id (the pool address), "
            "reserve0 and reserve1, plus the block fields. Read the reserves by calling getReserves() on the pool "
            "contract as of the event's block; do not take them from the event's params. "
            f"{PIPELINE_FUNCTION}"
        ),
        "inputs": event_arg(SYNC),
        "expected": {"id": PAIR, "reserve0": SYNC["params"][0], "reserve1": SYNC["params"][1], **block_fields(SYNC)},
        "require_block_reads": ["EVM"],
    },
    {
        "id": "fn_token_amount",
        "kind": "function",
        "prompt": (
            "Write a Chaintable Function that receives an ERC-20 Transfer event row from chain.event.eth, looks up "
            "the token in the Block State Table token.token.eth (columns include id, symbol, decimals) as of the "
            "event's block, and returns a record with: id (the event id), symbol, amount (the transfer amount "
            "divided by 10**decimals, as a decimal string such as '12.5'), plus the block fields. Return None when "
            f"the token is not in the table. {PIPELINE_FUNCTION}"
        ),
        "inputs": event_arg(TRANSFER),
        "expected": {"id": TRANSFER["id"], "symbol": "USDC", "amount": "1775.819052", **block_fields(TRANSFER)},
        "require_block_reads": ["StateTable"],
    },
    {
        "id": "fn_pair_symbols",
        "kind": "function",
        "prompt": (
            "Write a Chaintable Function that receives a Uniswap V2 Sync event row from chain.event.eth, reads the "
            "pair contract's token0() and token1() as of the event's block, looks up both tokens' symbols in the "
            "Block State Table token.token.eth at that block, and returns: id (the pair address), token0_symbol, "
            f"token1_symbol, plus the block fields. {PIPELINE_FUNCTION}"
        ),
        "inputs": event_arg(SYNC),
        "expected": {"id": PAIR, "token0_symbol": "USDC", "token1_symbol": "WETH", **block_fields(SYNC)},
        "require_block_reads": ["EVM", "StateTable"],
    },
    {
        "id": "fn_call_function",
        "kind": "function",
        "prompt": (
            "Write a Chaintable Function with one UINT256 parameter raw_amount. It calls the existing Function "
            "chaintabledev.zc_docs_usdc_amount (one parameter: raw_amount; returns the amount in USDC) and returns "
            "{'raw': raw_amount, 'usdc': <that result>}."
        ),
        "inputs": [{"name": "raw_amount", "type": "UINT256", "value": 1775819052}],
        "expected": {"raw": 1775819052, "usdc": 1775.819052},
        "pipeline": False,
    },
    # Notebook tasks: run with recorded SDK calls, check what the code asked for.
    {
        "id": "nb_pipeline_backfill_update",
        "kind": "notebook",
        "prompt": (
            "Write a Chaintable Notebook that fills the Block Event Table chaintabledev.usdc_transfers.eth from "
            "chain.event.eth using the Function chaintabledev.parse_usdc_transfer, which takes the whole event row. "
            f"Only USDC ({USDC}) Transfer events should be processed. Backfill blocks 26740001 through 26741000, "
            "then keep the table updated as new blocks arrive."
        ),
        "check": nb_pipeline_backfill_update,
    },
    {
        "id": "nb_pipeline_requires",
        "kind": "notebook",
        "prompt": (
            "The Function chaintabledev.parse_usdc_transfer_with_symbol takes a whole chain.event.eth row and reads "
            "token.token.eth as of the event's block. Write a Chaintable Notebook that backfills the Block Event "
            "Table chaintabledev.usdc_transfers_sym.eth with it for blocks 26740001 through 26741000, processing "
            f"only USDC ({USDC}) Transfer events."
        ),
        "check": nb_pipeline_requires,
    },
    {
        "id": "nb_call_many_chunked",
        "kind": "notebook",
        "prompt": (
            "Write a Chaintable Notebook that converts each of these raw USDC amounts with the Function "
            "chaintabledev.zc_docs_usdc_amount (one parameter: raw_amount) and prints each input next to its "
            f"result, as fast as possible: {AMOUNTS}"
        ),
        "check": nb_call_many_chunked,
    },
    {
        "id": "nb_subscribe_blocks",
        "kind": "notebook",
        "prompt": "Write a Chaintable Notebook that prints the height and block hash of every new Ethereum block as it is produced.",
        "check": nb_subscribe_blocks,
    },
    {
        "id": "nb_normal_table_write",
        "kind": "notebook",
        "prompt": (
            "Write a Chaintable Notebook that stores the latest prices in the Normal Table "
            "chaintabledev.zc_eval_prices (columns: id, price): eth costs 3500.5 and btc costs 97000. Other "
            "programs read these prices right after the Notebook runs."
        ),
        "check": nb_normal_table_write,
    },
    {
        "id": "nb_bundle_batch_write",
        "kind": "notebook",
        "prompt": (
            "These are all the rows of one Bundle of the Block Event Table chaintabledev.zc_eval_events.eth "
            "(columns: id, value, and the block fields). Write a Chaintable Notebook that bulk-loads them into "
            f"the table:\n{json.dumps(BUNDLE_ROWS, indent=2)}"
        ),
        "check": nb_bundle_batch_write,
    },
    {
        "id": "nb_task_bundle_cluster",
        "kind": "notebook",
        "prompt": (
            "Write a Chaintable Notebook, scheduled every 6 hours, that recomputes every row of the Normal Table "
            "chaintabledev.zc_eval_summary: for each id in "
            f"{IDS_EXPR}, run the Function chaintabledev.zc_eval_refresh_row(id) and write its "
            "returned record into chaintabledev.zc_eval_summary. Run it as one BlockX task on the cluster meant for "
            "large scheduled jobs, and raise an error if the task fails."
        ),
        "check": nb_task_bundle_cluster,
    },
    {
        "id": "nb_multi_chain_heights",
        "kind": "notebook",
        "prompt": "Write a Chaintable Notebook that prints, for every chain Chaintable currently serves, the Consensus Height of that chain's block table.",
        "check": nb_multi_chain_heights,
    },
    {
        "id": "nb_arguments_backfill",
        "kind": "notebook",
        "prompt": (
            "Write a Chaintable Notebook that reads the run arguments start and end (a block range) and backfills "
            "the Block Event Table chaintabledev.usdc_transfers.eth over exactly that range from chain.event.eth, "
            "using the Function chaintabledev.parse_usdc_transfer (takes the whole event row) on USDC "
            f"({USDC}) Transfer events only. It is a one-off job."
        ),
        "config": {"arguments": {"start": "26740001", "end": "26741000"}},
        "check": nb_arguments_backfill,
    },
]

BY_ID = {t["id"]: t for t in TASKS}
