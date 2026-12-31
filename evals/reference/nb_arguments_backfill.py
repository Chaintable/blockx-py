from blockdb import Column
from blockdb.operator import filter
from blockx import Pipeline, ROW
from chaintable import arguments

args = arguments.get_arguments()
pipeline = Pipeline(
    sources=[{
        'table_id': 'chain.event.eth',
        'func_id': 'chaintabledev.parse_usdc_transfer',
        'args_tmpl': [ROW],
        'operator': filter(
            (Column('contract_id') == '0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48')
            & (Column('name') == 'Transfer')
        ),
    }],
    target='chaintabledev.usdc_transfers.eth',
)
print(pipeline.backfill(start=int(args['start']), end=int(args['end'])))
