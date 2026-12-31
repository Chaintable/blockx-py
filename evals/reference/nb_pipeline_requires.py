from blockdb import Column
from blockdb.operator import filter
from blockx import Pipeline, ROW

pipeline = Pipeline(
    sources=[{
        'table_id': 'chain.event.eth',
        'func_id': 'chaintabledev.parse_usdc_transfer_with_symbol',
        'args_tmpl': [ROW],
        'operator': filter(
            (Column('contract_id') == '0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48')
            & (Column('name') == 'Transfer')
        ),
    }],
    target='chaintabledev.usdc_transfers_sym.eth',
    requires=['token.token.eth'],
)
print(pipeline.backfill(start=26740001, end=26741000))
