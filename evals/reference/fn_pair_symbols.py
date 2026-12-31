def _(event):
    from blockdb import StateTable
    from leafage import EVM, Call

    pair = event['contract_id']
    token0, token1 = EVM('eth', event['block_id']).call_many([
        Call(pair, 'token0()(address)', []),
        Call(pair, 'token1()(address)', []),
    ])
    tokens = StateTable('token.token.eth', event['block_id']).get_many([token0, token1])
    by_id = {t['id']: t for t in tokens if t}
    return {
        'id': pair,
        'token0_symbol': by_id.get(token0, {}).get('symbol'),
        'token1_symbol': by_id.get(token1, {}).get('symbol'),
        'block_id': event['block_id'],
        'block_height': event['block_height'],
        'block_timestamp': event['block_timestamp'],
    }
