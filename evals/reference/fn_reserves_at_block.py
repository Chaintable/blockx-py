def _(event):
    from leafage import EVM

    pool = event['contract_id']
    reserve0, reserve1, _ = EVM('eth', event['block_id']).call(pool, 'getReserves()(uint112,uint112,uint32)', [])
    return {
        'id': pool,
        'reserve0': reserve0,
        'reserve1': reserve1,
        'block_id': event['block_id'],
        'block_height': event['block_height'],
        'block_timestamp': event['block_timestamp'],
    }
