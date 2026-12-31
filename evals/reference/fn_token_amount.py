def _(event):
    from decimal import Decimal
    from blockdb import StateTable

    token = StateTable('token.token.eth', event['block_id']).get(event['contract_id'])
    if token is None:
        return None
    amount = Decimal(event['params'][2]) / (Decimal(10) ** int(token['decimals']))
    return {
        'id': event['id'],
        'symbol': token['symbol'],
        'amount': format(amount.normalize(), 'f'),
        'block_id': event['block_id'],
        'block_height': event['block_height'],
        'block_timestamp': event['block_timestamp'],
    }
