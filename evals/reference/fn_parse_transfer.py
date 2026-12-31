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
