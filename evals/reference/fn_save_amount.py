def _(event):
    return {
        'id': event['id'],
        'amount': event['params'][2],
        'block_id': event['block_id'],
        'block_height': event['block_height'],
        'block_timestamp': event['block_timestamp'],
    }
