from blockdb import EventTable

rows = [
    {
        "id": "evt-26739801",
        "value": 4,
        "block_id": "0x0000000000000000000000000000000000000000000000000000000001980459",
        "block_height": 26739801,
        "block_timestamp": "2026-12-23T08:00:00Z"
    },
    {
        "id": "evt-26739802",
        "value": 5,
        "block_id": "0x000000000000000000000000000000000000000000000000000000000198045a",
        "block_height": 26739802,
        "block_timestamp": "2026-12-23T08:00:00Z"
    },
    {
        "id": "evt-26739803",
        "value": 6,
        "block_id": "0x000000000000000000000000000000000000000000000000000000000198045b",
        "block_height": 26739803,
        "block_timestamp": "2026-12-23T08:00:00Z"
    }
]
bundle_id = (rows[0]['block_height'] - 1) // 1000 + 1
EventTable('chaintabledev.zc_eval_events.eth').batch_write(rows, bundle_id)
