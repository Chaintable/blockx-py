from blockdb import NormalTable

NormalTable('chaintabledev.zc_eval_prices').write([
    {'id': 'eth', 'price': 3500.5},
    {'id': 'btc', 'price': 97000},
])
