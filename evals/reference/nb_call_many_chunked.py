from blockx import function

amounts = [1_000_000 * (i + 1) for i in range(25)]
for i in range(0, len(amounts), 10):
    chunk = amounts[i:i + 10]
    results = function.call_many([('chaintabledev.zc_docs_usdc_amount', x) for x in chunk])
    for x, r in zip(chunk, results):
        print(x, r)
