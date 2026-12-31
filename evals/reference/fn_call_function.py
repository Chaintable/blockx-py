def _(raw_amount):
    from blockx import function

    return {'raw': raw_amount, 'usdc': function.call('chaintabledev.zc_docs_usdc_amount', raw_amount)}
