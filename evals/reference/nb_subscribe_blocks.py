from blockdb import Subscribe

for ev in Subscribe(tables='chain.block.eth').listen():
    print(ev.block_height, ev.block_id)
