from blockdb import EventTable, list_chains

for chain in list_chains():
    print(chain['id'], EventTable(chain['block_tid']).get_consensus_height())
