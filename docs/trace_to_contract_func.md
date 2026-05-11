import hashlib
import json
import collections

import sdk
import sdk.blockchain
import sdk.table
import sdk.function
import sdk.utils


def _(chain_id, trace):
    if trace['type'] not in ('create', 'create2', 'suicide'):
        return None
    if trace['from_addr'] in BLACK_CREATORS:
        return None

    if trace['type'] == 'suicide':
        # TODO: handle suicide contracts
        return None

    contract_id = trace['to_addr']
    if not contract_id:
        return None

    # Native coin address (0xeeee...eeee) — no bytecode, write directly
    if contract_id == '0xeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee':
        contract = {
            "id": contract_id,
            "creator": trace['from_addr'] or '',
            "code_hash": sdk.utils.hash_md5('0x'),
            "logic_contract_id": None,
            "trace_id": trace['id'],
            "tx_id": trace['tx_id'],
            "code_features": None,
        }
        block_id = trace['block_id']
        contract_table = sdk.table.OnchainTable(f"contract.contract.{chain_id}", block_id)
        contract_table.upsert_row(contract, condition=None)
        return contract

    block_id = trace['block_id']
    chain_state = sdk.blockchain.ChainState(chain_id, block_id)

    # Get deployed code
    code_content = chain_state.get_address_code(contract_id)
    code_content = code_content or ''
    if code_content in ('0x', '0x00', ''):
        return None
    if code_content.startswith(EIP7702_PREFIX):
        return None

    code_id = sdk.utils.hash_md5(code_content)
    if code_id in BLACK_CODE_IDS:
        return None

    creator = trace['from_addr'] or ''

    # code_hash from upstream pre-computed value in trace.data
    code_hash = trace.get('data')
    if not code_hash:
        raise ValueError(f'trace {trace["id"]} missing code_hash (data field)')

    # Proxy detection
    proxy_info = get_proxy_info(chain_id, contract_id, block_id, code_content)
    is_proxy = proxy_info['is_proxy'] and proxy_info['impl_contract_id']
    impl_contract_id = proxy_info['impl_contract_id'] if is_proxy else None
    features = None

    if is_proxy:
        impl_row = get_impl_contract(chain_id, impl_contract_id)
        if impl_row:
            code_hash = sdk.utils.hash_md5(code_hash, impl_row['code_hash'])
            # Reuse features from existing contract with same combined code_hash
            exist_features = get_features_by_code_hash(chain_id, code_hash)
            if exist_features:
                features = exist_features
            else:
                proxy_features = sdk.function.call('contract.extract_code_features', code_content)
                feat = impl_row['code_features']
                impl_features = json.loads(feat) if isinstance(feat, str) else feat
                features = merge_features(proxy_features, impl_features)
        else:
            proxy_features = sdk.function.call('contract.extract_code_features', code_content)

            # Fallback: trace table for code_hash
            impl_code_hash = get_impl_code_hash_from_trace(chain_id, impl_contract_id, trace['block_timestamp'])
            if isinstance(impl_code_hash, str) and len(impl_code_hash) == 32:
                code_hash = sdk.utils.hash_md5(code_hash, impl_code_hash)

            # Fallback: RPC + extract for features
            impl_code = chain_state.get_address_code(impl_contract_id)
            if not impl_code or impl_code in ('0x', '0x00', ''):
                is_proxy = False
                impl_contract_id = None
            else:
                impl_features = sdk.function.call('contract.extract_code_features', impl_code)
                features = merge_features(proxy_features, impl_features)
            del impl_code

    if not is_proxy:
        cached = get_features_by_code_hash(chain_id, code_hash)
        if cached:
            features = cached
        else:
            features = sdk.function.call('contract.extract_code_features', code_content)

    del code_content  # free memory

    # Build contract record and write to table
    contract = {
        "id": contract_id,
        "creator": creator,
        "code_hash": code_hash,
        "logic_contract_id": impl_contract_id,
        "trace_id": trace['id'],
        "tx_id": trace['tx_id'],
        "code_features": json.dumps(features, sort_keys=True) if features else None,
    }

    contract_table = sdk.table.OnchainTable(f"contract.contract.{chain_id}", block_id)
    contract_table.upsert_row(contract, condition=None)

    return contract


# ============================================================================
# Helper Functions
# ============================================================================


def parse_hex(hex_string):
    if not hex_string:
        return None
    hex_str = hex_string.lower()
    if hex_str.startswith('0x'):
        hex_str = hex_str[2:]
    if not hex_str:
        return None
    return bytes.fromhex(hex_str)


def get_impl_contract(chain_id, impl_contract_id):
    """Query contract table for impl's code_hash and code_features in one call."""
    contract_table = sdk.table.OnlineTable(f'contract.contract.{chain_id}.archive')
    archive_row = (contract_table
                   .filter(**{'_state_id': impl_contract_id})
                   .order_by('-block_height')
                   .first())
    if archive_row is not None:
        archive_row['id'] = archive_row.pop('_state_id')
        row = archive_row

        assert row.get('code_hash') and row.get('code_features')
        return row
    return None


def get_features_by_code_hash(chain_id, code_hash):
    """Look up code_features from existing contract with same code_hash."""
    contract_table = sdk.table.OnlineTable(f'contract.contract.{chain_id}.archive')
    archive_row = (contract_table
                   .filter(**{'code_hash': code_hash})
                   .first())
    if archive_row is not None:
        archive_row['id'] = archive_row.pop('_state_id')
        row = archive_row

        assert row.get('code_features')
        feat = row['code_features']
        return json.loads(feat) if isinstance(feat, str) else feat
    return None


def get_impl_code_hash_from_trace(chain_id, impl_contract_id, block_timestamp):
    """Fallback: query trace table for impl's creation trace code_hash."""
    trace_table = sdk.table.OnlineTable(f'chaintable.trace.{chain_id}')
    row = (trace_table
           .filter(to_addr=impl_contract_id,
                   type__in=['create', 'create2'],
                   block_timestamp__lte=block_timestamp)
           .order_by('block_timestamp')
           .dicts('data')
           .first())
    if row is not None:
        assert row.get('data')
        return row['data']
    return None


def merge_features(a, b):
    """Merge two code_features dicts: union selectors, sum op_counters."""
    if not a:
        return b
    if not b:
        return a

    func_selectors = sorted(set(
        a.get('selectors', {}).get('function', []) +
        b.get('selectors', {}).get('function', [])
    ))
    event_selectors = sorted(set(
        a.get('selectors', {}).get('event', []) +
        b.get('selectors', {}).get('event', [])
    ))

    op_a = collections.Counter(a.get('op_counter', {}))
    op_b = collections.Counter(b.get('op_counter', {}))
    op_a.update(op_b)

    return {
        "selectors": {
            "function": func_selectors,
            "event": event_selectors,
        },
        "op_counter": dict(op_a.most_common()),
    }


# ============================================================================
# Proxy Detection
# ============================================================================

ZERO_ADDR = '0x' + '0' * 40
PRECOMPILE_MAX = '0x' + '0' * 39 + '9'


def is_precompile(addr):
    return addr and addr <= PRECOMPILE_MAX


EIP1167_PREFIX = bytes.fromhex('363d3d373d3d3d363d73')
EIP1167_SUFFIX = bytes.fromhex('5af43d82803e903d91602b57fd5bf3')
EIP1167_LENGTH = 45

EIP1167_VARIANT_PREFIX_PART1 = bytes.fromhex('363d3d373d3d3d3d')
EIP1167_VARIANT_PREFIX_PART2 = bytes.fromhex('806035363936013d73')
EIP1167_VARIANT_SUFFIX = bytes.fromhex('5af43d3d93803e603357fd5bf3')
EIP1167_VARIANT_MIN_LENGTH = 53

ZERO_ADDRESS = b'\x00' * 20

SLOTS = {
    'eip1967_direct': '0x360894a13ba1a3210667c828492db98dca3e2076cc3735a920a3ca505d382bbc',
    'eip1967_beacon': '0xa3f0ad74e5423aebfd80d3ef4346578335a9a72aeaee59ff6cb3582b35133d50',
    'openzeppelin': '0x7050c9e0f4ca769c69bd3a8ef740bc37934f8e2c036e5a723fd8ee048ed3f8c3',
    'eip1822': '0xc5f16f0fcc639fa48a6947836d9850f504798523bf8c9a3a87d5876cf622bcf7',
}


def get_proxy_info(chain_id, contract_id, block_id, bytecode=None):
    contract_id_lower = contract_id.lower()

    if bytecode:
        code_hex = bytecode.replace('0x', '').replace('0X', '')
        if code_hex:
            try:
                code_bytes = bytes.fromhex(code_hex)

                if is_eip1167_proxy(code_bytes):
                    impl = get_eip1167_implementation(code_bytes)
                    if impl and impl.lower() != contract_id_lower:
                        if is_precompile(impl.lower()):
                            return {'is_proxy': False, 'impl_contract_id': None}
                        return {'is_proxy': True, 'impl_contract_id': impl.lower()}

                if is_eip1167_variant_proxy(code_bytes):
                    impl = get_eip1167_variant_implementation(code_bytes)
                    if impl and impl.lower() != contract_id_lower:
                        if is_precompile(impl.lower()):
                            return {'is_proxy': False, 'impl_contract_id': None}
                        return {'is_proxy': True, 'impl_contract_id': impl.lower()}
            except (ValueError, TypeError):
                pass

    try:
        chain_state = sdk.blockchain.ChainState(chain_id, block_id)

        detection_methods = [
            get_eip1967_direct_impl,
            get_eip1967_beacon_impl,
            get_openzeppelin_impl,
            get_eip1822_impl,
            get_other_proxy_impl,
        ]

        for detect_func in detection_methods:
            try:
                impl = detect_func(chain_state, contract_id)
                if impl and impl != ZERO_ADDR and not is_precompile(impl.lower()):
                    if impl.lower() == contract_id_lower:
                        continue
                    return {'is_proxy': True, 'impl_contract_id': impl.lower()}
            except Exception:
                continue
    except Exception:
        pass

    return {'is_proxy': False, 'impl_contract_id': None}


def is_eip1167_proxy(bytecode):
    if not bytecode or len(bytecode) != EIP1167_LENGTH:
        return False
    return bytecode[:10] == EIP1167_PREFIX and bytecode[30:45] == EIP1167_SUFFIX


def get_eip1167_implementation(bytecode):
    if not is_eip1167_proxy(bytecode):
        return None
    return '0x' + bytecode[10:30].hex()


def is_eip1167_variant_proxy(bytecode):
    if not bytecode or len(bytecode) < EIP1167_VARIANT_MIN_LENGTH:
        return False
    return (
            bytecode[0:8] == EIP1167_VARIANT_PREFIX_PART1 and
            bytecode[8:9] == b'\x61' and
            bytecode[11:20] == EIP1167_VARIANT_PREFIX_PART2 and
            bytecode[40:53] == EIP1167_VARIANT_SUFFIX
    )


def get_eip1167_variant_implementation(bytecode):
    if not is_eip1167_variant_proxy(bytecode):
        return None
    return '0x' + bytecode[20:40].hex()


def read_address_from_slot(value):
    if not value or value in ('0x', '0x0'):
        return ZERO_ADDR
    val = value.lower()
    if val.startswith('0x'):
        val = val[2:]
    val = val.zfill(64)
    addr = '0x' + val[-40:]
    if addr == ZERO_ADDR:
        return ZERO_ADDR
    return addr


def get_eip1967_direct_impl(chain_state, contract_id):
    try:
        raw = chain_state.get_storage_at(contract_id, SLOTS['eip1967_direct'])
        return read_address_from_slot(raw)
    except Exception:
        return ZERO_ADDR


def get_eip1967_beacon_impl(chain_state, contract_id):
    try:
        raw = chain_state.get_storage_at(contract_id, SLOTS['eip1967_beacon'])
        beacon_address = read_address_from_slot(raw)
        if beacon_address == ZERO_ADDR:
            return ZERO_ADDR

        try:
            impl = chain_state.call(beacon_address, 'implementation()(address)', [])
            if impl and impl != ZERO_ADDR:
                return impl.lower()
        except Exception:
            pass

        try:
            impl = chain_state.call(beacon_address, 'childImplementation()(address)', [])
            if impl and impl != ZERO_ADDR:
                return impl.lower()
        except Exception:
            pass

        return ZERO_ADDR
    except Exception:
        return ZERO_ADDR


def get_openzeppelin_impl(chain_state, contract_id):
    try:
        raw = chain_state.get_storage_at(contract_id, SLOTS['openzeppelin'])
        return read_address_from_slot(raw)
    except Exception:
        return ZERO_ADDR


def get_eip1822_impl(chain_state, contract_id):
    try:
        raw = chain_state.get_storage_at(contract_id, SLOTS['eip1822'])
        return read_address_from_slot(raw)
    except Exception:
        return ZERO_ADDR


def get_other_proxy_impl(chain_state, contract_id):
    methods = [
        'implementation()(address)',
        'masterCopy()(address)',
        'comptrollerImplementation()(address)',
    ]
    for method in methods:
        try:
            impl = chain_state.call(contract_id, method, [])
            if impl and impl != ZERO_ADDR:
                return impl.lower()
        except Exception:
            continue
    return ZERO_ADDR


# ============================================================================
# Blacklists
# ============================================================================

EIP7702_PREFIX = '0xef0100'

BLACK_CREATORS = {
    '0x0000000000004946c0e9f43f4dee607b0ef1fa1c',
    '0x3e4fa78156285e888d8f2d3ae089c362929b14e8',
}

BLACK_CODE_IDS = {
    '09179f2990c77b07ea547330728f4e92',
    '1093df22ad83b4efffcb608adcff6569',
    '11e66af2a2f09b818e9b5662c3e32584',
    '12dd506a02e82dad7205f9cfb289bd62',
    '160d6104d05f2619293dd961ec6429ac',
    '1869264e807d70d9820a8cd82da15c31',
    '1b295d6dca695ee8affefcb90b7be152',
    '22a7436a514f8dcbd594eefde133e57b',
    '25f2fd5df3d5e83eca015f26786901c7',
    '2e7795a17406464b7c813aa4e4ddcb5f',
    '336e8d1285da98e312d654306c6a0dca',
    '35e27119f99e279801df1c00712f1773',
    '3b514272c19761e99877185902f8008c',
    '3c14d8d1a344f2c9624f0021c7ae6879',
    '4352e10ba9a99f0613a6a6c10585d59e',
    '46be7318a62fb7ac154e8d388b86ef51',
    '4bb1d3986b5fb0a351df493cb9bf6433',
    '5259ef2ee088ad4392ddec7b7d6baf20',
    '5478edbc125d2842e21eda7224c54b98',
    '58c2b7ab80657780ce058e50ed7f5c3a',
    '5b762e67dc90f742df972ed6ba96d8ba',
    '6554b5237cab9cfe1af59c0e80423d81',
    '6e22ca662f2e91e054a3ef6dde8cff56',
    '75cb3e3e7d6b0b80378a317c6ae6f18a',
    '857775381c1c013f92177c620d3fb842',
    '89eb675b343a786e025e023fd90354b1',
    '8ea2537e55a9058071486ce7fd0e0852',
    '8ef33a9c55f67d6135f7786e922a3028',
    '8f495876741b7b63dafdbf68d9ae8c6f',
    '948422d5a2417b54ee31921d438497db',
    '96069fb99257de904ad7cd0e07981184',
    '9a60df43254b74242de7629c760ef4f0',
    '9df6851291105f3ce6b048bac573c0dc',
    '9fab174bfc4f2ff44d5341e651daef7b',
    'bbf5a527cf80690937e7beaf76f2ddb6',
    'c58b284e45e4643d00e0b2973a90ec9f',
    'da194b49168ad254fcbcd6253f727b78',
    'f6f8ca1ed640b8a47a692332d6cd0a19',
    'f8ea6491914369951e5016bb0d025299',
}
