import importlib
from functools import lru_cache
from typing import Optional, Dict, Any

from . import config

SATS_PER_BTC = 100_000_000


def btc_to_sat(value_btc: float) -> int:
    """Convert a BTC amount (as in Bitcoin Core's RPC JSON) to satoshis.

    Rounds, because most BTC amounts have no exact float: 0.29 * 100_000_000 is
    28999999.999999996, and int() alone would lose a satoshi. The error stays
    well below half a satoshi up to 21M BTC, so the result is exact.
    """
    return round(value_btc * SATS_PER_BTC)


def detect_script_type(spk: Dict[str, Any]) -> Optional[str]:
    """Detect scriptPubKey type for common and rare types."""
    if not spk:
        return None

    t = spk.get("type")
    # RPC uses names like "pubkey"; BLK path may already use our labels (P2PK, P2PKH, ...)
    script_type_map = {
        "pubkey": "P2PK",
        "pubkeyhash": "P2PKH",
        "scripthash": "P2SH",
        "multisig": "P2MS",
        "witness_v0_keyhash": "P2WPKH",
        "witness_v0_scripthash": "P2WSH",
        "v1_p2tr": "P2TR",
        "witness_v1_taproot": "P2TR",
        "nulldata": "OP_RETURN",
        "op_return": "OP_RETURN",
        "nonstandard": "nonstandard",
        # Passthrough when type is already our label (e.g. from BLK get_script_type)
        "P2PK": "P2PK",
        "P2PKH": "P2PKH",
        "P2SH": "P2SH",
        "P2MS": "P2MS",
        "P2WPKH": "P2WPKH",
        "P2WSH": "P2WSH",
        "P2TR": "P2TR",
        "OP_RETURN": "OP_RETURN",
    }

    return script_type_map.get(t, "nonstandard")


# pycoin networks for config.NETWORK. Testnet, testnet4 and signet share
# their address encodings (m/n, 2, tb1); regtest differs in bech32 (bcrt1).
_PYCOIN_NETWORK_SYMBOLS = {
    "mainnet": "btc",
    "testnet": "xtn",
    "testnet4": "xtn",
    "signet": "xtn",
    "regtest": "xrt",
}


@lru_cache(maxsize=None)
def pycoin_network(name: str):
    """The pycoin network for a config.NETWORK value, or None if unknown."""
    symbol = _PYCOIN_NETWORK_SYMBOLS.get(name)
    if symbol is None:
        return None
    return importlib.import_module(f"pycoin.symbols.{symbol}").network


def script_address(script: bytes) -> Optional[str]:
    """The address of an output script on config.NETWORK, or None if it has none.

    The same text as Bitcoin Core's, except for P2PK outputs: Core gives them
    no address, here they get the P2PKH address of their key.

    pycoin returns placeholder text instead of None: "(nulldata <hex>)" for
    OP_RETURN and "???" for bare multisig and unknown scripts. Stored as
    addresses, these add a permanent address_status row per OP_RETURN, lump
    unrelated outputs together, and fail the whole block once the text is too
    long for the primary key index (an OP_RETURN of a few kB).
    """
    address = pycoin_network(config.NETWORK).address.for_script(script)
    if not address or address.startswith("(") or "?" in address:
        return None
    return str(address)


def address_from_vout(v: Dict[str, Any]) -> Optional[str]:
    """Extract address from vout's scriptPubKey.addresses array (Bitcoin Core RPC format)."""
    if not v:
        return None
    spk = v.get("scriptPubKey", {})
    if not spk:
        return None
    addresses = spk.get("addresses", [])
    if addresses and len(addresses) > 0:
        return addresses[0]
    address = spk.get("address")
    if address:
        return address

    script_hex = v.get("scriptPubKey", {}).get("hex")
    if script_hex:
        # Core reports no address for P2PK, which is stored under its key's P2PKH one
        return script_address(bytes.fromhex(script_hex))

    return None


def is_null_data(script: bytes) -> bool:
    """Whether Bitcoin Core calls this script "nulldata": OP_RETURN followed by
    nothing but complete data pushes (or the small-number opcodes)."""
    if script[:1] != b"\x6a":
        return False
    i = 1
    while i < len(script):
        op = script[i]
        i += 1
        if op > 0x60:  # beyond OP_16: not a push
            return False
        if op <= 0x4B:
            size = op
        elif op <= 0x4E:  # OP_PUSHDATA1/2/4: size in the next 1, 2 or 4 bytes
            width = 1 << (op - 0x4C)
            if i + width > len(script):
                return False
            size = int.from_bytes(script[i : i + width], "little")
            i += width
        else:
            size = 0
        i += size
        if i > len(script):
            return False
    return True


def get_script_type(script_hex: str, address: str) -> str:
    """
    Classifies scriptPubKey hex into one of: P2PK, P2PKH, P2SH, P2MS, P2WPKH, P2WSH, P2TR, OP_RETURN.
    """
    script = bytes.fromhex(script_hex)

    if is_null_data(script):
        return "OP_RETURN"

    def disassemble():
        opcodes = {
            0x76: "OP_DUP",
            0xA9: "OP_HASH160",
            0x88: "OP_EQUALVERIFY",
            0xAC: "OP_CHECKSIG",
            0x87: "OP_EQUAL",
            0x51: "OP_1",
            0x52: "OP_2",
            0x53: "OP_3",
            0xAE: "OP_CHECKMULTISIG",
            0x00: "OP_0",
            0x01: "OP_1",
        }
        # OP_PUSHDATA1 = 0x4c, OP_PUSHDATA2 = 0x4d (needed for P2PK with non-minimal push)
        disasm = []
        i = 0
        while i < len(script):
            op = script[i]
            i += 1
            if 1 <= op <= 75:
                data_len = op
                if i + data_len > len(script):
                    return ["ERROR"]
                data_hex = script[i : i + data_len].hex()
                disasm.append(f"PUSH_{data_len}:{data_hex}")
                i += data_len
            elif op == 0x4C:  # OP_PUSHDATA1
                if i >= len(script):
                    return ["ERROR"]
                data_len = script[i]
                i += 1
                if i + data_len > len(script):
                    return ["ERROR"]
                data_hex = script[i : i + data_len].hex()
                disasm.append(f"PUSH_{data_len}:{data_hex}")
                i += data_len
            elif op == 0x4D:  # OP_PUSHDATA2
                if i + 2 > len(script):
                    return ["ERROR"]
                data_len = script[i] | (script[i + 1] << 8)
                i += 2
                if i + data_len > len(script):
                    return ["ERROR"]
                data_hex = script[i : i + data_len].hex()
                disasm.append(f"PUSH_{data_len}:{data_hex}")
                i += data_len
            else:
                name = opcodes.get(op, f"OP_{op:02x}")
                disasm.append(name)
        return disasm

    disasm = disassemble()

    if (
        len(disasm) == 5
        and disasm[0] == "OP_DUP"
        and disasm[1] == "OP_HASH160"
        and disasm[2].startswith("PUSH_20:")
        and disasm[3] == "OP_EQUALVERIFY"
        and disasm[4] == "OP_CHECKSIG"
    ):
        return "P2PKH"

    if (
        len(disasm) == 3
        and disasm[0] == "OP_HASH160"
        and disasm[1].startswith("PUSH_20:")
        and disasm[2] == "OP_EQUAL"
    ):
        return "P2SH"

    if len(disasm) == 2 and disasm[0] == "OP_0" and disasm[1].startswith("PUSH_20:"):
        return "P2WPKH"

    if len(disasm) == 2 and disasm[0] == "OP_0" and disasm[1].startswith("PUSH_32:"):
        return "P2WSH"

    if len(disasm) == 2 and disasm[0] == "OP_1" and disasm[1].startswith("PUSH_32:"):
        return "P2TR"

    # P2PK: one push of 33 or 65 bytes (compressed/uncompressed pubkey) then OP_CHECKSIG.
    # Push can be minimal (opcode 33/65) or OP_PUSHDATA1 (disasm length 3).
    if disasm and disasm[-1] == "OP_CHECKSIG":
        push_elem = (
            disasm[0] if len(disasm) == 2 else (disasm[1] if len(disasm) == 3 else None)
        )
        if push_elem and (
            push_elem.startswith("PUSH_33:") or push_elem.startswith("PUSH_65:")
        ):
            return "P2PK"

    if (
        len(disasm) >= 4
        and disasm[-1] == "OP_CHECKMULTISIG"
        and disasm[-2] in ["OP_1", "OP_2", "OP_3"]
        and disasm[0] in ["OP_1", "OP_2", "OP_3"]
    ):
        pubkey_pushes = [
            d
            for d in disasm[1:-2]
            if d.startswith("PUSH_33:") or d.startswith("PUSH_65:")
        ]
        if len(pubkey_pushes) >= 2:
            return "P2MS"

    if address.startswith("bc1p"):
        return "Bech32"

    return "unknown"


def output_script_type(script_hex: str) -> str:
    """The script_pub_type stored for an output, given only its script.

    The label it gets when indexed from a block: get_script_type() says "unknown"
    where Bitcoin Core, and so the RPC mode, says "nonstandard".
    """
    return detect_script_type({"type": get_script_type(script_hex, "")})


def max_supply_sat(height: int, network_name: str = "mainnet") -> int:
    """All the satoshis that blocks 0 to height can have created.

    An upper bound for the unspent outputs: the genesis coinbase can't be spent
    (and isn't indexed), and some miners claimed less than they were allowed to.
    """
    interval = 150 if network_name == "regtest" else 210_000
    blocks, subsidy, total = height + 1, 50 * SATS_PER_BTC, 0
    while blocks > 0 and subsidy > 0:
        total += min(blocks, interval) * subsidy
        blocks -= interval
        subsidy //= 2
    return total


def _key_hash(net, address: str) -> Optional[bytes]:
    try:
        script = net.contract.for_address(address)
    except Exception:
        return None
    if script is None:
        return None
    if (
        len(script) == 25
        and script[:3] == b"\x76\xa9\x14"
        and script[23:] == b"\x88\xac"
    ):
        return script[3:23]
    if len(script) == 22 and script[:2] == b"\x00\x14":
        return script[2:]
    return None


def _key_hash_encodings(net, key_hash: bytes) -> Dict[str, str]:
    from pycoin.encoding.hash import hash160

    p2wpkh_script = b"\x00\x14" + key_hash
    return {
        str(net.address.for_script(b"\x76\xa9\x14" + key_hash + b"\x88\xac")): "P2PKH",
        str(net.address.for_script(p2wpkh_script)): "P2WPKH",
        str(
            net.address.for_script(b"\xa9\x14" + hash160(p2wpkh_script) + b"\x87")
        ): "P2SH-P2WPKH",
    }


def key_hash_addresses(address: str, network_name: str = "mainnet"):
    """Every address string under which the indexer stores the key hash behind
    a P2PKH or P2WPKH address.

    P2PKH, P2WPKH and P2SH-wrapped P2WPKH all commit to the same 20-byte
    hash160 of a (compressed) public key, so when any of them reveals the key
    it is revealed for all of them. P2PK outputs, which have no address of
    their own, are stored under their key's P2PKH address (``script_address``).

    Returns ``{"addresses": {address: kind}, "p2pk_host": address}``, where
    kind is P2PKH, P2WPKH or P2SH-P2WPKH (the input address among them) and
    p2pk_host is where this key's P2PK outputs are stored. None when the
    address is not P2PKH or P2WPKH (a P2SH or P2WSH address hides its script,
    a P2TR address holds a tweaked key) or the network is unknown.
    """
    net = pycoin_network(network_name)
    key_hash = _key_hash(net, address) if net else None
    if key_hash is None:
        return None
    addresses = _key_hash_encodings(net, key_hash)
    p2pk_host = next(a for a, kind in addresses.items() if kind == "P2PKH")
    return {"addresses": addresses, "p2pk_host": p2pk_host}
