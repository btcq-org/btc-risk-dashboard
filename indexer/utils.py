from typing import Optional, Dict, Any

from pycoin.symbols.btc import network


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
    }

    return script_type_map.get(t, "nonstandard")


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
        script_bytes = bytes.fromhex(script_hex)
        address = network.address.for_script(script_bytes)
        if address:
            return str(address)

    return None


def get_script_type(script_hex: str, address: str) -> str:
    """
    Classifies scriptPubKey hex into one of: P2PK, P2PKH, P2SH, P2MS, P2WPKH, P2WSH, P2TR.
    """
    script = bytes.fromhex(script_hex)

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


def key_hash_addresses(address: str) -> Optional[Dict[str, str]]:
    """The standard addresses of the key hash behind a P2PKH or P2WPKH address.

    P2PKH, P2WPKH and P2SH-wrapped P2WPKH all commit to the same 20-byte
    hash160 of a (compressed) public key, and a P2PK output is indexed under
    its key's P2PKH address (``address_from_vout``). So when any of them
    reveals the key, it is revealed for all of them. Returns
    ``{"P2PKH": ..., "P2WPKH": ..., "P2SH-P2WPKH": ...}`` (the input address
    among them), or None when the address is not P2PKH or P2WPKH: a P2SH or
    P2WSH address hides its script, and a P2TR address holds a tweaked key.
    """
    from pycoin.encoding.hash import hash160

    try:
        script = network.contract.for_address(address)
    except Exception:
        return None
    if script is None:
        return None
    if (
        len(script) == 25
        and script[:3] == b"\x76\xa9\x14"
        and script[23:] == b"\x88\xac"
    ):
        key_hash = script[3:23]
    elif len(script) == 22 and script[:2] == b"\x00\x14":
        key_hash = script[2:]
    else:
        return None
    p2wpkh_script = b"\x00\x14" + key_hash
    return {
        "P2PKH": str(
            network.address.for_script(b"\x76\xa9\x14" + key_hash + b"\x88\xac")
        ),
        "P2WPKH": str(network.address.for_script(p2wpkh_script)),
        "P2SH-P2WPKH": str(
            network.address.for_script(b"\xa9\x14" + hash160(p2wpkh_script) + b"\x87")
        ),
    }
