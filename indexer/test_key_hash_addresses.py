"""key_hash_addresses() against address encodings derived here, independently
of pycoin: a pure-Python RIPEMD-160 (hashlib may not offer it), base58check
and the BIP 173 bech32 reference encoder, checked against published vectors
first."""

import hashlib

import pytest

from indexer.utils import address_from_vout, key_hash_addresses

# ---------------------------------------------------------------- RIPEMD-160

_ML = [
    *(0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15),
    *(7, 4, 13, 1, 10, 6, 15, 3, 12, 0, 9, 5, 2, 14, 11, 8),
    *(3, 10, 14, 4, 9, 15, 8, 1, 2, 7, 0, 6, 13, 11, 5, 12),
    *(1, 9, 11, 10, 0, 8, 12, 4, 13, 3, 7, 15, 14, 5, 6, 2),
    *(4, 0, 5, 9, 7, 12, 2, 10, 14, 1, 3, 8, 11, 6, 15, 13),
]
_MR = [
    *(5, 14, 7, 0, 9, 2, 11, 4, 13, 6, 15, 8, 1, 10, 3, 12),
    *(6, 11, 3, 7, 0, 13, 5, 10, 14, 15, 8, 12, 4, 9, 1, 2),
    *(15, 5, 1, 3, 7, 14, 6, 9, 11, 8, 12, 2, 10, 0, 4, 13),
    *(8, 6, 4, 1, 3, 11, 15, 0, 5, 12, 2, 13, 9, 7, 10, 14),
    *(12, 15, 10, 4, 1, 5, 8, 7, 6, 2, 13, 14, 0, 3, 9, 11),
]
_RL = [
    *(11, 14, 15, 12, 5, 8, 7, 9, 11, 13, 14, 15, 6, 7, 9, 8),
    *(7, 6, 8, 13, 11, 9, 7, 15, 7, 12, 15, 9, 11, 7, 13, 12),
    *(11, 13, 6, 7, 14, 9, 13, 15, 14, 8, 13, 6, 5, 12, 7, 5),
    *(11, 12, 14, 15, 14, 15, 9, 8, 9, 14, 5, 6, 8, 6, 5, 12),
    *(9, 15, 5, 11, 6, 8, 13, 12, 5, 12, 13, 14, 11, 8, 5, 6),
]
_RR = [
    *(8, 9, 9, 11, 13, 15, 15, 5, 7, 7, 8, 11, 14, 14, 12, 6),
    *(9, 13, 15, 7, 12, 8, 9, 11, 7, 7, 12, 7, 6, 15, 13, 11),
    *(9, 7, 15, 11, 8, 6, 6, 14, 12, 13, 5, 14, 13, 13, 7, 5),
    *(15, 5, 8, 11, 14, 14, 6, 14, 6, 9, 12, 9, 12, 5, 15, 8),
    *(8, 5, 12, 9, 12, 5, 14, 6, 8, 13, 6, 5, 15, 13, 11, 11),
]
_KL = [0x00000000, 0x5A827999, 0x6ED9EBA1, 0x8F1BBCDC, 0xA953FD4E]
_KR = [0x50A28BE6, 0x5C4DD124, 0x6D703EF3, 0x7A6D76E9, 0x00000000]
_M = 0xFFFFFFFF


def _f(x, y, z, i):
    if i == 0:
        return x ^ y ^ z
    if i == 1:
        return (x & y) | (~x & z)
    if i == 2:
        return (x | ~y) ^ z
    if i == 3:
        return (x & z) | (y & ~z)
    return x ^ (y | ~z)


def _rol(x, n):
    x &= _M
    return ((x << n) | (x >> (32 - n))) & _M


def _compress(h0, h1, h2, h3, h4, block):
    al, bl, cl, dl, el = h0, h1, h2, h3, h4
    ar, br, cr, dr, er = h0, h1, h2, h3, h4
    x = [int.from_bytes(block[4 * i : 4 * i + 4], "little") for i in range(16)]
    for j in range(80):
        rnd = j >> 4
        al = (_rol(al + _f(bl, cl, dl, rnd) + x[_ML[j]] + _KL[rnd], _RL[j]) + el) & _M
        al, bl, cl, dl, el = el, al, bl, _rol(cl, 10), dl
        ar = (
            _rol(ar + _f(br, cr, dr, 4 - rnd) + x[_MR[j]] + _KR[rnd], _RR[j]) + er
        ) & _M
        ar, br, cr, dr, er = er, ar, br, _rol(cr, 10), dr
    return (
        (h1 + cl + dr) & _M,
        (h2 + dl + er) & _M,
        (h3 + el + ar) & _M,
        (h4 + al + br) & _M,
        (h0 + bl + cr) & _M,
    )


def ripemd160(data: bytes) -> bytes:
    state = (0x67452301, 0xEFCDAB89, 0x98BADCFE, 0x10325476, 0xC3D2E1F0)
    padded = (
        data
        + b"\x80"
        + b"\x00" * ((55 - len(data)) % 64)
        + (8 * len(data)).to_bytes(8, "little")
    )
    for i in range(0, len(padded), 64):
        state = _compress(*state, padded[i : i + 64])
    return b"".join(h.to_bytes(4, "little") for h in state)


def hash160(data: bytes) -> bytes:
    return ripemd160(hashlib.sha256(data).digest())


# ----------------------------------------------------- base58check, bech32

_B58 = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"


def base58check(version: int, payload: bytes) -> str:
    data = bytes([version]) + payload
    data += hashlib.sha256(hashlib.sha256(data).digest()).digest()[:4]
    n, out = int.from_bytes(data, "big"), ""
    while n:
        n, r = divmod(n, 58)
        out = _B58[r] + out
    return "1" * (len(data) - len(data.lstrip(b"\0"))) + out


_CHARSET = "qpzry9x8gf2tvdw0s3jn54khce6mua7l"


def _polymod(values):
    gen = [0x3B6A57B2, 0x26508E6D, 0x1EA119FA, 0x3D4233DD, 0x2A1462B3]
    chk = 1
    for v in values:
        top = chk >> 25
        chk = (chk & 0x1FFFFFF) << 5 ^ v
        for i in range(5):
            chk ^= gen[i] if (top >> i) & 1 else 0
    return chk


def segwit_v0(hrp: str, program: bytes) -> str:
    acc = bits = 0
    data = [0]
    for byte in program:
        acc, bits = (acc << 8) | byte, bits + 8
        while bits >= 5:
            bits -= 5
            data.append((acc >> bits) & 31)
    if bits:
        data.append((acc << (5 - bits)) & 31)
    expanded = [ord(c) >> 5 for c in hrp] + [0] + [ord(c) & 31 for c in hrp]
    mod = _polymod(expanded + data + [0] * 6) ^ 1
    checksum = [(mod >> 5 * (5 - i)) & 31 for i in range(6)]
    return hrp + "1" + "".join(_CHARSET[d] for d in data + checksum)


# ------------------------------------------------------------------- vectors

# The generator point's compressed public key (private key 1).
G = bytes.fromhex("0279be667ef9dcbbac55a06295ce870b07029bfcdb2dce28d959f2815b16f81798")
# Published: the witness program of BIP 173's P2WPKH example is hash160(G).
G_HASH = "751e76e8199196d454941c45d1b3a323f1433bd6"

# (config.NETWORK, P2PKH version, P2SH version, bech32 hrp)
NETWORKS = [
    ("mainnet", 0x00, 0x05, "bc"),
    ("testnet", 0x6F, 0xC4, "tb"),
    ("regtest", 0x6F, 0xC4, "bcrt"),
]


def expected(p2pkh_version, p2sh_version, hrp):
    key_hash = hash160(G)
    return {
        base58check(p2pkh_version, key_hash): "P2PKH",
        segwit_v0(hrp, key_hash): "P2WPKH",
        base58check(p2sh_version, hash160(b"\x00\x14" + key_hash)): "P2SH-P2WPKH",
    }


def test_reference_encoders_match_published_vectors():
    assert ripemd160(b"").hex() == "9c1185a5c5e9fc54612808977ee8f548b2258d31"
    assert ripemd160(b"abc").hex() == "8eb208f7e05d987a9b044a8e98c6b087f15a0bfc"
    assert hash160(G).hex() == G_HASH
    key_hash = bytes.fromhex(G_HASH)
    # BIP 173 test vectors.
    assert segwit_v0("bc", key_hash) == "bc1qw508d6qejxtdg4y5r3zarvary0c5xw7kv8f3t4"
    assert segwit_v0("tb", key_hash) == "tb1qw508d6qejxtdg4y5r3zarvary0c5xw7kxpjzsx"
    assert base58check(0x00, key_hash) == "1BgGZ9tcN4rm9KBzDn7KprQz87SZ26SAMH"


@pytest.mark.parametrize("network,p2pkh_v,p2sh_v,hrp", NETWORKS)
def test_family_matches_independent_derivation(network, p2pkh_v, p2sh_v, hrp):
    want = expected(p2pkh_v, p2sh_v, hrp)
    mainnet = expected(0x00, 0x05, "bc")
    # The indexer stores pycoin's mainnet encoding when Core gives no address
    # (every P2PK output; every output in BLK mode), so off mainnet both
    # encodings are looked up.
    want_all = {**want, **mainnet}
    # Looked up from either key-hash address (not the wrapped one: its key
    # hash can't be read back from a script hash).
    for address in (a for a, kind in want.items() if kind != "P2SH-P2WPKH"):
        family = key_hash_addresses(address, network)
        assert family["addresses"] == want_all, address
        assert family["p2pk_host"] == base58check(0x00, hash160(G))
    # A mainnet-encoded address stored by that fallback resolves too.
    assert key_hash_addresses(base58check(0x00, hash160(G)), network)["addresses"] == (
        want_all
    )


def test_p2pk_output_is_stored_under_the_mainnet_p2pkh_host():
    script = "21" + G.hex() + "ac"  # P2PK: no address from Core
    assert address_from_vout({"scriptPubKey": {"hex": script}}) == base58check(
        0x00, hash160(G)
    )


@pytest.mark.parametrize(
    "address,network",
    [
        # Script hashes hide their keys (the wrapped P2WPKH address too: its
        # key hash can't be read back from it), P2TR holds a tweaked key.
        (base58check(0x05, hash160(b"\x00\x14" + hash160(G))), "mainnet"),
        ("3P14159f73E4gFr7JterCCQh9QjiTjiZrG", "mainnet"),
        ("bc1p5cyxnuxmeuwuvkwfem96lqzszd02n6xdcjrs20cac6yqjjwudpxqkedrcr", "mainnet"),
        ("not an address", "mainnet"),
        # A testnet address on a mainnet API, an unknown network.
        (segwit_v0("tb", hash160(G)), "mainnet"),
        (segwit_v0("bc", hash160(G)), "nonsense"),
    ],
)
def test_no_family(address, network):
    assert key_hash_addresses(address, network) is None
