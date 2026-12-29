"""Read the UTXO set files written by Bitcoin Core's `dumptxoutset` RPC.

File format version 2 (Bitcoin Core 28 and later):

  header:   b"utxo\\xff", version (uint16), network magic (4 bytes),
            hash of the base block (32 bytes), number of coins (uint64)
  per tx:   txid (32 bytes), number of coins (CompactSize)
  per coin: output index (CompactSize), height * 2 + coinbase (VARINT),
            compressed amount (VARINT), compressed script

The set never holds outputs that Core knows can't be spent (is_unspendable()).
"""

import mmap
import struct
from typing import Iterator, NamedTuple

MAGIC = b"utxo\xff"
VERSION = 2
HEADER = struct.Struct("<5sH4s32sQ")

# Bitcoin Core's message start of each config.NETWORK
NETWORK_MAGIC = {
    "mainnet": bytes.fromhex("f9beb4d9"),
    "testnet": bytes.fromhex("0b110907"),
    "testnet4": bytes.fromhex("1c163f28"),
    "signet": bytes.fromhex("0a03cf40"),
    "regtest": bytes.fromhex("fabfb5da"),
}

SECP256K1_P = 2**256 - 2**32 - 977


class SnapshotError(ValueError):
    """The file is not a complete snapshot of the expected network."""


class Coin(NamedTuple):
    txid: str
    vout: int
    height: int
    value_sat: int
    script: bytes


def _varint(data, pos):
    n = 0
    while True:
        byte = data[pos]
        pos += 1
        n = (n << 7) | (byte & 0x7F)
        if byte < 0x80:
            return n, pos
        n += 1


def _compact_size(data, pos):
    first = data[pos]
    if first < 0xFD:
        return first, pos + 1
    width = {0xFD: 2, 0xFE: 4, 0xFF: 8}[first]
    end = pos + 1 + width
    return int.from_bytes(data[pos + 1 : end], "little"), end


def decompress_amount(x: int) -> int:
    if x == 0:
        return 0
    x -= 1
    x, exponent = divmod(x, 10)
    if exponent < 9:
        x, digit = divmod(x, 9)
        n = x * 10 + digit + 1
    else:
        n = x + 1
    return n * 10**exponent


def _uncompressed_p2pk(x_bytes: bytes, odd: int) -> bytes:
    x = int.from_bytes(x_bytes, "big")
    y_squared = (pow(x, 3, SECP256K1_P) + 7) % SECP256K1_P
    y = pow(y_squared, (SECP256K1_P + 1) // 4, SECP256K1_P)
    if y * y % SECP256K1_P != y_squared:
        raise SnapshotError(f"invalid public key {x_bytes.hex()}")
    if y & 1 != odd:
        y = SECP256K1_P - y
    return b"\x41\x04" + x_bytes + y.to_bytes(32, "big") + b"\xac"


def _script(data, pos):
    size, pos = _varint(data, pos)
    if size >= 6:  # stored as it is
        end = pos + size - 6
        return data[pos:end], end
    if size < 2:  # P2PKH, P2SH: the hash
        end = pos + 20
        if size == 0:
            return b"\x76\xa9\x14" + data[pos:end] + b"\x88\xac", end
        return b"\xa9\x14" + data[pos:end] + b"\x87", end
    end = pos + 32  # P2PK: the x coordinate; size says which key format
    if size < 4:
        return b"\x21" + bytes([size]) + data[pos:end] + b"\xac", end
    return _uncompressed_p2pk(data[pos:end], size & 1), end


class Snapshot:
    """A snapshot file: its base block's hash, its coin count and its coins."""

    def __init__(self, path: str, network: str):
        self._file = open(path, "rb")
        try:
            header = self._file.read(HEADER.size)
            if len(header) < HEADER.size or not header.startswith(MAGIC):
                raise SnapshotError(f"{path} is not a dumptxoutset file")
            _, version, magic, base_hash, self.coin_count = HEADER.unpack(header)
            if version != VERSION:
                raise SnapshotError(
                    f"{path} has format version {version}, only {VERSION} is "
                    "supported (Bitcoin Core 28 and later)"
                )
            if magic != NETWORK_MAGIC.get(network):
                raise SnapshotError(f"{path} is not a snapshot of {network}")
            self.block_hash = base_hash[::-1].hex()
            self._data = mmap.mmap(self._file.fileno(), 0, access=mmap.ACCESS_READ)
        except BaseException:
            self._file.close()
            raise

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self._data.close()
        self._file.close()

    def coins(self) -> Iterator[Coin]:
        """Yield every coin. Raises SnapshotError if the file is cut off or has
        another number of coins than it says."""
        data, pos, left = self._data, HEADER.size, self.coin_count
        try:
            while left > 0:
                txid = data[pos : pos + 32][::-1].hex()
                count, pos = _compact_size(data, pos + 32)
                left -= count
                if count == 0 or left < 0:
                    raise SnapshotError("the snapshot is corrupt: wrong coin count")
                for _ in range(count):
                    vout, pos = _compact_size(data, pos)
                    code, pos = _varint(data, pos)
                    amount, pos = _varint(data, pos)
                    script, pos = _script(data, pos)
                    yield Coin(txid, vout, code >> 1, decompress_amount(amount), script)
        except IndexError as e:
            raise SnapshotError("the snapshot is cut off") from e
        # Slices past the end are silently short, but then pos is past it too
        if pos != len(data):
            raise SnapshotError(
                f"the snapshot is corrupt: its coins end at byte {pos} of {len(data)}"
            )
