"""Small, dependency-free bloom filter used to skip irrelevant layers.

The filter lives in memory for every open run, so it is kept compact: about
10 bits per element with 7 hashes gives a theoretical false-positive rate
below 1% while bounding per-layer memory tightly.
"""

from __future__ import annotations

import math
import zlib

from .encoding import decode_bytes, decode_u32, encode_bytes, encode_u32

_FNV_OFFSET = 0xCBF29CE484222325
_FNV_PRIME = 0x100000001B3
_MASK64 = (1 << 64) - 1


def _hashes(key: bytes) -> tuple[int, int]:
    h1 = zlib.crc32(key)
    h2 = _FNV_OFFSET
    for byte in key:
        h2 = ((h2 ^ byte) * _FNV_PRIME) & _MASK64
    return h1, h2


class BloomFilter:
    def __init__(self, bit_count: int, hash_count: int, bits: bytearray | None = None):
        self.bit_count = bit_count
        self.hash_count = hash_count
        self.bits = bits if bits is not None else bytearray((bit_count + 7) // 8)

    @classmethod
    def build(cls, keys, target_error: float = 0.01) -> "BloomFilter":
        key_list = list(keys)
        count = max(len(key_list), 1)
        bit_count = max(64, int(math.ceil(-count * math.log(target_error) / (math.log(2) ** 2))))
        hash_count = max(1, min(15, round((bit_count / count) * math.log(2))))
        bloom = cls(bit_count, hash_count)
        for key in key_list:
            bloom.add(key)
        return bloom

    def _indexes(self, key: bytes):
        h1, h2 = _hashes(key)
        for i in range(self.hash_count):
            yield (h1 + i * h2) % self.bit_count

    def add(self, key: bytes) -> None:
        for index in self._indexes(key):
            self.bits[index >> 3] |= 1 << (index & 7)

    def might_contain(self, key: bytes) -> bool:
        for index in self._indexes(key):
            if not (self.bits[index >> 3] & (1 << (index & 7))):
                return False
        return True

    def to_bytes(self) -> bytes:
        return encode_u32(self.bit_count) + encode_u32(self.hash_count) + encode_bytes(bytes(self.bits))

    @classmethod
    def from_bytes(cls, buf: bytes, offset: int = 0) -> tuple["BloomFilter", int]:
        bit_count, offset = decode_u32(buf, offset)
        hash_count, offset = decode_u32(buf, offset)
        raw, offset = decode_bytes(buf, offset)
        return cls(bit_count, hash_count, bytearray(raw)), offset
