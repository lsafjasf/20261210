"""Block container format for recoverable streaming compression.

Layout of one block:

    MAGIC (4B)       b"BLKS"
    version (1B)     format version, currently 1
    flags (1B)       bit0: payload is stored raw (not deflated)
    block_index (4B) monotonically increasing, big endian
    comp_len (4B)    payload bytes on the wire
    raw_len (4B)     payload bytes after inflation
    header_crc (4B)  crc32 of the 14 header bytes above
    payload          comp_len bytes
    payload_crc (4B) crc32 of the on-wire payload bytes

CRC-ing the wire bytes (rather than the inflated content) detects
corruption just as reliably, lets the decoder fail fast before
inflating, and keeps verification cheap: for well-compressed blocks
the checked region is small.

The header carries its own CRC so a resynchronising decoder can tell a
real block boundary from an accidental magic inside a corrupt payload.
"""

import struct
import zlib

MAGIC = b"BLKS"
VERSION = 1
FLAG_RAW = 0x01

HEADER_STRUCT = struct.Struct(">4sBBIII")  # magic, version, flags, index, comp_len, raw_len
HEADER_SIZE = HEADER_STRUCT.size
CRC_STRUCT = struct.Struct(">I")
CRC_SIZE = CRC_STRUCT.size

# Hard caps so a corrupt header can never make the decoder allocate
# unbounded memory. Blocks bigger than this are simply rejected.
MAX_BLOCK_PAYLOAD = 64 * 1024 * 1024
MAX_BLOCK_RAW = 256 * 1024 * 1024


class Header:
    __slots__ = ("flags", "index", "comp_len", "raw_len")

    def __init__(self, flags, index, comp_len, raw_len):
        self.flags = flags
        self.index = index
        self.comp_len = comp_len
        self.raw_len = raw_len

    @property
    def is_raw(self):
        return bool(self.flags & FLAG_RAW)

    def encode(self):
        body = HEADER_STRUCT.pack(MAGIC, VERSION, self.flags, self.index,
                                  self.comp_len, self.raw_len)
        return body + CRC_STRUCT.pack(zlib.crc32(body) & 0xFFFFFFFF)

    @staticmethod
    def decode(buf):
        """Parse a header from exactly HEADER_SIZE + CRC_SIZE bytes.

        Returns a Header on success, None when the bytes do not form a
        plausible, CRC-valid header.
        """
        if len(buf) < HEADER_SIZE + CRC_SIZE:
            return None
        body = buf[:HEADER_SIZE]
        (stored_crc,) = CRC_STRUCT.unpack(buf[HEADER_SIZE:HEADER_SIZE + CRC_SIZE])
        if zlib.crc32(body) & 0xFFFFFFFF != stored_crc:
            return None
        magic, version, flags, index, comp_len, raw_len = HEADER_STRUCT.unpack(body)
        if magic != MAGIC or version != VERSION:
            return None
        if comp_len > MAX_BLOCK_PAYLOAD or raw_len > MAX_BLOCK_RAW:
            return None
        if raw_len == 0 and comp_len != 0:
            return None
        return Header(flags, index, comp_len, raw_len)
