"""Low-level frame and tail format tests."""

import unittest

from archnav.format import (
    HEADER_SIZE,
    TAIL_FOOTER_SIZE,
    TAIL_RECORD_SIZE,
    ArchiveFormatError,
    crc32_bytes,
    decode_tail_record,
    encode_entry_header,
    encode_tail_footer,
    encode_tail_record,
    parse_entry_header,
    parse_tail_footer,
)


class FormatTests(unittest.TestCase):
    def test_header_roundtrip(self):
        header = encode_entry_header(
            name_len=7,
            data_len=128,
            frame_offset=256,
            payload_crc=0xDEADBEEF,
            sequence=42,
            flags=3,
        )
        self.assertEqual(len(header), HEADER_SIZE)
        frame = parse_entry_header(header, 256, 10_000)
        self.assertEqual(frame.name_len, 7)
        self.assertEqual(frame.data_len, 128)
        self.assertEqual(frame.total_frame_size, HEADER_SIZE + 7 + 128)
        self.assertEqual(frame.sequence, 42)
        self.assertEqual(frame.flags, 3)
        self.assertEqual(frame.payload_crc32, 0xDEADBEEF)

    def test_header_crc_detects_single_bit_flip(self):
        header = bytearray(
            encode_entry_header(1, 2, 0, crc32_bytes(b"x"), 0)
        )
        header[10] ^= 0x01
        with self.assertRaises(ArchiveFormatError):
            parse_entry_header(bytes(header), 0, 4096)

    def test_embedded_offset_mismatch_rejected_in_strict_mode(self):
        header = encode_entry_header(1, 2, 100, crc32_bytes(b"x"), 0)
        with self.assertRaises(ArchiveFormatError):
            parse_entry_header(header, 200, 4096)
        relaxed = parse_entry_header(
            header, 200, 4096, check_embedded_offset=False
        )
        self.assertEqual(relaxed.offset, 200)

    def test_tail_footer_roundtrip(self):
        records = b"".join(
            encode_tail_record(i * 64, 64, i, i * 7) for i in range(5)
        )
        self.assertEqual(len(records), 5 * TAIL_RECORD_SIZE)
        footer = encode_tail_footer(0, len(records), 5, crc32_bytes(records))
        self.assertEqual(len(footer), TAIL_FOOTER_SIZE)
        file_size = len(records) + TAIL_FOOTER_SIZE
        tail = parse_tail_footer(footer, file_size)
        self.assertEqual(tail.entry_count, 5)
        self.assertEqual(tail.index_crc32, crc32_bytes(records))
        offset, size, seq, crc = decode_tail_record(records, 3 * TAIL_RECORD_SIZE)
        self.assertEqual((offset, size, seq, crc), (192, 64, 3, 21))

    def test_corrupt_footer_rejected(self):
        footer = bytearray(encode_tail_footer(0, 20, 1, 123))
        footer[-1] ^= 0xFF
        with self.assertRaises(ArchiveFormatError):
            parse_tail_footer(bytes(footer), 52)


if __name__ == "__main__":
    unittest.main()
