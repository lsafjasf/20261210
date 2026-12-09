import unittest

from batchwal.frame import (
    FRAME_BATCH,
    HEADER_SIZE,
    encode_batch_frame,
    encode_frame,
    decode_batch_payload,
    parse_frame_bytes,
)
from batchwal.errors import FrameFormatError


class FrameTests(unittest.TestCase):
    def test_batch_frame_roundtrip(self) -> None:
        records = [b"alpha", b"beta" * 3, "中文记录".encode()]
        frame = encode_batch_frame(batch_id=42, base_lsn=100, records=records)
        parsed = parse_frame_bytes(frame)

        self.assertEqual(FRAME_BATCH, parsed.frame_type)
        self.assertEqual(42, parsed.batch_id)
        self.assertEqual(100, parsed.base_lsn)
        self.assertEqual(len(records), parsed.record_count)
        self.assertTrue(parsed.crc_valid)
        self.assertEqual(len(frame), parsed.frame_size)
        self.assertEqual(records, decode_batch_payload(parsed.payload))

    def test_header_size_is_fixed(self) -> None:
        frame = encode_frame(FRAME_BATCH, 1, 1, b"payload", record_count=1)
        self.assertEqual(HEADER_SIZE + len(b"payload") + 4, len(frame))

    def test_crc_detects_bit_rotation(self) -> None:
        frame = bytearray(encode_batch_frame(1, 1, [b"abc"]))
        frame[HEADER_SIZE + 1] ^= 0x01
        parsed = parse_frame_bytes(bytes(frame))
        self.assertFalse(parsed.crc_valid)

    def test_truncated_frame_rejected(self) -> None:
        frame = encode_batch_frame(1, 1, [b"abcdefghij"])
        with self.assertRaises(FrameFormatError):
            parse_frame_bytes(frame[:-3])

    def test_bad_magic_rejected(self) -> None:
        frame = bytearray(encode_frame(FRAME_BATCH, 1, 1, b""))
        frame[0] = ord("X")
        with self.assertRaises(FrameFormatError):
            parse_frame_bytes(bytes(frame))


if __name__ == "__main__":
    unittest.main()
