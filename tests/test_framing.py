import unittest

from batchisolation.framing import (
    BATCH_MAGIC,
    FRAME_MAGIC,
    KIND_BLOCK,
    KIND_MANIFEST,
    FrameStatus,
    encode_frame,
    parse_batch,
)


def wire(*payloads: bytes, kind: int = KIND_BLOCK) -> bytes:
    return BATCH_MAGIC + b"".join(encode_frame(kind, p) for p in payloads)


class FramingTests(unittest.TestCase):
    def test_round_trip_multiple_frames(self) -> None:
        frames = parse_batch(wire(b"a", b"bb", b"ccc"))
        self.assertEqual([f.payload for f in frames], [b"a", b"bb", b"ccc"])
        self.assertTrue(all(f.ok for f in frames))

    def test_corrupt_payload_isolates_frame(self) -> None:
        buf = bytearray(wire(b"healthy-1", b"damaged", b"healthy-2"))
        # Locate the second frame payload and flip a byte.
        first_len = 13 + 9
        second_payload = 4 + first_len + 13
        buf[second_payload] ^= 0xFF
        frames = parse_batch(bytes(buf))
        statuses = [f.status for f in frames]
        self.assertEqual(
            statuses,
            [FrameStatus.OK, FrameStatus.CRC_MISMATCH, FrameStatus.OK],
        )
        self.assertEqual(
            [f.payload for f in frames if f.ok], [b"healthy-1", b"healthy-2"]
        )

    def test_multi_block_corruption_all_neighbours_survive(self) -> None:
        buf = bytearray(wire(b"m0", b"m1", b"m2", b"m3", b"m4"))
        positions = []
        start = 0
        while True:
            idx = buf.find(FRAME_MAGIC, start)
            if idx < 0:
                break
            positions.append(idx)
            start = idx + 1
        for pos in (positions[1], positions[3]):
            buf[pos + 13] ^= 0x01
        frames = parse_batch(bytes(buf))
        self.assertEqual(
            [f.payload for f in frames if f.ok], [b"m0", b"m2", b"m4"]
        )

    def test_garbage_between_frames_is_skipped(self) -> None:
        buf = (
            BATCH_MAGIC
            + encode_frame(KIND_BLOCK, b"x")
            + b"\xde\xad\xbe\xef junk"
            + encode_frame(KIND_MANIFEST, b"manifest")
        )
        frames = parse_batch(buf)
        self.assertEqual(len(frames), 2)
        self.assertEqual(frames[0].payload, b"x")
        self.assertEqual(frames[1].payload, b"manifest")

    def test_truncated_tail_reports_and_keeps_prior_frames(self) -> None:
        buf = wire(b"keep", b"cut")
        frames = parse_batch(buf[:-3])
        self.assertTrue(frames[0].ok)
        self.assertEqual(frames[0].payload, b"keep")
        self.assertIn(
            frames[-1].status,
            (FrameStatus.TRUNCATED, FrameStatus.CRC_MISMATCH),
        )

    def test_length_field_corruption_resyncs_at_next_magic(self) -> None:
        buf = bytearray(wire(b"a", b"b"))
        # Corrupt the length field of frame 1 so its declared size explodes.
        first_length_offset = 4 + 4 + 1  # batch + magic + kind
        buf[first_length_offset] = 0x7F
        frames = parse_batch(bytes(buf))
        # First frame fails; scanner still finds the second frame via magic.
        self.assertEqual(frames[-1].status, FrameStatus.OK)
        self.assertEqual(frames[-1].payload, b"b")


if __name__ == "__main__":
    unittest.main()
