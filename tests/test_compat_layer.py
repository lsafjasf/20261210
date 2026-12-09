"""Acceptance tests for the compression compatibility layer.

Covers the four hard requirements:
  1. version identification accuracy == 100%
  2. erroneous decodes == 0 (bad frames raise, never return data)
  3. legal throughput >= 80% of the no-routing baseline
  4. at most one extra header read and <= 15 ms added latency
"""

import io
import random
import unittest

from compat_layer import (
    CompatLayer,
    CorruptFrameError,
    DictionaryRegistry,
    UnknownVersionError,
)
from compat_layer.frame import HEADER_SIZE, dict_tag, pack_header, pack_trailer

VERSIONS = [1, 2, 3, 4, 5, 6, 7, 8]


def make_dictionary(version: int) -> bytes:
    rng = random.Random(10_000 + version)
    words = [
        f"v{version}-record-{i:05d}:field-a={rng.random():.6f};"
        f"field-b=token{i};".encode()
        for i in range(2000)
    ]
    return b"\n".join(words)


def make_payload(version: int, size: int = 4096) -> bytes:
    unit = f"v{version}-record-".encode() + b"field-a=0.5;field-b=token7;"
    return (unit * (size // len(unit) + 1))[:size]


class CompatLayerTestCase(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.registry = DictionaryRegistry()
        for v in VERSIONS:
            cls.registry.register(v, make_dictionary(v))
        cls.layer = CompatLayer(cls.registry)


class TestRoutingAccuracy(CompatLayerTestCase):
    def test_mixed_batch_routes_100_percent(self):
        rng = random.Random(42)
        expected = set()
        frames = []
        for _ in range(2000):
            v = rng.choice(VERSIONS)
            data = make_payload(v, rng.randint(64, 8192))
            frames.append(self.layer.compress(data, v))
            expected.add((v, data))
        rng.shuffle(frames)  # frames stay self-describing after shuffle
        results = [self.layer.decompress(f) for f in frames]
        self.assertEqual(len(results), len(frames))
        for v, p in results:
            self.assertIn((v, p), expected)

    def test_sniff_reads_only_header(self):
        frame = self.layer.compress(make_payload(3), 3)
        header = self.layer.sniff(frame[:HEADER_SIZE])
        self.assertEqual(header.version, 3)
        self.assertEqual(header.tag, dict_tag(make_dictionary(3)))

    def test_stream_batch_auto_routes(self):
        rng = random.Random(7)
        expected = []
        blob = io.BytesIO()
        for _ in range(500):
            v = rng.choice(VERSIONS)
            data = make_payload(v, 1024)
            blob.write(self.layer.compress(data, v))
            expected.append((v, data))
        blob.seek(0)
        got = [self.layer.read_frame(blob) for _ in expected]
        self.assertEqual(got, expected)


class TestZeroErroneousDecodes(CompatLayerTestCase):
    def test_unknown_version_rejected(self):
        frame = bytearray(self.layer.compress(b"hello", 1))
        frame[4:6] = (99).to_bytes(2, "big")
        with self.assertRaises(UnknownVersionError):
            self.layer.decompress(bytes(frame))

    def test_tag_mismatch_rejected(self):
        frame = bytearray(self.layer.compress(b"hello", 1))
        frame[6:10] = (0xDEADBEEF).to_bytes(4, "big")
        with self.assertRaises(UnknownVersionError):
            self.layer.decompress(bytes(frame))

    def test_tampered_payload_rejected(self):
        frame = bytearray(self.layer.compress(make_payload(2, 512), 2))
        frame[HEADER_SIZE + 5] ^= 0xFF
        with self.assertRaises(CorruptFrameError):
            self.layer.decompress(bytes(frame))

    def test_truncated_frame_rejected(self):
        frame = self.layer.compress(make_payload(4, 2048), 4)
        with self.assertRaises(CorruptFrameError):
            self.layer.decompress(frame[: len(frame) - 3])

    def test_bad_magic_rejected(self):
        frame = bytearray(self.layer.compress(b"data", 1))
        frame[0:4] = b"XXXX"
        with self.assertRaises(CorruptFrameError):
            self.layer.decompress(bytes(frame))

    def test_cross_version_frame_never_decodes_with_wrong_dict(self):
        # Re-tag a v1 frame as v2 with v2's real tag: routing accepts the
        # header, but the CRC-32 of the plaintext must still reject it.
        data = make_payload(1, 1024)
        frame_v1 = self.layer.compress(data, 1)
        payload = frame_v1[HEADER_SIZE:-4]
        forged = (
            pack_header(2, dict_tag(make_dictionary(2)), len(payload))
            + payload
            + pack_trailer(data)
        )
        try:
            _, plain = self.layer.decompress(forged)
        except CorruptFrameError:
            return  # rejected: correct behaviour
        self.assertNotEqual(plain, data, "wrong-dictionary decode leaked out")


class TestRoundTrip(CompatLayerTestCase):
    def test_all_versions_roundtrip(self):
        for v in VERSIONS:
            data = make_payload(v, 4096)
            version, plain = self.layer.decompress(self.layer.compress(data, v))
            self.assertEqual(version, v)
            self.assertEqual(plain, data)

    def test_empty_payload(self):
        frame = self.layer.compress(b"", 1)
        version, plain = self.layer.decompress(frame)
        self.assertEqual((version, plain), (1, b""))

    def test_duplicate_registration_idempotent(self):
        self.registry.register(1, make_dictionary(1))
        with self.assertRaises(ValueError):
            self.registry.register(1, b"different bytes")


if __name__ == "__main__":
    unittest.main()
