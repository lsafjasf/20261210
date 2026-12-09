from __future__ import annotations

import array
import os
import random
import struct
import sys
import tempfile
import time
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from endian_numeric import (  # noqa: E402
    BIG,
    ByteOrderMismatch,
    InvalidFormatError,
    LITTLE,
    MetadataTooLargeError,
    NumericReader,
    PayloadChecksumError,
    write_numeric,
)
from endian_numeric.format import swap_items  # noqa: E402


def _native_bytes(raw_original: bytes, order: str, item_size: int) -> bytes:
    if order == sys.byteorder:
        return raw_original
    return swap_items(raw_original, item_size)


class NumericFileTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temporary = tempfile.TemporaryDirectory()
        self.root = Path(self.temporary.name)
        self.rng = random.Random(20261210)

    def tearDown(self) -> None:
        self.temporary.cleanup()

    def path(self, name: str = "values.num") -> Path:
        return self.root / name

    def test_cross_order_float_values_are_bit_exact(self) -> None:
        for order in (BIG, LITTLE):
            item_size = 4
            raw = bytes(self.rng.getrandbits(8) for _ in range(item_size * 257))
            for index in range(0, item_size):
                raw = raw[:index] + bytes([index + 1]) + raw[index + 1 :]
            path = self.path(f"{order}.num")
            write_numeric(path, raw, "f32", byte_order=order)
            with NumericReader(path, source_order="original") as reader:
                expected = array.array("f")
                expected.frombytes(_native_bytes(raw, order, item_size))
                actual = reader.read_slice()
                self.assertEqual(actual.tobytes(), expected.tobytes())
                for index in (0, 17, 255):
                    self.assertEqual(
                        actual[index].hex() if hasattr(actual[index], "hex") else actual[index],
                        expected[index].hex()
                        if hasattr(expected[index], "hex")
                        else expected[index],
                    )

    def test_integer_values_are_exact_in_both_orders(self) -> None:
        values = [-(2**63) + 7, -1, 0, 1, 2**63 - 1]
        for order in (BIG, LITTLE):
            path = self.path(f"i64-{order}.num")
            write_numeric(path, values, "i64", byte_order=order, shape=(5,))
            with NumericReader(path) as reader:
                self.assertEqual(list(reader.read_slice()), values)
                self.assertEqual([reader.read(i) for i in range(5)], values)

    def test_negative_slice_ranges_are_normalized(self) -> None:
        path = self.path("negative.num")
        write_numeric(path, list(range(10)), "u32", byte_order=BIG)
        with NumericReader(path, result_order="original") as reader:
            self.assertEqual(list(reader.read_slice(-4)), [6, 7, 8, 9])
            self.assertEqual(list(reader.read_slice(2, -2)), [2, 3, 4, 5, 6, 7])
            self.assertEqual(
                bytes(reader.read_raw(-2)), struct.pack(">II", 8, 9)
            )
            with self.assertRaises(IndexError):
                reader.read_slice(5, 3)

    def test_raw_block_order_switches_without_rewriting_file(self) -> None:
        raw = bytes(range(32))
        path = self.path("raw.num")
        file_order = BIG if sys.byteorder == LITTLE else LITTLE
        write_numeric(path, raw, "f64", byte_order=file_order)
        before = path.stat().st_size
        with NumericReader(path, result_order="original") as reader:
            original = reader.read_raw(1, 3)
            self.assertEqual(bytes(original), raw[8:24])
            native = reader.read_raw(1, 3, order="native")
            expected = swap_items(raw[8:24], 8)
            self.assertEqual(bytes(native), expected)
            del original, native
        self.assertEqual(path.stat().st_size, before)

    def test_wrong_source_order_is_detected_every_time(self) -> None:
        attempts = 100
        for index in range(attempts):
            item_size = 8
            raw = bytes(self.rng.getrandbits(8) for _ in range(item_size * 16))
            for order in (BIG, LITTLE):
                path = self.path("probe.num")
                write_numeric(path, raw, "u64", byte_order=order)
                wrong = LITTLE if order == BIG else BIG
                with self.assertRaises(ByteOrderMismatch):
                    NumericReader(path, source_order=wrong)
        self.assertEqual(attempts * 2, 200)

    def test_symmetric_payload_reports_order_as_unverifiable(self) -> None:
        path = self.path("zeros.num")
        write_numeric(path, b"\0" * (8 * 16), "f64", byte_order=BIG)
        with NumericReader(path) as reader:
            self.assertFalse(reader.order_verifiable)
            self.assertEqual(reader.read(0), 0.0)
        wrong = LITTLE
        with self.assertRaises(ByteOrderMismatch):
            NumericReader(path, source_order=wrong)

    def test_metadata_shape_and_checksum_validation(self) -> None:
        path = self.path("meta.num")
        write_numeric(
            path,
            list(range(12)),
            "u32",
            byte_order=BIG,
            shape=(3, 4),
            metadata={"units": "m/s", "source": "sensor-7"},
        )
        with NumericReader(path) as reader:
            self.assertEqual(reader.shape, (3, 4))
            self.assertEqual(reader.metadata["units"], "m/s")
            self.assertEqual(reader.metadata["source"], "sensor-7")
            reader.validate_payload()
        with path.open("r+b") as stream:
            stream.seek(-1, os.SEEK_END)
            final = stream.read(1)
            stream.seek(-1, os.SEEK_END)
            stream.write(bytes([final[0] ^ 0xFF]))
        with NumericReader(path) as reader:
            with self.assertRaises(PayloadChecksumError):
                reader.validate_payload()

    def test_empty_file_and_bad_shape(self) -> None:
        path = self.path("empty.num")
        write_numeric(path, b"", "f32", byte_order=BIG)
        with NumericReader(path) as reader:
            self.assertEqual(len(reader), 0)
            self.assertEqual(len(reader.read_slice()), 0)
            self.assertEqual(bytes(reader.read_raw()), b"")
            reader.validate_payload()
        with self.assertRaises(ValueError):
            write_numeric(path, list(range(5)), "i16", shape=(2, 2))

    def test_metadata_cache_limit_is_enforced(self) -> None:
        path = self.path("cache.num")
        write_numeric(path, [1, 2], "i32", metadata={"padding": "x" * 4096})
        with self.assertRaises(MetadataTooLargeError):
            NumericReader(path, cache_limit=1024)
        with NumericReader(path, cache_limit=64 * 1024 * 1024) as reader:
            self.assertLess(reader.cache_bytes, 64 * 1024 * 1024)

    def test_bad_magic_is_rejected(self) -> None:
        path = self.path("magic.num")
        write_numeric(path, [1, 2], "i32")
        with path.open("r+b") as stream:
            stream.write(b"NOTNUMF\0")
        with self.assertRaises(InvalidFormatError):
            NumericReader(path)

    def test_open_time_is_below_three_seconds_for_large_file(self) -> None:
        path = self.path("large.num")
        payload = self.rng.randbytes(8 * 1024 * 1024)
        write_numeric(path, payload, "f64", byte_order=BIG)
        started = time.perf_counter()
        with NumericReader(path) as reader:
            elapsed = time.perf_counter() - started
            self.assertGreater(reader.count, 1_000_000)
            self.assertLess(elapsed, 3.0)
            self.assertLess(reader.load_seconds, 3.0)


if __name__ == "__main__":
    unittest.main()
