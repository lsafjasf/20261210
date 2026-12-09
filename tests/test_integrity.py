from __future__ import annotations

import io
import os
import tempfile
import unittest

from blockgate import (
    BinaryBlockReader,
    BinaryBlockWriter,
    BlockSizeError,
    FileHeaderError,
    FooterError,
    FrameError,
    IntegrityError,
    TrailingDataError,
    TruncatedError,
    read_consume,
    scan_consume,
    write_blocks,
)
from blockgate.format import BLOCK_HEADER_SIZE, FILE_HEADER_SIZE


def block_layout(payloads: list[bytes]) -> list[tuple[int, int]]:
    layouts: list[tuple[int, int]] = []
    cursor = FILE_HEADER_SIZE
    for payload in payloads:
        layouts.append((cursor, cursor + BLOCK_HEADER_SIZE))
        cursor += BLOCK_HEADER_SIZE + len(payload)
    return layouts


def flip_byte(path: str, offset: int) -> None:
    with open(path, "r+b") as source:
        source.seek(offset)
        original = source.read(1)
        source.seek(offset)
        source.write(bytes([original[0] ^ 0x01]))


def footer_offset(payloads: list[bytes]) -> int:
    return FILE_HEADER_SIZE + sum(
        BLOCK_HEADER_SIZE + len(payload) for payload in payloads
    )


class IntegrityGateTests(unittest.TestCase):
    def setUp(self) -> None:
        root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        self.tempdir = tempfile.TemporaryDirectory(dir=root)
        self.path = os.path.join(self.tempdir.name, "blocks.bin")

    def tearDown(self) -> None:
        self.tempdir.cleanup()

    def _write(self, payloads: list[bytes]) -> list[tuple[int, int]]:
        write_blocks(self.path, payloads)
        return block_layout(payloads)

    def test_read_and_scan_consume_identical_verified_blocks(self) -> None:
        payloads = [b"alpha", b"", b"x" * 257]
        layouts = self._write(payloads)
        read_seen: list[tuple[int, int, int, bytes]] = []
        scan_seen: list[tuple[int, int, int, bytes]] = []

        read_report = read_consume(
            self.path,
            lambda block: read_seen.append(
                (block.index, block.offset, block.payload_offset, block.payload)
            ),
        )
        scan_report = scan_consume(
            self.path,
            lambda block: scan_seen.append(
                (block.index, block.offset, block.payload_offset, block.payload)
            ),
        )

        self.assertTrue(read_report.complete)
        self.assertTrue(scan_report.complete)
        self.assertEqual(read_report.blocks_verified, len(payloads))
        self.assertEqual(scan_report.blocks_verified, len(payloads))
        self.assertEqual(read_seen, scan_seen)
        for index, payload in enumerate(payloads):
            block_offset, payload_offset = layouts[index]
            self.assertEqual(read_seen[index][0], index)
            self.assertEqual(read_seen[index][1], block_offset)
            self.assertEqual(read_seen[index][2], payload_offset)
            self.assertEqual(read_seen[index][3], payload)

    def test_corrupt_payload_never_reaches_business_handler(self) -> None:
        payloads = [f"record-{index:03d}".encode() for index in range(8)]
        layouts = self._write(payloads)
        bad_index = 5
        flip_byte(self.path, layouts[bad_index][1] + 2)

        read_indexes: list[int] = []
        read_report = read_consume(
            self.path,
            lambda block: read_indexes.append(block.index),
            continue_on_payload_error=True,
        )
        scan_indexes: list[int] = []
        scan_report = scan_consume(
            self.path,
            lambda block: scan_indexes.append(block.index),
            continue_on_error=True,
        )

        self.assertNotIn(bad_index, read_indexes)
        self.assertNotIn(bad_index, scan_indexes)
        self.assertEqual(read_report.blocks_verified, len(payloads) - 1)
        self.assertEqual(scan_report.blocks_verified, len(payloads) - 1)
        self.assertEqual(len(read_report.errors), 1)
        self.assertEqual(len(scan_report.errors), 1)

        expected_offset, expected_payload_offset = layouts[bad_index]
        for error in (read_report.errors[0], scan_report.errors[0]):
            self.assertIsInstance(error, IntegrityError)
            self.assertEqual(error.block_index, bad_index)
            self.assertEqual(error.offset, expected_offset)
            self.assertEqual(error.payload_offset, expected_payload_offset)

    def test_fail_closed_reader_raises_before_bad_block_handler(self) -> None:
        payloads = [b"safe-0", b"corrupt", b"safe-2"]
        layouts = self._write(payloads)
        flip_byte(self.path, layouts[1][1])
        seen: list[int] = []
        with self.assertRaises(IntegrityError) as caught:
            read_consume(self.path, lambda block: seen.append(block.index))
        self.assertEqual(seen, [0])
        self.assertEqual(caught.exception.block_index, 1)
        self.assertEqual(caught.exception.offset, layouts[1][0])

    def test_bad_block_header_stops_at_exact_frame_offset(self) -> None:
        payloads = [b"a", b"b", b"c"]
        layouts = self._write(payloads)
        flip_byte(self.path, layouts[1][0] + 8)
        seen: list[int] = []
        with self.assertRaises(FrameError) as caught:
            read_consume(self.path, lambda block: seen.append(block.index))
        self.assertEqual(seen, [0])
        self.assertEqual(caught.exception.block_index, 1)
        self.assertEqual(caught.exception.offset, layouts[1][0])

        seen.clear()
        with self.assertRaises(FrameError) as caught:
            scan_consume(
                self.path,
                lambda block: seen.append(block.index),
                continue_on_error=True,
            )
        self.assertEqual(seen, [0])
        self.assertEqual(caught.exception.block_index, 1)
        self.assertEqual(caught.exception.offset, layouts[1][0])

    def test_truncated_payload_reports_frame_and_payload_offsets(self) -> None:
        payloads = [b"one", b"two", b"three"]
        layouts = self._write(payloads)
        with open(self.path, "r+b") as source:
            source.truncate(layouts[1][1] + 1)

        with self.assertRaises(TruncatedError) as caught:
            read_consume(self.path, lambda block: None)
        error = caught.exception
        self.assertEqual(error.block_index, 1)
        self.assertEqual(error.offset, layouts[1][0])
        self.assertEqual(error.payload_offset, layouts[1][1])

    def test_every_corrupt_block_is_located_exactly_on_both_paths(self) -> None:
        payloads = [
            bytes([(index * 7 + shift) & 0xFF for shift in range(40)])
            for index in range(100)
        ]
        layouts = block_layout(payloads)
        wire = io.BytesIO()
        with BinaryBlockWriter(wire) as writer:
            for payload in payloads:
                writer.add(payload)
        pristine = wire.getvalue()

        for bad_index, (_, payload_offset) in enumerate(layouts):
            corrupted = bytearray(pristine)
            corrupted[payload_offset + 3] ^= 0x80
            with open(self.path, "wb") as target:
                target.write(corrupted)

            read_seen: list[int] = []
            read_report = read_consume(
                self.path,
                lambda block: read_seen.append(block.index),
                continue_on_payload_error=True,
            )
            scan_seen: list[int] = []
            scan_report = scan_consume(
                self.path,
                lambda block: scan_seen.append(block.index),
                continue_on_error=True,
            )

            self.assertNotIn(bad_index, read_seen)
            self.assertNotIn(bad_index, scan_seen)
            self.assertEqual(read_report.blocks_verified, len(payloads) - 1)
            self.assertEqual(scan_report.blocks_verified, len(payloads) - 1)
            for error in (read_report.errors[0], scan_report.errors[0]):
                self.assertEqual(error.block_index, bad_index)
                self.assertEqual(error.offset, layouts[bad_index][0])
                self.assertEqual(error.payload_offset, payload_offset)

    def test_reader_context_manager_and_file_object(self) -> None:
        payloads = [b"first", b"second"]
        self._write(payloads)
        with open(self.path, "rb") as source:
            with BinaryBlockReader(source) as reader:
                seen = [block.payload for block in reader]
        self.assertEqual(seen, payloads)

    def test_empty_block_file_is_valid(self) -> None:
        self._write([])
        read_seen: list[int] = []
        scan_seen: list[int] = []
        read_report = read_consume(self.path, lambda block: read_seen.append(block.index))
        scan_report = scan_consume(self.path, lambda block: scan_seen.append(block.index))
        self.assertEqual(read_seen, [])
        self.assertEqual(scan_seen, [])
        self.assertTrue(read_report.complete)
        self.assertTrue(scan_report.complete)

    def test_file_header_corruption_reports_offset_zero(self) -> None:
        self._write([b"payload"])
        flip_byte(self.path, 5)
        with self.assertRaises(FileHeaderError) as caught:
            read_consume(self.path, lambda block: None)
        self.assertEqual(caught.exception.offset, 0)
        with self.assertRaises(FileHeaderError) as caught:
            scan_consume(self.path, lambda block: None)
        self.assertEqual(caught.exception.offset, 0)

    def test_footer_corruption_and_trailing_data_are_rejected(self) -> None:
        payloads = [b"alpha", b"beta"]
        self._write(payloads)
        end = footer_offset(payloads)
        flip_byte(self.path, end + 5)
        for consumer in (read_consume, scan_consume):
            with self.assertRaises(FooterError) as caught:
                consumer(self.path, lambda block: None)
            self.assertEqual(caught.exception.offset, end)

        self._write(payloads)
        with open(self.path, "ab") as target:
            target.write(b"X")
        for consumer in (read_consume, scan_consume):
            with self.assertRaises(TrailingDataError) as caught:
                consumer(self.path, lambda block: None)
            self.assertEqual(caught.exception.offset, end + 24)

    def test_configured_block_size_limit_is_fail_closed(self) -> None:
        self._write([b"x" * 32, b"y" * 32])
        for consumer in (read_consume, scan_consume):
            with self.assertRaises(BlockSizeError) as caught:
                consumer(
                    self.path,
                    lambda block: None,
                    max_block_size=31,
                )
            self.assertEqual(caught.exception.block_index, 0)
            self.assertEqual(caught.exception.offset, FILE_HEADER_SIZE)
            self.assertEqual(
                caught.exception.payload_offset,
                FILE_HEADER_SIZE + BLOCK_HEADER_SIZE,
            )


if __name__ == "__main__":
    unittest.main()
