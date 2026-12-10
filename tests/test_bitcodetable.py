"""Contract tests for diagnostic table loading and frame decoding."""

from __future__ import annotations

import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from bitcodetable import (
    BitstreamError,
    CodeTable,
    CodeTableError,
    DiagnosticCode,
    build_header,
    crc32,
    decode_frame,
    decode_payload,
    encode_frame,
    encode_symbols,
    inspect_code_table,
    iter_decode_payload,
    parse_header,
)


def table_error(entries):
    with unittest.TestCase().assertRaises(CodeTableError) as caught:
        CodeTable(entries)
    return caught.exception


FULL_TABLE = [("A", "00"), ("B", "01"), ("C", "10"), ("D", "11")]


class TableDiagnosticTests(unittest.TestCase):
    def test_empty_table(self):
        for entries in ([], (), {}):
            with self.assertRaises(CodeTableError) as caught:
                CodeTable(entries)
            error = caught.exception
            self.assertEqual(error.code, DiagnosticCode.EMPTY_TABLE)
            self.assertEqual(error.stop.entry, 0)
            self.assertIsNone(error.conflict)

    def test_table_report_does_not_raise(self):
        report = inspect_code_table([("A", "0")])
        self.assertFalse(report.ok)
        self.assertEqual(report.code, "INCOMPLETE_CODE_TABLE")
        self.assertEqual(report.stop.path, "1")
        self.assertEqual(report.conflict.path, "1")

    def test_root_gap(self):
        error = table_error([("A", "0")])
        self.assertEqual(error.code, "INCOMPLETE_CODE_TABLE")
        self.assertEqual(error.stop.path, "1")
        self.assertEqual(error.entry_index, 1)
        self.assertEqual(error.conflict.path, "1")

    def test_nested_gap(self):
        error = table_error([("A", "00"), ("B", "01"), ("C", "10")])
        self.assertEqual(error.code, "INCOMPLETE_CODE_TABLE")
        self.assertEqual(error.stop.path, "11")
        self.assertEqual(error.conflict.path, "11")

    def test_exact_conflict(self):
        error = table_error([("A", "00"), ("B", "01"), ("C", "00")])
        self.assertEqual(error.code, "CODEWORD_CONFLICT")
        self.assertEqual(error.stop.entry, 2)
        self.assertEqual(error.conflict.entry, 0)
        self.assertEqual(error.conflict.path, "00")
        self.assertEqual(error.conflict_index, 0)

    def test_short_prefix_first(self):
        error = table_error([("A", "0"), ("B", "10"), ("C", "1")])
        self.assertEqual(error.code, "CODEWORD_CONFLICT")
        self.assertEqual(error.stop.entry, 2)
        self.assertEqual(error.conflict.entry, 1)
        self.assertEqual(error.conflict.path, "10")
        self.assertEqual(error.details["common_path"], "1")

    def test_long_prefix_first(self):
        error = table_error([("A", "10"), ("B", "0"), ("C", "1")])
        self.assertEqual(error.code, "CODEWORD_CONFLICT")
        self.assertEqual(error.stop.entry, 2)
        self.assertEqual(error.conflict.entry, 0)
        self.assertEqual(error.conflict.path, "10")

    def test_invalid_syntax(self):
        error = table_error([("A", "00"), ("B", "0x")])
        self.assertEqual(error.code, "INVALID_CODEWORD_SYNTAX")
        self.assertEqual(error.stop.entry, 1)
        self.assertIsNone(error.conflict)

    def test_duplicate_symbol(self):
        error = table_error([("A", "00"), ("B", "01"), ("A", "10")])
        self.assertEqual(error.code, "DUPLICATE_SYMBOL")
        self.assertEqual(error.stop.entry, 2)
        self.assertEqual(error.conflict.entry, 0)
        self.assertEqual(error.conflict.path, "00")

    def test_codeword_inputs(self):
        table = CodeTable(
            [
                {"symbol": 0, "code": "0"},
                (1, (0b10, 2)),
                (2, "11"),
            ]
        )
        self.assertEqual(table.entries, ((0, "0"), (1, "10"), (2, "11")))

    def test_allow_incomplete_when_requested(self):
        table = CodeTable([("A", "0")], require_complete=False)
        self.assertEqual(len(table), 1)


class PayloadTests(unittest.TestCase):
    def test_variable_roundtrip(self):
        table = CodeTable([(0, "0"), (1, "10"), (2, "110"), (3, "111")])
        symbols = [index % 4 for index in range(1000)]
        payload = encode_symbols(table, symbols)
        decoded = decode_payload(table, payload, symbol_count=len(symbols))
        self.assertEqual(decoded, bytes(symbols))

    def test_string_symbols_roundtrip(self):
        table = CodeTable(FULL_TABLE)
        symbols = list("ABCD" * 101)
        frame = encode_frame(table, symbols)
        decoded = decode_frame(frame, table)
        self.assertEqual(decoded, symbols)

    def test_chunked_decoding_is_equivalent(self):
        table = CodeTable([(0, "0"), (1, "10"), (2, "110"), (3, "111")])
        symbols = [index % 4 for index in range(5000)]
        payload = encode_symbols(table, symbols)
        chunks = list(iter_decode_payload(table, payload, symbol_count=len(symbols), chunk_size=37))
        self.assertEqual(b"".join(chunks), bytes(symbols))

    def test_truncated_code_stop(self):
        table = CodeTable([(0, "0"), (1, "10"), (2, "110"), (3, "111")])
        symbols = [1] * 12
        payload = encode_symbols(table, symbols)
        with self.assertRaises(BitstreamError) as caught:
            decode_payload(table, payload[:-1], symbol_count=12)
        error = caught.exception
        self.assertEqual(error.code, DiagnosticCode.TRUNCATED_CODE)
        self.assertEqual(error.bit_offset, 16)
        self.assertEqual(error.details["codeword_start"], 16)

    def test_invalid_branch(self):
        table = CodeTable([(0, "0"), (1, "10")], require_complete=False)
        with self.assertRaises(BitstreamError) as caught:
            decode_payload(table, b"\xc0", symbol_count=1)
        self.assertEqual(caught.exception.code, DiagnosticCode.INVALID_BITSTREAM)


class FrameTests(unittest.TestCase):
    def setUp(self):
        self.table = CodeTable([(0, "0"), (1, "10"), (2, "11")])
        self.symbols = bytes([0, 1, 2, 1, 0, 2] * 50)
        self.frame = encode_frame(self.table, self.symbols)
        self.header = parse_header(self.frame)

    def test_roundtrip(self):
        self.assertEqual(decode_frame(self.frame, self.table), self.symbols)

    def test_header_fields(self):
        self.assertEqual(self.header.magic, b"BCT1")
        self.assertEqual(self.header.symbol_count, len(self.symbols))
        self.assertEqual(self.header.payload_offset, 20)
        self.assertTrue(self.header.has_payload_crc)
        self.assertEqual(
            self.header.header_crc,
            crc32(self.frame[:16]),
        )

    def test_bad_magic(self):
        damaged = b"X" + self.frame[1:]
        with self.assertRaises(BitstreamError) as caught:
            decode_frame(damaged, self.table)
        error = caught.exception
        self.assertEqual(error.code, "BAD_FRAME_MAGIC")
        self.assertEqual(error.bit_offset, 0)

    def test_header_crc(self):
        damaged = bytearray(self.frame)
        damaged[8] ^= 1
        with self.assertRaises(BitstreamError) as caught:
            decode_frame(bytes(damaged), self.table)
        error = caught.exception
        self.assertEqual(error.code, "FRAME_HEADER_CRC_MISMATCH")
        self.assertEqual(error.bit_offset, 16 * 8)
        self.assertEqual(error.details["header_crc_offset"], 16)

    def test_payload_crc(self):
        damaged = bytearray(self.frame)
        damaged[self.header.payload_offset] ^= 1
        with self.assertRaises(BitstreamError) as caught:
            decode_frame(bytes(damaged), self.table)
        error = caught.exception
        self.assertEqual(error.code, "PAYLOAD_CRC_MISMATCH")
        self.assertEqual(
            error.bit_offset,
            (self.header.payload_offset + self.header.payload_len) * 8,
        )

    def test_truncated_frame(self):
        with self.assertRaises(BitstreamError) as caught:
            decode_frame(self.frame[:-1], self.table)
        self.assertEqual(caught.exception.code, "TRUNCATED_FRAME")

    def test_header_parser_rejects_short_magic(self):
        with self.assertRaises(BitstreamError) as caught:
            parse_header(b"B")
        self.assertEqual(caught.exception.code, "BAD_FRAME_MAGIC")

    def test_manual_crc_headers(self):
        payload = encode_symbols(self.table, bytes([0, 1]))
        header = build_header(2, len(payload), flags=0)
        raw = header + payload
        self.assertEqual(decode_frame(raw, self.table, verify_crc=False), bytes([0, 1]))


class CliTests(unittest.TestCase):
    def test_inspect_and_roundtrip_cli(self):
        table_entries = [[0, "0"], [1, "10"], [2, "11"]]
        symbols = bytes([0, 1, 2, 1, 0])
        table = CodeTable(table_entries)
        temp_root = Path(__file__).resolve().parents[1] / ".tmp"
        temp_root.mkdir(exist_ok=True)
        with tempfile.TemporaryDirectory(dir=temp_root) as tmp:
            root = Path(tmp)
            (root / "table.json").write_text(json.dumps(table_entries), encoding="utf-8")
            (root / "input.bin").write_bytes(symbols)
            (root / "frame.bin").write_bytes(encode_frame(table, symbols))
            inspected = subprocess.run(
                [sys.executable, "-m", "bitcodetable", "inspect", str(root / "table.json")],
                cwd=Path(__file__).resolve().parents[1],
                text=True,
                capture_output=True,
                check=False,
            )
            self.assertEqual(inspected.returncode, 0, inspected.stderr)
            self.assertTrue(json.loads(inspected.stdout)["ok"])
            decoded = subprocess.run(
                [
                    sys.executable,
                    "-m",
                    "bitcodetable",
                    "decode",
                    str(root / "table.json"),
                    str(root / "frame.bin"),
                    str(root / "output.bin"),
                ],
                cwd=Path(__file__).resolve().parents[1],
                capture_output=True,
                check=False,
            )
            self.assertEqual(decoded.returncode, 0, decoded.stderr)
            self.assertEqual((root / "output.bin").read_bytes(), symbols)


if __name__ == "__main__":
    unittest.main()

