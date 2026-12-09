"""Exact localization and classification tests for the offset precheck."""

import json
import unittest

from stringtable import (
    DefectCode,
    StringTableBuilder,
    StringTableFormatError,
    decode_table,
    encode_table,
    precheck_offsets,
)
from stringtable.validate import spans_for_offsets


def keys(report):
    return sorted(report.location_keys())


class HealthyTableTests(unittest.TestCase):
    def test_well_formed_chain_passes(self):
        data = b"abcdefghij"
        offsets = [0, 1, 4, 6, 10]
        report = precheck_offsets(len(data), offsets)
        self.assertTrue(report.ok, report.summary())
        self.assertEqual(report.defect_count, 0)
        self.assertEqual(report.blocked_indices(), frozenset())
        self.assertEqual(
            spans_for_offsets(len(data), offsets),
            [(0, 1), (1, 4), (4, 6), (6, 10), (10, 10)],
        )

    def test_equal_offsets_are_empty_strings_and_legal(self):
        # Non-decreasing (equal) boundaries represent zero-length strings.
        report = precheck_offsets(8, [0, 3, 3, 5, 8])
        self.assertTrue(report.ok, report.summary())

    def test_empty_table_is_rejected_by_builder_but_scan_is_empty(self):
        report = precheck_offsets(0, [])
        self.assertTrue(report.ok)
        with self.assertRaises(StringTableFormatError):
            encode_table(b"", [])


class ReverseOrderTests(unittest.TestCase):
    def test_single_backward_offset_localized_at_reversing_entry(self):
        data_size = 40
        offsets = [0, 5, 12, 20, 30, 40]
        mutated = list(offsets)
        mutated[3] = mutated[2] - 1  # 11 < 12: reverse edge (2, 3)
        report = precheck_offsets(data_size, mutated)
        self.assertEqual(keys(report), [("reversed_offset", 3)])
        defect = report.defects[0]
        self.assertIs(defect.code, DefectCode.REVERSED_OFFSET)
        self.assertEqual(defect.index, 3)
        self.assertEqual(defect.edge, (2, 3))
        self.assertEqual(defect.prev_index, 2)
        self.assertEqual(defect.prev_offset, 12)
        self.assertEqual(defect.offset, 11)
        self.assertEqual(defect.affected, (2, 3))
        self.assertEqual(report.blocked_indices(), frozenset({2, 3}))
        self.assertIsNotNone(report.reason_for(2))
        self.assertIsNotNone(report.reason_for(3))
        self.assertIsNone(report.reason_for(4))

    def test_adjacent_swap_is_localized_at_the_smaller_moved_entry(self):
        offsets = [0, 10, 20, 30, 40]
        swapped = list(offsets)
        swapped[2], swapped[3] = swapped[3], swapped[2]  # [0,10,30,20,40]
        report = precheck_offsets(40, swapped)
        self.assertEqual(keys(report), [("reversed_offset", 3)])
        self.assertEqual(report.defects[0].edge, (2, 3))

    def test_multiple_reversals_each_located(self):
        report = precheck_offsets(100, [0, 50, 40, 30, 20, 10])
        self.assertEqual(
            keys(report),
            [
                ("reversed_offset", 2),
                ("reversed_offset", 3),
                ("reversed_offset", 4),
                ("reversed_offset", 5),
            ],
        )
        self.assertEqual(len(report.by_code(DefectCode.REVERSED_OFFSET)), 4)


class OutOfBoundsTests(unittest.TestCase):
    def test_offset_past_buffer_is_offset_oob(self):
        report = precheck_offsets(26, [0, 5, 9, 14, 76])
        self.assertEqual(
            keys(report),
            [("offset_out_of_bounds", 4), ("range_out_of_bounds", 3)],
        )
        offset_defect = report.by_code(DefectCode.OFFSET_OUT_OF_BOUNDS)[0]
        self.assertEqual(offset_defect.index, 4)
        self.assertEqual(offset_defect.offset, 76)
        self.assertEqual(offset_defect.buffer_size, 26)
        range_defect = report.by_code(DefectCode.RANGE_OUT_OF_BOUNDS)[0]
        self.assertEqual(range_defect.index, 3)
        self.assertEqual(range_defect.end, 76)

    def test_negative_offset_is_oob(self):
        report = precheck_offsets(10, [0, -1, 5])
        # A negative entry is both outside the buffer and a backward step.
        self.assertEqual(
            keys(report),
            [("offset_out_of_bounds", 1), ("reversed_offset", 1)],
        )
        self.assertEqual(report.defects[0].offset, -1)

    def test_truncated_payload_flags_first_crossing_range_and_suffix_offsets(self):
        # Full table packs five strings of known lengths into 26 bytes.
        full_offsets = [0, 5, 9, 14, 19]
        cut = 12  # inside string 2 ("gam" of gamma [9,14))
        report = precheck_offsets(cut, full_offsets)
        self.assertEqual(
            sorted(report.location_keys()),
            [
                ("offset_out_of_bounds", 3),
                ("offset_out_of_bounds", 4),
                ("range_out_of_bounds", 2),
                ("range_out_of_bounds", 3),
            ],
        )
        # The root localization of the truncation is the first crossing range.
        self.assertEqual(report.by_code(DefectCode.RANGE_OUT_OF_BOUNDS)[0].index, 2)
        self.assertEqual(report.blocked_indices(), frozenset({2, 3, 4}))

    def test_offset_exactly_at_buffer_end_is_legal(self):
        report = precheck_offsets(10, [0, 10])
        self.assertTrue(report.ok, report.summary())


class DefectSerializationTests(unittest.TestCase):
    def test_defect_and_report_are_json_serializable(self):
        report = precheck_offsets(20, [0, 8, 30])
        payload = {
            "ok": report.ok,
            "defects": [d.to_dict() for d in report.defects],
        }
        text = json.dumps(payload, ensure_ascii=False)
        restored = json.loads(text)
        self.assertFalse(restored["ok"])
        self.assertEqual(restored["defects"][0]["code"], "offset_out_of_bounds")


class ContainerFormatTests(unittest.TestCase):
    def test_u32_and_u64_round_trip(self):
        strings = ["a", "bb", "ccc", "中文", ""]
        builder = StringTableBuilder()
        builder.add_many(strings)
        data, offsets = builder.build()
        for width in (4, 8):
            blob = builder.to_bytes(width=width)
            loaded = decode_table(blob)
            self.assertEqual(loaded.offset_width, width)
            self.assertEqual(loaded.count, len(strings))
            self.assertEqual(loaded.data, data)
            self.assertEqual(list(loaded.offsets), list(offsets))

    def test_bad_magic_rejected(self):
        blob = encode_table(b"abc", [0, 1, 3], width=4)
        with self.assertRaises(StringTableFormatError):
            decode_table(b"XXXX" + blob[4:])

    def test_truncated_header_rejected(self):
        with self.assertRaises(StringTableFormatError):
            decode_table(b"STB")

    def test_truncated_payload_rejected(self):
        blob = encode_table(b"hello", [0, 2, 5], width=4)
        with self.assertRaises(StringTableFormatError):
            decode_table(blob[:-2])

    def test_bad_width_rejected(self):
        blob = bytearray(encode_table(b"abc", [0, 1, 3], width=4))
        # Header layout <4sHHQIB7s>: offset_width (B) sits at byte 20.
        self.assertEqual(blob[20], 4)
        blob[20] = 7
        with self.assertRaises(StringTableFormatError):
            decode_table(bytes(blob))


if __name__ == "__main__":
    unittest.main()
