"""Contract tests for dictionary-reference isolation mode."""

import unittest

from columnar import (
    DType,
    DictionaryReferenceError,
    IsolationMode,
    zero_value,
)
from columnar.builder import build_table


COLUMNS = [
    (0, "country", DType.STRING, "geo"),
    (1, "city", DType.STRING, "geo"),
    (2, "tier", DType.INT32, "lvl"),
]

DICTIONARIES = {
    "geo": (DType.STRING, ("CN", "US", "SG", "Berlin")),
    "lvl": (DType.INT32, (1, 2, 3)),
}

ROW_GROUPS = [
    {0: [0, 1, 2], 1: [2, 0, 1], 2: [0, 1, 2]},
    {0: [1, 2, 0], 1: [0, 2, 1], 2: [2, 1, 0]},
    {0: [2, 1, 0], 1: [1, 0, 2], 2: [0, 0, 1]},
]

PROJECTION = ["country", "city", "tier"]


def make_table(mode):
    return build_table("events", mode, COLUMNS, DICTIONARIES, ROW_GROUPS)


class HealthyTableTests(unittest.TestCase):
    def test_clean_table_reads_every_cell_in_both_modes(self):
        for mode in IsolationMode:
            with self.subTest(mode=mode):
                table, _registry = make_table(mode)
                result = table.query(PROJECTION)
                self.assertEqual(len(result.rows), 9)
                self.assertEqual(result.stats.cells_zeroed, 0)
                healthy = table.healthy_cell_count(PROJECTION)
                self.assertEqual(result.stats.healthy_read_rate(healthy), 1.0)

    def test_shared_dictionary_values_are_decoded_correctly(self):
        table, _registry = make_table(IsolationMode.DICT_REF_ISOLATION)
        result = table.query(PROJECTION)
        first = result.rows[0]
        self.assertEqual(first["country"], "CN")
        self.assertEqual(first["city"], "SG")
        self.assertEqual(first["tier"], 1)


class IsolationModeTests(unittest.TestCase):
    def test_corrupt_cell_emits_zero_only_in_its_own_column(self):
        table, _registry = make_table(IsolationMode.DICT_REF_ISOLATION)
        table._blocks[0][1].corrupt_cell(1, sentinel=99)

        result = table.query(PROJECTION)

        self.assertFalse(result.stats.aborted)
        # The faulty city cell becomes the STRING zero value ...
        self.assertEqual(result.rows[1]["city"], zero_value(DType.STRING))
        # ... while every other cell in the same row stays intact.
        self.assertEqual(result.rows[1]["country"], "US")
        self.assertEqual(result.rows[1]["tier"], 2)
        self.assertEqual(result.stats.cells_zeroed, 1)
        self.assertEqual(result.stats.tracker.faulty_columns, frozenset({1}))

    def test_healthy_columns_keep_100_percent_read_rate(self):
        table, _registry = make_table(IsolationMode.DICT_REF_ISOLATION)
        table._blocks[0][1].corrupt_cell(0, sentinel=42)
        table._blocks[1][1].mark_faulty("torn footer")

        result = table.query(PROJECTION)
        healthy = table.healthy_cell_count(PROJECTION)

        # 27 projected cells minus the 6 cells owned by the two faulty
        # city blocks (3 cells each) leaves 21 healthy cells.
        self.assertEqual(healthy, 21)
        self.assertEqual(result.stats.healthy_read_rate(healthy), 1.0)
        # Faulty block emits one zero per row; corrupt cell adds one zero.
        self.assertEqual(result.stats.cells_zeroed, 4)

    def test_block_fault_zeroes_whole_block_and_is_contained(self):
        table, _registry = make_table(IsolationMode.DICT_REF_ISOLATION)
        table._blocks[2][0].mark_faulty("checksum mismatch")

        result = table.query(PROJECTION)
        self.assertFalse(result.stats.aborted)
        for row in result.rows[6:9]:
            self.assertEqual(row["country"], "")
        for row in result.rows[0:6]:
            self.assertNotEqual(row["country"], "")

    def test_column_boundary_is_preserved_under_shared_dictionary(self):
        # Both string columns share "geo"; a bad index in city must never be
        # resolved using country's adjacent block data.
        table, _registry = make_table(IsolationMode.DICT_REF_ISOLATION)
        table._blocks[0][1].corrupt_cell(2, sentinel=99)

        result = table.query(PROJECTION)
        self.assertEqual(result.rows[2]["city"], "")
        self.assertEqual(result.rows[2]["country"], "SG")
        fault = result.stats.tracker.faults[0]
        self.assertEqual(fault.column_id, 1)
        self.assertEqual(fault.row_group_id, 0)


class DefaultModeTests(unittest.TestCase):
    def test_corrupt_reference_aborts_the_whole_scan(self):
        table, _registry = make_table(IsolationMode.DEFAULT)
        table._blocks[0][1].corrupt_cell(1, sentinel=99)

        result = table.query(PROJECTION)
        self.assertTrue(result.stats.aborted)
        self.assertIsInstance(result.stats.abort_reason, str)

    def test_direct_reference_error_type_is_dictionary_reference(self):
        table, _registry = make_table(IsolationMode.DEFAULT)
        table._blocks[0][0].corrupt_cell(0, sentinel=-7)
        with self.assertRaises(DictionaryReferenceError):
            block = table._blocks[0][0]
            block.materialize(None)


class PredicateTests(unittest.TestCase):
    def test_filter_on_healthy_column_still_returns_rows(self):
        from columnar import EqualityPredicate

        table, _registry = make_table(IsolationMode.DICT_REF_ISOLATION)
        table._blocks[0][1].corrupt_cell(1, sentinel=99)

        result = table.query(PROJECTION, EqualityPredicate("country", "CN"))
        countries = {row["country"] for row in result.rows}
        self.assertEqual(countries, {"CN"})
        self.assertFalse(result.stats.aborted)

    def test_filter_on_faulty_column_matches_nothing_safely(self):
        from columnar import EqualityPredicate

        table, _registry = make_table(IsolationMode.DICT_REF_ISOLATION)
        for group in table._blocks.values():
            group[1].mark_faulty()

        result = table.query(PROJECTION, EqualityPredicate("city", "CN"))
        self.assertEqual(result.rows, [])
        self.assertFalse(result.stats.aborted)


if __name__ == "__main__":
    unittest.main()
