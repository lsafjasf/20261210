"""Tests for shared-dictionary integrity, metadata overhead and caching."""

import unittest

from columnar import DType, IsolationMode
from columnar.builder import build_table
from columnar.dict_ref import BOUNDARY_DESCRIPTOR, RAW_POINTER_DESCRIPTOR


COLUMNS = [
    (0, "country", DType.STRING, "geo"),
    (1, "city", DType.STRING, "geo"),
]

DICTIONARIES = {
    "geo": (DType.STRING, ("CN", "US", "SG", "Berlin", "Tokyo")),
}

ROW_GROUPS = [
    {0: [0, 1, 2], 1: [2, 0, 1]},
    {0: [1, 2, 0], 1: [0, 2, 1]},
]


class SharedDictionaryTests(unittest.TestCase):
    def test_dictionary_payload_is_stored_once_and_never_copied(self):
        table, registry = build_table(
            "t", IsolationMode.DICT_REF_ISOLATION, COLUMNS, DICTIONARIES, ROW_GROUPS
        )
        geo = registry.get("geo")
        for group in table._blocks.values():
            for block in group.values():
                self.assertIs(block.dict_ref.dictionary, geo)

    def test_fault_in_one_column_does_not_mutate_shared_dictionary(self):
        table, registry = build_table(
            "t", IsolationMode.DICT_REF_ISOLATION, COLUMNS, DICTIONARIES, ROW_GROUPS
        )
        before = registry.get("geo").values
        table._blocks[0][1].corrupt_cell(0, sentinel=127)
        table.query(["country", "city"])
        self.assertEqual(registry.get("geo").values, before)
        # The healthy column sharing the same dict still decodes every value.
        result = table.query(["country"])
        self.assertEqual(
            [row["country"] for row in result.rows],
            ["CN", "US", "SG", "US", "SG", "CN"],
        )

    def test_guarded_reference_carries_fixed_boundary_descriptor(self):
        table, registry = build_table(
            "t", IsolationMode.DICT_REF_ISOLATION, COLUMNS, DICTIONARIES, ROW_GROUPS
        )
        for group in table._blocks.values():
            for block in group.values():
                self.assertEqual(
                    block.dict_ref.descriptor_bytes(), BOUNDARY_DESCRIPTOR.size
                )

    def test_default_reference_uses_raw_pointer_descriptor(self):
        table, registry = build_table(
            "t", IsolationMode.DEFAULT, COLUMNS, DICTIONARIES, ROW_GROUPS
        )
        for group in table._blocks.values():
            for block in group.values():
                self.assertEqual(
                    block.dict_ref.descriptor_bytes(), RAW_POINTER_DESCRIPTOR.size
                )

    def test_cache_is_shared_across_columns_that_share_a_dictionary(self):
        table, registry = build_table(
            "t", IsolationMode.DICT_REF_ISOLATION, COLUMNS, DICTIONARIES, ROW_GROUPS
        )
        table.query(["country", "city"])
        # One dictionary shared by 4 blocks: the first lookup misses and every
        # subsequent shared lookup hits (11 hits out of 12 lookups).
        self.assertGreater(registry.cache.stats.hits, 0)
        self.assertEqual(registry.cache.stats.hit_rate, 11 / 12)


if __name__ == "__main__":
    unittest.main()
