"""SLO-adjacent contract tests: metadata overhead and cache resilience."""

import unittest

from columnar import DType, IsolationMode
from columnar.builder import build_table
from columnar.dictionary import DictionaryCache
from columnar.dict_ref import SharedDictionaryRegistry


def _many_dict_columns(count: int):
    columns = []
    dictionaries = {}
    groups = [{cid: [0, 1, 0, 1] for cid in range(count)}]
    for cid in range(count):
        dict_id = f"dict_{cid}"
        columns.append((cid, f"col_{cid}", DType.INT32, dict_id))
        dictionaries[dict_id] = (DType.INT32, (10 + cid, 20 + cid))
    return columns, dictionaries, groups


class MetadataOverheadTests(unittest.TestCase):
    def test_isolation_descriptor_stays_under_10_percent(self):
        columns, dictionaries, groups = _many_dict_columns(20)
        default_table, _ = build_table(
            "d", IsolationMode.DEFAULT, columns, dictionaries, groups
        )
        isolated_table, _ = build_table(
            "i", IsolationMode.DICT_REF_ISOLATION, columns, dictionaries, groups
        )

        def metadata(table):
            return sum(
                block.descriptor_bytes()
                for group in table._blocks.values()
                for block in group.values()
            )

        overhead = (
            metadata(isolated_table) - metadata(default_table)
        ) / metadata(default_table)
        self.assertLessEqual(overhead, 0.10)


class CacheResilienceTests(unittest.TestCase):
    def test_hit_rate_delta_under_cache_pressure_within_5_points(self):
        columns, dictionaries, groups = _many_dict_columns(40)
        projection = [f"col_{cid}" for cid in range(40)]

        rates = {}
        for mode in (IsolationMode.DEFAULT, IsolationMode.DICT_REF_ISOLATION):
            registry = SharedDictionaryRegistry(cache=DictionaryCache(capacity=8))
            table, registry = build_table(
                "t", mode, columns, dictionaries, groups, registry=registry
            )
            table.query(projection)
            rates[mode] = registry.cache.stats.hit_rate

        delta = rates[IsolationMode.DEFAULT] - rates[IsolationMode.DICT_REF_ISOLATION]
        self.assertLessEqual(delta, 0.05)


if __name__ == "__main__":
    unittest.main()
