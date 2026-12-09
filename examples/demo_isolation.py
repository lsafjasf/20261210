"""End-to-end demonstration of dictionary-reference isolation.

Two string columns (``country`` and ``city``) share one dictionary. A corrupt
dictionary index is injected into one city block. The script shows that:

* DEFAULT mode aborts the whole scan on the bad reference
* DICT_REF_ISOLATION mode zeroes only the faulty cell while every healthy
  column keeps returning data

Run::

    python3 -m examples.demo_isolation
"""

from __future__ import annotations

from columnar import DType, IsolationMode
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
]

PROJECTION = ["country", "city", "tier"]


def main() -> None:
    for mode in IsolationMode:
        table, _registry = build_table("events", mode, COLUMNS, DICTIONARIES, ROW_GROUPS)
        # Corrupt one cell: index 99 does not exist in the shared 4-entry dict.
        table._blocks[0][1].corrupt_cell(row=1, sentinel=99)

        result = table.query(PROJECTION)
        print(f"=== {mode.value} ===")
        if result.stats.aborted:
            print(f"scan aborted: {result.stats.abort_reason}")
            print("healthy columns never materialized")
        else:
            for row in result.rows:
                print(row)
            print(
                "cells zeroed:",
                result.stats.cells_zeroed,
                "| faults:",
                [fault.column_id for fault in result.stats.tracker.faults],
            )
        print()


if __name__ == "__main__":
    main()
