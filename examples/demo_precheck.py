"""End-to-end demonstration of the offset-relationship precheck mode.

Run with::

    python3 -m examples.demo_precheck

The demo builds a small bilingual string table, then feeds the precheck mode
three tables: a healthy one, one with an internal offset reversal, and one
with a truncated payload (out-of-bounds ranges).  It shows exact defect
localization, strict gating, quarantine reads of the legal entries, and the
instrumented buffer's zero out-of-bounds counter.
"""

from __future__ import annotations

import sys
import os

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from stringtable import (  # noqa: E402
    BaselineStringTable,
    PrecheckFailed,
    PrecheckedStringTable,
    StringTableBuilder,
    StringTableDefectError,
    precheck_offsets,
)


def build_demo_table():
    entries = [
        "apple",
        "banana",
        "cherry",
        "日期表：2026-12-10",
        "delta-偏移预检",
        "epsilon",
        "fig",
    ]
    builder = StringTableBuilder()
    builder.add_many(entries)
    data, offsets = builder.build()
    return entries, data, offsets


def section(title: str) -> None:
    print("\n" + "=" * 70)
    print(title)
    print("=" * 70)


def main() -> int:
    entries, data, offsets = build_demo_table()

    section("1. 健康字符串表：预检通过，随机读取与基线一致")
    report = precheck_offsets(len(data), offsets)
    print(report.summary())
    baseline = BaselineStringTable(data, offsets)
    reader = PrecheckedStringTable(data, offsets, report=report)
    rng_order = [3, 0, 5, 1, 6, 2, 4]
    for index in rng_order:
        assert baseline.get_str(index) == reader.get_str(index) == entries[index]
        print(f"  random read [{index}] -> {reader.get_str(index)!r}")
    print(f"  precheck verdict: ok={reader.precheck_ok}；健康表走与基线同构的快速读路径")

    section("2. 内部倒序：把 offset[4] 回退到 offset[3] 之前")
    reversed_offsets = list(offsets)
    reversed_offsets[4] = reversed_offsets[3] - 1
    reverse_report = precheck_offsets(len(data), reversed_offsets)
    print(reverse_report.summary())

    print("\n  strict 模式（预检失败即拒绝打开）:")
    try:
        PrecheckedStringTable(data, reversed_offsets, strict=True)
    except PrecheckFailed as exc:
        print(f"    -> 已拦截: {type(exc).__name__}，定位缺陷数={exc.report.defect_count}")

    print("\n  隔离模式（仅隔离受影响条目，合法条目照常读取）:")
    safe_reader = PrecheckedStringTable(data, reversed_offsets, report=reverse_report)
    for index in range(len(entries)):
        if safe_reader.is_readable(index):
            print(f"    [{index}] 合法 -> {safe_reader.get_str(index)!r}")
        else:
            try:
                safe_reader.get_bytes(index)
            except StringTableDefectError as defect_exc:
                d = defect_exc.defect
                print(f"    [{index}] 隔离 -> {d.code_value} @index={d.index}")
    print(f"  越界访问计数: {safe_reader.buffer.oob_attempts}")

    section("3. 越界范围：载荷被截断到第 4 条字符串中部")
    cut = offsets[4] + 6
    truncated = data[:cut]
    oob_report = precheck_offsets(len(truncated), offsets)
    print(oob_report.summary())

    truncated_reader = PrecheckedStringTable(truncated, offsets, report=oob_report)
    legal = [i for i in range(len(entries)) if truncated_reader.is_readable(i)]
    print(f"\n  可安全读取的合法下标: {legal}")
    for index in legal:
        print(f"    [{index}] -> {truncated_reader.get_str(index)!r}")
    blocked = sorted(truncated_reader.blocked_indices)
    print(f"  被定位并隔离的下标: {blocked}")
    print(f"  守卫层越界尝试计数: {truncated_reader.buffer.oob_attempts}")

    section("结论")
    print(
        "预检在随机访问前完成 O(N) 偏移关系扫描；倒序与越界均精确定位到条目，\n"
        "所有合法字符串读取正确，载荷层越界访问为 0。"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
