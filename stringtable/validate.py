"""Offset-relationship precheck for string tables.

Layout contract (the classic offset-only string table)::

    payload : bytes of length ``data_size``
    offsets : o[0], o[1], ..., o[N-1]  (start offset of each string)

String ``i`` occupies the contiguous byte range
``[o[i], end_i)`` where ``end_i = o[i+1]`` for ``i < N-1`` and
``end_{N-1} = data_size``.  A healthy table therefore satisfies, for every
entry:

* ``0 <= o[i] <= data_size``                      (offset inside payload)
* ``o[i] >= o[i-1]`` for ``i >= 1``               (no internal reversal)
* every derived range stays within the payload    (no out-of-bounds range)

The scan is a single O(N) forward pass and allocates defect records only
when a violation is found, so the healthy-table fast path is a tight loop.
"""

from __future__ import annotations

from collections.abc import Sequence

from .errors import DefectCode, OffsetDefect, PrecheckReport


def _as_int(value: object) -> int:
    return value if isinstance(value, int) and not isinstance(value, bool) else int(value)


def precheck_offsets(data_size: int, offsets: Sequence[object]) -> PrecheckReport:
    """Validate all offset relationships before any random access.

    Returns a :class:`PrecheckReport` containing every located defect.  The
    function never touches the payload bytes and never raises on a corrupt
    table; structural container problems are handled by the format loader.
    """

    size = _as_int(data_size)
    if size < 0:
        raise ValueError(f"data_size must be non-negative, got {data_size!r}")

    count = len(offsets)
    report = PrecheckReport(count=count, data_size=size)
    defects = report.defects

    previous: int | None = None
    for index, raw_offset in enumerate(offsets):
        offset = _as_int(raw_offset)

        # (1) The offset itself must point inside the payload region.
        if offset < 0 or offset > size:
            defects.append(
                OffsetDefect(
                    code=DefectCode.OFFSET_OUT_OF_BOUNDS,
                    index=index,
                    message=(
                        f"偏移越界：offset[{index}]={offset} 不在载荷区间 "
                        f"[0, {size}] 内"
                    ),
                    offset=offset,
                    buffer_size=size,
                    affected=(index,),
                )
            )

        if previous is not None:
            # (2) Internal reverse order: the chain must be non-decreasing.
            if offset < previous:
                defects.append(
                    OffsetDefect(
                        code=DefectCode.REVERSED_OFFSET,
                        index=index,
                        message=(
                            f"偏移倒序：offset[{index}]={offset} < "
                            f"offset[{index - 1}]={previous}，偏移表内部顺序反转"
                        ),
                        offset=offset,
                        prev_index=index - 1,
                        prev_offset=previous,
                        edge=(index - 1, index),
                        affected=(index - 1, index),
                    )
                )

            # (3) The range of string ``index - 1`` ends at this offset.
            #     If that boundary runs past the payload, the previous
            #     string's declared range is out of bounds.  An inverted
            #     range (boundary smaller than the previous start) is the
            #     same reversed edge reported above.
            if offset > size:
                prev_start = _as_int(offsets[index - 1])
                defects.append(
                    OffsetDefect(
                        code=DefectCode.RANGE_OUT_OF_BOUNDS,
                        index=index - 1,
                        message=(
                            f"越界范围：字符串[{index - 1}] 的范围 "
                            f"[{prev_start}, {offset}) 越过载荷末尾 {size}"
                        ),
                        offset=prev_start,
                        end=offset,
                        buffer_size=size,
                        affected=(index - 1,),
                    )
                )

        previous = offset

    # The final string ends at the payload size.  If its own start lies past
    # the end, that is already covered by OFFSET_OUT_OF_BOUNDS; the guarded
    # read layer rejects the inverted range regardless.
    return report


def spans_for_offsets(
    data_size: int, offsets: Sequence[object]
) -> list[tuple[int, int]]:
    """Return the derived ``(start, end)`` span of every string."""

    size = _as_int(data_size)
    spans: list[tuple[int, int]] = []
    count = len(offsets)
    for index, raw in enumerate(offsets):
        start = _as_int(raw)
        end = _as_int(offsets[index + 1]) if index + 1 < count else size
        spans.append((start, end))
    return spans
