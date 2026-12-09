"""Archive reader with tail-index fast path and local-navigation recovery.

Two navigation modes are supported:

* ``tail``   - the tail index is present and internally consistent; entries
  are reached directly via the indexed frame offsets.
* ``local``  - directory local-navigation mode, used whenever the tail index
  is missing, truncated or corrupt.  The archive is rescanned sequentially,
  frame by frame, using each frame's embedded magic/header CRC/payload CRC.
  Bad regions are skipped by resynchronizing on the next valid magic, so a
  verifiable view of every healthy entry is still produced.

Both modes verify every entry independently, so an entry reported as healthy
is guaranteed to have an intact header and payload checksum.
"""

from __future__ import annotations

import os
import time
from dataclasses import dataclass, field
from typing import BinaryIO, Iterator, Optional, Union

from .budget import TempBudget, TempBudgetExceeded
from .format import (
    HEADER_SIZE,
    MAGIC,
    TAIL_MAGIC,
    TAIL_FOOTER_SIZE,
    TAIL_RECORD_SIZE,
    ArchiveFormatError,
    EntryFrame,
    TailIndex,
    crc32_bytes,
    decode_tail_record,
    encode_tail_record,
    parse_entry_header,
    parse_tail_footer,
)

MODE_TAIL = "tail"
MODE_LOCAL = "local"

# Error stages, stable strings used both in reports and by callers/tests.
STAGE_TAIL_INDEX = "tail_index"
STAGE_HEADER = "header"
STAGE_PAYLOAD = "payload"
STAGE_TRAILING_BYTES = "trailing_bytes"
STAGE_TEMP_BUDGET = "temp_budget"

_READ_CHUNK = 1024 * 1024


@dataclass(frozen=True)
class EntryView:
    """A verified healthy entry located inside the archive."""

    name: str
    offset: int
    total_frame_size: int
    name_len: int
    data_len: int
    sequence: int
    payload_crc32: int
    mode: str

    @property
    def payload_offset(self) -> int:
        return self.offset + HEADER_SIZE

    @property
    def name_end(self) -> int:
        return self.payload_offset + self.name_len

    @property
    def end_offset(self) -> int:
        return self.offset + self.total_frame_size


@dataclass(frozen=True)
class ErrorRecord:
    """A precisely localized defect found during a scan."""

    offset: int
    end_offset: int
    stage: str
    reason: str


@dataclass
class RecoveryReport:
    """Outcome of building a healthy-entry view."""

    mode: str
    archive_size: int
    healthy_entries: list[EntryView] = field(default_factory=list)
    errors: list[ErrorRecord] = field(default_factory=list)
    temp_bytes_peak: int = 0
    temp_budget_limit: int = 0
    elapsed_seconds: float = 0.0
    bytes_scanned: int = 0
    tail_index_rebuilt: bool = False

    @property
    def healthy_count(self) -> int:
        return len(self.healthy_entries)

    @property
    def error_count(self) -> int:
        return len(self.errors)

    def is_healthy(self) -> bool:
        return not self.errors

    def temp_fraction(self) -> float:
        if self.archive_size <= 0:
            return 0.0
        return self.temp_bytes_peak / self.archive_size

    def throughput_bps(self) -> float:
        if self.elapsed_seconds <= 0:
            return 0.0
        return self.bytes_scanned / self.elapsed_seconds


class ArchiveReader:
    """Random/streaming access reader over one archive file."""

    def __init__(
        self,
        target: Union[str, BinaryIO],
        temp_max_fraction: float = 0.10,
    ):
        if isinstance(target, (str, os.PathLike)):
            self._file = open(target, "rb")
            self._owns_file = True
            self._path = os.fspath(target)
        else:
            self._file = target
            self._owns_file = False
            self._path = getattr(target, "name", "<stream>")
        self._file.seek(0, os.SEEK_END)
        self.archive_size = self._file.tell()
        self.temp_max_fraction = temp_max_fraction
        self._report: Optional[RecoveryReport] = None

    def __enter__(self) -> "ArchiveReader":
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self.close()

    def close(self) -> None:
        if self._owns_file:
            self._file.close()

    # -- low level helpers -------------------------------------------------

    def _read_at(self, offset: int, length: int) -> bytes:
        self._file.seek(offset)
        data = self._file.read(length)
        if len(data) != length:
            raise ArchiveFormatError(
                f"short read at offset {offset}: wanted {length}, "
                f"got {len(data)}"
            )
        return data

    def _read_header_at(self, offset: int) -> bytes:
        return self._read_at(offset, HEADER_SIZE)

    def _verify_payload(self, frame: EntryFrame) -> tuple[str, bytes, bytes]:
        """Read and CRC the payload; return (name, name_bytes, data)."""

        name_bytes = self._read_at(frame.payload_offset, frame.name_len)
        data = self._read_at(frame.name_end, frame.data_len)
        crc = crc32_bytes(name_bytes)
        crc = crc32_bytes(data, crc)
        if crc != frame.payload_crc32:
            raise ArchiveFormatError(
                f"payload CRC mismatch at offset {frame.offset} "
                f"(stored {frame.payload_crc32:#010x}, computed {crc:#010x})"
            )
        return name_bytes.decode("utf-8"), name_bytes, data

    def read_entry(self, view: EntryView) -> tuple[str, bytes]:
        """Read and re-verify a previously discovered healthy entry."""

        header_bytes = self._read_header_at(view.offset)
        frame = parse_entry_header(header_bytes, view.offset, self.archive_size)
        name, _name_bytes, data = self._verify_payload(frame)
        return name, data

    def iter_entry_bytes(self, view: EntryView) -> Iterator[bytes]:
        """Stream an entry's data in bounded chunks with checksum verify."""

        header_bytes = self._read_header_at(view.offset)
        frame = parse_entry_header(header_bytes, view.offset, self.archive_size)
        crc = crc32_bytes(self._read_at(frame.payload_offset, frame.name_len))
        remaining = frame.data_len
        pos = frame.name_end
        while remaining:
            chunk_len = min(_READ_CHUNK, remaining)
            chunk = self._read_at(pos, chunk_len)
            crc = crc32_bytes(chunk, crc)
            remaining -= chunk_len
            pos += chunk_len
            yield chunk
        if crc != frame.payload_crc32:
            raise ArchiveFormatError(
                f"payload CRC mismatch at offset {frame.offset}"
            )
    # -- tail index fast path ---------------------------------------------

    def _parse_tail(self) -> tuple[TailIndex, bytes]:
        footer_block = self._read_at(
            self.archive_size - TAIL_FOOTER_SIZE, TAIL_FOOTER_SIZE
        )
        tail = parse_tail_footer(footer_block, self.archive_size)
        region = self._read_at(tail.index_offset, tail.index_size)
        region_crc = crc32_bytes(region)
        if region_crc != tail.index_crc32:
            raise ArchiveFormatError(
                f"tail index CRC mismatch "
                f"(stored {tail.index_crc32:#010x}, "
                f"computed {region_crc:#010x})"
            )
        return tail, region

    def _build_via_tail(
        self, budget: TempBudget
    ) -> tuple[list[EntryView], list[ErrorRecord]]:
        tail, region = self._parse_tail()
        entries: list[EntryView] = []
        errors: list[ErrorRecord] = []
        for i in range(tail.entry_count):
            frame_offset, total_size, sequence, payload_crc = decode_tail_record(
                region, i * TAIL_RECORD_SIZE
            )
            try:
                header = self._read_header_at(frame_offset)
                frame = parse_entry_header(
                    header, frame_offset, self.archive_size
                )
                if frame.total_frame_size != total_size:
                    raise ArchiveFormatError(
                        f"indexed frame size {total_size} != actual "
                        f"{frame.total_frame_size} at offset {frame_offset}"
                    )
                if frame.sequence != sequence:
                    raise ArchiveFormatError(
                        f"indexed sequence {sequence} != actual "
                        f"{frame.sequence} at offset {frame_offset}"
                    )
                name, _n, _d = self._verify_payload(frame)
            except ArchiveFormatError as exc:
                errors.append(
                    ErrorRecord(
                        frame_offset,
                        frame_offset + max(total_size, HEADER_SIZE),
                        STAGE_HEADER,
                        str(exc),
                    )
                )
                continue
            entries.append(
                EntryView(
                    name=name,
                    offset=frame.offset,
                    total_frame_size=frame.total_frame_size,
                    name_len=frame.name_len,
                    data_len=frame.data_len,
                    sequence=frame.sequence,
                    payload_crc32=frame.payload_crc32,
                    mode=MODE_TAIL,
                )
            )
        return entries, errors

    # -- local-navigation recovery ----------------------------------------

    def _detect_tail_region_limit(self, scan_limit: int) -> int:
        """Return the scan limit excluding any tail-index/footer region.

        A well-formed footer lets us skip the whole index region.  If the
        footer is itself torn/corrupt, any trailing bytes shorter than a
        footer are still excluded so they are reported once as a tail-index
        defect rather than mistaken for frame garbage.
        """

        if scan_limit < TAIL_FOOTER_SIZE:
            return scan_limit
        footer = self._read_at(
            scan_limit - TAIL_FOOTER_SIZE, TAIL_FOOTER_SIZE
        )
        if footer[0:4] != TAIL_MAGIC:
            return scan_limit
        try:
            tail = parse_tail_footer(footer, scan_limit)
            return tail.index_offset
        except ArchiveFormatError:
            return scan_limit


    def _resync(self, start: int, limit: int) -> tuple[Optional[int], bytes]:
        """Find the next offset with a valid magic + header CRC.

        Scans byte by byte but reads in bounded chunks, so peak memory stays
        independent of gap size.  Returns ``(None, b"")`` if no candidate
        survives header validation before ``limit``.
        """

        pos = start
        carry = b""
        while pos < limit:
            chunk_len = min(_READ_CHUNK, limit - pos)
            chunk = self._read_at(pos, chunk_len)
            window = carry + chunk
            window_base = pos - len(carry)
            idx = window.find(MAGIC)
            while idx != -1:
                candidate = window_base + idx
                if candidate + HEADER_SIZE > limit:
                    return None, b""
                try:
                    header = self._read_header_at(candidate)
                    parse_entry_header(
                        header,
                        candidate,
                        self.archive_size,
                        check_embedded_offset=False,
                    )
                except ArchiveFormatError:
                    idx = window.find(MAGIC, idx + 1)
                    continue
                return candidate, header
            carry = window[-(len(MAGIC) - 1) :]
            pos += chunk_len
        return None, b""

    def _build_via_local(
        self, budget: TempBudget, limit: Optional[int]
    ) -> tuple[list[EntryView], list[ErrorRecord], int]:
        requested = self.archive_size if limit is None else limit
        scan_limit = self._detect_tail_region_limit(requested)
        entries: list[EntryView] = []
        errors: list[ErrorRecord] = []
        offset = 0
        scanned = 0
        while offset < scan_limit:
            remaining = scan_limit - offset
            if remaining < HEADER_SIZE:
                frame_boundaries = {
                    view.end_offset for view in entries
                }
                stage = (
                    STAGE_TAIL_INDEX
                    if offset in frame_boundaries
                    and (scan_limit - offset) >= TAIL_RECORD_SIZE
                    else STAGE_TRAILING_BYTES
                )
                errors.append(
                    ErrorRecord(
                        offset,
                        scan_limit,
                        stage,
                        f"{remaining} trailing byte(s) cannot hold a frame",
                    )
                )
                scanned = scan_limit
                break
            header = self._read_at(offset, HEADER_SIZE)
            if header[0:4] != MAGIC:
                next_offset, next_header = self._resync(offset, scan_limit)
                if next_offset is None:
                    frame_boundaries = {
                        view.offset for view in entries
                    } | {view.end_offset for view in entries}
                    stage = (
                        STAGE_TAIL_INDEX
                        if offset in frame_boundaries
                        and (scan_limit - offset) >= TAIL_RECORD_SIZE
                        else STAGE_TRAILING_BYTES
                    )
                    errors.append(
                        ErrorRecord(
                            offset,
                            scan_limit,
                            stage,
                            f"unparseable region from offset {offset}; "
                            "no resync point found",
                        )
                    )
                    return entries, errors, requested
                errors.append(
                    ErrorRecord(
                        offset,
                        next_offset,
                        STAGE_TRAILING_BYTES,
                        f"skipping {next_offset - offset} non-frame bytes",
                    )
                )
                offset, header = next_offset, next_header
            try:
                frame = parse_entry_header(
                    header,
                    offset,
                    self.archive_size,
                    check_embedded_offset=False,
                )
            except ArchiveFormatError as exc:
                stage = (
                    STAGE_HEADER
                    if "truncated" not in str(exc)
                    else STAGE_TRAILING_BYTES
                )
                next_offset, next_header = self._resync(offset + 1, scan_limit)
                end = scan_limit if next_offset is None else next_offset
                errors.append(
                    ErrorRecord(offset, end, stage, str(exc))
                )
                if next_offset is None:
                    return entries, errors, requested
                offset, header = next_offset, next_header
                continue
            try:
                name, _n, _d = self._verify_payload(frame)
            except ArchiveFormatError as exc:
                errors.append(
                    ErrorRecord(
                        frame.payload_offset,
                        frame.end_offset,
                        STAGE_PAYLOAD,
                        str(exc),
                    )
                )
                offset = frame.end_offset
                scanned = offset
                continue
            entries.append(
                EntryView(
                    name=name,
                    offset=frame.offset,
                    total_frame_size=frame.total_frame_size,
                    name_len=frame.name_len,
                    data_len=frame.data_len,
                    sequence=frame.sequence,
                    payload_crc32=frame.payload_crc32,
                    mode=MODE_LOCAL,
                )
            )
            offset = frame.end_offset
            scanned = offset
        return entries, errors, requested
    # -- public API --------------------------------------------------------

    @property
    def report(self) -> Optional[RecoveryReport]:
        return self._report

    def build_view(
        self,
        force_local: bool = False,
        tail_limit: Optional[int] = None,
    ) -> RecoveryReport:
        """Build a verifiable healthy-entry view.

        The tail-index fast path is tried first; any tail defect falls back
        to directory local-navigation automatically.  ``force_local`` skips
        the tail entirely, and ``tail_limit`` bounds the scan region (used
        when the index area is known to have been truncated mid-archive).
        """

        started = time.perf_counter()
        budget = TempBudget.for_archive(self.archive_size, self.temp_max_fraction)
        entries: list[EntryView] = []
        errors: list[ErrorRecord] = []
        mode = MODE_LOCAL
        scanned = self.archive_size
        tail_present = (
            not force_local
            and self.archive_size >= TAIL_FOOTER_SIZE
            and self._read_at(
                self.archive_size - TAIL_FOOTER_SIZE, len(TAIL_MAGIC)
            )
            == TAIL_MAGIC
        )
        if tail_present:
            try:
                entries, errors = self._build_via_tail(budget)
                mode = MODE_TAIL
                scanned = self.archive_size
            except ArchiveFormatError as exc:
                tail_error = ErrorRecord(
                    max(0, self.archive_size - TAIL_FOOTER_SIZE),
                    self.archive_size,
                    STAGE_TAIL_INDEX,
                    str(exc),
                )
                entries, local_errors, scanned = self._build_via_local(
                    budget, tail_limit
                )
                errors = [tail_error, *local_errors]
        else:
            entries, local_errors, scanned = self._build_via_local(
                budget, tail_limit
            )
            errors = local_errors
        elapsed = time.perf_counter() - started
        self._report = RecoveryReport(
            mode=mode,
            archive_size=self.archive_size,
            healthy_entries=entries,
            errors=errors,
            temp_bytes_peak=budget.peak,
            temp_budget_limit=budget.limit,
            elapsed_seconds=elapsed,
            bytes_scanned=scanned,
        )
        return self._report

    def rebuild_tail_index(
        self,
        report: Optional[RecoveryReport] = None,
        out_path: Optional[str] = None,
    ) -> str:
        """Rebuild a tail-index sidecar from a local-navigation view.

        Every written record is reserved against the 10% temp budget first,
        so the sidecar can never exceed the allowed temporary space.  Returns
        the sidecar path (a default ``.tail.idx`` next to the archive when
        ``out_path`` is omitted).
        """

        report = report or self._report or self.build_view(force_local=True)
        if out_path is None:
            base = self._path if self._path != "<stream>" else "archive"
            out_path = base + ".tail.idx"
        budget = TempBudget.for_archive(self.archive_size, self.temp_max_fraction)
        region_crc = 0
        written = 0
        with open(out_path, "wb") as sidecar:
            for view in report.healthy_entries:
                record = encode_tail_record(
                    view.offset,
                    view.total_frame_size,
                    view.sequence,
                    view.payload_crc32,
                )
                try:
                    budget.reserve(len(record))
                except TempBudgetExceeded as exc:
                    sidecar.close()
                    os.unlink(out_path)
                    raise TempBudgetExceeded(
                        f"rebuild aborted at {written} entries: {exc}"
                    ) from exc
                region_crc = crc32_bytes(record, region_crc)
                sidecar.write(record)
                written += 1
            sidecar.flush()
            os.fsync(sidecar.fileno())
        report.temp_bytes_peak = max(report.temp_bytes_peak, budget.peak)
        report.tail_index_rebuilt = True
        return out_path

    def find(self, name: str) -> Optional[EntryView]:
        """Return the verified view for ``name`` from the latest report."""

        if self._report is None:
            self.build_view()
        assert self._report is not None
        for view in self._report.healthy_entries:
            if view.name == name:
                return view
        return None


def open_archive(
    path: str, temp_max_fraction: float = 0.10
) -> ArchiveReader:
    """Convenience factory mirroring the built-in ``open``."""

    return ArchiveReader(path, temp_max_fraction=temp_max_fraction)
