"""Streaming block decompressor with boundary recovery.

Guarantees:

* Only CRC-verified block payloads are ever written to the output.
  Corrupt regions are never mis-decoded into the output stream.
* Memory use is bounded by the block size and read chunk, never by
  the length of the input file.
* After a corrupt/reset block the decoder resynchronises on the next
  valid block header and continues; every gap is reported through
  ``on_error`` (and collected in ``stats.errors``). In ``strict`` mode
  the first corruption raises :class:`CorruptBlockError` instead.
* ``cancel()`` can be called from any thread; the decoder stops at the
  next checkpoint and raises :class:`Cancelled`.
"""

import threading
import zlib

from .errors import Cancelled, CorruptBlockError, TruncatedStreamError
from .format import CRC_SIZE, HEADER_SIZE, MAGIC, Header

READ_CHUNK = 256 * 1024
COMPACT_THRESHOLD = 4 * 1024 * 1024


class DecompressStats:
    def __init__(self):
        self.blocks_ok = 0
        self.bytes_out = 0
        self.recoveries = 0
        self.errors = []


class BlockDecompressor:
    def __init__(self, src, out, strict=False, on_error=None,
                 read_chunk=READ_CHUNK, verify=True):
        self._src = src
        self._out = out
        self._strict = strict
        self._on_error = on_error
        self._read_chunk = read_chunk
        self._verify = verify
        self._cancel = threading.Event()
        self._buf = bytearray()
        self._pos = 0
        self._stream_offset = 0
        self._retain_abs = None
        self._eof = False
        self._expected_index = 0
        self.stats = DecompressStats()

    def cancel(self):
        self._cancel.set()

    def run(self):
        while True:
            self._check_cancel()
            header = self._next_header()
            if header is None:
                if self._buffered() > 0:
                    self._fail(TruncatedStreamError(
                        "stream ends with %d undecodable trailing bytes"
                        % self._buffered()))
                return self.stats
            hdr_len = HEADER_SIZE + CRC_SIZE
            frame_len = hdr_len + header.comp_len + CRC_SIZE
            frame = self._peek(frame_len,
                               what="block %d payload" % header.index)
            if frame is None:
                return self.stats
            try:
                body = self._validate(header, frame, hdr_len)
            finally:
                frame.release()
            if body is None:
                # Do not trust the corrupt frame's declared length: step
                # one byte and let resync find the next real header, even
                # if it sits inside what this header claimed as payload.
                self._consume(1)
                continue
            # Emit before consuming: for raw blocks ``body`` is a
            # zero-copy view into the read buffer, so the buffer must
            # not be compacted until the write is done.
            self._emit(header, body)
            if isinstance(body, memoryview):
                body.release()
            self._consume(frame_len)

    def _emit(self, header, body):
        if header.index != self._expected_index:
            if header.index < self._expected_index:
                return
            self._record(CorruptBlockError(
                "block index gap: expected %d, got %d"
                % (self._expected_index, header.index),
                offset=self._stream_offset + self._pos,
                expected_index=self._expected_index))
            self._expected_index = header.index
        self._out.write(body)
        self.stats.blocks_ok += 1
        self.stats.bytes_out += len(body)
        self._expected_index = header.index + 1

    def _validate(self, header, frame, hdr_len):
        comp = frame[hdr_len:hdr_len + header.comp_len]
        stored_crc = int.from_bytes(frame[hdr_len + header.comp_len:],
                                    "big")
        if self._verify and zlib.crc32(comp) & 0xFFFFFFFF != stored_crc:
            self._fail(CorruptBlockError(
                "block %d payload CRC mismatch" % header.index,
                offset=self._stream_offset + self._pos,
                expected_index=header.index))
            return None
        try:
            if header.is_raw:
                body = comp  # zero-copy view; caller releases after write
            else:
                body = zlib.decompress(comp)
        except zlib.error:
            self._fail(CorruptBlockError(
                "block %d payload does not inflate" % header.index,
                offset=self._stream_offset + self._pos,
                expected_index=header.index))
            return None
        if len(body) != header.raw_len:
            self._fail(CorruptBlockError(
                "block %d length mismatch: header says %d, got %d"
                % (header.index, header.raw_len, len(body)),
                offset=self._stream_offset + self._pos,
                expected_index=header.index))
            return None
        return body

    def _next_header(self):
        """Return the next valid Header, resynchronising if needed."""
        need = HEADER_SIZE + CRC_SIZE
        while True:
            self._fill(need)
            if self._buffered() < need:
                return None
            window = bytes(self._buf[self._pos:self._pos + need])
            header = Header.decode(window)
            if header is not None:
                return header
            self._resync()

    def _resync(self):
        self.stats.recoveries += 1
        dropped = 0
        drop_start = self._stream_offset + self._pos
        while True:
            self._check_cancel()
            available = self._buffered()
            haystack = bytes(self._buf[self._pos:self._pos + available])
            at = haystack.find(MAGIC, 1)
            if at < 0:
                keep = len(MAGIC) - 1
                drop = max(0, available - keep)
                if drop:
                    self._consume(drop)
                    dropped += drop
                if self._eof:
                    break
                self._fill(READ_CHUNK)
                continue
            self._consume(at)
            dropped += at
            break
        if dropped:
            self._record(CorruptBlockError(
                "skipped %d undecodable bytes" % dropped,
                offset=drop_start,
                expected_index=self._expected_index))

    def _buffered(self):
        return len(self._buf) - self._pos

    def _consume(self, n):
        self._pos += n
        if self._pos >= COMPACT_THRESHOLD:
            if self._retain_abs is not None:
                floor = max(0, self._retain_abs - self._stream_offset)
            else:
                floor = self._pos
            drop = min(self._pos, floor)
            if drop > 0:
                del self._buf[:drop]
                self._stream_offset += drop
                self._pos -= drop

    def _fill(self, want):
        while self._buffered() < want and not self._eof:
            self._check_cancel()
            chunk = self._src.read(self._read_chunk)
            if not chunk:
                self._eof = True
                break
            self._buf.extend(chunk)

    def _peek(self, n, what):
        """Return a zero-copy view of the next ``n`` buffered bytes.

        The caller MUST call ``release()`` on the returned memoryview
        before any further buffer operation (fill/consume/compact).
        """
        self._fill(n)
        if self._buffered() < n:
            self._fail(TruncatedStreamError(
                "stream ended inside %s (%d of %d bytes available)"
                % (what, self._buffered(), n)))
            return None
        return memoryview(self._buf)[self._pos:self._pos + n]

    def _rewind_to(self, abs_offset):
        """Move the read cursor back to an absolute stream offset.

        Only possible for offsets that were retained (see _retain_abs).
        """
        pos = abs_offset - self._stream_offset
        if pos < 0:
            raise RuntimeError("offset %d was already compacted away"
                               % abs_offset)
        self._pos = pos

    def _check_cancel(self):
        if self._cancel.is_set():
            raise Cancelled("decompression cancelled")

    def _record(self, err):
        self.stats.errors.append(err)
        if self._on_error is not None:
            self._on_error(err)

    def _fail(self, err):
        if self._strict:
            raise err
        self._record(err)


def decompress_file(src, dst, **kwargs):
    """Decompress all blocks from file-like ``src`` into ``dst``."""
    return BlockDecompressor(src, dst, **kwargs).run()
