"""Concurrent decompression.

Two levels of concurrency are provided:

* :func:`decompress_many` decompresses several streams in parallel,
  one :class:`BlockDecompressor` per worker thread. Each stream gets
  its own independent decompressor, so a reset or cancellation on one
  stream never shifts another stream's block boundaries.
* :func:`decompress_blocks_parallel` decompresses the blocks of a
  single stream with a worker pool while writing output strictly in
  block order. In-flight work is bounded so memory stays constant
  with respect to file length.
"""

import threading
from concurrent.futures import ThreadPoolExecutor

from .decompressor import BlockDecompressor


def decompress_many(jobs, workers=4, **decompressor_kwargs):
    """Decompress many (src, dst) pairs concurrently.

    ``jobs`` is a list of ``(src, dst)`` file-like pairs. Returns a
    list of DecompressStats in submission order. A failure in one job
    does not affect the others; the first exception is re-raised after
    all jobs finish.
    """
    results = [None] * len(jobs)
    errors = {}

    def work(i, src, dst):
        dec = BlockDecompressor(src, dst, **decompressor_kwargs)
        try:
            results[i] = dec.run()
        except Exception as exc:  # noqa: BLE001 - collected, re-raised
            errors[i] = exc

    with ThreadPoolExecutor(max_workers=workers) as pool:
        for i, (src, dst) in enumerate(jobs):
            pool.submit(work, i, src, dst)

    if errors:
        first = sorted(errors)[0]
        raise errors[first]
    return results


def decompress_blocks_parallel(src, out, workers=4, max_in_flight=None,
                               **decompressor_kwargs):
    """Decompress one stream using a block-level worker pool.

    The main thread parses and validates block framing sequentially,
    hands payload inflation to the pool, and writes results in original
    block order. At most ``max_in_flight`` blocks are buffered, so peak
    memory is roughly ``max_in_flight * block_size`` regardless of file
    length.
    """
    if max_in_flight is None:
        max_in_flight = workers * 2
    dec = _OrderedBlockReader(src, out, **decompressor_kwargs)
    return dec.run_pooled(workers=workers, max_in_flight=max_in_flight)


class _OrderedBlockReader(BlockDecompressor):
    """BlockDecompressor that inflates payloads in a worker pool.

    Framing, CRC verification, error recording and output writes all
    happen on the main thread in block order; only the CPU-heavy
    inflation is delegated. On a validation failure the reader rewinds
    into the retained window and resynchronises exactly like the
    sequential decoder, discarding speculative in-flight work.
    """

    def run_pooled(self, workers=4, max_in_flight=8):
        from collections import deque
        import zlib

        from .format import CRC_SIZE, HEADER_SIZE

        hdr_len = HEADER_SIZE + CRC_SIZE

        def inflate(header, payload, stored_crc):
            if self._verify and \
                    zlib.crc32(payload) & 0xFFFFFFFF != stored_crc:
                return None
            if header.is_raw:
                return payload
            return zlib.decompress(payload)  # may raise zlib.error

        in_flight = deque()

        def update_retain():
            self._retain_abs = in_flight[0][0] if in_flight else None

        def reap_one():
            start, frame_len, header, stored_crc, fut = in_flight.popleft()
            update_retain()
            try:
                body = fut.result()
            except zlib.error:
                body = None
            if body is not None and len(body) != header.raw_len:
                body = None
            if body is None:
                self._fail_bad_frame(start, header)
                for _, _, _, _, stale in in_flight:
                    stale.exception()  # retrieve to avoid warnings
                in_flight.clear()
                update_retain()
                self._rewind_to(start + 1)
                return
            self._emit(header, body)

        with ThreadPoolExecutor(max_workers=workers) as pool:
            while True:
                self._check_cancel()
                header = self._next_header()
                if header is None:
                    break
                start = self._stream_offset + self._pos
                frame_len = hdr_len + header.comp_len + CRC_SIZE
                frame = self._peek(frame_len,
                                   what="block %d payload" % header.index)
                if frame is None:
                    break
                try:
                    # Copy out: the payload crosses to a worker thread
                    # while the main thread keeps mutating the buffer.
                    payload = bytes(frame[hdr_len:hdr_len + header.comp_len])
                    stored_crc = int.from_bytes(frame[frame_len - CRC_SIZE:],
                                                "big")
                finally:
                    frame.release()
                in_flight.append((start, frame_len, header, stored_crc,
                                  pool.submit(inflate, header, payload,
                                              stored_crc)))
                self._consume(frame_len)  # optimistic; rewound on failure
                update_retain()
                if len(in_flight) >= max_in_flight:
                    reap_one()
            while in_flight:
                reap_one()
        return self.stats

    def _fail_bad_frame(self, start, header):
        from .errors import CorruptBlockError
        self._fail(CorruptBlockError(
            "block %d payload failed validation" % header.index,
            offset=start, expected_index=header.index))
