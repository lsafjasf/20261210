from __future__ import annotations

import os
import random
import tempfile
import unittest

from rlebudget import (
    BytesSink,
    ChecksumSink,
    CountingSink,
    FileSink,
    StreamBudget,
    decode_chunks,
    decode_file,
    encode_rle,
)
from rlebudget.streaming import RleStreamDecoder


class StreamingEquivalenceTests(unittest.TestCase):
    def test_fixed_and_random_chunk_boundaries(self) -> None:
        rng = random.Random(7788)
        raw_corpora = [
            b"",
            b"A",
            b"\x00" * 5000,
            bytes(rng.randrange(256) for _ in range(30000)),
            (b"stream-boundary-" * 3000)[:40000],
        ]
        budget = StreamBudget(128, 6)

        for raw in raw_corpora:
            terminator_length = rng.randrange(1, 7)
            wire = encode_rle(raw, terminator_length=terminator_length)
            for chunk_size in (1, 2, 3, 5, 16, 64, 4096, len(wire)):
                with self.subTest(size=chunk_size, raw_len=len(raw)):
                    sink = BytesSink()
                    stats = decode_chunks(
                        (wire[i : i + chunk_size] for i in range(0, len(wire), chunk_size)),
                        budget,
                        sink,
                        compressed_size=len(wire),
                    )
                    self.assertEqual(sink.value, raw)
                    self.assertEqual(stats.decoded_bytes, len(raw))

            chunks = []
            offset = 0
            while offset < len(wire):
                size = rng.randrange(1, 41)
                chunks.append(wire[offset : offset + size])
                offset += size
            sink = ChecksumSink()
            stats = decode_chunks(chunks, budget, sink, compressed_size=len(wire))
            self.assertEqual(sink.output_bytes, len(raw))
            self.assertEqual(stats.terminator_length, terminator_length)

    def test_byte_by_byte_decoder_matches_whole_stream(self) -> None:
        raw = bytes((i * 53) & 0xFF for i in range(20000))
        wire = encode_rle(raw)
        sink = BytesSink()
        decoder = RleStreamDecoder(StreamBudget(128, 1), sink, compressed_size=len(wire))
        for byte in wire:
            decoder.feed(bytes([byte]))
        stats = decoder.finish()
        self.assertEqual(sink.value, raw)
        self.assertEqual(stats.encoded_bytes, len(wire))
        self.assertEqual(stats.terminator_length, 1)

    def test_file_roundtrip_and_counting_probe(self) -> None:
        raw = b"file-stream-" * 20000
        wire = encode_rle(raw)
        with tempfile.TemporaryDirectory() as directory:
            source = os.path.join(directory, "sample.rle")
            target = os.path.join(directory, "decoded.bin")
            with open(source, "wb") as handle:
                handle.write(wire)

            counting = CountingSink()
            stats = decode_file(source, StreamBudget(128, 1), counting, chunk_size=4096)
            self.assertEqual(stats.decoded_bytes, len(raw))
            self.assertEqual(counting.output_bytes, len(raw))

            with FileSink(target) as sink:
                file_stats = decode_file(source, StreamBudget(128, 1), sink, chunk_size=7)
            self.assertEqual(file_stats.decoded_bytes, len(raw))
            with open(target, "rb") as handle:
                self.assertEqual(handle.read(), raw)


if __name__ == "__main__":
    unittest.main()
