"""Throughput and compression-ratio benchmark with an 80% recovery gate.

Two throughput metrics are reported on identical log-like payloads:

1. Recovery retention (gated, must be >= 0.80): healthy-message throughput
   of the isolated pipeline under multi-block corruption divided by its
   throughput on a clean batch.  This measures the marginal cost of the
   error-isolation machinery itself, which is what the requirement targets.
2. Baseline comparison (reported, not gated): the isolated pipeline versus
   a legacy single zlib stream.  The legacy design loses the whole batch on
   one corrupt byte, so its raw speed is not an acceptable correctness
   trade-off; the number documents the cost of buying isolation.

Compression ratios for both layouts are printed because the requirement
explicitly allows trading compression ratio for isolation and throughput.
"""

from __future__ import annotations

import argparse
import os
import statistics
import sys
import time
import zlib

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from batchisolation.batch import (  # noqa: E402
    BatchWriter,
    _encode_message,
    decode_batch,
)
from batchisolation.framing import FRAME_MAGIC  # noqa: E402


def generate_messages(count: int) -> list[tuple[str, bytes]]:
    levels = ["INFO", "WARN", "ERROR", "DEBUG"]
    services = ["auth", "billing", "gateway", "search", "inventory"]
    messages = []
    for index in range(count):
        text = (
            f'{{"ts":1765000000{index % 1000:03d},'
            f'"level":"{levels[index % 4]}",'
            f'"service":"{services[index % 5]}",'
            f'"trace":"t-{index // 8:05d}",'
            f'"msg":"user action {index} completed with code {index % 17}",'
            f'"region":"cn-east-1"}}'
        )
        messages.append((f"evt-{index:08d}", text.encode()))
    return messages


def baseline_wire(messages: list[tuple[str, bytes]], level: int) -> bytes:
    serialized = b"".join(
        _encode_message(message_id, payload) for message_id, payload in messages
    )
    return zlib.compress(serialized, level)


def isolated_wire(
    messages: list[tuple[str, bytes]], block_size: int, level: int
) -> bytes:
    writer = BatchWriter(block_size=block_size, level=level)
    for message_id, payload in messages:
        writer.add(message_id, payload)
    return writer.build()


def corrupt_blocks(wire: bytes, ordinals: list[int]) -> bytes:
    buffer = bytearray(wire)
    positions, start = [], 0
    while True:
        index = buffer.find(FRAME_MAGIC, start)
        if index < 0:
            break
        positions.append(index)
        start = index + 1
    for ordinal in ordinals:
        buffer[positions[ordinal + 1] + 13] ^= 0xFF
    return bytes(buffer)


def median_time(fn, rounds: int) -> tuple[float, object]:
    samples = []
    result = None
    for _ in range(rounds):
        start = time.perf_counter()
        result = fn()
        samples.append(time.perf_counter() - start)
    return statistics.median(samples), result


def _baseline_decode_throughput(wire: bytes, rounds: int) -> float:
    def decode() -> int:
        decompressed = zlib.decompress(wire)
        cursor, count = 0, 0
        total = len(decompressed)
        while cursor < total:
            id_len = int.from_bytes(
                decompressed[cursor : cursor + 4], "big"
            )
            cursor += 4 + id_len
            payload_len = int.from_bytes(
                decompressed[cursor : cursor + 4], "big"
            )
            cursor += 4 + payload_len
            count += 1
        return count

    elapsed, _ = median_time(decode, rounds)
    return elapsed


def run(count: int, block_size: int, level: int, rounds: int) -> int:
    messages = generate_messages(count)
    raw_size = sum(len(payload) for _, payload in messages)
    block_count = (count + block_size - 1) // block_size
    step = max(1, block_count // 5)
    ordinals = list(range(0, block_count, step))[:5]

    base_bytes = baseline_wire(messages, level)
    iso_bytes = isolated_wire(messages, block_size, level)
    damaged_bytes = corrupt_blocks(iso_bytes, ordinals)

    base_elapsed = _baseline_decode_throughput(base_bytes, rounds)
    clean_elapsed, clean_result = median_time(
        lambda: decode_batch(iso_bytes), rounds
    )
    damaged_elapsed, damaged_result = median_time(
        lambda: decode_batch(damaged_bytes), rounds
    )

    healthy = len(damaged_result.healthy_messages)
    expected_healthy = count - sum(
        min(block_size, count - ordinal * block_size) for ordinal in ordinals
    )
    assert healthy == expected_healthy, (healthy, expected_healthy)
    assert len(clean_result.healthy_messages) == count

    clean_tput = count / clean_elapsed
    recovery_tput = healthy / damaged_elapsed
    retention = recovery_tput / clean_tput
    baseline_tput = count / base_elapsed
    # Per-message comparison against the legacy single-stream layout.
    baseline_retention = (recovery_tput / baseline_tput) * (count / healthy)

    print(
        f"messages={count} block_size={block_size} level={level} "
        f"rounds={rounds}"
    )
    print(f"raw payload bytes            : {raw_size:,}")
    print(
        f"baseline wire (single stream): {len(base_bytes):,} "
        f"({raw_size / len(base_bytes):.2f}x compression)"
    )
    print(
        f"isolated wire ({block_count} blocks)     : "
        f"{len(iso_bytes):,} "
        f"({raw_size / len(iso_bytes):.2f}x compression)"
    )
    print(
        "compression trade-off       : "
        f"{len(iso_bytes) / len(base_bytes):.2f}x wire size vs baseline"
    )
    print(
        f"corrupted blocks            : {len(ordinals)}; "
        f"healthy recovered: {healthy}/{count}"
    )
    print(
        f"clean isolated throughput   : {clean_tput:,.0f} messages/sec"
    )
    print(
        f"recovery throughput         : "
        f"{recovery_tput:,.0f} messages/sec"
    )
    print(
        f"baseline throughput (ref)   : "
        f"{baseline_tput:,.0f} messages/sec"
    )
    print(
        f"RECOVERY RETENTION (gate)   : {retention:.2f} "
        f"(requirement >= 0.80)"
    )
    print(
        f"isolated vs baseline/msg    : {baseline_retention:.2f} "
        "(reference; baseline loses the whole batch on any corruption)"
    )

    if retention < 0.80:
        print("GATE FAILED")
        return 1
    print("GATE PASSED")
    return 0


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--count", type=int, default=4000)
    parser.add_argument("--block-size", type=int, default=32)
    parser.add_argument("--level", type=int, default=6)
    parser.add_argument("--rounds", type=int, default=25)
    args = parser.parse_args()
    raise SystemExit(
        run(args.count, args.block_size, args.level, args.rounds)
    )


if __name__ == "__main__":
    main()
