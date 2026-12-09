"""Subprocess workload used by the real kill-crash matrix."""

from __future__ import annotations
import argparse
import json
import os
import threading
import time

from .log import BatchCommitLog


class AckJournal:
    def __init__(self, path: str) -> None:
        self.fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o644)
        self.lock = threading.Lock()
        self.writes = 0

    def append(self, ack: object, records: list[bytes]) -> None:
        event = {
            "batch_id": ack.batch_id,
            "base_lsn": ack.base_lsn,
            "last_lsn": ack.last_lsn,
            "payloads_hex": [record.hex() for record in records],
            "at": time.time(),
        }
        line = json.dumps(event, separators=(",", ":")).encode("utf-8") + b"\n"
        with self.lock:
            view = memoryview(line)
            written = 0
            while written < len(line):
                count = os.write(self.fd, view[written:])
                if count <= 0:
                    raise OSError("short ack journal write")
                written += count
            self.writes += 1
            if self.writes % 16 == 0:
                os.fsync(self.fd)

    def close(self) -> None:
        os.fsync(self.fd)
        os.close(self.fd)


def main() -> int:
    parser = argparse.ArgumentParser(description="Concurrent WAL crash worker")
    parser.add_argument("--root", required=True)
    parser.add_argument("--acks", required=True)
    parser.add_argument("--producers", type=int, default=8)
    parser.add_argument("--batch-size", type=int, default=2)
    parser.add_argument("--segment-bytes", type=int, default=65536)
    args = parser.parse_args()

    journal = AckJournal(args.acks)
    log = BatchCommitLog(args.root, segment_max_bytes=args.segment_bytes)
    barrier = threading.Barrier(args.producers)
    errors: list[BaseException] = []

    def producer(producer_id: int) -> None:
        try:
            barrier.wait(timeout=5)
            batch_index = 0
            while True:
                records = [
                    f"subproc|{producer_id}|{batch_index}|{item}".encode("ascii")
                    for item in range(args.batch_size)
                ]
                ack = log.commit_batch(records)
                journal.append(ack, records)
                batch_index += 1
        except BaseException as exc:  # killed processes do not reach here
            errors.append(exc)

    threads = [
        threading.Thread(target=producer, args=(producer_id,), daemon=True)
        for producer_id in range(args.producers)
    ]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()

    log.close()
    journal.close()
    if errors:
        raise errors[0]
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
