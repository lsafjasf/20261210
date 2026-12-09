"""Long-running write/rotation worker used by crash injection tests."""

from __future__ import annotations

import argparse
import struct
import time

from .wal import WalRoller


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="WAL rotation crash worker")
    parser.add_argument("--root", required=True)
    parser.add_argument("--max-seconds", type=float, default=0.0)
    parser.add_argument("--sleep", type=float, default=0.0)
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    deadline = None if args.max_seconds <= 0 else time.monotonic() + args.max_seconds
    wal = WalRoller(args.root, fsync=True)
    sequence = 0
    try:
        while deadline is None or time.monotonic() < deadline:
            payload = struct.pack("<HI", 1, sequence) + b"c" * 54
            wal.append(payload)
            sequence += 1
            if sequence % 3 == 0:
                wal.rotate(reason="crash-worker")
            if args.sleep:
                time.sleep(args.sleep)
    finally:
        wal.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
