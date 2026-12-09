from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

from .config import CompactionConfig
from .engine import Compactor
from .errors import CompactionError
from .fault import FaultInjector
from .storage import Store


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="python -m compaction")
    sub = parser.add_subparsers(dest="command", required=True)

    init = sub.add_parser("init", help="create an empty store")
    init.add_argument("root")

    put = sub.add_parser("put", help="append one put record")
    put.add_argument("root")
    put.add_argument("key")
    put.add_argument("value")

    delete = sub.add_parser("delete", help="append one tombstone")
    delete.add_argument("root")
    delete.add_argument("key")

    get = sub.add_parser("get", help="read one key from a manifest snapshot")
    get.add_argument("root")
    get.add_argument("key")

    dump = sub.add_parser("dump", help="print the visible key-value map")
    dump.add_argument("root")

    validate = sub.add_parser("validate", help="scan every referenced segment")
    validate.add_argument("root")

    compact = sub.add_parser("compact", help="run one resumable compaction")
    compact.add_argument("root")
    compact.add_argument("--part-bytes", type=int, default=8 * 1024 * 1024)
    compact.add_argument("--workers", type=int, default=None)
    compact.add_argument("--memory-mb", type=int, default=512)
    compact.add_argument("--keep-tombstones", action="store_true")
    compact.add_argument("--no-verify", action="store_true")
    compact.add_argument("--crash-at", default="")
    compact.add_argument("--crash-after", type=int, default=1)
    return parser


def _config_from_args(args: argparse.Namespace) -> CompactionConfig:
    options = {
        "part_target_bytes": args.part_bytes,
        "memory_limit_bytes": args.memory_mb * 1024 * 1024,
        "drop_tombstones": not args.keep_tombstones,
        "verify_parts": not args.no_verify,
        "crash_at": tuple(
            point for point in args.crash_at.split(",") if point
        ),
        "crash_after": args.crash_after,
    }
    if args.workers is not None:
        options["max_workers"] = args.workers
    return CompactionConfig(**options)


def main(argv: list[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    try:
        if args.command == "init":
            Store(Path(args.root), create=True)
            return 0
        if args.command == "compact":
            store = Store(Path(args.root))
            config = _config_from_args(args)
            fault = (
                FaultInjector(config.crash_at, config.crash_after)
                if config.crash_at
                else FaultInjector.from_env()
            )
            result = Compactor(store, config, fault).compact()
            print(json.dumps(result.to_obj(), sort_keys=True))
            return 0
        store = Store(Path(args.root))
        if args.command == "put":
            store.put(args.key, args.value)
            return 0
        if args.command == "delete":
            store.delete(args.key)
            return 0
        if args.command == "get":
            value = store.snapshot().get(args.key)
            if value is not None:
                print(value)
            return 0
        if args.command == "dump":
            print(json.dumps(store.visible_items(), ensure_ascii=False, sort_keys=True))
            return 0
        if args.command == "validate":
            print(json.dumps(store.validate(), sort_keys=True))
            return 0
    except (CompactionError, OSError, ValueError) as exc:
        print(f"compaction: {exc}", file=sys.stderr)
        return 2
    return 2
