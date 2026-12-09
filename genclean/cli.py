"""Command-line interface for the generational cleanup manager.

Every mutating command takes the inter-process lock, so two operators can
never drive the same managed root concurrently.  Recovery commands pass
``--break-stale-lock`` to take over after a crashed worker.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import sys
from typing import Sequence

from .layout import Layout
from .manager import (
    DEFAULT_CLEANUP_SECONDS,
    CleanupBudget,
    CleanupManager,
    HandoffError,
    RollbackError,
)
from .state import LockBusy, StateError


def _print(payload: object) -> None:
    print(json.dumps(payload, indent=2, sort_keys=True))


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="genclean",
        description="Generational file cleanup with handoff and rollback",
    )
    parser.add_argument("--root", required=True, help="managed directory root")
    sub = parser.add_subparsers(dest="command", required=True)

    init_parser = sub.add_parser("init", help="publish the first generation")
    init_parser.add_argument("generation")

    handoff_parser = sub.add_parser(
        "handoff", help="prepare manifest and cut over to a new generation"
    )
    handoff_parser.add_argument("old")
    handoff_parser.add_argument("new")
    handoff_parser.add_argument("run_id")

    cleanup_parser = sub.add_parser(
        "cleanup", help="run one bounded cleanup pass against the old tree"
    )
    cleanup_parser.add_argument(
        "--max-seconds", type=float, default=DEFAULT_CLEANUP_SECONDS
    )
    cleanup_parser.add_argument("--max-entries", type=int, default=10_000)
    cleanup_parser.add_argument(
        "--resume", action="store_true", help="resume a paused run"
    )

    rollback_parser = sub.add_parser(
        "rollback", help="restore deleted files and return to old generation"
    )
    rollback_parser.add_argument(
        "--reason", default="cli-manual", help="recorded rollback reason"
    )

    recover_parser = sub.add_parser(
        "recover", help="resume a transition after process restart"
    )
    recover_parser.add_argument(
        "--break-stale-lock",
        action="store_true",
        help="take over if the previous worker died holding the lock",
    )

    sub.add_parser("status", help="print phase, ownership and progress")

    query_parser = sub.add_parser(
        "query", help="read a file through the active generation pointer"
    )
    query_parser.add_argument("relative_path")
    query_parser.add_argument(
        "--output", choices=("text", "json"), default="json"
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        return _dispatch(args)
    except (HandoffError, RollbackError, StateError, LockBusy) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2
    except FileNotFoundError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 3


def _dispatch(args: argparse.Namespace) -> int:
    command = args.command
    if command == "query":
        layout = Layout(args.root)
        data = layout.query(args.relative_path)
        if args.output == "text":
            sys.stdout.buffer.write(data)
        else:
            _print(
                {
                    "active_generation": layout.active_generation_id(),
                    "path": args.relative_path,
                    "bytes": len(data),
                    "sha256": hashlib.sha256(data).hexdigest(),
                }
            )
        return 0

    if command == "status":
        manager = CleanupManager(args.root)
        snapshot = manager.snapshot()
        snapshot["space"] = manager.space_overhead()
        _print(snapshot)
        return 0

    break_stale = bool(getattr(args, "break_stale_lock", False))
    manager = CleanupManager(args.root)
    manager.acquire(break_stale=break_stale)
    try:
        if command == "init":
            manager.publish_initial(args.generation)
            _print(manager.snapshot())
        elif command == "handoff":
            manager.prepare_handoff(args.old, args.new, args.run_id)
            manager.commit_handoff(args.run_id)
            _print(manager.snapshot())
        elif command == "cleanup":
            result = manager.run_cleanup_pass(
                CleanupBudget(
                    max_seconds=args.max_seconds, max_entries=args.max_entries
                ),
                resumed=args.resume,
            )
            _print(result)
        elif command == "rollback":
            _print(manager.rollback(reason=args.reason))
        elif command == "recover":
            _print(manager.recover())
        else:  # pragma: no cover - argparse guards this
            raise SystemExit(f"unknown command {command!r}")
    finally:
        manager.release()
    return 0


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
