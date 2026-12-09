"""Command-line interface for DPISO isolation and recovery."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Sequence

from . import __version__
from .commands import (
    cmd_evaluate,
    cmd_inspect,
    cmd_read,
    cmd_recover,
)
from .errors import DPIsolError


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m dpisol",
        description="Isolate corrupted DPISO dictionary pages and recover healthy pages.",
    )
    parser.add_argument("--version", action="version", version=f"dpisol {__version__}")
    subparsers = parser.add_subparsers(dest="command", required=True)

    inspect_parser = subparsers.add_parser("inspect", help="list pages and header metadata")
    inspect_parser.add_argument("archive", type=Path)
    inspect_parser.add_argument("--verify-crc", action="store_true", help="verify every payload CRC")
    inspect_parser.add_argument("--json", action="store_true", help="emit JSON")
    inspect_parser.set_defaults(handler=cmd_inspect)

    evaluate_parser = subparsers.add_parser(
        "evaluate", help="classify pages, verify logical output, and compare a corruption plan"
    )
    evaluate_parser.add_argument("archive", type=Path)
    evaluate_parser.add_argument("--corruption-manifest", type=Path, help="corruption-plan JSON")
    evaluate_parser.add_argument("--report", type=Path, help="write full evaluation JSON here")
    evaluate_parser.add_argument(
        "--output",
        type=Path,
        help="write full evaluation JSON here (compatibility alias for --report)",
    )
    evaluate_parser.add_argument("--chunk-size", type=int, default=1024 * 1024)
    evaluate_parser.set_defaults(handler=cmd_evaluate)

    recover_parser = subparsers.add_parser("recover", help="stream and atomically recover healthy pages")
    recover_parser.add_argument("archive", type=Path)
    recover_parser.add_argument("--output", type=Path, required=True, help="recovery output directory")
    recover_parser.add_argument("--cancel-after", type=int, default=None, help="cancel after N newly written pages")
    recover_parser.add_argument("--no-resume", action="store_true", help="ignore an existing checkpoint")
    recover_parser.add_argument("--no-verify-existing", action="store_true", help="do not rehash checkpoint files")
    recover_parser.add_argument("--report", type=Path, help="write recovery report JSON here")
    recover_parser.add_argument("--chunk-size", type=int, default=1024 * 1024)
    recover_parser.set_defaults(handler=cmd_recover)

    read_parser = subparsers.add_parser("read", help="read one page; unsafe pages emit zero stdout bytes")
    read_parser.add_argument("archive", type=Path)
    read_parser.add_argument("page_id", type=int)
    read_parser.add_argument("--output", type=Path, help="write verified bytes to a file instead of stdout")
    read_parser.add_argument("--chunk-size", type=int, default=1024 * 1024)
    read_parser.set_defaults(handler=cmd_read)

    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        return args.handler(args)
    except KeyboardInterrupt:
        print("error: interrupted; checkpoint remains usable", file=sys.stderr)
        return 130
    except DPIsolError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2
    except OSError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
