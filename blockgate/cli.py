"""Command-line integrity verification."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

from .errors import BlockGateError
from .scanner import scan_consume


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="blockgate",
        description="Verify a binary block file without producing business output.",
    )
    parser.add_argument("path", type=Path)
    parser.add_argument("--json", action="store_true")
    parser.add_argument(
        "--fail-fast",
        action="store_true",
        help="stop at the first corrupt block instead of collecting all errors",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    try:
        report = scan_consume(
            args.path,
            lambda _block: None,
            continue_on_error=not args.fail_fast,
        )
    except BlockGateError as error:
        if args.json:
            print(json.dumps({"ok": False, "error": error.as_dict()}, ensure_ascii=False))
        else:
            print(
                f"FAIL {error.code}: {error} at offset {error.offset} "
                f"(block={error.block_index})",
                file=sys.stderr,
            )
        return 1
    except OSError as error:
        print(f"FAIL io: {error}", file=sys.stderr)
        return 2

    payload = {
        "ok": not report.errors,
        "blocks_verified": report.blocks_verified,
        "blocks_seen": report.blocks_seen,
        "bytes_verified": report.bytes_verified,
        "errors": [error.as_dict() for error in report.errors],
    }
    if args.json:
        print(json.dumps(payload, ensure_ascii=False))
    else:
        status = "OK" if payload["ok"] else "FAIL"
        print(
            f"{status} blocks={report.blocks_verified}/{report.blocks_seen} "
            f"bytes={report.bytes_verified} errors={len(report.errors)}"
        )
        for error in report.errors:
            print(
                f"  {error.code} block={error.block_index} "
                f"offset={error.offset} payload_offset={error.payload_offset}"
            )
    return 0 if payload["ok"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
