"""Command-line interface for budgeted RLE samples."""

from __future__ import annotations

import argparse
import json
import os
import sys
import tempfile
from pathlib import Path

from .budget import StreamBudget
from .core import encode_rle
from .errors import RleBudgetError
from .sinks import FileSink
from .streaming import decode_file


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m rlebudget",
        description="Encode, decode, and inspect budgeted run-length streams.",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    encode = sub.add_parser("encode", help="encode a raw file into an RLE sample")
    encode.add_argument("input", type=Path)
    encode.add_argument("output", type=Path)
    encode.add_argument("--terminator-length", type=int, default=1)
    encode.add_argument("--max-run", type=int, default=255)

    decode = sub.add_parser("decode", help="decode an RLE sample with a per-stream budget")
    decode.add_argument("input", type=Path)
    decode.add_argument("output", type=Path)
    decode.add_argument("--max-expansion-ratio", type=float, default=128.0)
    decode.add_argument("--max-terminator-length", type=int, default=1)
    decode.add_argument("--max-output-bytes", type=int)
    decode.add_argument("--strict", action="store_true", help="disable ratio ceiling")

    check = sub.add_parser("check", help="parse and evaluate a stream without writing output")
    check.add_argument("input", type=Path)
    check.add_argument("--max-expansion-ratio", type=float, default=128.0)
    check.add_argument("--max-terminator-length", type=int, default=1)
    check.add_argument("--max-output-bytes", type=int)

    return parser


def _budget(args: argparse.Namespace, *, strict: bool = False) -> StreamBudget:
    ratio = None if strict or getattr(args, "strict", False) else args.max_expansion_ratio
    terminator = args.max_terminator_length
    return StreamBudget(
        max_expansion_ratio=ratio,
        max_terminator_length=terminator,
        max_output_bytes=args.max_output_bytes,
    )


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    try:
        if args.command == "encode":
            raw = args.input.read_bytes()
            args.output.parent.mkdir(parents=True, exist_ok=True)
            wire = encode_rle(
                raw,
                max_run=args.max_run,
                terminator_length=args.terminator_length,
            )
            args.output.write_bytes(wire)
            print(json.dumps({
                "ok": True,
                "command": "encode",
                "input_bytes": len(raw),
                "output_bytes": len(wire),
                "terminator_length": args.terminator_length,
            }, ensure_ascii=False))
            return 0

        budget = _budget(args, strict=args.command == "check" and False)
        if args.command == "check":
            stats = decode_file(args.input, budget)
            print(json.dumps({"ok": True, "stats": stats.to_dict(), "budget": budget.to_dict()},
                             ensure_ascii=False))
            return 0

        args.output.parent.mkdir(parents=True, exist_ok=True)
        fd, temporary_name = tempfile.mkstemp(
            prefix=f".{args.output.name}.", suffix=".tmp", dir=args.output.parent
        )
        os.close(fd)
        try:
            with FileSink(temporary_name) as sink:
                stats = decode_file(args.input, budget, sink)
            os.replace(temporary_name, args.output)
        except BaseException:
            try:
                os.unlink(temporary_name)
            except FileNotFoundError:
                pass
            raise
        print(json.dumps({"ok": True, "command": "decode", "output": str(args.output),
                          "stats": stats.to_dict(), "budget": budget.to_dict()},
                         ensure_ascii=False))
        return 0

    except RleBudgetError as error:
        print(json.dumps({"ok": False, "error": error.to_dict()}, ensure_ascii=False),
              file=sys.stderr)
        return 2 if error.code.startswith("BUDGET_") else 1
    except (OSError, ValueError, TypeError) as error:
        print(json.dumps({"ok": False, "error": {"code": "CLI_ERROR", "message": str(error)}},
                         ensure_ascii=False), file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
