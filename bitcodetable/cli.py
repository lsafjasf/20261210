"""Command-line entry points for code-table diagnostics and frame decoding."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any

from .codec import iter_decode_frame, encode_frame
from .errors import BitstreamError, CodeTableError, DiagnosticError
from .table import CodeTable, inspect_code_table


def load_table_value(value: Any) -> CodeTable:
    if isinstance(value, dict) and "entries" in value:
        value = value["entries"]
    return CodeTable(value)


def load_table_file(path: str | Path) -> CodeTable:
    text = Path(path).read_text(encoding="utf-8")
    return load_table_value(json.loads(text))


def _diagnostic_json(error: DiagnosticError) -> str:
    return json.dumps(error.as_dict(), ensure_ascii=False, sort_keys=True)


def _resolve_table_input_output(
    paths: list[str],
    table_path: str | None,
    input_path: str | None,
    output_path: str | None,
) -> tuple[str, str, str | None]:
    if input_path is not None:
        if table_path is None:
            if not paths:
                raise ValueError("missing --table")
            table_path = paths[0]
        return table_path, input_path, output_path
    if table_path is not None:
        if len(paths) not in (1, 2):
            raise ValueError("expected INPUT [OUTPUT] with --table")
        return table_path, paths[0], paths[1] if len(paths) == 2 else output_path
    if len(paths) in (2, 3):
        return paths[0], paths[1], paths[2] if len(paths) == 3 else output_path
    raise ValueError("expected TABLE INPUT [OUTPUT] or --table TABLE INPUT [OUTPUT]")


def _write_chunks(chunks: Any, output_path: str | None) -> int:
    if output_path is None or output_path == "-":
        sink = sys.stdout.buffer
        close = False
    else:
        sink = Path(output_path).open("wb")
        close = True
    count = 0
    try:
        for chunk in chunks:
            if isinstance(chunk, (bytes, bytearray, memoryview)):
                sink.write(chunk)
                count += len(chunk)
            else:
                raw = bytes(chunk)
                sink.write(raw)
                count += len(raw)
    finally:
        if close:
            sink.close()
    return count


def _cmd_inspect(args: argparse.Namespace) -> int:
    report = inspect_code_table(_json_value(args.table))
    print(json.dumps(report.as_dict(), ensure_ascii=False, sort_keys=True))
    return 0 if report.ok else 2


def _json_value(path: str) -> Any:
    try:
        return json.loads(Path(path).read_text(encoding="utf-8"))
    except json.JSONDecodeError as exc:
        raise CodeTableError(
            "INVALID_CODEWORD_SYNTAX",
            f"table JSON is invalid: {exc}",
            stop=0,
        ) from exc


def _cmd_decode(args: argparse.Namespace) -> int:
    table_path, input_path, output_path = _resolve_table_input_output(
        args.paths, args.table, args.input, args.output
    )
    table = load_table_file(table_path)
    frame = Path(input_path).read_bytes()
    chunks = iter_decode_frame(frame, table, verify_crc=not args.no_verify_crc)
    _write_chunks(chunks, output_path)
    return 0


def _cmd_encode(args: argparse.Namespace) -> int:
    table_path, input_path, output_path = _resolve_table_input_output(
        args.paths, args.table, args.input, args.output
    )
    table = load_table_file(table_path)
    symbols = Path(input_path).read_bytes()
    frame = encode_frame(table, symbols)
    if output_path is None or output_path == "-":
        sys.stdout.buffer.write(frame)
    else:
        Path(output_path).write_bytes(frame)
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="bitcodetable",
        description="Diagnostic prefix-code table loader and bitstream codec",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    inspect_parser = sub.add_parser(
        "inspect",
        aliases=["load", "load-table", "inspect-table", "check"],
        help="Load a JSON code table and print diagnostics.",
    )
    inspect_parser.add_argument("table", help="table JSON path")
    inspect_parser.set_defaults(func=_cmd_inspect)

    decode_parser = sub.add_parser(
        "decode",
        help="Decode a BCT1 frame into bytes (streamed to the output).",
    )
    decode_parser.add_argument("paths", nargs="*")
    decode_parser.add_argument("--table", "-t")
    decode_parser.add_argument("--input", "-i")
    decode_parser.add_argument("--output", "-o")
    decode_parser.add_argument("--no-verify-crc", action="store_true")
    decode_parser.set_defaults(func=_cmd_decode)

    encode_parser = sub.add_parser(
        "encode",
        help="Encode byte symbols with a JSON code table into a BCT1 frame.",
    )
    encode_parser.add_argument("paths", nargs="*")
    encode_parser.add_argument("--table", "-t")
    encode_parser.add_argument("--input", "-i")
    encode_parser.add_argument("--output", "-o")
    encode_parser.set_defaults(func=_cmd_encode)
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        return int(args.func(args))
    except DiagnosticError as error:
        print(_diagnostic_json(error), file=sys.stderr)
        return 2
    except (OSError, ValueError) as error:
        print(str(error), file=sys.stderr)
        return 1


__all__ = ["main", "build_parser", "load_table_file", "load_table_value"]
