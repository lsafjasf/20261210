"""Command line interface for archnav archives."""

from __future__ import annotations

import argparse
import sys
from typing import Sequence

from .budget import TempBudgetExceeded
from .format import ArchiveFormatError
from .reader import MODE_LOCAL, open_archive
from .writer import ArchiveWriter


def _cmd_create(args: argparse.Namespace) -> int:
    with ArchiveWriter(args.archive) as writer:
        for pair in args.entry:
            name, path = pair.split("=", 1)
            with open(path, "rb") as src:
                writer.append(name, src.read())
        if not args.no_index:
            writer.finalize()
    print(f"created {args.archive} ({writer.frame_count} entries)")
    return 0


def _print_report(report) -> None:
    print(
        f"mode={report.mode} healthy={report.healthy_count} "
        f"errors={report.error_count} "
        f"temp_peak={report.temp_bytes_peak}B "
        f"({report.temp_fraction() * 100:.2f}% of archive) "
        f"elapsed={report.elapsed_seconds * 1000:.1f}ms "
        f"throughput={report.throughput_bps() / 1e6:.1f} MB/s"
    )
    for err in report.errors:
        print(
            f"  ERROR [{err.stage}] bytes {err.offset}..{err.end_offset}: "
            f"{err.reason}",
            file=sys.stderr,
        )


def _cmd_list(args: argparse.Namespace) -> int:
    with open_archive(args.archive) as reader:
        report = reader.build_view(force_local=args.local)
        _print_report(report)
        for view in report.healthy_entries:
            flag = "L" if view.mode == MODE_LOCAL else "T"
            print(
                f"  [{flag}] seq={view.sequence} off={view.offset} "
                f"size={view.data_len} crc={view.payload_crc32:#010x} "
                f"name={view.name}"
            )
        return 0 if report.healthy_count or not report.errors else 2


def _cmd_read(args: argparse.Namespace) -> int:
    with open_archive(args.archive) as reader:
        report = reader.build_view(force_local=args.local)
        view = reader.find(args.name)
        if view is None:
            print(f"entry not found or unhealthy: {args.name}", file=sys.stderr)
            return 3
        _name, data = reader.read_entry(view)
        sys.stdout.buffer.write(data)
        return 0


def _cmd_rebuild(args: argparse.Namespace) -> int:
    with open_archive(args.archive) as reader:
        report = reader.build_view(force_local=True)
        _print_report(report)
        try:
            sidecar = reader.rebuild_tail_index(report, args.output)
        except TempBudgetExceeded as exc:
            print(f"temp budget exceeded: {exc}", file=sys.stderr)
            return 4
        print(f"rebuilt index sidecar: {sidecar}")
        return 0


def _cmd_verify(args: argparse.Namespace) -> int:
    with open_archive(args.archive) as reader:
        report = reader.build_view(force_local=args.local)
        failures = 0
        for view in report.healthy_entries:
            try:
                reader.read_entry(view)
            except ArchiveFormatError as exc:
                failures += 1
                print(f"FAIL {view.name}: {exc}", file=sys.stderr)
        _print_report(report)
        if failures or report.errors:
            return 5
        print("all entries verified")
        return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="archnav", description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)

    create = sub.add_parser("create", help="create an archive")
    create.add_argument("archive")
    create.add_argument(
        "entry", nargs="*", help="name=path pairs to store"
    )
    create.add_argument(
        "--no-index", action="store_true", help="omit the tail index"
    )
    create.set_defaults(func=_cmd_create)

    list_cmd = sub.add_parser("list", help="build and print the entry view")
    list_cmd.add_argument("archive")
    list_cmd.add_argument(
        "--local", action="store_true", help="force local-navigation mode"
    )
    list_cmd.set_defaults(func=_cmd_list)

    read_cmd = sub.add_parser("read", help="read one verified entry")
    read_cmd.add_argument("archive")
    read_cmd.add_argument("name")
    read_cmd.add_argument("--local", action="store_true")
    read_cmd.set_defaults(func=_cmd_read)

    rebuild = sub.add_parser(
        "rebuild", help="recover via local navigation and rebuild index"
    )
    rebuild.add_argument("archive")
    rebuild.add_argument("--output", help="sidecar output path")
    rebuild.set_defaults(func=_cmd_rebuild)

    verify = sub.add_parser("verify", help="re-verify every healthy entry")
    verify.add_argument("archive")
    verify.add_argument("--local", action="store_true")
    verify.set_defaults(func=_cmd_verify)
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    return args.func(args)


if __name__ == "__main__":
    raise SystemExit(main())
