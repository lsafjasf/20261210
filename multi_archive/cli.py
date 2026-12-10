"""Command line interface for multi-level archives."""

import argparse
import json
import sys

from .archiver import ArchiveTask, extract_archive, run_archive_task, verify_archive
from .errors import ArchiveError, MemoryLimitError, QuotaExceededError
from .policy import (
    DEFAULT_CHUNK_SIZE,
    DEFAULT_MAX_DEPTH,
    DEFAULT_MEMORY_LIMIT,
    DEFAULT_OUTPUT_LIMIT,
    DEFAULT_TEMP_RATIO,
    QuotaConfig,
)
from .worker import EXIT_MEMORY_TERMINATED, EXIT_QUOTA_TERMINATED

MIB = 1024 * 1024


def _build_config(args):
    config = QuotaConfig(
        chunk_size=(args.chunk_kb * 1024
                    if args.chunk_kb is not None else args.chunk_size),
        max_depth=args.max_depth,
        max_output_bytes=(
            args.max_output_mb * MIB
            if args.max_output_mb is not None else args.max_output_bytes),
        max_temp_bytes=(
            args.max_temp_mb * MIB
            if args.max_temp_mb is not None else args.max_temp_bytes),
        memory_limit_bytes=(
            args.memory_mb * MIB
            if args.memory_mb is not None else args.memory_limit_bytes),
        temp_ratio=args.temp_ratio,
        rate_limit_bytes_per_second=(
            args.rate_mb_per_second * MIB
            if args.rate_mb_per_second is not None else args.rate_limit),
        poll_interval_seconds=args.poll_interval,
    )
    config.validate()
    return config


def _add_quota_arguments(parser):
    parser.add_argument("--chunk-size", type=int, default=DEFAULT_CHUNK_SIZE)
    parser.add_argument("--chunk-kb", type=int, default=None)
    parser.add_argument("--max-depth", type=int, default=DEFAULT_MAX_DEPTH)
    parser.add_argument("--max-output-bytes", type=int,
                        default=DEFAULT_OUTPUT_LIMIT)
    parser.add_argument("--max-output-mb", type=int, default=None)
    parser.add_argument("--max-temp-bytes", type=int, default=None)
    parser.add_argument("--max-temp-mb", type=int, default=None)
    parser.add_argument("--memory-limit-bytes", type=int,
                        default=DEFAULT_MEMORY_LIMIT)
    parser.add_argument("--memory-mb", type=int, default=None)
    parser.add_argument("--temp-ratio", type=float, default=DEFAULT_TEMP_RATIO)
    parser.add_argument("--rate-limit", type=int, default=None)
    parser.add_argument("--rate-mb-per-second", type=int, default=None)
    parser.add_argument("--poll-interval", type=float, default=0.01)


def build_parser():
    parser = argparse.ArgumentParser(
        prog="mla", description="Multi-level archive with task quotas")
    sub = parser.add_subparsers(dest="command", required=True)

    archive = sub.add_parser("archive", help="create a multi-level archive")
    archive.add_argument("source", nargs="?")
    archive.add_argument("output", nargs="?")
    archive.add_argument("--source", dest="source_option", action="append",
                         default=None,
                         help="source file or directory; repeatable")
    archive.add_argument("--output", dest="output_option", default=None)
    archive.add_argument("--depth", type=int, default=None)
    archive.add_argument("--levels", type=int, default=1)
    archive.add_argument("--task-id", default="cli-task")
    archive.add_argument("--temp-root", default=None)
    archive.add_argument("--staging", action="store_true",
                         help="materialize entries under the temp root while archiving")
    archive.add_argument("--stage-output", action="store_true",
                         help="alias for --staging")
    archive.add_argument("--isolated", action="store_true",
                         help="run the archive in an isolated worker process")
    archive.add_argument("--timeout-seconds", type=float, default=None)
    archive.add_argument("--no-verify", action="store_true")
    archive.add_argument("--json", action="store_true",
                         help="emit a JSON result report")
    _add_quota_arguments(archive)

    verify = sub.add_parser("verify",
                            help="verify an archive's structure and checksums")
    verify.add_argument("archive", nargs="?")
    verify.add_argument("--archive", dest="archive_option", default=None)
    verify.add_argument("--depth", type=int, default=None)
    verify.add_argument("--max-depth", type=int, default=None)
    verify.add_argument("--extract-dir", default=None)
    verify.add_argument("--json", action="store_true")

    extract = sub.add_parser("extract",
                             help="restore an archive into a directory")
    extract.add_argument("archive", nargs="?")
    extract.add_argument("--archive", dest="archive_option", default=None)
    extract.add_argument("destination")
    extract.add_argument("--json", action="store_true")
    return parser


def main(argv=None):
    args = build_parser().parse_args(argv)
    if args.command == "archive":
        sources = args.source or []
        if args.source_option:
            sources = args.source_option
        output = args.output or args.output_option
        if not sources or not output:
            build_parser().error("archive requires source(s) and an output path")
        depth = args.depth if args.depth is not None else args.levels
        staging = args.staging or args.stage_output
        try:
            config = _build_config(args)
            if args.isolated:
                from .scheduler import ArchiveScheduler

                spec = {
                    "task_id": args.task_id,
                    "source": sources if len(sources) > 1 else sources[0],
                    "output_path": output,
                    "depth": depth,
                    "config": config.to_dict(),
                    "temp_root": args.temp_root,
                    "use_staging_temp": staging,
                }
                result = ArchiveScheduler(
                    worker_timeout_seconds=args.timeout_seconds or 300
                ).run_one(spec)
                print(json.dumps(result, ensure_ascii=False))
                return 0 if result["succeeded"] else EXIT_QUOTA_TERMINATED
            task = ArchiveTask(
                args.task_id,
                sources if len(sources) > 1 else sources[0],
                output,
                depth,
                config=config,
                temp_root=args.temp_root,
            )
            result = run_archive_task(task, use_staging_temp=staging)
        except (QuotaExceededError, MemoryLimitError) as error:
            payload = {"status": "terminated", "error": error.to_dict()}
            print(json.dumps(payload, ensure_ascii=False))
            return (EXIT_MEMORY_TERMINATED if isinstance(error, MemoryLimitError)
                    else EXIT_QUOTA_TERMINATED)
        except (ArchiveError, ValueError, OSError) as error:
            print(json.dumps({"status": "failed", "error": type(error).__name__,
                              "message": str(error)}, ensure_ascii=False))
            return 1
        if args.json:
            print(json.dumps(result, ensure_ascii=False))
        else:
            print(f"archived {result['archive_depth']} level(s) -> "
                  f"{result['output_path']}")
        return 0 if result["succeeded"] else EXIT_QUOTA_TERMINATED
    if args.command == "verify":
        archive_path = args.archive or args.archive_option
        if not archive_path:
            build_parser().error("verify requires an archive path")
        try:
            report = verify_archive(
                archive_path,
                expected_depth=(args.depth if args.depth is not None
                                else args.max_depth),
            )
            if args.extract_dir:
                extract_archive(archive_path, args.extract_dir)
        except (ArchiveError, OSError) as error:
            print(json.dumps({"ok": False, "error": type(error).__name__,
                              "message": str(error)}, ensure_ascii=False))
            return 1
        if args.json:
            print(json.dumps(report, ensure_ascii=False))
        else:
            print(f"OK: {report['entries']} entries verified")
        return 0
    if args.command == "extract":
        archive_path = args.archive or args.archive_option
        if not archive_path:
            build_parser().error("extract requires an archive path")
        try:
            names = extract_archive(archive_path, args.destination)
        except (ArchiveError, OSError) as error:
            print(json.dumps({"ok": False, "error": type(error).__name__,
                              "message": str(error)}, ensure_ascii=False))
            return 1
        if args.json:
            print(json.dumps({"extracted": names, "count": len(names)},
                             ensure_ascii=False))
        else:
            print(f"restored {len(names)} entries -> {args.destination}")
        return 0
    return 1


if __name__ == "__main__":
    sys.exit(main())
