"""Command line interface: verify and extract tailguard containers."""

import argparse
import sys

from .errors import TailGuardError
from .reader import list_versions, read_file, read_version
from .writer import write_file


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="tailguard", description=__doc__)
    sub = parser.add_subparsers(dest="cmd", required=True)

    check_p = sub.add_parser("verify", help="verify tail integrity; exit 1 if truncated")
    check_p.add_argument("path")

    get_p = sub.add_parser("get", help="print the verified active payload to stdout")
    get_p.add_argument("path")
    get_p.add_argument("--version", type=int, default=None)

    put_p = sub.add_parser("put", help="wrap a file into a verified container")
    put_p.add_argument("source")
    put_p.add_argument("destination")

    ls_p = sub.add_parser("versions", help="list versions of a multi-version container")
    ls_p.add_argument("path")

    args = parser.parse_args(argv)
    try:
        if args.cmd == "verify":
            read_file(args.path)
            print(f"OK: {args.path} tail intact")
        elif args.cmd == "get":
            if args.version is None:
                sys.stdout.buffer.write(read_file(args.path))
            else:
                payload, _ = read_version(args.path, args.version)
                sys.stdout.buffer.write(payload)
        elif args.cmd == "put":
            with open(args.source, "rb") as handle:
                write_file(args.destination, handle.read(), {"source": args.source})
            print(f"wrote {args.destination}")
        elif args.cmd == "versions":
            for info in list_versions(args.path):
                flag = "*" if info["active"] else " "
                print(f"{flag} v{info['version']} size={info['size']} meta={info}")
    except TailGuardError as exc:
        print(f"FAIL: {type(exc).__name__}: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
