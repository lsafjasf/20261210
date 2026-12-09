"""Atomic container writer.

Files are assembled in a sibling temporary file, fsynced, then published with
os.replace so a concurrent reader either sees the previous complete version or
the new complete version -- never a half-written tail.
"""

import os
import tempfile

from . import format as fmt


def _atomic_publish(directory: str, tmp_name: str, final_name: str) -> None:
    fd = os.open(tmp_name, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)
    os.replace(tmp_name, os.path.join(directory, final_name))
    dir_fd = os.open(directory, os.O_RDONLY)
    try:
        os.fsync(dir_fd)
    finally:
        os.close(dir_fd)


def write_file(path: str | os.PathLike, payload: bytes, metadata: dict | None = None) -> None:
    path = os.fspath(path)
    directory = os.path.dirname(os.path.abspath(path))
    fd, tmp_path = tempfile.mkstemp(prefix=".tg-", dir=directory)
    try:
        with os.fdopen(fd, "wb") as handle:
            handle.write(fmt.encode_single(payload, metadata))
        _atomic_publish(directory, tmp_path, os.path.basename(path))
    except BaseException:
        try:
            os.unlink(tmp_path)
        except FileNotFoundError:
            pass
        raise


def write_multi(path: str | os.PathLike, versions: list[tuple[bytes, dict]], active: int) -> None:
    path = os.fspath(path)
    directory = os.path.dirname(os.path.abspath(path))
    fd, tmp_path = tempfile.mkstemp(prefix=".tg-", dir=directory)
    try:
        with os.fdopen(fd, "wb") as handle:
            handle.write(fmt.encode_multi(versions, active))
        _atomic_publish(directory, tmp_path, os.path.basename(path))
    except BaseException:
        try:
            os.unlink(tmp_path)
        except FileNotFoundError:
            pass
        raise
