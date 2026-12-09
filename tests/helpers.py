from __future__ import annotations

import random

from walreplay import encode_record


def make_frames(count: int, keys: int = 17) -> list[bytes]:
    frames = []
    for lsn in range(1, count + 1):
        txid = (lsn - 1) // 4 + 1
        op_index = (lsn - 1) % 4
        frames.append(
            encode_record(
                lsn,
                txid,
                op_index,
                f"key-{lsn % keys:02d}".encode(),
                f"value-{lsn}".encode(),
            )
        )
    return frames


def shuffle_frames(frames: list[bytes], seed: int) -> bytes:
    shuffled = frames.copy()
    random.Random(seed).shuffle(shuffled)
    return b"".join(shuffled)
