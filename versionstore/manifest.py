"""Durable store metadata: active run files and the next sequence number.

The manifest is rewritten atomically (temp file + fsync + rename) so a crash
never exposes a half-written layer list.
"""

from __future__ import annotations

import json
import os

MANIFEST_NAME = "MANIFEST.json"


class Manifest:
    def __init__(self, directory: str):
        self.directory = directory
        self.path = os.path.join(directory, MANIFEST_NAME)
        self.next_seqno = 1
        self.run_ids: list[int] = []
        self.obsolete_ids: list[int] = []

    @classmethod
    def load(cls, directory: str) -> "Manifest":
        manifest = cls(directory)
        if os.path.exists(manifest.path):
            with open(manifest.path, encoding="utf-8") as handle:
                payload = json.load(handle)
            manifest.next_seqno = int(payload["next_seqno"])
            manifest.run_ids = [int(item) for item in payload["run_ids"]]
            manifest.obsolete_ids = [int(item) for item in payload.get("obsolete_ids", [])]
        return manifest

    def save(self) -> None:
        payload = {
            "format": 1,
            "next_seqno": self.next_seqno,
            "run_ids": list(self.run_ids),
            "obsolete_ids": list(self.obsolete_ids),
        }
        tmp_path = self.path + ".tmp"
        with open(tmp_path, "w", encoding="utf-8") as handle:
            json.dump(payload, handle)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp_path, self.path)
