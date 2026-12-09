"""Deterministic DPISO fixture builder for tests and stress scenarios."""

from __future__ import annotations

import hashlib
import json
import struct
import zlib
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from .format import (
    ARCHIVE_MAGIC,
    DENT_MAGIC,
    GLOBAL_HEADER_SIZE,
    KIND_DATA,
    KIND_DICTIONARY,
    KIND_REFERENCE,
    PAGE_HEADER_SIZE,
    PAGE_MAGIC,
)


@dataclass(frozen=True)
class FixtureConfig:
    seed: int = 20261210
    dict_shards: int = 3
    entries_per_shard: int = 6
    entry_size: int = 128
    literal_size: int = 32
    refs_per_shard: int = 3
    tokens_per_page: int = 5
    data_pages: int = 3
    data_page_size: int = 2048
    corrupt_dict_shards: tuple[int, ...] = ()
    corrupt_reference_tokens: tuple[tuple[int, int], ...] = ()
    corrupt_data_payload: tuple[int, ...] = ()
    corrupt_header_data: tuple[int, ...] = ()
    trailing_reference_nul: bool = True


@dataclass
class FixtureBuildResult:
    archive: Path
    manifest: dict[str, Any] = field(default_factory=dict)


def crc32(data: bytes) -> int:
    return zlib.crc32(data) & 0xFFFFFFFF


def _repeated_text(prefix: bytes, size: int) -> bytes:
    if size <= 0:
        return b""
    repeats = (size // len(prefix)) + 1
    return (prefix * repeats)[:size]


def _entry_body(seed: int, shard: int, entry_index: int, entry_size: int) -> bytes:
    prefix = f"DPISO|{seed}|dict|{shard}|{entry_index}|{entry_size}|\n".encode()
    return _repeated_text(prefix, entry_size)


def _literal_slot(seed: int, page_id: int, token_index: int, literal_size: int) -> bytes:
    prefix = f"DPISO|{seed}|literal|{page_id}|{token_index}|{literal_size}|\n".encode()
    return _repeated_text(prefix, literal_size)


def _dent_record(entry_index: int, body: bytes) -> bytes:
    header = struct.pack("<4sIII", DENT_MAGIC, entry_index, len(body), crc32(body))
    return header + body


def _page_header(
    index: int,
    offset: int,
    page_id: int,
    kind: int,
    payload: bytes,
    logical_sha: bytes,
    dependencies: tuple[int, ...],
) -> bytes:
    header = bytearray(PAGE_HEADER_SIZE)
    header[:8] = PAGE_MAGIC
    struct.pack_into("<IHHI", header, 8, page_id, kind, PAGE_HEADER_SIZE, len(payload))
    struct.pack_into("<I", header, 20, 0)
    struct.pack_into("<I", header, 24, crc32(payload))
    struct.pack_into("<I", header, 28, crc32(bytes(header[:28])))
    header[32:64] = logical_sha
    struct.pack_into("<I", header, 64, len(dependencies))
    for position, dependency_id in enumerate(dependencies):
        struct.pack_into("<I", header, 68 + position * 4, dependency_id)
    return bytes(header)


def _xor_range(path: Path, offset: int, length: int) -> None:
    with path.open("r+b") as handle:
        handle.seek(offset)
        original = handle.read(length)
        handle.seek(offset)
        handle.write(bytes(value ^ 0xFF for value in original))
        handle.flush()


def build_synthetic_fixture(
    archive_path: str | Path,
    config: FixtureConfig | None = None,
    *,
    write_manifest: bool = True,
) -> FixtureBuildResult:
    config = config or FixtureConfig()
    archive = Path(archive_path)
    archive.parent.mkdir(parents=True, exist_ok=True)

    dict_bodies: dict[int, list[bytes]] = {}
    page_specs: list[dict[str, Any]] = []

    for shard in range(config.dict_shards):
        dict_page_id = 100 + shard
        bodies = [
            _entry_body(config.seed, shard, entry_index, config.entry_size)
            for entry_index in range(config.entries_per_shard)
        ]
        dict_bodies[shard] = bodies
        payload = b"".join(
            _dent_record(entry_index, body) for entry_index, body in enumerate(bodies)
        )
        page_specs.append(
            {
                "page_id": dict_page_id,
                "kind": KIND_DICTIONARY,
                "role": "dictionary",
                "payload": payload,
                "logical": payload,
                "dependencies": (),
                "shard": shard,
            }
        )

    for shard in range(config.dict_shards):
        dictionary_page_id = 100 + shard
        for reference_index in range(config.refs_per_shard):
            page_id = 10000 + shard * 1000 + reference_index
            compact = bytearray()
            expanded = bytearray()
            for token_index in range(config.tokens_per_page):
                entry_index = (
                    token_index * 17 + config.seed + shard * 3 + reference_index
                ) % config.entries_per_shard
                slot = _literal_slot(
                    config.seed, page_id, token_index, config.literal_size
                )
                compact.extend(struct.pack("<BI", 1, len(slot)))
                compact.extend(slot)
                compact.extend(struct.pack("<BHHH", 2, 0, entry_index, 0))
                expanded.extend(slot)
                expanded.extend(dict_bodies[shard][entry_index])
            if config.trailing_reference_nul:
                compact.append(0)
            payload = bytes(compact)
            logical = bytes(expanded)
            page_specs.append(
                {
                    "page_id": page_id,
                    "kind": KIND_REFERENCE,
                    "role": "reference",
                    "payload": payload,
                    "logical": logical,
                    "dependencies": (dictionary_page_id,),
                    "shard": shard,
                    "reference_index": reference_index,
                }
            )

    for data_index in range(config.data_pages):
        page_id = 20000 + data_index
        prefix = f"DPISO|{config.seed}|data|{page_id}|{data_index}|{config.data_page_size}|\n".encode()
        payload = _repeated_text(prefix, config.data_page_size)
        page_specs.append(
            {
                "page_id": page_id,
                "kind": KIND_DATA,
                "role": "data",
                "payload": payload,
                "logical": payload,
                "dependencies": (),
                "data_index": data_index,
            }
        )

    global_header = bytearray(GLOBAL_HEADER_SIZE)
    global_header[:8] = ARCHIVE_MAGIC
    struct.pack_into("<HHI", global_header, 8, 1, GLOBAL_HEADER_SIZE, len(page_specs))

    metadata: list[dict[str, Any]] = []
    offset = GLOBAL_HEADER_SIZE
    with archive.open("wb") as handle:
        handle.write(bytes(global_header))
        for index, spec in enumerate(page_specs):
            payload = spec["payload"]
            logical_sha = hashlib.sha256(spec["logical"]).digest()
            header = _page_header(
                index,
                offset,
                spec["page_id"],
                spec["kind"],
                payload,
                logical_sha,
                spec["dependencies"],
            )
            handle.write(header)
            handle.write(payload)
            metadata.append(
                {
                    "page_id": spec["page_id"],
                    "role": spec["role"],
                    "kind": spec["kind"],
                    "header_offset": offset,
                    "payload_offset": offset + PAGE_HEADER_SIZE,
                    "payload_len": len(payload),
                    "logical_sha256": logical_sha.hex(),
                    "dependencies": list(spec["dependencies"]),
                }
            )
            offset += PAGE_HEADER_SIZE + len(payload)

    by_id = {item["page_id"]: item for item in metadata}
    corruptions: list[dict[str, Any]] = []
    payload_corrupt_ids: list[int] = []
    header_corrupt_ids: list[int] = []

    def corrupt_payload(page_id: int, role: str) -> None:
        item = by_id[page_id]
        length = min(64, max(1, item["payload_len"] // 8))
        relative = min(16, max(0, item["payload_len"] - length))
        absolute = item["payload_offset"] + relative
        _xor_range(archive, absolute, length)
        corruptions.append(
            {
                "page_id": page_id,
                "role": role,
                "target": "payload",
                "offset": absolute,
                "length": length,
                "mode": "xor_ff",
            }
        )
        payload_corrupt_ids.append(page_id)

    def corrupt_header(page_id: int, role: str) -> None:
        item = by_id[page_id]
        absolute = item["header_offset"] + 13
        _xor_range(archive, absolute, 1)
        corruptions.append(
            {
                "page_id": page_id,
                "role": role,
                "target": "page_header_kind_byte",
                "offset": absolute,
                "length": 1,
                "mode": "xor_ff",
            }
        )
        header_corrupt_ids.append(page_id)

    for shard in config.corrupt_dict_shards:
        corrupt_payload(100 + shard, "dictionary")
    for shard, reference_index in config.corrupt_reference_tokens:
        corrupt_payload(10000 + shard * 1000 + reference_index, "reference")
    for data_index in config.corrupt_data_payload:
        corrupt_payload(20000 + data_index, "data")
    for data_index in config.corrupt_header_data:
        corrupt_header(20000 + data_index, "data")

    root_bad = set(payload_corrupt_ids) | set(header_corrupt_ids)
    unsafe = set(root_bad)
    changed = True
    dependency_by_id = {item["page_id"]: item["dependencies"] for item in metadata}
    while changed:
        changed = False
        for item in metadata:
            page_id = item["page_id"]
            if page_id not in unsafe and any(dep in unsafe for dep in dependency_by_id[page_id]):
                unsafe.add(page_id)
                changed = True

    expected_failed = sorted(unsafe)
    expected_healthy = [item["page_id"] for item in metadata if item["page_id"] not in unsafe]
    manifest = {
        "format": "dict-page-corruption-plan-v1",
        "archive": archive.name,
        "config": {
            key: (list(value) if isinstance(value, tuple) else value)
            for key, value in config.__dict__.items()
        },
        "corruptions": corruptions,
        "damaged_dictionary_page_ids": [100 + shard for shard in config.corrupt_dict_shards],
        "payload_corrupt_page_ids": sorted(payload_corrupt_ids),
        "header_corrupt_page_ids": sorted(header_corrupt_ids),
        "expected_failed_ids": expected_failed,
        "expected_healthy_ids": expected_healthy,
        "expected_pages": [
            {
                "page_id": item["page_id"],
                "role": item["role"],
                "dependencies": item["dependencies"],
                "expected_status": (
                    "failed_header_corruption"
                    if item["page_id"] in header_corrupt_ids
                    else "failed_own_corruption"
                    if item["page_id"] in payload_corrupt_ids
                    else "failed_dependency_isolation"
                    if item["page_id"] in unsafe
                    else "healthy"
                ),
            }
            for item in metadata
        ],
        "pages": metadata,
    }

    if write_manifest:
        manifest_path = archive.with_suffix(".corruption.json")
        manifest_path.write_text(json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8")

    return FixtureBuildResult(archive=archive, manifest=manifest)
