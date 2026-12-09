"""Deterministic labeled corpora for acceptance and confusion metrics."""

from __future__ import annotations

import os
import random
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from strictdecode import bom, validate  # noqa: E402
from strictdecode.errors import ErrorCategory  # noqa: E402

ALL_ENCODINGS = (
    bom.UTF8,
    bom.UTF16LE,
    bom.UTF16BE,
    bom.UTF32LE,
    bom.UTF32BE,
)

LEGAL_TEXT_POOL = (
    "ASCII only 123 !@#",
    "混合编码文本 mixed text",
    "line1\r\nline2\nline3\rlone",
    "日本語 한국어 русский ελληνικά",
    "emoji 😀😃🙂 𩸽 𝕳𝖊𝖑𝖑𝖔",
    "tabs\tand\tnul\u0000inside",
    "boundary\u007f\u0080\u07ff\u0800\uffff\U0010ffff",
    "noncharacters\ufffe\U000ffffe are legal code points",
)


def legal_samples() -> list[tuple[bytes, str, str]]:
    """Return (raw_bytes, encoding, expected_text) legal triples."""
    samples: list[tuple[bytes, str, str]] = [(b"", bom.UTF8, "")]
    for text in LEGAL_TEXT_POOL:
        for encoding in ALL_ENCODINGS:
            samples.append((text.encode(encoding), encoding, text))
        samples.append((bom.BOM_UTF8 + text.encode("utf-8"), None, text))
        samples.append((text.encode("utf-16"), None, text))
        samples.append((text.encode("utf-32"), None, text))
    return samples


def _mutate(rng: random.Random, raw: bytes, encoding: str) -> tuple[bytes, str]:
    """Apply one labeled mutation; return (mutated_bytes, expected_category)."""
    kind = rng.choice(
        (
            "surrogate",
            "truncated",
            "invalid",
            "overlong",
            "out_of_range",
            "reversed_bom",
        )
    )
    data = bytearray(raw)

    if kind == "surrogate":
        if encoding == bom.UTF8:
            return bytes(data) + b"\xed\xa0\x80", ErrorCategory.INVALID_SURROGATE
        if encoding in (bom.UTF16LE, bom.UTF16BE):
            unit = rng.randint(0xD800, 0xDFFF)
            patch = unit.to_bytes(2, "little" if encoding == bom.UTF16LE else "big")
            return bytes(data) + patch, ErrorCategory.INVALID_SURROGATE
        unit = rng.randint(0xD800, 0xDFFF)
        patch = unit.to_bytes(4, "little" if encoding == bom.UTF32LE else "big")
        return bytes(data) + patch, ErrorCategory.INVALID_SURROGATE

    if kind == "truncated":
        if encoding == bom.UTF8:
            multibyte = [i for i, b in enumerate(data) if b >= 0xC0]
            if multibyte:
                lead = rng.choice(multibyte)
                return (
                    bytes(data[: lead + 1]),
                    ErrorCategory.TRUNCATED_SEQUENCE,
                )
            data.extend(b"\xe4\xb8")
            return bytes(data), ErrorCategory.TRUNCATED_SEQUENCE
        unit_size = 2 if encoding.startswith("utf-16") else 4
        return (
            bytes(data[: len(data) - 1]),
            ErrorCategory.TRUNCATED_SEQUENCE,
        )

    if kind == "overlong":
        if encoding == bom.UTF8:
            return b"\xe0\x80\xaf" + bytes(data), ErrorCategory.OVERLONG_ENCODING
        data[0] = (data[0] + 1) % 256
        return bytes(data), ErrorCategory.INVALID_SEQUENCE

    if kind == "out_of_range":
        if encoding in (bom.UTF32LE, bom.UTF32BE):
            patch = (0x110000).to_bytes(
                4, "little" if encoding == bom.UTF32LE else "big"
            )
            return bytes(data) + patch, ErrorCategory.OUT_OF_RANGE
        return b"\xf5\x80\x80\x80" + bytes(data), ErrorCategory.OUT_OF_RANGE

    if kind == "reversed_bom":
        if encoding == bom.UTF8:
            return (
                bom.REVERSED_UTF8_BOM + bytes(data),
                ErrorCategory.REVERSED_BOM,
            )
        if encoding == bom.UTF16BE:
            return (
                bom.BOM_UTF16LE + bytes(data),
                ErrorCategory.REVERSED_BOM,
            )
        if encoding == bom.UTF32BE:
            return (
                bom.BOM_UTF32LE + bytes(data),
                ErrorCategory.REVERSED_BOM,
            )
        # Explicit little-endian streams treat FE FF / 00 00 FE FF as legal
        # non-character data, so corrupt the payload structurally instead.
        data[rng.randrange(max(1, len(data)))] = rng.randrange(256)
        return bytes(data), ErrorCategory.INVALID_SEQUENCE

    position = rng.randrange(max(1, len(data)))
    data[position] = rng.randrange(256)
    return bytes(data), ErrorCategory.INVALID_SEQUENCE


def illegal_samples(per_encoding: int = 200, seed: int = 20261210):
    """Return (raw_bytes, encoding, expected_category) illegal triples."""
    rng = random.Random(seed)
    results = []
    for encoding in ALL_ENCODINGS:
        base = rng.choice(LEGAL_TEXT_POOL).encode(encoding)
        for _ in range(per_encoding):
            for _attempt in range(50):
                mutated, category = _mutate(rng, base, encoding)
                classified = validate(mutated, encoding)
                if not classified.valid and classified.errors[0].category == category:
                    break
            else:
                raise RuntimeError(
                    f"could not build {category} sample for {encoding}"
                )
            results.append((mutated, encoding, category))
    rng.shuffle(results)
    return results


def bulk_legal_bytes(target_size: int = 8 * 1024 * 1024) -> dict[str, bytes]:
    """Large legal payloads, one per encoding, for throughput/memory runs."""
    chunk = "".join(LEGAL_TEXT_POOL) * 64
    payloads = {}
    for encoding in ALL_ENCODINGS:
        raw = bytearray()
        while len(raw) < target_size:
            raw.extend(chunk.encode(encoding))
        payloads[encoding] = bytes(raw[:target_size])
    return payloads
