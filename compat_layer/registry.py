"""Versioned dictionary registry."""

from __future__ import annotations

from .frame import UnknownVersionError, dict_tag


class DictionaryRegistry:
    def __init__(self) -> None:
        self._by_version: dict[int, bytes] = {}
        self._tag_by_version: dict[int, int] = {}

    def register(self, version: int, dictionary: bytes) -> None:
        if not 0 <= version <= 0xFFFF:
            raise ValueError(f"version out of range: {version}")
        if not dictionary:
            raise ValueError("dictionary must be non-empty")
        existing = self._by_version.get(version)
        if existing is not None and existing != dictionary:
            raise ValueError(
                f"version {version} already registered with different bytes"
            )
        self._by_version[version] = bytes(dictionary)
        self._tag_by_version[version] = dict_tag(dictionary)

    def resolve(self, version: int, tag: int) -> bytes:
        """Return the dictionary for (version, tag) or raise.

        Raising instead of guessing keeps erroneous decodes at zero:
        an unresolvable frame is rejected before any decompression.
        """
        dictionary = self._by_version.get(version)
        if dictionary is None:
            raise UnknownVersionError(f"unregistered version: {version}")
        if self._tag_by_version[version] != tag:
            raise UnknownVersionError(
                f"tag mismatch for version {version}: "
                f"frame={tag:#010x} registry={self._tag_by_version[version]:#010x}"
            )
        return dictionary

    def get(self, version: int) -> bytes:
        """Dictionary for the write path; raises if version is unknown."""
        dictionary = self._by_version.get(version)
        if dictionary is None:
            raise UnknownVersionError(f"unregistered version: {version}")
        return dictionary

    def versions(self) -> tuple[int, ...]:
        return tuple(sorted(self._by_version))

    def __len__(self) -> int:
        return len(self._by_version)
