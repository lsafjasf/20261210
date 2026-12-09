"""Dictionary references, including the guarded isolation variant.

A :class:`DictRef` is the only handle a column block uses to reach a shared
dictionary. In isolation mode the handle is bound to the owning block's column
boundary and validates every index before touching dictionary payload, so a
faulty column can never read through another column's boundary or corrupt the
shared dictionary.
"""

from __future__ import annotations

import struct
from dataclasses import dataclass

from .dictionary import Dictionary, DictionaryCache
from .errors import ColumnFaultError, DictionaryReferenceError

# Fixed descriptor layout per guarded reference:
#   column_id (int32) | row_group_id (int32) | max_valid_index (int32)
BOUNDARY_DESCRIPTOR = struct.Struct("<iii")
# Default mode needs only the dictionary pointer (modeled as one int64 slot).
RAW_POINTER_DESCRIPTOR = struct.Struct("<q")


class SharedDictionaryRegistry:
    """Owns shared dictionaries and the cache all references go through."""

    def __init__(self, cache: DictionaryCache | None = None):
        self._dictionaries: dict[str, Dictionary] = {}
        self.cache = cache or DictionaryCache()

    def register(self, dictionary: Dictionary) -> Dictionary:
        if dictionary.dict_id in self._dictionaries:
            existing = self._dictionaries[dictionary.dict_id]
            if existing.dtype != dictionary.dtype:
                raise ValueError(f"dictionary id collision with mismatched dtype: {dictionary.dict_id}")
            return existing
        self._dictionaries[dictionary.dict_id] = dictionary
        return dictionary

    def get(self, dict_id: str) -> Dictionary:
        return self._dictionaries[dict_id]

    def metadata_bytes(self) -> int:
        """Modeled on-disk size of dictionary catalog metadata."""
        return sum(16 + dictionary.size * 8 for dictionary in self._dictionaries.values())


@dataclass
class Boundary:
    """Column boundary a guarded reference is pinned to."""

    column_id: int
    row_group_id: int
    max_valid_index: int

    def descriptor_bytes(self) -> int:
        return BOUNDARY_DESCRIPTOR.size


class DictRef:
    """Handle from one column block to one shared dictionary.

    ``isolated=False`` reproduces the legacy direct pointer. ``isolated=True``
    adds a :class:`Boundary` guard and routes every lookup through validation.
    The dictionary itself is never copied in either mode.
    """

    __slots__ = ("dict_id", "registry", "isolated", "boundary")

    def __init__(
        self,
        dict_id: str,
        registry: SharedDictionaryRegistry,
        isolated: bool,
        boundary: Boundary | None = None,
    ):
        self.dict_id = dict_id
        self.registry = registry
        self.isolated = isolated
        self.boundary = boundary

    @classmethod
    def guarded(
        cls,
        dict_id: str,
        registry: SharedDictionaryRegistry,
        column_id: int,
        row_group_id: int,
    ) -> "DictRef":
        dictionary = registry.get(dict_id)
        boundary = Boundary(
            column_id=column_id,
            row_group_id=row_group_id,
            max_valid_index=dictionary.size - 1,
        )
        return cls(dict_id, registry, isolated=True, boundary=boundary)

    @property
    def dictionary(self) -> Dictionary:
        return self.registry.get(self.dict_id)

    def descriptor_bytes(self) -> int:
        if self.isolated:
            return BOUNDARY_DESCRIPTOR.size
        return RAW_POINTER_DESCRIPTOR.size

    def resolve(self, index: int):
        """Decode one dictionary index into its value.

        Isolated references raise :class:`ColumnFaultError` on any out-of-bounds
        or negative index; legacy references raise
        :class:`DictionaryReferenceError`, which aborts the whole scan.
        """
        dictionary = self.registry.get(self.dict_id)
        if self.isolated:
            assert self.boundary is not None
            if index < 0 or index > self.boundary.max_valid_index:
                raise ColumnFaultError(
                    "dictionary index "
                    f"{index} outside column {self.boundary.column_id} boundary "
                    f"[0, {self.boundary.max_valid_index}]"
                )
            return self.registry.cache.get(dictionary)[index]
        try:
            # Default references share the same cross-column cache; only the
            # boundary validation differs between the two modes.
            return self.registry.cache.get(dictionary)[index]
        except IndexError as exc:
            raise DictionaryReferenceError(
                f"dictionary index {index} out of range for {self.dict_id} "
                f"(size={dictionary.size})"
            ) from exc
