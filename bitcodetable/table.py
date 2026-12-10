"""Prefix code table loading with deterministic diagnostics."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Iterable, Iterator, Mapping, Sequence

from .errors import (
    CodeTableError,
    Diagnostic,
    DiagnosticCode,
    DiagnosticLocation,
    TableReport,
)


@dataclass(frozen=True)
class Codeword:
    """An explicitly sized MSB-first codeword."""

    value: int
    length: int

    @property
    def bits(self) -> str:
        return format(self.value, f"0{self.length}b")

    def __str__(self) -> str:
        return self.bits


def _invalid(entry: int, message: str, code: Any, **details: Any) -> CodeTableError:
    text = "" if code is None else str(code)
    return CodeTableError(
        DiagnosticCode.INVALID_CODEWORD_SYNTAX,
        message,
        stop=DiagnosticLocation(entry=entry, code=text, path=None),
        entry_index=entry,
        details=details,
    )


def normalize_codeword(value: Any) -> str:
    """Return a validated bit string, raising on malformed syntax."""

    if isinstance(value, Codeword):
        if value.length < 1:
            raise ValueError("codeword length must be at least one")
        if value.value < 0 or value.value >= (1 << value.length):
            raise ValueError("codeword value does not fit its length")
        return value.bits
    if isinstance(value, str):
        if not value:
            raise ValueError("codeword must not be empty")
        if any(bit not in "01" for bit in value):
            raise ValueError("codeword must contain only '0' and '1'")
        return value
    if isinstance(value, int) and not isinstance(value, bool):
        if value < 0:
            raise ValueError("codeword value must be non-negative")
        return format(value, "b")
    if isinstance(value, (bytes, bytearray, memoryview)):
        raw = bytes(value)
        if not raw:
            raise ValueError("codeword must not be empty")
        if all(byte in (0, 1) for byte in raw):
            return "".join(str(byte) for byte in raw)
        try:
            text = raw.decode("ascii")
        except UnicodeDecodeError as exc:
            raise ValueError("byte codeword is neither bits nor ASCII") from exc
        return normalize_codeword(text)
    if isinstance(value, Sequence):
        bits = list(value)
        if not bits:
            raise ValueError("codeword must not be empty")
        if (
            len(bits) == 2
            and isinstance(bits[0], int)
            and isinstance(bits[1], int)
            and 1 <= bits[1] <= 64
        ):
            return normalize_codeword(Codeword(int(bits[0]), int(bits[1])))
        if all(isinstance(bit, bool) or bit in (0, 1) for bit in bits):
            return "".join("1" if bool(bit) else "0" for bit in bits)
        raise ValueError("codeword sequence must contain only 0/1")
    bits = getattr(value, "bits", None)
    if bits is not None:
        return normalize_codeword(bits)
    raise ValueError(f"unsupported codeword type: {type(value).__name__}")


def _entry_parts(item: Any) -> tuple[Any, Any]:
    if isinstance(item, Mapping):
        if "symbol" not in item or "code" not in item:
            raise ValueError("entry mapping requires symbol and code")
        return item["symbol"], item["code"]
    if hasattr(item, "symbol") and hasattr(item, "code"):
        return item.symbol, item.code
    if isinstance(item, Sequence) and not isinstance(item, (str, bytes, bytearray)):
        if len(item) == 2:
            return item[0], item[1]
        if len(item) == 3:
            return item[0], Codeword(int(item[1]), int(item[2]))
    raise ValueError("entry must be (symbol, code), a mapping, or an object")


def _iter_entries(entries: Any) -> Iterator[tuple[Any, Any]]:
    if isinstance(entries, Mapping):
        for symbol, code in entries.items():
            yield symbol, code
        return
    for item in entries:
        try:
            yield _entry_parts(item)
        except (TypeError, ValueError) as exc:
            raise ValueError(str(exc)) from exc


class _Node:
    __slots__ = ("children", "terminal")

    def __init__(self) -> None:
        self.children = [-1, -1]
        self.terminal: int | None = None


def _first_terminal(nodes: list[_Node], node: int) -> tuple[int, str]:
    path: list[str] = []
    current = node
    while nodes[current].terminal is None:
        if nodes[current].children[0] >= 0:
            path.append("0")
            current = nodes[current].children[0]
        else:
            path.append("1")
            current = nodes[current].children[1]
    return int(nodes[current].terminal), "".join(path)


def _insert(
    nodes: list[_Node],
    code: str,
    entry: int,
    codes_hint: Mapping[int, str],
) -> tuple[int, str, str] | None:
    node_index = 0
    reached_path = ""
    for bit_index, bit in enumerate(code):
        current = nodes[node_index]
        if current.terminal is not None:
            existing = current.terminal
            existing_code = codes_hint.get(existing, reached_path)
            return existing, existing_code, reached_path
        branch = 1 if bit == "1" else 0
        child = current.children[branch]
        if child < 0:
            child = len(nodes)
            current.children[branch] = child
            nodes.append(_Node())
        node_index = child
        reached_path += bit
    current = nodes[node_index]
    if current.terminal is not None:
        existing_code = codes_hint.get(current.terminal, code)
        return int(current.terminal), existing_code, code
    if current.children[0] >= 0 or current.children[1] >= 0:
        existing, suffix = _first_terminal(nodes, node_index)
        existing_code = codes_hint.get(existing, code + suffix)
        return existing, existing_code, code
    current.terminal = entry
    return None


def _find_gap(nodes: list[_Node]) -> str | None:
    stack: list[tuple[int, str]] = [(0, "")]
    while stack:
        node_index, path = stack.pop()
        node = nodes[node_index]
        if node.terminal is not None:
            continue
        missing = [
            bit for bit in ("0", "1") if node.children[int(bit)] < 0
        ]
        if missing:
            return path + missing[0]
        stack.append((node.children[1], path + "1"))
        stack.append((node.children[0], path + "0"))
    return None


class CodeTable:
    """A validated, immutable prefix code table.

    Entries may be ``(symbol, code)`` pairs, mappings, objects with
    ``symbol``/``code`` attributes, or triples ``(symbol, value, length)``.
    Codes are MSB-first strings of ``0``/``1``.  By default the table must
    form a complete binary prefix tree; pass ``require_complete=False`` for
    tables that intentionally leave unused branches.
    """

    __slots__ = (
        "entries",
        "_codes",
        "_symbols",
        "_encode_lookup",
        "_encode_values",
        "_identity8",
        "_nodes",
        "_trie0",
        "_trie1",
        "_trie_terminal",
        "_trie_symbol",
        "_max_len",
        "_min_len",
        "_fixed",
        "_fixed_lookup",
        "require_complete",
    )

    def __init__(
        self,
        entries: Any,
        *,
        require_complete: bool = True,
        diagnostic: bool = True,
    ) -> None:
        if entries is None:
            raise CodeTableError(
                DiagnosticCode.EMPTY_TABLE,
                "code table is empty",
                stop=DiagnosticLocation(entry=0),
            )
        try:
            pairs = list(_iter_entries(entries))
        except (TypeError, ValueError) as exc:
            raise CodeTableError(
                DiagnosticCode.INVALID_CODEWORD_SYNTAX,
                f"invalid entry container: {exc}",
                stop=DiagnosticLocation(entry=0),
                entry_index=0,
            ) from exc
        if not pairs:
            raise CodeTableError(
                DiagnosticCode.EMPTY_TABLE,
                "code table is empty",
                stop=DiagnosticLocation(entry=0),
            )

        codes: dict[int, str] = {}
        symbols: dict[str, Any] = {}
        normalized: list[tuple[Any, str]] = []
        nodes = [_Node()]
        codes_hint: dict[int, str] = {}
        symbol_seen: dict[Any, int] = {}

        for entry, (symbol, raw_code) in enumerate(pairs):
            try:
                code = normalize_codeword(raw_code)
            except (ValueError, TypeError) as exc:
                error = _invalid(entry, str(exc), raw_code)
                if diagnostic:
                    raise error from exc
                raise error
            try:
                previous = symbol_seen.get(symbol)
            except TypeError:
                previous = next(
                    (index for index, item in enumerate(normalized) if item[0] == symbol),
                    None,
                )
            if previous is not None:
                raise CodeTableError(
                    DiagnosticCode.DUPLICATE_SYMBOL,
                    f"symbol {symbol!r} already appears at entry {previous}",
                    stop=DiagnosticLocation(entry=entry, path=code, code=code),
                    conflict=DiagnosticLocation(
                        entry=previous,
                        path=codes_hint.get(previous),
                        code=codes_hint.get(previous, code),
                    ),
                    entry_index=entry,
                    conflict_index=previous,
                    symbol=symbol,
                )
            codes_hint[entry] = code
            conflict = _insert(nodes, code, entry, codes_hint)
            if conflict is not None:
                previous, existing_code, incoming_path = conflict
                common = 0
                for left, right in zip(existing_code, code):
                    if left != right:
                        break
                    common += 1
                common_path = code[:common]
                raise CodeTableError(
                    DiagnosticCode.CODEWORD_CONFLICT,
                    (
                        f"codeword {code!r} conflicts with {existing_code!r} "
                        f"from entry {previous}"
                    ),
                    stop=DiagnosticLocation(entry=entry, path=incoming_path, code=code),
                    conflict=DiagnosticLocation(
                        entry=previous,
                        path=existing_code,
                        code=existing_code,
                    ),
                    entry_index=entry,
                    conflict_index=previous,
                    details={
                        "common_path": common_path,
                        "existing_code": existing_code,
                        "incoming_code": code,
                    },
                )
            normalized.append((symbol, code))
            codes[entry] = symbol
            symbols[code] = symbol
            try:
                symbol_seen[symbol] = entry
            except TypeError:
                pass

        if require_complete:
            gap = _find_gap(nodes)
            if gap is not None:
                raise CodeTableError(
                    DiagnosticCode.INCOMPLETE_CODE_TABLE,
                    f"code table has no codeword for path {gap!r}",
                    stop=DiagnosticLocation(entry=len(normalized), path=gap),
                    conflict=DiagnosticLocation(path=gap),
                    entry_index=len(normalized),
                    details={"missing_path": gap},
                )

        self.entries = tuple(normalized)
        self._codes = codes
        self._symbols = symbols
        try:
            self._encode_lookup = {symbol: code for symbol, code in normalized}
            self._encode_values = {
                symbol: (int(code, 2), len(code)) for symbol, code in normalized
            }
        except TypeError:
            self._encode_lookup = {}
            self._encode_values = {}
        self._nodes = nodes
        self._trie0 = tuple(node.children[0] for node in nodes)
        self._trie1 = tuple(node.children[1] for node in nodes)
        self._trie_terminal = tuple(node.terminal for node in nodes)
        self._trie_symbol = tuple(
            None if entry is None else normalized[entry][0]
            for entry in self._trie_terminal
        )
        self._max_len = max(len(code) for _, code in normalized)
        self._min_len = min(len(code) for _, code in normalized)
        self.require_complete = require_complete
        self._fixed = self._max_len == self._min_len
        self._fixed_lookup: dict[int, Any] | None = None
        self._identity8 = self._fixed and self._max_len == 8 and all(
            isinstance(symbol, int)
            and not isinstance(symbol, bool)
            and symbol == int(code, 2)
            for symbol, code in normalized
        )
        if self._fixed and self._max_len <= 24:
            self._fixed_lookup = {
                int(code, 2): symbol for symbol, code in normalized
            }

    @classmethod
    def load(
        cls,
        entries: Any,
        *,
        require_complete: bool = True,
        diagnostic: bool = True,
    ) -> "CodeTable":
        return cls(entries, require_complete=require_complete, diagnostic=diagnostic)

    from_entries = load

    @property
    def max_code_length(self) -> int:
        return self._max_len

    @property
    def min_code_length(self) -> int:
        return self._min_len

    @property
    def is_fixed_length(self) -> bool:
        return self._fixed

    @property
    def code_to_symbol(self) -> Mapping[str, Any]:
        return self._symbols

    @property
    def symbol_to_code(self) -> dict[Any, str]:
        return {symbol: code for symbol, code in self.entries}

    def encode_symbol(self, symbol: Any) -> str:
        try:
            return self._encode_lookup[symbol]
        except (KeyError, TypeError) as exc:
            raise ValueError(f"symbol is not present in the table: {symbol!r}") from exc

    def encode(self, symbols: Any) -> bytes:
        from .codec import encode_symbols

        return encode_symbols(self, symbols)

    def decode(
        self,
        payload: bytes,
        *,
        symbol_count: int | None = None,
        as_bytes: bool = True,
    ) -> bytes | list[Any]:
        from .codec import decode_payload

        return decode_payload(
            self,
            payload,
            symbol_count=symbol_count,
            as_bytes=as_bytes,
        )

    def __len__(self) -> int:
        return len(self.entries)

    def __iter__(self) -> Iterator[tuple[Any, str]]:
        return iter(self.entries)

    def __repr__(self) -> str:
        return f"CodeTable({len(self.entries)} entries, max_len={self._max_len})"

    def diagnostic_report(self) -> TableReport:
        return TableReport(entries=len(self.entries))

    @property
    def report(self) -> TableReport:
        return self.diagnostic_report()

    @property
    def ok(self) -> bool:
        return True

    @property
    def errors(self) -> tuple[Any, ...]:
        return ()

    @property
    def codebook(self) -> Mapping[str, Any]:
        return self._symbols

    @property
    def codewords(self) -> tuple[str, ...]:
        return tuple(code for _, code in self.entries)


def inspect_code_table(
    entries: Any,
    *,
    require_complete: bool = True,
) -> TableReport:
    """Load a table without raising; always return a diagnostic report."""

    try:
        table = CodeTable(
            entries,
            require_complete=require_complete,
            diagnostic=True,
        )
    except CodeTableError as error:
        return TableReport(
            entries=error.entry_index if error.entry_index is not None else 0,
            errors=[error.diagnostic],
        )
    return table.diagnostic_report()


def load_code_table(
    entries: Any,
    *,
    require_complete: bool = True,
    diagnostic: bool = True,
) -> CodeTable:
    return CodeTable(
        entries,
        require_complete=require_complete,
        diagnostic=diagnostic,
    )


def try_load_code_table(
    entries: Any,
    *,
    require_complete: bool = True,
) -> tuple[CodeTable | None, TableReport]:
    report = inspect_code_table(entries, require_complete=require_complete)
    if not report.ok:
        return None, report
    table = CodeTable(entries, require_complete=require_complete)
    return table, report


load_table = load_code_table
inspect_table = inspect_code_table
load_diagnostic_code_table = load_code_table
diagnose_code_table = inspect_code_table

