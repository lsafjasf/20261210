"""Compatibility entry points for diagnostic code-table loading."""

from __future__ import annotations

from typing import Any

from .errors import CodeTableError, TableReport
from .table import (
    CodeTable,
    inspect_code_table,
    load_code_table,
    try_load_code_table,
)


class CodeTableLoader:
    """Small facade around the functional loader API."""

    def __init__(self, *, require_complete: bool = True) -> None:
        self.require_complete = require_complete

    def load(self, entries: Any) -> CodeTable:
        return load_code_table(
            entries, require_complete=self.require_complete
        )

    def inspect(self, entries: Any) -> TableReport:
        return inspect_code_table(
            entries, require_complete=self.require_complete
        )

    def try_load(self, entries: Any) -> tuple[CodeTable | None, TableReport]:
        return try_load_code_table(
            entries, require_complete=self.require_complete
        )


DiagnosticCodeTable = CodeTable
load_diagnostic_code_table = load_code_table
diagnose_code_table = inspect_code_table

__all__ = [
    "CodeTable",
    "CodeTableLoader",
    "CodeTableError",
    "DiagnosticCodeTable",
    "TableReport",
    "diagnose_code_table",
    "inspect_code_table",
    "load_code_table",
    "load_diagnostic_code_table",
    "try_load_code_table",
]
