"""Per-stream budgets for expansion ratio and terminator length."""

from __future__ import annotations

from fractions import Fraction
from numbers import Rational

from .errors import BudgetViolation

RatioInput = int | float | Fraction | tuple[int, int] | None


def normalize_ratio(value: RatioInput) -> Fraction | None:
    """Normalize a caller ratio to an exact positive rational.

    Floats are interpreted through their decimal spelling (for example
    ``1.4`` becomes ``7/5``), so acceptance thresholds such as ``1.4`` are
    not affected by binary floating-point rounding.
    """
    if value is None:
        return None
    if isinstance(value, Fraction):
        ratio = value
    elif isinstance(value, bool):
        ratio = Fraction(int(value))
    elif isinstance(value, int):
        ratio = Fraction(value)
    elif isinstance(value, float):
        ratio = Fraction(str(value))
    elif isinstance(value, tuple) and len(value) == 2:
        numerator, denominator = value
        ratio = Fraction(int(numerator), int(denominator))
    elif isinstance(value, Rational):
        ratio = Fraction(value.numerator, value.denominator)
    else:
        raise TypeError("max_expansion_ratio must be a number or (numerator, denominator)")
    if ratio <= 0:
        raise ValueError("max_expansion_ratio must be positive")
    return ratio


class StreamBudget:
    """Policy for one RLE stream.

    Parameters
    ----------
    max_expansion_ratio:
        Maximum ``decoded_bytes / encoded_bytes``.  ``None`` disables the
        ratio check; ``128`` is sufficient for the one-byte count grammar.
    max_terminator_length:
        Maximum number of consecutive zero count markers at the terminal
        terminator run.  The canonical encoder emits one marker.
    max_output_bytes:
        Optional absolute decoded-byte ceiling.  This is a secondary safety
        valve for callers that do not know the encoded length in advance.
    """

    def __init__(
        self,
        max_expansion_ratio: RatioInput = 128,
        max_terminator_length: int | None = 1,
        *,
        max_output_bytes: int | None = None,
    ) -> None:
        self.max_expansion_ratio = normalize_ratio(max_expansion_ratio)
        if max_terminator_length is None:
            self.max_terminator_length = None
        else:
            self.max_terminator_length = int(max_terminator_length)
            if self.max_terminator_length < 0:
                raise ValueError("max_terminator_length must be non-negative")
        if max_output_bytes is not None and int(max_output_bytes) < 0:
            raise ValueError("max_output_bytes must be non-negative")
        self.max_output_bytes = None if max_output_bytes is None else int(max_output_bytes)

    @classmethod
    def strict(cls) -> "StreamBudget":
        """Canonical-format policy: one terminator, no ratio ceiling."""
        return cls(None, 1)

    def output_ceiling(self, encoded_size: int | None) -> int | None:
        """Return the largest permitted decoded byte count."""
        ceilings: list[int] = []
        if self.max_output_bytes is not None:
            ceilings.append(self.max_output_bytes)
        if self.max_expansion_ratio is not None and encoded_size is not None:
            encoded_size = int(encoded_size)
            if encoded_size < 0:
                raise ValueError("encoded_size must be non-negative")
            ratio = self.max_expansion_ratio
            ceilings.append(encoded_size * ratio.numerator // ratio.denominator)
        return min(ceilings) if ceilings else None

    def check_output(
        self,
        decoded_bytes: int,
        encoded_size: int | None,
        offset: int | None = None,
    ) -> None:
        ceiling = self.output_ceiling(encoded_size)
        if ceiling is not None and decoded_bytes > ceiling:
            ratio = self.max_expansion_ratio
            actual: int | float = decoded_bytes
            limit: int | float = ceiling
            reason = "output_bytes"
            if ratio is not None and encoded_size is not None:
                actual = decoded_bytes / encoded_size if encoded_size else float("inf")
                limit = float(ratio)
                reason = "expansion_ratio"
            from .errors import BudgetExceededError

            raise BudgetExceededError(
                BudgetViolation(reason, actual, limit, offset),
                extra={"decoded_bytes": decoded_bytes, "ceiling_bytes": ceiling},
            )

    def check_terminator(self, run_length: int, offset: int) -> None:
        limit = self.max_terminator_length
        if limit is not None and run_length > limit:
            from .errors import BudgetExceededError

            raise BudgetExceededError(
                BudgetViolation("terminator_length", run_length, limit, offset)
            )

    def to_dict(self) -> dict[str, object]:
        return {
            "max_expansion_ratio": (
                None
                if self.max_expansion_ratio is None
                else f"{self.max_expansion_ratio.numerator}/{self.max_expansion_ratio.denominator}"
            ),
            "max_terminator_length": self.max_terminator_length,
            "max_output_bytes": self.max_output_bytes,
        }
