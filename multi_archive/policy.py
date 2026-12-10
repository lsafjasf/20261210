"""Task level resource quota policy for multi-level archives."""

from dataclasses import asdict, dataclass

from .errors import QuotaExceededError

DEFAULT_CHUNK_SIZE = 128 * 1024
DEFAULT_MAX_DEPTH = 8
DEFAULT_MEMORY_LIMIT = 512 * 1024 * 1024
DEFAULT_OUTPUT_LIMIT = 512 * 1024 * 1024
DEFAULT_TEMP_RATIO = 0.2


@dataclass
class QuotaConfig:
    """Resource limits that apply to a single archive task."""

    chunk_size: int = DEFAULT_CHUNK_SIZE
    max_depth: int = DEFAULT_MAX_DEPTH
    max_output_bytes: int = DEFAULT_OUTPUT_LIMIT
    max_temp_bytes: int | None = None
    memory_limit_bytes: int = DEFAULT_MEMORY_LIMIT
    poll_interval_seconds: float = 0.01
    rate_limit_bytes_per_second: int | None = None
    schedule_yield_every_chunks: int = 0
    temp_ratio: float = DEFAULT_TEMP_RATIO

    def to_dict(self):
        return asdict(self)

    @classmethod
    def from_dict(cls, data):
        if data is None:
            return cls()
        allowed = {field.name for field in cls.__dataclass_fields__.values()}
        unknown = set(data) - allowed
        if unknown:
            raise ValueError(f"unknown quota config keys: {sorted(unknown)}")
        return cls(**data)

    def validate(self):
        if self.chunk_size <= 0:
            raise ValueError("chunk_size must be positive")
        if self.max_depth <= 0:
            raise ValueError("max_depth must be positive")
        if self.max_output_bytes is not None and self.max_output_bytes <= 0:
            raise ValueError("max_output_bytes must be positive")
        if self.memory_limit_bytes <= 0:
            raise ValueError("memory_limit_bytes must be positive")
        if not 0 < self.temp_ratio <= 1:
            raise ValueError("temp_ratio must be within (0, 1]")
        if self.poll_interval_seconds < 0:
            raise ValueError("poll_interval_seconds must be non-negative")
        if (self.rate_limit_bytes_per_second is not None
                and self.rate_limit_bytes_per_second <= 0):
            raise ValueError("rate_limit_bytes_per_second must be positive")
        if self.schedule_yield_every_chunks < 0:
            raise ValueError("schedule_yield_every_chunks must be non-negative")
        if self.max_temp_bytes is not None and self.max_temp_bytes <= 0:
            raise ValueError("max_temp_bytes must be positive")

    def temp_limit_for_source(self, source_bytes):
        """Resolve the effective temporary space ceiling for a task."""
        ratio_limit = int(source_bytes * self.temp_ratio)
        if self.max_temp_bytes is None:
            return ratio_limit
        return min(ratio_limit, self.max_temp_bytes)

    def temp_limit_for(self, source_bytes):
        """Backward-compatible alias for ``temp_limit_for_source``."""
        return self.temp_limit_for_source(source_bytes)

    def check_depth(self, depth):
        if depth > self.max_depth:
            raise QuotaExceededError(
                "nesting_depth",
                self.max_depth,
                depth,
                f"nesting depth {depth} exceeds limit {self.max_depth}",
            )

    def check_output(self, cumulative_bytes):
        if self.max_output_bytes is None:
            return
        if cumulative_bytes > self.max_output_bytes:
            raise QuotaExceededError(
                "cumulative_output_bytes",
                self.max_output_bytes,
                cumulative_bytes,
                f"cumulative output {cumulative_bytes} bytes exceeds limit "
                f"{self.max_output_bytes} bytes",
            )
