"""Configuration model for synthetic event generation."""

import math
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path

from streaming_platform.env import load_env_mapping
from streaming_platform.events import SUPPORTED_EVENT_TYPES
from streaming_platform.logging_utils import parse_log_level


def validate_generator_inputs(
    count: int,
    interval: float,
    event_types: Sequence[str],
    output_path: Path | None = None,
) -> tuple[str, ...]:
    """Validate generator inputs and return normalized event types."""
    if isinstance(count, bool) or not isinstance(count, int) or count < 0:
        raise ValueError("count must be a non-negative integer")
    if isinstance(interval, bool) or not math.isfinite(interval) or interval < 0:
        raise ValueError("interval must be a finite non-negative number")

    normalized_types = tuple(event_types)
    if not normalized_types:
        raise ValueError("event_types must not be empty")
    unsupported = [item for item in normalized_types if item not in SUPPORTED_EVENT_TYPES]
    if unsupported:
        supported = ", ".join(SUPPORTED_EVENT_TYPES)
        raise ValueError(f"Unsupported event types {unsupported!r}; expected one of: {supported}")

    if output_path is not None:
        if not str(output_path).strip():
            raise ValueError("output_path must not be empty")
        if output_path.exists() and output_path.is_dir():
            raise ValueError(f"output_path points to an existing directory: {output_path}")

    return normalized_types


def parse_event_types(raw: str) -> tuple[str, ...]:
    """Parse a comma-separated event type list (or 'all') into a tuple."""
    stripped = raw.strip()
    if stripped.lower() == "all":
        return SUPPORTED_EVENT_TYPES
    return tuple(part.strip() for part in raw.split(",") if part.strip())


def _parse_int(value: str, name: str) -> int:
    try:
        return int(value)
    except ValueError as exc:
        raise ValueError(f"{name} must be an integer, got {value!r}") from exc


def _parse_float(value: str, name: str) -> float:
    try:
        return float(value)
    except ValueError as exc:
        raise ValueError(f"{name} must be a number, got {value!r}") from exc


@dataclass(frozen=True)
class GeneratorConfig:
    """Immutable configuration controlling synthetic event generation."""

    count: int = 5
    interval: float = 0.0
    seed: int | None = None
    event_types: tuple[str, ...] = ("purchase",)
    output_path: Path | None = None
    log_level: str = "WARNING"

    def __post_init__(self) -> None:
        normalized_types = validate_generator_inputs(
            count=self.count,
            interval=self.interval,
            event_types=self.event_types,
            output_path=self.output_path,
        )
        normalized_level = parse_log_level(self.log_level)
        object.__setattr__(self, "event_types", normalized_types)
        object.__setattr__(self, "log_level", normalized_level)

    @classmethod
    def from_env(cls, environ: Mapping[str, str] | None = None) -> "GeneratorConfig":
        """Build a GeneratorConfig from environment variables (or local .env) with defaults."""
        env = load_env_mapping(environ)
        defaults = cls()

        raw_count = env.get("GENERATOR_COUNT", "").strip()
        count = _parse_int(raw_count, "GENERATOR_COUNT") if raw_count else defaults.count

        raw_interval = env.get("GENERATOR_INTERVAL", "").strip()
        interval = (
            _parse_float(raw_interval, "GENERATOR_INTERVAL") if raw_interval else defaults.interval
        )

        raw_seed = env.get("GENERATOR_SEED", "").strip()
        seed = _parse_int(raw_seed, "GENERATOR_SEED") if raw_seed else defaults.seed

        raw_types = env.get("GENERATOR_EVENT_TYPES")
        event_types = (
            parse_event_types(raw_types) if raw_types is not None else defaults.event_types
        )

        raw_output = env.get("GENERATOR_OUTPUT_PATH", "").strip()
        output_path = Path(raw_output) if raw_output else defaults.output_path

        raw_log_level = env.get("LOG_LEVEL", "").strip()
        log_level = parse_log_level(raw_log_level) if raw_log_level else defaults.log_level

        return cls(
            count=count,
            interval=interval,
            seed=seed,
            event_types=event_types,
            output_path=output_path,
            log_level=log_level,
        )
