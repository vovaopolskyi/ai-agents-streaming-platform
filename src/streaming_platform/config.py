"""Configuration model for synthetic event generation."""
import os
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path

from streaming_platform.events import SUPPORTED_EVENT_TYPES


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

    @classmethod
    def from_env(cls, environ: Mapping[str, str] | None = None) -> "GeneratorConfig":
        """Build a GeneratorConfig from environment variables with defaults."""
        env = os.environ if environ is None else environ
        defaults = cls()

        raw_count = env.get("GENERATOR_COUNT", "").strip()
        count = _parse_int(raw_count, "GENERATOR_COUNT") if raw_count else defaults.count

        raw_interval = env.get("GENERATOR_INTERVAL", "").strip()
        interval = (
            _parse_float(raw_interval, "GENERATOR_INTERVAL")
            if raw_interval
            else defaults.interval
        )

        raw_seed = env.get("GENERATOR_SEED", "").strip()
        seed = _parse_int(raw_seed, "GENERATOR_SEED") if raw_seed else defaults.seed

        raw_types = env.get("GENERATOR_EVENT_TYPES")
        event_types = (
            parse_event_types(raw_types) if raw_types is not None else defaults.event_types
        )

        raw_output = env.get("GENERATOR_OUTPUT_PATH", "").strip()
        output_path = Path(raw_output) if raw_output else defaults.output_path

        return cls(
            count=count,
            interval=interval,
            seed=seed,
            event_types=event_types,
            output_path=output_path,
        )
