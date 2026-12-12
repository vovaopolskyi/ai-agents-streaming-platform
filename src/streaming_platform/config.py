"""Configuration model for synthetic event generation."""
from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class GeneratorConfig:
    """Immutable configuration controlling synthetic event generation."""

    count: int = 5
    interval: float = 0.0
    seed: int | None = None
    event_types: tuple[str, ...] = ("purchase",)
    output_path: Path | None = None
