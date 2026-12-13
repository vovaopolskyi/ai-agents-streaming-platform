"""NDJSON output writer for synthetic events."""

import json
import sys
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, TextIO


@dataclass
class EventCounters:
    """Tracks total and per-type counts for emitted events."""

    total: int = 0
    by_type: dict[str, int] = field(default_factory=dict)

    def record(self, event: Mapping[str, Any]) -> None:
        self.total += 1
        event_type = str(event.get("event_type", "unknown"))
        self.by_type[event_type] = self.by_type.get(event_type, 0) + 1

    def to_dict(self) -> dict[str, Any]:
        return {"total": self.total, "by_type": dict(self.by_type)}


def _write_stream(
    events: Iterable[Mapping[str, Any]],
    stream: TextIO,
    counters: EventCounters | None = None,
) -> int:
    count = 0
    for event in events:
        stream.write(json.dumps(event) + "\n")
        if counters is not None:
            counters.record(event)
        count += 1
    stream.flush()
    return count


def write_ndjson(
    events: Iterable[Mapping[str, Any]],
    destination: Path | str | TextIO | None = None,
    counters: EventCounters | None = None,
) -> int:
    """Write event mappings as newline-delimited JSON and return the written count."""
    if destination is None:
        return _write_stream(events, sys.stdout, counters=counters)
    if isinstance(destination, (Path, str)):
        path = Path(destination)
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open("w", encoding="utf-8", newline="\n") as handle:
            return _write_stream(events, handle, counters=counters)
    return _write_stream(events, destination, counters=counters)
