"""NDJSON output writer for synthetic events."""
import json
import sys
from collections.abc import Iterable, Mapping
from pathlib import Path
from typing import Any, TextIO


def _write_stream(events: Iterable[Mapping[str, Any]], stream: TextIO) -> int:
    count = 0
    for event in events:
        stream.write(json.dumps(event) + "\n")
        count += 1
    stream.flush()
    return count


def write_ndjson(
    events: Iterable[Mapping[str, Any]],
    destination: Path | str | TextIO | None = None,
) -> int:
    """Write event mappings as newline-delimited JSON and return the written count."""
    if destination is None:
        return _write_stream(events, sys.stdout)
    if isinstance(destination, (Path, str)):
        path = Path(destination)
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open("w", encoding="utf-8", newline="\n") as handle:
            return _write_stream(events, handle)
    return _write_stream(events, destination)
