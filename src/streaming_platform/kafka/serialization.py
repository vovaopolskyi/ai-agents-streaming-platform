"""Deterministic JSON serialization and partition-key encoding for Kafka events."""

import json
from collections.abc import Mapping
from typing import Any

from streaming_platform.events import StreamEvent
from streaming_platform.validation import EventValidationError, parse_event


def _to_mapping(event: StreamEvent | Mapping[str, Any]) -> Mapping[str, Any]:
    return event if isinstance(event, Mapping) else event.to_dict()


def serialize_event(event: StreamEvent | Mapping[str, Any]) -> bytes:
    """Validate and serialize an event into canonical UTF-8 JSON bytes."""
    validated = parse_event(_to_mapping(event))
    return json.dumps(
        validated.to_dict(),
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
    ).encode("utf-8")


def serialize_key(event: StreamEvent | Mapping[str, Any]) -> bytes:
    """Extract and encode user_id as a deterministic UTF-8 partition key."""
    payload = _to_mapping(event)
    user_id = payload.get("user_id")
    if isinstance(user_id, bool) or not isinstance(user_id, int) or user_id < 1:
        raise EventValidationError("Event 'user_id' must be a positive integer for partition key")
    return str(user_id).encode("utf-8")


def deserialize_event(raw: bytes | str) -> StreamEvent:
    """Decode UTF-8 Kafka payload bytes/string and validate against the event contract."""
    if isinstance(raw, bytes):
        try:
            text = raw.decode("utf-8")
        except UnicodeDecodeError as exc:
            raise EventValidationError("Kafka message payload is not valid UTF-8") from exc
    elif isinstance(raw, str):
        text = raw
    else:
        raise EventValidationError(f"Expected bytes or str, got {type(raw).__name__}")
    return parse_event(text)
