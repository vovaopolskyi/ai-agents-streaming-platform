"""Runtime parsing and schema validation for synthetic events."""

import json
from collections.abc import Mapping
from datetime import UTC, datetime
from typing import Any
from uuid import UUID

from streaming_platform.events import (
    SCHEMA_VERSION,
    SUPPORTED_EVENT_TYPES,
    ClickEvent,
    PurchaseEvent,
    StreamEvent,
    ViewEvent,
)


class EventValidationError(ValueError):
    """Raised when a raw event payload violates the streaming event contract."""


COMMON_REQUIRED_FIELDS = ("event_id", "event_type", "user_id", "timestamp", "schema_version")
TYPE_REQUIRED_FIELDS: dict[str, tuple[str, ...]] = {
    "purchase": ("amount",),
    "click": ("page", "element"),
    "view": ("page", "duration_ms"),
}


def _require_present_fields(data: Mapping[str, Any], fields: tuple[str, ...]) -> None:
    missing = [field for field in fields if field not in data or data[field] is None]
    if missing:
        raise EventValidationError(f"Missing required field(s): {', '.join(missing)}")


def _load_mapping(raw: str | Mapping[str, Any]) -> Mapping[str, Any]:
    if isinstance(raw, str):
        try:
            decoded = json.loads(raw)
        except json.JSONDecodeError as exc:
            raise EventValidationError(f"Invalid JSON event payload: {exc.msg}") from exc
        if not isinstance(decoded, Mapping):
            raise EventValidationError("JSON event payload must decode to an object")
        return decoded
    if isinstance(raw, Mapping):
        return raw
    raise EventValidationError(f"Expected JSON string or mapping, got {type(raw).__name__}")


def _require_non_empty_str(data: Mapping[str, Any], field: str) -> str:
    value = data.get(field)
    if not isinstance(value, str) or not value.strip():
        raise EventValidationError(f"Field {field!r} must be a non-empty string")
    return value


def _require_int(data: Mapping[str, Any], field: str, *, min_value: int = 1) -> int:
    value = data.get(field)
    if isinstance(value, bool) or not isinstance(value, int):
        raise EventValidationError(f"Field {field!r} must be an integer")
    if value < min_value:
        raise EventValidationError(f"Field {field!r} must be >= {min_value}")
    return value


def _parse_uuid(value: str, field: str) -> str:
    try:
        UUID(value)
    except ValueError as exc:
        raise EventValidationError(f"Field {field!r} must be a valid UUID string") from exc
    return value


def _parse_timestamp(value: str, field: str) -> str:
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError as exc:
        raise EventValidationError(f"Field {field!r} must be a valid ISO 8601 timestamp") from exc
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise EventValidationError(f"Field {field!r} must include timezone information")
    return parsed.astimezone(UTC).isoformat()


def parse_event(raw: str | Mapping[str, Any]) -> StreamEvent:
    """Parse and validate a raw JSON string or dictionary into a typed StreamEvent."""
    data = _load_mapping(raw)
    _require_present_fields(data, COMMON_REQUIRED_FIELDS)

    event_type = _require_non_empty_str(data, "event_type")
    if event_type not in SUPPORTED_EVENT_TYPES:
        supported = ", ".join(SUPPORTED_EVENT_TYPES)
        raise EventValidationError(
            f"Unsupported event_type {event_type!r}; expected one of: {supported}"
        )

    _require_present_fields(data, TYPE_REQUIRED_FIELDS[event_type])

    schema_version = _require_non_empty_str(data, "schema_version")
    if schema_version != SCHEMA_VERSION:
        raise EventValidationError(
            f"Unsupported schema_version {schema_version!r}; expected {SCHEMA_VERSION!r}"
        )

    event_id = _parse_uuid(_require_non_empty_str(data, "event_id"), "event_id")
    user_id = _require_int(data, "user_id")
    timestamp = _parse_timestamp(_require_non_empty_str(data, "timestamp"), "timestamp")

    common = {
        "event_id": event_id,
        "event_type": event_type,
        "user_id": user_id,
        "timestamp": timestamp,
        "schema_version": schema_version,
    }

    if event_type == "purchase":
        return PurchaseEvent(**common, amount=_require_int(data, "amount", min_value=1))
    if event_type == "click":
        return ClickEvent(
            **common,
            page=_require_non_empty_str(data, "page"),
            element=_require_non_empty_str(data, "element"),
        )
    return ViewEvent(
        **common,
        page=_require_non_empty_str(data, "page"),
        duration_ms=_require_int(data, "duration_ms", min_value=0),
    )
