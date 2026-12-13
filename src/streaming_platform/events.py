"""Synthetic event schema and factory."""

from collections.abc import Callable
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from random import Random
from typing import Protocol
from uuid import UUID, uuid4

Clock = Callable[[], datetime]
SCHEMA_VERSION = "1.0"


class StreamEvent(Protocol):
    """Protocol implemented by all generated synthetic events."""

    event_id: str
    event_type: str
    user_id: int
    timestamp: str
    schema_version: str

    def to_dict(self) -> dict: ...


EventFactory = Callable[[Random | None, Clock | None], StreamEvent]


EVENT_PAGES = ("/home", "/catalog", "/product", "/cart", "/checkout")
CLICK_PAGES = EVENT_PAGES
CLICK_ELEMENTS = ("buy_button", "nav_link", "search_bar", "banner", "add_to_cart")


@dataclass(frozen=True)
class PurchaseEvent:
    event_id: str
    event_type: str
    user_id: int
    amount: int
    timestamp: str
    schema_version: str = SCHEMA_VERSION

    def to_dict(self) -> dict:
        return asdict(self)


@dataclass(frozen=True)
class ClickEvent:
    event_id: str
    event_type: str
    user_id: int
    page: str
    element: str
    timestamp: str
    schema_version: str = SCHEMA_VERSION

    def to_dict(self) -> dict:
        return asdict(self)


@dataclass(frozen=True)
class ViewEvent:
    event_id: str
    event_type: str
    user_id: int
    page: str
    duration_ms: int
    timestamp: str
    schema_version: str = SCHEMA_VERSION

    def to_dict(self) -> dict:
        return asdict(self)


def _next_event_id(rng: Random | None) -> str:
    """Return a deterministic UUIDv4 when rng is supplied, or a random UUIDv4."""
    if rng is None:
        return str(uuid4())
    return str(UUID(int=rng.getrandbits(128), version=4))


def _format_timestamp(clock: Clock | None) -> str:
    """Return an ISO 8601 UTC timestamp string from clock or current UTC time."""
    now = clock() if clock is not None else datetime.now(UTC)
    if now.tzinfo is None:
        raise ValueError("clock must return a timezone-aware datetime")
    return now.astimezone(UTC).isoformat()


def _common_fields(
    event_type: str,
    rng: Random | None,
    clock: Clock | None,
) -> tuple[dict[str, str | int], Random]:
    """Build shared event fields and return them alongside the active RNG."""
    value_rng = rng if rng is not None else Random()
    fields: dict[str, str | int] = {
        "event_id": _next_event_id(rng),
        "event_type": event_type,
        "user_id": value_rng.randint(1, 1000),
        "timestamp": _format_timestamp(clock),
        "schema_version": SCHEMA_VERSION,
    }
    return fields, value_rng


def make_purchase_event(
    rng: Random | None = None,
    clock: Clock | None = None,
) -> PurchaseEvent:
    """Create a synthetic purchase event with optional deterministic RNG and clock."""
    common, value_rng = _common_fields("purchase", rng, clock)
    return PurchaseEvent(
        **common,
        amount=value_rng.randint(10, 500),
    )


def make_click_event(
    rng: Random | None = None,
    clock: Clock | None = None,
) -> ClickEvent:
    """Create a synthetic click event with optional deterministic RNG and clock."""
    common, value_rng = _common_fields("click", rng, clock)
    return ClickEvent(
        **common,
        page=value_rng.choice(EVENT_PAGES),
        element=value_rng.choice(CLICK_ELEMENTS),
    )


def make_view_event(
    rng: Random | None = None,
    clock: Clock | None = None,
) -> ViewEvent:
    """Create a synthetic page-view event with optional deterministic RNG and clock."""
    common, value_rng = _common_fields("view", rng, clock)
    return ViewEvent(
        **common,
        page=value_rng.choice(EVENT_PAGES),
        duration_ms=value_rng.randint(100, 60_000),
    )


EVENT_FACTORIES: dict[str, EventFactory] = {
    "purchase": make_purchase_event,
    "click": make_click_event,
    "view": make_view_event,
}
SUPPORTED_EVENT_TYPES: tuple[str, ...] = tuple(EVENT_FACTORIES)


def make_event(
    event_type: str,
    rng: Random | None = None,
    clock: Clock | None = None,
) -> StreamEvent:
    """Create a synthetic event for a supported event_type."""
    factory = EVENT_FACTORIES.get(event_type)
    if factory is None:
        supported = ", ".join(SUPPORTED_EVENT_TYPES)
        raise ValueError(f"Unsupported event type {event_type!r}; expected one of: {supported}")
    return factory(rng, clock)
