"""Synthetic event schema and factory."""
from collections.abc import Callable
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from random import Random
from uuid import UUID, uuid4

Clock = Callable[[], datetime]


@dataclass(frozen=True)
class PurchaseEvent:
    event_id: str
    event_type: str
    user_id: int
    amount: int
    timestamp: str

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


def make_purchase_event(
    rng: Random | None = None,
    clock: Clock | None = None,
) -> PurchaseEvent:
    """Create a synthetic purchase event with optional deterministic RNG and clock."""
    value_rng = rng if rng is not None else Random()
    return PurchaseEvent(
        event_id=_next_event_id(rng),
        event_type="purchase",
        user_id=value_rng.randint(1, 1000),
        amount=value_rng.randint(10, 500),
        timestamp=_format_timestamp(clock),
    )
