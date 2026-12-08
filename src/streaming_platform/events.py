"""Synthetic event schema and factory."""
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from random import Random
from uuid import uuid4


@dataclass(frozen=True)
class PurchaseEvent:
    event_id: str
    event_type: str
    user_id: int
    amount: int
    timestamp: str

    def to_dict(self) -> dict:
        return asdict(self)


def make_purchase_event(rng: Random | None = None) -> PurchaseEvent:
    rng = rng or Random()
    return PurchaseEvent(
        event_id=str(uuid4()),
        event_type="purchase",
        user_id=rng.randint(1, 1000),
        amount=rng.randint(10, 500),
        timestamp=datetime.now(UTC).isoformat(),
    )
