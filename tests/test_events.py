import json
from dataclasses import FrozenInstanceError
from datetime import UTC, datetime, timedelta
from random import Random
from uuid import UUID

import pytest

from streaming_platform.events import (
    CLICK_ELEMENTS,
    CLICK_PAGES,
    EVENT_PAGES,
    SCHEMA_VERSION,
    SUPPORTED_EVENT_TYPES,
    ClickEvent,
    PurchaseEvent,
    ViewEvent,
    make_click_event,
    make_event,
    make_purchase_event,
    make_view_event,
)


def test_purchase_serializes_expected_contract():
    fields = {
        "event_id": "6ed9e2dd-0608-4547-bfba-08400cc95d5a",
        "event_type": "purchase",
        "user_id": 42,
        "amount": 150,
        "timestamp": "2026-01-01T00:00:00+00:00",
        "schema_version": SCHEMA_VERSION,
    }
    event = PurchaseEvent(**fields)

    assert event.to_dict() == fields
    assert json.loads(json.dumps(event.to_dict())) == fields


def test_purchase_event_is_immutable():
    event = make_purchase_event(Random(7))

    with pytest.raises(FrozenInstanceError):
        event.amount = 0


def test_serialized_dictionary_is_independent_of_event():
    event = make_purchase_event(Random(7))
    original_amount = event.amount
    serialized = event.to_dict()
    serialized["amount"] = 0

    assert event.amount == original_amount
    assert event.to_dict()["amount"] == original_amount


@pytest.mark.parametrize("seed", [0, 7, 42])
def test_factory_creates_purchase_fields_in_range(seed):
    event = make_purchase_event(Random(seed))

    assert isinstance(event, PurchaseEvent)
    assert event.event_type == "purchase"
    assert type(event.user_id) is int
    assert 1 <= event.user_id <= 1000
    assert type(event.amount) is int
    assert 10 <= event.amount <= 500


def test_factory_assigns_unique_uuid4_identifiers():
    events = [make_purchase_event() for _ in range(20)]
    identifiers = [UUID(event.event_id) for event in events]

    assert all(identifier.version == 4 for identifier in identifiers)
    assert len(set(identifiers)) == len(events)


def test_factory_records_current_utc_timestamp():
    before = datetime.now(UTC)
    event = make_purchase_event()
    after = datetime.now(UTC)
    timestamp = datetime.fromisoformat(event.timestamp)

    assert timestamp.utcoffset() == timedelta(0)
    assert before <= timestamp <= after


def test_seeded_factory_produces_reproducible_uuid4_and_values():
    fixed_time = datetime(2026, 1, 1, 12, 0, tzinfo=UTC)
    first = make_purchase_event(Random(42), clock=lambda: fixed_time)
    second = make_purchase_event(Random(42), clock=lambda: fixed_time)

    assert first == second
    assert UUID(first.event_id).version == 4
    assert first.timestamp == "2026-01-01T12:00:00+00:00"


def test_factory_rejects_naive_clock_datetime():
    naive_time = datetime(2026, 1, 1, 12, 0)

    with pytest.raises(ValueError, match="timezone-aware"):
        make_purchase_event(Random(1), clock=lambda: naive_time)


def test_make_event_dispatches_supported_and_rejects_unknown_types():
    assert SUPPORTED_EVENT_TYPES == ("purchase", "click", "view")
    assert isinstance(make_event("purchase", Random(7)), PurchaseEvent)
    assert isinstance(make_event("click", Random(7)), ClickEvent)
    assert isinstance(make_event("view", Random(7)), ViewEvent)

    with pytest.raises(ValueError, match="Unsupported event type"):
        make_event("refund")


def test_click_event_schema_and_factory():
    fixed_time = datetime(2026, 1, 1, 12, 0, tzinfo=UTC)
    event = make_click_event(Random(11), clock=lambda: fixed_time)

    assert isinstance(event, ClickEvent)
    assert event.event_type == "click"
    assert 1 <= event.user_id <= 1000
    assert event.page in CLICK_PAGES
    assert event.element in CLICK_ELEMENTS
    assert event.to_dict()["event_type"] == "click"
    with pytest.raises(FrozenInstanceError):
        event.page = "/other"


def test_view_event_schema_and_factory():
    fixed_time = datetime(2026, 1, 1, 12, 0, tzinfo=UTC)
    event = make_view_event(Random(13), clock=lambda: fixed_time)

    assert isinstance(event, ViewEvent)
    assert event.event_type == "view"
    assert 1 <= event.user_id <= 1000
    assert event.page in EVENT_PAGES
    assert 100 <= event.duration_ms <= 60_000
    assert event.to_dict()["event_type"] == "view"
    with pytest.raises(FrozenInstanceError):
        event.duration_ms = 0


@pytest.mark.parametrize("event_type", SUPPORTED_EVENT_TYPES)
def test_all_generated_events_include_schema_version(event_type):
    event = make_event(event_type, Random(7))

    assert event.schema_version == SCHEMA_VERSION
    assert event.to_dict()["schema_version"] == SCHEMA_VERSION
