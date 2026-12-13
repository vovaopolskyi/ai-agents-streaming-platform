import json
from pathlib import Path
from random import Random

import pytest

from streaming_platform.events import (
    ClickEvent,
    PurchaseEvent,
    ViewEvent,
    make_click_event,
    make_purchase_event,
    make_view_event,
)
from streaming_platform.validation import EventValidationError, parse_event


def test_parse_event_accepts_all_supported_event_dicts():
    purchase = make_purchase_event(Random(1))
    click = make_click_event(Random(2))
    view = make_view_event(Random(3))

    assert parse_event(purchase.to_dict()) == purchase
    assert isinstance(parse_event(purchase.to_dict()), PurchaseEvent)
    assert parse_event(click.to_dict()) == click
    assert isinstance(parse_event(click.to_dict()), ClickEvent)
    assert parse_event(view.to_dict()) == view
    assert isinstance(parse_event(view.to_dict()), ViewEvent)


def test_parse_event_accepts_json_string():
    purchase = make_purchase_event(Random(7))
    parsed = parse_event(json.dumps(purchase.to_dict()))

    assert parsed == purchase


@pytest.mark.parametrize(
    ("raw", "message"),
    [
        ("{not-json", "Invalid JSON event payload"),
        ("[1, 2, 3]", "must decode to an object"),
        (123, "Expected JSON string or mapping"),
    ],
)
def test_parse_event_rejects_malformed_input(raw, message):
    with pytest.raises(EventValidationError, match=message):
        parse_event(raw)


def test_parse_event_rejects_unsupported_type_and_schema_version():
    payload = make_purchase_event(Random(1)).to_dict()

    with pytest.raises(EventValidationError, match="Unsupported event_type"):
        parse_event({**payload, "event_type": "refund"})

    with pytest.raises(EventValidationError, match="Unsupported schema_version"):
        parse_event({**payload, "schema_version": "2.0"})


@pytest.mark.parametrize(
    ("factory", "missing_field"),
    [
        (make_purchase_event, "event_id"),
        (make_purchase_event, "event_type"),
        (make_purchase_event, "user_id"),
        (make_purchase_event, "timestamp"),
        (make_purchase_event, "schema_version"),
        (make_purchase_event, "amount"),
        (make_click_event, "page"),
        (make_click_event, "element"),
        (make_view_event, "page"),
        (make_view_event, "duration_ms"),
    ],
)
def test_parse_event_rejects_missing_or_null_required_fields(factory, missing_field):
    payload = factory(Random(5)).to_dict()

    without_key = {key: value for key, value in payload.items() if key != missing_field}
    with pytest.raises(
        EventValidationError, match=f"Missing required field\\(s\\): {missing_field}"
    ):
        parse_event(without_key)

    with_null = {**payload, missing_field: None}
    with pytest.raises(
        EventValidationError, match=f"Missing required field\\(s\\): {missing_field}"
    ):
        parse_event(with_null)


def test_parse_event_reports_all_missing_common_fields_together():
    with pytest.raises(EventValidationError, match="event_id, event_type, user_id"):
        parse_event({})


@pytest.mark.parametrize("bad_amount", [0, -10, True, False, 19.99, "100", float("nan")])
def test_parse_event_rejects_invalid_purchase_amount(bad_amount):
    payload = make_purchase_event(Random(7)).to_dict()
    with pytest.raises(EventValidationError, match="'amount'"):
        parse_event({**payload, "amount": bad_amount})


@pytest.mark.parametrize("bad_user_id", [0, -1, True, 1.5, "42"])
def test_parse_event_rejects_invalid_user_id(bad_user_id):
    payload = make_purchase_event(Random(7)).to_dict()
    with pytest.raises(EventValidationError, match="'user_id'"):
        parse_event({**payload, "user_id": bad_user_id})


@pytest.mark.parametrize("bad_duration", [-1, True, 12.5, "250"])
def test_parse_event_rejects_invalid_view_duration(bad_duration):
    payload = make_view_event(Random(7)).to_dict()
    with pytest.raises(EventValidationError, match="'duration_ms'"):
        parse_event({**payload, "duration_ms": bad_duration})


@pytest.mark.parametrize(
    ("raw_ts", "expected_utc"),
    [
        ("2026-01-01T12:00:00+00:00", "2026-01-01T12:00:00+00:00"),
        ("2026-01-01T12:00:00Z", "2026-01-01T12:00:00+00:00"),
        ("2026-01-01T14:00:00+02:00", "2026-01-01T12:00:00+00:00"),
    ],
)
def test_parse_event_normalizes_valid_timezone_aware_timestamps(raw_ts, expected_utc):
    payload = make_purchase_event(Random(7)).to_dict()
    parsed = parse_event({**payload, "timestamp": raw_ts})

    assert parsed.timestamp == expected_utc


@pytest.mark.parametrize(
    ("bad_ts", "message"),
    [
        ("2026-01-01T12:00:00", "timezone information"),
        ("2026-01-01", "timezone information"),
        ("not-a-timestamp", "valid ISO 8601 timestamp"),
        ("   ", "non-empty string"),
        (1700000000, "non-empty string"),
    ],
)
def test_parse_event_rejects_invalid_timestamps(bad_ts, message):
    payload = make_purchase_event(Random(7)).to_dict()
    with pytest.raises(EventValidationError, match=message):
        parse_event({**payload, "timestamp": bad_ts})


def test_valid_event_fixtures_parse_successfully():
    fixture_path = Path(__file__).parent / "fixtures" / "valid_events.json"
    fixtures = json.loads(fixture_path.read_text(encoding="utf-8"))

    parsed = [parse_event(item) for item in fixtures]

    assert [event.event_type for event in parsed] == ["purchase", "click", "view"]
    assert all(event.timestamp.endswith("+00:00") for event in parsed)


def test_invalid_event_fixtures_raise_validation_error():
    fixture_path = Path(__file__).parent / "fixtures" / "invalid_events.json"
    cases = json.loads(fixture_path.read_text(encoding="utf-8"))

    assert cases
    for case in cases:
        with pytest.raises(EventValidationError) as exc_info:
            parse_event(case["payload"])
        assert case["expected_error"] in str(exc_info.value), case["name"]
