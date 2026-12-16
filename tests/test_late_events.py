import json
from datetime import datetime, timedelta
from pathlib import Path

from streaming_platform.validation import parse_event

FIXTURE_PATH = Path(__file__).parent / "fixtures" / "late_events.json"


def test_late_event_fixture_entries_are_contract_valid():
    entries = json.loads(FIXTURE_PATH.read_text(encoding="utf-8"))

    assert len(entries) == 5
    for entry in entries:
        parsed = parse_event(entry["event"])
        assert parsed.event_id == entry["event"]["event_id"]


def test_late_event_fixture_models_5s_bounded_out_of_order_watermark():
    entries = json.loads(FIXTURE_PATH.read_text(encoding="utf-8"))
    delay = timedelta(seconds=5)

    max_event_time: datetime | None = None
    accepted_into_10_00_window: list[str] = []
    dropped_late: list[str] = []

    window_start = datetime.fromisoformat("2026-12-01T10:00:00+00:00")
    window_end = datetime.fromisoformat("2026-12-01T10:01:00+00:00")

    for entry in entries:
        event = parse_event(entry["event"])
        ts = datetime.fromisoformat(event.timestamp)
        current_watermark = (max_event_time - delay) if max_event_time is not None else None

        is_late = current_watermark is not None and ts < current_watermark
        if is_late:
            dropped_late.append(entry["scenario"])
        elif window_start <= ts < window_end:
            accepted_into_10_00_window.append(entry["scenario"])

        if max_event_time is None or ts > max_event_time:
            max_event_time = ts

    assert accepted_into_10_00_window == [
        "on_time_initial",
        "advance_watermark_near_end",
        "out_of_order_within_5s_watermark",
    ]
    assert dropped_late == ["late_beyond_5s_watermark"]
