import io
import json

from streaming_platform.writer import EventCounters, write_ndjson


def test_write_ndjson_to_text_stream():
    stream = io.StringIO()
    events = [
        {"event_id": "1", "event_type": "purchase", "amount": 50},
        {"event_id": "2", "event_type": "click", "page": "/home"},
    ]

    written = write_ndjson(events, destination=stream)

    assert written == 2
    lines = stream.getvalue().splitlines()
    assert [json.loads(line) for line in lines] == events


def test_write_ndjson_creates_parent_directories_for_file_path(tmp_path):
    target = tmp_path / "nested" / "dir" / "events.ndjson"
    events = [{"event_id": "1", "event_type": "view", "duration_ms": 250}]

    written = write_ndjson(events, destination=target)

    assert written == 1
    assert target.exists()
    assert json.loads(target.read_text(encoding="utf-8").strip()) == events[0]


def test_write_ndjson_handles_empty_stream():
    stream = io.StringIO()

    written = write_ndjson([], destination=stream)

    assert written == 0
    assert stream.getvalue() == ""


def test_write_ndjson_updates_event_counters():
    stream = io.StringIO()
    counters = EventCounters()
    events = [
        {"event_id": "1", "event_type": "purchase"},
        {"event_id": "2", "event_type": "click"},
        {"event_id": "3", "event_type": "purchase"},
    ]

    written = write_ndjson(events, destination=stream, counters=counters)

    assert written == 3
    assert counters.to_dict() == {
        "total": 3,
        "by_type": {"purchase": 2, "click": 1},
    }
