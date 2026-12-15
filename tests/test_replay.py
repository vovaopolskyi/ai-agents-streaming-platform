import json
from pathlib import Path

import pytest

from streaming_platform import replay
from streaming_platform.events import StreamEvent
from streaming_platform.validation import EventValidationError


class RecordingEventProducer:
    def __init__(self) -> None:
        self.events: list[StreamEvent | dict] = []
        self.flushed = False

    def send_event(self, event) -> None:
        self.events.append(event)

    def send_batch(self, events) -> int:
        batch = list(events)
        self.events.extend(batch)
        return len(batch)

    def flush(self, timeout: float = 10.0) -> int:
        self.flushed = True
        return 0


def test_load_replay_events_supports_json_array_and_ndjson(tmp_path):
    fixture = Path(__file__).parent / "fixtures" / "valid_events.json"
    array_events = replay.load_replay_events(fixture)

    assert [event.event_type for event in array_events] == ["purchase", "click", "view"]

    ndjson_file = tmp_path / "events.ndjson"
    ndjson_file.write_text(
        "\n".join(json.dumps(event.to_dict()) for event in array_events) + "\n",
        encoding="utf-8",
    )
    ndjson_events = replay.load_replay_events(ndjson_file)
    assert ndjson_events == array_events


def test_load_replay_events_rejects_missing_empty_and_invalid_files(tmp_path):
    with pytest.raises(FileNotFoundError):
        replay.load_replay_events(tmp_path / "missing.json")

    empty_file = tmp_path / "empty.ndjson"
    empty_file.write_text("   ", encoding="utf-8")
    with pytest.raises(ValueError, match="empty"):
        replay.load_replay_events(empty_file)

    bad_file = tmp_path / "bad.ndjson"
    bad_file.write_text('{"event_type":"purchase"}\n', encoding="utf-8")
    with pytest.raises(EventValidationError, match="Missing required field"):
        replay.load_replay_events(bad_file)


def test_replay_dataset_sends_fixture_or_seeded_events():
    fixture = Path(__file__).parent / "fixtures" / "valid_events.json"
    producer = RecordingEventProducer()

    sent_fixture = replay.replay_dataset(producer, input_path=fixture)
    assert sent_fixture == 3

    seeded_producer = RecordingEventProducer()
    sent_seeded = replay.replay_dataset(seeded_producer, count=6, seed=42)
    assert sent_seeded == 6
    assert len(seeded_producer.events) == 6
