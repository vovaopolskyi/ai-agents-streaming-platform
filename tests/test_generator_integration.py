import json
import os
import subprocess
import sys
from datetime import datetime
from uuid import UUID

from streaming_platform.events import (
    CLICK_ELEMENTS,
    EVENT_PAGES,
    SCHEMA_VERSION,
)


def _run_cli(args: list[str], extra_env: dict[str, str] | None = None):
    env = os.environ.copy()
    if extra_env:
        env.update(extra_env)
    return subprocess.run(
        [sys.executable, "-m", "streaming_platform.generator", *args],
        check=False,
        capture_output=True,
        text=True,
        env=env,
        timeout=10,
    )


def _assert_valid_event(event: dict) -> None:
    assert event["schema_version"] == SCHEMA_VERSION
    assert UUID(event["event_id"]).version == 4
    assert 1 <= event["user_id"] <= 1000
    parsed_time = datetime.fromisoformat(event["timestamp"])
    assert parsed_time.utcoffset().total_seconds() == 0

    event_type = event["event_type"]
    if event_type == "purchase":
        assert 10 <= event["amount"] <= 500
    elif event_type == "click":
        assert event["page"] in EVENT_PAGES
        assert event["element"] in CLICK_ELEMENTS
    elif event_type == "view":
        assert event["page"] in EVENT_PAGES
        assert 100 <= event["duration_ms"] <= 60_000
    else:
        raise AssertionError(f"Unexpected event_type: {event_type}")


def test_generator_cli_end_to_end_ndjson_smoke(tmp_path):
    first_output = tmp_path / "run1" / "events.ndjson"
    second_output = tmp_path / "run2" / "events.ndjson"

    first = _run_cli(
        ["--event-types", "all", "--seed", "42", "--output", str(first_output)],
        extra_env={"GENERATOR_COUNT": "30", "GENERATOR_INTERVAL": "0"},
    )
    second = _run_cli(
        ["--count", "30", "--event-types", "all", "--seed", "42", "-o", str(second_output)],
    )

    assert first.returncode == 0, first.stderr
    assert second.returncode == 0, second.stderr
    assert first.stdout == ""
    assert first.stderr == ""

    first_events = [
        json.loads(line) for line in first_output.read_text(encoding="utf-8").splitlines()
    ]
    second_events = [
        json.loads(line) for line in second_output.read_text(encoding="utf-8").splitlines()
    ]

    assert len(first_events) == 30
    assert {event["event_type"] for event in first_events} == {"purchase", "click", "view"}
    for left, right in zip(first_events, second_events, strict=True):
        _assert_valid_event(left)
        _assert_valid_event(right)
        left_without_time = {k: v for k, v in left.items() if k != "timestamp"}
        right_without_time = {k: v for k, v in right.items() if k != "timestamp"}
        assert left_without_time == right_without_time
