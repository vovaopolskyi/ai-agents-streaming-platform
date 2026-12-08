import json
import subprocess
import sys

import pytest

from streaming_platform.generator import generate


def test_generates_requested_count():
    assert len(list(generate(3, seed=7))) == 3


def test_event_shape_and_range():
    event = next(generate(1, seed=7))
    assert event["event_type"] == "purchase"
    assert 1 <= event["user_id"] <= 1000
    assert 10 <= event["amount"] <= 500
    assert event["event_id"]
    assert event["timestamp"].endswith("+00:00")


def test_invalid_count():
    try:
        list(generate(-1))
    except ValueError:
        pass
    else:
        raise AssertionError("Expected ValueError")


def test_invalid_interval():
    with pytest.raises(ValueError, match="non-negative"):
        list(generate(1, interval=-0.1))


@pytest.mark.parametrize(
    ("count", "interval", "expected"),
    [
        (0, 0.5, []),
        (1, 0.5, ["event"]),
        (3, 0.5, ["event", 0.5, "event", 0.5, "event"]),
        (3, 0, ["event", "event", "event"]),
    ],
)
def test_interval_only_delays_between_events(monkeypatch, count, interval, expected):
    observed = []
    monkeypatch.setattr("streaming_platform.generator.time.sleep", observed.append)

    for _ in generate(count, interval=interval):
        observed.append("event")

    assert observed == expected


@pytest.mark.parametrize("count", [0, 1, 3])
def test_cli_emits_requested_number_of_json_events(count):
    result = subprocess.run(
        [
            sys.executable,
            "-m",
            "streaming_platform.generator",
            "--count",
            str(count),
            "--interval",
            "0",
        ],
        check=False,
        capture_output=True,
        text=True,
        timeout=10,
    )

    assert result.returncode == 0, result.stderr
    assert result.stderr == ""
    events = [json.loads(line) for line in result.stdout.splitlines()]
    assert len(events) == count
    assert all(event["event_type"] == "purchase" for event in events)
