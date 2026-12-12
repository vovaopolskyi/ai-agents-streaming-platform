import json
import subprocess
import sys
from datetime import UTC, datetime

import pytest

from streaming_platform.generator import build_parser, generate, resolve_config


def test_generates_requested_count():
    assert len(list(generate(3, seed=7))) == 3


def test_generate_is_reproducible_with_seed():
    fixed_time = datetime(2026, 1, 1, 0, 0, tzinfo=UTC)
    first = list(generate(4, seed=99, clock=lambda: fixed_time))
    second = list(generate(4, seed=99, clock=lambda: fixed_time))
    different = list(generate(4, seed=100, clock=lambda: fixed_time))

    assert first == second
    assert first != different


def test_seeded_generate_keeps_stable_ids_and_payloads_with_live_clock():
    first = list(generate(3, seed=7))
    second = list(generate(3, seed=7))

    for left, right in zip(first, second, strict=True):
        assert left["event_id"] == right["event_id"]
        assert left["user_id"] == right["user_id"]
        assert left["amount"] == right["amount"]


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


def test_generate_rejects_empty_or_unsupported_event_types():
    with pytest.raises(ValueError, match="must not be empty"):
        list(generate(1, event_types=()))

    with pytest.raises(ValueError, match="Unsupported event types"):
        list(generate(1, event_types=("unknown",)))


def test_generate_supports_mixed_event_types():
    events = list(generate(20, seed=123, event_types=("purchase", "click", "view")))
    seen_types = {event["event_type"] for event in events}

    assert seen_types == {"purchase", "click", "view"}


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


def test_cli_flags_override_environment_settings(tmp_path):
    parser = build_parser()
    output_file = tmp_path / "cli.ndjson"
    args = parser.parse_args(
        ["--count", "2", "--event-types", "click,view", "--output", str(output_file)]
    )
    config = resolve_config(
        args,
        environ={
            "GENERATOR_COUNT": "99",
            "GENERATOR_SEED": "7",
            "GENERATOR_EVENT_TYPES": "purchase",
        },
    )

    assert config.count == 2
    assert config.seed == 7
    assert config.event_types == ("click", "view")
    assert config.output_path == output_file


def test_cli_rejects_invalid_event_type():
    result = subprocess.run(
        [
            sys.executable,
            "-m",
            "streaming_platform.generator",
            "--event-types",
            "invalid_type",
        ],
        check=False,
        capture_output=True,
        text=True,
        timeout=10,
    )

    assert result.returncode == 2
    assert "Unsupported event types" in result.stderr
