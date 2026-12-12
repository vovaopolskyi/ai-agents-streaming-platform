from dataclasses import FrozenInstanceError
from pathlib import Path

import pytest

from streaming_platform.config import GeneratorConfig
from streaming_platform.generator import generate_from_config


def test_generator_config_defaults_and_immutability():
    config = GeneratorConfig()

    assert config.count == 5
    assert config.interval == 0.0
    assert config.seed is None
    assert config.event_types == ("purchase",)
    assert config.output_path is None

    with pytest.raises(FrozenInstanceError):
        config.count = 10


def test_generate_from_config_produces_configured_events():
    config = GeneratorConfig(
        count=4,
        seed=7,
        event_types=("click", "view"),
        output_path=Path("out.ndjson"),
    )
    events = list(generate_from_config(config))

    assert len(events) == 4
    assert {event["event_type"] for event in events}.issubset({"click", "view"})


def test_config_from_env_uses_defaults_when_unset():
    config = GeneratorConfig.from_env({})
    assert config == GeneratorConfig()


def test_config_from_env_reads_all_generator_settings():
    config = GeneratorConfig.from_env(
        {
            "GENERATOR_COUNT": "12",
            "GENERATOR_INTERVAL": "0.25",
            "GENERATOR_SEED": "42",
            "GENERATOR_EVENT_TYPES": "click, view",
            "GENERATOR_OUTPUT_PATH": "data/events.ndjson",
        }
    )

    assert config.count == 12
    assert config.interval == 0.25
    assert config.seed == 42
    assert config.event_types == ("click", "view")
    assert config.output_path == Path("data/events.ndjson")


def test_config_from_env_supports_all_keyword_and_empty_optionals():
    config = GeneratorConfig.from_env(
        {
            "GENERATOR_SEED": "",
            "GENERATOR_EVENT_TYPES": "all",
            "GENERATOR_OUTPUT_PATH": "   ",
        }
    )

    assert config.seed is None
    assert config.event_types == ("purchase", "click", "view")
    assert config.output_path is None


@pytest.mark.parametrize(
    ("env", "message"),
    [
        ({"GENERATOR_COUNT": "abc"}, "GENERATOR_COUNT must be an integer"),
        ({"GENERATOR_INTERVAL": "fast"}, "GENERATOR_INTERVAL must be a number"),
        ({"GENERATOR_SEED": "nope"}, "GENERATOR_SEED must be an integer"),
    ],
)
def test_config_from_env_rejects_malformed_numbers(env, message):
    with pytest.raises(ValueError, match=message):
        GeneratorConfig.from_env(env)


@pytest.mark.parametrize(
    ("kwargs", "message"),
    [
        ({"count": -1}, "count must be a non-negative integer"),
        ({"count": True}, "count must be a non-negative integer"),
        ({"interval": -0.5}, "interval must be a finite non-negative number"),
        ({"interval": float("nan")}, "interval must be a finite non-negative number"),
        ({"interval": float("inf")}, "interval must be a finite non-negative number"),
        ({"event_types": ()}, "event_types must not be empty"),
        ({"event_types": ("purchase", "bogus")}, "Unsupported event types"),
    ],
)
def test_config_validation_rejects_invalid_inputs(kwargs, message):
    with pytest.raises(ValueError, match=message):
        GeneratorConfig(**kwargs)


def test_config_validation_rejects_directory_output_path(tmp_path):
    with pytest.raises(ValueError, match="existing directory"):
        GeneratorConfig(output_path=tmp_path)
