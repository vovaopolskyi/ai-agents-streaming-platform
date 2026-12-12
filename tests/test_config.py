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
