"""CLI that generates newline-delimited synthetic JSON events."""
import argparse
import json
import time
from collections.abc import Sequence
from random import Random

from streaming_platform.config import GeneratorConfig
from streaming_platform.events import SUPPORTED_EVENT_TYPES, Clock, make_event


def generate(
    count: int,
    interval: float = 0.0,
    seed: int | None = None,
    clock: Clock | None = None,
    event_types: Sequence[str] | None = None,
):
    if count < 0 or interval < 0:
        raise ValueError("count and interval must be non-negative")
    selected_types = tuple(event_types) if event_types is not None else ("purchase",)
    if not selected_types:
        raise ValueError("event_types must not be empty")
    unsupported = [item for item in selected_types if item not in SUPPORTED_EVENT_TYPES]
    if unsupported:
        supported = ", ".join(SUPPORTED_EVENT_TYPES)
        raise ValueError(f"Unsupported event types {unsupported!r}; expected one of: {supported}")

    rng = Random(seed) if seed is not None else None
    choice_rng = rng if rng is not None else Random()
    for index in range(count):
        if index and interval:
            time.sleep(interval)
        event_type = (
            selected_types[0]
            if len(selected_types) == 1
            else choice_rng.choice(selected_types)
        )
        yield make_event(event_type, rng=rng, clock=clock).to_dict()


def generate_from_config(config: GeneratorConfig, clock: Clock | None = None):
    """Yield synthetic events according to a GeneratorConfig instance."""
    return generate(
        count=config.count,
        interval=config.interval,
        seed=config.seed,
        clock=clock,
        event_types=config.event_types,
    )


def main():
    parser = argparse.ArgumentParser(description="Generate synthetic purchase events")
    parser.add_argument("--count", type=int, default=5)
    parser.add_argument("--interval", type=float, default=0.0)
    parser.add_argument("--seed", type=int, default=None)
    args = parser.parse_args()
    try:
        for event in generate(args.count, args.interval, args.seed):
            print(json.dumps(event))
    except ValueError as exc:
        parser.error(str(exc))


if __name__ == "__main__":
    main()
