"""CLI that generates newline-delimited synthetic JSON events."""
import argparse
import json
import time
from random import Random

from streaming_platform.events import Clock, make_purchase_event


def generate(
    count: int,
    interval: float = 0.0,
    seed: int | None = None,
    clock: Clock | None = None,
):
    if count < 0 or interval < 0:
        raise ValueError("count and interval must be non-negative")
    rng = Random(seed) if seed is not None else None
    for index in range(count):
        if index and interval:
            time.sleep(interval)
        yield make_purchase_event(rng=rng, clock=clock).to_dict()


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
