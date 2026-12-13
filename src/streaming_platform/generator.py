"""CLI that generates newline-delimited synthetic JSON events."""
import argparse
import time
from collections.abc import Mapping, Sequence
from pathlib import Path
from random import Random

from streaming_platform.config import (
    GeneratorConfig,
    parse_event_types,
    validate_generator_inputs,
)
from streaming_platform.events import Clock, make_event
from streaming_platform.logging_utils import configure_logging
from streaming_platform.writer import EventCounters, write_ndjson


def generate(
    count: int,
    interval: float = 0.0,
    seed: int | None = None,
    clock: Clock | None = None,
    event_types: Sequence[str] | None = None,
):
    selected_types = validate_generator_inputs(
        count=count,
        interval=interval,
        event_types=("purchase",) if event_types is None else event_types,
    )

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


def build_parser() -> argparse.ArgumentParser:
    """Create the CLI argument parser for the synthetic event generator."""
    parser = argparse.ArgumentParser(description="Generate synthetic streaming events")
    parser.add_argument("--count", type=int, default=None, help="Number of events to emit")
    parser.add_argument(
        "--interval",
        type=float,
        default=None,
        help="Delay in seconds between emitted events",
    )
    parser.add_argument("--seed", type=int, default=None, help="Random seed for reproducibility")
    parser.add_argument(
        "--event-types",
        type=parse_event_types,
        default=None,
        help="Comma-separated event types (purchase,click,view) or 'all'",
    )
    parser.add_argument(
        "--output",
        "-o",
        type=Path,
        default=None,
        help="Output NDJSON file path (defaults to stdout)",
    )
    parser.add_argument(
        "--log-level",
        default=None,
        help="Logging level for stderr JSON logs (DEBUG, INFO, WARNING, ERROR, CRITICAL)",
    )
    return parser


def resolve_config(
    args: argparse.Namespace,
    environ: Mapping[str, str] | None = None,
) -> GeneratorConfig:
    """Merge environment settings with explicit CLI flags."""
    env_config = GeneratorConfig.from_env(environ)
    return GeneratorConfig(
        count=env_config.count if args.count is None else args.count,
        interval=env_config.interval if args.interval is None else args.interval,
        seed=env_config.seed if args.seed is None else args.seed,
        event_types=env_config.event_types if args.event_types is None else args.event_types,
        output_path=env_config.output_path if args.output is None else args.output,
        log_level=env_config.log_level if args.log_level is None else args.log_level,
    )


def main(argv: Sequence[str] | None = None) -> None:
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        config = resolve_config(args)
        logger = configure_logging(config.log_level)
        logger.info(
            "Starting synthetic event generation",
            extra={
                "fields": {
                    "count": config.count,
                    "event_types": list(config.event_types),
                    "seed": config.seed,
                    "output_path": str(config.output_path) if config.output_path else "stdout",
                }
            },
        )
        counters = EventCounters()
        written = write_ndjson(
            generate_from_config(config),
            destination=config.output_path,
            counters=counters,
        )
        logger.info(
            "Completed synthetic event generation",
            extra={"fields": {"emitted": written, "by_type": counters.by_type}},
        )
    except (ValueError, OSError) as exc:
        configure_logging("ERROR").error(
            "Generator failed",
            extra={"fields": {"error": str(exc)}},
        )
        parser.error(str(exc))


if __name__ == "__main__":
    main()
