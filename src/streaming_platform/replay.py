"""Replay validated sample event datasets into Kafka."""

import argparse
import json
import sys
from collections.abc import Sequence
from pathlib import Path

from streaming_platform.env import load_env_mapping
from streaming_platform.events import SUPPORTED_EVENT_TYPES, StreamEvent
from streaming_platform.generator import generate
from streaming_platform.kafka.producer import (
    EventProducer,
    KafkaEventProducer,
    KafkaProducerConfig,
)
from streaming_platform.logging_utils import configure_logging
from streaming_platform.validation import EventValidationError, parse_event


def load_replay_events(path: Path) -> list[StreamEvent]:
    """Load and validate events from a JSON array or NDJSON file."""
    if not path.is_file():
        raise FileNotFoundError(f"Replay dataset file not found: {path}")

    raw_text = path.read_text(encoding="utf-8").strip()
    if not raw_text:
        raise ValueError(f"Replay dataset file is empty: {path}")

    if raw_text.startswith("["):
        try:
            decoded = json.loads(raw_text)
        except json.JSONDecodeError as exc:
            raise EventValidationError(f"Invalid JSON dataset in {path}: {exc.msg}") from exc
        if not isinstance(decoded, list):
            raise EventValidationError(f"Expected JSON array in {path}")
        return [parse_event(item) for item in decoded]

    events: list[StreamEvent] = []
    for line in raw_text.splitlines():
        stripped = line.strip()
        if stripped:
            events.append(parse_event(stripped))
    if not events:
        raise ValueError(f"Replay dataset file contains no events: {path}")
    return events


def replay_dataset(
    producer: EventProducer,
    *,
    input_path: Path | None = None,
    count: int = 10,
    seed: int = 42,
) -> int:
    """Publish a validated fixture file or deterministic seeded batch to Kafka."""
    if input_path is not None:
        events = load_replay_events(input_path)
        return producer.send_batch(events)

    generated = generate(count=count, seed=seed, event_types=SUPPORTED_EVENT_TYPES)
    return producer.send_batch(generated)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Replay sample events into Kafka")
    parser.add_argument(
        "--input",
        "-i",
        type=Path,
        default=None,
        help="Optional JSON array or NDJSON file to replay",
    )
    parser.add_argument("--count", type=int, default=10, help="Generated events if --input omitted")
    parser.add_argument("--seed", type=int, default=42, help="Seed if --input omitted")
    parser.add_argument(
        "--topic",
        default=None,
        help="Destination Kafka topic (defaults to KAFKA_RAW_TOPIC or events.raw)",
    )
    parser.add_argument(
        "--bootstrap-servers",
        default=None,
        help="Kafka bootstrap servers (defaults to KAFKA_BOOTSTRAP_SERVERS or 127.0.0.1:9092)",
    )
    parser.add_argument("--log-level", default="WARNING", help="Stderr JSON log level")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        logger = configure_logging(args.log_level)
        env = load_env_mapping()
        base_config = KafkaProducerConfig.from_env(env)
        target_topic = args.topic or env.get("KAFKA_RAW_TOPIC", "events.raw")
        config = KafkaProducerConfig(
            bootstrap_servers=args.bootstrap_servers or base_config.bootstrap_servers,
            topic=target_topic,
            client_id=base_config.client_id,
        )
        with KafkaEventProducer(config, logger=logger) as producer:
            sent = replay_dataset(
                producer,
                input_path=args.input,
                count=args.count,
                seed=args.seed,
            )
        logger.info(
            "Replayed sample events to Kafka",
            extra={"fields": {"replayed": sent, "topic": config.topic}},
        )
    except (ValueError, OSError, RuntimeError) as exc:
        print(json.dumps({"status": "error", "error": str(exc)}), file=sys.stderr)
        return 1

    print(json.dumps({"status": "ok", "replayed": sent, "topic": config.topic}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
