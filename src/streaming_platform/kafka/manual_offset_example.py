"""Runnable example demonstrating manual Kafka offset commits after processing."""

import argparse
import json
import sys
from collections.abc import Sequence

from streaming_platform.kafka.consumer import (
    ConsumedMessage,
    KafkaConsumerConfig,
    KafkaEventConsumer,
)
from streaming_platform.logging_utils import configure_logging


def _print_and_ack(consumed: ConsumedMessage) -> None:
    print(
        json.dumps(
            {
                "topic": consumed.topic,
                "partition": consumed.partition,
                "offset": consumed.offset,
                "key": consumed.key,
                "event": consumed.event.to_dict(),
            }
        )
    )


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Consume Kafka events with explicit post-processing offset commits"
    )
    parser.add_argument("--topic", default=None, help="Kafka topic to consume")
    parser.add_argument("--group-id", default=None, help="Kafka consumer group ID")
    parser.add_argument("--max-messages", type=int, default=5, help="Max messages to consume")
    parser.add_argument(
        "--empty-polls",
        type=int,
        default=5,
        help="Stop after this many consecutive empty polls",
    )
    parser.add_argument("--log-level", default="WARNING", help="Stderr JSON log level")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        logger = configure_logging(args.log_level)

        base = KafkaConsumerConfig.from_env()
        config = KafkaConsumerConfig(
            bootstrap_servers=base.bootstrap_servers,
            topics=(args.topic,) if args.topic else base.topics,
            group_id=args.group_id or base.group_id,
            enable_auto_commit=False,
        )

        with KafkaEventConsumer(config, logger=logger) as consumer:
            processed = consumer.consume_with_manual_commit(
                _print_and_ack,
                max_messages=args.max_messages,
                empty_polls_limit=args.empty_polls,
            )
            logger.info(
                "Finished manual-commit consume run",
                extra={"fields": {"processed": processed, "group_id": config.group_id}},
            )
    except (ValueError, OSError, RuntimeError) as exc:
        print(json.dumps({"status": "error", "error": str(exc)}), file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
