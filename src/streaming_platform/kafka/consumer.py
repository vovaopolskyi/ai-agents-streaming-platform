"""Kafka consumer adapter wrapping confluent-kafka behind a testable interface."""

import logging
import math
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import Any, Protocol

from confluent_kafka import Consumer, KafkaError

from streaming_platform.env import load_env_mapping
from streaming_platform.events import StreamEvent
from streaming_platform.kafka import require_non_empty
from streaming_platform.kafka.serialization import deserialize_event
from streaming_platform.validation import EventValidationError

VALID_OFFSET_RESETS = ("earliest", "latest")


class ConsumerPollError(RuntimeError):
    """Raised when Kafka polling returns a non-EOF broker or transport error."""


@dataclass
class ConsumerStats:
    """Tracks consumed, invalid, EOF, and transport error counts."""

    consumed: int = 0
    invalid: int = 0
    errors: int = 0
    eof_events: int = 0


@dataclass(frozen=True)
class KafkaConsumerConfig:
    """Configuration for consuming streaming events from Kafka."""

    bootstrap_servers: str = "127.0.0.1:9092"
    topics: tuple[str, ...] = ("purchases",)
    group_id: str = "streaming-platform-consumer"
    auto_offset_reset: str = "earliest"
    enable_auto_commit: bool = False
    poll_timeout_s: float = 1.0

    def __post_init__(self) -> None:
        object.__setattr__(
            self,
            "bootstrap_servers",
            require_non_empty(self.bootstrap_servers, "bootstrap_servers"),
        )
        normalized_topics = tuple(
            require_non_empty(topic, "topics") for topic in self.topics if topic.strip()
        )
        if not normalized_topics or len(normalized_topics) != len(tuple(self.topics)):
            raise ValueError("topics must be a non-empty sequence of non-empty topic names")
        object.__setattr__(self, "topics", normalized_topics)
        object.__setattr__(self, "group_id", require_non_empty(self.group_id, "group_id"))
        if self.auto_offset_reset not in VALID_OFFSET_RESETS:
            allowed = ", ".join(VALID_OFFSET_RESETS)
            raise ValueError(
                f"Unsupported auto_offset_reset {self.auto_offset_reset!r}; expected: {allowed}"
            )
        if (
            isinstance(self.poll_timeout_s, bool)
            or not math.isfinite(self.poll_timeout_s)
            or self.poll_timeout_s < 0
        ):
            raise ValueError("poll_timeout_s must be a finite non-negative number")

    @classmethod
    def from_env(cls, environ: Mapping[str, str] | None = None) -> "KafkaConsumerConfig":
        """Build KafkaConsumerConfig from environment variables (or local .env)."""
        env = load_env_mapping(environ)
        defaults = cls()
        raw_topics = env.get("KAFKA_TOPIC", "")
        topics = (
            tuple(part.strip() for part in raw_topics.split(",") if part.strip())
            if raw_topics.strip()
            else defaults.topics
        )
        return cls(
            bootstrap_servers=env.get("KAFKA_BOOTSTRAP_SERVERS", defaults.bootstrap_servers),
            topics=topics,
            group_id=env.get("KAFKA_GROUP_ID", defaults.group_id),
        )

    def to_confluent_config(self) -> dict[str, Any]:
        """Translate settings into librdkafka / confluent-kafka Consumer config."""
        return {
            "bootstrap.servers": self.bootstrap_servers,
            "group.id": self.group_id,
            "auto.offset.reset": self.auto_offset_reset,
            "enable.auto.commit": self.enable_auto_commit,
        }


class ConsumerTransport(Protocol):
    """Minimal transport interface required by KafkaEventConsumer."""

    def subscribe(self, topics: list[str]) -> None: ...

    def poll(self, timeout: float = 1.0) -> Any: ...

    def commit(self, message: Any = None, asynchronous: bool = False) -> Any: ...

    def close(self) -> None: ...


class ConfluentConsumerAdapter:
    """Thin adapter around confluent_kafka.Consumer."""

    def __init__(self, config: KafkaConsumerConfig) -> None:
        self._consumer = Consumer(config.to_confluent_config())

    def subscribe(self, topics: list[str]) -> None:
        self._consumer.subscribe(topics)

    def poll(self, timeout: float = 1.0) -> Any:
        return self._consumer.poll(timeout)

    def commit(self, message: Any = None, asynchronous: bool = False) -> Any:
        if message is None:
            return self._consumer.commit(asynchronous=asynchronous)
        return self._consumer.commit(message=message, asynchronous=asynchronous)

    def close(self) -> None:
        self._consumer.close()


@dataclass(frozen=True)
class ConsumedMessage:
    """Decoded event together with Kafka metadata and underlying message handle."""

    topic: str
    partition: int
    offset: int
    key: str | None
    event: StreamEvent
    raw_message: Any


class KafkaEventConsumer:
    """High-level event consumer decoupled from confluent_kafka internals."""

    def __init__(
        self,
        config: KafkaConsumerConfig,
        transport: ConsumerTransport | None = None,
        on_invalid_message: Callable[[Any, Exception], None] | None = None,
        logger: logging.Logger | None = None,
    ) -> None:
        self.config = config
        self._transport = ConfluentConsumerAdapter(config) if transport is None else transport
        self._on_invalid_message = on_invalid_message
        self._logger = logger or logging.getLogger("streaming_platform.kafka.consumer")
        self._subscribed = False
        self._last_invalid_raw_message: Any = None
        self.stats = ConsumerStats()

    def subscribe(self) -> None:
        """Subscribe the consumer transport to configured topics."""
        if not self._subscribed:
            self._transport.subscribe(list(self.config.topics))
            self._subscribed = True

    def _handle_poll_error(self, err: Any, raw_msg: Any) -> None:
        code = err.code() if callable(getattr(err, "code", None)) else None
        if code == KafkaError._PARTITION_EOF:
            self.stats.eof_events += 1
            self._logger.debug(
                "Reached end of Kafka partition",
                extra={
                    "fields": {
                        "topic": raw_msg.topic(),
                        "partition": raw_msg.partition(),
                        "offset": raw_msg.offset(),
                    }
                },
            )
            return
        self.stats.errors += 1
        self._logger.error(
            "Kafka consumer poll error",
            extra={"fields": {"error": str(err), "code": code}},
        )
        raise ConsumerPollError(str(err))

    def poll_once(self, timeout: float | None = None) -> ConsumedMessage | None:
        """Poll a single message from Kafka and deserialize it into a ConsumedMessage."""
        self.subscribe()
        raw_msg = self._transport.poll(self.config.poll_timeout_s if timeout is None else timeout)
        if raw_msg is None:
            return None

        err = raw_msg.error()
        if err is not None:
            self._handle_poll_error(err, raw_msg)
            return None

        raw_key = raw_msg.key()
        key = raw_key.decode("utf-8", errors="replace") if isinstance(raw_key, bytes) else raw_key
        try:
            event = deserialize_event(raw_msg.value())
        except EventValidationError as exc:
            self.stats.invalid += 1
            self._logger.warning(
                "Rejected invalid Kafka event payload",
                extra={
                    "fields": {
                        "topic": raw_msg.topic(),
                        "partition": raw_msg.partition(),
                        "offset": raw_msg.offset(),
                        "error": str(exc),
                    }
                },
            )
            if self._on_invalid_message is not None:
                self._on_invalid_message(raw_msg, exc)
                self._last_invalid_raw_message = raw_msg
                return None
            raise

        self.stats.consumed += 1
        return ConsumedMessage(
            topic=raw_msg.topic(),
            partition=raw_msg.partition(),
            offset=raw_msg.offset(),
            key=key,
            event=event,
            raw_message=raw_msg,
        )

    def commit_message(
        self,
        message: ConsumedMessage | None = None,
        *,
        asynchronous: bool = False,
    ) -> None:
        """Commit offsets explicitly after successful processing."""
        raw = None if message is None else message.raw_message
        self._transport.commit(message=raw, asynchronous=asynchronous)

    def consume_with_manual_commit(
        self,
        handler: Callable[[ConsumedMessage], None],
        *,
        max_messages: int,
        empty_polls_limit: int = 5,
        commit_invalid_messages: bool = True,
    ) -> int:
        """Process up to max_messages, committing each offset only after handler succeeds."""
        if max_messages < 0:
            raise ValueError("max_messages must be non-negative")
        processed = 0
        empty_polls = 0
        while processed < max_messages and empty_polls < empty_polls_limit:
            invalid_before = self.stats.invalid
            self._last_invalid_raw_message = None
            consumed = self.poll_once()
            if consumed is None:
                if self.stats.invalid > invalid_before:
                    empty_polls = 0
                    if commit_invalid_messages and self._last_invalid_raw_message is not None:
                        self._transport.commit(
                            message=self._last_invalid_raw_message,
                            asynchronous=False,
                        )
                    continue
                empty_polls += 1
                continue
            empty_polls = 0
            handler(consumed)
            self.commit_message(consumed, asynchronous=False)
            processed += 1
        return processed

    def close(self) -> None:
        """Close the underlying Kafka consumer."""
        self._transport.close()

    def __enter__(self) -> "KafkaEventConsumer":
        self.subscribe()
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.close()
