"""Kafka producer adapter wrapping confluent-kafka behind a testable interface."""

import logging
import math
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass, field
from typing import Any, Protocol

from confluent_kafka import Producer

from streaming_platform.env import load_env_mapping
from streaming_platform.events import StreamEvent
from streaming_platform.kafka import require_non_empty
from streaming_platform.kafka.serialization import serialize_event, serialize_key

VALID_ACKS = ("0", "1", "all", "-1")


class KafkaDeliveryError(RuntimeError):
    """Raised when producer flush leaves undelivered or failed messages."""


@dataclass(frozen=True)
class DeliveryReport:
    """Outcome of a single Kafka producer delivery attempt."""

    topic: str
    partition: int | None
    offset: int | None
    key: str | None
    error: str | None = None

    @property
    def ok(self) -> bool:
        return self.error is None


@dataclass
class DeliveryStats:
    """Tracks acknowledged and failed message deliveries."""

    acknowledged: int = 0
    failed: int = 0
    last_error: str | None = None


@dataclass(frozen=True)
class ProducerRetryPolicy:
    """Retry and idempotence configuration for Kafka producers."""

    retries: int = 5
    retry_backoff_ms: int = 200
    delivery_timeout_ms: int = 30_000
    enable_idempotence: bool = True
    buffer_retries: int = 3
    buffer_backoff_s: float = 0.05

    def __post_init__(self) -> None:
        for name, value in (
            ("retries", self.retries),
            ("retry_backoff_ms", self.retry_backoff_ms),
            ("buffer_retries", self.buffer_retries),
        ):
            if isinstance(value, bool) or value < 0:
                raise ValueError(f"{name} must be a non-negative integer")
        if isinstance(self.delivery_timeout_ms, bool) or self.delivery_timeout_ms < 1000:
            raise ValueError("delivery_timeout_ms must be at least 1000")
        if (
            isinstance(self.buffer_backoff_s, bool)
            or not math.isfinite(self.buffer_backoff_s)
            or self.buffer_backoff_s < 0
        ):
            raise ValueError("buffer_backoff_s must be a non-negative finite number")


@dataclass(frozen=True)
class KafkaProducerConfig:
    """Configuration for producing streaming events to Kafka."""

    bootstrap_servers: str = "127.0.0.1:9092"
    topic: str = "purchases"
    client_id: str = "streaming-platform-producer"
    acks: str = "all"
    linger_ms: int = 10
    retry_policy: ProducerRetryPolicy = field(default_factory=ProducerRetryPolicy)

    def __post_init__(self) -> None:
        object.__setattr__(
            self,
            "bootstrap_servers",
            require_non_empty(self.bootstrap_servers, "bootstrap_servers"),
        )
        object.__setattr__(self, "topic", require_non_empty(self.topic, "topic"))
        object.__setattr__(self, "client_id", require_non_empty(self.client_id, "client_id"))
        if self.acks not in VALID_ACKS:
            allowed = ", ".join(VALID_ACKS)
            raise ValueError(f"Unsupported acks {self.acks!r}; expected one of: {allowed}")
        if isinstance(self.linger_ms, bool) or self.linger_ms < 0:
            raise ValueError("linger_ms must be a non-negative integer")
        if self.retry_policy.enable_idempotence and self.acks not in ("all", "-1"):
            raise ValueError("enable_idempotence requires acks='all'")
        if self.retry_policy.enable_idempotence and self.retry_policy.retries < 1:
            raise ValueError("enable_idempotence requires retries >= 1")

    @classmethod
    def from_env(cls, environ: Mapping[str, str] | None = None) -> "KafkaProducerConfig":
        """Build KafkaProducerConfig from environment variables (or local .env)."""
        env = load_env_mapping(environ)
        defaults = cls()
        return cls(
            bootstrap_servers=env.get("KAFKA_BOOTSTRAP_SERVERS", defaults.bootstrap_servers),
            topic=env.get("KAFKA_TOPIC", defaults.topic),
            client_id=env.get("KAFKA_CLIENT_ID", defaults.client_id),
        )

    def to_confluent_config(self) -> dict[str, Any]:
        """Translate settings into librdkafka / confluent-kafka configuration."""
        return {
            "bootstrap.servers": self.bootstrap_servers,
            "client.id": self.client_id,
            "acks": self.acks,
            "linger.ms": self.linger_ms,
            "retries": self.retry_policy.retries,
            "retry.backoff.ms": self.retry_policy.retry_backoff_ms,
            "delivery.timeout.ms": self.retry_policy.delivery_timeout_ms,
            "enable.idempotence": self.retry_policy.enable_idempotence,
        }


class ProducerTransport(Protocol):
    """Minimal transport interface required by KafkaEventProducer."""

    def produce(
        self,
        topic: str,
        value: bytes,
        key: bytes | None = None,
        on_delivery: Callable[[Any, Any], None] | None = None,
    ) -> None: ...

    def poll(self, timeout: float = 0.0) -> int: ...

    def flush(self, timeout: float = 10.0) -> int: ...


class EventProducer(Protocol):
    """High-level producer interface satisfied by Kafka and in-memory producers."""

    def send_event(self, event: StreamEvent | Mapping[str, Any]) -> None: ...

    def send_batch(self, events: Iterable[StreamEvent | Mapping[str, Any]]) -> int: ...

    def flush(self, timeout: float = 10.0) -> int: ...


class ConfluentProducerAdapter:
    """Thin adapter around confluent_kafka.Producer."""

    def __init__(self, config: KafkaProducerConfig) -> None:
        self._producer = Producer(config.to_confluent_config())

    def produce(
        self,
        topic: str,
        value: bytes,
        key: bytes | None = None,
        on_delivery: Callable[[Any, Any], None] | None = None,
    ) -> None:
        kwargs: dict[str, Any] = {"value": value}
        if key is not None:
            kwargs["key"] = key
        if on_delivery is not None:
            kwargs["on_delivery"] = on_delivery
        self._producer.produce(topic, **kwargs)

    def poll(self, timeout: float = 0.0) -> int:
        return self._producer.poll(timeout)

    def flush(self, timeout: float = 10.0) -> int:
        return self._producer.flush(timeout)


def _decode_key(raw_key: Any) -> str | None:
    if raw_key is None:
        return None
    if isinstance(raw_key, bytes):
        return raw_key.decode("utf-8", errors="replace")
    return str(raw_key)


class KafkaEventProducer:
    """High-level event producer decoupled from confluent_kafka internals."""

    def __init__(
        self,
        config: KafkaProducerConfig,
        transport: ProducerTransport | None = None,
        on_delivery: Callable[[DeliveryReport], None] | None = None,
        logger: logging.Logger | None = None,
    ) -> None:
        self.config = config
        self._transport = ConfluentProducerAdapter(config) if transport is None else transport
        self._on_delivery = on_delivery
        self._logger = logger or logging.getLogger("streaming_platform.kafka.producer")
        self.stats = DeliveryStats()

    def _handle_delivery(self, err: Any, msg: Any) -> None:
        report = DeliveryReport(
            topic=msg.topic() if msg is not None else self.config.topic,
            partition=msg.partition() if msg is not None else None,
            offset=msg.offset() if msg is not None else None,
            key=_decode_key(msg.key()) if msg is not None else None,
            error=str(err) if err is not None else None,
        )
        if report.ok:
            self.stats.acknowledged += 1
            self._logger.debug(
                "Kafka message delivered",
                extra={
                    "fields": {
                        "topic": report.topic,
                        "partition": report.partition,
                        "offset": report.offset,
                        "key": report.key,
                    }
                },
            )
        else:
            self.stats.failed += 1
            self.stats.last_error = report.error
            self._logger.error(
                "Kafka message delivery failed",
                extra={
                    "fields": {
                        "topic": report.topic,
                        "key": report.key,
                        "error": report.error,
                    }
                },
            )
        if self._on_delivery is not None:
            self._on_delivery(report)

    def send_event(self, event: StreamEvent | Mapping[str, Any]) -> None:
        """Encode and enqueue a single event, retrying on local queue BufferError."""
        encoded = serialize_event(event)
        key = serialize_key(event)
        policy = self.config.retry_policy

        for attempt in range(policy.buffer_retries + 1):
            try:
                self._transport.produce(
                    self.config.topic,
                    value=encoded,
                    key=key,
                    on_delivery=self._handle_delivery,
                )
                self._transport.poll(0)
                return
            except BufferError:
                if attempt >= policy.buffer_retries:
                    raise
                backoff = policy.buffer_backoff_s * (2**attempt)
                self._logger.warning(
                    "Producer queue full; polling and retrying",
                    extra={"fields": {"attempt": attempt + 1, "backoff_s": backoff}},
                )
                self._transport.poll(backoff)

    def send_batch(
        self,
        events: Iterable[StreamEvent | Mapping[str, Any]],
        *,
        raise_on_failure: bool = True,
    ) -> int:
        """Send an iterable of events, flush, and raise KafkaDeliveryError on failure."""
        failed_before = self.stats.failed
        count = 0
        for event in events:
            self.send_event(event)
            count += 1
        remaining = self.flush()
        batch_failures = self.stats.failed - failed_before
        if raise_on_failure and (remaining > 0 or batch_failures > 0):
            raise KafkaDeliveryError(
                f"Kafka batch delivery incomplete: failed={batch_failures}, "
                f"unflushed={remaining}, last_error={self.stats.last_error}"
            )
        return count

    def flush(self, timeout: float = 30.0) -> int:
        """Wait for outstanding messages in the producer queue to be delivered."""
        return self._transport.flush(timeout)

    def __enter__(self) -> "KafkaEventProducer":
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.flush()
