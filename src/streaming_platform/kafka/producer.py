"""Kafka producer adapter wrapping confluent-kafka behind a testable interface."""

import json
import os
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
from typing import Any, Protocol

from confluent_kafka import Producer

from streaming_platform.events import StreamEvent

VALID_ACKS = ("0", "1", "all", "-1")


def _require_non_empty(value: str, name: str) -> str:
    stripped = value.strip()
    if not stripped:
        raise ValueError(f"{name} must be a non-empty string")
    return stripped


@dataclass(frozen=True)
class KafkaProducerConfig:
    """Configuration for producing streaming events to Kafka."""

    bootstrap_servers: str = "localhost:9092"
    topic: str = "purchases"
    client_id: str = "streaming-platform-producer"
    acks: str = "all"
    linger_ms: int = 10

    def __post_init__(self) -> None:
        object.__setattr__(
            self,
            "bootstrap_servers",
            _require_non_empty(self.bootstrap_servers, "bootstrap_servers"),
        )
        object.__setattr__(self, "topic", _require_non_empty(self.topic, "topic"))
        object.__setattr__(self, "client_id", _require_non_empty(self.client_id, "client_id"))
        if self.acks not in VALID_ACKS:
            allowed = ", ".join(VALID_ACKS)
            raise ValueError(f"Unsupported acks {self.acks!r}; expected one of: {allowed}")
        if isinstance(self.linger_ms, bool) or self.linger_ms < 0:
            raise ValueError("linger_ms must be a non-negative integer")

    @classmethod
    def from_env(cls, environ: Mapping[str, str] | None = None) -> "KafkaProducerConfig":
        """Build KafkaProducerConfig from environment variables with defaults."""
        env = os.environ if environ is None else environ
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


def _event_to_dict(event: StreamEvent | Mapping[str, Any]) -> Mapping[str, Any]:
    return event if isinstance(event, Mapping) else event.to_dict()


class KafkaEventProducer:
    """High-level event producer decoupled from confluent_kafka internals."""

    def __init__(
        self,
        config: KafkaProducerConfig,
        transport: ProducerTransport | None = None,
    ) -> None:
        self.config = config
        self._transport = ConfluentProducerAdapter(config) if transport is None else transport

    def send_event(self, event: StreamEvent | Mapping[str, Any]) -> None:
        """Encode and enqueue a single event for delivery to Kafka."""
        payload = _event_to_dict(event)
        encoded = json.dumps(payload).encode("utf-8")
        key = str(payload["user_id"]).encode("utf-8") if "user_id" in payload else None
        self._transport.produce(self.config.topic, value=encoded, key=key)
        self._transport.poll(0)

    def send_batch(self, events: Iterable[StreamEvent | Mapping[str, Any]]) -> int:
        """Send an iterable of events and flush the producer queue."""
        count = 0
        for event in events:
            self.send_event(event)
            count += 1
        self.flush()
        return count

    def flush(self, timeout: float = 10.0) -> int:
        """Wait for outstanding messages in the producer queue to be delivered."""
        return self._transport.flush(timeout)
