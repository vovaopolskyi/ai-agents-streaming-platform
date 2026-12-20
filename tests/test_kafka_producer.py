import json
from random import Random
from typing import Any

import pytest

from streaming_platform.events import make_purchase_event
from streaming_platform.generator import generate
from streaming_platform.kafka.producer import (
    ConfluentProducerAdapter,
    DeliveryReport,
    EventProducer,
    KafkaDeliveryError,
    KafkaEventProducer,
    KafkaProducerConfig,
    ProducerRetryPolicy,
)


class FakeMessage:
    def __init__(self, topic: str, partition: int, offset: int, key: bytes | None) -> None:
        self._topic = topic
        self._partition = partition
        self._offset = offset
        self._key = key

    def topic(self) -> str:
        return self._topic

    def partition(self) -> int:
        return self._partition

    def offset(self) -> int:
        return self._offset

    def key(self) -> bytes | None:
        return self._key


class RecordingTransport:
    def __init__(self, *, delivery_error: str | None = None) -> None:
        self.messages: list[tuple[str, bytes, bytes | None]] = []
        self.poll_calls = 0
        self.flush_calls = 0
        self.delivery_error = delivery_error
        self._pending: list[tuple[Any, FakeMessage]] = []

    def produce(self, topic, value, key=None, on_delivery=None):
        offset = len(self.messages)
        self.messages.append((topic, value, key))
        if on_delivery is not None:
            self._pending.append((on_delivery, FakeMessage(topic, 0, offset, key)))

    def poll(self, timeout=0.0):
        self.poll_calls += 1
        return 0

    def flush(self, timeout=10.0):
        self.flush_calls += 1
        while self._pending:
            callback, msg = self._pending.pop(0)
            callback(self.delivery_error, msg)
        return 0


def test_producer_config_from_env_and_validation():
    config = KafkaProducerConfig.from_env(
        {
            "KAFKA_BOOTSTRAP_SERVERS": "broker:29092",
            "KAFKA_TOPIC": "events.raw",
            "KAFKA_CLIENT_ID": "test-client",
        }
    )

    assert config.bootstrap_servers == "broker:29092"
    assert config.topic == "events.raw"
    assert config.client_id == "test-client"
    assert config.to_confluent_config()["acks"] == "all"

    with pytest.raises(ValueError, match="Unsupported acks"):
        KafkaProducerConfig(acks="invalid")

    with pytest.raises(ValueError, match="non-empty"):
        KafkaProducerConfig(topic="   ")


def test_kafka_event_producer_sends_and_flushes_events():
    transport = RecordingTransport()
    producer = KafkaEventProducer(KafkaProducerConfig(topic="events.raw"), transport=transport)
    events = [make_purchase_event(Random(1)), make_purchase_event(Random(2))]

    sent = producer.send_batch(events)

    assert sent == 2
    assert len(transport.messages) == 2
    assert transport.poll_calls == 2
    assert transport.flush_calls == 1
    topic, raw_value, key = transport.messages[0]
    assert topic == "events.raw"
    assert key == str(events[0].user_id).encode("utf-8")
    assert json.loads(raw_value.decode("utf-8")) == events[0].to_dict()


def test_delivery_callbacks_track_acknowledgements_and_failures():
    reports: list[DeliveryReport] = []
    ok_transport = RecordingTransport()
    ok_producer = KafkaEventProducer(
        KafkaProducerConfig(topic="events.raw"),
        transport=ok_transport,
        on_delivery=reports.append,
    )
    ok_producer.send_batch([make_purchase_event(Random(1)), make_purchase_event(Random(2))])

    assert ok_producer.stats.acknowledged == 2
    assert ok_producer.stats.failed == 0
    assert [report.offset for report in reports] == [0, 1]
    assert all(report.ok for report in reports)

    fail_reports: list[DeliveryReport] = []
    failing_transport = RecordingTransport(delivery_error="Broker timeout")
    failing_producer = KafkaEventProducer(
        KafkaProducerConfig(topic="events.raw"),
        transport=failing_transport,
        on_delivery=fail_reports.append,
    )
    failing_producer.send_batch([make_purchase_event(Random(3))], raise_on_failure=False)

    assert failing_producer.stats.acknowledged == 0
    assert failing_producer.stats.failed == 1
    assert failing_producer.stats.last_error == "Broker timeout"
    assert fail_reports[0].ok is False

    with pytest.raises(KafkaDeliveryError, match="failed=1"):
        failing_producer.send_batch([make_purchase_event(Random(4))])


def test_send_batch_raises_when_flush_leaves_unflushed_messages():
    class UnflushedTransport(RecordingTransport):
        def flush(self, timeout=10.0):
            super().flush(timeout)
            return 2

    producer = KafkaEventProducer(
        KafkaProducerConfig(topic="events.raw"),
        transport=UnflushedTransport(),
    )
    with pytest.raises(KafkaDeliveryError, match="unflushed=2"):
        producer.send_batch([make_purchase_event(Random(6))])


def test_retry_policy_config_mapping_and_validation():
    config = KafkaProducerConfig(
        retry_policy=ProducerRetryPolicy(retries=8, retry_backoff_ms=100, delivery_timeout_ms=15000)
    )
    confluent = config.to_confluent_config()

    assert confluent["retries"] == 8
    assert confluent["retry.backoff.ms"] == 100
    assert confluent["delivery.timeout.ms"] == 15000
    assert confluent["enable.idempotence"] is True

    with pytest.raises(ValueError, match="enable_idempotence requires acks='all'"):
        KafkaProducerConfig(acks="1", retry_policy=ProducerRetryPolicy(enable_idempotence=True))

    with pytest.raises(ValueError, match="retries must be a non-negative integer"):
        ProducerRetryPolicy(retries=-1)

    for bad_backoff in (float("nan"), float("inf"), -0.1, True):
        with pytest.raises(ValueError, match="buffer_backoff_s"):
            ProducerRetryPolicy(buffer_backoff_s=bad_backoff)


def test_producer_retries_and_recovers_on_transient_buffer_error():
    class FlakyBufferTransport(RecordingTransport):
        def __init__(self, fail_times: int) -> None:
            super().__init__()
            self.remaining_failures = fail_times

        def produce(self, topic, value, key=None, on_delivery=None):
            if self.remaining_failures > 0:
                self.remaining_failures -= 1
                raise BufferError("Local queue full")
            super().produce(topic, value, key=key, on_delivery=on_delivery)

    transport = FlakyBufferTransport(fail_times=2)
    producer = KafkaEventProducer(
        KafkaProducerConfig(
            retry_policy=ProducerRetryPolicy(buffer_retries=2, buffer_backoff_s=0.0)
        ),
        transport=transport,
    )
    producer.send_event(make_purchase_event(Random(5)))
    assert len(transport.messages) == 1

    exhausted_transport = FlakyBufferTransport(fail_times=3)
    exhausted_producer = KafkaEventProducer(
        KafkaProducerConfig(
            retry_policy=ProducerRetryPolicy(buffer_retries=1, buffer_backoff_s=0.0)
        ),
        transport=exhausted_transport,
    )
    with pytest.raises(BufferError, match="Local queue full"):
        exhausted_producer.send_event(make_purchase_event(Random(5)))


def test_producer_context_manager_flushes_and_works_with_generator_stream():
    def publish_stream(producer: EventProducer, events) -> int:
        return producer.send_batch(events)

    transport = RecordingTransport()
    with KafkaEventProducer(
        KafkaProducerConfig(topic="events.raw"),
        transport=transport,
    ) as producer:
        sent = publish_stream(producer, generate(3, seed=7, event_types=("purchase", "click")))

    assert sent == 3
    assert transport.flush_calls == 2
    assert producer.stats.acknowledged == 3


def test_confluent_producer_adapter_wires_config_and_delegates_calls(monkeypatch):
    created_configs: list[dict[str, Any]] = []
    calls: list[tuple[str, Any]] = []

    class StubConfluentProducer:
        def __init__(self, conf: dict[str, Any]) -> None:
            created_configs.append(conf)

        def produce(self, topic: str, **kwargs: Any) -> None:
            calls.append(("produce", (topic, kwargs)))

        def poll(self, timeout: float = 0.0) -> int:
            calls.append(("poll", timeout))
            return 1

        def flush(self, timeout: float = 10.0) -> int:
            calls.append(("flush", timeout))
            return 0

    monkeypatch.setattr("streaming_platform.kafka.producer.Producer", StubConfluentProducer)

    config = KafkaProducerConfig(bootstrap_servers="kafka:29092", topic="events.raw")
    adapter = ConfluentProducerAdapter(config)
    adapter.produce("events.raw", b"payload", key=b"42")
    assert adapter.poll(0.1) == 1
    assert adapter.flush(2.0) == 0

    assert created_configs[0]["bootstrap.servers"] == "kafka:29092"
    assert calls[0][0] == "produce"
    assert calls[1] == ("poll", 0.1)
    assert calls[2] == ("flush", 2.0)
