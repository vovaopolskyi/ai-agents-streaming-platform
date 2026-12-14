import json
from random import Random
from typing import Any

import pytest

from streaming_platform.events import make_purchase_event
from streaming_platform.kafka.producer import (
    DeliveryReport,
    KafkaEventProducer,
    KafkaProducerConfig,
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
    failing_producer.send_batch([make_purchase_event(Random(3))])

    assert failing_producer.stats.acknowledged == 0
    assert failing_producer.stats.failed == 1
    assert failing_producer.stats.last_error == "Broker timeout"
    assert fail_reports[0].ok is False
