import json
from random import Random

import pytest

from streaming_platform.events import make_purchase_event
from streaming_platform.kafka.producer import KafkaEventProducer, KafkaProducerConfig


class RecordingTransport:
    def __init__(self) -> None:
        self.messages: list[tuple[str, bytes, bytes | None]] = []
        self.poll_calls = 0
        self.flush_calls = 0

    def produce(self, topic, value, key=None, on_delivery=None):
        self.messages.append((topic, value, key))

    def poll(self, timeout=0.0):
        self.poll_calls += 1
        return 0

    def flush(self, timeout=10.0):
        self.flush_calls += 1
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
