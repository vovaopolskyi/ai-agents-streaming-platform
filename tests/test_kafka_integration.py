import os
from uuid import uuid4

import pytest

from streaming_platform.generator import generate
from streaming_platform.kafka.consumer import (
    ConsumedMessage,
    KafkaConsumerConfig,
    KafkaEventConsumer,
)
from streaming_platform.kafka.producer import (
    DeliveryReport,
    KafkaEventProducer,
    KafkaProducerConfig,
)
from tests.conftest import isolated_compose_stack

pytestmark = pytest.mark.skipif(
    os.environ.get("RUN_DOCKER_TESTS") != "1",
    reason="Set RUN_DOCKER_TESTS=1 to run live Kafka integration tests",
)


@pytest.fixture(scope="module")
def kafka_bootstrap():
    with isolated_compose_stack("kafka", "kafka-init") as stack:
        yield stack.bootstrap_servers


def test_live_kafka_producer_delivers_mixed_events(kafka_bootstrap):
    reports: list[DeliveryReport] = []
    events = list(generate(6, seed=42, event_types=("purchase", "click", "view")))
    config = KafkaProducerConfig(bootstrap_servers=kafka_bootstrap, topic="events.raw")

    with KafkaEventProducer(config, on_delivery=reports.append) as producer:
        sent = producer.send_batch(events)

    assert sent == 6
    assert producer.stats.acknowledged == 6
    assert producer.stats.failed == 0
    assert len(reports) == 6
    assert all(report.ok and report.topic == "events.raw" for report in reports)
    assert all(report.offset is not None and report.offset >= 0 for report in reports)


def test_live_kafka_consumer_round_trip_and_manual_commit(kafka_bootstrap):
    events = list(generate(5, seed=99, event_types=("purchase",)))
    producer_config = KafkaProducerConfig(bootstrap_servers=kafka_bootstrap, topic="purchases")
    with KafkaEventProducer(producer_config) as producer:
        sent = producer.send_batch(events)
    assert sent == 5

    received: list[ConsumedMessage] = []
    consumer_config = KafkaConsumerConfig(
        bootstrap_servers=kafka_bootstrap,
        topics=("purchases",),
        group_id=f"integration-test-{uuid4().hex[:8]}",
        auto_offset_reset="earliest",
        enable_auto_commit=False,
        poll_timeout_s=1.0,
    )
    with KafkaEventConsumer(consumer_config) as consumer:
        processed = consumer.consume_with_manual_commit(
            received.append,
            max_messages=5,
            empty_polls_limit=15,
        )

    assert processed == 5
    assert consumer.stats.consumed == 5
    assert consumer.stats.invalid == 0
    assert {item.event.event_id for item in received} == {e["event_id"] for e in events}
    for item in received:
        assert item.key == str(item.event.user_id)
