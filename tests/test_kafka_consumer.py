import json
from random import Random
from typing import Any

import pytest
from confluent_kafka import KafkaError

from streaming_platform.events import make_purchase_event
from streaming_platform.kafka.consumer import (
    ConfluentConsumerAdapter,
    ConsumerPollError,
    KafkaConsumerConfig,
    KafkaEventConsumer,
)
from streaming_platform.validation import EventValidationError


class FakeConsumedRecord:
    def __init__(
        self,
        *,
        topic: str = "purchases",
        partition: int = 0,
        offset: int = 0,
        key: bytes | None = None,
        value: bytes = b"{}",
        error: Any = None,
    ) -> None:
        self._topic = topic
        self._partition = partition
        self._offset = offset
        self._key = key
        self._value = value
        self._error = error

    def topic(self) -> str:
        return self._topic

    def partition(self) -> int:
        return self._partition

    def offset(self) -> int:
        return self._offset

    def key(self) -> bytes | None:
        return self._key

    def value(self) -> bytes:
        return self._value

    def error(self) -> Any:
        return self._error


class FakeConsumerTransport:
    def __init__(self, records: list[FakeConsumedRecord | None]) -> None:
        self._records = list(records)
        self.subscribed_topics: list[list[str]] = []
        self.committed: list[tuple[Any, bool]] = []
        self.closed = False

    def subscribe(self, topics: list[str]) -> None:
        self.subscribed_topics.append(topics)

    def poll(self, timeout: float = 1.0) -> Any:
        if not self._records:
            return None
        return self._records.pop(0)

    def commit(self, message: Any = None, asynchronous: bool = False) -> None:
        self.committed.append((message, asynchronous))

    def close(self) -> None:
        self.closed = True


def test_consumer_config_from_env_and_validation():
    config = KafkaConsumerConfig.from_env(
        {
            "KAFKA_BOOTSTRAP_SERVERS": "kafka:29092",
            "KAFKA_TOPIC": "purchases,events.raw",
            "KAFKA_GROUP_ID": "flink-group",
        }
    )

    assert config.bootstrap_servers == "kafka:29092"
    assert config.topics == ("purchases", "events.raw")
    assert config.group_id == "flink-group"
    assert config.to_confluent_config()["enable.auto.commit"] is False

    with pytest.raises(ValueError, match="Unsupported auto_offset_reset"):
        KafkaConsumerConfig(auto_offset_reset="beginning")

    with pytest.raises(ValueError, match="topics must be a non-empty"):
        KafkaConsumerConfig(topics=())


def test_kafka_event_consumer_polls_and_decodes_events():
    event = make_purchase_event(Random(7))
    record = FakeConsumedRecord(
        topic="purchases",
        partition=1,
        offset=42,
        key=str(event.user_id).encode("utf-8"),
        value=json.dumps(event.to_dict()).encode("utf-8"),
    )
    transport = FakeConsumerTransport([record, None])

    with KafkaEventConsumer(KafkaConsumerConfig(), transport=transport) as consumer:
        first = consumer.poll_once()
        second = consumer.poll_once()

    assert transport.subscribed_topics == [["purchases"]]
    assert first is not None
    assert first.event == event
    assert first.partition == 1
    assert first.offset == 42
    assert first.key == str(event.user_id)
    assert second is None
    assert transport.closed is True


def test_confluent_consumer_adapter_wires_config_and_delegates(monkeypatch):
    created: list[dict[str, Any]] = []
    calls: list[tuple[str, Any]] = []

    class StubConfluentConsumer:
        def __init__(self, conf: dict[str, Any]) -> None:
            created.append(conf)

        def subscribe(self, topics: list[str]) -> None:
            calls.append(("subscribe", topics))

        def poll(self, timeout: float = 1.0) -> Any:
            calls.append(("poll", timeout))
            return None

        def commit(self, **kwargs: Any) -> None:
            calls.append(("commit", kwargs))

        def close(self) -> None:
            calls.append(("close", None))

    monkeypatch.setattr("streaming_platform.kafka.consumer.Consumer", StubConfluentConsumer)

    adapter = ConfluentConsumerAdapter(KafkaConsumerConfig(group_id="g1"))
    adapter.subscribe(["purchases"])
    assert adapter.poll(0.5) is None
    adapter.commit(asynchronous=False)
    adapter.close()

    assert created[0]["group.id"] == "g1"
    assert calls == [
        ("subscribe", ["purchases"]),
        ("poll", 0.5),
        ("commit", {"asynchronous": False}),
        ("close", None),
    ]


class FakeKafkaError:
    def __init__(self, code: int, message: str) -> None:
        self._code = code
        self._message = message

    def code(self) -> int:
        return self._code

    def __str__(self) -> str:
        return self._message


def test_consumer_handles_partition_eof_and_fatal_broker_errors():
    eof_record = FakeConsumedRecord(error=FakeKafkaError(KafkaError._PARTITION_EOF, "EOF"))
    broker_err = FakeConsumedRecord(error=FakeKafkaError(KafkaError.BROKER_NOT_AVAILABLE, "Down"))
    transport = FakeConsumerTransport([eof_record, broker_err])

    consumer = KafkaEventConsumer(KafkaConsumerConfig(), transport=transport)

    assert consumer.poll_once() is None
    assert consumer.stats.eof_events == 1

    with pytest.raises(ConsumerPollError, match="Down"):
        consumer.poll_once()
    assert consumer.stats.errors == 1


def test_consumer_rejects_or_routes_invalid_event_payloads():
    bad_record = FakeConsumedRecord(offset=9, value=b'{"event_type":"purchase"}')
    strict_consumer = KafkaEventConsumer(
        KafkaConsumerConfig(),
        transport=FakeConsumerTransport([bad_record]),
    )

    with pytest.raises(EventValidationError, match="Missing required field"):
        strict_consumer.poll_once()
    assert strict_consumer.stats.invalid == 1

    routed: list[tuple[int, str]] = []
    dlq_consumer = KafkaEventConsumer(
        KafkaConsumerConfig(),
        transport=FakeConsumerTransport([bad_record]),
        on_invalid_message=lambda msg, exc: routed.append((msg.offset(), str(exc))),
    )

    assert dlq_consumer.poll_once() is None
    assert dlq_consumer.stats.invalid == 1
    assert len(routed) == 1
    assert routed[0][0] == 9


def test_manual_commit_only_commits_successfully_processed_messages():
    e1 = make_purchase_event(Random(1))
    e2 = make_purchase_event(Random(2))
    r1 = FakeConsumedRecord(offset=10, value=json.dumps(e1.to_dict()).encode("utf-8"))
    r2 = FakeConsumedRecord(offset=11, value=json.dumps(e2.to_dict()).encode("utf-8"))
    transport = FakeConsumerTransport([r1, r2])

    seen_offsets: list[int] = []

    def flaky_handler(msg):
        if msg.offset == 11:
            raise RuntimeError("downstream write failed")
        seen_offsets.append(msg.offset)

    with (
        KafkaEventConsumer(KafkaConsumerConfig(), transport=transport) as consumer,
        pytest.raises(RuntimeError, match="downstream write failed"),
    ):
        consumer.consume_with_manual_commit(flaky_handler, max_messages=2)

    assert seen_offsets == [10]
    assert transport.committed == [(r1, False)]


def test_manual_commit_commits_routed_invalid_messages_without_tripping_empty_polls():
    bad_records = [
        FakeConsumedRecord(offset=i, value=b'{"event_type":"purchase"}') for i in range(6)
    ]
    valid_event = make_purchase_event(Random(7))
    valid_record = FakeConsumedRecord(
        offset=6,
        value=json.dumps(valid_event.to_dict()).encode("utf-8"),
    )
    transport = FakeConsumerTransport([*bad_records, valid_record])

    routed_offsets: list[int] = []
    processed_offsets: list[int] = []
    with KafkaEventConsumer(
        KafkaConsumerConfig(),
        transport=transport,
        on_invalid_message=lambda msg, exc: routed_offsets.append(msg.offset()),
    ) as consumer:
        processed = consumer.consume_with_manual_commit(
            lambda msg: processed_offsets.append(msg.offset),
            max_messages=1,
            empty_polls_limit=2,
        )

    assert processed == 1
    assert routed_offsets == [0, 1, 2, 3, 4, 5]
    assert processed_offsets == [6]
    assert len(transport.committed) == 7
    assert transport.committed[-1] == (valid_record, False)
