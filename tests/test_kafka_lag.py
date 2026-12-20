from types import SimpleNamespace

import pytest
from confluent_kafka import OFFSET_INVALID, TopicPartition

from streaming_platform.monitoring.kafka_lag import (
    KafkaLagError,
    compute_partition_lag,
    observe_consumer_lag,
)


class _FakeLagConsumer:
    def __init__(
        self,
        *,
        partitions: list[int],
        committed: dict[int, int],
        watermarks: dict[int, tuple[int, int]],
    ) -> None:
        self._partitions = partitions
        self._committed = committed
        self._watermarks = watermarks
        self.closed = False

    def list_topics(self, topic=None, timeout=-1):
        return SimpleNamespace(
            topics={
                topic: SimpleNamespace(
                    error=None,
                    partitions={pid: object() for pid in self._partitions},
                )
            }
        )

    def committed(self, partitions, timeout=-1):
        return [
            TopicPartition(
                tp.topic, tp.partition, self._committed.get(tp.partition, OFFSET_INVALID)
            )
            for tp in partitions
        ]

    def get_watermark_offsets(self, partition, timeout=-1, cached=False):
        return self._watermarks[partition.partition]

    def close(self):
        self.closed = True


def test_compute_partition_lag_handles_committed_and_uncommitted_offsets():
    committed = compute_partition_lag(
        topic="events.raw",
        partition=0,
        committed_offset=10,
        low_watermark=0,
        high_watermark=15,
    )
    assert committed.committed_offset == 10
    assert committed.lag == 5

    uncommitted = compute_partition_lag(
        topic="events.raw",
        partition=1,
        committed_offset=OFFSET_INVALID,
        low_watermark=2,
        high_watermark=8,
    )
    assert uncommitted.committed_offset is None
    assert uncommitted.lag == 6


def test_observe_consumer_lag_aggregates_all_partitions_and_closes_consumer():
    fake = _FakeLagConsumer(
        partitions=[0, 1, 2],
        committed={0: 25, 1: OFFSET_INVALID, 2: 10},
        watermarks={0: (0, 30), 1: (0, 4), 2: (0, 10)},
    )

    snapshot = observe_consumer_lag(
        bootstrap_servers="127.0.0.1:9092",
        topic="events.raw",
        group_id="flink-sql-initial",
        consumer_factory=lambda _: fake,
    )

    assert fake.closed is True
    assert snapshot.total_lag == 9
    assert [p.lag for p in snapshot.partitions] == [5, 4, 0]


def test_observe_consumer_lag_raises_when_topic_missing():
    class _MissingTopicConsumer(_FakeLagConsumer):
        def list_topics(self, topic=None, timeout=-1):
            return SimpleNamespace(topics={})

    fake = _MissingTopicConsumer(partitions=[], committed={}, watermarks={})
    with pytest.raises(KafkaLagError, match="metadata unavailable"):
        observe_consumer_lag(consumer_factory=lambda _: fake)
    assert fake.closed is True
