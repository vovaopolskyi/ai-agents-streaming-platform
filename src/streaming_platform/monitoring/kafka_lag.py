"""Observe Kafka consumer-group lag across partitions without consuming messages."""

import math
import time
from collections.abc import Callable
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from typing import Any, Protocol

from confluent_kafka import Consumer, KafkaError, KafkaException, TopicPartition

from streaming_platform.kafka import require_non_empty

DEFAULT_LAG_TOPIC = "events.raw"
DEFAULT_LAG_GROUP_ID = "flink-sql-initial"

_TRANSIENT_COORDINATOR_ERRORS = {
    KafkaError.NOT_COORDINATOR,
    KafkaError.COORDINATOR_LOAD_IN_PROGRESS,
    KafkaError.COORDINATOR_NOT_AVAILABLE,
}


def _is_transient_coordinator_error(exc: KafkaException) -> bool:
    if not exc.args:
        return False
    err = exc.args[0]
    code_fn = getattr(err, "code", None)
    return callable(code_fn) and code_fn() in _TRANSIENT_COORDINATOR_ERRORS


class KafkaLagError(RuntimeError):
    """Raised when Kafka metadata, watermarks, or committed offsets cannot be read."""


class _LagReaderConsumer(Protocol):
    def list_topics(self, topic: str | None = None, timeout: float = -1) -> Any: ...
    def committed(
        self, partitions: list[TopicPartition], timeout: float = -1
    ) -> list[TopicPartition]: ...
    def get_watermark_offsets(
        self, partition: TopicPartition, timeout: float = -1, cached: bool = False
    ) -> tuple[int, int]: ...
    def close(self) -> None: ...


@dataclass(frozen=True)
class PartitionLag:
    """Lag metrics for a single Kafka topic partition."""

    topic: str
    partition: int
    committed_offset: int | None
    low_watermark: int
    high_watermark: int
    lag: int

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class ConsumerLagSnapshot:
    """Aggregated consumer-group lag across all partitions of a topic."""

    bootstrap_servers: str
    group_id: str
    topic: str
    total_lag: int
    partitions: tuple[PartitionLag, ...]
    observed_at_utc: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "bootstrap_servers": self.bootstrap_servers,
            "group_id": self.group_id,
            "topic": self.topic,
            "total_lag": self.total_lag,
            "partitions": [part.to_dict() for part in self.partitions],
            "observed_at_utc": self.observed_at_utc,
        }


def compute_partition_lag(
    *,
    topic: str,
    partition: int,
    committed_offset: int,
    low_watermark: int,
    high_watermark: int,
) -> PartitionLag:
    """Calculate safe non-negative lag for a partition, handling uncommitted (-1001) offsets."""
    if high_watermark < 0:
        raise KafkaLagError(
            f"Invalid negative high watermark {high_watermark} for {topic}-{partition}"
        )

    has_commit = committed_offset >= 0
    normalized_commit = committed_offset if has_commit else None
    effective_offset = committed_offset if has_commit else max(0, low_watermark)
    lag = max(0, high_watermark - effective_offset)

    return PartitionLag(
        topic=topic,
        partition=partition,
        committed_offset=normalized_commit,
        low_watermark=max(0, low_watermark),
        high_watermark=high_watermark,
        lag=lag,
    )


def observe_consumer_lag(
    *,
    bootstrap_servers: str = "127.0.0.1:9092",
    topic: str = DEFAULT_LAG_TOPIC,
    group_id: str = DEFAULT_LAG_GROUP_ID,
    timeout_s: float = 5.0,
    consumer_factory: Callable[[dict[str, Any]], _LagReaderConsumer] | None = None,
) -> ConsumerLagSnapshot:
    """Query committed offsets and end watermarks from Kafka to compute consumer lag."""
    cleaned_bootstrap = require_non_empty(bootstrap_servers, "bootstrap_servers")
    cleaned_topic = require_non_empty(topic, "topic")
    cleaned_group = require_non_empty(group_id, "group_id")
    if isinstance(timeout_s, bool) or not math.isfinite(timeout_s) or timeout_s <= 0:
        raise ValueError("timeout_s must be a positive finite number")

    factory = consumer_factory or (lambda conf: Consumer(conf))
    consumer = factory(
        {
            "bootstrap.servers": cleaned_bootstrap,
            "group.id": cleaned_group,
            "enable.auto.commit": False,
        }
    )

    try:
        metadata = consumer.list_topics(topic=cleaned_topic, timeout=timeout_s)
        topic_meta = metadata.topics.get(cleaned_topic)
        if topic_meta is None or topic_meta.error is not None or not topic_meta.partitions:
            raise KafkaLagError(
                f"Kafka topic {cleaned_topic!r} metadata unavailable on {cleaned_bootstrap}"
            )

        partition_ids = sorted(topic_meta.partitions)
        tps = [TopicPartition(cleaned_topic, pid) for pid in partition_ids]
        commit_deadline = time.monotonic() + timeout_s
        while True:
            remaining = max(0.1, commit_deadline - time.monotonic())
            try:
                committed = consumer.committed(tps, timeout=remaining)
                break
            except KafkaException as exc:
                if not _is_transient_coordinator_error(exc) or time.monotonic() >= commit_deadline:
                    raise
                time.sleep(min(0.25, max(0.0, commit_deadline - time.monotonic())))

        partitions: list[PartitionLag] = []
        for tp in committed:
            if tp.error is not None:
                raise KafkaLagError(
                    f"Failed reading committed offset for "
                    f"{cleaned_topic}-{tp.partition}: {tp.error}"
                )
            watermarks = consumer.get_watermark_offsets(
                TopicPartition(cleaned_topic, tp.partition),
                timeout=timeout_s,
                cached=False,
            )
            if watermarks is None:
                raise KafkaLagError(
                    f"Timed out fetching watermarks for {cleaned_topic}-{tp.partition}"
                )
            low, high = watermarks
            partitions.append(
                compute_partition_lag(
                    topic=cleaned_topic,
                    partition=tp.partition,
                    committed_offset=tp.offset,
                    low_watermark=low,
                    high_watermark=high,
                )
            )
    except KafkaException as exc:
        raise KafkaLagError(f"Failed to observe Kafka consumer lag: {exc}") from exc
    finally:
        consumer.close()

    return ConsumerLagSnapshot(
        bootstrap_servers=cleaned_bootstrap,
        group_id=cleaned_group,
        topic=cleaned_topic,
        total_lag=sum(p.lag for p in partitions),
        partitions=tuple(partitions),
        observed_at_utc=datetime.now(UTC).isoformat(),
    )
