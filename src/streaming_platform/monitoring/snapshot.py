"""Collect unified, structured Flink + Kafka pipeline metrics snapshots."""

import argparse
import json
import sys
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from urllib.request import urlopen

from streaming_platform.env import load_env_mapping
from streaming_platform.flink.health import (
    FlinkClusterOverview,
    FlinkHealthError,
    find_target_job,
)
from streaming_platform.flink.recovery import DEFAULT_JOB_NAME
from streaming_platform.flink.rest_client import FlinkRestClient
from streaming_platform.monitoring.flink_metrics import (
    BackpressureSummary,
    CheckpointHealthMetrics,
    JobHealthStatus,
    read_backpressure_metrics,
    read_checkpoint_health,
    read_job_health,
)
from streaming_platform.monitoring.kafka_lag import (
    DEFAULT_LAG_GROUP_ID,
    DEFAULT_LAG_TOPIC,
    ConsumerLagSnapshot,
    KafkaLagError,
    observe_consumer_lag,
)

METRICS_SNAPSHOT_SCHEMA_VERSION = "1.0"


@dataclass(frozen=True)
class PipelineMetricsSnapshot:
    """Unified read-only observability snapshot across Flink and Kafka."""

    schema_version: str
    captured_at_utc: str
    cluster: FlinkClusterOverview
    job_health: JobHealthStatus
    checkpoints: CheckpointHealthMetrics
    backpressure: BackpressureSummary
    kafka_lag: ConsumerLagSnapshot | None

    def to_dict(self) -> dict[str, Any]:
        return {
            "schema_version": self.schema_version,
            "captured_at_utc": self.captured_at_utc,
            "cluster": self.cluster.to_dict(),
            "job_health": self.job_health.to_dict(),
            "checkpoints": self.checkpoints.to_dict(),
            "backpressure": self.backpressure.to_dict(),
            "kafka_lag": self.kafka_lag.to_dict() if self.kafka_lag is not None else None,
        }


def collect_metrics_snapshot(
    *,
    rest_url: str | None = None,
    job_id: str | None = None,
    job_name: str | None = DEFAULT_JOB_NAME,
    bootstrap_servers: str | None = None,
    topic: str | None = None,
    group_id: str | None = None,
    skip_kafka: bool = False,
    timeout_s: float = 5.0,
    opener: Callable[..., Any] = urlopen,
    consumer_factory: Callable[[dict[str, Any]], Any] | None = None,
    now_ms: int | None = None,
) -> PipelineMetricsSnapshot:
    """Collect a complete structured pipeline metrics snapshot."""
    client = FlinkRestClient(rest_url, timeout_s=timeout_s, opener=opener)
    cluster = client.get_overview()
    target = find_target_job({"jobs": client.list_jobs()}, job_id=job_id, job_name=job_name)
    resolved_jid = target.get("jid")
    if not isinstance(resolved_jid, str) or not resolved_jid:
        raise FlinkHealthError("Matched Flink job entry missing 'jid'")
    job_details = client.get_job_details(resolved_jid)

    job_health = read_job_health(client, job_id=resolved_jid, job_details=job_details)
    checkpoints = read_checkpoint_health(client, resolved_jid, now_ms=now_ms)
    backpressure = read_backpressure_metrics(client, resolved_jid, job_details=job_details)

    kafka_lag: ConsumerLagSnapshot | None = None
    if not skip_kafka:
        env = load_env_mapping()
        resolved_bootstrap = (
            bootstrap_servers
            if bootstrap_servers is not None
            else env.get("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092")
        )
        resolved_topic = (
            topic if topic is not None else env.get("KAFKA_RAW_TOPIC", DEFAULT_LAG_TOPIC)
        )
        resolved_group_id = (
            group_id
            if group_id is not None
            else env.get("FLINK_KAFKA_GROUP_ID", DEFAULT_LAG_GROUP_ID)
        )
        kafka_lag = observe_consumer_lag(
            bootstrap_servers=resolved_bootstrap,
            topic=resolved_topic,
            group_id=resolved_group_id,
            timeout_s=timeout_s,
            consumer_factory=consumer_factory,
        )

    captured_dt = (
        datetime.fromtimestamp(now_ms / 1000, tz=UTC) if now_ms is not None else datetime.now(UTC)
    )
    return PipelineMetricsSnapshot(
        schema_version=METRICS_SNAPSHOT_SCHEMA_VERSION,
        captured_at_utc=captured_dt.isoformat(),
        cluster=cluster,
        job_health=job_health,
        checkpoints=checkpoints,
        backpressure=backpressure,
        kafka_lag=kafka_lag,
    )


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Capture a structured pipeline metrics snapshot")
    parser.add_argument("--rest-url", default=None, help="Base Flink REST URL")
    parser.add_argument("--job-id", default=None, help="Explicit Flink job ID")
    parser.add_argument("--job-name", default=DEFAULT_JOB_NAME, help="Target Flink job name")
    parser.add_argument("--bootstrap-servers", default=None, help="Kafka bootstrap servers")
    parser.add_argument(
        "--topic",
        default=None,
        help="Kafka topic for lag lookup (defaults to KAFKA_RAW_TOPIC or events.raw)",
    )
    parser.add_argument(
        "--group-id",
        default=None,
        help="Kafka consumer group ID (defaults to FLINK_KAFKA_GROUP_ID or flink-sql-initial)",
    )
    parser.add_argument("--skip-kafka", action="store_true", help="Collect Flink metrics only")
    parser.add_argument(
        "--output",
        type=Path,
        default=None,
        help="Optional NDJSON file path to append the snapshot",
    )
    parser.add_argument("--timeout", type=float, default=5.0, help="Network timeout in seconds")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        snapshot = collect_metrics_snapshot(
            rest_url=args.rest_url,
            job_id=args.job_id,
            job_name=args.job_name,
            bootstrap_servers=args.bootstrap_servers,
            topic=args.topic,
            group_id=args.group_id,
            skip_kafka=args.skip_kafka,
            timeout_s=args.timeout,
        )
        payload = snapshot.to_dict()
        if args.output is not None:
            if args.output.exists() and args.output.is_dir():
                raise ValueError(f"Output path must not be a directory: {args.output}")
            args.output.parent.mkdir(parents=True, exist_ok=True)
            with args.output.open("a", encoding="utf-8") as handle:
                handle.write(json.dumps(payload) + "\n")
    except (FlinkHealthError, KafkaLagError, ValueError, OSError) as exc:
        print(json.dumps({"status": "error", "error": str(exc)}), file=sys.stderr)
        return 1

    print(json.dumps(payload))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
