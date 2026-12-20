import json
from types import SimpleNamespace
from typing import Any
from urllib.parse import urlparse

from confluent_kafka import TopicPartition

from streaming_platform.monitoring import snapshot


class _FakeResponse:
    def __init__(self, payload: Any, status: int = 200) -> None:
        self._body = json.dumps(payload).encode("utf-8")
        self.status = status

    def __enter__(self) -> "_FakeResponse":
        return self

    def __exit__(self, *args: object) -> None:
        return None

    def read(self) -> bytes:
        return self._body


def _mock_opener(routes: dict[str, Any]):
    def _open(request, timeout: float = 5.0):
        parsed = urlparse(request.full_url)
        key = parsed.path + (f"?{parsed.query}" if parsed.query else "")
        if key in routes:
            return _FakeResponse(routes[key])
        raise AssertionError(f"Unexpected URL: {request.full_url}")

    return _open


class _FakeLagConsumer:
    def list_topics(self, topic=None, timeout=-1):
        return SimpleNamespace(
            topics={topic: SimpleNamespace(error=None, partitions={0: object(), 1: object()})}
        )

    def committed(self, partitions, timeout=-1):
        return [TopicPartition(tp.topic, tp.partition, 10) for tp in partitions]

    def get_watermark_offsets(self, partition, timeout=-1, cached=False):
        return (0, 12 if partition.partition == 0 else 10)

    def close(self):
        return None


def test_collect_metrics_snapshot_combines_flink_and_kafka_metrics(tmp_path):
    opener = _mock_opener(
        {
            "/overview": {
                "flink-version": "1.20.1",
                "taskmanagers": 1,
                "slots-total": 2,
                "slots-available": 1,
                "jobs-running": 1,
                "jobs-finished": 0,
                "jobs-failed": 0,
            },
            "/jobs/overview": {
                "jobs": [
                    {"jid": "job-1", "name": "streaming-platform-initial-job", "state": "RUNNING"}
                ]
            },
            "/jobs/job-1": {
                "jid": "job-1",
                "name": "streaming-platform-initial-job",
                "state": "RUNNING",
                "start-time": 1000,
                "end-time": -1,
                "duration": 20000,
                "status-counts": {"RUNNING": 1},
                "vertices": [
                    {
                        "id": "v1",
                        "name": "Source -> Sink",
                        "metrics": {"read-records": 0, "write-records": 20},
                    }
                ],
            },
            "/jobs/job-1/exceptions": {"root-exception": None, "exceptionHistory": {"entries": []}},
            "/jobs/job-1/checkpoints": {
                "counts": {
                    "total": 2,
                    "completed": 2,
                    "failed": 0,
                    "in_progress": 0,
                    "restored": 0,
                },
                "latest": {
                    "completed": {
                        "id": 2,
                        "end_to_end_duration": 80,
                        "state_size": 1024,
                        "latest_ack_timestamp": 1_000_000,
                    }
                },
                "history": [{"id": 2, "status": "COMPLETED"}],
            },
            "/jobs/job-1/vertices/v1/backpressure": {
                "status": "ok",
                "backpressure-level": "ok",
                "subtasks": [{"subtask": 0, "ratio": 0.0, "idleRatio": 0.9, "busyRatio": 0.1}],
            },
        }
    )

    requested_paths: list[str] = []

    def tracking_opener(request, timeout: float = 5.0):
        requested_paths.append(urlparse(request.full_url).path)
        return opener(request, timeout=timeout)

    snap = snapshot.collect_metrics_snapshot(
        rest_url="http://127.0.0.1:8081",
        opener=tracking_opener,
        consumer_factory=lambda _: _FakeLagConsumer(),
        now_ms=1_005_000,
    )
    payload = snap.to_dict()

    assert requested_paths.count("/jobs/job-1") == 1
    assert payload["schema_version"] == "1.0"
    assert payload["cluster"]["flink_version"] == "1.20.1"
    assert payload["job_health"]["state"] == "RUNNING"
    assert payload["checkpoints"]["checkpoint_age_ms"] == 5000
    assert payload["backpressure"]["max_busy_ratio"] == 0.1
    assert payload["kafka_lag"]["total_lag"] == 2


def test_collect_metrics_snapshot_uses_env_topic_and_group_defaults(monkeypatch):
    monkeypatch.setenv("KAFKA_RAW_TOPIC", "custom.raw")
    monkeypatch.setenv("FLINK_KAFKA_GROUP_ID", "custom-flink-group")
    opener = _mock_opener(
        {
            "/overview": {
                "flink-version": "1.20.1",
                "taskmanagers": 1,
                "slots-total": 2,
                "slots-available": 1,
                "jobs-running": 1,
                "jobs-finished": 0,
                "jobs-failed": 0,
            },
            "/jobs/overview": {
                "jobs": [
                    {"jid": "job-1", "name": "streaming-platform-initial-job", "state": "RUNNING"}
                ]
            },
            "/jobs/job-1": {
                "jid": "job-1",
                "name": "streaming-platform-initial-job",
                "state": "RUNNING",
                "start-time": 1000,
                "end-time": -1,
                "duration": 20000,
                "status-counts": {"RUNNING": 1},
                "vertices": [],
            },
            "/jobs/job-1/exceptions": {"root-exception": None, "exceptionHistory": {"entries": []}},
            "/jobs/job-1/checkpoints": {
                "counts": {
                    "total": 1,
                    "completed": 1,
                    "failed": 0,
                    "in_progress": 0,
                    "restored": 0,
                },
            },
        }
    )

    snap = snapshot.collect_metrics_snapshot(
        rest_url="http://127.0.0.1:8081",
        opener=opener,
        consumer_factory=lambda _: _FakeLagConsumer(),
        now_ms=1_005_000,
    )

    assert snap.kafka_lag is not None
    assert snap.kafka_lag.topic == "custom.raw"
    assert snap.kafka_lag.group_id == "custom-flink-group"
