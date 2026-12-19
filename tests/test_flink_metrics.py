import json
from typing import Any
from urllib.parse import urlparse

import pytest

from streaming_platform.flink.health import FlinkHealthError
from streaming_platform.flink.rest_client import FlinkRestClient
from streaming_platform.monitoring.flink_metrics import (
    read_backpressure_metrics,
    read_checkpoint_health,
    read_job_health,
)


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


def test_read_job_health_extracts_running_state_and_exception_history():
    opener = _mock_opener(
        {
            "/jobs/overview": {
                "jobs": [
                    {
                        "jid": "job-1",
                        "name": "streaming-platform-initial-job",
                        "state": "RUNNING",
                    }
                ]
            },
            "/jobs/job-1": {
                "jid": "job-1",
                "name": "streaming-platform-initial-job",
                "state": "RUNNING",
                "start-time": 1000,
                "end-time": -1,
                "duration": 5000,
                "status-counts": {"RUNNING": 2, "FAILED": 0},
            },
            "/jobs/job-1/exceptions": {
                "root-exception": None,
                "exceptionHistory": {"entries": []},
            },
        }
    )
    client = FlinkRestClient("http://127.0.0.1:8081", opener=opener)

    health = read_job_health(client)

    assert health.job_id == "job-1"
    assert health.state == "RUNNING"
    assert health.duration_ms == 5000
    assert health.exception_count == 0
    assert health.root_exception is None
    assert health.task_status_counts == {"RUNNING": 2, "FAILED": 0}


def test_read_job_health_captures_root_exception_on_failure():
    opener = _mock_opener(
        {
            "/jobs/overview": {
                "jobs": [
                    {"jid": "job-err", "name": "streaming-platform-initial-job", "state": "FAILED"}
                ]
            },
            "/jobs/job-err": {
                "jid": "job-err",
                "name": "streaming-platform-initial-job",
                "state": "FAILED",
                "start-time": 1000,
                "end-time": 2500,
                "duration": 1500,
                "status-counts": {"FAILED": 1},
            },
            "/jobs/job-err/exceptions": {
                "root-exception": "java.lang.RuntimeException: malformed json",
                "exceptionHistory": {"entries": [{"exceptionName": "RuntimeException"}]},
            },
        }
    )
    client = FlinkRestClient("http://127.0.0.1:8081", opener=opener)

    health = read_job_health(client, job_id="job-err")

    assert health.state == "FAILED"
    assert health.exception_count == 1
    assert "malformed json" in (health.root_exception or "")


def test_read_job_health_raises_when_no_matching_job():
    client = FlinkRestClient(
        "http://127.0.0.1:8081",
        opener=_mock_opener({"/jobs/overview": {"jobs": []}}),
    )

    with pytest.raises(FlinkHealthError, match="No Flink jobs"):
        read_job_health(client)


def test_read_checkpoint_health_computes_age_and_failure_rate():
    opener = _mock_opener(
        {
            "/jobs/job-1/checkpoints": {
                "counts": {
                    "total": 5,
                    "completed": 3,
                    "failed": 1,
                    "in_progress": 1,
                    "restored": 0,
                },
                "summary": {
                    "end_to_end_duration": {"avg": 110.0, "max": 210, "p95": 195.0},
                    "state_size": {"avg": 4096.0, "max": 4096},
                },
                "latest": {
                    "completed": {
                        "id": 3,
                        "end_to_end_duration": 100,
                        "state_size": 4096,
                        "latest_ack_timestamp": 1_000_000,
                        "external_path": "file:/opt/flink/checkpoints/checkpoints/job-1/chk-3",
                    }
                },
                "history": [{"id": 4, "status": "FAILED"}, {"id": 3, "status": "COMPLETED"}],
            }
        }
    )
    client = FlinkRestClient("http://127.0.0.1:8081", opener=opener)

    health = read_checkpoint_health(client, "job-1", now_ms=1_015_000)

    assert health.checkpoint_age_ms == 15_000
    assert health.failure_rate == 0.25
    assert health.has_external_checkpoint is True
    assert health.snapshot.consecutive_failures == 1


def test_read_backpressure_metrics_aggregates_busy_idle_and_levels():
    opener = _mock_opener(
        {
            "/jobs/job-1": {
                "jid": "job-1",
                "vertices": [
                    {
                        "id": "v-src",
                        "name": "Source: kafka_events_raw",
                        "metrics": {"read-records": 0, "write-records": 100},
                    },
                    {
                        "id": "v-sink",
                        "name": "Sink: s3_events_raw_sink",
                        "metrics": {"read-records": 100, "write-records": 100},
                    },
                ],
            },
            "/jobs/job-1/vertices/v-src/backpressure": {
                "status": "ok",
                "backpressure-level": "high",
                "subtasks": [
                    {
                        "subtask": 0,
                        "backpressureLevel": "high",
                        "ratio": 0.72,
                        "idleRatio": 0.05,
                        "busyRatio": 0.91,
                    }
                ],
            },
            "/jobs/job-1/vertices/v-sink/backpressure": {
                "status": "deprecated",
                "backpressure-level": "ok",
                "subtasks": [],
            },
        }
    )
    client = FlinkRestClient("http://127.0.0.1:8081", opener=opener)

    summary = read_backpressure_metrics(client, "job-1")

    assert summary.overall_level == "high"
    assert summary.max_busy_ratio == 0.91
    assert summary.max_backpressure_ratio == 0.72
    assert summary.min_idle_ratio == 0.05
    assert summary.vertices[1].busy_ratio is None
