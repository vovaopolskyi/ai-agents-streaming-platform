import json
from typing import Any

import pytest

from streaming_platform.flink.checkpoints import (
    capture_job_counts,
    compare_before_after_counts,
    fetch_checkpoint_metrics,
)
from streaming_platform.flink.health import FlinkHealthError


class _FakeResponse:
    def __init__(self, payload: dict[str, Any], status: int = 200) -> None:
        self._body = json.dumps(payload).encode("utf-8")
        self.status = status

    def __enter__(self) -> "_FakeResponse":
        return self

    def __exit__(self, *args: object) -> None:
        return None

    def read(self) -> bytes:
        return self._body


def _mock_opener(routes: dict[str, dict[str, Any]]):
    def _open(request, timeout: float = 5.0):
        for suffix, payload in routes.items():
            if request.full_url.endswith(suffix):
                return _FakeResponse(payload)
        raise AssertionError(f"Unexpected URL requested: {request.full_url}")

    return _open


def test_fetch_checkpoint_metrics_parses_counts_and_latest_completed():
    opener = _mock_opener(
        {
            "/jobs/job-1/checkpoints": {
                "counts": {
                    "total": 4,
                    "completed": 3,
                    "failed": 0,
                    "in_progress": 0,
                    "restored": 1,
                },
                "latest": {
                    "completed": {
                        "id": 3,
                        "end_to_end_duration": 142,
                        "state_size": 4096,
                        "latest_ack_timestamp": 1734390030000,
                        "external_path": "file:/opt/flink/checkpoints/checkpoints/job-1/chk-3",
                    }
                },
            }
        }
    )

    snapshot = fetch_checkpoint_metrics("job-1", "http://localhost:8081", opener=opener)

    assert snapshot.job_id == "job-1"
    assert snapshot.completed == 3
    assert snapshot.restored == 1
    assert snapshot.last_completed_id == 3
    assert snapshot.last_completed_duration_ms == 142
    assert snapshot.last_completed_size_bytes == 4096
    assert snapshot.latest_external_path == "file:/opt/flink/checkpoints/checkpoints/job-1/chk-3"


def test_capture_and_compare_before_after_counts():
    before_routes = {
        "/jobs/job-1": {
            "jid": "job-1",
            "name": "streaming-platform-initial-job",
            "state": "RUNNING",
            "vertices": [
                {"id": "v1", "metrics": {"read-records": 0, "write-records": 3}},
                {"id": "v2", "metrics": {"read-records": 3, "write-records": 3}},
            ],
        },
        "/jobs/job-1/checkpoints": {
            "counts": {"total": 1, "completed": 1, "failed": 0, "in_progress": 0, "restored": 0},
            "latest": {"completed": {"id": 1, "end_to_end_duration": 80, "state_size": 2048}},
        },
    }
    after_routes = {
        "/jobs/job-1": {
            "jid": "job-1",
            "name": "streaming-platform-initial-job",
            "state": "RUNNING",
            "vertices": [
                {"id": "v1", "metrics": {"read-records": 0, "write-records": 5}},
                {"id": "v2", "metrics": {"read-records": 5, "write-records": 5}},
            ],
        },
        "/jobs/job-1/checkpoints": {
            "counts": {"total": 3, "completed": 2, "failed": 0, "in_progress": 0, "restored": 1},
            "latest": {"completed": {"id": 2, "end_to_end_duration": 95, "state_size": 2560}},
        },
    }

    before = capture_job_counts(
        "job-1", "http://localhost:8081", opener=_mock_opener(before_routes)
    )
    after = capture_job_counts("job-1", "http://localhost:8081", opener=_mock_opener(after_routes))
    comparison = compare_before_after_counts(before, after)

    assert comparison.delta_checkpoints_completed == 1
    assert comparison.delta_checkpoints_restored == 1
    assert comparison.delta_vertices_read_records == 2
    assert comparison.delta_vertices_write_records == 4


def test_fetch_checkpoint_metrics_rejects_missing_counts():
    opener = _mock_opener({"/jobs/job-1/checkpoints": {"latest": {}}})

    with pytest.raises(FlinkHealthError, match="missing 'counts'"):
        fetch_checkpoint_metrics("job-1", "http://localhost:8081", opener=opener)


def test_compare_before_after_counts_rejects_mismatched_jobs():
    routes_a = {
        "/jobs/job-a": {"name": "a", "state": "RUNNING", "vertices": []},
        "/jobs/job-a/checkpoints": {
            "counts": {"total": 1, "completed": 1, "failed": 0, "in_progress": 0, "restored": 0},
        },
    }
    routes_b = {
        "/jobs/job-b": {"name": "b", "state": "RUNNING", "vertices": []},
        "/jobs/job-b/checkpoints": {
            "counts": {"total": 1, "completed": 1, "failed": 0, "in_progress": 0, "restored": 0},
        },
    }
    before = capture_job_counts("job-a", "http://localhost:8081", opener=_mock_opener(routes_a))
    after = capture_job_counts("job-b", "http://localhost:8081", opener=_mock_opener(routes_b))

    with pytest.raises(ValueError, match="Cannot compare different jobs"):
        compare_before_after_counts(before, after)
