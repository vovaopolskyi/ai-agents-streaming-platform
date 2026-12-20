import json
from typing import Any

import pytest

from streaming_platform.flink.checkpoints import (
    CheckpointAlertThresholds,
    CheckpointMetricsSnapshot,
    capture_job_counts,
    compare_before_after_counts,
    evaluate_checkpoint_alert,
    fetch_checkpoint_metrics,
    record_checkpoint_timing_metrics,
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


def test_record_checkpoint_timing_metrics_parses_summary_and_appends_ndjson(tmp_path):
    opener = _mock_opener(
        {
            "/jobs/job-1/checkpoints": {
                "counts": {
                    "total": 5,
                    "completed": 3,
                    "failed": 2,
                    "in_progress": 0,
                    "restored": 0,
                },
                "summary": {
                    "end_to_end_duration": {"avg": 120.5, "max": 350, "p95": 310.0},
                    "state_size": {"avg": 2048.0, "max": 4096},
                },
                "latest": {
                    "completed": {
                        "id": 3,
                        "end_to_end_duration": 110,
                        "state_size": 2048,
                        "latest_ack_timestamp": 1734390040000,
                    }
                },
                "history": [
                    {"id": 5, "status": "FAILED"},
                    {"id": 4, "status": "FAILED"},
                    {"id": 3, "status": "COMPLETED"},
                ],
            }
        }
    )
    out_file = tmp_path / "metrics" / "checkpoints.ndjson"

    record = record_checkpoint_timing_metrics(
        "job-1",
        "http://localhost:8081",
        output_path=out_file,
        opener=opener,
    )

    assert record["avg_duration_ms"] == 120.5
    assert record["max_duration_ms"] == 350
    assert record["p95_duration_ms"] == 310.0
    assert record["max_state_size_bytes"] == 4096
    assert record["consecutive_failures"] == 2

    lines = out_file.read_text(encoding="utf-8").strip().splitlines()
    assert len(lines) == 1
    assert json.loads(lines[0])["job_id"] == "job-1"


def test_evaluate_checkpoint_alert_conditions():
    healthy = CheckpointMetricsSnapshot(
        job_id="job-1",
        total=5,
        completed=5,
        failed=0,
        in_progress=0,
        restored=0,
        last_completed_id=5,
        last_completed_duration_ms=150,
        last_completed_size_bytes=2048,
        last_completed_timestamp_ms=1_000_000,
        latest_external_path="file:/opt/flink/checkpoints/checkpoints/job-1/chk-5",
        consecutive_failures=0,
    )
    ok_result = evaluate_checkpoint_alert(healthy, now_ms=1_010_000)
    assert ok_result.triggered is False
    assert ok_result.severity == "ok"

    failing = CheckpointMetricsSnapshot(
        job_id="job-1",
        total=7,
        completed=5,
        failed=2,
        in_progress=0,
        restored=0,
        last_completed_id=5,
        last_completed_duration_ms=45_000,
        last_completed_size_bytes=2048,
        last_completed_timestamp_ms=900_000,
        latest_external_path=None,
        consecutive_failures=2,
    )
    crit_result = evaluate_checkpoint_alert(failing, now_ms=1_000_000)
    assert crit_result.triggered is True
    assert crit_result.severity == "critical"
    assert len(crit_result.reasons) == 3

    with pytest.raises(ValueError, match="max_consecutive_failures"):
        CheckpointAlertThresholds(max_consecutive_failures=0)


def test_parse_checkpoint_metrics_ignores_non_externalized_sentinel():
    opener = _mock_opener(
        {
            "/jobs/job-1/checkpoints": {
                "counts": {
                    "total": 1,
                    "completed": 1,
                    "failed": 0,
                    "in_progress": 0,
                    "restored": 0,
                },
                "latest": {
                    "completed": {
                        "id": 1,
                        "end_to_end_duration": 50,
                        "state_size": 512,
                        "latest_ack_timestamp": 1_000_000,
                        "external_path": "<checkpoint-not-externally-addressable>",
                    }
                },
            }
        }
    )
    snapshot = fetch_checkpoint_metrics("job-1", "http://localhost:8081", opener=opener)
    assert snapshot.latest_external_path is None


def test_evaluate_checkpoint_alert_detects_missing_first_checkpoint_after_stale_threshold():
    stalled = CheckpointMetricsSnapshot(
        job_id="job-1",
        total=1,
        completed=0,
        failed=0,
        in_progress=1,
        restored=0,
        last_completed_id=None,
        last_completed_duration_ms=None,
        last_completed_size_bytes=None,
        last_completed_timestamp_ms=None,
        latest_external_path=None,
    )
    result = evaluate_checkpoint_alert(stalled, job_duration_ms=120_000)
    assert result.triggered is True
    assert result.severity == "critical"
    assert "No checkpoint completed after 120000ms" in result.reasons[0]
