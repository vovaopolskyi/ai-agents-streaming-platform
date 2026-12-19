import json
from typing import Any
from urllib.parse import urlparse

import pytest

from streaming_platform.flink.health import FlinkHealthError
from streaming_platform.flink.rest_client import FlinkRestClient
from streaming_platform.monitoring.flink_metrics import read_job_health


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
