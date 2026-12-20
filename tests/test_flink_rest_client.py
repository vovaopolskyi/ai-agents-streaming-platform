import json
from typing import Any
from urllib.parse import urlparse

import pytest

from streaming_platform.flink.health import FlinkHealthError
from streaming_platform.flink.rest_client import FlinkRestClient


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
        route_key = parsed.path + (f"?{parsed.query}" if parsed.query else "")
        if route_key in routes:
            return _FakeResponse(routes[route_key])
        raise AssertionError(f"Unexpected URL: {request.full_url}")

    return _open


def test_flink_rest_client_fetches_overview_jobs_and_vertex_metrics():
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
            },
            "/jobs/job-1/exceptions": {"root-exception": None},
            "/jobs/job-1/vertices/v1/backpressure": {"status": "ok", "backpressure-level": "ok"},
            "/jobs/job-1/vertices/v1/metrics?get=0.busyTimeMsPerSecond": [
                {"id": "0.busyTimeMsPerSecond", "value": "12.5"}
            ],
        }
    )

    client = FlinkRestClient("http://127.0.0.1:8081/", opener=opener)

    assert client.get_overview().flink_version == "1.20.1"
    jobs = client.list_jobs()
    assert len(jobs) == 1 and jobs[0]["jid"] == "job-1"
    assert client.get_job_details("job-1")["state"] == "RUNNING"
    assert client.get_job_exceptions("job-1")["root-exception"] is None
    assert client.get_vertex_backpressure("job-1", "v1")["backpressure-level"] == "ok"
    metrics = client.get_vertex_metrics("job-1", "v1", ["0.busyTimeMsPerSecond"])
    assert metrics == [{"id": "0.busyTimeMsPerSecond", "value": "12.5"}]


def test_flink_rest_client_validates_inputs_and_payload_shapes():
    with pytest.raises(ValueError, match="timeout_s"):
        FlinkRestClient(timeout_s=0)

    client = FlinkRestClient("http://127.0.0.1:8081", opener=_mock_opener({"/jobs/overview": {}}))
    with pytest.raises(FlinkHealthError, match="missing 'jobs' list"):
        client.list_jobs()

    with pytest.raises(ValueError, match="job_id"):
        client.get_job_details(" ")
