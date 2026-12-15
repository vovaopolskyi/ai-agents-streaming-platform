import io
import json
from urllib.error import URLError

import pytest

from streaming_platform.flink.health import (
    FlinkHealthError,
    check_flink_rest_health,
    main,
    resolve_flink_rest_url,
)


class FakeHttpResponse:
    def __init__(self, body: str, status: int = 200) -> None:
        self._stream = io.BytesIO(body.encode("utf-8"))
        self.status = status

    def read(self) -> bytes:
        return self._stream.read()

    def __enter__(self) -> "FakeHttpResponse":
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        return None


def test_check_flink_rest_health_parses_overview():
    sample = json.dumps(
        {
            "taskmanagers": 1,
            "slots-total": 2,
            "slots-available": 2,
            "jobs-running": 0,
            "jobs-finished": 0,
            "jobs-cancelled": 0,
            "jobs-failed": 0,
            "flink-version": "1.20.1",
        }
    )

    overview = check_flink_rest_health(
        "http://localhost:8081/",
        opener=lambda req, timeout: FakeHttpResponse(sample),
    )

    assert overview.flink_version == "1.20.1"
    assert overview.taskmanagers == 1
    assert overview.slots_total == 2
    assert overview.slots_available == 2


def test_check_flink_rest_health_handles_network_and_bad_json_errors():
    def fail_opener(req, timeout):
        raise URLError("connection refused")

    with pytest.raises(FlinkHealthError, match="Failed to reach Flink REST API"):
        check_flink_rest_health("http://localhost:8081", opener=fail_opener)

    with pytest.raises(FlinkHealthError, match="invalid JSON"):
        check_flink_rest_health(
            "http://localhost:8081",
            opener=lambda req, timeout: FakeHttpResponse("{bad-json"),
        )


def test_resolve_flink_rest_url_reads_env_and_rejects_empty(monkeypatch):
    monkeypatch.setenv("FLINK_REST_URL", "http://flink-jobmanager:8081/")
    assert resolve_flink_rest_url() == "http://flink-jobmanager:8081"

    with pytest.raises(ValueError, match="must not be empty"):
        resolve_flink_rest_url("   ")


def test_flink_health_cli_exits_nonzero_when_unreachable(capsys):
    code = main(["--rest-url", "http://127.0.0.1:1", "--timeout", "0.2"])

    assert code == 1
    err = json.loads(capsys.readouterr().err)
    assert err["status"] == "unhealthy"
