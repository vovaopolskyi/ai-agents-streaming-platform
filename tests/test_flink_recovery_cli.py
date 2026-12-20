import json
import subprocess

import pytest

from streaming_platform.flink import recovery
from streaming_platform.flink.checkpoints import CheckpointMetricsSnapshot
from streaming_platform.flink.health import FlinkHealthError


class _FakeResponse:
    def __init__(self, payload: dict, status: int = 200) -> None:
        self._body = json.dumps(payload).encode("utf-8")
        self.status = status

    def __enter__(self) -> "_FakeResponse":
        return self

    def __exit__(self, *args: object) -> None:
        return None

    def read(self) -> bytes:
        return self._body


def _mock_opener(routes: dict[str, dict]):
    def _open(request, timeout: float = 5.0):
        for suffix, payload in routes.items():
            if request.full_url.endswith(suffix):
                return _FakeResponse(payload)
        raise AssertionError(f"Unexpected URL: {request.full_url}")

    return _open


def test_find_target_job_prefers_running_match():
    overview = {
        "jobs": [
            {"jid": "old-failed", "name": "streaming-platform-initial-job", "state": "FAILED"},
            {"jid": "active-1", "name": "streaming-platform-initial-job", "state": "RUNNING"},
        ]
    }
    found = recovery.find_target_job(overview)
    assert found["jid"] == "active-1"


def test_resolve_latest_restore_path_rejects_unsafe_characters():
    chk = CheckpointMetricsSnapshot(
        job_id="job-1",
        total=1,
        completed=1,
        failed=0,
        in_progress=0,
        restored=0,
        last_completed_id=1,
        last_completed_duration_ms=50,
        last_completed_size_bytes=1024,
        last_completed_timestamp_ms=1734390000000,
        latest_external_path="file:/opt/flink/checkpoints/checkpoints/job-1/chk-1",
    )

    assert recovery.resolve_latest_restore_path(chk) == chk.latest_external_path
    with pytest.raises(FlinkHealthError, match="Unsafe or malformed"):
        recovery.resolve_latest_restore_path(chk, explicit_path="file:/tmp/bad';DROP")


def test_inspect_recovery_state_returns_job_and_checkpoint_payload():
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
                "vertices": [{"id": "v1", "metrics": {"read-records": 2, "write-records": 2}}],
            },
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
                        "end_to_end_duration": 88,
                        "state_size": 2048,
                        "latest_ack_timestamp": 1734390020000,
                        "external_path": "file:/opt/flink/checkpoints/checkpoints/job-1/chk-2",
                    }
                },
            },
        }
    )

    requested_urls: list[str] = []

    def tracking_opener(request, timeout: float = 5.0):
        requested_urls.append(request.full_url)
        return opener(request, timeout=timeout)

    report = recovery.inspect_recovery_state("http://localhost:8081", opener=tracking_opener)

    assert report["status"] == "ok"
    assert report["job"]["job_id"] == "job-1"
    assert report["checkpoints"]["completed"] == 2
    assert sum(url.endswith("/jobs/job-1/checkpoints") for url in requested_urls) == 1


def test_wait_for_job_running_validates_finite_timeouts_and_forwards_timeout_s():
    for kwargs in (
        {"wait_timeout_s": float("nan")},
        {"wait_timeout_s": float("inf")},
        {"poll_interval_s": float("nan")},
        {"timeout_s": float("nan")},
        {"timeout_s": True},
    ):
        with pytest.raises(ValueError, match="positive finite number"):
            recovery.wait_for_job_running("http://localhost:8081", **kwargs)

    seen_timeouts: list[float] = []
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
                "vertices": [],
            },
            "/jobs/job-1/checkpoints": {
                "counts": {
                    "total": 1,
                    "completed": 1,
                    "failed": 0,
                    "in_progress": 0,
                    "restored": 0,
                }
            },
        }
    )

    def tracking_opener(request, timeout: float = 5.0):
        seen_timeouts.append(timeout)
        return opener(request, timeout=timeout)

    report = recovery.wait_for_job_running(
        "http://localhost:8081",
        wait_timeout_s=5.0,
        poll_interval_s=0.1,
        timeout_s=2.5,
        opener=tracking_opener,
    )
    assert report["job"]["state"] == "RUNNING"
    assert seen_timeouts == [2.5, 2.5, 2.5]


def test_recovery_cli_restore_requires_confirm_without_dry_run(capsys):
    exit_code = recovery.main(["--action", "restore", "--savepoint-path", "file:/tmp/chk-1"])
    captured = capsys.readouterr()

    assert exit_code == 1
    assert captured.out == ""
    err = json.loads(captured.err)
    assert "--confirm-restore" in err["error"]


def test_recovery_cli_restore_dry_run_prints_command(monkeypatch, capsys):
    monkeypatch.setattr(recovery, "find_docker_executable", lambda: "docker")

    exit_code = recovery.main(
        [
            "--action",
            "restore",
            "--savepoint-path",
            "file:/opt/flink/checkpoints/checkpoints/job-1/chk-2",
            "--replace-running",
            "--dry-run",
        ]
    )
    captured = capsys.readouterr()

    assert exit_code == 0
    assert captured.err == ""
    payload = json.loads(captured.out)
    assert payload["status"] == "dry_run"
    assert (
        "FLINK_SAVEPOINT_PATH=file:/opt/flink/checkpoints/checkpoints/job-1/chk-2"
        in payload["command"]
    )
    assert "FLINK_REPLACE_RUNNING=1" in payload["command"]


def test_recovery_cli_restore_confirmed_executes_subprocess(monkeypatch):
    recorded: list[list[str]] = []
    monkeypatch.setattr(recovery, "find_docker_executable", lambda: "docker")

    def fake_run(cmd, check=False, env=None):
        recorded.append(cmd)
        return subprocess.CompletedProcess(cmd, 0)

    monkeypatch.setattr(recovery.subprocess, "run", fake_run)
    exit_code = recovery.main(
        [
            "--action",
            "restore",
            "--savepoint-path",
            "file:/opt/flink/checkpoints/checkpoints/job-1/chk-2",
            "--confirm-restore",
        ]
    )

    assert exit_code == 0
    assert len(recorded) == 1
    assert "/opt/flink/submit-sql.sh" in recorded[0]


def test_find_target_job_prefers_newest_failed_over_older_canceled():
    overview = {
        "jobs": [
            {
                "jid": "old-canceled",
                "name": "streaming-platform-initial-job",
                "state": "CANCELED",
                "start-time": 1000,
            },
            {
                "jid": "new-failed",
                "name": "streaming-platform-initial-job",
                "state": "FAILED",
                "start-time": 5000,
            },
        ]
    }
    assert recovery.find_target_job(overview)["jid"] == "new-failed"


def test_recovery_cli_restore_supports_custom_sql_files_and_job_name(monkeypatch, capsys):
    monkeypatch.setattr(recovery, "find_docker_executable", lambda: "docker")

    exit_code = recovery.main(
        [
            "--action",
            "restore",
            "--job-name",
            "streaming-platform-s3-landing",
            "--savepoint-path",
            "file:/opt/flink/checkpoints/checkpoints/job-2/chk-4",
            "--sql-files",
            "/opt/flink/sql/00_bootstrap.sql",
            "/opt/flink/sql/01_kafka_source.sql",
            "/opt/flink/sql/08_s3_raw_landing.sql",
            "--dry-run",
        ]
    )
    payload = json.loads(capsys.readouterr().out)

    assert exit_code == 0
    assert "FLINK_JOB_NAME=streaming-platform-s3-landing" in payload["command"]
    assert "/opt/flink/sql/08_s3_raw_landing.sql" in payload["command"]
