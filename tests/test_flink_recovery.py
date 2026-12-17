import json
import os
import time
from pathlib import Path
from typing import Any
from urllib.request import urlopen

import pytest

from streaming_platform.flink.health import FlinkHealthError, check_flink_rest_health
from streaming_platform.kafka.producer import KafkaEventProducer, KafkaProducerConfig
from streaming_platform.replay import replay_dataset
from tests.conftest import IsolatedComposeStack, isolated_compose_stack

REPO_ROOT = Path(__file__).resolve().parent.parent
VALID_FIXTURE = REPO_ROOT / "tests" / "fixtures" / "valid_events.json"


def _get_json(url: str, *, timeout_s: float = 5.0) -> dict[str, Any]:
    with urlopen(url, timeout=timeout_s) as response:
        return json.loads(response.read().decode("utf-8"))


def _wait_for_taskmanagers(
    rest_url: str, *, min_taskmanagers: int = 1, min_slots: int = 2, deadline: float
) -> None:
    while time.monotonic() < deadline:
        try:
            overview = check_flink_rest_health(rest_url, timeout_s=5.0)
            if overview.taskmanagers >= min_taskmanagers and overview.slots_total >= min_slots:
                return
        except FlinkHealthError:
            pass
        time.sleep(1.0)
    raise AssertionError("Timed out waiting for Flink TaskManager registration")


def _wait_for_running_job_id(stack: IsolatedComposeStack, *, deadline: float) -> str:
    while time.monotonic() < deadline:
        try:
            payload = _get_json(f"{stack.flink_rest_url}/jobs/overview")
            running = [job for job in payload.get("jobs", []) if job.get("state") == "RUNNING"]
            if len(running) == 1 and isinstance(running[0].get("jid"), str):
                return running[0]["jid"]
        except OSError:
            pass
        time.sleep(1.0)
    raise AssertionError("Timed out waiting for a single RUNNING Flink job")


def _wait_for_completed_checkpoints(
    rest_url: str, job_id: str, *, min_completed: int, deadline: float
) -> dict[str, Any]:
    last_payload: dict[str, Any] = {}
    while time.monotonic() < deadline:
        try:
            payload = _get_json(f"{rest_url}/jobs/{job_id}/checkpoints")
            last_payload = payload
            completed = int(payload.get("counts", {}).get("completed", 0))
            if completed >= min_completed:
                return payload
        except OSError:
            pass
        time.sleep(1.5)
    raise AssertionError(
        f"Timed out waiting for >= {min_completed} completed checkpoints; last={last_payload}"
    )


def _wait_for_taskmanager_logs_containing(
    stack: IsolatedComposeStack, expected_text: str, *, deadline: float
) -> str:
    last_stdout = ""
    while time.monotonic() < deadline:
        logs = stack.run_compose("logs", "--tail=200", "flink-taskmanager", timeout=15.0)
        last_stdout = logs.stdout
        if expected_text in last_stdout:
            return last_stdout
        time.sleep(1.5)
    raise AssertionError(f"Expected {expected_text!r} in TaskManager logs:\n{last_stdout}")


def test_checkpoint_and_restart_settings_match_recovery_requirements():
    bootstrap = (REPO_ROOT / "infra" / "flink" / "sql" / "00_bootstrap.sql").read_text(
        encoding="utf-8"
    )
    assert "'execution.checkpointing.interval' = '10 s'" in bootstrap
    assert (
        "'execution.checkpointing.externalized-checkpoint-retention' = 'RETAIN_ON_CANCELLATION'"
        in bootstrap
    )
    assert "'restart-strategy.type' = 'fixed-delay'" in bootstrap


@pytest.mark.skipif(
    os.environ.get("RUN_DOCKER_TESTS") != "1",
    reason="Set RUN_DOCKER_TESTS=1 to run live controlled TaskManager failure recovery test",
)
def test_controlled_taskmanager_failure_recovers_running_job():
    deadline = time.monotonic() + 240.0
    with isolated_compose_stack(build=True, up_timeout_s=180.0) as stack:
        _wait_for_taskmanagers(
            stack.flink_rest_url, deadline=min(deadline, time.monotonic() + 60.0)
        )

        with KafkaEventProducer(
            KafkaProducerConfig(bootstrap_servers=stack.bootstrap_servers, topic="events.raw")
        ) as producer:
            assert replay_dataset(producer, input_path=VALID_FIXTURE) == 3

        submit = stack.run_compose(
            "exec", "-T", "flink-jobmanager", "/bin/sh", "/opt/flink/submit-sql.sh", timeout=90.0
        )
        assert submit.returncode == 0, submit.stderr + submit.stdout

        job_id = _wait_for_running_job_id(stack, deadline=min(deadline, time.monotonic() + 45.0))
        _wait_for_taskmanager_logs_containing(
            stack,
            "11111111-1111-4111-8111-111111111111",
            deadline=min(deadline, time.monotonic() + 45.0),
        )
        pre_chk = _wait_for_completed_checkpoints(
            stack.flink_rest_url,
            job_id,
            min_completed=1,
            deadline=min(deadline, time.monotonic() + 45.0),
        )
        assert int(pre_chk["counts"]["completed"]) >= 1

        # Simulate an abrupt TaskManager crash and replace it with a fresh container.
        kill_res = stack.run_compose("kill", "flink-taskmanager", timeout=30.0)
        assert kill_res.returncode == 0, kill_res.stderr + kill_res.stdout

        recreate_res = stack.run_compose(
            "up", "-d", "--wait", "--force-recreate", "flink-taskmanager", timeout=90.0
        )
        assert recreate_res.returncode == 0, recreate_res.stderr + recreate_res.stdout

        # Wait until JobManager detects failover and restarts the job on the new TaskManager.
        while time.monotonic() < deadline:
            try:
                job_details = _get_json(f"{stack.flink_rest_url}/jobs/{job_id}")
                chk_after = _get_json(f"{stack.flink_rest_url}/jobs/{job_id}/checkpoints")
                restored = int(chk_after.get("counts", {}).get("restored", 0))
                if job_details.get("state") == "RUNNING" and restored >= 1:
                    break
            except OSError:
                pass
            time.sleep(2.0)
        else:
            raise AssertionError("Flink job did not recover to RUNNING with restored checkpoint")
