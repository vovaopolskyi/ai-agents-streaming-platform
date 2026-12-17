import os
import time
from pathlib import Path
from typing import Any

import pytest

from streaming_platform.flink.checkpoints import (
    capture_job_counts,
    compare_before_after_counts,
    fetch_checkpoint_metrics,
)
from streaming_platform.flink.health import (
    FlinkHealthError,
    check_flink_rest_health,
    fetch_flink_json,
)
from streaming_platform.kafka.producer import KafkaEventProducer, KafkaProducerConfig
from streaming_platform.replay import replay_dataset
from tests.conftest import IsolatedComposeStack, isolated_compose_stack

REPO_ROOT = Path(__file__).resolve().parent.parent
VALID_FIXTURE = REPO_ROOT / "tests" / "fixtures" / "valid_events.json"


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
            payload = fetch_flink_json("/jobs/overview", stack.flink_rest_url, timeout_s=5.0)
            running = [job for job in payload.get("jobs", []) if job.get("state") == "RUNNING"]
            if len(running) == 1 and isinstance(running[0].get("jid"), str):
                return running[0]["jid"]
        except FlinkHealthError:
            pass
        time.sleep(1.0)
    raise AssertionError("Timed out waiting for a single RUNNING Flink job")


def _wait_for_completed_checkpoints(
    rest_url: str, job_id: str, *, min_completed: int, deadline: float
) -> dict[str, Any]:
    last_error: str = ""
    while time.monotonic() < deadline:
        try:
            snapshot = fetch_checkpoint_metrics(job_id, rest_url, timeout_s=5.0)
            if snapshot.completed >= min_completed:
                return snapshot.to_dict()
        except FlinkHealthError as exc:
            last_error = str(exc)
        time.sleep(1.5)
    raise AssertionError(
        f"Timed out waiting for >= {min_completed} completed checkpoints; last_error={last_error}"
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
            "33333333-3333-4333-8333-333333333333",
            deadline=min(deadline, time.monotonic() + 45.0),
        )
        seen_checkpoints = fetch_checkpoint_metrics(
            job_id, stack.flink_rest_url, timeout_s=5.0
        ).completed
        # Wait for at least one checkpoint completed AFTER the initial 3 events were read.
        pre_chk = _wait_for_completed_checkpoints(
            stack.flink_rest_url,
            job_id,
            min_completed=max(1, seen_checkpoints + 1),
            deadline=min(deadline, time.monotonic() + 45.0),
        )
        assert pre_chk["completed"] >= 1
        before_counts = capture_job_counts(job_id, stack.flink_rest_url, timeout_s=5.0)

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
                after_counts = capture_job_counts(job_id, stack.flink_rest_url, timeout_s=5.0)
                if after_counts.state == "RUNNING" and after_counts.checkpoints_restored >= 1:
                    break
            except FlinkHealthError:
                pass
            time.sleep(2.0)
        else:
            raise AssertionError("Flink job did not recover to RUNNING with restored checkpoint")

        # Replay a post-failure batch into Kafka and confirm new events process without rewinding.
        post_failure_events = [
            {
                "event_id": "44444444-4444-4444-8444-444444444444",
                "event_type": "purchase",
                "user_id": 404,
                "amount": 250,
                "timestamp": "2026-12-01T12:00:00+00:00",
                "schema_version": "1.0",
            },
            {
                "event_id": "55555555-5555-4555-8555-555555555555",
                "event_type": "click",
                "user_id": 405,
                "page": "/checkout",
                "element": "buy_button",
                "timestamp": "2026-12-01T12:00:01+00:00",
                "schema_version": "1.0",
            },
        ]
        with KafkaEventProducer(
            KafkaProducerConfig(bootstrap_servers=stack.bootstrap_servers, topic="events.raw")
        ) as producer:
            assert producer.send_batch(post_failure_events) == 2

        tm_logs_after = _wait_for_taskmanager_logs_containing(
            stack,
            "55555555-5555-4555-8555-555555555555",
            deadline=min(deadline, time.monotonic() + 45.0),
        )
        assert "44444444-4444-4444-8444-444444444444" in tm_logs_after
        assert "11111111-1111-4111-8111-111111111111" not in tm_logs_after

        final_counts = capture_job_counts(job_id, stack.flink_rest_url, timeout_s=5.0)
        comparison = compare_before_after_counts(before_counts, final_counts)
        assert comparison.delta_checkpoints_restored >= 1
