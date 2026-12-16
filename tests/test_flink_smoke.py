import json
import os
import time
from pathlib import Path
from urllib.request import urlopen

import pytest

from streaming_platform.flink.health import FlinkHealthError, check_flink_rest_health
from streaming_platform.kafka.producer import KafkaEventProducer, KafkaProducerConfig
from streaming_platform.replay import replay_dataset
from tests.conftest import IsolatedComposeStack, isolated_compose_stack

REPO_ROOT = Path(__file__).resolve().parent.parent
VALID_FIXTURE = REPO_ROOT / "tests" / "fixtures" / "valid_events.json"

pytestmark = pytest.mark.skipif(
    os.environ.get("RUN_DOCKER_TESTS") != "1",
    reason="Set RUN_DOCKER_TESTS=1 to run live Flink job startup smoke test",
)


def _wait_for_taskmanager(rest_url: str, *, deadline: float) -> None:
    while time.monotonic() < deadline:
        try:
            overview = check_flink_rest_health(rest_url, timeout_s=5.0)
            if overview.taskmanagers >= 1 and overview.slots_total >= 2:
                return
        except FlinkHealthError:
            pass
        time.sleep(1.0)
    raise AssertionError("Timed out waiting for Flink TaskManager registration")


def _wait_for_running_job_and_print_output(
    stack: IsolatedComposeStack,
    expected_event_id: str,
    *,
    deadline: float,
) -> None:
    running: list[dict] = []
    while time.monotonic() < deadline:
        with urlopen(f"{stack.flink_rest_url}/jobs/overview", timeout=5) as response:
            jobs_payload = json.loads(response.read().decode("utf-8"))
        running = [job for job in jobs_payload.get("jobs", []) if job.get("state") == "RUNNING"]

        logs = stack.run_compose("logs", "--tail=100", "flink-taskmanager", timeout=15.0)
        if len(running) == 1 and expected_event_id in logs.stdout:
            return
        time.sleep(1.5)
    raise AssertionError(
        f"Expected 1 RUNNING Flink job emitting {expected_event_id}; saw {len(running)} running"
    )


def test_flink_initial_sql_job_startup_and_replay_smoke():
    deadline = time.monotonic() + 180.0
    with isolated_compose_stack(build=True, up_timeout_s=180.0) as stack:
        _wait_for_taskmanager(stack.flink_rest_url, deadline=min(deadline, time.monotonic() + 60.0))

        with KafkaEventProducer(
            KafkaProducerConfig(bootstrap_servers=stack.bootstrap_servers, topic="events.raw")
        ) as producer:
            sent = replay_dataset(producer, input_path=VALID_FIXTURE)
        assert sent == 3
        assert producer.stats.acknowledged == 3

        first_submit = stack.run_compose(
            "exec", "-T", "flink-jobmanager", "/bin/sh", "/opt/flink/submit-sql.sh", timeout=90.0
        )
        assert first_submit.returncode == 0, first_submit.stderr + first_submit.stdout

        _wait_for_running_job_and_print_output(
            stack,
            "11111111-1111-4111-8111-111111111111",
            deadline=min(deadline, time.monotonic() + 60.0),
        )

        # Verify submitting a second time is idempotent and does not launch a duplicate job.
        second_submit = stack.run_compose(
            "exec", "-T", "flink-jobmanager", "/bin/sh", "/opt/flink/submit-sql.sh", timeout=30.0
        )
        assert second_submit.returncode == 0, second_submit.stderr + second_submit.stdout
        assert "already RUNNING; skipping duplicate submit" in second_submit.stdout
