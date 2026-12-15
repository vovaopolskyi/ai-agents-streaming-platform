import json
import os
import subprocess
import time
from pathlib import Path
from urllib.request import urlopen

import pytest

from streaming_platform.dev import build_docker_env, find_docker_executable
from streaming_platform.flink.health import FlinkHealthError, check_flink_rest_health
from streaming_platform.kafka.producer import KafkaEventProducer, KafkaProducerConfig
from streaming_platform.replay import replay_dataset

REPO_ROOT = Path(__file__).resolve().parent.parent
COMPOSE_FILE = REPO_ROOT / "docker-compose.yml"
VALID_FIXTURE = REPO_ROOT / "tests" / "fixtures" / "valid_events.json"

pytestmark = pytest.mark.skipif(
    os.environ.get("RUN_DOCKER_TESTS") != "1",
    reason="Set RUN_DOCKER_TESTS=1 to run live Flink job startup smoke test",
)


def _wait_for_taskmanager(rest_url: str, *, timeout_s: float = 60.0) -> None:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        try:
            overview = check_flink_rest_health(rest_url)
            if overview.taskmanagers >= 1 and overview.slots_total >= 2:
                return
        except FlinkHealthError:
            pass
        time.sleep(1.0)
    raise AssertionError("Timed out waiting for Flink TaskManager registration")


def _wait_for_running_job_and_print_output(
    docker_exe: str,
    rest_url: str,
    expected_event_id: str,
    *,
    timeout_s: float = 60.0,
) -> None:
    deadline = time.monotonic() + timeout_s
    saw_running_job = False
    while time.monotonic() < deadline:
        with urlopen(f"{rest_url}/jobs/overview", timeout=5) as response:
            jobs_payload = json.loads(response.read().decode("utf-8"))
        running = [job for job in jobs_payload.get("jobs", []) if job.get("state") == "RUNNING"]
        if running:
            saw_running_job = True

        logs = subprocess.run(
            [docker_exe, "logs", "streaming-flink-taskmanager"],
            check=False,
            capture_output=True,
            text=True,
            timeout=15,
        )
        if saw_running_job and expected_event_id in logs.stdout:
            return
        time.sleep(1.5)
    raise AssertionError("Flink job did not emit replayed event to TaskManager print sink")


def test_flink_initial_sql_job_startup_and_replay_smoke():
    docker_exe = find_docker_executable()
    docker_env = build_docker_env(docker_exe)
    compose = [docker_exe, "compose", "-f", str(COMPOSE_FILE)]
    rest_url = "http://localhost:8081"

    try:
        up = subprocess.run(
            [*compose, "up", "-d", "--wait", "--build"],
            check=False,
            capture_output=True,
            text=True,
            env=docker_env,
            timeout=300,
        )
        assert up.returncode == 0, up.stderr

        wait_init = subprocess.run(
            [docker_exe, "wait", "streaming-kafka-init"],
            check=False,
            capture_output=True,
            text=True,
            timeout=60,
        )
        assert wait_init.returncode == 0, wait_init.stderr
        assert wait_init.stdout.strip() == "0"

        _wait_for_taskmanager(rest_url)

        with KafkaEventProducer(
            KafkaProducerConfig(bootstrap_servers="localhost:9092", topic="events.raw")
        ) as producer:
            sent = replay_dataset(producer, input_path=VALID_FIXTURE)
        assert sent == 3
        assert producer.stats.acknowledged == 3

        submit = subprocess.run(
            [*compose, "exec", "-T", "flink-jobmanager", "/bin/sh", "/opt/flink/submit-sql.sh"],
            check=False,
            capture_output=True,
            text=True,
            timeout=90,
        )
        assert submit.returncode == 0, submit.stderr + submit.stdout

        _wait_for_running_job_and_print_output(
            docker_exe,
            rest_url,
            "11111111-1111-4111-8111-111111111111",
        )
    finally:
        subprocess.run(
            [*compose, "down", "--volumes", "--remove-orphans"],
            check=False,
            capture_output=True,
            text=True,
            timeout=60,
        )
