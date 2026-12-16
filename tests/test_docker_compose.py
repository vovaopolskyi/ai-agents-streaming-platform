import json
import os
import subprocess
from pathlib import Path

import pytest

from streaming_platform.dev import find_docker_executable
from tests.conftest import isolated_compose_stack

REPO_ROOT = Path(__file__).resolve().parent.parent
COMPOSE_FILE = REPO_ROOT / "docker-compose.yml"
INIT_SCRIPT = REPO_ROOT / "infra" / "kafka" / "init-topics.sh"


def test_compose_file_contains_pinned_kafka_listeners_healthcheck_and_retention():
    text = COMPOSE_FILE.read_text(encoding="utf-8")

    assert "apache/kafka:3.9.0" in text
    assert "127.0.0.1:${KAFKA_PORT:-9092}:9092" in text
    assert 'KAFKA_AUTO_CREATE_TOPICS_ENABLE: "false"' in text
    assert "PLAINTEXT://127.0.0.1:${KAFKA_PORT:-9092},INTERNAL://kafka:29092" in text
    assert "kafka-broker-api-versions.sh --bootstrap-server localhost:9092" in text
    assert "KAFKA_LOG_RETENTION_HOURS" in text
    assert "KAFKA_TOPIC_RETENTION_MS" in text
    assert "kafka-init:" in text
    assert "condition: service_healthy" in text


def test_init_topics_script_uses_lf_line_endings_and_retention():
    raw = INIT_SCRIPT.read_bytes()

    assert b"\r\n" not in raw
    content = raw.decode("utf-8")
    assert "--if-not-exists" in content
    assert "retention.ms=" in content


def test_docker_compose_config_renders_valid_json_when_docker_available():
    try:
        docker_exe = find_docker_executable()
    except FileNotFoundError:
        pytest.skip("Docker CLI is not installed in this environment")

    probe = subprocess.run(
        [docker_exe, "compose", "version"],
        check=False,
        capture_output=True,
        text=True,
        timeout=10,
    )
    if probe.returncode != 0:
        pytest.skip("Docker Compose plugin is not available")

    result = subprocess.run(
        [docker_exe, "compose", "-f", str(COMPOSE_FILE), "config", "--format", "json"],
        check=False,
        capture_output=True,
        text=True,
        timeout=15,
    )

    assert result.returncode == 0, result.stderr
    rendered = json.loads(result.stdout)
    assert set(rendered["services"]) >= {"kafka", "kafka-init"}
    assert rendered["services"]["kafka"]["image"] == "apache/kafka:3.9.0"


@pytest.mark.skipif(
    os.environ.get("RUN_DOCKER_TESTS") != "1",
    reason="Set RUN_DOCKER_TESTS=1 to run live Docker Compose Kafka smoke test",
)
def test_live_kafka_compose_smoke():
    with isolated_compose_stack("kafka", "kafka-init") as stack:
        topics = stack.run_compose(
            "exec",
            "-T",
            "kafka",
            "/opt/kafka/bin/kafka-topics.sh",
            "--bootstrap-server",
            "kafka:29092",
            "--list",
            timeout=30.0,
        )
        assert topics.returncode == 0, topics.stderr
        topic_names = set(topics.stdout.splitlines())
        assert {"purchases", "events.raw", "events.dlq"}.issubset(topic_names)

        describe = stack.run_compose(
            "exec",
            "-T",
            "kafka",
            "/opt/kafka/bin/kafka-configs.sh",
            "--bootstrap-server",
            "kafka:29092",
            "--describe",
            "--entity-type",
            "topics",
            "--entity-name",
            "events.dlq",
            timeout=30.0,
        )
        assert describe.returncode == 0, describe.stderr
        assert "retention.ms=1209600000" in describe.stdout
