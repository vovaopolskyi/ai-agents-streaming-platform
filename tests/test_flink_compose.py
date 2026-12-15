import json
import re
import subprocess
from pathlib import Path

import pytest

from streaming_platform.dev import find_docker_executable

REPO_ROOT = Path(__file__).resolve().parent.parent
COMPOSE_FILE = REPO_ROOT / "docker-compose.yml"
FLINK_DOCKERFILE = REPO_ROOT / "infra" / "flink" / "Dockerfile"


def test_flink_dockerfile_pins_matching_flink_and_kafka_connector_versions():
    dockerfile = FLINK_DOCKERFILE.read_text(encoding="utf-8")

    base_match = re.search(r"FROM\s+flink:(\d+\.\d+)\.\d+-scala_2\.12-java17", dockerfile)
    connector_match = re.search(r"KAFKA_CONNECTOR_VERSION=\d+\.\d+\.\d+-(\d+\.\d+)", dockerfile)

    assert base_match is not None
    assert connector_match is not None
    assert base_match.group(1) == "1.20"
    assert connector_match.group(1) == base_match.group(1)
    assert "flink-sql-connector-kafka" in dockerfile


def test_compose_defines_flink_jobmanager_and_taskmanager():
    text = COMPOSE_FILE.read_text(encoding="utf-8")

    assert "flink-jobmanager:" in text
    assert "flink-taskmanager:" in text
    assert "1.20.1-scala_2.12-java17" in text
    assert "8081:8081" in text
    assert "jobmanager.rpc.address: flink-jobmanager" in text


def test_compose_renders_flink_services_when_docker_available():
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
    assert {"flink-jobmanager", "flink-taskmanager"}.issubset(rendered["services"])
    assert "1.20.1" in rendered["services"]["flink-jobmanager"]["image"]
    assert "1.20.1" in rendered["services"]["flink-taskmanager"]["image"]
