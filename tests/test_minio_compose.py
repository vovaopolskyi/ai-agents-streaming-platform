import json
import subprocess
from pathlib import Path

import pytest

from streaming_platform.dev import find_docker_executable

REPO_ROOT = Path(__file__).resolve().parent.parent
COMPOSE_FILE = REPO_ROOT / "docker-compose.yml"


def test_compose_defines_local_minio_service():
    text = COMPOSE_FILE.read_text(encoding="utf-8")

    assert "minio:" in text
    assert "pgsty/minio:RELEASE.2026-08-04T00-00-00Z" in text
    assert "127.0.0.1:${MINIO_PORT:-9000}:9000" in text
    assert "127.0.0.1:${MINIO_CONSOLE_PORT:-9001}:9001" in text
    assert "minio_data:/data" in text
    assert "/minio/health/live" in text
    assert "minio_data:" in text
    assert "minio-init:" in text
    assert "./infra/minio:/infra/minio:ro" in text


def test_init_buckets_script_uses_lf_and_is_idempotent():
    raw = (REPO_ROOT / "infra" / "minio" / "init-buckets.sh").read_bytes()
    assert b"\r\n" not in raw
    script = raw.decode("utf-8")
    assert "mc mb --ignore-existing" in script
    assert "${S3_BUCKET:-streaming-events}" in script


def test_compose_renders_minio_service_when_docker_available():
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
    assert "minio" in rendered["services"]
    assert "minio_data" in rendered["volumes"]
