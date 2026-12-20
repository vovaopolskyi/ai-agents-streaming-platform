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


def test_flink_s3_plugin_and_sink_sql_are_configured():
    dockerfile = (REPO_ROOT / "infra" / "flink" / "Dockerfile").read_text(encoding="utf-8")
    compose = COMPOSE_FILE.read_text(encoding="utf-8")
    sink_sql = (REPO_ROOT / "infra" / "flink" / "sql" / "08_s3_raw_landing.sql").read_text(
        encoding="utf-8"
    )

    assert "flink-s3-fs-hadoop-*.jar /opt/flink/plugins/s3-fs-hadoop/" in dockerfile
    assert compose.count("s3.endpoint: http://minio:9000") == 2
    assert compose.count("s3.path.style.access: true") == 2
    assert compose.count("condition: service_completed_successfully") == 2
    assert 'S3_BUCKET: "${S3_BUCKET:-streaming-events}"' in compose
    assert "'connector' = 'filesystem'" in sink_sql
    assert "'path' = 's3a://streaming-events/raw'" in sink_sql
    assert "'format' = 'json'" in sink_sql
    assert "PARTITIONED BY (`dt`, `hr`)" in sink_sql
    assert "`schema_version` = '1.0'" in sink_sql
    assert "`user_id` >= 1" in sink_sql
    assert "`amount` >= 1" in sink_sql

    submit_script = (REPO_ROOT / "infra" / "flink" / "submit-sql.sh").read_text(encoding="utf-8")
    assert "S3_BUCKET" in submit_script
    assert "SET 'pipeline.name'" in submit_script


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
