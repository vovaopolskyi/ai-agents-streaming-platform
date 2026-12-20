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
    assert "sha256sum -c -" in dockerfile


def test_compose_defines_flink_jobmanager_and_taskmanager():
    text = COMPOSE_FILE.read_text(encoding="utf-8")

    assert "flink-jobmanager:" in text
    assert "flink-taskmanager:" in text
    assert "1.20.1-scala_2.12-java17" in text
    assert "127.0.0.1:${FLINK_REST_PORT:-8081}:8081" in text
    assert "jobmanager.rpc.address: flink-jobmanager" in text
    assert "jobmanager.memory.process.size: 1024m" in text
    assert "taskmanager.memory.process.size: 1024m" in text
    assert text.count("context: ./infra/flink") == 1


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


def test_kafka_source_sql_maps_all_event_contract_fields():
    sql = (REPO_ROOT / "infra" / "flink" / "sql" / "01_kafka_source.sql").read_text(
        encoding="utf-8"
    )

    for field in (
        "`event_id` STRING",
        "`event_type` STRING",
        "`user_id` INT",
        "`amount` INT",
        "`page` STRING",
        "`element` STRING",
        "`duration_ms` INT",
        "`timestamp` STRING",
        "`schema_version` STRING",
    ):
        assert field in sql
    assert "'properties.bootstrap.servers' = 'kafka:29092'" in sql
    assert "'json.ignore-parse-errors' = 'false'" in sql
    assert "`event_time` AS TRY_CAST(" in sql
    assert "REGEXP(NULLIF(TRIM(`timestamp`), ''), '(Z|\\+00:00)$')" in sql
    assert "AS TIMESTAMP_LTZ(3)" in sql
    assert "WATERMARK FOR `event_time` AS `event_time` - INTERVAL '5' SECOND" in sql

    bootstrap = (REPO_ROOT / "infra" / "flink" / "sql" / "00_bootstrap.sql").read_text(
        encoding="utf-8"
    )
    assert "'table.local-time-zone' = 'UTC'" in bootstrap
    assert "'table.exec.source.idle-timeout' = '10 s'" in bootstrap


def test_print_sink_sql_uses_print_connector():
    sql = (REPO_ROOT / "infra" / "flink" / "sql" / "02_print_sink.sql").read_text(encoding="utf-8")

    assert "CREATE TABLE IF NOT EXISTS print_events_sink" in sql
    assert "'connector' = 'print'" in sql


def test_submit_sql_script_uses_lf_and_invokes_sql_client():
    raw = (REPO_ROOT / "infra" / "flink" / "submit-sql.sh").read_bytes()

    assert b"\r\n" not in raw
    script = raw.decode("utf-8")
    assert "/overview" in script
    assert "/jobs/overview" in script
    assert "FLINK_REPLACE_RUNNING" in script
    assert "FLINK_SAVEPOINT_PATH" in script
    assert "FLINK_KAFKA_GROUP_ID" in script
    assert "mktemp /tmp/flink_submit_job.XXXXXX" in script
    assert "trap cleanup EXIT" in script
    assert "/opt/flink/bin/sql-client.sh -f" in script
    assert "03_source_to_sink.sql" in script


def test_source_to_sink_query_connects_kafka_source_to_print_sink():
    sql = (REPO_ROOT / "infra" / "flink" / "sql" / "03_source_to_sink.sql").read_text(
        encoding="utf-8"
    )

    assert "INSERT INTO print_events_sink" in sql
    assert "FROM kafka_events_raw" in sql


def test_tumbling_windows_sql_uses_tumble_tvf():
    sql = (REPO_ROOT / "infra" / "flink" / "sql" / "04_tumbling_windows.sql").read_text(
        encoding="utf-8"
    )

    assert "TUMBLE(TABLE kafka_events_raw, DESCRIPTOR(event_time), INTERVAL '1' MINUTE)" in sql
    assert "GROUP BY window_start, window_end" in sql
    assert "AS purchase_count" in sql
    assert "AS total_revenue" in sql


def test_missing_event_time_is_handled_safely_without_crashing():
    source_sql = (REPO_ROOT / "infra" / "flink" / "sql" / "01_kafka_source.sql").read_text(
        encoding="utf-8"
    )
    window_sql = (REPO_ROOT / "infra" / "flink" / "sql" / "04_tumbling_windows.sql").read_text(
        encoding="utf-8"
    )

    assert "NULLIF(TRIM(`timestamp`), '')" in source_sql
    assert "`proc_time` AS PROCTIME()" in source_sql
    assert "WHERE `event_time` IS NOT NULL" in window_sql


def test_invalid_events_dlq_sql_routes_to_events_dlq():
    sql = (REPO_ROOT / "infra" / "flink" / "sql" / "05_invalid_events_dlq.sql").read_text(
        encoding="utf-8"
    )

    assert "'topic' = 'events.dlq'" in sql
    assert "'properties.bootstrap.servers' = 'kafka:29092'" in sql
    assert "AS rejection_reason" in sql
    assert "missing_or_invalid_event_time" in sql


def test_daily_summary_sql_aggregates_1_day_tumbling_window():
    sql = (REPO_ROOT / "infra" / "flink" / "sql" / "06_daily_summary.sql").read_text(
        encoding="utf-8"
    )

    assert "TUMBLE(TABLE kafka_events_raw, DESCRIPTOR(event_time), INTERVAL '1' DAY)" in sql
    assert "COUNT(DISTINCT `user_id`) AS unique_users" in sql
    assert "AS purchase_count" in sql
    assert "AS total_revenue" in sql


def test_compose_and_dockerfile_configure_shared_checkpoint_storage():
    compose = COMPOSE_FILE.read_text(encoding="utf-8")
    dockerfile = FLINK_DOCKERFILE.read_text(encoding="utf-8")

    assert "flink_checkpoints:" in compose
    assert compose.count("flink_checkpoints:/opt/flink/checkpoints") == 2
    assert compose.count("state.backend.type: hashmap") == 2
    assert compose.count("state.checkpoints.dir: file:///opt/flink/checkpoints/checkpoints") == 2
    assert compose.count("state.savepoints.dir: file:///opt/flink/checkpoints/savepoints") == 2
    assert compose.count("state.checkpoints.num-retained: 3") == 2
    assert "chown -R flink:flink /opt/flink/checkpoints" in dockerfile


def test_bootstrap_sql_enables_periodic_checkpoints():
    bootstrap = (REPO_ROOT / "infra" / "flink" / "sql" / "00_bootstrap.sql").read_text(
        encoding="utf-8"
    )

    assert "'execution.checkpointing.interval' = '10 s'" in bootstrap
    assert "'execution.checkpointing.mode' = 'EXACTLY_ONCE'" in bootstrap
    assert "'execution.checkpointing.timeout' = '60 s'" in bootstrap
    assert "'execution.checkpointing.min-pause' = '2 s'" in bootstrap
    assert "'execution.checkpointing.max-concurrent-checkpoints' = '1'" in bootstrap
    assert (
        "'execution.checkpointing.externalized-checkpoint-retention' = 'RETAIN_ON_CANCELLATION'"
        in bootstrap
    )
    assert "'execution.checkpointing.tolerable-failed-checkpoints' = '3'" in bootstrap


def test_restart_strategy_is_configured_in_compose_and_bootstrap_sql():
    compose = COMPOSE_FILE.read_text(encoding="utf-8")
    bootstrap = (REPO_ROOT / "infra" / "flink" / "sql" / "00_bootstrap.sql").read_text(
        encoding="utf-8"
    )

    assert "restart-strategy.type: fixed-delay" in compose
    assert "restart-strategy.fixed-delay.attempts: 6" in compose
    assert "restart-strategy.fixed-delay.delay: 5 s" in compose
    assert "'restart-strategy.type' = 'fixed-delay'" in bootstrap
    assert "'restart-strategy.fixed-delay.attempts' = '6'" in bootstrap
    assert "'restart-strategy.fixed-delay.delay' = '5 s'" in bootstrap
