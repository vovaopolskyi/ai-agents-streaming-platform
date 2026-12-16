import json
import os
import time
from collections import defaultdict
from datetime import datetime, timedelta
from pathlib import Path

import pytest

from streaming_platform.flink.health import FlinkHealthError, check_flink_rest_health
from streaming_platform.kafka.producer import KafkaEventProducer, KafkaProducerConfig
from streaming_platform.validation import parse_event
from tests.conftest import isolated_compose_stack

REPO_ROOT = Path(__file__).resolve().parent.parent
LATE_FIXTURE = REPO_ROOT / "tests" / "fixtures" / "late_events.json"
PER_USER_SQL = REPO_ROOT / "infra" / "flink" / "sql" / "07_per_user_aggregation.sql"


def test_per_user_aggregation_sql_groups_by_window_and_user_id():
    sql = PER_USER_SQL.read_text(encoding="utf-8")

    assert "TUMBLE(TABLE kafka_events_raw, DESCRIPTOR(event_time), INTERVAL '1' MINUTE)" in sql
    assert "GROUP BY window_start, window_end, `user_id`" in sql
    assert "COUNT(*) AS purchase_count" in sql
    assert "COALESCE(SUM(CAST(`amount` AS BIGINT)), 0) AS total_revenue" in sql


def test_per_user_tumbling_window_aggregation_excludes_late_events():
    entries = json.loads(LATE_FIXTURE.read_text(encoding="utf-8"))
    delay = timedelta(seconds=5)
    max_ts: datetime | None = None
    per_user_totals: dict[tuple[datetime, int], list[int]] = defaultdict(list)

    for entry in entries:
        event = parse_event(entry["event"])
        ts = datetime.fromisoformat(event.timestamp)
        watermark = (max_ts - delay) if max_ts is not None else None
        is_late = watermark is not None and ts < watermark
        if max_ts is None or ts > max_ts:
            max_ts = ts

        if not is_late and event.event_type == "purchase":
            window_start = ts.replace(second=0, microsecond=0)
            per_user_totals[(window_start, event.user_id)].append(event.amount)

    window_10_00 = datetime.fromisoformat("2026-12-01T10:00:00+00:00")
    window_10_01 = datetime.fromisoformat("2026-12-01T10:01:00+00:00")

    assert len(per_user_totals[(window_10_00, 101)]) == 2
    assert sum(per_user_totals[(window_10_00, 101)]) == 150
    assert len(per_user_totals[(window_10_01, 103)]) == 1
    assert sum(per_user_totals[(window_10_01, 103)]) == 200


@pytest.mark.skipif(
    os.environ.get("RUN_DOCKER_TESTS") != "1",
    reason="Set RUN_DOCKER_TESTS=1 to run live Flink per-user aggregation test",
)
def test_live_flink_per_user_tumbling_window_aggregation():
    entries = json.loads(LATE_FIXTURE.read_text(encoding="utf-8"))
    on_time_and_close_events = [
        entry["event"] for entry in entries if entry["scenario"] != "late_beyond_5s_watermark"
    ]
    late_event = next(
        entry["event"] for entry in entries if entry["scenario"] == "late_beyond_5s_watermark"
    )
    watermark_advancers = [
        {
            "event_id": f"cccc0000-0000-4000-8000-000000000{uid}",
            "event_type": "click",
            "user_id": uid,
            "page": "/home",
            "element": "banner",
            "timestamp": "2026-12-01T10:02:10+00:00",
            "schema_version": "1.0",
        }
        for uid in (101, 102, 103)
    ]
    deadline = time.monotonic() + 180.0

    with isolated_compose_stack(up_timeout_s=180.0) as stack:
        while time.monotonic() < deadline:
            try:
                overview = check_flink_rest_health(stack.flink_rest_url, timeout_s=5.0)
                if overview.taskmanagers >= 1 and overview.slots_total >= 2:
                    break
            except FlinkHealthError:
                pass
            time.sleep(1.0)
        else:
            raise AssertionError("Timed out waiting for Flink TaskManager")

        producer_config = KafkaProducerConfig(
            bootstrap_servers=stack.bootstrap_servers,
            topic="events.raw",
        )
        with KafkaEventProducer(producer_config) as producer:
            assert producer.send_batch([*on_time_and_close_events, *watermark_advancers]) == 7

        submit = stack.run_compose(
            "exec",
            "-T",
            "flink-jobmanager",
            "/bin/sh",
            "/opt/flink/submit-sql.sh",
            "/opt/flink/sql/00_bootstrap.sql",
            "/opt/flink/sql/01_kafka_source.sql",
            "/opt/flink/sql/07_per_user_aggregation.sql",
            timeout=90.0,
        )
        assert submit.returncode == 0, submit.stderr + submit.stdout

        expected_user_101 = "per-user-summary> +I[2026-12-01T10:00, 2026-12-01T10:01, 101, 2, 150]"
        expected_user_103 = "per-user-summary> +I[2026-12-01T10:01, 2026-12-01T10:02, 103, 1, 200]"
        while time.monotonic() < deadline:
            logs = stack.run_compose("logs", "--tail=100", "flink-taskmanager", timeout=15.0)
            if expected_user_101 in logs.stdout and expected_user_103 in logs.stdout:
                break
            time.sleep(1.5)
        else:
            raise AssertionError(f"Expected per-user summary rows not found:\n{logs.stdout}")

        # Send the truly late 10:00:40 event after [10:00, 10:01) closes; it must be dropped.
        with KafkaEventProducer(producer_config) as producer:
            assert producer.send_batch([late_event]) == 1
        time.sleep(3.0)
        final_logs = stack.run_compose("logs", "--tail=100", "flink-taskmanager", timeout=15.0)
        assert "1149" not in final_logs.stdout
        assert "999" not in final_logs.stdout
