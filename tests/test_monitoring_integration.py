import os
import time
from pathlib import Path

import pytest

from streaming_platform.flink.checkpoints import fetch_checkpoint_metrics
from streaming_platform.flink.health import FlinkHealthError, check_flink_rest_health
from streaming_platform.kafka.producer import KafkaEventProducer, KafkaProducerConfig
from streaming_platform.monitoring.alerts import evaluate_all_alerts
from streaming_platform.monitoring.snapshot import collect_metrics_snapshot
from streaming_platform.replay import replay_dataset
from tests.conftest import isolated_compose_stack

REPO_ROOT = Path(__file__).resolve().parent.parent
VALID_FIXTURE = REPO_ROOT / "tests" / "fixtures" / "valid_events.json"


@pytest.mark.skipif(
    os.environ.get("RUN_DOCKER_TESTS") != "1",
    reason="Set RUN_DOCKER_TESTS=1 to run live Flink/Kafka monitoring integration tests",
)
def test_live_monitoring_snapshot_and_alerts_against_flink_and_kafka():
    job_name = "streaming-platform-monitoring-test"
    deadline = time.monotonic() + 210.0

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

        with KafkaEventProducer(
            KafkaProducerConfig(bootstrap_servers=stack.bootstrap_servers, topic="events.raw")
        ) as producer:
            assert replay_dataset(producer, input_path=VALID_FIXTURE) == 3

        submit = stack.run_compose(
            "exec",
            "-T",
            "-e",
            f"FLINK_JOB_NAME={job_name}",
            "flink-jobmanager",
            "/bin/sh",
            "/opt/flink/submit-sql.sh",
            "/opt/flink/sql/00_bootstrap.sql",
            "/opt/flink/sql/01_kafka_source.sql",
            "/opt/flink/sql/08_s3_raw_landing.sql",
            timeout=90.0,
        )
        assert submit.returncode == 0, submit.stderr + submit.stdout

        # Wait until at least one checkpoint completes so checkpoints & Kafka offsets are populated.
        snapshot = None
        while time.monotonic() < deadline:
            try:
                candidate = collect_metrics_snapshot(
                    rest_url=stack.flink_rest_url,
                    job_name=job_name,
                    bootstrap_servers=stack.bootstrap_servers,
                    topic="events.raw",
                    group_id="flink-sql-initial",
                    timeout_s=5.0,
                )
                chk = fetch_checkpoint_metrics(
                    candidate.job_health.job_id, stack.flink_rest_url, timeout_s=5.0
                )
                if candidate.job_health.state == "RUNNING" and chk.completed >= 1:
                    snapshot = collect_metrics_snapshot(
                        rest_url=stack.flink_rest_url,
                        job_name=job_name,
                        bootstrap_servers=stack.bootstrap_servers,
                        topic="events.raw",
                        group_id="flink-sql-initial",
                        timeout_s=5.0,
                    )
                    break
            except FlinkHealthError:
                pass
            time.sleep(2.0)

        assert snapshot is not None, "Timed out collecting live metrics snapshot"
        assert snapshot.cluster.flink_version == "1.20.1"
        assert snapshot.job_health.job_name == job_name
        assert snapshot.job_health.state == "RUNNING"
        assert snapshot.checkpoints.snapshot.completed >= 1
        assert snapshot.checkpoints.has_external_checkpoint is True
        assert len(snapshot.backpressure.vertices) >= 1
        assert snapshot.kafka_lag is not None
        assert len(snapshot.kafka_lag.partitions) == 3
        assert snapshot.kafka_lag.total_lag >= 0
        assert evaluate_all_alerts(snapshot) == []
