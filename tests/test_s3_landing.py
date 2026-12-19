import json
import os
import time
from pathlib import Path

import pytest

from streaming_platform.flink.health import FlinkHealthError, check_flink_rest_health
from streaming_platform.kafka.producer import KafkaEventProducer, KafkaProducerConfig
from streaming_platform.replay import replay_dataset
from streaming_platform.storage.config import S3Config
from streaming_platform.storage.inspect_files import inspect_bucket_files
from streaming_platform.storage.layout import extract_partition_from_key
from streaming_platform.storage.reconcile import load_expected_event_ids, reconcile_s3_output
from streaming_platform.storage.s3 import S3Client
from tests.conftest import isolated_compose_stack

REPO_ROOT = Path(__file__).resolve().parent.parent
VALID_FIXTURE = REPO_ROOT / "tests" / "fixtures" / "valid_events.json"


@pytest.mark.skipif(
    os.environ.get("RUN_DOCKER_TESTS") != "1",
    reason="Set RUN_DOCKER_TESTS=1 to run live Flink-to-MinIO S3 landing tests",
)
def test_live_flink_lands_partitioned_jsonl_objects_into_minio():
    deadline = time.monotonic() + 210.0
    with isolated_compose_stack(
        "kafka",
        "kafka-init",
        "minio",
        "minio-init",
        "flink-jobmanager",
        "flink-taskmanager",
        build=True,
        up_timeout_s=180.0,
    ) as stack:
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
            "flink-jobmanager",
            "/bin/sh",
            "/opt/flink/submit-sql.sh",
            "/opt/flink/sql/00_bootstrap.sql",
            "/opt/flink/sql/01_kafka_source.sql",
            "/opt/flink/sql/08_s3_raw_landing.sql",
            timeout=90.0,
        )
        assert submit.returncode == 0, submit.stderr + submit.stdout

        client = S3Client(
            S3Config.from_env({"S3_ENDPOINT_URL": stack.minio_endpoint_url}),
            timeout_s=10.0,
        )

        data_objects = []
        while time.monotonic() < deadline:
            listed = client.list_objects(prefix="raw/")
            data_objects = [
                obj
                for obj in listed
                if not obj.key.endswith("/_SUCCESS") and "/." not in obj.key and obj.size_bytes > 0
            ]
            if data_objects:
                # Wait briefly to verify all 3 event_ids committed cleanly.
                landed_ids: set[str] = set()
                for obj in data_objects:
                    body = client.get_object(obj.key).decode("utf-8")
                    for line in body.splitlines():
                        if line.strip():
                            landed_ids.add(json.loads(line)["event_id"])
                if len(landed_ids) == 3:
                    break
            time.sleep(2.0)
        else:
            raise AssertionError(f"Expected 3 landed events in MinIO; saw objects={data_objects}")

        assert any(
            extract_partition_from_key(obj.key) == {"dt": "2026-12-01", "hr": "10"}
            for obj in data_objects
        )

        expected_ids = load_expected_event_ids(VALID_FIXTURE)
        reconciliation = reconcile_s3_output(
            S3Config.from_env({"S3_ENDPOINT_URL": stack.minio_endpoint_url}),
            expected_ids=expected_ids,
            prefix="raw/",
        )
        assert reconciliation.matched is True
        assert reconciliation.landed_total_count == 3

        size_report = inspect_bucket_files(
            S3Config.from_env({"S3_ENDPOINT_URL": stack.minio_endpoint_url}),
            prefix="raw/",
        )
        assert size_report.data_file_count >= 1
        assert size_report.total_bytes > 0
