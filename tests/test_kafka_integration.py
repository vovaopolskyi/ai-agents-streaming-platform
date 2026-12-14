import os
import subprocess
from pathlib import Path

import pytest

from streaming_platform.dev import find_docker_executable
from streaming_platform.generator import generate
from streaming_platform.kafka.producer import (
    DeliveryReport,
    KafkaEventProducer,
    KafkaProducerConfig,
)

REPO_ROOT = Path(__file__).resolve().parent.parent
COMPOSE_FILE = REPO_ROOT / "docker-compose.yml"

pytestmark = pytest.mark.skipif(
    os.environ.get("RUN_DOCKER_TESTS") != "1",
    reason="Set RUN_DOCKER_TESTS=1 to run live Kafka integration tests",
)


@pytest.fixture(scope="module")
def kafka_bootstrap():
    docker_exe = find_docker_executable()
    compose = [docker_exe, "compose", "-f", str(COMPOSE_FILE)]
    up = subprocess.run(
        [*compose, "up", "-d", "--wait"],
        check=False,
        capture_output=True,
        text=True,
        timeout=180,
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

    try:
        yield "localhost:9092"
    finally:
        subprocess.run(
            [*compose, "down", "--volumes", "--remove-orphans"],
            check=False,
            capture_output=True,
            text=True,
            timeout=60,
        )


def test_live_kafka_producer_delivers_mixed_events(kafka_bootstrap):
    reports: list[DeliveryReport] = []
    events = list(generate(6, seed=42, event_types=("purchase", "click", "view")))
    config = KafkaProducerConfig(bootstrap_servers=kafka_bootstrap, topic="events.raw")

    with KafkaEventProducer(config, on_delivery=reports.append) as producer:
        sent = producer.send_batch(events)

    assert sent == 6
    assert producer.stats.acknowledged == 6
    assert producer.stats.failed == 0
    assert len(reports) == 6
    assert all(report.ok and report.topic == "events.raw" for report in reports)
    assert all(report.offset is not None and report.offset >= 0 for report in reports)
