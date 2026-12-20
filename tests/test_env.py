from streaming_platform.env import load_env_mapping, parse_dotenv
from streaming_platform.flink.health import DEFAULT_FLINK_REST_URL
from streaming_platform.kafka.consumer import KafkaConsumerConfig
from streaming_platform.kafka.producer import KafkaProducerConfig


def test_parse_dotenv_handles_comments_quotes_and_export():
    parsed = parse_dotenv(
        """
        # Comment line
        KAFKA_BOOTSTRAP_SERVERS=127.0.0.1:19092
        export S3_BUCKET="custom-bucket"
        FLINK_REST_URL='http://127.0.0.1:18081'
        """
    )
    assert parsed == {
        "KAFKA_BOOTSTRAP_SERVERS": "127.0.0.1:19092",
        "S3_BUCKET": "custom-bucket",
        "FLINK_REST_URL": "http://127.0.0.1:18081",
    }


def test_load_env_mapping_layers_dotenv_under_os_environ(tmp_path, monkeypatch):
    dotenv_file = tmp_path / ".env"
    dotenv_file.write_text(
        "S3_BUCKET=from-dotenv\nKAFKA_BOOTSTRAP_SERVERS=127.0.0.1:19092\n",
        encoding="utf-8",
    )
    monkeypatch.setenv("S3_BUCKET", "from-os-env")
    monkeypatch.delenv("KAFKA_BOOTSTRAP_SERVERS", raising=False)

    merged = load_env_mapping(dotenv_path=dotenv_file)
    assert merged["S3_BUCKET"] == "from-os-env"
    assert merged["KAFKA_BOOTSTRAP_SERVERS"] == "127.0.0.1:19092"

    # Passing explicit environ bypasses .env completely.
    assert load_env_mapping({}, dotenv_path=dotenv_file) == {}


def test_default_local_endpoints_use_ipv4_loopback():
    assert KafkaProducerConfig().bootstrap_servers == "127.0.0.1:9092"
    assert KafkaConsumerConfig().bootstrap_servers == "127.0.0.1:9092"
    assert DEFAULT_FLINK_REST_URL == "http://127.0.0.1:8081"
