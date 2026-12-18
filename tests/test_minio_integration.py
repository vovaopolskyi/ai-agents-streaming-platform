import os

import pytest

from streaming_platform.storage.config import S3Config
from streaming_platform.storage.s3 import S3Client
from tests.conftest import isolated_compose_stack


@pytest.mark.skipif(
    os.environ.get("RUN_DOCKER_TESTS") != "1",
    reason="Set RUN_DOCKER_TESTS=1 to run live MinIO object storage connectivity tests",
)
def test_live_minio_bucket_initialization_and_roundtrip_connectivity():
    with isolated_compose_stack("minio", "minio-init", up_timeout_s=90.0) as stack:
        cfg = S3Config.from_env(
            {
                "S3_ENDPOINT_URL": stack.minio_endpoint_url,
                "S3_BUCKET": "streaming-events",
            }
        )
        client = S3Client(cfg, timeout_s=10.0)

        assert client.bucket_exists() is True

        key = "connectivity-check/hello.jsonl"
        payload = b'{"event_id":"connectivity-1","event_type":"click"}\n'
        client.put_object(key, payload, content_type="application/x-ndjson")

        listed = client.list_objects(prefix="connectivity-check/")
        assert [obj.key for obj in listed] == [key]
        assert listed[0].size_bytes == len(payload)
        assert client.get_object(key) == payload

        client.delete_object(key)
        assert client.list_objects(prefix="connectivity-check/") == []
