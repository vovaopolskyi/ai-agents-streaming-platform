from datetime import UTC, datetime
from io import BytesIO
from urllib.error import HTTPError

import pytest

from streaming_platform.storage.config import S3Config
from streaming_platform.storage.s3 import S3Client, S3StorageError, parse_list_objects_xml


class _FakeHTTPResponse:
    def __init__(
        self, body: bytes = b"", status: int = 200, headers: dict[str, str] | None = None
    ) -> None:
        self._body = body
        self.status = status
        self.headers = headers or {}

    def __enter__(self) -> "_FakeHTTPResponse":
        return self

    def __exit__(self, *args: object) -> None:
        return None

    def read(self) -> bytes:
        return self._body


def test_parse_list_objects_xml_parses_contents_and_continuation():
    xml_body = b"""<?xml version="1.0" encoding="UTF-8"?>
    <ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
        <Name>streaming-events</Name>
        <IsTruncated>true</IsTruncated>
        <NextContinuationToken>tok-2</NextContinuationToken>
        <Contents>
            <Key>raw/dt=2026-12-01/hr=10/part-0.jsonl</Key>
            <LastModified>2026-12-01T10:05:00.000Z</LastModified>
            <ETag>"abc123"</ETag>
            <Size>512</Size>
        </Contents>
    </ListBucketResult>"""

    items, token = parse_list_objects_xml(xml_body)

    assert len(items) == 1
    assert items[0].key == "raw/dt=2026-12-01/hr=10/part-0.jsonl"
    assert items[0].size_bytes == 512
    assert items[0].etag == "abc123"
    assert token == "tok-2"


def test_s3_client_signs_put_and_get_with_aws_sigv4():
    recorded = []

    def fake_opener(request, timeout: float = 10.0):
        recorded.append(request)
        if request.get_method() == "PUT":
            return _FakeHTTPResponse(status=200, headers={"ETag": '"etag-1"'})
        return _FakeHTTPResponse(body=b'{"event_id":"1"}\n', status=200)

    client = S3Client(
        S3Config(),
        opener=fake_opener,
        now_provider=lambda: datetime(2026, 12, 1, 10, 0, 0, tzinfo=UTC),
    )

    etag = client.put_object("raw/test.jsonl", '{"event_id":"1"}\n')
    content = client.get_object("raw/test.jsonl")

    assert etag == "etag-1"
    assert content == b'{"event_id":"1"}\n'
    auth = recorded[0].headers["Authorization"]
    assert auth.startswith(
        "AWS4-HMAC-SHA256 Credential=minioadmin/20261201/us-east-1/s3/aws4_request"
    )
    assert "x-amz-date" in {k.lower() for k in recorded[0].headers}


def test_s3_client_bucket_exists_handles_404_and_raises_other_errors():
    def not_found_opener(request, timeout: float = 10.0):
        raise HTTPError(request.full_url, 404, "Not Found", {}, BytesIO(b""))

    client = S3Client(S3Config(), opener=not_found_opener)
    assert client.bucket_exists() is False

    def forbidden_opener(request, timeout: float = 10.0):
        raise HTTPError(request.full_url, 403, "Forbidden", {}, BytesIO(b"AccessDenied"))

    forbidden_client = S3Client(S3Config(), opener=forbidden_opener)
    with pytest.raises(S3StorageError, match="HTTP 403"):
        forbidden_client.bucket_exists()


def test_ensure_bucket_sends_location_constraint_outside_us_east_1():
    recorded = []

    def opener(request, timeout: float = 10.0):
        recorded.append(request)
        if request.get_method() == "HEAD":
            raise HTTPError(request.full_url, 404, "Not Found", {}, BytesIO(b""))
        return _FakeHTTPResponse(status=200)

    client = S3Client(S3Config(region="eu-central-1"), opener=opener)
    assert client.ensure_bucket() is True
    assert recorded[1].get_method() == "PUT"
    assert b"<LocationConstraint>eu-central-1</LocationConstraint>" in (recorded[1].data or b"")


def test_s3_client_rejects_empty_or_root_object_keys():
    client = S3Client(S3Config(), opener=lambda *args, **kwargs: AssertionError("should not call"))

    for bad_key in ("", "   ", "/", "///"):
        with pytest.raises(ValueError, match="object key must not be empty"):
            client.put_object(bad_key, b"data")
        with pytest.raises(ValueError, match="object key must not be empty"):
            client.get_object(bad_key)
        with pytest.raises(ValueError, match="object key must not be empty"):
            client.delete_object(bad_key)
