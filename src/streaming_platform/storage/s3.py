"""Minimal Python stdlib S3 REST client using AWS Signature Version 4."""

import hashlib
import hmac
import xml.etree.ElementTree as ET
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.parse import quote, urlparse
from urllib.request import Request, urlopen

from streaming_platform.storage.config import S3Config


class S3StorageError(RuntimeError):
    """Raised when an S3 / MinIO HTTP operation fails or returns invalid data."""

    def __init__(self, message: str, *, status_code: int | None = None) -> None:
        super().__init__(message)
        self.status_code = status_code


@dataclass(frozen=True)
class S3ObjectSummary:
    """Metadata for a stored object returned by ListObjectsV2."""

    key: str
    size_bytes: int
    etag: str | None = None
    last_modified: str | None = None


def _hmac_sha256(key: bytes, msg: str) -> bytes:
    return hmac.new(key, msg.encode("utf-8"), hashlib.sha256).digest()


def _sign_v4_key(secret_key: str, date_stamp: str, region: str, service: str = "s3") -> bytes:
    k_date = _hmac_sha256(("AWS4" + secret_key).encode("utf-8"), date_stamp)
    k_region = _hmac_sha256(k_date, region)
    k_service = _hmac_sha256(k_region, service)
    return _hmac_sha256(k_service, "aws4_request")


def _require_object_key(key: str) -> str:
    cleaned = key.strip().lstrip("/")
    if not cleaned:
        raise ValueError("S3 object key must not be empty")
    return cleaned


def _encode_s3_path(path: str) -> str:
    return quote(path, safe="/-_.~")


def _encode_query(params: dict[str, str] | None) -> str:
    if not params:
        return ""
    encoded_pairs = sorted(
        (quote(str(k), safe="-_.~"), quote(str(v), safe="-_.~")) for k, v in params.items()
    )
    return "&".join(f"{k}={v}" for k, v in encoded_pairs)


def _strip_xml_ns(tag: str) -> str:
    if "}" in tag:
        return tag.split("}", 1)[1]
    return tag


def parse_list_objects_xml(xml_bytes: bytes) -> tuple[list[S3ObjectSummary], str | None]:
    """Parse an S3 ListObjectsV2 XML body into object summaries and next continuation token."""
    try:
        root = ET.fromstring(xml_bytes)
    except ET.ParseError as exc:
        raise S3StorageError(f"Invalid S3 ListObjectsV2 XML response: {exc}") from exc

    objects: list[S3ObjectSummary] = []
    next_token: str | None = None
    is_truncated = False

    for child in root:
        tag = _strip_xml_ns(child.tag)
        if tag == "IsTruncated" and child.text:
            is_truncated = child.text.strip().lower() == "true"
        elif tag == "NextContinuationToken" and child.text:
            next_token = child.text.strip()
        elif tag == "Contents":
            fields: dict[str, str] = {}
            for item in child:
                if item.text is not None:
                    fields[_strip_xml_ns(item.tag)] = item.text
            key = fields.get("Key", "")
            size_raw = fields.get("Size", "0")
            try:
                size_bytes = int(size_raw)
            except ValueError as exc:
                raise S3StorageError(f"Invalid object size {size_raw!r} for key {key!r}") from exc
            etag = fields.get("ETag")
            objects.append(
                S3ObjectSummary(
                    key=key,
                    size_bytes=size_bytes,
                    etag=etag.strip('"') if etag else None,
                    last_modified=fields.get("LastModified"),
                )
            )

    return objects, (next_token if is_truncated else None)


class S3Client:
    """Pure-stdlib S3 REST client supporting MinIO and AWS S3 via AWS SigV4."""

    def __init__(
        self,
        config: S3Config,
        *,
        timeout_s: float = 10.0,
        opener: Callable[..., Any] = urlopen,
        now_provider: Callable[[], datetime] | None = None,
    ) -> None:
        self.config = config
        self.timeout_s = timeout_s
        self._opener = opener
        self._now = now_provider or (lambda: datetime.now(UTC))

    def _build_url_parts(self, key: str | None) -> tuple[str, str, str]:
        parsed = urlparse(self.config.endpoint_url)
        clean_key = key.lstrip("/") if key is not None else None
        if self.config.path_style:
            host = parsed.netloc
            raw_path = (
                f"/{self.config.bucket}/{clean_key}" if clean_key else f"/{self.config.bucket}"
            )
            base_url = f"{parsed.scheme}://{host}"
        else:
            host = f"{self.config.bucket}.{parsed.netloc}"
            raw_path = f"/{clean_key}" if clean_key else "/"
            base_url = f"{parsed.scheme}://{host}"
        return base_url, host, _encode_s3_path(raw_path)

    def _request(
        self,
        method: str,
        *,
        key: str | None = None,
        params: dict[str, str] | None = None,
        body: bytes = b"",
        content_type: str | None = None,
    ) -> tuple[int, dict[str, str], bytes]:
        base_url, host, canonical_uri = self._build_url_parts(key)
        canonical_query = _encode_query(params)
        url = f"{base_url}{canonical_uri}"
        if canonical_query:
            url = f"{url}?{canonical_query}"

        now = self._now().astimezone(UTC)
        amz_date = now.strftime("%Y%m%dT%H%M%SZ")
        date_stamp = now.strftime("%Y%m%d")
        payload_hash = hashlib.sha256(body).hexdigest()

        canonical_headers = (
            f"host:{host}\nx-amz-content-sha256:{payload_hash}\nx-amz-date:{amz_date}\n"
        )
        signed_headers = "host;x-amz-content-sha256;x-amz-date"
        canonical_request = "\n".join(
            [
                method.upper(),
                canonical_uri,
                canonical_query,
                canonical_headers,
                signed_headers,
                payload_hash,
            ]
        )
        credential_scope = f"{date_stamp}/{self.config.region}/s3/aws4_request"
        string_to_sign = "\n".join(
            [
                "AWS4-HMAC-SHA256",
                amz_date,
                credential_scope,
                hashlib.sha256(canonical_request.encode("utf-8")).hexdigest(),
            ]
        )
        signing_key = _sign_v4_key(self.config.secret_key, date_stamp, self.config.region)
        signature = hmac.new(
            signing_key, string_to_sign.encode("utf-8"), hashlib.sha256
        ).hexdigest()
        auth_header = (
            f"AWS4-HMAC-SHA256 Credential={self.config.access_key}/{credential_scope}, "
            f"SignedHeaders={signed_headers}, Signature={signature}"
        )

        headers = {
            "Host": host,
            "x-amz-date": amz_date,
            "x-amz-content-sha256": payload_hash,
            "Authorization": auth_header,
        }
        if content_type is not None:
            headers["Content-Type"] = content_type

        request = Request(
            url,
            data=(body if method.upper() in {"PUT", "POST"} else None),
            headers=headers,
            method=method.upper(),
        )

        try:
            with self._opener(request, timeout=self.timeout_s) as response:
                status = getattr(response, "status", 200)
                resp_headers = {k.lower(): v for k, v in response.headers.items()}
                resp_body = b"" if method.upper() == "HEAD" else response.read()
                return status, resp_headers, resp_body
        except HTTPError as exc:
            err_body = exc.read().decode("utf-8", errors="replace")
            raise S3StorageError(
                f"S3 {method.upper()} {canonical_uri} failed with HTTP {exc.code}: {err_body}",
                status_code=exc.code,
            ) from exc
        except (URLError, OSError, TimeoutError) as exc:
            raise S3StorageError(
                f"Failed to reach S3 endpoint {self.config.endpoint_url}: {exc}"
            ) from exc

    def bucket_exists(self) -> bool:
        """Return True if the configured bucket exists and is accessible."""
        try:
            self._request("HEAD")
            return True
        except S3StorageError as exc:
            if exc.status_code == 404:
                return False
            raise

    def ensure_bucket(self) -> bool:
        """Create the bucket if missing; return True if newly created, False if existing."""
        if self.bucket_exists():
            return False
        if self.config.region == "us-east-1":
            self._request("PUT")
        else:
            body = (
                '<CreateBucketConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/">'
                f"<LocationConstraint>{self.config.region}</LocationConstraint>"
                "</CreateBucketConfiguration>"
            ).encode()
            self._request("PUT", body=body, content_type="application/xml")
        return True

    def put_object(
        self,
        key: str,
        data: bytes | str,
        *,
        content_type: str = "application/octet-stream",
    ) -> str | None:
        """Upload bytes or UTF-8 string content to an object key and return its ETag."""
        valid_key = _require_object_key(key)
        payload = data.encode("utf-8") if isinstance(data, str) else data
        _, headers, _ = self._request("PUT", key=valid_key, body=payload, content_type=content_type)
        etag = headers.get("etag")
        return etag.strip('"') if etag else None

    def get_object(self, key: str) -> bytes:
        """Download object bytes from the given key."""
        valid_key = _require_object_key(key)
        _, _, body = self._request("GET", key=valid_key)
        return body

    def delete_object(self, key: str) -> None:
        """Delete an object from the bucket."""
        valid_key = _require_object_key(key)
        self._request("DELETE", key=valid_key)

    def list_objects(self, *, prefix: str = "") -> list[S3ObjectSummary]:
        """List all objects under an optional prefix using ListObjectsV2 pagination."""
        results: list[S3ObjectSummary] = []
        token: str | None = None
        while True:
            params: dict[str, str] = {"list-type": "2"}
            if prefix:
                params["prefix"] = prefix
            if token:
                params["continuation-token"] = token
            _, _, xml_bytes = self._request("GET", params=params)
            batch, token = parse_list_objects_xml(xml_bytes)
            results.extend(batch)
            if token is None:
                return results
