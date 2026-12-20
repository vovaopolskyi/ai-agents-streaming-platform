"""Validated configuration for S3-compatible object storage (MinIO / AWS S3)."""

import re
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any
from urllib.parse import urlparse

from streaming_platform.env import load_env_mapping

DEFAULT_S3_ENDPOINT_URL = "http://127.0.0.1:9000"
DEFAULT_S3_REGION = "us-east-1"
DEFAULT_S3_BUCKET = "streaming-events"
# Local-only test credentials matching docker-compose.yml MinIO defaults.
TEST_ONLY_S3_ACCESS_KEY = "minioadmin"
TEST_ONLY_S3_SECRET_KEY = "minioadmin"

_BUCKET_NAME_RE = re.compile(r"^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$")
_REGION_RE = re.compile(r"^[a-z0-9][a-z0-9-]{0,62}$")


def _parse_bool(raw: str, *, field_name: str) -> bool:
    normalized = raw.strip().lower()
    if normalized in {"1", "true", "yes", "on"}:
        return True
    if normalized in {"0", "false", "no", "off"}:
        return False
    raise ValueError(f"Invalid boolean for {field_name}: {raw!r}")


@dataclass(frozen=True)
class S3Config:
    """Configuration for connecting to MinIO or AWS S3 without leaking secrets in repr."""

    endpoint_url: str = DEFAULT_S3_ENDPOINT_URL
    bucket: str = DEFAULT_S3_BUCKET
    access_key: str = TEST_ONLY_S3_ACCESS_KEY
    secret_key: str = TEST_ONLY_S3_SECRET_KEY
    region: str = DEFAULT_S3_REGION
    path_style: bool = True

    def __post_init__(self) -> None:
        cleaned_endpoint = self.endpoint_url.strip().rstrip("/")
        parsed = urlparse(cleaned_endpoint)
        if parsed.scheme not in {"http", "https"} or not parsed.netloc:
            raise ValueError(
                f"S3 endpoint_url must be an http(s) URL with host, got {self.endpoint_url!r}"
            )
        object.__setattr__(self, "endpoint_url", cleaned_endpoint)

        cleaned_bucket = self.bucket.strip()
        if not _BUCKET_NAME_RE.match(cleaned_bucket):
            raise ValueError(f"Invalid S3 bucket name: {self.bucket!r}")
        object.__setattr__(self, "bucket", cleaned_bucket)

        cleaned_region = self.region.strip()
        if not _REGION_RE.match(cleaned_region):
            raise ValueError(f"Invalid S3 region name: {self.region!r}")
        object.__setattr__(self, "region", cleaned_region)

        if not self.access_key.strip():
            raise ValueError("S3 access_key must not be empty")
        if not self.secret_key.strip():
            raise ValueError("S3 secret_key must not be empty")

    def __repr__(self) -> str:
        return (
            f"S3Config(endpoint_url={self.endpoint_url!r}, bucket={self.bucket!r}, "
            f"region={self.region!r}, path_style={self.path_style!r}, "
            "access_key='***', secret_key='***')"
        )

    def to_safe_dict(self) -> dict[str, Any]:
        """Return non-sensitive connection metadata with credentials redacted."""
        return {
            "endpoint_url": self.endpoint_url,
            "bucket": self.bucket,
            "region": self.region,
            "path_style": self.path_style,
            "access_key": "***",
            "secret_key": "***",
        }

    @classmethod
    def from_env(
        cls,
        environ: Mapping[str, str] | None = None,
        *,
        allow_test_defaults: bool = True,
    ) -> "S3Config":
        """Build S3Config from environment variables (or local .env)."""
        env = load_env_mapping(environ)

        endpoint_url = env.get("S3_ENDPOINT_URL", DEFAULT_S3_ENDPOINT_URL)
        bucket = env.get("S3_BUCKET", DEFAULT_S3_BUCKET)
        region = env.get("S3_REGION") or env.get("AWS_REGION") or DEFAULT_S3_REGION

        access_key = env.get("S3_ACCESS_KEY")
        if access_key is None:
            access_key = env.get("AWS_ACCESS_KEY_ID")
        if access_key is None and allow_test_defaults:
            access_key = TEST_ONLY_S3_ACCESS_KEY

        secret_key = env.get("S3_SECRET_KEY")
        if secret_key is None:
            secret_key = env.get("AWS_SECRET_ACCESS_KEY")
        if secret_key is None and allow_test_defaults:
            secret_key = TEST_ONLY_S3_SECRET_KEY

        if access_key is None or secret_key is None:
            raise ValueError(
                "Missing S3 credentials: set S3_ACCESS_KEY and S3_SECRET_KEY "
                "(or AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY)"
            )

        path_style_raw = env.get("S3_PATH_STYLE", "true")
        path_style = _parse_bool(path_style_raw, field_name="S3_PATH_STYLE")

        return cls(
            endpoint_url=endpoint_url,
            bucket=bucket,
            access_key=access_key,
            secret_key=secret_key,
            region=region,
            path_style=path_style,
        )
