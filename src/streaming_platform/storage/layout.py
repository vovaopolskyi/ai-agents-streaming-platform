"""Object storage landing path partition conventions and key helpers."""

import re
from datetime import UTC, datetime

RAW_LANDING_PREFIX = "raw"
DAILY_AGGREGATES_PREFIX = "aggregates/daily"

_PART_DT_RE = re.compile(r"^dt=(\d{4}-\d{2}-\d{2})$")
_PART_HR_RE = re.compile(r"^hr=(\d{2})$")


def _normalize_prefix(prefix: str) -> str:
    cleaned = prefix.strip().strip("/")
    if not cleaned:
        raise ValueError("Storage prefix must not be empty")
    if ".." in cleaned.split("/"):
        raise ValueError(f"Storage prefix must not contain '..': {prefix!r}")
    return cleaned


def _require_utc(ts: datetime) -> datetime:
    if ts.tzinfo is None or ts.utcoffset() is None:
        raise ValueError("Partition timestamp must be timezone-aware")
    return ts.astimezone(UTC)


def format_raw_partition_prefix(
    event_time: datetime,
    *,
    base_prefix: str = RAW_LANDING_PREFIX,
) -> str:
    """Format Hive-style UTC raw landing prefix: <base_prefix>/dt=YYYY-MM-DD/hr=HH."""
    utc_dt = _require_utc(event_time)
    prefix = _normalize_prefix(base_prefix)
    return f"{prefix}/dt={utc_dt:%Y-%m-%d}/hr={utc_dt:%H}"


def format_daily_partition_prefix(
    event_time: datetime,
    *,
    base_prefix: str = DAILY_AGGREGATES_PREFIX,
) -> str:
    """Format Hive-style UTC daily aggregate prefix: <base_prefix>/dt=YYYY-MM-DD."""
    utc_dt = _require_utc(event_time)
    prefix = _normalize_prefix(base_prefix)
    return f"{prefix}/dt={utc_dt:%Y-%m-%d}"


def build_s3_uri(bucket: str, prefix: str, *, scheme: str = "s3a") -> str:
    """Build an S3 URI (s3a:// or s3://) for a bucket and prefix."""
    cleaned_scheme = scheme.strip().lower()
    if cleaned_scheme not in {"s3", "s3a"}:
        raise ValueError(f"Unsupported S3 URI scheme {scheme!r}; expected 's3' or 's3a'")
    cleaned_bucket = bucket.strip()
    if not cleaned_bucket:
        raise ValueError("Bucket name must not be empty")
    cleaned_prefix = _normalize_prefix(prefix)
    return f"{cleaned_scheme}://{cleaned_bucket}/{cleaned_prefix}"


def extract_partition_from_key(key: str) -> dict[str, str]:
    """Extract Hive-style dt and hr partition fields from an S3 object key."""
    partition: dict[str, str] = {}
    for segment in key.strip("/").split("/"):
        dt_match = _PART_DT_RE.match(segment)
        if dt_match:
            partition["dt"] = dt_match.group(1)
            continue
        hr_match = _PART_HR_RE.match(segment)
        if hr_match:
            partition["hr"] = hr_match.group(1)
    return partition
