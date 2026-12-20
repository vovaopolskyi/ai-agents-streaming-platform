"""Object storage landing path partition conventions and key helpers."""

import re
from dataclasses import dataclass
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


def is_ignored_storage_key(key: str) -> bool:
    """Return True for directory placeholders, _SUCCESS markers, and hidden staging files."""
    if not key or key.endswith("/"):
        return True
    name = key.rsplit("/", 1)[-1]
    return name == "_SUCCESS" or name.startswith(".")


@dataclass(frozen=True)
class RollingFilePolicy:
    """Validated Flink filesystem sink batching, rolling, and partition-commit policy."""

    max_part_size_mb: int = 64
    rollover_interval_s: int = 60
    inactivity_interval_s: int = 15
    check_interval_s: int = 10
    partition_commit_trigger: str = "process-time"
    partition_commit_delay_s: int = 0
    partition_commit_policy: str = "success-file"

    def __post_init__(self) -> None:
        if self.max_part_size_mb < 1:
            raise ValueError("max_part_size_mb must be >= 1")
        if self.rollover_interval_s < 1:
            raise ValueError("rollover_interval_s must be >= 1")
        if self.inactivity_interval_s < 1:
            raise ValueError("inactivity_interval_s must be >= 1")
        if self.check_interval_s < 1:
            raise ValueError("check_interval_s must be >= 1")
        if self.partition_commit_delay_s < 0:
            raise ValueError("partition_commit_delay_s must be >= 0")
        if self.partition_commit_trigger not in {"process-time", "partition-time"}:
            raise ValueError(
                f"Unsupported partition_commit_trigger: {self.partition_commit_trigger!r}"
            )
        if self.partition_commit_policy not in {"success-file", "metastore"}:
            raise ValueError(
                f"Unsupported partition_commit_policy: {self.partition_commit_policy!r}"
            )

    def to_flink_table_options(self) -> dict[str, str]:
        """Return Flink SQL WITH (...) properties for the filesystem connector."""
        return {
            "sink.rolling-policy.file-size": f"{self.max_part_size_mb}MB",
            "sink.rolling-policy.rollover-interval": f"{self.rollover_interval_s} s",
            "sink.rolling-policy.inactivity-interval": f"{self.inactivity_interval_s} s",
            "sink.rolling-policy.check-interval": f"{self.check_interval_s} s",
            "sink.partition-commit.trigger": self.partition_commit_trigger,
            "sink.partition-commit.delay": f"{self.partition_commit_delay_s} s",
            "sink.partition-commit.policy.kind": self.partition_commit_policy,
        }
