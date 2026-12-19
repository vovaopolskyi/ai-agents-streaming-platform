from datetime import UTC, datetime, timedelta, timezone

import pytest

from streaming_platform.storage.layout import (
    RollingFilePolicy,
    build_s3_uri,
    extract_partition_from_key,
    format_daily_partition_prefix,
    format_raw_partition_prefix,
)


def test_format_raw_partition_prefix_normalizes_to_utc():
    plus_two = timezone(timedelta(hours=2))
    ts = datetime(2026, 12, 2, 0, 15, 0, tzinfo=plus_two)

    assert format_raw_partition_prefix(ts) == "raw/dt=2026-12-01/hr=22"
    assert format_daily_partition_prefix(ts) == "aggregates/daily/dt=2026-12-01"


def test_format_partition_rejects_naive_datetime_and_invalid_prefix():
    with pytest.raises(ValueError, match="timezone-aware"):
        format_raw_partition_prefix(datetime(2026, 12, 1, 10, 0, 0))
    with pytest.raises(ValueError, match="empty"):
        format_raw_partition_prefix(datetime(2026, 12, 1, 10, 0, 0, tzinfo=UTC), base_prefix=" ")
    with pytest.raises(ValueError, match=r"\.\."):
        format_raw_partition_prefix(
            datetime(2026, 12, 1, 10, 0, 0, tzinfo=UTC), base_prefix="../raw"
        )


def test_build_s3_uri_and_extract_partition_from_key():
    uri = build_s3_uri("streaming-events", "/raw/")
    assert uri == "s3a://streaming-events/raw"

    parts = extract_partition_from_key("raw/dt=2026-12-01/hr=10/part-0-0.jsonl")
    assert parts == {"dt": "2026-12-01", "hr": "10"}


def test_rolling_file_policy_generates_flink_table_options_and_validates():
    policy = RollingFilePolicy()
    opts = policy.to_flink_table_options()

    assert opts["sink.rolling-policy.file-size"] == "64MB"
    assert opts["sink.rolling-policy.rollover-interval"] == "60 s"
    assert opts["sink.rolling-policy.inactivity-interval"] == "15 s"
    assert opts["sink.rolling-policy.check-interval"] == "10 s"
    assert opts["sink.partition-commit.policy.kind"] == "success-file"

    with pytest.raises(ValueError, match="max_part_size_mb"):
        RollingFilePolicy(max_part_size_mb=0)
    with pytest.raises(ValueError, match="partition_commit_trigger"):
        RollingFilePolicy(partition_commit_trigger="manual")
