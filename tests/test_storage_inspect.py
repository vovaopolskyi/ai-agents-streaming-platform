import json

import pytest

from streaming_platform.storage.inspect_files import summarize_landed_objects
from streaming_platform.storage.s3 import S3ObjectSummary


def test_summarize_landed_objects_computes_sizes_markers_and_partitions():
    objects = [
        S3ObjectSummary(key="raw/", size_bytes=0),
        S3ObjectSummary(key="raw/dt=2026-12-01/hr=10/", size_bytes=0),
        S3ObjectSummary(key="raw/dt=2026-12-01/hr=10/part-0-0", size_bytes=512),
        S3ObjectSummary(key="raw/dt=2026-12-01/hr=10/part-0-1", size_bytes=2048),
        S3ObjectSummary(key="raw/dt=2026-12-01/hr=10/_SUCCESS", size_bytes=0),
        S3ObjectSummary(key="raw/dt=2026-12-01/hr=10/.part-staging", size_bytes=128),
        S3ObjectSummary(key="raw/dt=2026-12-01/hr=11/part-0-0", size_bytes=4096),
    ]

    report = summarize_landed_objects(
        objects,
        bucket="streaming-events",
        prefix="raw/",
        small_file_threshold_bytes=1024,
    )

    assert report.data_file_count == 3
    assert report.success_marker_count == 1
    assert report.total_bytes == 512 + 2048 + 4096
    assert report.min_size_bytes == 512
    assert report.max_size_bytes == 4096
    assert report.small_file_count == 1
    assert len(report.partitions) == 2
    assert report.partitions[0].partition == "dt=2026-12-01/hr=10"
    assert report.partitions[0].small_file_count == 1

    serialized = json.loads(json.dumps(report.to_dict()))
    assert serialized["data_file_count"] == 3


def test_summarize_landed_objects_handles_empty_and_invalid_threshold():
    empty = summarize_landed_objects([], bucket="streaming-events", prefix="raw/")
    assert empty.data_file_count == 0
    assert empty.min_size_bytes is None
    assert empty.avg_size_bytes is None

    with pytest.raises(ValueError, match="small_file_threshold_bytes"):
        summarize_landed_objects(
            [],
            bucket="streaming-events",
            prefix="raw/",
            small_file_threshold_bytes=0,
        )
