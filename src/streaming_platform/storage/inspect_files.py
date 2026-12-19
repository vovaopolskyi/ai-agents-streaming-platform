"""Inspect landed object storage file sizes and partition distribution."""

import argparse
import json
import sys
from collections import defaultdict
from collections.abc import Callable, Sequence
from dataclasses import asdict, dataclass
from typing import Any
from urllib.request import urlopen

from streaming_platform.storage.config import S3Config
from streaming_platform.storage.layout import extract_partition_from_key
from streaming_platform.storage.s3 import S3Client, S3ObjectSummary, S3StorageError

DEFAULT_SMALL_FILE_THRESHOLD_BYTES = 1024 * 1024


def _is_flink_marker_or_staging(key: str) -> bool:
    name = key.rsplit("/", 1)[-1]
    return name == "_SUCCESS" or name.startswith(".")


@dataclass(frozen=True)
class PartitionSizeSummary:
    """Aggregated file count and byte volume for one partition prefix."""

    partition: str
    file_count: int
    total_bytes: int
    small_file_count: int


@dataclass(frozen=True)
class FileSizeReport:
    """Summary of landed data object sizes under an S3/MinIO prefix."""

    bucket: str
    prefix: str
    data_file_count: int
    success_marker_count: int
    total_bytes: int
    min_size_bytes: int | None
    max_size_bytes: int | None
    avg_size_bytes: float | None
    small_file_threshold_bytes: int
    small_file_count: int
    partitions: tuple[PartitionSizeSummary, ...]

    def to_dict(self) -> dict[str, Any]:
        return {
            "bucket": self.bucket,
            "prefix": self.prefix,
            "data_file_count": self.data_file_count,
            "success_marker_count": self.success_marker_count,
            "total_bytes": self.total_bytes,
            "min_size_bytes": self.min_size_bytes,
            "max_size_bytes": self.max_size_bytes,
            "avg_size_bytes": self.avg_size_bytes,
            "small_file_threshold_bytes": self.small_file_threshold_bytes,
            "small_file_count": self.small_file_count,
            "partitions": [asdict(part) for part in self.partitions],
        }


def summarize_landed_objects(
    objects: Sequence[S3ObjectSummary],
    *,
    bucket: str,
    prefix: str,
    small_file_threshold_bytes: int = DEFAULT_SMALL_FILE_THRESHOLD_BYTES,
) -> FileSizeReport:
    """Summarize file counts, sizes, and small-file counts across landed S3 objects."""
    if small_file_threshold_bytes < 1:
        raise ValueError("small_file_threshold_bytes must be >= 1")

    success_markers = 0
    data_objects: list[S3ObjectSummary] = []
    for obj in objects:
        name = obj.key.rsplit("/", 1)[-1]
        if name == "_SUCCESS":
            success_markers += 1
            continue
        if _is_flink_marker_or_staging(obj.key):
            continue
        data_objects.append(obj)

    partition_buckets: dict[str, list[S3ObjectSummary]] = defaultdict(list)
    for obj in data_objects:
        parts = extract_partition_from_key(obj.key)
        if "dt" in parts and "hr" in parts:
            part_label = f"dt={parts['dt']}/hr={parts['hr']}"
        elif "dt" in parts:
            part_label = f"dt={parts['dt']}"
        else:
            part_label = "unpartitioned"
        partition_buckets[part_label].append(obj)

    partition_summaries = tuple(
        PartitionSizeSummary(
            partition=label,
            file_count=len(items),
            total_bytes=sum(item.size_bytes for item in items),
            small_file_count=sum(
                1 for item in items if item.size_bytes < small_file_threshold_bytes
            ),
        )
        for label, items in sorted(partition_buckets.items())
    )

    sizes = [obj.size_bytes for obj in data_objects]
    total_bytes = sum(sizes)
    return FileSizeReport(
        bucket=bucket,
        prefix=prefix,
        data_file_count=len(data_objects),
        success_marker_count=success_markers,
        total_bytes=total_bytes,
        min_size_bytes=min(sizes) if sizes else None,
        max_size_bytes=max(sizes) if sizes else None,
        avg_size_bytes=(total_bytes / len(sizes)) if sizes else None,
        small_file_threshold_bytes=small_file_threshold_bytes,
        small_file_count=sum(1 for size in sizes if size < small_file_threshold_bytes),
        partitions=partition_summaries,
    )


def inspect_bucket_files(
    config: S3Config,
    *,
    prefix: str = "raw/",
    small_file_threshold_bytes: int = DEFAULT_SMALL_FILE_THRESHOLD_BYTES,
    timeout_s: float = 10.0,
    opener: Callable[..., Any] = urlopen,
) -> FileSizeReport:
    """List objects from S3/MinIO under prefix and return file-size inspection summary."""
    client = S3Client(config, timeout_s=timeout_s, opener=opener)
    objects = client.list_objects(prefix=prefix)
    return summarize_landed_objects(
        objects,
        bucket=config.bucket,
        prefix=prefix,
        small_file_threshold_bytes=small_file_threshold_bytes,
    )


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Inspect landed object sizes in S3/MinIO")
    parser.add_argument("--prefix", default="raw/", help="Key prefix to inspect (default: raw/)")
    parser.add_argument("--endpoint-url", default=None, help="Override S3_ENDPOINT_URL")
    parser.add_argument("--bucket", default=None, help="Override S3_BUCKET")
    parser.add_argument(
        "--small-file-threshold-bytes",
        type=int,
        default=DEFAULT_SMALL_FILE_THRESHOLD_BYTES,
        help="Threshold in bytes below which an object counts as a small file",
    )
    parser.add_argument("--timeout", type=float, default=10.0, help="HTTP timeout in seconds")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        base_cfg = S3Config.from_env()
        cfg = S3Config(
            endpoint_url=args.endpoint_url or base_cfg.endpoint_url,
            bucket=args.bucket or base_cfg.bucket,
            access_key=base_cfg.access_key,
            secret_key=base_cfg.secret_key,
            region=base_cfg.region,
            path_style=base_cfg.path_style,
        )
        report = inspect_bucket_files(
            cfg,
            prefix=args.prefix,
            small_file_threshold_bytes=args.small_file_threshold_bytes,
            timeout_s=args.timeout,
        )
    except (S3StorageError, ValueError) as exc:
        print(json.dumps({"status": "error", "error": str(exc)}), file=sys.stderr)
        return 1

    print(json.dumps({"status": "ok", **report.to_dict()}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
