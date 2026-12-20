"""Reconcile input event IDs against JSONL objects landed in S3/MinIO."""

import argparse
import json
import sys
from collections import Counter
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from urllib.request import urlopen

from streaming_platform.storage.config import S3Config
from streaming_platform.storage.layout import is_ignored_storage_key
from streaming_platform.storage.s3 import S3Client, S3StorageError


@dataclass(frozen=True)
class ReconciliationReport:
    """Comparison summary between expected input event IDs and landed S3 JSONL records."""

    expected_count: int
    expected_unique_count: int
    landed_total_count: int
    landed_unique_count: int
    missing_ids: tuple[str, ...]
    unexpected_ids: tuple[str, ...]
    duplicate_ids: tuple[str, ...]
    matched: bool
    inspected_keys: tuple[str, ...] = ()
    expected_duplicate_ids: tuple[str, ...] = ()

    def to_dict(self) -> dict[str, Any]:
        return {
            "expected_count": self.expected_count,
            "expected_unique_count": self.expected_unique_count,
            "landed_total_count": self.landed_total_count,
            "landed_unique_count": self.landed_unique_count,
            "missing_ids": list(self.missing_ids),
            "unexpected_ids": list(self.unexpected_ids),
            "duplicate_ids": list(self.duplicate_ids),
            "expected_duplicate_ids": list(self.expected_duplicate_ids),
            "matched": self.matched,
            "inspected_keys": list(self.inspected_keys),
        }


def load_expected_event_ids(input_path: Path) -> list[str]:
    """Load expected event_id values from an NDJSON or JSON fixture file."""
    if not input_path.is_file():
        raise ValueError(f"Input dataset file not found: {input_path}")

    raw_text = input_path.read_text(encoding="utf-8").strip()
    if not raw_text:
        return []

    records: list[Any]
    if raw_text.startswith("["):
        parsed = json.loads(raw_text)
        if not isinstance(parsed, list):
            raise ValueError(f"Expected JSON array in {input_path}")
        records = parsed
    else:
        records = [json.loads(line) for line in raw_text.splitlines() if line.strip()]

    event_ids: list[str] = []
    for index, item in enumerate(records, start=1):
        payload = item.get("event") if isinstance(item, dict) and "event" in item else item
        if not isinstance(payload, dict) or not isinstance(payload.get("event_id"), str):
            raise ValueError(f"Record #{index} in {input_path} missing string 'event_id'")
        event_id = payload["event_id"].strip()
        if not event_id:
            raise ValueError(f"Record #{index} in {input_path} has blank 'event_id'")
        event_ids.append(event_id)
    return event_ids


def reconcile_event_ids(
    expected_ids: Sequence[str],
    landed_ids: Sequence[str],
    *,
    inspected_keys: Sequence[str] = (),
    allow_empty: bool = False,
) -> ReconciliationReport:
    """Compare expected input event IDs against landed event IDs without ignoring duplicates."""
    expected_counts = Counter(expected_ids)
    expected_set = set(expected_counts)
    expected_duplicates = tuple(sorted(eid for eid, count in expected_counts.items() if count > 1))
    landed_counts = Counter(landed_ids)
    landed_set = set(landed_counts)

    missing = tuple(sorted(expected_set - landed_set))
    unexpected = tuple(sorted(landed_set - expected_set))
    duplicates = tuple(sorted(eid for eid, count in landed_counts.items() if count > 1))

    non_empty_ok = bool(expected_ids) or allow_empty
    matched = (
        non_empty_ok
        and not missing
        and not unexpected
        and not duplicates
        and not expected_duplicates
    )

    return ReconciliationReport(
        expected_count=len(expected_ids),
        expected_unique_count=len(expected_set),
        landed_total_count=len(landed_ids),
        landed_unique_count=len(landed_set),
        missing_ids=missing,
        unexpected_ids=unexpected,
        duplicate_ids=duplicates,
        expected_duplicate_ids=expected_duplicates,
        matched=matched,
        inspected_keys=tuple(inspected_keys),
    )


def parse_jsonl_event_ids(raw_bytes: bytes, *, object_key: str) -> list[str]:
    """Parse event_id values from a landed JSONL object, failing loudly on bad JSON."""
    try:
        text = raw_bytes.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise S3StorageError(f"Object {object_key} is not valid UTF-8: {exc}") from exc
    ids: list[str] = []
    for line_no, line in enumerate(text.splitlines(), start=1):
        stripped = line.strip()
        if not stripped:
            continue
        try:
            obj = json.loads(stripped)
        except json.JSONDecodeError as exc:
            raise S3StorageError(
                f"Malformed JSON in {object_key} line {line_no}: {exc.msg}"
            ) from exc
        if not isinstance(obj, dict) or not isinstance(obj.get("event_id"), str):
            raise S3StorageError(f"Object {object_key} line {line_no} missing string 'event_id'")
        event_id = obj["event_id"].strip()
        if not event_id:
            raise S3StorageError(f"Object {object_key} line {line_no} has blank 'event_id'")
        ids.append(event_id)
    return ids


def reconcile_s3_output(
    config: S3Config,
    *,
    expected_ids: Sequence[str],
    prefix: str = "raw/",
    timeout_s: float = 10.0,
    opener: Callable[..., Any] = urlopen,
) -> ReconciliationReport:
    """List and read landed JSONL objects under prefix and reconcile against expected_ids."""
    client = S3Client(config, timeout_s=timeout_s, opener=opener)
    objects = [
        obj for obj in client.list_objects(prefix=prefix) if not is_ignored_storage_key(obj.key)
    ]

    landed_ids: list[str] = []
    inspected_keys: list[str] = []
    for obj in objects:
        inspected_keys.append(obj.key)
        raw = client.get_object(obj.key)
        landed_ids.extend(parse_jsonl_event_ids(raw, object_key=obj.key))

    return reconcile_event_ids(expected_ids, landed_ids, inspected_keys=inspected_keys)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Reconcile input event IDs against S3/MinIO landed JSONL files"
    )
    parser.add_argument(
        "--input",
        type=Path,
        default=Path("tests/fixtures/valid_events.json"),
        help="Input JSON/NDJSON file with expected events",
    )
    parser.add_argument("--prefix", default="raw/", help="S3 key prefix to scan (default: raw/)")
    parser.add_argument("--endpoint-url", default=None, help="Override S3_ENDPOINT_URL")
    parser.add_argument("--bucket", default=None, help="Override S3_BUCKET")
    parser.add_argument("--timeout", type=float, default=10.0, help="HTTP timeout in seconds")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        expected_ids = load_expected_event_ids(args.input)
        base_cfg = S3Config.from_env()
        cfg = S3Config(
            endpoint_url=args.endpoint_url or base_cfg.endpoint_url,
            bucket=args.bucket or base_cfg.bucket,
            access_key=base_cfg.access_key,
            secret_key=base_cfg.secret_key,
            region=base_cfg.region,
            path_style=base_cfg.path_style,
        )
        report = reconcile_s3_output(
            cfg,
            expected_ids=expected_ids,
            prefix=args.prefix,
            timeout_s=args.timeout,
        )
    except (S3StorageError, ValueError, json.JSONDecodeError) as exc:
        print(json.dumps({"status": "error", "error": str(exc)}), file=sys.stderr)
        return 1

    print(json.dumps({"status": "ok" if report.matched else "mismatch", **report.to_dict()}))
    return 0 if report.matched else 1


if __name__ == "__main__":
    raise SystemExit(main())
