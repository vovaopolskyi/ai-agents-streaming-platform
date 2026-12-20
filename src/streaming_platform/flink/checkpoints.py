"""Apache Flink checkpoint inspection, timing metrics, and before/after count capture."""

import argparse
import json
import sys
from collections.abc import Callable, Sequence
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from urllib.parse import quote
from urllib.request import urlopen

from streaming_platform.flink.health import (
    FlinkHealthError,
    fetch_flink_json,
    find_target_job,
    resolve_flink_rest_url,
)


def _non_negative_int(value: Any, *, field_name: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise FlinkHealthError(f"Expected non-negative integer for {field_name}, got {value!r}")
    return value


def _optional_int(value: Any) -> int | None:
    if value is None or isinstance(value, bool) or not isinstance(value, int):
        return None
    return value


@dataclass(frozen=True)
class CheckpointMetricsSnapshot:
    """Typed summary of /jobs/:jobid/checkpoints REST response."""

    job_id: str
    total: int
    completed: int
    failed: int
    in_progress: int
    restored: int
    last_completed_id: int | None
    last_completed_duration_ms: int | None
    last_completed_size_bytes: int | None
    last_completed_timestamp_ms: int | None
    latest_external_path: str | None
    avg_duration_ms: float | None = None
    max_duration_ms: int | None = None
    p95_duration_ms: float | None = None
    avg_state_size_bytes: float | None = None
    max_state_size_bytes: int | None = None
    consecutive_failures: int = 0

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class JobCountsSnapshot:
    """Point-in-time record and checkpoint counts for a Flink job."""

    job_id: str
    job_name: str
    state: str
    checkpoints_completed: int
    checkpoints_failed: int
    checkpoints_restored: int
    vertices_read_records: int
    vertices_write_records: int
    captured_at_utc: str

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class BeforeAfterCounts:
    """Comparison of job record and checkpoint counts across a recovery event."""

    before: JobCountsSnapshot
    after: JobCountsSnapshot
    delta_checkpoints_completed: int
    delta_checkpoints_restored: int
    delta_vertices_read_records: int
    delta_vertices_write_records: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "before": self.before.to_dict(),
            "after": self.after.to_dict(),
            "delta_checkpoints_completed": self.delta_checkpoints_completed,
            "delta_checkpoints_restored": self.delta_checkpoints_restored,
            "delta_vertices_read_records": self.delta_vertices_read_records,
            "delta_vertices_write_records": self.delta_vertices_write_records,
        }


@dataclass(frozen=True)
class CheckpointAlertThresholds:
    """Validated rule thresholds for checkpoint health alerts."""

    max_consecutive_failures: int = 2
    max_duration_ms: int = 30_000
    max_stale_ms: int = 60_000

    def __post_init__(self) -> None:
        if isinstance(self.max_consecutive_failures, bool) or self.max_consecutive_failures < 1:
            raise ValueError("max_consecutive_failures must be >= 1")
        if isinstance(self.max_duration_ms, bool) or self.max_duration_ms < 1:
            raise ValueError("max_duration_ms must be >= 1")
        if isinstance(self.max_stale_ms, bool) or self.max_stale_ms < 1:
            raise ValueError("max_stale_ms must be >= 1")


@dataclass(frozen=True)
class CheckpointAlertEvaluation:
    """Deterministic alert evaluation result for a job's checkpoint health."""

    job_id: str
    triggered: bool
    severity: str
    reasons: tuple[str, ...]
    evidence: dict[str, Any]

    def to_dict(self) -> dict[str, Any]:
        return {
            "job_id": self.job_id,
            "triggered": self.triggered,
            "severity": self.severity,
            "reasons": list(self.reasons),
            "evidence": self.evidence,
        }


def _optional_float(value: Any) -> float | None:
    if value is None or isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    return float(value)


def _count_consecutive_failures(history: Any) -> int:
    if not isinstance(history, list):
        return 0
    consecutive = 0
    for item in history:
        if not isinstance(item, dict):
            continue
        status = item.get("status")
        if status == "FAILED":
            consecutive += 1
        elif status == "COMPLETED":
            break
    return consecutive


def parse_checkpoint_metrics(job_id: str, payload: dict[str, Any]) -> CheckpointMetricsSnapshot:
    """Parse Flink /jobs/:jobid/checkpoints JSON payload into a typed snapshot."""
    counts = payload.get("counts")
    if not isinstance(counts, dict):
        raise FlinkHealthError("Flink checkpoints payload missing 'counts' object")

    latest = payload.get("latest")
    completed_info = latest.get("completed") if isinstance(latest, dict) else None
    if not isinstance(completed_info, dict):
        completed_info = None

    summary = payload.get("summary")
    duration_summary = summary.get("end_to_end_duration") if isinstance(summary, dict) else None
    size_summary = summary.get("state_size") if isinstance(summary, dict) else None
    if not isinstance(duration_summary, dict):
        duration_summary = {}
    if not isinstance(size_summary, dict):
        size_summary = {}

    raw_external_path = (
        completed_info.get("external_path")
        if completed_info is not None and isinstance(completed_info.get("external_path"), str)
        else None
    )
    if raw_external_path is not None:
        cleaned_ext = raw_external_path.strip()
        # Flink uses sentinel strings such as "<checkpoint-not-externally-addressable>".
        external_path = cleaned_ext if cleaned_ext and not cleaned_ext.startswith("<") else None
    else:
        external_path = None

    return CheckpointMetricsSnapshot(
        job_id=job_id,
        total=_non_negative_int(counts.get("total"), field_name="counts.total"),
        completed=_non_negative_int(counts.get("completed"), field_name="counts.completed"),
        failed=_non_negative_int(counts.get("failed"), field_name="counts.failed"),
        in_progress=_non_negative_int(counts.get("in_progress"), field_name="counts.in_progress"),
        restored=_non_negative_int(counts.get("restored"), field_name="counts.restored"),
        last_completed_id=_optional_int(completed_info.get("id") if completed_info else None),
        last_completed_duration_ms=_optional_int(
            completed_info.get("end_to_end_duration") if completed_info else None
        ),
        last_completed_size_bytes=_optional_int(
            completed_info.get("state_size") if completed_info else None
        ),
        last_completed_timestamp_ms=_optional_int(
            completed_info.get("latest_ack_timestamp") if completed_info else None
        ),
        latest_external_path=external_path,
        avg_duration_ms=_optional_float(duration_summary.get("avg")),
        max_duration_ms=_optional_int(duration_summary.get("max")),
        p95_duration_ms=_optional_float(duration_summary.get("p95")),
        avg_state_size_bytes=_optional_float(size_summary.get("avg")),
        max_state_size_bytes=_optional_int(size_summary.get("max")),
        consecutive_failures=_count_consecutive_failures(payload.get("history")),
    )


def fetch_checkpoint_metrics(
    job_id: str,
    rest_url: str | None = None,
    *,
    timeout_s: float = 5.0,
    opener: Callable[..., Any] = urlopen,
) -> CheckpointMetricsSnapshot:
    """Query Flink /jobs/:jobid/checkpoints and return typed metrics."""
    cleaned_id = job_id.strip()
    if not cleaned_id:
        raise ValueError("job_id must not be empty")
    encoded_id = quote(cleaned_id, safe="")
    payload = fetch_flink_json(
        f"/jobs/{encoded_id}/checkpoints",
        rest_url,
        timeout_s=timeout_s,
        opener=opener,
    )
    return parse_checkpoint_metrics(cleaned_id, payload)


def capture_job_counts(
    job_id: str,
    rest_url: str | None = None,
    *,
    timeout_s: float = 5.0,
    opener: Callable[..., Any] = urlopen,
    checkpoints: CheckpointMetricsSnapshot | None = None,
) -> JobCountsSnapshot:
    """Capture current Flink vertex record counts and checkpoint counts for a job."""
    cleaned_id = job_id.strip()
    if not cleaned_id:
        raise ValueError("job_id must not be empty")
    encoded_id = quote(cleaned_id, safe="")

    job_payload = fetch_flink_json(
        f"/jobs/{encoded_id}",
        rest_url,
        timeout_s=timeout_s,
        opener=opener,
    )
    checkpoint_metrics = (
        checkpoints
        if checkpoints is not None
        else fetch_checkpoint_metrics(
            cleaned_id,
            rest_url,
            timeout_s=timeout_s,
            opener=opener,
        )
    )

    job_name = job_payload.get("name")
    state = job_payload.get("state")
    vertices = job_payload.get("vertices")
    if (
        not isinstance(job_name, str)
        or not isinstance(state, str)
        or not isinstance(vertices, list)
    ):
        raise FlinkHealthError("Flink /jobs/:jobid payload missing expected job metadata")

    read_records = 0
    write_records = 0
    for vertex in vertices:
        if not isinstance(vertex, dict):
            continue
        metrics = vertex.get("metrics")
        if not isinstance(metrics, dict):
            continue
        read_val = metrics.get("read-records", 0)
        write_val = metrics.get("write-records", 0)
        if isinstance(read_val, int) and not isinstance(read_val, bool):
            read_records += read_val
        if isinstance(write_val, int) and not isinstance(write_val, bool):
            write_records += write_val

    return JobCountsSnapshot(
        job_id=cleaned_id,
        job_name=job_name,
        state=state,
        checkpoints_completed=checkpoint_metrics.completed,
        checkpoints_failed=checkpoint_metrics.failed,
        checkpoints_restored=checkpoint_metrics.restored,
        vertices_read_records=read_records,
        vertices_write_records=write_records,
        captured_at_utc=datetime.now(UTC).isoformat(),
    )


def compare_before_after_counts(
    before: JobCountsSnapshot,
    after: JobCountsSnapshot,
) -> BeforeAfterCounts:
    """Compute deltas between before-failure and after-recovery snapshots."""
    if before.job_id != after.job_id:
        raise ValueError(f"Cannot compare different jobs: {before.job_id} vs {after.job_id}")
    return BeforeAfterCounts(
        before=before,
        after=after,
        delta_checkpoints_completed=after.checkpoints_completed - before.checkpoints_completed,
        delta_checkpoints_restored=after.checkpoints_restored - before.checkpoints_restored,
        delta_vertices_read_records=after.vertices_read_records - before.vertices_read_records,
        delta_vertices_write_records=after.vertices_write_records - before.vertices_write_records,
    )


def record_checkpoint_timing_metrics(
    job_id: str,
    rest_url: str | None = None,
    *,
    output_path: Path | None = None,
    timeout_s: float = 5.0,
    opener: Callable[..., Any] = urlopen,
    snapshot: CheckpointMetricsSnapshot | None = None,
) -> dict[str, Any]:
    """Fetch checkpoint timing metrics and optionally append an NDJSON record."""
    resolved_url = resolve_flink_rest_url(rest_url)
    metrics_snapshot = (
        snapshot
        if snapshot is not None
        else fetch_checkpoint_metrics(
            job_id,
            resolved_url,
            timeout_s=timeout_s,
            opener=opener,
        )
    )
    record: dict[str, Any] = {
        "recorded_at_utc": datetime.now(UTC).isoformat(),
        "rest_url": resolved_url,
        **metrics_snapshot.to_dict(),
    }
    if output_path is not None:
        if output_path.exists() and output_path.is_dir():
            raise ValueError(f"Output path must not be a directory: {output_path}")
        output_path.parent.mkdir(parents=True, exist_ok=True)
        with output_path.open("a", encoding="utf-8") as handle:
            handle.write(json.dumps(record) + "\n")
    return record


def evaluate_checkpoint_alert(
    snapshot: CheckpointMetricsSnapshot,
    *,
    thresholds: CheckpointAlertThresholds | None = None,
    now_ms: int | None = None,
    job_duration_ms: int | None = None,
) -> CheckpointAlertEvaluation:
    """Evaluate deterministic alert conditions for Flink checkpoint failures or stalls."""
    cfg = CheckpointAlertThresholds() if thresholds is None else thresholds
    current_ms = int(datetime.now(UTC).timestamp() * 1000) if now_ms is None else now_ms

    reasons: list[str] = []
    severity = "ok"

    def _escalate(level: str) -> None:
        nonlocal severity
        rank = {"ok": 0, "warning": 1, "critical": 2}
        if rank[level] > rank[severity]:
            severity = level

    if snapshot.consecutive_failures >= cfg.max_consecutive_failures:
        _escalate("critical")
        reasons.append(
            f"Consecutive checkpoint failures ({snapshot.consecutive_failures}) "
            f"reached threshold ({cfg.max_consecutive_failures})"
        )
    elif snapshot.failed > 0:
        _escalate("warning")
        reasons.append(f"Recorded {snapshot.failed} failed checkpoint(s)")

    if (
        snapshot.last_completed_duration_ms is not None
        and snapshot.last_completed_duration_ms > cfg.max_duration_ms
    ):
        _escalate("warning")
        reasons.append(
            f"Latest checkpoint duration ({snapshot.last_completed_duration_ms}ms) "
            f"exceeded {cfg.max_duration_ms}ms"
        )

    age_ms: int | None = None
    if snapshot.last_completed_timestamp_ms is not None:
        age_ms = max(0, current_ms - snapshot.last_completed_timestamp_ms)
        if age_ms > cfg.max_stale_ms:
            _escalate("critical")
            reasons.append(
                f"No completed checkpoint for {age_ms}ms (threshold {cfg.max_stale_ms}ms)"
            )
    elif (
        snapshot.completed == 0
        and job_duration_ms is not None
        and job_duration_ms > cfg.max_stale_ms
    ):
        age_ms = job_duration_ms
        _escalate("critical")
        reasons.append(
            f"No checkpoint completed after {job_duration_ms}ms (threshold {cfg.max_stale_ms}ms)"
        )

    return CheckpointAlertEvaluation(
        job_id=snapshot.job_id,
        triggered=bool(reasons),
        severity=severity,
        reasons=tuple(reasons),
        evidence={
            "completed": snapshot.completed,
            "failed": snapshot.failed,
            "consecutive_failures": snapshot.consecutive_failures,
            "last_completed_duration_ms": snapshot.last_completed_duration_ms,
            "checkpoint_age_ms": age_ms,
            "thresholds": asdict(cfg),
        },
    )


def _resolve_active_job_id(
    rest_url: str | None,
    *,
    job_id: str | None,
    job_name: str | None = None,
    timeout_s: float,
    opener: Callable[..., Any] = urlopen,
) -> str:
    if job_id is not None:
        if not job_id.strip():
            raise ValueError("job_id must not be empty")
        return job_id.strip()
    overview = fetch_flink_json("/jobs/overview", rest_url, timeout_s=timeout_s, opener=opener)
    target = find_target_job(overview, job_name=job_name)
    resolved = target.get("jid")
    if isinstance(resolved, str) and resolved:
        return resolved
    raise FlinkHealthError("No valid job ID found in /jobs/overview")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Record Apache Flink checkpoint timing metrics")
    parser.add_argument("--rest-url", default=None, help="Base Flink REST URL")
    parser.add_argument("--job-id", default=None, help="Flink job ID (defaults to active job)")
    parser.add_argument("--job-name", default=None, help="Target Flink job name")
    parser.add_argument(
        "--output",
        type=Path,
        default=None,
        help="Optional NDJSON file path to append recorded metrics",
    )
    parser.add_argument("--timeout", type=float, default=5.0, help="HTTP timeout in seconds")
    parser.add_argument(
        "--check-alert",
        action="store_true",
        help="Evaluate checkpoint alert thresholds and exit 1 if triggered",
    )
    parser.add_argument("--max-consecutive-failures", type=int, default=2)
    parser.add_argument("--max-duration-ms", type=int, default=30_000)
    parser.add_argument("--max-stale-ms", type=int, default=60_000)
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        target_job = _resolve_active_job_id(
            args.rest_url,
            job_id=args.job_id,
            job_name=args.job_name,
            timeout_s=args.timeout,
        )
        snapshot = fetch_checkpoint_metrics(target_job, args.rest_url, timeout_s=args.timeout)
        record = record_checkpoint_timing_metrics(
            target_job,
            args.rest_url,
            output_path=args.output,
            timeout_s=args.timeout,
            snapshot=snapshot,
        )
        if args.check_alert:
            thresholds = CheckpointAlertThresholds(
                max_consecutive_failures=args.max_consecutive_failures,
                max_duration_ms=args.max_duration_ms,
                max_stale_ms=args.max_stale_ms,
            )
            alert = evaluate_checkpoint_alert(snapshot, thresholds=thresholds)
            print(json.dumps({"status": "ok", "metrics": record, "alert": alert.to_dict()}))
            return 1 if alert.triggered else 0
    except (FlinkHealthError, ValueError, OSError) as exc:
        print(json.dumps({"status": "error", "error": str(exc)}), file=sys.stderr)
        return 1

    print(json.dumps({"status": "ok", "metrics": record}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
