"""Apache Flink checkpoint inspection and before/after count capture."""

from collections.abc import Callable
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from typing import Any
from urllib.request import urlopen

from streaming_platform.flink.health import FlinkHealthError, fetch_flink_json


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


def parse_checkpoint_metrics(job_id: str, payload: dict[str, Any]) -> CheckpointMetricsSnapshot:
    """Parse Flink /jobs/:jobid/checkpoints JSON payload into a typed snapshot."""
    counts = payload.get("counts")
    if not isinstance(counts, dict):
        raise FlinkHealthError("Flink checkpoints payload missing 'counts' object")

    latest = payload.get("latest")
    completed_info = latest.get("completed") if isinstance(latest, dict) else None
    if not isinstance(completed_info, dict):
        completed_info = None

    external_path = (
        completed_info.get("external_path")
        if completed_info is not None and isinstance(completed_info.get("external_path"), str)
        else None
    )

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
    )


def fetch_checkpoint_metrics(
    job_id: str,
    rest_url: str | None = None,
    *,
    timeout_s: float = 5.0,
    opener: Callable[..., Any] = urlopen,
) -> CheckpointMetricsSnapshot:
    """Query Flink /jobs/:jobid/checkpoints and return typed metrics."""
    if not job_id.strip():
        raise ValueError("job_id must not be empty")
    payload = fetch_flink_json(
        f"/jobs/{job_id}/checkpoints",
        rest_url,
        timeout_s=timeout_s,
        opener=opener,
    )
    return parse_checkpoint_metrics(job_id, payload)


def capture_job_counts(
    job_id: str,
    rest_url: str | None = None,
    *,
    timeout_s: float = 5.0,
    opener: Callable[..., Any] = urlopen,
) -> JobCountsSnapshot:
    """Capture current Flink vertex record counts and checkpoint counts for a job."""
    if not job_id.strip():
        raise ValueError("job_id must not be empty")

    job_payload = fetch_flink_json(
        f"/jobs/{job_id}",
        rest_url,
        timeout_s=timeout_s,
        opener=opener,
    )
    checkpoints = fetch_checkpoint_metrics(
        job_id,
        rest_url,
        timeout_s=timeout_s,
        opener=opener,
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
        job_id=job_id,
        job_name=job_name,
        state=state,
        checkpoints_completed=checkpoints.completed,
        checkpoints_failed=checkpoints.failed,
        checkpoints_restored=checkpoints.restored,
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
