"""Read-only Flink job, checkpoint, and backpressure/busy metric collectors."""

from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from typing import Any

from streaming_platform.flink.checkpoints import (
    CheckpointMetricsSnapshot,
    parse_checkpoint_metrics,
)
from streaming_platform.flink.health import FlinkHealthError
from streaming_platform.flink.recovery import DEFAULT_JOB_NAME, find_target_job
from streaming_platform.flink.rest_client import FlinkRestClient


def _optional_int(value: Any) -> int | None:
    if value is None or isinstance(value, bool) or not isinstance(value, int):
        return None
    return value


def _extract_exception_summary(exc_payload: dict[str, Any]) -> tuple[int, str | None]:
    root = exc_payload.get("root-exception")
    root_text = root.strip() if isinstance(root, str) and root.strip() else None

    history = exc_payload.get("exceptionHistory")
    if isinstance(history, dict) and isinstance(history.get("entries"), list):
        entries = history["entries"]
        if root_text is None and entries and isinstance(entries[0], dict):
            stack = entries[0].get("stacktrace") or entries[0].get("exceptionName")
            if isinstance(stack, str) and stack.strip():
                root_text = stack.strip().splitlines()[0]
        return len(entries), root_text

    all_exceptions = exc_payload.get("all-exceptions")
    if isinstance(all_exceptions, list):
        return len(all_exceptions), root_text

    return (1 if root_text else 0), root_text


@dataclass(frozen=True)
class JobHealthStatus:
    """Typed health snapshot of a target Flink job."""

    job_id: str
    job_name: str
    state: str
    start_time_ms: int | None
    end_time_ms: int | None
    duration_ms: int | None
    exception_count: int
    root_exception: str | None
    task_status_counts: dict[str, int]

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def read_job_health(
    client: FlinkRestClient,
    *,
    job_id: str | None = None,
    job_name: str | None = DEFAULT_JOB_NAME,
) -> JobHealthStatus:
    """Read job state, durations, task status counts, and exceptions from Flink REST."""
    jobs = client.list_jobs()
    target = find_target_job({"jobs": jobs}, job_id=job_id, job_name=job_name)
    resolved_jid = target.get("jid")
    if not isinstance(resolved_jid, str) or not resolved_jid:
        raise FlinkHealthError("Matched Flink job entry missing 'jid'")

    details = client.get_job_details(resolved_jid)
    name = details.get("name") or target.get("name")
    state = details.get("state") or target.get("state")
    if not isinstance(name, str) or not isinstance(state, str):
        raise FlinkHealthError(f"Job {resolved_jid} details missing 'name' or 'state'")

    raw_counts = details.get("status-counts")
    task_counts: dict[str, int] = {}
    if isinstance(raw_counts, dict):
        for key, val in raw_counts.items():
            if isinstance(key, str) and isinstance(val, int) and not isinstance(val, bool):
                task_counts[key] = val

    exceptions_payload = client.get_job_exceptions(resolved_jid)
    exception_count, root_exception = _extract_exception_summary(exceptions_payload)

    return JobHealthStatus(
        job_id=resolved_jid,
        job_name=name,
        state=state,
        start_time_ms=_optional_int(details.get("start-time")),
        end_time_ms=_optional_int(details.get("end-time")),
        duration_ms=_optional_int(details.get("duration")),
        exception_count=exception_count,
        root_exception=root_exception,
        task_status_counts=task_counts,
    )


@dataclass(frozen=True)
class CheckpointHealthMetrics:
    """Normalized checkpoint health metrics derived from Flink REST checkpoints data."""

    snapshot: CheckpointMetricsSnapshot
    checkpoint_age_ms: int | None
    failure_rate: float
    has_external_checkpoint: bool

    def to_dict(self) -> dict[str, Any]:
        return {
            **self.snapshot.to_dict(),
            "checkpoint_age_ms": self.checkpoint_age_ms,
            "failure_rate": self.failure_rate,
            "has_external_checkpoint": self.has_external_checkpoint,
        }


def read_checkpoint_health(
    client: FlinkRestClient,
    job_id: str,
    *,
    now_ms: int | None = None,
) -> CheckpointHealthMetrics:
    """Read and normalize checkpoint health metrics for a Flink job."""
    payload = client.get_job_checkpoints(job_id)
    snapshot = parse_checkpoint_metrics(job_id, payload)
    current_ms = int(datetime.now(UTC).timestamp() * 1000) if now_ms is None else now_ms

    age_ms: int | None = None
    if snapshot.last_completed_timestamp_ms is not None:
        age_ms = max(0, current_ms - snapshot.last_completed_timestamp_ms)

    terminal_attempts = snapshot.completed + snapshot.failed
    failure_rate = (snapshot.failed / terminal_attempts) if terminal_attempts > 0 else 0.0

    return CheckpointHealthMetrics(
        snapshot=snapshot,
        checkpoint_age_ms=age_ms,
        failure_rate=round(failure_rate, 6),
        has_external_checkpoint=bool(snapshot.latest_external_path),
    )
