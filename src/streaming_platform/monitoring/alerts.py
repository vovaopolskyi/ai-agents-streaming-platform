"""Deterministic rule-based pipeline alerts and deduplication."""

from dataclasses import asdict, dataclass, field
from typing import Any

from streaming_platform.flink.checkpoints import (
    CheckpointAlertThresholds,
    evaluate_checkpoint_alert,
)
from streaming_platform.monitoring.snapshot import PipelineMetricsSnapshot

VALID_SEVERITIES = ("info", "warning", "critical")


@dataclass(frozen=True)
class AlertRuleThresholds:
    """Validated thresholds for latency, checkpoint, and job-health alert rules."""

    warning_lag_records: int = 500
    critical_lag_records: int = 5_000
    warning_backpressure_ratio: float = 0.30
    critical_backpressure_ratio: float = 0.70
    warning_busy_ratio: float = 0.80
    checkpoint: CheckpointAlertThresholds = field(default_factory=CheckpointAlertThresholds)
    max_exception_count: int = 3
    dedupe_window_s: float = 300.0

    def __post_init__(self) -> None:
        if self.warning_lag_records < 1:
            raise ValueError("warning_lag_records must be >= 1")
        if self.critical_lag_records < self.warning_lag_records:
            raise ValueError("critical_lag_records must be >= warning_lag_records")
        if not 0.0 < self.warning_backpressure_ratio <= 1.0:
            raise ValueError("warning_backpressure_ratio must be in (0, 1]")
        if not self.warning_backpressure_ratio <= self.critical_backpressure_ratio <= 1.0:
            raise ValueError(
                "critical_backpressure_ratio must be in [warning_backpressure_ratio, 1]"
            )
        if not 0.0 < self.warning_busy_ratio <= 1.0:
            raise ValueError("warning_busy_ratio must be in (0, 1]")
        if self.max_exception_count < 1:
            raise ValueError("max_exception_count must be >= 1")
        if self.dedupe_window_s < 0:
            raise ValueError("dedupe_window_s must be >= 0")


@dataclass(frozen=True)
class AlertEvent:
    """Structured alert emitted by a deterministic monitoring rule."""

    rule_id: str
    dedupe_key: str
    severity: str
    title: str
    message: str
    evidence: dict[str, Any]
    observed_at_utc: str

    def __post_init__(self) -> None:
        if self.severity not in VALID_SEVERITIES:
            raise ValueError(f"Unsupported severity {self.severity!r}")

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def evaluate_latency_alerts(
    snapshot: PipelineMetricsSnapshot,
    thresholds: AlertRuleThresholds | None = None,
) -> list[AlertEvent]:
    """Evaluate consumer-lag and Flink backpressure/busy latency rules."""
    cfg = AlertRuleThresholds() if thresholds is None else thresholds
    alerts: list[AlertEvent] = []
    job_id = snapshot.job_health.job_id

    if snapshot.kafka_lag is not None:
        lag = snapshot.kafka_lag.total_lag
        if lag >= cfg.critical_lag_records:
            alerts.append(
                AlertEvent(
                    rule_id="latency.kafka_lag",
                    dedupe_key=f"latency.kafka_lag:{snapshot.kafka_lag.topic}:{snapshot.kafka_lag.group_id}",
                    severity="critical",
                    title="Critical Kafka consumer lag",
                    message=(
                        f"Kafka consumer lag on {snapshot.kafka_lag.topic} "
                        f"reached {lag} records (critical >= {cfg.critical_lag_records})"
                    ),
                    evidence={
                        "topic": snapshot.kafka_lag.topic,
                        "group_id": snapshot.kafka_lag.group_id,
                        "total_lag": lag,
                        "threshold": cfg.critical_lag_records,
                    },
                    observed_at_utc=snapshot.captured_at_utc,
                )
            )
        elif lag >= cfg.warning_lag_records:
            alerts.append(
                AlertEvent(
                    rule_id="latency.kafka_lag",
                    dedupe_key=f"latency.kafka_lag:{snapshot.kafka_lag.topic}:{snapshot.kafka_lag.group_id}",
                    severity="warning",
                    title="Elevated Kafka consumer lag",
                    message=(
                        f"Kafka consumer lag on {snapshot.kafka_lag.topic} "
                        f"reached {lag} records (warning >= {cfg.warning_lag_records})"
                    ),
                    evidence={
                        "topic": snapshot.kafka_lag.topic,
                        "group_id": snapshot.kafka_lag.group_id,
                        "total_lag": lag,
                        "threshold": cfg.warning_lag_records,
                    },
                    observed_at_utc=snapshot.captured_at_utc,
                )
            )

    bp = snapshot.backpressure
    bp_ratio = bp.max_backpressure_ratio
    busy_ratio = bp.max_busy_ratio
    if bp.overall_level == "high" or (
        bp_ratio is not None and bp_ratio >= cfg.critical_backpressure_ratio
    ):
        alerts.append(
            AlertEvent(
                rule_id="latency.flink_backpressure",
                dedupe_key=f"latency.flink_backpressure:{job_id}",
                severity="critical",
                title="Critical Flink operator backpressure",
                message=(
                    f"Job {job_id} backpressure level={bp.overall_level}, "
                    f"max_backpressure_ratio={bp_ratio}"
                ),
                evidence={
                    "job_id": job_id,
                    "overall_level": bp.overall_level,
                    "max_backpressure_ratio": bp_ratio,
                    "max_busy_ratio": busy_ratio,
                },
                observed_at_utc=snapshot.captured_at_utc,
            )
        )
    elif (
        bp.overall_level == "low"
        or (bp_ratio is not None and bp_ratio >= cfg.warning_backpressure_ratio)
        or (busy_ratio is not None and busy_ratio >= cfg.warning_busy_ratio)
    ):
        alerts.append(
            AlertEvent(
                rule_id="latency.flink_backpressure",
                dedupe_key=f"latency.flink_backpressure:{job_id}",
                severity="warning",
                title="Elevated Flink busy or backpressure ratio",
                message=(
                    f"Job {job_id} level={bp.overall_level}, "
                    f"busy_ratio={busy_ratio}, backpressure_ratio={bp_ratio}"
                ),
                evidence={
                    "job_id": job_id,
                    "overall_level": bp.overall_level,
                    "max_backpressure_ratio": bp_ratio,
                    "max_busy_ratio": busy_ratio,
                },
                observed_at_utc=snapshot.captured_at_utc,
            )
        )

    return alerts


def evaluate_checkpoint_alerts(
    snapshot: PipelineMetricsSnapshot,
    thresholds: AlertRuleThresholds | None = None,
) -> list[AlertEvent]:
    """Evaluate checkpoint health alert rules using CheckpointAlertThresholds."""
    cfg = AlertRuleThresholds() if thresholds is None else thresholds
    chk = snapshot.checkpoints.snapshot
    now_ms: int | None = None
    if (
        chk.last_completed_timestamp_ms is not None
        and snapshot.checkpoints.checkpoint_age_ms is not None
    ):
        now_ms = chk.last_completed_timestamp_ms + snapshot.checkpoints.checkpoint_age_ms

    evaluation = evaluate_checkpoint_alert(chk, thresholds=cfg.checkpoint, now_ms=now_ms)
    if not evaluation.triggered:
        return []

    return [
        AlertEvent(
            rule_id="checkpoint.health",
            dedupe_key=f"checkpoint.health:{snapshot.job_health.job_id}",
            severity=evaluation.severity,
            title="Flink checkpoint health degraded",
            message="; ".join(evaluation.reasons),
            evidence=evaluation.evidence,
            observed_at_utc=snapshot.captured_at_utc,
        )
    ]


def evaluate_job_health_alerts(
    snapshot: PipelineMetricsSnapshot,
    thresholds: AlertRuleThresholds | None = None,
) -> list[AlertEvent]:
    """Evaluate failed, restarting, missing-TaskManager, and exception-burst rules."""
    cfg = AlertRuleThresholds() if thresholds is None else thresholds
    job = snapshot.job_health
    cluster = snapshot.cluster
    alerts: list[AlertEvent] = []

    if job.state in {"FAILED", "FAILING"} or cluster.jobs_failed > 0:
        alerts.append(
            AlertEvent(
                rule_id="job.failed",
                dedupe_key=f"job.failed:{job.job_id}",
                severity="critical",
                title="Flink job failed",
                message=(
                    f"Job {job.job_name} ({job.job_id}) state={job.state}, "
                    f"cluster jobs_failed={cluster.jobs_failed}"
                    + (f": {job.root_exception}" if job.root_exception else "")
                ),
                evidence={
                    "job_id": job.job_id,
                    "job_name": job.job_name,
                    "state": job.state,
                    "cluster_jobs_failed": cluster.jobs_failed,
                    "root_exception": job.root_exception,
                },
                observed_at_utc=snapshot.captured_at_utc,
            )
        )
    elif job.state in {"RESTARTING", "CANCELED", "CANCELING"}:
        alerts.append(
            AlertEvent(
                rule_id="job.unhealthy_state",
                dedupe_key=f"job.unhealthy_state:{job.job_id}",
                severity="warning",
                title="Flink job is not in RUNNING state",
                message=f"Job {job.job_name} ({job.job_id}) entered state={job.state}",
                evidence={"job_id": job.job_id, "job_name": job.job_name, "state": job.state},
                observed_at_utc=snapshot.captured_at_utc,
            )
        )

    if cluster.taskmanagers < 1:
        alerts.append(
            AlertEvent(
                rule_id="cluster.no_taskmanagers",
                dedupe_key="cluster.no_taskmanagers",
                severity="critical",
                title="No Flink TaskManagers registered",
                message="Flink cluster reports 0 registered TaskManagers",
                evidence={"taskmanagers": cluster.taskmanagers, "slots_total": cluster.slots_total},
                observed_at_utc=snapshot.captured_at_utc,
            )
        )

    if job.state == "RUNNING" and job.exception_count >= cfg.max_exception_count:
        alerts.append(
            AlertEvent(
                rule_id="job.exception_burst",
                dedupe_key=f"job.exception_burst:{job.job_id}",
                severity="warning",
                title="Repeated Flink job exceptions",
                message=(
                    f"Job {job.job_id} recorded {job.exception_count} exceptions "
                    f"(threshold {cfg.max_exception_count})"
                ),
                evidence={
                    "job_id": job.job_id,
                    "exception_count": job.exception_count,
                    "root_exception": job.root_exception,
                },
                observed_at_utc=snapshot.captured_at_utc,
            )
        )

    return alerts


def evaluate_all_alerts(
    snapshot: PipelineMetricsSnapshot,
    thresholds: AlertRuleThresholds | None = None,
) -> list[AlertEvent]:
    """Evaluate all latency, checkpoint, and job-health alert rules."""
    return [
        *evaluate_job_health_alerts(snapshot, thresholds=thresholds),
        *evaluate_checkpoint_alerts(snapshot, thresholds=thresholds),
        *evaluate_latency_alerts(snapshot, thresholds=thresholds),
    ]
