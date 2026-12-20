"""Deterministic rule-based pipeline alerts and deduplication."""

import argparse
import json
import math
import sys
import time
from collections.abc import Sequence
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any

from streaming_platform.flink.checkpoints import (
    CheckpointAlertThresholds,
    evaluate_checkpoint_alert,
)
from streaming_platform.flink.health import DEFAULT_FLINK_JOB_NAME, FlinkHealthError
from streaming_platform.monitoring.kafka_lag import KafkaLagError
from streaming_platform.monitoring.snapshot import PipelineMetricsSnapshot, collect_metrics_snapshot

VALID_SEVERITIES = ("info", "warning", "critical")
_SEVERITY_RANK = {"info": 0, "warning": 1, "critical": 2}


def _is_finite_number(value: Any) -> bool:
    return not isinstance(value, bool) and isinstance(value, (int, float)) and math.isfinite(value)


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
        if isinstance(self.warning_lag_records, bool) or self.warning_lag_records < 1:
            raise ValueError("warning_lag_records must be >= 1")
        if (
            isinstance(self.critical_lag_records, bool)
            or self.critical_lag_records < self.warning_lag_records
        ):
            raise ValueError("critical_lag_records must be >= warning_lag_records")
        if (
            not _is_finite_number(self.warning_backpressure_ratio)
            or not 0.0 < self.warning_backpressure_ratio <= 1.0
        ):
            raise ValueError("warning_backpressure_ratio must be in (0, 1]")
        if (
            not _is_finite_number(self.critical_backpressure_ratio)
            or not self.warning_backpressure_ratio <= self.critical_backpressure_ratio <= 1.0
        ):
            raise ValueError(
                "critical_backpressure_ratio must be in [warning_backpressure_ratio, 1]"
            )
        if (
            not _is_finite_number(self.warning_busy_ratio)
            or not 0.0 < self.warning_busy_ratio <= 1.0
        ):
            raise ValueError("warning_busy_ratio must be in (0, 1]")
        if isinstance(self.max_exception_count, bool) or self.max_exception_count < 1:
            raise ValueError("max_exception_count must be >= 1")
        if not _is_finite_number(self.dedupe_window_s) or self.dedupe_window_s < 0:
            raise ValueError("dedupe_window_s must be a non-negative finite number")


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

    evaluation = evaluate_checkpoint_alert(
        chk,
        thresholds=cfg.checkpoint,
        now_ms=now_ms,
        job_duration_ms=snapshot.job_health.duration_ms,
    )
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

    if job.state in {"FAILED", "FAILING"}:
        alerts.append(
            AlertEvent(
                rule_id="job.failed",
                dedupe_key=f"job.failed:{job.job_id}",
                severity="critical",
                title="Flink job failed",
                message=(
                    f"Job {job.job_name} ({job.job_id}) state={job.state}"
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
    elif job.state != "RUNNING":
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

    if cluster.jobs_failed > 0 and job.state not in {"FAILED", "FAILING"}:
        alerts.append(
            AlertEvent(
                rule_id="cluster.historical_failed_jobs",
                dedupe_key="cluster.historical_failed_jobs",
                severity="warning",
                title="Flink cluster reports historical failed job(s)",
                message=(
                    f"Flink cluster reports {cluster.jobs_failed} failed job(s) in history "
                    f"(active job {job.job_id} state={job.state})"
                ),
                evidence={
                    "cluster_jobs_failed": cluster.jobs_failed,
                    "active_job_id": job.job_id,
                    "active_job_state": job.state,
                },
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


class AlertDeduplicator:
    """Suppress repeated alerts within a cooldown window unless severity escalates."""

    def __init__(self, *, cooldown_s: float = 300.0, state_path: Path | None = None) -> None:
        if not _is_finite_number(cooldown_s) or cooldown_s < 0:
            raise ValueError("cooldown_s must be a non-negative finite number")
        if state_path is not None and state_path.exists() and state_path.is_dir():
            raise ValueError(
                f"Alert deduplication state path must not be a directory: {state_path}"
            )
        self.cooldown_s = cooldown_s
        self.state_path = state_path
        self._active: dict[str, tuple[float, str]] = {}
        if state_path is not None and state_path.is_file():
            self._load_state(state_path)

    def _load_state(self, path: Path) -> None:
        try:
            raw = json.loads(path.read_text(encoding="utf-8"))
        except json.JSONDecodeError as exc:
            raise ValueError(f"Corrupted alert deduplication state file {path}: {exc.msg}") from exc
        if not isinstance(raw, dict):
            raise ValueError(f"Alert deduplication state file {path} must contain a JSON object")
        for key, value in raw.items():
            if (
                not isinstance(key, str)
                or not isinstance(value, dict)
                or not _is_finite_number(value.get("emitted_at"))
                or value.get("severity") not in _SEVERITY_RANK
            ):
                raise ValueError(f"Invalid alert deduplication entry {key!r} in state file {path}")
            self._active[key] = (float(value["emitted_at"]), str(value["severity"]))

    def _save_state(self) -> None:
        if self.state_path is None:
            return
        self.state_path.parent.mkdir(parents=True, exist_ok=True)
        serialized = {
            key: {"emitted_at": ts, "severity": sev} for key, (ts, sev) in self._active.items()
        }
        self.state_path.write_text(json.dumps(serialized, indent=2), encoding="utf-8")

    def filter_alerts(
        self,
        alerts: Sequence[AlertEvent],
        *,
        now_s: float | None = None,
    ) -> tuple[list[AlertEvent], list[AlertEvent]]:
        """Partition alerts into (emitted, suppressed) and clear resolved keys."""
        current_s = time.time() if now_s is None else now_s
        current_keys = {alert.dedupe_key for alert in alerts}

        # Drop resolved keys so a subsequent recurrence fires immediately.
        for resolved_key in list(self._active):
            if resolved_key not in current_keys:
                del self._active[resolved_key]

        emitted: list[AlertEvent] = []
        suppressed: list[AlertEvent] = []

        for alert in alerts:
            prev = self._active.get(alert.dedupe_key)
            if prev is None:
                emitted.append(alert)
                self._active[alert.dedupe_key] = (current_s, alert.severity)
                continue

            prev_ts, prev_severity = prev
            cooldown_expired = (current_s - prev_ts) >= self.cooldown_s
            escalated = _SEVERITY_RANK[alert.severity] > _SEVERITY_RANK[prev_severity]
            if cooldown_expired or escalated:
                emitted.append(alert)
                self._active[alert.dedupe_key] = (current_s, alert.severity)
            else:
                suppressed.append(alert)

        self._save_state()
        return emitted, suppressed


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Evaluate pipeline alerts with deduplication")
    parser.add_argument("--rest-url", default=None, help="Base Flink REST URL")
    parser.add_argument("--job-id", default=None, help="Explicit Flink job ID")
    parser.add_argument("--job-name", default=DEFAULT_FLINK_JOB_NAME, help="Target Flink job name")
    parser.add_argument("--bootstrap-servers", default=None, help="Kafka bootstrap servers")
    parser.add_argument(
        "--topic",
        default=None,
        help="Kafka topic (defaults to KAFKA_RAW_TOPIC or events.raw)",
    )
    parser.add_argument(
        "--group-id",
        default=None,
        help="Kafka consumer group ID (defaults to FLINK_KAFKA_GROUP_ID or flink-sql-initial)",
    )
    parser.add_argument("--skip-kafka", action="store_true", help="Evaluate Flink rules only")
    parser.add_argument("--cooldown-s", type=float, default=300.0, help="Alert dedupe window (s)")
    parser.add_argument("--state-file", type=Path, default=None, help="Optional dedupe state JSON")
    parser.add_argument("--warning-lag", type=int, default=500, help="Warning Kafka lag threshold")
    parser.add_argument("--critical-lag", type=int, default=5_000, help="Critical lag threshold")
    parser.add_argument("--max-consecutive-failures", type=int, default=2)
    parser.add_argument("--max-duration-ms", type=int, default=30_000)
    parser.add_argument("--max-stale-ms", type=int, default=60_000)
    parser.add_argument(
        "--fail-on-alert",
        action="store_true",
        help="Exit non-zero when one or more non-suppressed alerts fire",
    )
    parser.add_argument("--timeout", type=float, default=5.0, help="Network timeout in seconds")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        thresholds = AlertRuleThresholds(
            warning_lag_records=args.warning_lag,
            critical_lag_records=args.critical_lag,
            checkpoint=CheckpointAlertThresholds(
                max_consecutive_failures=args.max_consecutive_failures,
                max_duration_ms=args.max_duration_ms,
                max_stale_ms=args.max_stale_ms,
            ),
            dedupe_window_s=args.cooldown_s,
        )
        snapshot = collect_metrics_snapshot(
            rest_url=args.rest_url,
            job_id=args.job_id,
            job_name=args.job_name,
            bootstrap_servers=args.bootstrap_servers,
            topic=args.topic,
            group_id=args.group_id,
            skip_kafka=args.skip_kafka,
            timeout_s=args.timeout,
        )
        raw_alerts = evaluate_all_alerts(snapshot, thresholds=thresholds)
        deduplicator = AlertDeduplicator(cooldown_s=args.cooldown_s, state_path=args.state_file)
        emitted, suppressed = deduplicator.filter_alerts(raw_alerts)
    except (FlinkHealthError, KafkaLagError, ValueError, OSError) as exc:
        print(json.dumps({"status": "error", "error": str(exc)}), file=sys.stderr)
        return 1

    output = {
        "status": "alert" if emitted else "ok",
        "observed_at_utc": snapshot.captured_at_utc,
        "emitted_count": len(emitted),
        "suppressed_count": len(suppressed),
        "emitted": [alert.to_dict() for alert in emitted],
        "suppressed": [alert.to_dict() for alert in suppressed],
    }
    print(json.dumps(output))
    if args.fail_on_alert and emitted:
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
