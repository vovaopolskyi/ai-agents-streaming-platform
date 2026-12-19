import pytest

from streaming_platform.flink.checkpoints import CheckpointMetricsSnapshot
from streaming_platform.flink.health import FlinkClusterOverview
from streaming_platform.monitoring.alerts import (
    AlertRuleThresholds,
    evaluate_all_alerts,
    evaluate_checkpoint_alerts,
    evaluate_job_health_alerts,
    evaluate_latency_alerts,
)
from streaming_platform.monitoring.flink_metrics import (
    BackpressureSummary,
    CheckpointHealthMetrics,
    JobHealthStatus,
)
from streaming_platform.monitoring.kafka_lag import ConsumerLagSnapshot, PartitionLag
from streaming_platform.monitoring.snapshot import PipelineMetricsSnapshot


def _make_snapshot(
    *,
    job_state: str = "RUNNING",
    taskmanagers: int = 1,
    jobs_failed: int = 0,
    exception_count: int = 0,
    root_exception: str | None = None,
    lag: int = 0,
    bp_level: str = "ok",
    bp_ratio: float | None = 0.0,
    busy_ratio: float | None = 0.1,
    completed_chk: int = 3,
    failed_chk: int = 0,
    consecutive_chk_failures: int = 0,
    chk_duration_ms: int | None = 120,
    chk_age_ms: int | None = 5_000,
) -> PipelineMetricsSnapshot:
    chk_snapshot = CheckpointMetricsSnapshot(
        job_id="job-1",
        total=completed_chk + failed_chk,
        completed=completed_chk,
        failed=failed_chk,
        in_progress=0,
        restored=0,
        last_completed_id=completed_chk if completed_chk else None,
        last_completed_duration_ms=chk_duration_ms,
        last_completed_size_bytes=2048,
        last_completed_timestamp_ms=1_000_000,
        latest_external_path="file:/opt/flink/checkpoints/checkpoints/job-1/chk-3",
        consecutive_failures=consecutive_chk_failures,
    )
    return PipelineMetricsSnapshot(
        schema_version="1.0",
        captured_at_utc="2026-12-01T10:00:00+00:00",
        cluster=FlinkClusterOverview(
            flink_version="1.20.1",
            taskmanagers=taskmanagers,
            slots_total=2,
            slots_available=1,
            jobs_running=1 if job_state == "RUNNING" else 0,
            jobs_finished=0,
            jobs_failed=jobs_failed,
        ),
        job_health=JobHealthStatus(
            job_id="job-1",
            job_name="streaming-platform-initial-job",
            state=job_state,
            start_time_ms=900_000,
            end_time_ms=-1,
            duration_ms=100_000,
            exception_count=exception_count,
            root_exception=root_exception,
            task_status_counts={job_state: 1},
        ),
        checkpoints=CheckpointHealthMetrics(
            snapshot=chk_snapshot,
            checkpoint_age_ms=chk_age_ms,
            failure_rate=0.0,
            has_external_checkpoint=True,
        ),
        backpressure=BackpressureSummary(
            job_id="job-1",
            overall_level=bp_level,
            max_busy_ratio=busy_ratio,
            max_backpressure_ratio=bp_ratio,
            min_idle_ratio=0.9,
            vertices=(),
        ),
        kafka_lag=ConsumerLagSnapshot(
            bootstrap_servers="127.0.0.1:9092",
            group_id="flink-sql-initial",
            topic="events.raw",
            total_lag=lag,
            partitions=(
                PartitionLag(
                    topic="events.raw",
                    partition=0,
                    committed_offset=10,
                    low_watermark=0,
                    high_watermark=10 + lag,
                    lag=lag,
                ),
            ),
            observed_at_utc="2026-12-01T10:00:00+00:00",
        ),
    )


def test_evaluate_latency_alerts_fires_on_lag_and_backpressure():
    assert evaluate_latency_alerts(_make_snapshot()) == []

    warn_alerts = evaluate_latency_alerts(_make_snapshot(lag=600, busy_ratio=0.85))
    assert [(a.rule_id, a.severity) for a in warn_alerts] == [
        ("latency.kafka_lag", "warning"),
        ("latency.flink_backpressure", "warning"),
    ]

    crit_alerts = evaluate_latency_alerts(_make_snapshot(lag=6_000, bp_level="high", bp_ratio=0.8))
    assert [(a.rule_id, a.severity) for a in crit_alerts] == [
        ("latency.kafka_lag", "critical"),
        ("latency.flink_backpressure", "critical"),
    ]


def test_alert_rule_thresholds_validate_ranges():
    with pytest.raises(ValueError, match="critical_lag_records"):
        AlertRuleThresholds(warning_lag_records=100, critical_lag_records=50)


def test_evaluate_checkpoint_alerts_bridges_checkpoint_evaluator():
    assert evaluate_checkpoint_alerts(_make_snapshot()) == []

    alerts = evaluate_checkpoint_alerts(
        _make_snapshot(
            failed_chk=2,
            consecutive_chk_failures=2,
            chk_duration_ms=45_000,
            chk_age_ms=90_000,
        )
    )
    assert len(alerts) == 1
    assert alerts[0].rule_id == "checkpoint.health"
    assert alerts[0].severity == "critical"
    assert "Consecutive checkpoint failures" in alerts[0].message


def test_evaluate_job_health_alerts_detects_failed_restarting_and_exception_burst():
    assert evaluate_job_health_alerts(_make_snapshot()) == []

    failed = evaluate_job_health_alerts(
        _make_snapshot(
            job_state="FAILED",
            jobs_failed=1,
            taskmanagers=0,
            root_exception="org.apache.kafka.common.errors.TimeoutException",
        )
    )
    assert [(a.rule_id, a.severity) for a in failed] == [
        ("job.failed", "critical"),
        ("cluster.no_taskmanagers", "critical"),
    ]

    restarting = evaluate_job_health_alerts(_make_snapshot(job_state="RESTARTING"))
    assert [(a.rule_id, a.severity) for a in restarting] == [("job.unhealthy_state", "warning")]

    burst = evaluate_all_alerts(_make_snapshot(exception_count=4))
    assert [(a.rule_id, a.severity) for a in burst] == [("job.exception_burst", "warning")]
