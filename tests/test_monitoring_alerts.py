import json

import pytest

from streaming_platform.flink.checkpoints import CheckpointMetricsSnapshot
from streaming_platform.flink.health import FlinkClusterOverview
from streaming_platform.monitoring import alerts as alerts_mod
from streaming_platform.monitoring.alerts import (
    AlertDeduplicator,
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


def test_alert_deduplicator_suppresses_repeats_escalates_and_persists(tmp_path):
    state_file = tmp_path / "alert_state.json"
    deduper = AlertDeduplicator(cooldown_s=300.0, state_path=state_file)

    warn_alerts = evaluate_latency_alerts(_make_snapshot(lag=600))
    emitted, suppressed = deduper.filter_alerts(warn_alerts, now_s=1000.0)
    assert len(emitted) == 1 and suppressed == []

    # Same severity inside cooldown is suppressed (reloaded from persisted state).
    reloaded = AlertDeduplicator(cooldown_s=300.0, state_path=state_file)
    emitted_2, suppressed_2 = reloaded.filter_alerts(warn_alerts, now_s=1100.0)
    assert emitted_2 == [] and len(suppressed_2) == 1

    # Severity escalation bypasses cooldown immediately.
    crit_alerts = evaluate_latency_alerts(_make_snapshot(lag=6_000))
    emitted_3, suppressed_3 = reloaded.filter_alerts(crit_alerts, now_s=1120.0)
    assert len(emitted_3) == 1 and suppressed_3 == []

    # Resolution clears active key so returning later fires again immediately.
    reloaded.filter_alerts([], now_s=1130.0)
    emitted_4, _ = reloaded.filter_alerts(warn_alerts, now_s=1140.0)
    assert len(emitted_4) == 1


def test_alerts_cli_supports_fail_on_alert_and_stdout_json(monkeypatch, capsys):
    monkeypatch.setattr(
        alerts_mod,
        "collect_metrics_snapshot",
        lambda **kwargs: _make_snapshot(lag=600),
    )

    code = alerts_mod.main(["--skip-kafka", "--fail-on-alert"])
    payload = json.loads(capsys.readouterr().out)

    assert code == 1
    assert payload["status"] == "alert"
    assert payload["emitted_count"] == 1
    assert payload["emitted"][0]["rule_id"] == "latency.kafka_lag"


def test_historical_cluster_failures_do_not_falsely_fail_healthy_running_job():
    alerts = evaluate_job_health_alerts(_make_snapshot(job_state="RUNNING", jobs_failed=2))
    assert [(a.rule_id, a.severity) for a in alerts] == [
        ("cluster.historical_failed_jobs", "warning")
    ]

    finished_alerts = evaluate_job_health_alerts(_make_snapshot(job_state="FINISHED"))
    assert [(a.rule_id, a.severity) for a in finished_alerts] == [
        ("job.unhealthy_state", "warning")
    ]


def test_checkpoint_alerts_catch_stalled_first_checkpoint_using_job_duration():
    snap = _make_snapshot(completed_chk=0, chk_duration_ms=None, chk_age_ms=None)
    # _make_snapshot has duration_ms=100_000 > default max_stale_ms=60_000.
    chk_zero = snap.checkpoints.snapshot
    stalled_chk = CheckpointMetricsSnapshot(
        job_id=chk_zero.job_id,
        total=1,
        completed=0,
        failed=0,
        in_progress=1,
        restored=0,
        last_completed_id=None,
        last_completed_duration_ms=None,
        last_completed_size_bytes=None,
        last_completed_timestamp_ms=None,
        latest_external_path=None,
    )
    stalled_snap = PipelineMetricsSnapshot(
        schema_version=snap.schema_version,
        captured_at_utc=snap.captured_at_utc,
        cluster=snap.cluster,
        job_health=snap.job_health,
        checkpoints=CheckpointHealthMetrics(
            snapshot=stalled_chk,
            checkpoint_age_ms=None,
            failure_rate=0.0,
            has_external_checkpoint=False,
        ),
        backpressure=snap.backpressure,
        kafka_lag=snap.kafka_lag,
    )
    alerts = evaluate_checkpoint_alerts(stalled_snap)
    assert [(a.rule_id, a.severity) for a in alerts] == [("checkpoint.health", "critical")]


def test_alert_deduplicator_rejects_corrupted_state_file(tmp_path):
    bad_file = tmp_path / "broken_state.json"
    bad_file.write_text("{invalid-json", encoding="utf-8")

    with pytest.raises(ValueError, match="Corrupted alert deduplication state file"):
        AlertDeduplicator(state_path=bad_file)


def test_alert_validators_reject_non_finite_floats_booleans_and_directory_state(tmp_path):
    with pytest.raises(ValueError, match="dedupe_window_s"):
        AlertRuleThresholds(dedupe_window_s=float("nan"))
    with pytest.raises(ValueError, match="dedupe_window_s"):
        AlertRuleThresholds(dedupe_window_s=float("inf"))
    with pytest.raises(ValueError, match="warning_busy_ratio"):
        AlertRuleThresholds(warning_busy_ratio=True)

    with pytest.raises(ValueError, match="cooldown_s"):
        AlertDeduplicator(cooldown_s=float("nan"))
    with pytest.raises(ValueError, match="cooldown_s"):
        AlertDeduplicator(cooldown_s=float("inf"))
    with pytest.raises(ValueError, match="must not be a directory"):
        AlertDeduplicator(state_path=tmp_path)

    nan_state = tmp_path / "nan_state.json"
    nan_state.write_text('{"k": {"emitted_at": NaN, "severity": "warning"}}', encoding="utf-8")
    with pytest.raises(ValueError, match="Invalid alert deduplication entry"):
        AlertDeduplicator(state_path=nan_state)
