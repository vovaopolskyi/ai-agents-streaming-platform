"""Safe Apache Flink checkpoint inspection and recovery CLI."""

import argparse
import json
import math
import subprocess
import sys
import time
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import Any
from urllib.request import urlopen

from streaming_platform.dev import build_docker_env, find_docker_executable
from streaming_platform.flink.checkpoints import (
    CheckpointMetricsSnapshot,
    capture_job_counts,
    fetch_checkpoint_metrics,
)
from streaming_platform.flink.health import (
    DEFAULT_FLINK_JOB_NAME,
    FlinkHealthError,
    fetch_flink_json,
    find_target_job,
    resolve_flink_rest_url,
)

DEFAULT_JOB_NAME = DEFAULT_FLINK_JOB_NAME
DEFAULT_SQL_FILES = (
    "/opt/flink/sql/00_bootstrap.sql",
    "/opt/flink/sql/01_kafka_source.sql",
    "/opt/flink/sql/02_print_sink.sql",
    "/opt/flink/sql/03_source_to_sink.sql",
)


def _validate_savepoint_path(path: str) -> str:
    cleaned = path.strip()
    if not cleaned:
        raise FlinkHealthError("Restore savepoint/checkpoint path must not be empty")
    if (
        cleaned.startswith("<")
        or any(ch in cleaned for ch in ("'", ";", "\n", "\r"))
        or any(ch.isspace() for ch in cleaned)
    ):
        raise FlinkHealthError(f"Unsafe or malformed restore path: {cleaned!r}")
    return cleaned


def _validate_job_name(job_name: str) -> str:
    cleaned = job_name.strip()
    if not cleaned or any(ch in cleaned for ch in ("'", ";", "\n", "\r")):
        raise FlinkHealthError(f"Unsafe or empty Flink job name: {job_name!r}")
    return cleaned


def resolve_latest_restore_path(
    checkpoints: CheckpointMetricsSnapshot,
    *,
    explicit_path: str | None = None,
) -> str:
    """Resolve the checkpoint or savepoint path to restore from."""
    if explicit_path is not None:
        return _validate_savepoint_path(explicit_path)
    if checkpoints.latest_external_path is None:
        raise FlinkHealthError(
            f"Job {checkpoints.job_id} has no retained externalized checkpoint path"
        )
    return _validate_savepoint_path(checkpoints.latest_external_path)


def build_restore_command(
    savepoint_path: str,
    *,
    sql_files: Sequence[str] = DEFAULT_SQL_FILES,
    replace_running: bool = False,
    job_name: str | None = None,
) -> list[str]:
    """Build the docker compose command to resubmit the Flink SQL job from a checkpoint."""
    validated_path = _validate_savepoint_path(savepoint_path)
    if not sql_files:
        raise ValueError("sql_files must contain at least one SQL script path")
    docker_exe = find_docker_executable()
    cmd = [
        docker_exe,
        "compose",
        "exec",
        "-T",
        "-e",
        f"FLINK_SAVEPOINT_PATH={validated_path}",
    ]
    if job_name is not None:
        cmd.extend(["-e", f"FLINK_JOB_NAME={_validate_job_name(job_name)}"])
    if replace_running:
        cmd.extend(["-e", "FLINK_REPLACE_RUNNING=1"])
    cmd.extend(["flink-jobmanager", "/bin/sh", "/opt/flink/submit-sql.sh", *sql_files])
    return cmd


def inspect_recovery_state(
    rest_url: str | None = None,
    *,
    job_id: str | None = None,
    job_name: str | None = None,
    timeout_s: float = 5.0,
    opener: Callable[..., Any] = urlopen,
) -> dict[str, Any]:
    """Inspect current Flink job status, record counts, and latest retained checkpoint."""
    resolved_url = resolve_flink_rest_url(rest_url)
    overview = fetch_flink_json("/jobs/overview", resolved_url, timeout_s=timeout_s, opener=opener)
    target = find_target_job(overview, job_id=job_id, job_name=job_name)
    resolved_job_id = str(target["jid"])
    checkpoints = fetch_checkpoint_metrics(
        resolved_job_id, resolved_url, timeout_s=timeout_s, opener=opener
    )
    counts = capture_job_counts(
        resolved_job_id,
        resolved_url,
        timeout_s=timeout_s,
        opener=opener,
        checkpoints=checkpoints,
    )
    return {
        "status": "ok",
        "rest_url": resolved_url,
        "job": counts.to_dict(),
        "checkpoints": checkpoints.to_dict(),
    }


def wait_for_job_running(
    rest_url: str | None = None,
    *,
    job_id: str | None = None,
    job_name: str | None = None,
    wait_timeout_s: float = 90.0,
    poll_interval_s: float = 2.0,
    timeout_s: float = 5.0,
    opener: Callable[..., Any] = urlopen,
) -> dict[str, Any]:
    """Wait until the target Flink job returns to RUNNING and return its snapshot."""
    for name, value in (
        ("wait_timeout_s", wait_timeout_s),
        ("poll_interval_s", poll_interval_s),
        ("timeout_s", timeout_s),
    ):
        if isinstance(value, bool) or not math.isfinite(value) or value <= 0:
            raise ValueError(f"{name} must be a positive finite number")

    deadline = time.monotonic() + wait_timeout_s
    last_state = "UNKNOWN"
    while True:
        try:
            report = inspect_recovery_state(
                rest_url,
                job_id=job_id,
                job_name=job_name,
                timeout_s=timeout_s,
                opener=opener,
            )
            last_state = report["job"]["state"]
            if last_state == "RUNNING":
                return report
        except FlinkHealthError as exc:
            last_state = str(exc)

        if time.monotonic() >= deadline:
            raise FlinkHealthError(
                f"Timed out waiting for Flink job to become RUNNING (last state: {last_state})"
            )
        time.sleep(poll_interval_s)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Inspect and recover Apache Flink streaming jobs")
    parser.add_argument(
        "--action",
        choices=("inspect", "wait", "restore"),
        default="inspect",
        help="Recovery action to perform (default: inspect)",
    )
    parser.add_argument("--rest-url", default=None, help="Base Flink REST URL")
    parser.add_argument("--job-id", default=None, help="Explicit Flink job ID")
    parser.add_argument("--job-name", default=DEFAULT_JOB_NAME, help="Target Flink job name")
    parser.add_argument(
        "--savepoint-path",
        default=None,
        help="Explicit checkpoint/savepoint path for restore (defaults to latest retained)",
    )
    parser.add_argument(
        "--sql-files",
        nargs="+",
        default=None,
        help="In-container Flink SQL script paths to submit during restore",
    )
    parser.add_argument(
        "--replace-running",
        action="store_true",
        help="Cancel an already RUNNING job before restoring",
    )
    parser.add_argument(
        "--confirm-restore",
        action="store_true",
        help="Required confirmation flag to execute a live restore command",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Print the restore command without executing it",
    )
    parser.add_argument("--wait-timeout", type=float, default=90.0, help="Wait timeout in seconds")
    parser.add_argument("--poll-interval", type=float, default=2.0, help="Poll interval in seconds")
    parser.add_argument("--timeout", type=float, default=5.0, help="HTTP timeout in seconds")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    try:
        if args.action == "inspect":
            report = inspect_recovery_state(
                args.rest_url,
                job_id=args.job_id,
                job_name=args.job_name,
                timeout_s=args.timeout,
            )
            print(json.dumps(report))
            return 0

        if args.action == "wait":
            report = wait_for_job_running(
                args.rest_url,
                job_id=args.job_id,
                job_name=args.job_name,
                wait_timeout_s=args.wait_timeout,
                poll_interval_s=args.poll_interval,
                timeout_s=args.timeout,
            )
            print(json.dumps(report))
            return 0

        if not args.dry_run and not args.confirm_restore:
            raise ValueError(
                "Restore requires --confirm-restore (or pass --dry-run to preview the command)"
            )

        if args.savepoint_path is not None:
            restore_path = _validate_savepoint_path(args.savepoint_path)
        else:
            report = inspect_recovery_state(
                args.rest_url,
                job_id=args.job_id,
                job_name=args.job_name,
                timeout_s=args.timeout,
            )
            chk = report["checkpoints"]
            if not chk.get("latest_external_path"):
                raise FlinkHealthError(
                    f"Job {chk['job_id']} has no retained externalized checkpoint path"
                )
            restore_path = _validate_savepoint_path(str(chk["latest_external_path"]))

        cmd = build_restore_command(
            restore_path,
            sql_files=args.sql_files or DEFAULT_SQL_FILES,
            replace_running=args.replace_running,
            job_name=args.job_name,
        )
        if args.dry_run:
            print(
                json.dumps(
                    {
                        "status": "dry_run",
                        "savepoint_path": restore_path,
                        "command": cmd,
                    }
                )
            )
            return 0

        env = build_docker_env(cmd[0]) if Path(cmd[0]).stem.lower() == "docker" else None
        result = subprocess.run(cmd, check=False, env=env)
        return result.returncode
    except (FlinkHealthError, ValueError, FileNotFoundError) as exc:
        print(json.dumps({"status": "error", "error": str(exc)}), file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
