"""Flink JobManager REST API health probe."""

import argparse
import json
import math
import sys
from collections.abc import Callable, Sequence
from dataclasses import asdict, dataclass
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

from streaming_platform.env import load_env_mapping

DEFAULT_FLINK_REST_URL = "http://127.0.0.1:8081"
DEFAULT_FLINK_JOB_NAME = "streaming-platform-initial-job"


class FlinkHealthError(RuntimeError):
    """Raised when the Flink REST API is unreachable or returns invalid data."""


def find_target_job(
    jobs_overview: dict[str, Any],
    *,
    job_id: str | None = None,
    job_name: str | None = None,
) -> dict[str, Any]:
    """Select the newest matching job entry from /jobs/overview."""
    jobs = jobs_overview.get("jobs")
    if not isinstance(jobs, list) or not jobs:
        raise FlinkHealthError("No Flink jobs found in /jobs/overview")

    if job_id is not None:
        for job in jobs:
            if isinstance(job, dict) and job.get("jid") == job_id:
                return job
        raise FlinkHealthError(f"Flink job {job_id!r} not found in /jobs/overview")

    target_name = job_name or DEFAULT_FLINK_JOB_NAME
    matches = [job for job in jobs if isinstance(job, dict) and job.get("name") == target_name]
    if not matches:
        raise FlinkHealthError(f"No Flink job named {target_name!r} found in /jobs/overview")

    def _start_time(entry: dict[str, Any]) -> int:
        raw = entry.get("start-time")
        return raw if isinstance(raw, int) and not isinstance(raw, bool) else -1

    sorted_matches = sorted(matches, key=_start_time, reverse=True)
    for preferred_state in ("RUNNING", "RESTARTING", "FAILING", "FAILED", "CANCELED"):
        for job in sorted_matches:
            if job.get("state") == preferred_state:
                return job
    return sorted_matches[0]


@dataclass(frozen=True)
class FlinkClusterOverview:
    """Typed snapshot of Apache Flink /overview REST response."""

    flink_version: str
    taskmanagers: int
    slots_total: int
    slots_available: int
    jobs_running: int
    jobs_finished: int
    jobs_failed: int

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def resolve_flink_rest_url(rest_url: str | None = None) -> str:
    """Resolve and normalize the base Flink REST URL."""
    env = load_env_mapping()
    raw = rest_url if rest_url is not None else env.get("FLINK_REST_URL", DEFAULT_FLINK_REST_URL)
    cleaned = raw.strip().rstrip("/")
    if not cleaned:
        raise ValueError("Flink REST URL must not be empty")
    return cleaned


def _require_int_field(payload: dict[str, Any], key: str) -> int:
    value = payload.get(key)
    if isinstance(value, bool) or not isinstance(value, int):
        raise FlinkHealthError(f"Flink /overview missing integer field {key!r}")
    return value


def fetch_flink_payload(
    path: str,
    rest_url: str | None = None,
    *,
    timeout_s: float = 5.0,
    opener: Callable[..., Any] = urlopen,
) -> Any:
    """Perform an HTTP GET request against a Flink REST API JSON endpoint."""
    if isinstance(timeout_s, bool) or not math.isfinite(timeout_s) or timeout_s <= 0:
        raise ValueError("timeout_s must be a positive finite number")
    base_url = resolve_flink_rest_url(rest_url)
    normalized_path = path if path.startswith("/") else f"/{path}"
    endpoint = f"{base_url}{normalized_path}"
    request = Request(endpoint, headers={"Accept": "application/json"})

    try:
        with opener(request, timeout=timeout_s) as response:
            status = getattr(response, "status", 200)
            if status != 200:
                raise FlinkHealthError(
                    f"Flink {normalized_path} returned unexpected status {status}"
                )
            raw_body = response.read().decode("utf-8")
    except (HTTPError, URLError, OSError, TimeoutError) as exc:
        raise FlinkHealthError(f"Failed to reach Flink REST API at {endpoint}: {exc}") from exc

    try:
        return json.loads(raw_body)
    except json.JSONDecodeError as exc:
        raise FlinkHealthError(f"Flink {normalized_path} returned invalid JSON: {exc.msg}") from exc


def fetch_flink_json(
    path: str,
    rest_url: str | None = None,
    *,
    timeout_s: float = 5.0,
    opener: Callable[..., Any] = urlopen,
) -> dict[str, Any]:
    """Perform an HTTP GET request expecting a JSON object from Flink REST API."""
    normalized_path = path if path.startswith("/") else f"/{path}"
    payload = fetch_flink_payload(
        normalized_path,
        rest_url,
        timeout_s=timeout_s,
        opener=opener,
    )
    if not isinstance(payload, dict):
        raise FlinkHealthError(f"Flink {normalized_path} response must be a JSON object")
    return payload


def check_flink_rest_health(
    rest_url: str | None = None,
    *,
    timeout_s: float = 5.0,
    opener: Callable[..., Any] = urlopen,
) -> FlinkClusterOverview:
    """Query Flink JobManager /overview endpoint and return cluster status."""
    payload = fetch_flink_json("/overview", rest_url, timeout_s=timeout_s, opener=opener)

    flink_version = payload.get("flink-version")
    if not isinstance(flink_version, str) or not flink_version.strip():
        raise FlinkHealthError("Flink /overview missing string field 'flink-version'")

    return FlinkClusterOverview(
        flink_version=flink_version,
        taskmanagers=_require_int_field(payload, "taskmanagers"),
        slots_total=_require_int_field(payload, "slots-total"),
        slots_available=_require_int_field(payload, "slots-available"),
        jobs_running=_require_int_field(payload, "jobs-running"),
        jobs_finished=_require_int_field(payload, "jobs-finished"),
        jobs_failed=_require_int_field(payload, "jobs-failed"),
    )


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Check Apache Flink REST API health")
    parser.add_argument("--rest-url", default=None, help="Base Flink REST URL")
    parser.add_argument("--timeout", type=float, default=5.0, help="HTTP timeout in seconds")
    parser.add_argument(
        "--require-taskmanager",
        action="store_true",
        help="Fail if zero TaskManagers are registered",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        overview = check_flink_rest_health(args.rest_url, timeout_s=args.timeout)
        if args.require_taskmanager and overview.taskmanagers < 1:
            raise FlinkHealthError("No Flink TaskManagers registered yet")
    except (FlinkHealthError, ValueError) as exc:
        print(json.dumps({"status": "unhealthy", "error": str(exc)}), file=sys.stderr)
        return 1

    print(json.dumps({"status": "healthy", **overview.to_dict()}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
