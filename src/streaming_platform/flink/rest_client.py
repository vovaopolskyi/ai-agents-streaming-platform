"""Read-only Apache Flink JobManager REST API client."""

import math
from collections.abc import Callable, Sequence
from typing import Any
from urllib.parse import quote
from urllib.request import urlopen

from streaming_platform.flink.health import (
    FlinkClusterOverview,
    FlinkHealthError,
    check_flink_rest_health,
    fetch_flink_json,
    fetch_flink_payload,
    resolve_flink_rest_url,
)


def _require_id(value: str, *, field_name: str) -> str:
    cleaned = value.strip()
    if not cleaned:
        raise ValueError(f"{field_name} must not be empty")
    return quote(cleaned, safe="")


class FlinkRestClient:
    """Testable read-only client for Flink JobManager REST endpoints."""

    def __init__(
        self,
        rest_url: str | None = None,
        *,
        timeout_s: float = 5.0,
        opener: Callable[..., Any] = urlopen,
    ) -> None:
        if isinstance(timeout_s, bool) or not math.isfinite(timeout_s) or timeout_s <= 0:
            raise ValueError("timeout_s must be a positive finite number")
        self.base_url = resolve_flink_rest_url(rest_url)
        self.timeout_s = timeout_s
        self._opener = opener

    def get_json_object(self, path: str) -> dict[str, Any]:
        """Fetch a JSON object from a Flink REST path."""
        return fetch_flink_json(
            path,
            self.base_url,
            timeout_s=self.timeout_s,
            opener=self._opener,
        )

    def get_overview(self) -> FlinkClusterOverview:
        """Fetch /overview cluster status."""
        return check_flink_rest_health(
            self.base_url,
            timeout_s=self.timeout_s,
            opener=self._opener,
        )

    def list_jobs(self) -> list[dict[str, Any]]:
        """Fetch /jobs/overview job entries."""
        payload = self.get_json_object("/jobs/overview")
        jobs = payload.get("jobs")
        if not isinstance(jobs, list):
            raise FlinkHealthError("Flink /jobs/overview missing 'jobs' list")
        return [job for job in jobs if isinstance(job, dict)]

    def get_job_details(self, job_id: str) -> dict[str, Any]:
        """Fetch /jobs/{job_id} job metadata and vertices."""
        jid = _require_id(job_id, field_name="job_id")
        return self.get_json_object(f"/jobs/{jid}")

    def get_job_checkpoints(self, job_id: str) -> dict[str, Any]:
        """Fetch /jobs/{job_id}/checkpoints statistics."""
        jid = _require_id(job_id, field_name="job_id")
        return self.get_json_object(f"/jobs/{jid}/checkpoints")

    def get_job_exceptions(self, job_id: str) -> dict[str, Any]:
        """Fetch /jobs/{job_id}/exceptions recent root exceptions and restarts."""
        jid = _require_id(job_id, field_name="job_id")
        return self.get_json_object(f"/jobs/{jid}/exceptions")

    def get_vertex_backpressure(self, job_id: str, vertex_id: str) -> dict[str, Any]:
        """Fetch /jobs/{job_id}/vertices/{vertex_id}/backpressure status."""
        jid = _require_id(job_id, field_name="job_id")
        vid = _require_id(vertex_id, field_name="vertex_id")
        return self.get_json_object(f"/jobs/{jid}/vertices/{vid}/backpressure")

    def get_vertex_metrics(
        self,
        job_id: str,
        vertex_id: str,
        metric_names: Sequence[str] | None = None,
    ) -> list[dict[str, Any]]:
        """Fetch /jobs/{job_id}/vertices/{vertex_id}/metrics list."""
        jid = _require_id(job_id, field_name="job_id")
        vid = _require_id(vertex_id, field_name="vertex_id")
        path = f"/jobs/{jid}/vertices/{vid}/metrics"
        if metric_names:
            cleaned = [name.strip() for name in metric_names if name.strip()]
            if cleaned:
                path = f"{path}?get={quote(','.join(cleaned), safe=',')}"
        payload = fetch_flink_payload(
            path,
            self.base_url,
            timeout_s=self.timeout_s,
            opener=self._opener,
        )
        if not isinstance(payload, list):
            raise FlinkHealthError(f"Flink {path} response must be a JSON array")
        return [entry for entry in payload if isinstance(entry, dict)]
