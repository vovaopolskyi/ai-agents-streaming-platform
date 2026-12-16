"""Shared Docker Compose isolation helpers for live integration tests."""

import socket
import subprocess
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from uuid import uuid4

from streaming_platform.dev import build_docker_env, find_docker_executable

REPO_ROOT = Path(__file__).resolve().parent.parent
COMPOSE_FILE = REPO_ROOT / "docker-compose.yml"


def _pick_free_port(exclude: set[int] | None = None) -> int:
    excluded = exclude or set()
    for _ in range(20):
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
            sock.bind(("127.0.0.1", 0))
            port = sock.getsockname()[1]
        if port not in excluded:
            return port
    raise RuntimeError("Unable to allocate a distinct free localhost port")


@dataclass(frozen=True)
class IsolatedComposeStack:
    """Metadata and subprocess helpers for an isolated test Compose project."""

    project_name: str
    docker_exe: str
    compose_cmd: tuple[str, ...]
    env: dict[str, str]
    kafka_port: int
    flink_rest_port: int

    @property
    def bootstrap_servers(self) -> str:
        return f"127.0.0.1:{self.kafka_port}"

    @property
    def flink_rest_url(self) -> str:
        return f"http://127.0.0.1:{self.flink_rest_port}"

    def run_compose(
        self,
        *args: str,
        timeout: float = 60.0,
    ) -> subprocess.CompletedProcess[str]:
        return subprocess.run(
            [*self.compose_cmd, *args],
            check=False,
            capture_output=True,
            text=True,
            env=self.env,
            timeout=timeout,
        )


@contextmanager
def isolated_compose_stack(
    *services: str,
    build: bool = False,
    up_timeout_s: float = 180.0,
) -> Iterator[IsolatedComposeStack]:
    """Start an isolated Compose project on ephemeral ports and tear it down cleanly."""
    docker_exe = find_docker_executable()
    project_name = f"streaming-test-{uuid4().hex[:8]}"
    kafka_port = _pick_free_port()
    flink_rest_port = _pick_free_port(exclude={kafka_port})

    env = build_docker_env(docker_exe)
    env.update(
        {
            "COMPOSE_PROJECT_NAME": project_name,
            "STREAMING_NETWORK": f"{project_name}-net",
            "KAFKA_PORT": str(kafka_port),
            "FLINK_REST_PORT": str(flink_rest_port),
            "KAFKA_BOOTSTRAP_SERVERS": f"127.0.0.1:{kafka_port}",
            "FLINK_REST_URL": f"http://127.0.0.1:{flink_rest_port}",
        }
    )

    compose_cmd = (docker_exe, "compose", "-p", project_name, "-f", str(COMPOSE_FILE))
    stack = IsolatedComposeStack(
        project_name=project_name,
        docker_exe=docker_exe,
        compose_cmd=compose_cmd,
        env=env,
        kafka_port=kafka_port,
        flink_rest_port=flink_rest_port,
    )

    up_args = ["up", "-d", "--wait"]
    if build:
        up_args.append("--build")
    up_args.extend(services)

    try:
        up = stack.run_compose(*up_args, timeout=up_timeout_s)
        assert up.returncode == 0, up.stderr

        if not services or "kafka-init" in services:
            cid_res = stack.run_compose("ps", "-a", "-q", "kafka-init", timeout=30.0)
            assert cid_res.returncode == 0, cid_res.stderr
            container_id = cid_res.stdout.strip()
            assert container_id, "kafka-init container ID was not found"

            wait_init = subprocess.run(
                [docker_exe, "wait", container_id],
                check=False,
                capture_output=True,
                text=True,
                env=env,
                timeout=60.0,
            )
            assert wait_init.returncode == 0, wait_init.stderr
            assert wait_init.stdout.strip() == "0"

        yield stack
    finally:
        stack.run_compose("down", "--volumes", "--remove-orphans", timeout=60.0)
