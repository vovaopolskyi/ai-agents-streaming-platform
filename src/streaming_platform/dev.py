"""Cross-platform developer task runner mirroring the project Makefile."""

import argparse
import os
import shutil
import subprocess
import sys
from collections.abc import Callable, Sequence
from pathlib import Path


def find_docker_executable() -> str:
    """Locate the docker CLI executable on PATH or standard Windows install paths."""
    found = shutil.which("docker")
    if found:
        return found

    candidates = [
        Path(os.environ.get("LOCALAPPDATA", ""))
        / "Programs"
        / "DockerDesktop"
        / "resources"
        / "bin"
        / "docker.exe",
        Path(os.environ.get("PROGRAMFILES", ""))
        / "Docker"
        / "Docker"
        / "resources"
        / "bin"
        / "docker.exe",
    ]
    for candidate in candidates:
        if candidate.is_file():
            return str(candidate)
    raise FileNotFoundError("Docker CLI executable was not found on PATH or standard install paths")


def _docker_compose(*args: str) -> list[str]:
    return [find_docker_executable(), "compose", *args]


CommandBuilder = Callable[[], list[str]]

DEV_COMMANDS: dict[str, CommandBuilder] = {
    "up": lambda: _docker_compose("up", "-d", "--wait"),
    "down": lambda: _docker_compose("down"),
    "clean": lambda: _docker_compose("down", "--volumes", "--remove-orphans"),
    "ps": lambda: _docker_compose("ps"),
    "logs": lambda: _docker_compose("logs", "--tail=100"),
    "topics-init": lambda: _docker_compose("run", "--rm", "kafka-init"),
    "topics-list": lambda: _docker_compose(
        "exec",
        "-T",
        "kafka",
        "/opt/kafka/bin/kafka-topics.sh",
        "--bootstrap-server",
        "kafka:29092",
        "--list",
    ),
    "buckets-init": lambda: _docker_compose("run", "--rm", "minio-init"),
    "buckets-list": lambda: _docker_compose(
        "run",
        "--rm",
        "--entrypoint",
        "/bin/sh",
        "minio-init",
        "-c",
        (
            'mc alias set local http://minio:9000 "${S3_ACCESS_KEY:-minioadmin}" '
            '"${S3_SECRET_KEY:-minioadmin}" >/dev/null && mc ls local'
        ),
    ),
    "health": lambda: _docker_compose(
        "exec",
        "-T",
        "kafka",
        "/opt/kafka/bin/kafka-broker-api-versions.sh",
        "--bootstrap-server",
        "localhost:9092",
    ),
    "flink-health": lambda: [sys.executable, "-m", "streaming_platform.flink.health"],
    "flink-sql": lambda: _docker_compose(
        "exec",
        "flink-jobmanager",
        "/opt/flink/bin/sql-client.sh",
        "-i",
        "/opt/flink/sql/00_bootstrap.sql",
    ),
    "flink-submit": lambda: _docker_compose(
        "exec",
        "-T",
        "flink-jobmanager",
        "/bin/sh",
        "/opt/flink/submit-sql.sh",
    ),
    "flink-validate": lambda: [sys.executable, "-m", "streaming_platform.flink.sql_validate"],
    "flink-recovery": lambda: [sys.executable, "-m", "streaming_platform.flink.recovery"],
    "s3-inspect": lambda: [sys.executable, "-m", "streaming_platform.storage.inspect_files"],
    "s3-reconcile": lambda: [sys.executable, "-m", "streaming_platform.storage.reconcile"],
    "metrics-snapshot": lambda: [sys.executable, "-m", "streaming_platform.monitoring.snapshot"],
    "alerts-check": lambda: [sys.executable, "-m", "streaming_platform.monitoring.alerts"],
    "replay": lambda: [
        sys.executable,
        "-m",
        "streaming_platform.replay",
        "--input",
        "tests/fixtures/valid_events.json",
    ],
    "test": lambda: [sys.executable, "-m", "pytest", "-q"],
    "lint": lambda: [sys.executable, "-m", "ruff", "check", "."],
    "format": lambda: [sys.executable, "-m", "ruff", "format", "--check", "."],
}


def build_dev_command(name: str) -> list[str]:
    """Resolve a dev task name into an executable command list."""
    builder = DEV_COMMANDS.get(name)
    if builder is None:
        available = ", ".join(sorted(DEV_COMMANDS))
        raise ValueError(f"Unknown dev command {name!r}; expected one of: {available}")
    return builder()


def build_docker_env(docker_exe: str | None = None) -> dict[str, str]:
    """Return an environment with Docker's bin directory on PATH for BuildKit helpers."""
    env = os.environ.copy()
    exe = find_docker_executable() if docker_exe is None else docker_exe
    docker_dir = str(Path(exe).parent)
    current_path = env.get("PATH", "")
    if docker_dir and docker_dir not in current_path.split(os.pathsep):
        env["PATH"] = f"{docker_dir}{os.pathsep}{current_path}" if current_path else docker_dir
    return env


def run_dev_command(name: str, *, dry_run: bool = False) -> int:
    """Execute (or print when dry_run=True) a named developer command."""
    cmd = build_dev_command(name)
    if dry_run:
        print(" ".join(cmd))
        return 0
    if Path(cmd[0]).stem.lower() == "docker":
        result = subprocess.run(cmd, check=False, env=build_docker_env(cmd[0]))
    else:
        result = subprocess.run(cmd, check=False)
    return result.returncode


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Run local streaming platform dev commands")
    parser.add_argument("command", choices=sorted(DEV_COMMANDS), help="Dev command to execute")
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Print the resolved command without running it",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        return run_dev_command(args.command, dry_run=args.dry_run)
    except (ValueError, FileNotFoundError) as exc:
        parser.error(str(exc))
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
