import subprocess
import sys

import pytest

from streaming_platform import dev


def test_build_dev_command_for_python_tasks():
    assert dev.build_dev_command("test") == [sys.executable, "-m", "pytest", "-q"]
    assert dev.build_dev_command("lint") == [sys.executable, "-m", "ruff", "check", "."]
    assert dev.build_dev_command("format") == [
        sys.executable,
        "-m",
        "ruff",
        "format",
        "--check",
        ".",
    ]


def test_build_dev_command_for_docker_tasks(monkeypatch):
    monkeypatch.setattr(dev, "find_docker_executable", lambda: "docker")

    assert dev.build_dev_command("up") == ["docker", "compose", "up", "-d", "--wait"]
    assert dev.build_dev_command("down") == ["docker", "compose", "down"]
    assert dev.build_dev_command("topics-init") == [
        "docker",
        "compose",
        "run",
        "--rm",
        "kafka-init",
    ]
    assert dev.build_dev_command("clean") == [
        "docker",
        "compose",
        "down",
        "--volumes",
        "--remove-orphans",
    ]
    assert dev.build_dev_command("health") == [
        "docker",
        "compose",
        "exec",
        "-T",
        "kafka",
        "/opt/kafka/bin/kafka-broker-api-versions.sh",
        "--bootstrap-server",
        "localhost:9092",
    ]


def test_build_dev_command_rejects_unknown_name():
    with pytest.raises(ValueError, match="Unknown dev command"):
        dev.build_dev_command("unknown")


def test_run_dev_command_executes_and_returns_exit_code(monkeypatch):
    recorded: list[list[str]] = []

    def fake_run(cmd, check=False):
        recorded.append(cmd)
        return subprocess.CompletedProcess(cmd, 0)

    monkeypatch.setattr(dev.subprocess, "run", fake_run)
    code = dev.run_dev_command("lint")

    assert code == 0
    assert recorded == [[sys.executable, "-m", "ruff", "check", "."]]
