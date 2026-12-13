import os
import subprocess
import sys

import pytest


def _run_generator(args: list[str], extra_env: dict[str, str] | None = None):
    env = os.environ.copy()
    if extra_env:
        env.update(extra_env)
    return subprocess.run(
        [sys.executable, "-m", "streaming_platform.generator", *args],
        check=False,
        capture_output=True,
        text=True,
        env=env,
        timeout=10,
    )


@pytest.mark.parametrize(
    ("args", "expected_stderr"),
    [
        (["--count", "-1"], "non-negative integer"),
        (["--interval", "-0.5"], "finite non-negative number"),
        (["--interval", "nan"], "finite non-negative number"),
        (["--event-types", ""], "must not be empty"),
        (["--log-level", "TRACE"], "Unsupported log level"),
    ],
)
def test_cli_rejects_invalid_flags_with_clean_stdout(args, expected_stderr):
    result = _run_generator(args)

    assert result.returncode == 2
    assert result.stdout == ""
    assert expected_stderr in result.stderr


def test_cli_rejects_directory_as_output_path(tmp_path):
    result = _run_generator(["--output", str(tmp_path)])

    assert result.returncode == 2
    assert result.stdout == ""
    assert "existing directory" in result.stderr


@pytest.mark.parametrize(
    ("extra_env", "expected_stderr"),
    [
        ({"GENERATOR_COUNT": "bad"}, "GENERATOR_COUNT must be an integer"),
        ({"GENERATOR_INTERVAL": "-2"}, "finite non-negative number"),
        ({"LOG_LEVEL": "VERBOSE"}, "Unsupported log level"),
    ],
)
def test_cli_rejects_invalid_environment_settings(extra_env, expected_stderr):
    result = _run_generator([], extra_env=extra_env)

    assert result.returncode == 2
    assert result.stdout == ""
    assert expected_stderr in result.stderr
