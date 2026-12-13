import io
import json
import subprocess
import sys

import pytest

from streaming_platform.logging_utils import configure_logging, parse_log_level


def test_configure_logging_writes_structured_json_to_stream():
    stream = io.StringIO()
    logger = configure_logging("info", stream=stream, logger_name="test.json.logger")

    logger.info("events generated", extra={"fields": {"count": 5, "event_type": "purchase"}})

    record = json.loads(stream.getvalue().strip())
    assert record["level"] == "INFO"
    assert record["logger"] == "test.json.logger"
    assert record["message"] == "events generated"
    assert record["fields"] == {"count": 5, "event_type": "purchase"}
    assert record["timestamp"].endswith("+00:00")


def test_parse_log_level_rejects_unknown_level():
    with pytest.raises(ValueError, match="Unsupported log level"):
        parse_log_level("TRACE")


def test_cli_emits_structured_json_logs_to_stderr_when_info_enabled(tmp_path):
    output_file = tmp_path / "events.ndjson"
    result = subprocess.run(
        [
            sys.executable,
            "-m",
            "streaming_platform.generator",
            "--count",
            "2",
            "--log-level",
            "INFO",
            "--output",
            str(output_file),
        ],
        check=False,
        capture_output=True,
        text=True,
        timeout=10,
    )

    assert result.returncode == 0, result.stderr
    assert result.stdout == ""
    log_records = [json.loads(line) for line in result.stderr.splitlines()]
    assert [record["message"] for record in log_records] == [
        "Starting synthetic event generation",
        "Completed synthetic event generation",
    ]
    assert log_records[1]["fields"]["emitted"] == 2
    assert log_records[1]["fields"]["by_type"] == {"purchase": 2}
