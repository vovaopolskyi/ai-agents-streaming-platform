import json
from pathlib import Path

import pytest

from streaming_platform.flink.sql_validate import (
    SqlValidationError,
    main,
    validate_sql_directory,
    validate_sql_text,
)


def test_validate_sql_directory_passes_on_project_sql_files():
    files = validate_sql_directory(Path("infra/flink/sql"))

    names = [path.name for path in files]
    assert "00_bootstrap.sql" in names
    assert "01_kafka_source.sql" in names
    assert "04_tumbling_windows.sql" in names
    assert "06_daily_summary.sql" in names
    assert "07_per_user_aggregation.sql" in names


def test_validate_sql_text_catches_syntax_and_formatting_errors(tmp_path):
    dummy = tmp_path / "bad.sql"

    assert any(
        "Unbalanced parentheses" in issue.message
        for issue in validate_sql_text("SELECT COUNT(* FROM t;", dummy)
    )
    assert any(
        "semicolon" in issue.message for issue in validate_sql_text("SELECT 1 FROM t", dummy)
    )
    assert any(
        "Unclosed single-quoted" in issue.message
        for issue in validate_sql_text("SET 'k' = 'unterminated;", dummy)
    )
    assert any(
        "LF line endings" in issue.message for issue in validate_sql_text("SELECT 1;\r\n", dummy)
    )


def test_validate_sql_directory_rejects_undefined_table_reference(tmp_path):
    (tmp_path / "01_source.sql").write_text(
        "CREATE TABLE src (ts TIMESTAMP(3), WATERMARK FOR ts AS ts) "
        "WITH ('connector' = 'kafka');\n",
        encoding="utf-8",
    )
    (tmp_path / "02_bad.sql").write_text(
        "INSERT INTO missing_sink SELECT ts FROM src;\n",
        encoding="utf-8",
    )

    with pytest.raises(SqlValidationError, match="missing_sink"):
        validate_sql_directory(tmp_path)


def test_validate_sql_directory_rejects_undefined_table_in_window_tvf(tmp_path):
    (tmp_path / "01_source.sql").write_text(
        "CREATE TABLE src (ts TIMESTAMP(3), WATERMARK FOR ts AS ts) "
        "WITH ('connector' = 'kafka');\n",
        encoding="utf-8",
    )
    (tmp_path / "02_bad_window.sql").write_text(
        "SELECT window_start FROM TABLE("
        "TUMBLE(TABLE missing_src, DESCRIPTOR(ts), INTERVAL '1' MINUTE)"
        ");\n",
        encoding="utf-8",
    )

    with pytest.raises(SqlValidationError, match="missing_src"):
        validate_sql_directory(tmp_path)


def test_sql_validate_cli_outputs_json_and_exits_nonzero_on_error(tmp_path, capsys):
    assert main(["--dir", "infra/flink/sql"]) == 0
    ok_payload = json.loads(capsys.readouterr().out)
    assert ok_payload["status"] == "ok"
    assert len(ok_payload["validated_files"]) >= 7

    assert main(["--dir", str(tmp_path / "nonexistent")]) == 1
    err_payload = json.loads(capsys.readouterr().err)
    assert err_payload["status"] == "error"
