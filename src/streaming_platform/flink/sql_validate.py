"""Static syntax and contract validation for Flink SQL scripts."""

import argparse
import json
import re
import sys
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path

ALLOWED_STATEMENTS = (
    "SET",
    "CREATE",
    "INSERT",
    "SELECT",
    "DROP",
    "ALTER",
    "USE",
    "EXPLAIN",
    "SHOW",
)
DEFAULT_SQL_DIR = Path("infra/flink/sql")


class SqlValidationError(ValueError):
    """Raised when one or more Flink SQL files fail validation."""


@dataclass(frozen=True)
class SqlValidationIssue:
    """Single validation problem found in a Flink SQL file."""

    path: Path
    message: str


def _strip_comments(sql: str) -> str:
    lines = []
    for line in sql.splitlines():
        stripped = line.lstrip()
        if stripped.startswith("--"):
            continue
        lines.append(line)
    return "\n".join(lines)


def _scan_delimiters(sql: str) -> tuple[bool, bool, int]:
    """Check balanced single quotes, backticks, and parentheses outside quotes."""
    in_quote = False
    in_backtick = False
    paren_depth = 0
    idx = 0
    while idx < len(sql):
        ch = sql[idx]
        if in_quote:
            if ch == "'":
                if idx + 1 < len(sql) and sql[idx + 1] == "'":
                    idx += 2
                    continue
                in_quote = False
        elif in_backtick:
            if ch == "`":
                in_backtick = False
        else:
            if ch == "'":
                in_quote = True
            elif ch == "`":
                in_backtick = True
            elif ch == "(":
                paren_depth += 1
            elif ch == ")":
                paren_depth -= 1
                if paren_depth < 0:
                    return in_quote, in_backtick, paren_depth
        idx += 1
    return in_quote, in_backtick, paren_depth


def _split_statements(cleaned_sql: str) -> list[str]:
    statements: list[str] = []
    current: list[str] = []
    in_quote = False
    in_backtick = False
    idx = 0
    while idx < len(cleaned_sql):
        ch = cleaned_sql[idx]
        if in_quote:
            current.append(ch)
            if ch == "'":
                if idx + 1 < len(cleaned_sql) and cleaned_sql[idx + 1] == "'":
                    current.append("'")
                    idx += 2
                    continue
                in_quote = False
        elif in_backtick:
            current.append(ch)
            if ch == "`":
                in_backtick = False
        else:
            if ch == "'":
                in_quote = True
                current.append(ch)
            elif ch == "`":
                in_backtick = True
                current.append(ch)
            elif ch == ";":
                stmt = "".join(current).strip()
                if stmt:
                    statements.append(stmt)
                current = []
            else:
                current.append(ch)
        idx += 1

    trailing = "".join(current).strip()
    if trailing:
        statements.append(trailing)
    return statements


def validate_sql_text(sql: str, path: Path) -> list[SqlValidationIssue]:
    """Validate a single Flink SQL file's content and return any issues."""
    issues: list[SqlValidationIssue] = []
    if "\r\n" in sql:
        issues.append(SqlValidationIssue(path, "SQL file must use LF line endings"))

    cleaned = _strip_comments(sql).strip()
    if not cleaned:
        issues.append(SqlValidationIssue(path, "SQL file contains no executable statements"))
        return issues

    in_quote, in_backtick, paren_depth = _scan_delimiters(cleaned)
    if in_quote:
        issues.append(SqlValidationIssue(path, "Unclosed single-quoted string literal"))
    if in_backtick:
        issues.append(SqlValidationIssue(path, "Unclosed backtick identifier"))
    if paren_depth != 0:
        issues.append(SqlValidationIssue(path, "Unbalanced parentheses"))

    if not cleaned.endswith(";"):
        issues.append(SqlValidationIssue(path, "SQL file must end with a semicolon ';'"))

    for stmt in _split_statements(cleaned):
        first_word = stmt.split(None, 1)[0].upper()
        if first_word not in ALLOWED_STATEMENTS:
            issues.append(
                SqlValidationIssue(path, f"Unsupported leading SQL keyword {first_word!r}")
            )
    return issues


def validate_sql_directory(sql_dir: Path | None = None) -> list[Path]:
    """Validate all *.sql files in sql_dir and verify cross-file table references."""
    target_dir = DEFAULT_SQL_DIR if sql_dir is None else sql_dir
    if not target_dir.is_dir():
        raise SqlValidationError(f"SQL directory not found: {target_dir}")

    files = sorted(target_dir.glob("*.sql"))
    if not files:
        raise SqlValidationError(f"No .sql files found in {target_dir}")

    issues: list[SqlValidationIssue] = []
    defined_tables: set[str] = set()
    referenced_tables: list[tuple[Path, str]] = []
    combined_source_sql = ""

    for path in files:
        raw = path.read_bytes()
        try:
            text = raw.decode("utf-8")
        except UnicodeDecodeError:
            issues.append(SqlValidationIssue(path, "SQL file is not valid UTF-8"))
            continue

        issues.extend(validate_sql_text(text, path))
        cleaned = _strip_comments(text)
        combined_source_sql += "\n" + cleaned

        for match in re.finditer(
            r"CREATE\s+TABLE\s+(?:IF\s+NOT\s+EXISTS\s+)?`?([a-zA-Z_][a-zA-Z0-9_]*)`?",
            cleaned,
            flags=re.IGNORECASE,
        ):
            defined_tables.add(match.group(1))

        for match in re.finditer(
            r"(?:INSERT\s+INTO|FROM)\s+`?([a-zA-Z_][a-zA-Z0-9_]*)`?",
            cleaned,
            flags=re.IGNORECASE,
        ):
            referenced_tables.append((path, match.group(1)))

        for match in re.finditer(
            r"(?:TUMBLE|HOP|CUMULATE|SESSION)\s*\(\s*(?:DATA\s*=>\s*)?TABLE\s+`?([a-zA-Z_][a-zA-Z0-9_]*)`?",
            cleaned,
            flags=re.IGNORECASE,
        ):
            referenced_tables.append((path, match.group(1)))

    if "WATERMARK FOR" not in combined_source_sql.upper():
        issues.append(
            SqlValidationIssue(target_dir, "No WATERMARK FOR declaration found across SQL suite")
        )

    for path, table_name in referenced_tables:
        if table_name.upper() != "TABLE" and table_name not in defined_tables:
            issues.append(
                SqlValidationIssue(
                    path,
                    f"References table {table_name!r} without a matching CREATE TABLE",
                )
            )

    if issues:
        details = "; ".join(f"{issue.path.name}: {issue.message}" for issue in issues)
        raise SqlValidationError(f"Flink SQL validation failed: {details}")

    return files


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Validate Flink SQL scripts")
    parser.add_argument(
        "--dir",
        type=Path,
        default=DEFAULT_SQL_DIR,
        help="Directory containing Flink SQL scripts",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        files = validate_sql_directory(args.dir)
    except SqlValidationError as exc:
        print(json.dumps({"status": "error", "error": str(exc)}), file=sys.stderr)
        return 1

    print(json.dumps({"status": "ok", "validated_files": [str(path) for path in files]}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
