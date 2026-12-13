"""Structured JSON logging helpers writing diagnostics to stderr."""

import json
import logging
import sys
from datetime import UTC, datetime
from typing import Any, TextIO

VALID_LOG_LEVELS = ("DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL")


def parse_log_level(raw: str) -> str:
    """Validate and normalize a logging level name."""
    normalized = raw.strip().upper()
    if normalized not in VALID_LOG_LEVELS:
        allowed = ", ".join(VALID_LOG_LEVELS)
        raise ValueError(f"Unsupported log level {raw!r}; expected one of: {allowed}")
    return normalized


class JsonLogFormatter(logging.Formatter):
    """Format log records as single-line JSON objects."""

    def format(self, record: logging.LogRecord) -> str:
        payload: dict[str, Any] = {
            "timestamp": datetime.fromtimestamp(record.created, tz=UTC).isoformat(),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
        }
        fields = getattr(record, "fields", None)
        if isinstance(fields, dict):
            payload["fields"] = fields
        if record.exc_info:
            payload["exception"] = self.formatException(record.exc_info)
        return json.dumps(payload, default=str)


def configure_logging(
    level: str = "WARNING",
    stream: TextIO | None = None,
    logger_name: str = "streaming_platform",
) -> logging.Logger:
    """Configure a logger with JSON output to stderr (or a supplied stream)."""
    normalized_level = parse_log_level(level)
    logger = logging.getLogger(logger_name)
    logger.setLevel(getattr(logging, normalized_level))
    logger.propagate = False

    for existing in list(logger.handlers):
        logger.removeHandler(existing)

    handler = logging.StreamHandler(sys.stderr if stream is None else stream)
    handler.setFormatter(JsonLogFormatter())
    logger.addHandler(handler)
    return logger
