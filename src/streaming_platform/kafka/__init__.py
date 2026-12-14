"""Kafka producer and consumer adapters for the streaming platform."""


def require_non_empty(value: str, name: str) -> str:
    """Validate that a configuration string is non-empty after stripping."""
    stripped = value.strip()
    if not stripped:
        raise ValueError(f"{name} must be a non-empty string")
    return stripped
