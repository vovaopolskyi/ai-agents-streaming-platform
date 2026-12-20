"""Zero-dependency .env loader that falls back under real OS environment variables."""

import os
from collections.abc import Mapping
from pathlib import Path

DEFAULT_DOTENV_PATH = Path(".env")


def parse_dotenv(content: str) -> dict[str, str]:
    """Parse simple KEY=VALUE lines from a .env file."""
    parsed: dict[str, str] = {}
    for raw_line in content.splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue
        if line.startswith("export "):
            line = line[len("export ") :].strip()
        if "=" not in line:
            continue
        key, raw_value = line.split("=", 1)
        cleaned_key = key.strip()
        if not cleaned_key:
            continue
        value = raw_value.strip()
        if len(value) >= 2 and value[0] == value[-1] and value[0] in {"'", '"'}:
            value = value[1:-1]
        parsed[cleaned_key] = value
    return parsed


def load_env_mapping(
    environ: Mapping[str, str] | None = None,
    *,
    dotenv_path: Path | None = None,
) -> Mapping[str, str]:
    """Return explicit environ untouched, or os.environ layered over optional .env."""
    if environ is not None:
        return environ

    target = DEFAULT_DOTENV_PATH if dotenv_path is None else dotenv_path
    if not target.is_file():
        return os.environ

    merged = parse_dotenv(target.read_text(encoding="utf-8"))
    merged.update(os.environ)
    return merged
