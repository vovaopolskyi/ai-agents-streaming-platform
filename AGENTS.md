# AGENTS.md

Repository guidance for coding agents and contributors working on **AI Agents Streaming Data Platform**.

## Communication and naming

- **Developer chat:** Communicate with the developer in **Ukrainian** (acting as both senior engineer and technical mentor).
- **Artifacts:** Write code, identifiers, technical docs, commit messages, branch names, and PR titles/descriptions in **English**.

## Architecture principles

1. **Separate Data Plane from Control Plane:** Event generation, validation, Kafka ingestion, Flink processing, and object storage must stay decoupled from AI operations/diagnostics.
2. **Explicit validation and errors:** Reject malformed inputs and events explicitly (`EventValidationError`, `ValueError`); never silently coerce or drop invalid records.
3. **Clean data vs diagnostics streams:** Keep `stdout` strictly for data (`NDJSON`) and write structured JSON logs/errors to `stderr` (`LOG_LEVEL`, default `WARNING`).
4. **Least privilege and safety:** No hardcoded secrets, no unverified exactly-once claims, and no unrestricted autonomous write actions by AI agents.
5. **Minimal dependencies:** Prefer Python 3.11+ standard library at runtime unless an architecture step justifies a dependency.

## Development environment and verification

On Windows with Python 3.11/3.12 and non-ASCII workspace paths, editable installs may fail; reinstall the package after modifying `src/` before running CLI or subprocess tests:

```powershell
.\.venv\Scripts\python.exe -m pip install --no-build-isolation --no-deps .
```

Run checks before committing:

```powershell
.\.venv\Scripts\python.exe -m pytest -q
.\.venv\Scripts\python.exe -m ruff check .
.\.venv\Scripts\python.exe -m ruff format --check .
```

Optional live Docker Compose Kafka smoke test (requires Docker Engine running):

```powershell
$env:RUN_DOCKER_TESTS = '1'
.\.venv\Scripts\python.exe -m pytest tests/test_docker_compose.py -v
```

## Git and PR workflow

- Create descriptive feature/chore branches from `main` **without day numbers** (e.g., `feat/kafka-producer-consumer`, `chore/tidy-repo-structure`).
- Use **Conventional Commits** (`feat:`, `fix:`, `test:`, `refactor:`, `docs:`, `chore:`, `ci:`).
- **Never push to GitHub or delete remote branches without explicit permission** from the developer.
- When opening a Pull Request, always provide ready-to-copy **Merge title** and **Merge description** blocks.
- Keep private planning files (`ROADMAP_15_DAYS.md`, `commit_plan.csv`) inside `plans/` (gitignored) and public technical documentation in `docs/`.
