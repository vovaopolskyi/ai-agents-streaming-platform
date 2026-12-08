# AI Agents Streaming Data Platform

A learning project for generating synthetic e-commerce events and, eventually,
diagnosing a streaming pipeline with an AI assistant.

The current implementation is a local Python package that writes purchase events
as newline-delimited JSON to standard output. Kafka, Flink, object storage,
monitoring, and AI integrations are future components.

## Repository structure

```text
.
|-- src/streaming_platform/
|   |-- __init__.py          # Package marker
|   |-- events.py            # PurchaseEvent dataclass and event factory
|   `-- generator.py         # Iterator and command-line interface
|-- tests/
|   `-- test_*.py            # Event and generator checks
|-- .github/workflows/
|   `-- python-ci.yml        # Install, tests, and lint on pushes and pull requests
|-- docs/
|   `-- ARCHITECTURE.md      # Initial architecture decision and planned pipeline
|-- .env.example             # Example settings for future services
|-- .gitignore               # Excludes environments, secrets, and local planning files
|-- pyproject.toml           # Package metadata, dependencies, and tool configuration
`-- README.md               # Project documentation
```

## Quick start

Requires Python 3.11 or newer. The current generator needs no external services
or credentials. Run these commands from the repository root.

Windows PowerShell (Python 3.13 or newer recommended for paths containing Unicode):

```powershell
py -3 -m venv .venv
$env:PYTHONUTF8 = '1'
.\.venv\Scripts\python.exe -m pip install -e '.[dev]'
.\.venv\Scripts\python.exe -m streaming_platform.generator --count 5 --interval 0
.\.venv\Scripts\python.exe -m pytest -q
.\.venv\Scripts\python.exe -m ruff check .
```

Linux/macOS:

```bash
python3 -m venv .venv
.venv/bin/python -m pip install -e '.[dev]'
.venv/bin/python -m streaming_platform.generator --count 5 --interval 0
.venv/bin/python -m pytest -q
.venv/bin/python -m ruff check .
```

The development extra installs pytest and Ruff; the package has no runtime
dependencies. Editable installation makes changes in `src/` available immediately.
On Windows, Python 3.11/3.12 editable installations can fail if the project path
contains characters outside the system encoding. The UTF-8 setting above handles
terminal output, but does not fix that editable-install limitation. Create a new
environment with Python 3.13+ for such paths. To keep an existing Python 3.11/3.12
environment, use `.\.venv\Scripts\python.exe -m pip install '.[dev]'` instead of
the editable installation command and reinstall after source changes.

## Event generation

`PurchaseEvent` is a frozen dataclass. `make_purchase_event()` creates an event,
and `to_dict()` returns its fields for JSON serialization. `generate()` yields
one dictionary at a time; the CLI prints each dictionary on its own line.

| Field | Generated value |
| --- | --- |
| `event_id` | Random UUID version 4, encoded as a string |
| `event_type` | Always `purchase` |
| `user_id` | Integer from 1 through 1,000 |
| `amount` | Integer from 10 through 500, in synthetic demo units |
| `timestamp` | ISO 8601 creation time with UTC offset `+00:00` |

The CLI accepts:

- `--count`: number of events, default `5`; `0` produces no output.
- `--interval`: delay in seconds between events, default `0`; no final delay.
- `--seed`: optional integer that repeats the generated user IDs and amounts.

Negative counts or intervals are rejected. UUIDs and timestamps remain new on
each run, even with the same seed. Amounts have no currency or real payment meaning.

## Architecture decision

The accepted [initial architecture decision](docs/ARCHITECTURE.md) records the
scope, alternatives, and consequences of the local-first foundation.

Start with a small Python package and synthetic data so event generation can be
tested without infrastructure. Keep the event model separate from CLI concerns.
The dataclass uses only the standard library, making the initial package easy to
run; it does not validate externally supplied events at runtime.

The intended pipeline separates event processing from diagnostics:

```text
Synthetic events -> Kafka -> Flink -> S3-compatible storage / aggregates
                              |
                            metrics
                              |
                    read-only diagnostic assistant
                              |
                  recommendations + human approval
```

The assistant will first observe metrics and propose changes. Any later write
actions require explicit approval and an audit record. This separation keeps
diagnostic failures from directly changing the event-processing path.

## Acceptance criteria

The local foundation is ready when:

- A clean editable installation imports the package successfully.
- The CLI emits the requested number of parseable purchase events.
- Tests check the event contract, field ranges, and generator behavior.
- Tests and lint pass locally, with the same checks configured in CI.

CI checks installation, tests, and lint on Linux with Python 3.11 and 3.14, and
on Windows with Python 3.14. These checks cover the Day 1 foundation only.

The eventual streaming MVP needs a repeatable demonstration with input/output
reconciliation, measured checkpoint recovery, a diagnostic recommendation tied to
observed metrics, and documented throughput and operating-cost measurements.
Those integration criteria have not been demonstrated by this local generator.

## Current limitations

Only purchase events and standard output are supported. Events are not persisted
or sent to a broker. The example environment file documents future connection
settings; the generator does not read it. There is no input-event parser,
streaming job, diagnostic assistant, or deployment automation yet.

Exactly-once processing is an unverified target for a future source/sink
configuration. Use synthetic data only and keep real credentials outside Git.
