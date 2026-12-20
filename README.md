# AI Agents Streaming Data Platform

A learning project for generating synthetic e-commerce events and, eventually,
diagnosing a streaming pipeline with an AI assistant.

The current implementation includes a local synthetic event generator and
validator, a single-node Apache Kafka KRaft Docker Compose environment, Kafka
producer/consumer adapters using `confluent-kafka`, and Apache Flink 1.20.1
event-time SQL transformations (watermarks, tumbling windows, daily/per-user
aggregations, and dead-letter routing plans). Checkpoints, S3/MinIO landing,
monitoring, and AI diagnostics are future components.

## Repository structure

```text
.
|-- src/streaming_platform/
|   |-- __init__.py          # Package marker
|   |-- config.py            # GeneratorConfig, env loading, and input validation
|   |-- dev.py               # Cross-platform dev runner (Docker, tests, lint)
|   |-- env.py               # Zero-dependency .env fallback loader for local CLIs
|   |-- events.py            # Purchase, click, and view event schemas and factories
|   |-- flink/               # Flink health, SQL validation, checkpoints, and recovery CLI
|   |-- generator.py         # Event stream iterator and CLI entrypoint
|   |-- kafka/               # Kafka serialization, producer, consumer, and offset example
|   |-- logging_utils.py     # Structured JSON stderr logging configuration
|   |-- monitoring/          # Flink/Kafka metrics snapshots, lag observer, and alert rules
|   |-- replay.py            # Sample dataset replay CLI into Kafka
|   |-- storage/             # MinIO/S3 config, SigV4 client, partition layout, inspect & reconcile CLI
|   |-- validation.py        # Runtime event parsing and schema validation
|   `-- writer.py            # NDJSON output writer and event counters
|-- tests/
|   |-- fixtures/            # Reusable valid and invalid event JSON fixtures
|   `-- test_*.py            # Event, config, writer, validation, logging, CLI, Kafka, Flink checks
|-- .github/workflows/
|   `-- python-ci.yml        # Install, tests, lint, and formatting on pushes/PRs
|-- docs/
|   |-- ARCHITECTURE.md           # Initial architecture decision and planned pipeline
|   |-- ADR_002_ERROR_HANDLING.md # Error-handling, logging, and dead-letter strategy
|   |-- ADR_003_PARTITION_KEY.md  # Partition key (user_id) and manual commit ADR
|   |-- ADR_004_LANDING_FORMAT.md # JSONL vs Parquet object-storage landing ADR
|   |-- EVENT_CONTRACT.md         # Event envelope, fields, and validation contract
|   |-- EXACTLY_ONCE_ACCEPTANCE_CRITERIA.md # End-to-end exactly-once verification gates
|   |-- FLINK_WEB_UI.md           # Apache Flink Web UI and SQL job walkthrough
|   |-- INVALID_EVENT_SIDE_PATH.md# Two-tier Flink dead-letter routing plan
|   |-- KAFKA_LISTENERS.md        # Local Kafka KRaft listener and port mapping guide
|   |-- KAFKA_TROUBLESHOOTING.md  # Common Kafka startup and Docker Compose fixes
|   |-- LATE_EVENT_HANDLING_S3.md # Late-event partition and _SUCCESS behavior in S3 landing
|   |-- METRICS_DASHBOARD_WALKTHROUGH.md # Flink Web UI and monitoring CLI walkthrough
|   |-- METRICS_LIMITATIONS.md  # Polling, backpressure sampling, and alert scope limits
|   |-- NETWORK_TOPOLOGY.md       # Host and Docker bridge network diagram
|   |-- OUT_OF_ORDER_SEMANTICS.md # Event-time, watermarks, and late-event handling
|   |-- SINK_LIMITATIONS.md       # Why current print/DLQ sinks are at-least-once
|   |-- S3_PERMISSION_MINIMUMS.md # Least-privilege IAM policies for S3 landing and read-only checks
|   |-- SOURCE_OFFSET_RESTORATION.md # Kafka source offset restoration from checkpoints
|   `-- TOPIC_NAMING.md           # Topic naming, partitions, and retention rules
|-- docker-compose.yml            # Local Kafka KRaft, Apache Flink 1.20.1, and MinIO stack
|-- infra/
|   |-- flink/                    # Flink Dockerfile, SQL definitions, and submit script
|   |-- kafka/                    # Kafka topic initialization scripts
|   `-- minio/                    # MinIO bucket initialization scripts
|-- Makefile                      # Linux/macOS shortcuts for compose and checks
|-- .env.example             # Example generator and future service settings
|-- .gitignore               # Excludes environments, secrets, sample data, and local plans
|-- AGENTS.md                # Repository rules and workflow instructions for agents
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
.\.venv\Scripts\python.exe -m ruff format --check .
```

Linux/macOS:

```bash
python3 -m venv .venv
.venv/bin/python -m pip install -e '.[dev]'
.venv/bin/python -m streaming_platform.generator --count 5 --interval 0
.venv/bin/python -m pytest -q
.venv/bin/python -m ruff check .
.venv/bin/python -m ruff format --check .
```

The development extra installs pytest and Ruff; `confluent-kafka>=2.13` is the
only external runtime dependency (used by Kafka producer/consumer and lag
adapters), while event generation, validation, Flink REST/checkpoints, MinIO/S3
SigV4 storage, and alerting rely solely on Python 3.11+ standard library modules.
Editable installation makes changes in `src/` available immediately.
On Windows, Python 3.11/3.12 editable installations can fail if the project path
contains characters outside the system encoding. The UTF-8 setting above handles
terminal output, but does not fix that editable-install limitation. Create a new
environment with Python 3.13+ for such paths. To keep an existing Python 3.11/3.12
environment, use `.\.venv\Scripts\python.exe -m pip install '.[dev]'` instead of
the editable installation command and reinstall after source changes.

## Event generation

`PurchaseEvent`, `ClickEvent`, and `ViewEvent` are frozen dataclasses with
`schema_version = "1.0"`. `make_event()` dispatches by `event_type`, and
`to_dict()` returns fields for JSON serialization. `generate()` and
`generate_from_config()` yield one dictionary at a time; `write_ndjson()` writes
each dictionary on its own line to standard output or a file.

Common fields across all event types:

| Field | Generated value |
| --- | --- |
| `event_id` | UUID version 4 (deterministic when `--seed` is set) |
| `event_type` | `purchase`, `click`, or `view` |
| `user_id` | Integer from 1 through 1,000 |
| `timestamp` | ISO 8601 creation time with UTC offset `+00:00` |
| `schema_version` | Schema version string (`"1.0"`) |

Type-specific fields:

- `purchase`: `amount` (integer from `10` through `500`, in synthetic demo units)
- `click`: `page` (e.g. `/home`, `/catalog`, `/product`, `/cart`, `/checkout`), `element` (e.g. `buy_button`, `nav_link`, `search_bar`, `banner`, `add_to_cart`)
- `view`: `page` (same synthetic paths), `duration_ms` (integer from `100` through `60,000`)

The CLI accepts (and overrides matching `GENERATOR_*` environment variables):

- `--count` (`GENERATOR_COUNT`): number of events, default `5`; `0` produces no output.
- `--interval` (`GENERATOR_INTERVAL`): delay in seconds between events, default `0`; no final delay.
- `--seed` (`GENERATOR_SEED`): optional integer that makes `event_id`, event type selection, and payload values reproducible.
- `--event-types` (`GENERATOR_EVENT_TYPES`): comma-separated types (e.g. `purchase,click,view`) or `all`; default `purchase`.
- `--output`, `-o` (`GENERATOR_OUTPUT_PATH`): optional NDJSON file path (creates parent directories); defaults to standard output.
- `--log-level` (`LOG_LEVEL`): JSON stderr logging level (`DEBUG`, `INFO`, `WARNING`, `ERROR`, `CRITICAL`); default `WARNING`.

See [the event contract](docs/EVENT_CONTRACT.md) for the full schema and
validation rules enforced by `parse_event()`.

Negative counts, negative or non-finite intervals, unknown event types, and
directory output paths are rejected. Timestamps reflect current UTC time on
each run unless a custom `clock` is supplied in Python code. Amounts have no
currency or real payment meaning.

### Generator examples

Generate 10 mixed events reproducibly into an NDJSON file:

```powershell
.\.venv\Scripts\python.exe -m streaming_platform.generator --count 10 --seed 42 --event-types all --output data/sample_events.ndjson
```

Configure defaults with environment variables and override count on the CLI:

```bash
GENERATOR_EVENT_TYPES="click,view" GENERATOR_SEED="7" .venv/bin/python -m streaming_platform.generator --count 5
```

## Local Kafka environment

Start the single-node KRaft Kafka broker and initialize default topics (`purchases`, `events.raw`, `events.dlq`):

```powershell
.\.venv\Scripts\python.exe -m streaming_platform.dev up
.\.venv\Scripts\python.exe -m streaming_platform.dev topics-list
.\.venv\Scripts\python.exe -m streaming_platform.dev health
.\.venv\Scripts\python.exe -m streaming_platform.dev clean
```

On Linux/macOS you can also use `make up`, `make topics-list`, `make buckets-init`, `make buckets-list`, `make health`, `make flink-health`, `make flink-validate`, `make s3-inspect`, `make s3-reconcile`, `make metrics-snapshot`, `make alerts-check`, `make replay`, `make flink-submit`, and `make clean`. To run the live Docker Compose, Kafka, MinIO, and Flink integration tests:

```powershell
$env:RUN_DOCKER_TESTS = '1'
.\.venv\Scripts\python.exe -m pytest tests/test_docker_compose.py tests/test_kafka_integration.py tests/test_minio_integration.py tests/test_flink_smoke.py tests/test_flink_transformations.py tests/test_flink_recovery.py tests/test_s3_landing.py tests/test_monitoring_integration.py -v
```

Validate Flink SQL scripts statically, inspect recovery/checkpoints/S3 files, or submit the initial streaming job:

```powershell
.\.venv\Scripts\python.exe -m streaming_platform.dev flink-validate
.\.venv\Scripts\python.exe -m streaming_platform.dev flink-health
.\.venv\Scripts\python.exe -m streaming_platform.dev buckets-init
.\.venv\Scripts\python.exe -m streaming_platform.dev replay
.\.venv\Scripts\python.exe -m streaming_platform.dev flink-submit
.\.venv\Scripts\python.exe -m streaming_platform.dev flink-recovery
.\.venv\Scripts\python.exe -m streaming_platform.dev s3-inspect
.\.venv\Scripts\python.exe -m streaming_platform.dev s3-reconcile
.\.venv\Scripts\python.exe -m streaming_platform.dev metrics-snapshot
.\.venv\Scripts\python.exe -m streaming_platform.dev alerts-check
```

Run the manual offset commit consumer example against the running Kafka broker:

```powershell
.\.venv\Scripts\python.exe -m streaming_platform.kafka.manual_offset_example --topic purchases --max-messages 5
```

See [Flink Web UI guide](docs/FLINK_WEB_UI.md), [metrics walkthrough](docs/METRICS_DASHBOARD_WALKTHROUGH.md), [metrics limitations](docs/METRICS_LIMITATIONS.md), [source offset restoration](docs/SOURCE_OFFSET_RESTORATION.md), [sink limitations](docs/SINK_LIMITATIONS.md), [exactly-once acceptance criteria](docs/EXACTLY_ONCE_ACCEPTANCE_CRITERIA.md), [ADR 004 landing format](docs/ADR_004_LANDING_FORMAT.md), [S3 late-event note](docs/LATE_EVENT_HANDLING_S3.md), [S3 permission minimums](docs/S3_PERMISSION_MINIMUMS.md), [out-of-order semantics](docs/OUT_OF_ORDER_SEMANTICS.md), [invalid event side-path plan](docs/INVALID_EVENT_SIDE_PATH.md), [network topology](docs/NETWORK_TOPOLOGY.md), [listener configuration](docs/KAFKA_LISTENERS.md), [topic naming](docs/TOPIC_NAMING.md), [partition key ADR](docs/ADR_003_PARTITION_KEY.md), and [startup troubleshooting](docs/KAFKA_TROUBLESHOOTING.md).

## Architecture decision

The accepted [initial architecture decision](docs/ARCHITECTURE.md) records the
scope, alternatives, and consequences of the local-first foundation, and
[ADR 002](docs/ADR_002_ERROR_HANDLING.md) defines the validation, structured
logging, and dead-letter error-handling strategy.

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

CI checks installation, unit tests, lint, and formatting on Linux with Python
3.11 and 3.14, and on Windows with Python 3.14. Live Docker Compose integration
tests (Kafka, Flink, MinIO, failover recovery, S3 reconciliation, and live
monitoring) run locally when `RUN_DOCKER_TESTS=1` is set.

The full MVP milestone still requires AI diagnostic agents tied to observed
metrics, policy/approval workflows, end-to-end failure-injection reconciliation
for exactly-once sign-off, and documented throughput and operating-cost
measurements.

## Current limitations

Events can be generated, validated at runtime with `parse_event()`, written to
NDJSON files, published/consumed via Kafka (`streaming_platform.kafka`),
processed by Flink SQL event-time tumbling windows (`04_tumbling_windows.sql`,
`06_daily_summary.sql`, `07_per_user_aggregation.sql`), recovered across
TaskManager failures using periodic Flink checkpoints (`streaming_platform.flink.recovery`,
`streaming_platform.flink.checkpoints`), and landed into partitioned MinIO/S3 JSONL
(`08_s3_raw_landing.sql`, `streaming_platform.storage`), and observed via Flink/Kafka
metrics snapshots and rule-based alerts (`streaming_platform.monitoring`). AI diagnostic
agents and policy/approval controls are not implemented yet. `.env.example` documents
generator, Kafka, Flink, MinIO/S3, and future service settings.

End-to-end exactly-once processing is **not** claimed until all gates in
[exactly-once acceptance criteria](docs/EXACTLY_ONCE_ACCEPTANCE_CRITERIA.md) pass
under failure-injection reconciliation ([sink limitations](docs/SINK_LIMITATIONS.md)).
Use synthetic data only and keep real credentials outside Git.
