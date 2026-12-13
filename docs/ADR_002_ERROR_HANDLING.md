# ADR 002: Explicit validation errors, stderr JSON logs, and future dead-letter routing

Status: accepted.

## Context

The platform is transitioning from a local synthetic event generator to an end-to-end streaming pipeline (Kafka -> Apache Flink -> S3-compatible object storage). Once external producers or upstream applications feed events, malformed payloads, missing fields, invalid numeric values, or naive timestamps will inevitably occur.

Silently coercing invalid inputs or swallowing parsing failures hides data corruption, skews aggregations, and prevents operators (and later the AI diagnostic agent) from tracing failures. Conversely, letting an error crash the entire streaming job on a single bad record hurts pipeline availability.

## Decision

1. **Fail fast at explicit boundaries with typed errors:**
   - Configuration errors (`GeneratorConfig`) raise `ValueError` during construction or environment loading and cause the CLI to exit non-zero without emitting partial data to `stdout`.
   - Event payload parsing (`streaming_platform.validation.parse_event`) raises `EventValidationError(ValueError)` with actionable diagnostics (missing field names, type violations, timestamp timezone issues, unsupported schema versions).
2. **Never mix diagnostics with data output:**
   - Valid NDJSON events go to `stdout` (or the configured `--output` file).
   - Structured JSON logs (`streaming_platform.logging_utils`) and error diagnostics go exclusively to `stderr`. Default CLI log level is `WARNING` so clean data pipelines keep `stderr` empty unless warnings/errors occur or `LOG_LEVEL` / `--log-level` is raised.
3. **Track explicit counters:**
   - `EventCounters` records total and per-type emitted counts to support future reconciliation and observability.
4. **Plan for dead-letter side-path routing in streaming jobs:**
   - In upcoming Kafka and Flink stages, records raising `EventValidationError` will be counted, logged with structured metadata, and routed to a dedicated invalid-event/dead-letter side path rather than silently dropped or allowed to poison valid aggregates.

## Consequences

- Callers and tests must treat `EventValidationError` and `ValueError` explicitly rather than relying on implicit type coercion.
- `stdout` remains safe to pipe into downstream tools (such as Kafka producers or `jq`) even when `INFO` structured JSON logging is enabled.
- Downstream Flink SQL and Python adapters can share one canonical validation contract ([EVENT_CONTRACT.md](EVENT_CONTRACT.md)) and reusable valid/invalid test fixtures (`tests/fixtures/`).
