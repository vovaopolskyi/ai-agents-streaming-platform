# ADR 001: Local Python foundation before streaming infrastructure

Status: accepted for Day 1. The pipeline below is the intended architecture;
only the synthetic purchase-event generator is implemented.

## Context

This learning project will process synthetic e-commerce events and use an AI
assistant to diagnose the streaming pipeline. The first milestone must run and
be testable without brokers, cloud accounts, credentials, or paid services.

## Decision

Start with a Python 3.11+ package using the standard library at runtime. Keep
the immutable purchase-event dataclass and factory in `events.py`, and event
iteration and command-line handling in `generator.py`.

Each event carries a UUID4 identifier, a purchase type, a synthetic user ID,
an integer amount in demo units, and a UTC creation timestamp. The CLI writes
one JSON object per line to standard output. Count and interval are explicit
arguments; the optional seed repeats user IDs and amounts only.

Use pytest for the event contract and generator behavior, Ruff for lint, and
GitHub Actions to check installation, tests, and lint on pushes and pull requests.
Keep credentials and machine-specific settings outside Git. `.env.example`
documents future service settings; the Day 1 generator does not read them.

## Planned pipeline

```text
Synthetic events -> Kafka -> Flink -> S3-compatible storage / aggregates
                              |
                            metrics
                              |
                    read-only diagnostic assistant
                              |
                  recommendations + human approval
```

## Design principles

1. Data plane (event processing) separate from control plane (AI diagnostics).
2. Reproducible, measurable pipeline; no claim of end-to-end exactly-once until verified.
3. Clear recovery testing, schema checks, and idempotent outputs where possible.
4. Agent least privilege, audit logs, human-in-the-loop operations.
5. Cost measurements compare full operational cost, not VM price alone.

## Alternatives considered

- Start with Kafka and Flink immediately: delays the first working example and
  makes event-contract checks depend on infrastructure.
- Put generation, processing, and diagnostics in one script: reduces initial
  file count but couples independent responsibilities and makes later adapters
  harder to test.

## Consequences

The foundation is small, portable, and testable offline after development tools
are installed. It can later feed a broker through a separate adapter.

Day 1 provides no persistence, delivery guarantees, external-event validation,
streaming job, diagnostic assistant, or deployment automation. Dataclasses do
not validate externally supplied data. Seeded runs still receive fresh UUIDs
and timestamps. Python 3.11/3.12 editable installation on Windows may require
an ASCII project path; Python 3.13+ supports Unicode paths for this workflow.

## Day 1 acceptance evidence

- A clean editable installation imports the package and runs the CLI.
- CLI output contains the requested number of parseable purchase events.
- Tests check serialization, immutability, UUIDs, UTC timestamps, field ranges,
  count, interval behavior, invalid negative inputs, and CLI output.
- Tests and lint pass locally; CI runs the same checks.

## Future streaming MVP acceptance evidence

A repeatable demo, integration test artifacts, observed checkpoint recovery, input/output reconciliation, a diagnostic recommendation with traceable metrics, and cost measurements.
