# ADR 004: Choose JSONL (NDJSON) over Parquet for MVP object storage landing

Status: accepted.

## Context

The platform needs a durable object-storage landing format written by Apache Flink's `filesystem` connector into local MinIO (`s3a://streaming-events`) and future Amazon S3 buckets. The two candidate formats are **JSONL (Newline-Delimited JSON)** and **Apache Parquet**.

## Decision

Use **JSONL (`'format' = 'json'`)** for the MVP raw landing tier (`raw/`).

## Rationale

1. **Minimal runtime footprint ([AGENTS.md](../AGENTS.md)):** Python 3.11+ standard library reads and reconciles JSONL objects directly without adding `pyarrow` or native Parquet libraries, keeping CI and local setup fast and portable on Linux and Windows.
2. **Contract continuity:** Raw landed records stay byte-for-byte compatible with the synthetic NDJSON generator, Kafka payloads, and [EVENT_CONTRACT.md](EVENT_CONTRACT.md) (`parse_event()`).
3. **Debuggability:** Developers and operators can inspect landed `s3a://` files directly using `cat`, `jq`, or the MinIO console during early MVP testing and failure-recovery drills.
4. **Flink SQL compatibility:** `flink:1.20.1` ships JSON formatting cleanly alongside `flink-s3-fs-hadoop` without Parquet/Hadoop dependency conflicts.

## Trade-offs and future migration

- **Higher storage and scan cost:** JSONL is uncompressed text and lacks columnar pruning or predicate pushdown.
- **Planned evolution:** Once automated reconciliation, checkpoint-committed landing, and AI operations agents are stable, a periodic compaction or secondary sink tier can convert closed UTC hourly/daily JSONL partitions into compressed Parquet without changing upstream ingestion.
