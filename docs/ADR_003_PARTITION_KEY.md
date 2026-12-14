# ADR 003: Partition key selection (`user_id`) and manual offset commits

Status: accepted.

## Context

Our Kafka topics (`purchases`, `events.raw`, `events.dlq`) are provisioned with `3` partitions by default. Every record sent by `KafkaEventProducer` must choose a partitioning strategy that balances throughput with downstream Apache Flink stream processing semantics.

## Decision

1. **Use `user_id` (UTF-8 encoded string) as the Kafka partition key** in `streaming_platform.kafka.serialization.serialize_key`:
   - `librdkafka` hashes the key consistently so all events for a given `user_id` (`view`, `click`, `purchase`) land in the same partition in emission order.
2. **Disable consumer auto-commit (`enable_auto_commit=False`) by default** in `KafkaConsumerConfig` and commit offsets synchronously only after downstream processing succeeds (`consume_with_manual_commit`).

## Alternatives considered

- **No partition key (`key=None`, sticky/round-robin partitioning):**
  - *Pros:* Perfect load distribution across all 3 partitions even if one user is very active.
  - *Cons:* Events for the same user (`view` -> `click` -> `purchase`) scatter across partitions and arrive out of order for per-user stateful operators unless Flink performs an immediate network shuffle (`keyBy(user_id)`).
- **`event_id` (UUID4) as partition key:**
  - *Pros:* Uniform distribution across partitions.
  - *Cons:* Every event has a fresh UUID, which provides no ordering locality per user and behaves identically to random partitioning for user-level aggregations.
- **`event_type` as partition key:**
  - *Pros:* Groups `purchase`, `click`, and `view` separately.
  - *Cons:* With only 3 event types and uneven traffic ratios, partitions become severely skewed (e.g. `view` dominates one partition while `purchase` barely uses another).

## Consequences and known risks

- **Per-user ordering preserved:** Flink jobs reading `events.raw` receive each user's event sequence ordered per partition, simplifying sessionization and per-user aggregations.
- **Hot-key skew risk:** In production workloads where a single `user_id` (such as a bot, service account, or tenant ID) generates disproportionate traffic, one partition can experience higher consumer lag and backpressure. Monitoring per-partition consumer lag (Day 10+) and salting or sub-keying hot tenants mitigates this if observed.
- **At-least-once consumer baseline:** Manual synchronous commits avoid marking unprocessed messages as committed during crashes, though duplicate delivery remains possible if a worker crashes after processing a record and before committing its offset.
