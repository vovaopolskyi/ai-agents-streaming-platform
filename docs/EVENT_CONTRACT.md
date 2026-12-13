# Streaming Event Contract (v1.0)

This document defines the JSON/NDJSON event contract produced by the synthetic generator and validated by `streaming_platform.validation.parse_event`.

## Envelope and common fields

Every event is serialized as a single JSON object per line (NDJSON, UTF-8) and must contain all common fields:

| Field | Type | Required | Constraints |
| --- | --- | --- | --- |
| `event_id` | string | Yes | Valid UUID string (generated as UUIDv4) |
| `event_type` | string | Yes | One of `purchase`, `click`, `view` |
| `user_id` | integer | Yes | Integer `>= 1` (`bool` rejected; generated `1..1000`) |
| `timestamp` | string | Yes | ISO 8601 datetime with explicit timezone/offset (normalized to UTC `+00:00`) |
| `schema_version` | string | Yes | Currently `"1.0"` |

## Event types

### `purchase`

| Field | Type | Required | Constraints |
| --- | --- | --- | --- |
| `amount` | integer | Yes | Integer `>= 1` (`bool` and floats rejected; generated `10..500`) |

```json
{"event_id":"11111111-1111-4111-8111-111111111111","event_type":"purchase","user_id":42,"amount":199,"timestamp":"2026-12-01T10:15:30+00:00","schema_version":"1.0"}
```

### `click`

| Field | Type | Required | Constraints |
| --- | --- | --- | --- |
| `page` | string | Yes | Non-empty string |
| `element` | string | Yes | Non-empty string |

```json
{"event_id":"22222222-2222-4222-8222-222222222222","event_type":"click","user_id":108,"page":"/product","element":"buy_button","timestamp":"2026-12-01T10:15:31+00:00","schema_version":"1.0"}
```

### `view`

| Field | Type | Required | Constraints |
| --- | --- | --- | --- |
| `page` | string | Yes | Non-empty string |
| `duration_ms` | integer | Yes | Integer `>= 0` (`bool` and floats rejected; generated `100..60000`) |

```json
{"event_id":"33333333-3333-4333-8333-333333333333","event_type":"view","user_id":256,"page":"/catalog","duration_ms":4200,"timestamp":"2026-12-01T10:15:32+00:00","schema_version":"1.0"}
```

## Validation and compatibility rules

1. Missing or `null` required fields raise `EventValidationError` listing the missing field names.
2. Booleans are rejected for integer fields (`user_id`, `amount`, `duration_ms`).
3. Naive timestamps (without timezone offset or `Z`) and date-only strings are rejected; valid offsets are normalized to UTC `+00:00`.
4. `schema_version` must match `"1.0"`. Breaking schema changes must increment the version string before downstream Flink or storage schemas are updated.
