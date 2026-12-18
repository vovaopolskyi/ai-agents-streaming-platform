# Minimum S3 / IAM Permissions

Per [AGENTS.md](../AGENTS.md) least-privilege rules, production S3 deployments must separate **Data Plane writer permissions** (used by Apache Flink) from **Read-Only inspection permissions** (used by reconciliation, file-size auditing, and AI diagnostic agents).

Local development uses test-only `minioadmin` credentials inside [docker-compose.yml](../docker-compose.yml) and [.env.example](../.env.example); never commit real AWS credentials or reuse root/admin keys in staging or production.

## 1. Flink Data Plane Writer Policy (Scoped Prefix Only)

Apache Flink's `s3-fs-hadoop` (`s3a://`) connector requires listing bucket prefixes, reading/writing/aborting multipart parts during checkpointed commits, and creating/deleting temporary staging objects under `raw/`:

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "ListLandingPrefixOnly",
      "Effect": "Allow",
      "Action": [
        "s3:ListBucket",
        "s3:ListBucketMultipartUploads",
        "s3:GetBucketLocation"
      ],
      "Resource": "arn:aws:s3:::streaming-events",
      "Condition": {
        "StringLike": {
          "s3:prefix": ["raw/*", "aggregates/*"]
        }
      }
    },
    {
      "Sid": "ReadWriteLandingObjects",
      "Effect": "Allow",
      "Action": [
        "s3:GetObject",
        "s3:PutObject",
        "s3:DeleteObject",
        "s3:AbortMultipartUpload",
        "s3:ListMultipartUploadParts"
      ],
      "Resource": [
        "arn:aws:s3:::streaming-events/raw/*",
        "arn:aws:s3:::streaming-events/aggregates/*"
      ]
    }
  ]
}
```

Explicitly **excluded**: `s3:CreateBucket`, `s3:DeleteBucket`, `s3:PutBucketPolicy`, `iam:*`, and wildcard `s3:*`.

## 2. Inspection, Reconciliation, and Agent Control Plane Policy (Read-Only)

Tools such as [inspect_files.py](../src/streaming_platform/storage/inspect_files.py) and [reconcile.py](../src/streaming_platform/storage/reconcile.py) only require read access:

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "ListPrefixReadOnly",
      "Effect": "Allow",
      "Action": ["s3:ListBucket"],
      "Resource": "arn:aws:s3:::streaming-events",
      "Condition": {
        "StringLike": {
          "s3:prefix": ["raw/*", "aggregates/*"]
        }
      }
    },
    {
      "Sid": "ReadLandingObjectsOnly",
      "Effect": "Allow",
      "Action": ["s3:GetObject"],
      "Resource": [
        "arn:aws:s3:::streaming-events/raw/*",
        "arn:aws:s3:::streaming-events/aggregates/*"
      ]
    }
  ]
}
```
