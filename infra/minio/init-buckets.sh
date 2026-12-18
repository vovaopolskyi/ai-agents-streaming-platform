#!/usr/bin/env sh
set -eu

ENDPOINT="${MINIO_INTERNAL_ENDPOINT:-http://minio:9000}"
ACCESS_KEY="${S3_ACCESS_KEY:-minioadmin}"
SECRET_KEY="${S3_SECRET_KEY:-minioadmin}"
LANDING_BUCKET="${S3_BUCKET:-streaming-events}"

export MC_CONFIG_DIR="${MC_CONFIG_DIR:-/tmp/.mc}"

echo "Configuring MinIO client alias against ${ENDPOINT}..."
mc alias set local "${ENDPOINT}" "${ACCESS_KEY}" "${SECRET_KEY}" >/dev/null

echo "Ensuring landing bucket '${LANDING_BUCKET}' exists..."
mc mb --ignore-existing "local/${LANDING_BUCKET}"

echo "Current MinIO buckets:"
mc ls local
