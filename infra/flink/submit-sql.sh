#!/usr/bin/env sh
set -eu

REST_URL="${FLINK_REST_URL:-http://localhost:8081}"
SQL_DIR="${FLINK_SQL_DIR:-/opt/flink/sql}"
COMBINED_SQL="/tmp/flink_submit_job.sql"

echo "Waiting for Flink JobManager REST API at ${REST_URL}..."
attempt=0
until curl -fsS "${REST_URL}/overview" >/dev/null 2>&1; do
  attempt=$((attempt + 1))
  if [ "${attempt}" -ge 30 ]; then
    echo "Timed out waiting for Flink REST API at ${REST_URL}" >&2
    exit 1
  fi
  sleep 1
done

if [ "$#" -gt 0 ]; then
  SQL_FILES="$*"
else
  SQL_FILES="${SQL_DIR}/00_bootstrap.sql ${SQL_DIR}/01_kafka_source.sql ${SQL_DIR}/02_print_sink.sql ${SQL_DIR}/03_source_to_sink.sql"
fi

: > "${COMBINED_SQL}"
for file in ${SQL_FILES}; do
  if [ ! -f "${file}" ]; then
    echo "Missing SQL file: ${file}" >&2
    exit 1
  fi
  cat "${file}" >> "${COMBINED_SQL}"
  printf '\n' >> "${COMBINED_SQL}"
done

echo "Submitting Flink SQL statements from: ${SQL_FILES}"
/opt/flink/bin/sql-client.sh -f "${COMBINED_SQL}"
