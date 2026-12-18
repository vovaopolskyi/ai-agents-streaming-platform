#!/usr/bin/env sh
set -eu

REST_URL="${FLINK_REST_URL:-http://localhost:8081}"
SQL_DIR="${FLINK_SQL_DIR:-/opt/flink/sql}"
JOB_NAME="${FLINK_JOB_NAME:-streaming-platform-initial-job}"
COMBINED_SQL="/tmp/flink_submit_job.sql"

echo "Waiting for Flink JobManager and TaskManager at ${REST_URL}..."
attempt=0
until overview="$(curl -fsS "${REST_URL}/overview" 2>/dev/null)" && printf '%s' "${overview}" | grep -Eq '"taskmanagers":[1-9]'; do
  attempt=$((attempt + 1))
  if [ "${attempt}" -ge 45 ]; then
    echo "Timed out waiting for Flink TaskManager registration at ${REST_URL}" >&2
    exit 1
  fi
  sleep 1
done

running_jobs="$(curl -fsS "${REST_URL}/jobs/overview" | tr '{' '\n' | grep -F "\"name\":\"${JOB_NAME}\"" | grep -F '"state":"RUNNING"' || true)"
if [ -n "${running_jobs}" ]; then
  if [ "${FLINK_REPLACE_RUNNING:-0}" != "1" ]; then
    echo "Flink job '${JOB_NAME}' is already RUNNING; skipping duplicate submit (set FLINK_REPLACE_RUNNING=1 to replace)."
    exit 0
  fi
  for jid in $(printf '%s\n' "${running_jobs}" | sed -n 's/.*"jid":"\([^"]*\)".*/\1/p'); do
    echo "Cancelling existing Flink job ${jid}..."
    curl -fsS -X PATCH "${REST_URL}/jobs/${jid}?mode=cancel" >/dev/null
  done
  sleep 2
fi

if [ "$#" -gt 0 ]; then
  SQL_FILES="$*"
else
  SQL_FILES="${SQL_DIR}/00_bootstrap.sql ${SQL_DIR}/01_kafka_source.sql ${SQL_DIR}/02_print_sink.sql ${SQL_DIR}/03_source_to_sink.sql"
fi

: > "${COMBINED_SQL}"
if [ -n "${FLINK_SAVEPOINT_PATH:-}" ]; then
  case "${FLINK_SAVEPOINT_PATH}" in
    *"'"*|*";"*|*"
"*)
      echo "Invalid FLINK_SAVEPOINT_PATH: must not contain quotes, semicolons, or newlines" >&2
      exit 1
      ;;
  esac
  printf "SET 'execution.savepoint.path' = '%s';\n" "${FLINK_SAVEPOINT_PATH}" >> "${COMBINED_SQL}"
fi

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
