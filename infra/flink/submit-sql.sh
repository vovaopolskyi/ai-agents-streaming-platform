#!/usr/bin/env sh
set -eu

REST_URL="${FLINK_REST_URL:-http://localhost:8081}"
SQL_DIR="${FLINK_SQL_DIR:-/opt/flink/sql}"
JOB_NAME="${FLINK_JOB_NAME:-streaming-platform-initial-job}"
COMBINED_SQL="$(mktemp /tmp/flink_submit_job.XXXXXX)"
cleanup() {
  rm -f "${COMBINED_SQL}" "${COMBINED_SQL}.tmp"
}
trap cleanup EXIT
trap 'cleanup; exit 130' INT
trap 'cleanup; exit 143' TERM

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
    cancel_wait=0
    while [ "${cancel_wait}" -lt 15 ]; do
      job_state="$(curl -fsS "${REST_URL}/jobs/${jid}" 2>/dev/null | sed -n 's/.*"state":"\([^"]*\)".*/\1/p' || true)"
      if [ -n "${job_state}" ] && [ "${job_state}" != "RUNNING" ] && [ "${job_state}" != "CANCELING" ]; then
        break
      fi
      cancel_wait=$((cancel_wait + 1))
      sleep 1
    done
  done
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

case "${JOB_NAME}" in
  *"'"*|*";"*|*"
"*)
    echo "Invalid FLINK_JOB_NAME: must not contain quotes, semicolons, or newlines" >&2
    exit 1
    ;;
esac

for file in ${SQL_FILES}; do
  if [ ! -f "${file}" ]; then
    echo "Missing SQL file: ${file}" >&2
    exit 1
  fi
  cat "${file}" >> "${COMBINED_SQL}"
  printf '\n' >> "${COMBINED_SQL}"
  if [ "$(basename "${file}")" = "00_bootstrap.sql" ]; then
    printf "SET 'pipeline.name' = '%s';\n" "${JOB_NAME}" >> "${COMBINED_SQL}"
  fi
done

if [ -n "${S3_BUCKET:-}" ] && [ "${S3_BUCKET}" != "streaming-events" ]; then
  if ! printf '%s' "${S3_BUCKET}" | grep -Eq '^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$'; then
    echo "Invalid S3_BUCKET name: ${S3_BUCKET}" >&2
    exit 1
  fi
  sed "s|s3a://streaming-events/|s3a://${S3_BUCKET}/|g" "${COMBINED_SQL}" > "${COMBINED_SQL}.tmp"
  mv "${COMBINED_SQL}.tmp" "${COMBINED_SQL}"
fi

if [ -n "${FLINK_KAFKA_GROUP_ID:-}" ] && [ "${FLINK_KAFKA_GROUP_ID}" != "flink-sql-initial" ]; then
  if ! printf '%s' "${FLINK_KAFKA_GROUP_ID}" | grep -Eq '^[a-zA-Z0-9._-]+$'; then
    echo "Invalid FLINK_KAFKA_GROUP_ID: ${FLINK_KAFKA_GROUP_ID}" >&2
    exit 1
  fi
  sed "s|'properties.group.id' = 'flink-sql-initial'|'properties.group.id' = '${FLINK_KAFKA_GROUP_ID}'|g" "${COMBINED_SQL}" > "${COMBINED_SQL}.tmp"
  mv "${COMBINED_SQL}.tmp" "${COMBINED_SQL}"
fi

echo "Submitting Flink SQL statements from: ${SQL_FILES}"
/opt/flink/bin/sql-client.sh -f "${COMBINED_SQL}"
