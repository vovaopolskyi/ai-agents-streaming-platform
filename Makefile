.PHONY: up down clean ps logs topics-init topics-list buckets-init buckets-list health flink-health flink-sql flink-submit flink-validate flink-recovery s3-inspect s3-reconcile metrics-snapshot alerts-check replay test lint format check

PYTHON ?= python

up:
	docker compose up -d --wait

down:
	docker compose down

clean:
	docker compose down --volumes --remove-orphans

ps:
	docker compose ps

logs:
	docker compose logs --tail=100

topics-init:
	docker compose run --rm kafka-init

topics-list:
	docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --list

buckets-init:
	docker compose run --rm minio-init

buckets-list:
	docker compose run --rm --entrypoint /bin/sh minio-init -c 'mc alias set local http://minio:9000 "$${S3_ACCESS_KEY:-minioadmin}" "$${S3_SECRET_KEY:-minioadmin}" >/dev/null && mc ls local'

health:
	docker compose exec -T kafka /opt/kafka/bin/kafka-broker-api-versions.sh --bootstrap-server localhost:9092

flink-health:
	$(PYTHON) -m streaming_platform.flink.health

flink-sql:
	docker compose exec flink-jobmanager /opt/flink/bin/sql-client.sh -i /opt/flink/sql/00_bootstrap.sql

flink-submit:
	docker compose exec -T flink-jobmanager /bin/sh /opt/flink/submit-sql.sh

flink-validate:
	$(PYTHON) -m streaming_platform.flink.sql_validate

flink-recovery:
	$(PYTHON) -m streaming_platform.flink.recovery

s3-inspect:
	$(PYTHON) -m streaming_platform.storage.inspect_files

s3-reconcile:
	$(PYTHON) -m streaming_platform.storage.reconcile

metrics-snapshot:
	$(PYTHON) -m streaming_platform.monitoring.snapshot

alerts-check:
	$(PYTHON) -m streaming_platform.monitoring.alerts

replay:
	$(PYTHON) -m streaming_platform.replay --input tests/fixtures/valid_events.json

test:
	$(PYTHON) -m pytest -q

lint:
	$(PYTHON) -m ruff check .

format:
	$(PYTHON) -m ruff format --check .

check: test lint format
