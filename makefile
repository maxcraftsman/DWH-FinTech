.PHONY: setup test benchmark reset  up down init-cdc generate-traffic test-dq ingest-metadata import-dashboards

NETWORK_NAME = $(shell docker compose config --format json 2>/dev/null | python -c 'import json,sys; print(json.load(sys.stdin)["name"]+"_default")' 2>/dev/null)
-include .env
export DEMO_DB_PASSWORD

setup:
	python scripts/setup_env.py

test:
	python -m unittest discover -s tests -v

benchmark:
	python scripts/benchmark.py

up:
	@docker compose up -d postgres kafka elasticsearch clickhouse
	@echo "Waiting for PostgreSQL readiness..."
	@for i in $(seq 1 60); do docker compose exec -T postgres pg_isready -h 127.0.0.1 -U admin -d oltp_core >/dev/null 2>&1 && exit 0; sleep 3; done; echo "PostgreSQL readiness timeout"; exit 1
	@docker compose up -d debezium kafka-ui
	@echo "Waiting for Debezium REST API..."
	@for i in $(seq 1 60); do curl --max-time 5 -fsS http://localhost:8083/connectors >/dev/null 2>&1 && exit 0; sleep 5; done; echo "Debezium readiness timeout"; exit 1
	@$(MAKE) init-cdc
	@docker compose up -d airflow-webserver airflow-scheduler superset openmetadata-server
	@docker compose up -d spark-streaming

init-cdc:
	python scripts/init_cdc.py

generate-traffic:
	@echo "Starting transaction and fraud-event generator..."
	python generator/produce_transactions.py

test-dq:
	@echo "Running dbt models, SCD2 snapshot, DQ/reconciliation tests, and docs generation..."
	docker exec fintech-airflow-scheduler bash -c "export PATH=/home/airflow/.local/bin:\$$PATH && cd /opt/airflow/dbt && dbt source freshness --select source:oltp_core.transactions --profiles-dir . && dbt run --profiles-dir . && dbt snapshot --profiles-dir . && dbt test --profiles-dir . && dbt docs generate --profiles-dir ."

import-dashboards:
	@test -f superset/risk_antifraud_dashboard.zip || (echo "Missing superset/risk_antifraud_dashboard.zip"; exit 1)
	@test -f superset/executive_overview_dashboard.zip || (echo "Missing superset/executive_overview_dashboard.zip"; exit 1)
	docker cp superset/import_dashboards.py fintech-superset:/tmp/import_dashboards.py
	docker exec fintech-superset python /tmp/import_dashboards.py

ingest-metadata:
	@test -f .env || (echo "Missing .env. Copy .env.example to .env and set OM_JWT_TOKEN before ingestion."; exit 1)
	@grep -Eq '^OM_JWT_TOKEN=.+$$' .env || (echo "Set a valid OM_JWT_TOKEN in .env before ingestion."; exit 1)
	@docker exec fintech-airflow-scheduler bash -c "export PATH=/home/airflow/.local/bin:\$$PATH && cd /opt/airflow/dbt && dbt docs generate --profiles-dir ."
	@MSYS_NO_PATHCONV=1 docker run --rm --entrypoint "" --env-file .env --network $(NETWORK_NAME) \
		-v "$(CURDIR)/openmetadata:/configs" \
		docker.getcollate.io/openmetadata/ingestion:1.4.0 \
		metadata ingest -c /configs/postgres_dwh.yaml
	@MSYS_NO_PATHCONV=1 docker run --rm --entrypoint "" --env-file .env --network $(NETWORK_NAME) \
		-v "$(CURDIR)/openmetadata:/configs" \
		-v "$(CURDIR)/dbt/target:/opt/openmetadata/dbt-target" \
		docker.getcollate.io/openmetadata/ingestion:1.4.0 \
		metadata ingest -c /configs/dbt_lineage.yaml

down:
	docker compose down

reset:
	docker compose down -v
