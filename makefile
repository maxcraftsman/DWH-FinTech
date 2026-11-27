.PHONY: up down init-cdc generate-traffic test-dq ingest-metadata import-dashboards

NETWORK_NAME := data-pipeline_default

up:
	@docker compose up -d postgres kafka elasticsearch clickhouse
	@echo "Waiting for PostgreSQL readiness..."
	@until docker compose exec -T postgres pg_isready -U admin -d oltp_core >/dev/null 2>&1; do sleep 3; done
	@docker compose up -d debezium kafka-ui
	@echo "Waiting for Debezium REST API..."
	@until curl -fsS http://localhost:8083/connectors >/dev/null 2>&1; do sleep 5; done
	@$(MAKE) init-cdc
	@docker compose run --rm openmetadata-migrate
	@docker compose up -d airflow-webserver airflow-scheduler superset openmetadata-server
	@docker compose up -d spark-streaming

init-cdc:
	@echo "Ensuring Debezium CDC connector is registered..."
	@if curl -fsS http://localhost:8083/connectors/fintech-postgres-connector >/dev/null 2>&1; then \
		echo "Debezium connector already registered."; \
	else \
		curl --fail-with-body -sS -X POST -H "Accept:application/json" -H "Content-Type:application/json" \
			http://localhost:8083/connectors/ -d @debezium/postgres-connector.json; \
	fi

generate-traffic:
	@echo "Starting transaction and fraud-event generator..."
	python generator/produce_transactions.py

test-dq:
	@echo "Running dbt models, SCD2 snapshot, DQ/reconciliation tests, and docs generation..."
	docker exec fintech-airflow-scheduler bash -c "export PATH=/home/airflow/.local/bin:\$$PATH && cd /opt/airflow/dbt && dbt run --profiles-dir . && dbt snapshot --profiles-dir . && dbt test --profiles-dir . && dbt docs generate --profiles-dir ."

import-dashboards:
	@test -f superset/risk_antifraud_dashboard.zip || (echo "Missing superset/risk_antifraud_dashboard.zip"; exit 1)
	@test -f superset/executive_overview_dashboard.zip || (echo "Missing superset/executive_overview_dashboard.zip"; exit 1)
	docker cp superset/import_dashboards.py fintech-superset:/tmp/import_dashboards.py
	docker exec fintech-superset python /tmp/import_dashboards.py
	docker exec fintech-superset python -c "from sqlalchemy import create_engine,text; e=create_engine('postgresql+psycopg2://admin:admin@postgres:5432/dwh'); c=e.connect(); print('PostgreSQL DWH:', c.execute(text('select current_database()')).scalar()); c.close(); e.dispose()"
	docker exec fintech-superset python -c "import urllib.request; u='http://clickhouse:8123/?user=admin&password=admin&query=SELECT%201'; r=urllib.request.urlopen(u,timeout=10); print('ClickHouse:',r.status,r.read().decode().strip())"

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
	docker compose down -v
