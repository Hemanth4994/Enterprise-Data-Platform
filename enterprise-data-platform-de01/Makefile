.PHONY: up down init-data register-cdc test dbt-run dq-check

up:
	docker compose up -d

down:
	docker compose down -v

init-data:
	python3 src/ingestion/generate_sample_data.py

register-cdc:
	bash debezium/register_connector.sh

dq-check:
	python3 src/quality/run_dq_checks.py --input data/raw/orders.csv --items data/raw/order_items.csv

dbt-run:
	cd dbt_project && dbt run --profiles-dir . && dbt test --profiles-dir .

test:
	pytest -v tests/
