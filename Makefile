.PHONY: up down init-data register-cdc ingest-raw cdc-consume test dbt-run dq-check

up:
	docker compose up -d --build

down:
	docker compose down -v

init-data:
	python src/ingestion/generate_sample_data.py

register-cdc:
	bash debezium/register_connector.sh

ingest-raw:
	python -m src.ingestion.csv_ingestor --raw-dir data/raw
	python -m src.ingestion.api_ingestor

cdc-consume:
	python -m src.cdc.cdc_consumer --from-beginning

# Run standalone pandas data-quality gate
dq-check:
	python src/quality/run_dq_checks.py --input data/raw/orders.csv --items data/raw/order_items.csv --customers data/raw/customers.csv

dbt-run:
	cd dbt_project && dbt run --profiles-dir . && dbt test --profiles-dir .

test:
	python -m unittest discover -v tests
