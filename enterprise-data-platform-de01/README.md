# DE-01: Enterprise Data Platform with Orchestration and Data Quality

An end-to-end governed data platform ingesting OLTP changes (**Debezium WAL CDC + Kafka**), batch **Kaggle Olist Brazilian E-Commerce** datasets (`99,441` orders, `112,650` order items, `99,441` customers), and external REST API data (**Open-Meteo**) into a **PostgreSQL 15** warehouse (`raw` -> `staging` -> `intermediate` -> `marts`) with fail-fast **Great Expectations** quality gates, incremental **dbt-postgres** models, **DataHub** lineage snapshots, and **SLA** alerting.

## Tech Stack
- **Orchestration:** Apache Airflow 2.9.2 (`LocalExecutor`, custom `docker/Dockerfile.airflow`)
- **Change Data Capture:** Debezium PostgreSQL Connector (`pgoutput`, `REPLICA IDENTITY FULL`) + Apache Kafka (`confluentinc/cp-kafka:7.6.0`)
- **Storage & Warehouse:** PostgreSQL 15 (`source-postgres` OLTP on `:5433` + `warehouse-postgres` OLAP on `:5434`)
- **Transformations:** `dbt-postgres` 1.9 (`staging` views -> `intermediate` table -> incremental `marts.mart_daily_revenue`)
- **Data Quality:** Great Expectations-compatible suite + fail-fast pipeline gate (`src/quality/run_dq_checks.py`)
- **Governance & Lineage:** DataHub PostgreSQL/dbt ingestion recipes + URN lineage exporter (`datahub/emit_lineage.py`)
- **Containerization:** Docker Compose

## Verified Live Execution Summary (Real Kaggle Olist Dataset)
- **Automated Tests:** `9 / 9` passing (`python -m unittest discover -v tests`, `1.109s`).
- **Live Airflow Run (`de01_enterprise_data_platform`):** All 6 tasks (`ingest_csv_to_raw`, `ingest_weather_api_to_raw`, `consume_cdc_to_raw`, `great_expectations_dq_gate`, `dbt_run_and_test`, `emit_datahub_lineage`) succeeded end-to-end.
- **Warehouse Scale:** `99,441` orders, `112,650` line items, `99,444` CDC customers (`99,441` Olist + `3` OLTP seed rows, `0` missing customer joins), `30` live Open-Meteo rows, `634` daily rows in `marts.mart_daily_revenue` (`2016-09-04` to `2018-10-17`, `15,843,553.24` gross revenue, `91.89%` order-weighted on-time delivery rate).
- **dbt Performance:** Full-refresh `dbt run` (`1.48s`, `5/5` models) & `dbt test` (`0.67s`, `16/16` data tests); incremental `dbt run` (`6.46s`, `16/16` tests in `1.01s`).
- See [TEST_AND_PERFORMANCE_RESULTS.md](docs/TEST_AND_PERFORMANCE_RESULTS.md) for measured timings, CDC `c`/`u`/`d` verification, and real issues resolved.

## Quick Start
1. **Configure environment:**
   ```bash
   cp .env.example .env
   ```
2. **Provide Olist data (real Kaggle CSVs or deterministic sample):**
   - Place `olist_orders_dataset.csv` -> `data/raw/orders.csv`, `olist_order_items_dataset.csv` -> `data/raw/order_items.csv`, and `olist_customers_dataset.csv` -> `data/raw/customers.csv` (all `data/raw/*.csv` stay gitignored), **or** run:
     ```bash
     make init-data
     ```
3. **Run unit tests & start the Docker stack:**
   ```bash
   make test           # Run automated unit & DQ pipeline tests
   make up             # Build Airflow image and start Postgres, Kafka, Debezium, Airflow
   make register-cdc   # Register Debezium PostgreSQL logical CDC connector
   make ingest-raw     # Load CSVs & Open-Meteo API into raw / source OLTP
   make cdc-consume    # Drain Debezium customer CDC events from Kafka to warehouse raw
   make dq-check       # Run standalone Great Expectations DQ gate
   make dbt-run        # Execute dbt models and 16 schema tests
   ```

## Project Structure
- `docker-compose.yml` & `docker/`: Source OLTP DB (`wal_level=logical`), Warehouse DB, Kafka (`:9092` / `:29092`), Debezium Connect (`:8083`), and Airflow 2.9 (`:8080` via `docker/Dockerfile.airflow`).
- `airflow/dags/enterprise_platform_dag.py`: Orchestrates CSV/API/CDC ingestion, DQ gate, dbt run/test/docs, DataHub lineage, and SLA callbacks.
- `src/ingestion/`: Idempotent PostgreSQL/SQLite CSV upsert ingestor (`csv_ingestor.py`), Open-Meteo REST API ingestor (`api_ingestor.py`), and sample dataset generator (`generate_sample_data.py`).
- `debezium/` & `src/cdc/`: Debezium PostgreSQL connector JSON, idempotent registration script, and Kafka CDC consumer (`cdc_consumer.py`) with `cdc_ts_ms` deduplication and manual post-commit.
- `dbt_project/`: Schema macro (`generate_schema_name.sql`), staging views, enriched intermediate table, incremental `mart_daily_revenue`, and `16` dbt schema tests.
- `great_expectations/` & `src/quality/`: Expectation suite (`8` Olist statuses + non-null/range/referential checks) and fail-fast DQ gate.
- `datahub/`: PostgreSQL/dbt ingestion recipes and lineage snapshot exporter (`emit_lineage.py`).
- `src/monitoring/` & `docs/`: SLA alert callbacks, Operations Runbook, Architecture Diagram, Test Results, Presentation Outline, and Individual Reflection.
