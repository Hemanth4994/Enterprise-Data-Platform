# DE-01: Enterprise Data Platform with Orchestration and Data Quality

An end-to-end governed data platform ingesting OLTP changes (Debezium CDC), batch CSV datasets (Olist E-Commerce schema), and external REST API data (Open-Meteo) into a PostgreSQL warehouse with Great Expectations quality gates, incremental dbt models, DataHub lineage, and SLA alerting.

## Tech Stack
- **Orchestration:** Apache Airflow 2.9 (`LocalExecutor`)
- **Change Data Capture:** Debezium PostgreSQL Connector + Apache Kafka
- **Storage & Warehouse:** PostgreSQL 15 (`source-postgres` OLTP + `warehouse-postgres` OLAP)
- **Transformations:** dbt-postgres (staging -> intermediate -> incremental marts)
- **Data Quality:** Great Expectations suites + fail-fast pipeline gate
- **Governance & Lineage:** DataHub ingestion recipes + lineage emitter
- **Containerization:** Docker Compose

## Quick Start
```bash
cp .env.example .env
make init-data      # Generate deterministic Olist sample CSVs
make test           # Run automated unit & pipeline tests
make up             # Start PostgreSQL, Kafka, Debezium, and Airflow
make register-cdc   # Register Debezium PostgreSQL connector
make dq-check       # Run standalone Great Expectations DQ gate
make dbt-run        # Execute dbt models and schema tests
```

## Project Structure
- `docker-compose.yml` & `docker/`: Source OLTP DB (`wal_level=logical`), Warehouse DB, Kafka, Debezium, Airflow.
- `airflow/dags/enterprise_platform_dag.py`: Orchestrates ingestion, DQ gate, dbt build, DataHub lineage, and SLA callbacks.
- `src/ingestion/`: CSV upsert ingestor, Open-Meteo REST API ingestor, and sample dataset generator.
- `debezium/` & `src/cdc/`: Debezium PostgreSQL connector JSON, registration script, and CDC envelope parser.
- `dbt_project/`: Staging views, enriched intermediate table, incremental `mart_daily_revenue`, and dbt schema tests.
- `great_expectations/` & `src/quality/`: Expectation suite and fail-fast DQ gate.
- `datahub/`: PostgreSQL/dbt ingestion recipes and lineage snapshot exporter.
- `src/monitoring/` & `docs/`: SLA alert callbacks, Operations Runbook, Architecture Diagram, Test Results, Presentation Outline, and Individual Reflection.
