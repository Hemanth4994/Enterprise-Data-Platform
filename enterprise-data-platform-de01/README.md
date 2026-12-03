# DE-01: Enterprise Data Platform with Orchestration, CDC, and Data Quality

An end-to-end governed data platform ingesting real-time OLTP changes (**PostgreSQL Logical WAL + Debezium + Apache Kafka**), batch **Kaggle Olist Brazilian E-Commerce** datasets (`99,441` orders, `112,650` order items, `99,441` customers), and external REST API forecasts (**Open-Meteo**) into a layered **PostgreSQL 15** warehouse (`raw` → `staging` → `intermediate` → `marts`) with fail-fast **Great Expectations** quality gates, incremental **dbt-postgres** transformations, **DataHub** lineage snapshots, and **SLA** alerting.

---

## Architecture

![DE-01 Enterprise Data Platform Architecture](docs/architecture.png)

```mermaid
flowchart LR
    A["Source PostgreSQL 15 (oltp.customers, wal_level=logical)"] -->|Debezium pgoutput WAL| K["Apache Kafka (olist_cdc.oltp.customers)"]
    K -->|"cdc_consumer.py (poll + post-upsert commit)"| R[("Warehouse PostgreSQL 15: raw")]
    B["Kaggle Olist CSVs (orders, order_items)"] -->|"csv_ingestor.py (execute_values upsert)"| R
    C["Open-Meteo REST API"] -->|"api_ingestor.py"| R
    R --> Q{"Great Expectations DQ Gate (run_dq_checks.py)"}
    Q -->|"Fail: Halt + Alert"| SL["SLA / Task Failure Alerts (Slack / SMTP)"]
    Q -->|"Pass (0 failures)"| D1["dbt staging (views)"]
    D1 --> D2["dbt intermediate (int_order_enriched)"]
    D2 --> D3["dbt marts (incremental mart_daily_revenue)"]
    D3 --> DH["DataHub Lineage & Catalog (lineage_snapshot.json)"]
```

---

## Tech Stack

| Layer | Technology | Role in Platform |
| :--- | :--- | :--- |
| **Orchestration** | Apache Airflow `2.9.2` (`LocalExecutor`, `docker/Dockerfile.airflow`) | Schedules & executes the 6-task DAG (`de01_enterprise_data_platform`) with retries, 30m SLAs, and failure callbacks |
| **Change Data Capture** | Debezium Connect `2.6` (`pgoutput`, `REPLICA IDENTITY FULL`) + Confluent Kafka `7.6.0` | Captures OLTP `r`/`c`/`u`/`d` customer events via logical replication slots and streams to Kafka |
| **Databases** | PostgreSQL `15` (`source-postgres` `:5433`, `warehouse-postgres` `:5434`) | Separates transactional OLTP source from layered analytical warehouse (`raw`, `staging`, `intermediate`, `marts`) |
| **Transformations** | `dbt-core 1.9.11` / `dbt-postgres 1.9.1` | Builds staging views, enriched intermediate table, and incremental daily revenue & delivery SLA mart + `16` data tests |
| **Data Quality** | Great Expectations suite (`orders_suite.json`) + `src/quality/run_dq_checks.py` | Fail-fast gate enforcing non-nulls, PK/composite-PK uniqueness, domain statuses, price/freight bounds, and FK integrity |
| **Governance & Lineage** | DataHub ingestion recipes + `datahub/emit_lineage.py` | Exports PostgreSQL & dbt URN lineage graph (`raw` → `staging` → `intermediate` → `marts`) |
| **Containerization** | Docker Compose (`8` services + `airflow-init`) | Reproducible local multi-service stack with healthchecks and persistent volumes |

---

## Live Execution Results (Real Kaggle Olist Dataset)

All components were executed end-to-end against the real Kaggle **Brazilian E-Commerce Public Dataset by Olist** (`olist_orders_dataset.csv`, `olist_order_items_dataset.csv`, `olist_customers_dataset.csv`) via Docker Compose and Airflow (`run_id: olist_live_20261203_194326`).

### 1. Warehouse Layer Reconciliation (`enterprise_dw`)

| Layer / Table | Materialization | Verified Row Count | Notes |
| :--- | :--- | ---: | :--- |
| `oltp.customers` (source) | OLTP Table | `99,444` | `99,441` Olist customers + `3` `init_source.sql` seed rows |
| `raw.raw_orders_csv` | Raw Table | `99,441` | `2016-09-04` to `2018-10-17` (`8` statuses) |
| `raw.raw_order_items_csv` | Raw Table | `112,650` | `price` `0.85`–`6,735.00`; `freight_value` `0.00`–`409.68` |
| `raw.raw_customers_cdc` | Raw Table (CDC) | `99,444` | Replicated from `source-postgres` via Debezium → Kafka |
| `raw.raw_weather_api` | Raw Table (API) | `30` | `10` days × `3` hubs (`Sao Paulo`, `Rio de Janeiro`, `Belo Horizonte`) |
| `staging.stg_orders` | dbt View | `99,441` | Normalized status + cast timestamps + `order_date` |
| `staging.stg_order_items` | dbt View | `112,650` | `gross_line_total = price + freight_value` |
| `staging.stg_customers` | dbt View | `99,444` | Excludes tombstoned deletes (`WHERE cdc_op <> 'd'`) |
| `intermediate.int_order_enriched` | dbt Table | `99,441` | `0` missing customer joins; `88,649 / 96,476` (`91.89%`) on-time deliveries |
| `marts.mart_daily_revenue` | dbt Incremental | `634` | `99,441` orders, `96,478` delivered, `13,591,643.70` merchandise + `2,251,909.54` freight = **`15,843,553.24` gross revenue** |

### 2. Measured Pipeline & Transformation Timings

- **Airflow DAG (`de01_enterprise_data_platform`):** `6 / 6` tasks succeeded (`ingest_csv_to_raw`: `18.38s`, `ingest_weather_api_to_raw`: `3.27s`, `consume_cdc_to_raw`: `2m 20s` across `190,125` Kafka events, `great_expectations_dq_gate`: `1.83s`, `dbt_run_and_test`: `23.60s`, `emit_datahub_lineage`: `0.56s`).
- **dbt Benchmarks (`.venv` on `99,441` orders):**
  - `dbt run --full-refresh`: **`1.48s`** (`5 / 5` models) | `dbt test`: **`0.67s`** (`16 / 16` schema & data tests)
  - Incremental `dbt run`: **`6.46s`** (`mart_daily_revenue` upsert in `0.27s`) | `dbt test`: **`1.01s`** (`16 / 16` passed)
- **Live Debezium CDC Round-Trip (`INSERT` → `UPDATE` → `DELETE`):** Verified real-time WAL capture on `oltp.customers` (`c`: `6.69s`, `u`: `6.58s`, `d`: `6.67s` with automatic exclusion from `staging.stg_customers`).
- **Automated Test Suite (`python -m unittest discover -v tests`):** **`9 / 9` passed** in **`1.130s`**, including real Olist CSV validation (`data/raw/*.csv` stays gitignored).

---

## Real Olist Edge Cases & Engineering Fixes

Upgrading from synthetic data to the full Kaggle Olist dataset surfaced and resolved several production edge cases (detailed in [TEST_AND_PERFORMANCE_RESULTS.md](docs/TEST_AND_PERFORMANCE_RESULTS.md)):
1. **Real Olist Statuses (`approved`, `unavailable`):** Extended `VALID_STATUSES` in `run_dq_checks.py`, `orders_suite.json`, and dbt `accepted_values` in `schema.yml` to cover all 8 Olist order lifecycle states without relaxing invalid-value rejection.
2. **Nullable Delivery Dates & Zero-Item Orders:** Handled `2,965` null `order_delivered_customer_date` rows (including `8` `delivered` orders missing timestamps) and `775` orders without line items (primarily `unavailable` and `canceled`) via `LEFT JOIN` + nullable SLA denominator logic while profiling them as non-fatal DQ warnings.
3. **PostgreSQL Bulk Upsert & Schema Alignment:** Upgraded `upsert_rows_sqlite_or_pg()` to convert empty CSV strings to `NULL`, deduplicate conflict keys per batch (preventing PostgreSQL `CardinalityViolation`), and batch-upsert via `psycopg2.extras.execute_values` while keeping SQLite unit tests compatible.
4. **dbt Schema Targeting (`staging`, `intermediate`, `marts`):** Added `dbt_project/macros/generate_schema_name.sql` so dbt materializes models directly into the warehouse schemas expected by `init_warehouse.sql` and DataHub URNs.
5. **Kafka Group-Join Drain & At-Least-Once Commit:** Replaced `kafka-python`'s `consumer_timeout_ms` + auto-commit with an explicit `consumer.poll()` loop waiting for `consumer.assignment()` and committing offsets only after PostgreSQL commit succeeds.

---

## Quick Start

### 1. Environment & Dataset Setup
```bash
cp .env.example .env
```
Place the extracted Kaggle Olist CSVs in `data/raw/` (excluded by `.gitignore`):
- `olist_orders_dataset.csv` → `data/raw/orders.csv`
- `olist_order_items_dataset.csv` → `data/raw/order_items.csv`
- `olist_customers_dataset.csv` → `data/raw/customers.csv`

Or generate the deterministic synthetic dataset if running without Kaggle files:
```bash
python src/ingestion/generate_sample_data.py
```

### 2. Local Python Environment & Automated Tests
```bash
python -m venv .venv
# Windows PowerShell: .\.venv\Scripts\Activate.ps1
# macOS/Linux:        source .venv/bin/activate
pip install -r requirements.txt
python -m unittest discover -v tests
```

### 3. Run the Full Docker Stack
```bash
docker compose up -d --build
bash debezium/register_connector.sh
```
- **Airflow UI:** `http://localhost:8080` (`admin` / `admin`) — unpause and trigger `de01_enterprise_data_platform`
- **Debezium Connect REST API:** `http://localhost:8083/connectors/olist-source-postgres-connector/status`
- **Source PostgreSQL (OLTP):** `localhost:5433` (`olist_oltp`) | **Warehouse PostgreSQL (OLAP):** `localhost:5434` (`enterprise_dw`)

### 4. Host CLI Execution (`Makefile` Targets)
```bash
make test           # Run 9 automated unit & DQ tests
make up             # Build Airflow image and start all containers
make register-cdc   # Register Debezium PostgreSQL CDC connector (idempotent)
make ingest-raw     # Load CSVs & Open-Meteo weather into raw / source OLTP
make cdc-consume    # Drain Debezium customer CDC events from Kafka to warehouse raw
make dq-check       # Run standalone Great Expectations DQ gate
make dbt-run        # Run dbt models and 16 schema/data tests
```

---

## Project Structure

- `docker-compose.yml` & `docker/`: `init_source.sql` (`wal_level=logical`), `init_warehouse.sql`, and `Dockerfile.airflow`.
- `airflow/dags/enterprise_platform_dag.py`: Orchestrates CSV/API/CDC ingestion, DQ gate, dbt run/test/docs, DataHub lineage, and SLA callbacks.
- `src/ingestion/`: `csv_ingestor.py` (idempotent PG/SQLite upserts), `api_ingestor.py` (Open-Meteo weather), and `generate_sample_data.py`.
- `debezium/` & `src/cdc/`: Connector config (`register_postgres_connector.json`), `register_connector.sh`, and Kafka consumer (`cdc_consumer.py`).
- `dbt_project/`: `generate_schema_name.sql` macro, `staging` views, `intermediate` enriched table, incremental `mart_daily_revenue`, and `16` dbt tests.
- `great_expectations/` & `src/quality/`: Expectation suite (`orders_suite.json`) and fail-fast DQ gate (`run_dq_checks.py`).
- `datahub/`: PostgreSQL/dbt ingestion recipes and URN lineage exporter (`emit_lineage.py` → `lineage_snapshot.json`).
- `src/monitoring/` & `tests/`: SLA failure/miss alerts (`sla_alerts.py`) and automated test suite (`test_pipeline.py`).

## Documentation
- [Architecture & Data Contracts](docs/ARCHITECTURE.md)
- [Test & Performance Results](docs/TEST_AND_PERFORMANCE_RESULTS.md)
- [Operations Runbook](docs/OPERATIONS_RUNBOOK.md)
- [Presentation Outline](docs/PRESENTATION_OUTLINE.md)
- [Individual Reflection](docs/INDIVIDUAL_REFLECTION.md)
