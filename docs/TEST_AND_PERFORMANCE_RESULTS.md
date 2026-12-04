# DE-01 Test & Performance Results

## 1. Automated Verification (`python -m unittest discover -v tests`)
- **Environment:** Fresh Windows `.venv` (`Python 3.12.10`, `pip install -r requirements.txt`)
- **Total Tests Executed:** 10
- **Passed:** 10 / 10 (`OK`)
- **Covered Scenarios:**
  1. `test_sample_generation_and_dq_pass` — Deterministic synthetic Olist sample generation (60 orders, 40 customers) and clean pandas data-quality gate pass.
  2. `test_dq_gate_halts_on_bad_data` — Fail-fast pipeline halt on injected duplicate `order_id` and negative `price`.
  3. `test_dq_accepts_real_olist_edge_cases_and_rejects_orphans` — Verifies real Olist `approved` / `unavailable` statuses and null delivery timestamps pass the pandas data-quality gate, while invalid `order_status` and orphan `customer_id` are rejected.
  4. `test_api_payload_parsing` — Open-Meteo daily forecast payload parsing (`Sao Paulo`).
  5. `test_debezium_cdc_event_parsing_and_deduplication` — Debezium `u` (update) and `d` (delete) CDC envelope extraction plus latest-`cdc_ts_ms` batch deduplication.
  6. `test_idempotent_upsert_and_record_projection` — `ON CONFLICT DO UPDATE` idempotency (`30` rows across repeated runs) and column projection with empty-string-to-`NULL` normalization.
  7. `test_datahub_lineage_and_alert_payload` — Lineage snapshot (JSON export) (`4` downstream datasets) and Slack/email `SLA_MISS` alert payload formatting.
  8. `test_yaml_and_json_configs_valid` — Syntax validation of `docker-compose.yml`, dbt configs, DataHub ingestion recipes (config), Debezium connector JSON, and `great_expectations/expectations/orders_suite.json` (rule list mirrored by `run_dq_checks.py`).
  9. `test_real_olist_dataset_dq_if_present` — Live pandas data-quality gate validation against Kaggle Olist CSVs in `data/raw/` when present locally.
  10. `test_dag_pre_load_gate_order_and_sample_generation` — Verifies `enterprise_platform_dag.py` defines `dq_gate`, wires `dq_gate >> ingest_csv >> consume_cdc` and `[consume_cdc, ingest_api] >> dbt_build >> emit_lineage`, and generates sample CSVs in `dq_gate` when missing.

## 2. Real Kaggle Olist Dataset Profile & Pandas Data-Quality Gate (`src/quality/run_dq_checks.py`)
- **Orders Checked:** `99,441` (`0` nulls in required keys/timestamps, `0` duplicate `order_id`)
- **Order Items Checked:** `112,650` (`0` duplicate `(order_id, order_item_id)`, `0` negative prices/freight, `0` orphan `order_id`s; `price` range `0.85`–`6,735.00`, `freight_value` range `0.00`–`409.68` with `383` zero-freight items)
- **Customers Checked:** `99,441` (`96,096` distinct `customer_unique_id`, `0` duplicate `customer_id`, `0` orphan `orders.customer_id`, `226` rows with apostrophe city names such as `dias d'avila`)
- **Order Status Breakdown (8 statuses):** `delivered` (`96,478`), `shipped` (`1,107`), `canceled` (`625`), `unavailable` (`609`), `invoiced` (`314`), `processing` (`301`), `created` (`5`), `approved` (`2`)
- **Non-Fatal Edge Cases Observed:** `2,965` orders have null `order_delivered_customer_date` (including `8` with `order_status='delivered'`), and `775` orders have `0` line items (`603` `unavailable`, `164` `canceled`, `5` `created`, `2` `invoiced`, `1` `shipped`) — handled cleanly via `LEFT JOIN` and nullable `delivered_at` SLA aggregation.

## 3. Live End-to-End Docker Stack Execution (Airflow + Debezium + Kafka + PostgreSQL + dbt)

### Airflow DAG Run (`de01_enterprise_data_platform`, run_id `olist_live_20261203_194326`)
| Task ID | Status | Measured Duration | Verified Output |
| :--- | :--- | :--- | :--- |
| `dq_gate` *(measured in the live Olist run before task rename & pre-load reorder)* | `success` | `1.83s` | `success=True`, `0` failures across `99,441` orders, `112,650` items, and `99,441` customers |
| `ingest_csv_to_raw` | `success` | `18.38s` | Loaded `99,441` orders, `112,650` items to `warehouse-postgres` (`raw`) and `99,441` customers to `source-postgres` (`oltp.customers`) |
| `ingest_weather_api_to_raw` | `success` | `3.27s` | Upserted `30` live Open-Meteo rows (`10` days x `3` hubs: Sao Paulo, Rio de Janeiro, Belo Horizonte; `2026-11-30` to `2026-12-09`) |
| `consume_cdc_to_raw` | `success` | `2m 20s` | Consumed `190,125` Debezium Kafka events (`90,684` `c`, `99,441` `u`) and upserted `99,441` deduplicated customers to `raw.raw_customers_cdc` |
| `dbt_run_and_test` | `success` | `23.60s` | `dbt run` (`2.08s`, `PASS=5`) + `dbt test` (`1.54s`, `PASS=16`) + `dbt docs generate` |
| `emit_datahub_lineage` | `success` | `0.56s` | Exported `datahub/lineage_snapshot.json` (`4` downstream datasets) |

### Host `.venv` `dbt` Benchmarks & Warehouse Row Counts (`enterprise_dw`)
- **`dbt run --full-refresh`:** `1.48s` (`staging.stg_customers` `0.18s`, `staging.stg_orders` `0.18s`, `staging.stg_order_items` `0.18s`, `intermediate.int_order_enriched` `SELECT 99441` in `0.74s`, `marts.mart_daily_revenue` `SELECT 634` in `0.25s`); `dbt test`: `0.67s` (`16/16` passed).
- **Incremental `dbt run`:** `6.46s` (`mart_daily_revenue` `INSERT 0 1` in `0.27s`); `dbt test`: `1.01s` (`16/16` passed).
- **Verified Table Counts:**
  - `oltp.customers` (source): `99,444` (`99,441` Olist + `3` init seed rows)
  - `raw.raw_orders_csv`: `99,441` | `raw.raw_order_items_csv`: `112,650` | `raw.raw_customers_cdc`: `99,444` | `raw.raw_weather_api`: `30`
  - `staging.stg_orders`: `99,441` | `staging.stg_order_items`: `112,650` | `staging.stg_customers`: `99,444`
  - `intermediate.int_order_enriched`: `99,441` (`0` missing customer joins; `96,476` with delivery timestamps; `88,649` on-time deliveries = `91.89%` order-weighted on-time rate)
  - `marts.mart_daily_revenue`: `634` daily rows (`2016-09-04` to `2018-10-17`), `99,441` total orders, `96,478` delivered orders, `13,591,643.70` merchandise revenue, `2,251,909.54` freight revenue, `15,843,553.24` gross revenue, `0.9326` mean daily on-time delivery rate.

### Live Debezium CDC `INSERT` / `UPDATE` / `DELETE` Verification
- **`INSERT` (`cust_cdc_probe` -> `Curitiba, PR`):** Replicated via WAL -> Kafka -> `src.cdc.cdc_consumer` in `6.69s` (`cdc_op='c'` in `raw.raw_customers_cdc`, visible in `staging.stg_customers`).
- **`UPDATE` (`Florianopolis, SC`):** Replicated in `6.58s` (`cdc_op='u'`, updated in `staging.stg_customers`).
- **`DELETE`:** Replicated in `6.67s` (`cdc_op='d'` in `raw.raw_customers_cdc`, automatically excluded from `staging.stg_customers` via `WHERE cdc_op <> 'd'`).

## 4. Real Errors Encountered & Resolved During Real-Data Upgrade
1. **Unrecognized Real Olist Order Statuses (`approved`, `unavailable`):** Existing pandas data-quality gate rules, `orders_suite.json` (rule list mirrored by `run_dq_checks.py`), and dbt `accepted_values` test covered only 6 statuses and failed on real Olist's `approved` (`2`) and `unavailable` (`609`) rows. Updated all three cleanly without relaxing invalid-status rejection.
2. **Real Olist Schema Columns & Empty CSV Strings:** Real `orders.csv` (8 cols) and `order_items.csv` (7 cols) carry `order_approved_at`, `order_delivered_carrier_date`, and `shipping_limit_date`, plus `2,965` empty delivery dates. Extended `init_warehouse.sql` / `ensure_warehouse_raw_columns()` and added column projection + empty-string-to-`NULL` normalization in `src/ingestion/csv_ingestor.py`.
3. **PostgreSQL Bulk Upsert & Batch Key Collisions:** Updated `upsert_rows_sqlite_or_pg()` to auto-detect `sqlite3` vs `psycopg2`, deduplicate conflict keys per batch (preventing `CardinalityViolation`), and stream via `psycopg2.extras.execute_values` (`page_size=5000`) instead of SQLite `?` placeholders.
4. **dbt Custom Schema Prefixing (`analytics_staging` vs `staging`):** Added `dbt_project/macros/generate_schema_name.sql` so `dbt-postgres` materializes directly into `staging`, `intermediate`, and `marts` matching `init_warehouse.sql` and the lineage snapshot (JSON export) URNs.
5. **Airflow Container Dependencies & Network Env:** Added `docker/Dockerfile.airflow` (with `dbt-postgres` and `kafka-python`), `.dockerignore`, and `env_file: .env` in `docker-compose.yml` so Airflow tasks target `warehouse-postgres:5432` and `kafka:9092` inside Docker while host runs target `localhost:5434` and `localhost:29092`.
6. **Kafka Consumer Group Rebalance Timeout (`LAG=3`):** `kafka-python`'s `consumer_timeout_ms` expired during consumer-group join before polling incremental WAL messages. Replaced with an explicit `consumer.poll()` loop waiting for `consumer.assignment()` and calling `consumer.commit()` only after PostgreSQL commit succeeds.
7. **`dbt-core >= 1.10` Source Build Hang on Windows:** Unpinned `dbt-postgres` pulled `dbt-core` 1.12 (`dbt_core_experimental_parser` source tarball). Pinned `dbt-core>=1.8.0,<1.10.0` and `dbt-postgres>=1.8.0,<1.10.0` in `requirements.txt` and `docker/Dockerfile.airflow`.
8. **Removed Unused `acryl-datahub` & `great-expectations` Dependencies:** Removed both unused packages from `requirements.txt` (`acryl-datahub` shadowed the local `datahub/` folder during test discovery), keeping `run_dq_checks.py` as a pure pandas data-quality gate and moving `dq_gate` ahead of `ingest_csv_to_raw` so invalid batches fail before loading.
