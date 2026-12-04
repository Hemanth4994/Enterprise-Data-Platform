# DE-01 Architecture & Data Flow

## System Architecture

```mermaid
flowchart LR
    A[Source PostgreSQL OLTP] -->|Debezium Logical WAL CDC| K[Apache Kafka]
    K -->|CDC Consumer| R[(Warehouse PG: raw)]
    B[Olist CSV Files] --> Q{pandas data-quality gate}
    Q -->|Fail: Halt + Alert| SL[Slack / Email SLA Alerts]
    Q -->|Pass| R
    C[Open-Meteo REST API] -->|Airflow API Ingestor| R
    R --> D1[dbt staging]
    D1 --> D2[dbt intermediate]
    D2 --> D3[dbt marts: incremental]
    D3 --> DH[lineage snapshot JSON export]
```

![DE-01 Architecture Diagram](architecture.png)

## Data & API Contracts
- **Source OLTP (`oltp.customers`, `oltp.orders`, `oltp.order_items`)**: PostgreSQL 15 with `wal_level=logical` and `REPLICA IDENTITY FULL`.
- **REST API (`Open-Meteo /v1/forecast`)**: Daily `temperature_2m_max` and `precipitation_sum` for Brazilian logistics hubs (`Sao Paulo`, `Rio de Janeiro`, `Belo Horizonte`).
- **Pre-Load Data Quality (`dq_gate` / `run_dq_checks.py`)**: Pandas data-quality gate runs before CSV ingestion (`dq_gate >> ingest_csv_to_raw`) to halt invalid batches before touching `warehouse-postgres` (`great_expectations/expectations/orders_suite.json` is a rule list mirrored by `run_dq_checks.py`).
- **Warehouse Medallion Layers**:
  - `raw`: Raw CSV, API, and Debezium CDC landing tables.
  - `staging`: Cleaned, typed views (`stg_orders`, `stg_order_items`, `stg_customers`).
  - `intermediate`: Order-level enriched joins (`int_order_enriched`).
  - `marts`: Incremental daily revenue and on-time delivery SLA table (`mart_daily_revenue`).
- **Lineage Snapshot (JSON export) plus Ingestion Recipes (config)**: `datahub/emit_lineage.py` exports dataset URN dependencies (`raw` -> `staging` -> `intermediate` -> `marts`) to `datahub/lineage_snapshot.json`, alongside YAML ingestion recipe configs in `datahub/`.
