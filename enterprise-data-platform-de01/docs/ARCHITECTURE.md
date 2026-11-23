# DE-01 Architecture & Data Flow

## System Architecture

```mermaid
flowchart LR
    A[Source PostgreSQL OLTP] -->|Debezium Logical WAL CDC| K[Apache Kafka]
    K -->|CDC Consumer| R[(Warehouse PG: raw)]
    B[Olist CSV Files] -->|Airflow CSV Ingestor| R
    C[Open-Meteo REST API] -->|Airflow API Ingestor| R
    R --> Q{Great Expectations DQ Gate}
    Q -->|Fail: Halt + Alert| SL[Slack / Email SLA Alerts]
    Q -->|Pass| D1[dbt staging]
    D1 --> D2[dbt intermediate]
    D2 --> D3[dbt marts: incremental]
    D3 --> DH[DataHub Lineage & Catalog]
```

![DE-01 Architecture Diagram](architecture.png)

## Data & API Contracts
- **Source OLTP (`oltp.customers`, `oltp.orders`, `oltp.order_items`)**: PostgreSQL 15 with `wal_level=logical` and `REPLICA IDENTITY FULL`.
- **REST API (`Open-Meteo /v1/forecast`)**: Daily `temperature_2m_max` and `precipitation_sum` for Brazilian logistics hubs (`Sao Paulo`, `Rio de Janeiro`, `Belo Horizonte`).
- **Warehouse Medallion Layers**:
  - `raw`: Raw CSV, API, and Debezium CDC landing tables.
  - `staging`: Cleaned, typed views (`stg_orders`, `stg_order_items`, `stg_customers`).
  - `intermediate`: Order-level enriched joins (`int_order_enriched`).
  - `marts`: Incremental daily revenue and on-time delivery SLA table (`mart_daily_revenue`).
