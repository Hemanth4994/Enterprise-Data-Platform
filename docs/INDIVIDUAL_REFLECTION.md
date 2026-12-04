# Individual Reflection — DE-01 (Enterprise Data Platform)

## Key Technical Learnings
- **Fail-Fast Data Quality Gates:** Placing the pandas data-quality gate (`dq_gate`) directly ahead of CSV ingestion prevents bad records (null keys, duplicate orders, negative prices, orphan line items) from entering `raw` or corrupting incremental marts.
- **CDC vs. Batch Tradeoffs:** Combining Debezium logical replication for mutable OLTP customer state with scheduled Airflow batch loads for CSVs and external APIs balances low latency with simple backfillability.
- **Idempotency & Incremental Loads:** Designing `mart_daily_revenue` as an incremental dbt model keyed on `order_date` and using `ON CONFLICT DO UPDATE` upserts ensures safe re-runs after failures.

## Challenges & How I Addressed Them
- Coordinating startup order across PostgreSQL, Kafka, Debezium Connect, and Airflow required explicit Docker healthchecks and `depends_on` conditions.
- Validating the full pipeline locally without cloud infrastructure was solved by building a deterministic Olist-schema data generator and an automated `unittest` suite covering ingestion, CDC parsing, pandas data-quality gate failure halting, and real Olist validation.
