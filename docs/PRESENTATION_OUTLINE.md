# DE-01 Final Presentation Outline (10 Minutes)

1. **Problem & Business Context (1 min):** Fragmented OLTP, CSV, and external API data without automated quality gates or lineage.
2. **End-to-End Architecture (2 min):** Walkthrough of Docker Compose stack (Source PG -> Debezium/Kafka -> pandas data-quality gate -> Warehouse PG -> Airflow -> dbt -> lineage snapshot JSON export).
3. **Live/Recorded Pipeline Demo (3 min):**
   - Trigger `de01_enterprise_data_platform` in Airflow.
   - Inject a bad CSV row (negative price) to demonstrate the pandas data-quality gate (`dq_gate`) halting the pipeline before load and firing an alert.
   - Fix the batch and run through incremental `mart_daily_revenue` and lineage snapshot (JSON export).
4. **Data Quality, Lineage & Operations (2 min):** Pandas data-quality gate + `orders_suite.json` (rule list mirrored by `run_dq_checks.py`), dbt schema tests, lineage snapshot (JSON export) plus ingestion recipes (config), and the Operations Runbook.
5. **Test Results & Lessons Learned (2 min):** Automated test coverage, throughput benchmarks on real Olist data, and production scaling next steps.
