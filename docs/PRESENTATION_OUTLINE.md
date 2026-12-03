# DE-01 Final Presentation Outline (10 Minutes)

1. **Problem & Business Context (1 min):** Fragmented OLTP, CSV, and external API data without automated quality gates or lineage.
2. **End-to-End Architecture (2 min):** Walkthrough of Docker Compose stack (Source PG -> Debezium/Kafka -> Warehouse PG -> Airflow -> dbt -> Great Expectations -> DataHub).
3. **Live/Recorded Pipeline Demo (3 min):**
   - Trigger `de01_enterprise_data_platform` in Airflow.
   - Inject a bad CSV row (negative price) to demonstrate the Great Expectations gate halting the pipeline and firing an alert.
   - Fix the batch and run through incremental `mart_daily_revenue` and DataHub lineage export.
4. **Data Quality, Lineage & Operations (2 min):** Expectation suites, dbt schema tests, DataHub URN lineage graph, and the Operations Runbook.
5. **Test Results & Lessons Learned (2 min):** Automated test coverage, throughput benchmarks, and production scaling next steps.
