# DE-01 Operations Runbook

## 1. Incident Triage Matrix

| Failure Scenario | Symptom / Alert | Root Cause Check | Remediation |
| :--- | :--- | :--- | :--- |
| **Pandas data-quality gate halted** | `TASK_FAILURE` on `dq_gate` | Inspect Airflow task logs for failed pandas data-quality gate rules (null keys, duplicate `order_id`, negative prices, orphan items). | Quarantine bad upstream CSV batch before warehouse load, notify source owner, re-run DAG after clean file arrives. |
| **Debezium CDC Connector Failed** | Connector status `FAILED` on `:8083/connectors/olist-source-postgres-connector/status` | Check PostgreSQL `wal_level=logical` and replication slot `debezium_olist_slot`. | Restart connector via `POST /connectors/olist-source-postgres-connector/restart`; if WAL lagged, re-snapshot. |
| **dbt Incremental Model Error** | `dbt_run_and_test` non-zero exit | Check schema drift or uniqueness failure in `mart_daily_revenue`. | Run `dbt run --full-refresh --select mart_daily_revenue` after fixing upstream staging SQL. |
| **SLA Miss (>30 minutes)** | `SLA_MISS` Slack/email alert | Check Airflow scheduler queue, DB locks (`pg_stat_activity`), or Open-Meteo API timeout. | Clear stuck task instance or increase API timeout/retries; verify warehouse indexes. |

## 2. Recovery Commands
- Restart services: `docker compose restart airflow-scheduler debezium-connect`
- Re-register Debezium connector: `bash debezium/register_connector.sh`
- Run standalone pandas data-quality gate: `python src/quality/run_dq_checks.py --input data/raw/orders.csv --items data/raw/order_items.csv --customers data/raw/customers.csv`
- Rebuild dbt marts: `cd dbt_project && dbt run --full-refresh --profiles-dir . && dbt test --profiles-dir .`
