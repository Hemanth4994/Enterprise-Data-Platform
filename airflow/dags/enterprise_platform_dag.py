"""Main Airflow DAG orchestrating pre-load pandas data-quality gate, CSV/API/CDC ingestion, dbt models, and lineage snapshot (JSON export)."""
from datetime import datetime, timedelta
import os
from pathlib import Path

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

from src.cdc.cdc_consumer import consume_customer_cdc_events
from src.ingestion.api_ingestor import ingest_weather_to_warehouse
from src.ingestion.csv_ingestor import ingest_raw_csvs
from src.ingestion.generate_sample_data import generate_olist_sample
from src.monitoring.sla_alerts import send_sla_miss_alert, send_task_failure_alert
from src.quality.run_dq_checks import validate_orders_and_items

PROJECT_ROOT = Path(os.getenv("DE01_PROJECT_ROOT", "/opt/airflow/project"))


def _run_data_quality_gate(**context):
    raw_dir = PROJECT_ROOT / "data" / "raw"
    if not (raw_dir / "orders.csv").exists():
        generate_olist_sample(raw_dir)
    customers_csv = raw_dir / "customers.csv"
    result = validate_orders_and_items(
        orders_csv=raw_dir / "orders.csv",
        items_csv=raw_dir / "order_items.csv",
        customers_csv=customers_csv if customers_csv.exists() else None,
    )
    if not result["success"]:
        raise ValueError(f"Data quality gate halted pipeline: {result['failures']}")
    return result


def _ingest_csv_sources(**context):
    raw_dir = PROJECT_ROOT / "data" / "raw"
    stats = ingest_raw_csvs(raw_dir, load_customers_to_source=True)
    return stats


def _ingest_weather_api(**context):
    return ingest_weather_to_warehouse()


def _consume_cdc_customers(**context):
    stats = consume_customer_cdc_events(max_idle_ms=10000, from_beginning=True)
    return stats


default_args = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "sla": timedelta(minutes=30),
    "on_failure_callback": send_task_failure_alert,
}

with DAG(
    dag_id="de01_enterprise_data_platform",
    default_args=default_args,
    description="Enforce pre-load pandas data-quality gate, ingest CSV/API + CDC, run dbt, export lineage snapshot (JSON export)",
    schedule="0 2 * * *",
    start_date=datetime(2026, 10, 1),
    catchup=False,
    sla_miss_callback=send_sla_miss_alert,
    tags=["de-01", "enterprise-platform", "dq", "dbt"],
) as dag:
    dq_gate = PythonOperator(
        task_id="dq_gate",
        python_callable=_run_data_quality_gate,
    )

    ingest_csv = PythonOperator(
        task_id="ingest_csv_to_raw",
        python_callable=_ingest_csv_sources,
    )

    ingest_api = PythonOperator(
        task_id="ingest_weather_api_to_raw",
        python_callable=_ingest_weather_api,
    )

    consume_cdc = PythonOperator(
        task_id="consume_cdc_to_raw",
        python_callable=_consume_cdc_customers,
    )

    dbt_build = BashOperator(
        task_id="dbt_run_and_test",
        bash_command=(
            f"cd {PROJECT_ROOT}/dbt_project && "
            "dbt run --profiles-dir . && "
            "dbt test --profiles-dir . && "
            "dbt docs generate --profiles-dir ."
        ),
    )

    emit_lineage = BashOperator(
        task_id="emit_datahub_lineage",
        bash_command=f"python3 {PROJECT_ROOT}/datahub/emit_lineage.py",
    )

    dq_gate >> ingest_csv >> consume_cdc
    [consume_cdc, ingest_api] >> dbt_build >> emit_lineage
