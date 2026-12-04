"""End-to-end automated tests for DE-01 ingestion, CDC, DQ gate, SQL marts, and configs."""
import json
import sqlite3
import tempfile
import unittest
from pathlib import Path
import pandas as pd
import yaml

from src.ingestion.generate_sample_data import generate_olist_sample
from src.ingestion.csv_ingestor import (
    ORDERS_COLUMNS,
    project_records,
    read_csv_records,
    upsert_rows_sqlite_or_pg,
)
from src.ingestion.api_ingestor import parse_open_meteo_payload
from src.cdc.cdc_consumer import deduplicate_cdc_records, parse_debezium_event
from src.quality.run_dq_checks import validate_orders_and_items
from src.monitoring.sla_alerts import build_alert_payload
from datahub.emit_lineage import export_lineage_snapshot

ROOT = Path(__file__).resolve().parents[1]


class TestDE01Pipeline(unittest.TestCase):
    def test_sample_generation_and_dq_pass(self):
        with tempfile.TemporaryDirectory() as td:
            tmp_path = Path(td)
            stats = generate_olist_sample(tmp_path, num_orders=60, seed=7)
            self.assertEqual(stats["orders"], 60)
            self.assertEqual(stats["customers"], 40)
            res = validate_orders_and_items(
                tmp_path / "orders.csv",
                tmp_path / "order_items.csv",
                tmp_path / "customers.csv",
            )
            self.assertTrue(res["success"])
            self.assertEqual(res["failures"], [])
            self.assertEqual(res["customers_checked"], 40)

    def test_dq_gate_halts_on_bad_data(self):
        with tempfile.TemporaryDirectory() as td:
            tmp_path = Path(td)
            generate_olist_sample(tmp_path, num_orders=20, seed=11)
            orders_path = tmp_path / "orders.csv"
            items_path = tmp_path / "order_items.csv"

            orders_df = pd.read_csv(orders_path)
            orders_df = pd.concat([orders_df, orders_df.iloc[[0]]], ignore_index=True)
            orders_df.to_csv(orders_path, index=False)

            items_df = pd.read_csv(items_path)
            items_df.loc[0, "price"] = -15.0
            items_df.to_csv(items_path, index=False)

            res = validate_orders_and_items(orders_path, items_path)
            self.assertFalse(res["success"])
            self.assertTrue(any("duplicate keys" in f for f in res["failures"]))
            self.assertTrue(any("negative values" in f for f in res["failures"]))

    def test_dq_accepts_real_olist_edge_cases_and_rejects_orphans(self):
        with tempfile.TemporaryDirectory() as td:
            tmp_path = Path(td)
            generate_olist_sample(tmp_path, num_orders=10, seed=3)
            orders_path = tmp_path / "orders.csv"
            items_path = tmp_path / "order_items.csv"
            customers_path = tmp_path / "customers.csv"

            orders_df = pd.read_csv(orders_path)
            # Inject real Olist statuses ('approved', 'unavailable') and null delivery on 'delivered'
            orders_df.loc[0, "order_status"] = "approved"
            orders_df.loc[0, "order_delivered_customer_date"] = None
            orders_df.loc[1, "order_status"] = "unavailable"
            orders_df.loc[1, "order_delivered_customer_date"] = None
            orders_df.loc[2, "order_status"] = "delivered"
            orders_df.loc[2, "order_delivered_customer_date"] = None
            orders_df.to_csv(orders_path, index=False)

            res = validate_orders_and_items(orders_path, items_path, customers_path)
            self.assertTrue(res["success"], f"Unexpected failures: {res['failures']}")
            self.assertEqual(res["profile"]["delivered_orders_missing_delivery_date"], 1)

            # Still reject unknown order_status and orphan customer_id
            orders_df.loc[3, "order_status"] = "bogus_status"
            orders_df.loc[4, "customer_id"] = "cust_unknown_999"
            orders_df.to_csv(orders_path, index=False)
            bad_res = validate_orders_and_items(orders_path, items_path, customers_path)
            self.assertFalse(bad_res["success"])
            self.assertTrue(any("invalid values" in f for f in bad_res["failures"]))
            self.assertTrue(any("unknown customer_id" in f for f in bad_res["failures"]))

    def test_api_payload_parsing(self):
        mock_payload = {
            "daily": {
                "time": ["2026-10-01", "2026-10-02"],
                "temperature_2m_max": [28.4, 26.1],
                "precipitation_sum": [0.0, 12.5],
            }
        }
        rows = parse_open_meteo_payload("Sao Paulo", mock_payload)
        self.assertEqual(len(rows), 2)
        self.assertEqual(rows[0]["city"], "Sao Paulo")
        self.assertEqual(rows[1]["precipitation_mm"], 12.5)

    def test_debezium_cdc_event_parsing_and_deduplication(self):
        update_evt = {
            "payload": {
                "op": "u",
                "ts_ms": 1760000000000,
                "after": {
                    "customer_id": "cust_001",
                    "customer_unique_id": "uniq_001",
                    "customer_city": "Campinas",
                    "customer_state": "SP",
                },
            }
        }
        parsed = parse_debezium_event(update_evt)
        self.assertEqual(parsed["cdc_op"], "u")
        self.assertEqual(parsed["customer_city"], "Campinas")

        delete_evt = {
            "payload": {
                "op": "d",
                "ts_ms": 1760000005000,
                "before": {
                    "customer_id": "cust_002",
                    "customer_unique_id": "uniq_002",
                    "customer_city": "Rio de Janeiro",
                    "customer_state": "RJ",
                },
            }
        }
        parsed_del = parse_debezium_event(delete_evt)
        self.assertEqual(parsed_del["cdc_op"], "d")
        self.assertEqual(parsed_del["customer_id"], "cust_002")

        newer_evt = parse_debezium_event({
            "payload": {
                "op": "u",
                "ts_ms": 1760000010000,
                "after": {
                    "customer_id": "cust_001",
                    "customer_unique_id": "uniq_001",
                    "customer_city": "Santos",
                    "customer_state": "SP",
                },
            }
        })
        deduped = deduplicate_cdc_records([parsed, parsed_del, newer_evt])
        by_id = {r["customer_id"]: r for r in deduped}
        self.assertEqual(len(by_id), 2)
        self.assertEqual(by_id["cust_001"]["customer_city"], "Santos")
        self.assertEqual(by_id["cust_002"]["cdc_op"], "d")

    def test_idempotent_upsert_and_record_projection(self):
        with tempfile.TemporaryDirectory() as td:
            tmp_path = Path(td)
            generate_olist_sample(tmp_path, num_orders=30, seed=5)
            conn = sqlite3.connect(":memory:")
            conn.execute("""
                CREATE TABLE raw_orders (
                    order_id TEXT PRIMARY KEY,
                    customer_id TEXT,
                    order_status TEXT,
                    order_purchase_timestamp TEXT,
                    order_delivered_customer_date TEXT,
                    order_estimated_delivery_date TEXT
                )
            """)
            rows = read_csv_records(tmp_path / "orders.csv")
            projected = project_records(rows, ORDERS_COLUMNS)
            self.assertNotIn("order_approved_at", projected[0])
            empty_deliv = project_records(
                [{"order_id": "o_empty", "order_delivered_customer_date": ""}],
                ORDERS_COLUMNS,
            )
            self.assertIsNone(empty_deliv[0]["order_delivered_customer_date"])

            first = upsert_rows_sqlite_or_pg(conn, "raw_orders", rows, ["order_id"])
            second = upsert_rows_sqlite_or_pg(conn, "raw_orders", rows, ["order_id"])
            self.assertEqual(first, 30)
            self.assertEqual(second, 30)
            total_count = conn.execute("SELECT COUNT(*) FROM raw_orders").fetchone()[0]
            self.assertEqual(total_count, 30)

    def test_datahub_lineage_and_alert_payload(self):
        with tempfile.TemporaryDirectory() as td:
            out = export_lineage_snapshot(Path(td) / "lineage.json")
            data = json.loads(out.read_text(encoding="utf-8"))
            self.assertEqual(len(data), 4)
            payload = build_alert_payload("SLA_MISS", "de01_enterprise_data_platform", "Exceeded 30m")
            self.assertEqual(payload["severity"], "WARNING")
            self.assertIn("SLA_MISS", payload["text"])

    def test_yaml_and_json_configs_valid(self):
        for yml_path in [
            ROOT / "docker-compose.yml",
            ROOT / "dbt_project" / "dbt_project.yml",
            ROOT / "dbt_project" / "profiles.yml",
            ROOT / "dbt_project" / "models" / "marts" / "schema.yml",
            ROOT / "datahub" / "postgres_warehouse_recipe.yml",
            ROOT / "datahub" / "dbt_lineage_recipe.yml",
        ]:
            loaded = yaml.safe_load(yml_path.read_text(encoding="utf-8"))
            self.assertIsInstance(loaded, dict, f"Invalid YAML in {yml_path}")

        for json_path in [
            ROOT / "debezium" / "register_postgres_connector.json",
            ROOT / "great_expectations" / "expectations" / "orders_suite.json",
        ]:
            loaded = json.loads(json_path.read_text(encoding="utf-8"))
            self.assertIsInstance(loaded, dict, f"Invalid JSON in {json_path}")

    def test_real_olist_dataset_dq_if_present(self):
        orders_csv = ROOT / "data" / "raw" / "orders.csv"
        items_csv = ROOT / "data" / "raw" / "order_items.csv"
        customers_csv = ROOT / "data" / "raw" / "customers.csv"
        if not (orders_csv.exists() and items_csv.exists() and customers_csv.exists()):
            self.skipTest("Raw Olist CSVs not present in data/raw")
        res = validate_orders_and_items(orders_csv, items_csv, customers_csv)
        self.assertTrue(res["success"], f"Real Olist DQ failed: {res['failures']}")

    def test_dag_pre_load_gate_order_and_sample_generation(self):
        import importlib.util
        import sys
        import types

        dag_path = ROOT / "airflow" / "dags" / "enterprise_platform_dag.py"
        dag_src = dag_path.read_text(encoding="utf-8")
        self.assertIn('task_id="dq_gate"', dag_src)
        self.assertNotIn("great_expectations_dq_gate", dag_src)
        self.assertIn("dq_gate >> ingest_csv >> consume_cdc", dag_src)
        self.assertIn("[consume_cdc, ingest_api] >> dbt_build >> emit_lineage", dag_src)

        edges: list[tuple[str, str]] = []

        class _DummyOp:
            def __init__(self, **kwargs):
                self.task_id = kwargs.get("task_id")

            def __rshift__(self, other):
                edges.append((self.task_id, other.task_id))
                return other

            def __rrshift__(self, others):
                for upstream in others:
                    edges.append((upstream.task_id, self.task_id))
                return self

        class _DummyDAG:
            def __init__(self, **kwargs):
                pass

            def __enter__(self):
                return self

            def __exit__(self, *args):
                return False

        airflow_mod = types.ModuleType("airflow")
        airflow_mod.DAG = _DummyDAG
        ops_mod = types.ModuleType("airflow.operators")
        py_mod = types.ModuleType("airflow.operators.python")
        py_mod.PythonOperator = _DummyOp
        bash_mod = types.ModuleType("airflow.operators.bash")
        bash_mod.BashOperator = _DummyOp

        saved_modules = {
            name: sys.modules.get(name)
            for name in ("airflow", "airflow.operators", "airflow.operators.python", "airflow.operators.bash")
        }
        try:
            sys.modules["airflow"] = airflow_mod
            sys.modules["airflow.operators"] = ops_mod
            sys.modules["airflow.operators.python"] = py_mod
            sys.modules["airflow.operators.bash"] = bash_mod
            spec = importlib.util.spec_from_file_location("test_de01_dag_module", dag_path)
            dag_mod = importlib.util.module_from_spec(spec)
            spec.loader.exec_module(dag_mod)

            self.assertEqual(
                edges,
                [
                    ("dq_gate", "ingest_csv_to_raw"),
                    ("ingest_csv_to_raw", "consume_cdc_to_raw"),
                    ("consume_cdc_to_raw", "dbt_run_and_test"),
                    ("ingest_weather_api_to_raw", "dbt_run_and_test"),
                    ("dbt_run_and_test", "emit_datahub_lineage"),
                ],
            )

            with tempfile.TemporaryDirectory() as td:
                tmp_root = Path(td)
                orig_root = dag_mod.PROJECT_ROOT
                try:
                    dag_mod.PROJECT_ROOT = tmp_root
                    res = dag_mod._run_data_quality_gate()
                    self.assertTrue(res["success"])
                    self.assertTrue((tmp_root / "data" / "raw" / "orders.csv").exists())
                    self.assertEqual(res["orders_checked"], 120)

                    # Inject invalid price and confirm gate raises before load
                    items_path = tmp_root / "data" / "raw" / "order_items.csv"
                    items_df = pd.read_csv(items_path)
                    items_df.loc[0, "price"] = -1.0
                    items_df.to_csv(items_path, index=False)
                    with self.assertRaises(ValueError):
                        dag_mod._run_data_quality_gate()
                finally:
                    dag_mod.PROJECT_ROOT = orig_root
        finally:
            for name, mod in saved_modules.items():
                if mod is None:
                    sys.modules.pop(name, None)
                else:
                    sys.modules[name] = mod


if __name__ == "__main__":
    unittest.main()
