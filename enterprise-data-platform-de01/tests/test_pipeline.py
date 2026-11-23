"""End-to-end automated tests for DE-01 ingestion, CDC, DQ gate, SQL marts, and configs."""
import json
import sqlite3
import tempfile
import unittest
from pathlib import Path
import pandas as pd
import yaml

from src.ingestion.generate_sample_data import generate_olist_sample
from src.ingestion.csv_ingestor import read_csv_records, upsert_rows_sqlite_or_pg
from src.ingestion.api_ingestor import parse_open_meteo_payload
from src.cdc.cdc_consumer import parse_debezium_event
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
            res = validate_orders_and_items(tmp_path / "orders.csv", tmp_path / "order_items.csv")
            self.assertTrue(res["success"])
            self.assertEqual(res["failures"], [])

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

    def test_debezium_cdc_event_parsing(self):
        update_evt = {
            "payload": {
                "op": "u",
                "ts_ms": 1760000000000,
                "after": {"customer_id": "cust_001", "customer_city": "Campinas", "customer_state": "SP"},
            }
        }
        parsed = parse_debezium_event(update_evt)
        self.assertEqual(parsed["cdc_op"], "u")
        self.assertEqual(parsed["customer_city"], "Campinas")

        delete_evt = {
            "payload": {
                "op": "d",
                "ts_ms": 1760000005000,
                "before": {"customer_id": "cust_002"},
            }
        }
        parsed_del = parse_debezium_event(delete_evt)
        self.assertEqual(parsed_del["cdc_op"], "d")
        self.assertEqual(parsed_del["customer_id"], "cust_002")

    def test_idempotent_upsert(self):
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


if __name__ == "__main__":
    unittest.main()
