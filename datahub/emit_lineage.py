"""Build and export dataset lineage snapshot JSON (raw -> staging -> intermediate -> marts)."""
import json
from pathlib import Path

LINEAGE_GRAPH = {
    "urn:li:dataset:(urn:li:dataPlatform:postgres,enterprise_dw.marts.mart_daily_revenue,PROD)": [
        "urn:li:dataset:(urn:li:dataPlatform:postgres,enterprise_dw.intermediate.int_order_enriched,PROD)"
    ],
    "urn:li:dataset:(urn:li:dataPlatform:postgres,enterprise_dw.intermediate.int_order_enriched,PROD)": [
        "urn:li:dataset:(urn:li:dataPlatform:postgres,enterprise_dw.staging.stg_orders,PROD)",
        "urn:li:dataset:(urn:li:dataPlatform:postgres,enterprise_dw.staging.stg_order_items,PROD)",
        "urn:li:dataset:(urn:li:dataPlatform:postgres,enterprise_dw.staging.stg_customers,PROD)",
    ],
    "urn:li:dataset:(urn:li:dataPlatform:postgres,enterprise_dw.staging.stg_orders,PROD)": [
        "urn:li:dataset:(urn:li:dataPlatform:postgres,enterprise_dw.raw.raw_orders_csv,PROD)"
    ],
    "urn:li:dataset:(urn:li:dataPlatform:postgres,enterprise_dw.staging.stg_customers,PROD)": [
        "urn:li:dataset:(urn:li:dataPlatform:postgres,enterprise_dw.raw.raw_customers_cdc,PROD)"
    ],
}


def export_lineage_snapshot(out_path: Path) -> Path:
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(LINEAGE_GRAPH, indent=2), encoding="utf-8")
    return out_path


if __name__ == "__main__":
    default_path = Path(__file__).resolve().parent / "lineage_snapshot.json"
    snapshot = export_lineage_snapshot(default_path)
    print(f"Exported lineage snapshot (JSON) to {snapshot} ({len(LINEAGE_GRAPH)} downstream datasets)")
