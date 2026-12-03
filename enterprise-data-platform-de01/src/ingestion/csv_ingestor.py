"""Idempotent CSV ingestion into source OLTP and warehouse raw PostgreSQL/SQLite layers."""
import argparse
import csv
import os
from pathlib import Path
import sqlite3
import time
from typing import Any, Iterable, Mapping


ORDERS_COLUMNS = (
    "order_id",
    "customer_id",
    "order_status",
    "order_purchase_timestamp",
    "order_approved_at",
    "order_delivered_carrier_date",
    "order_delivered_customer_date",
    "order_estimated_delivery_date",
)

ORDER_ITEMS_COLUMNS = (
    "order_id",
    "order_item_id",
    "product_id",
    "seller_id",
    "shipping_limit_date",
    "price",
    "freight_value",
)

CUSTOMERS_OLTP_COLUMNS = (
    "customer_id",
    "customer_unique_id",
    "customer_city",
    "customer_state",
)


def _is_sqlite_connection(conn: Any) -> bool:
    return isinstance(conn, sqlite3.Connection) or conn.__class__.__module__.startswith("sqlite3")


def _clean_value(value: Any) -> Any:
    """Convert empty/whitespace-only CSV strings to None so SQL TIMESTAMP/NUMERIC columns accept NULL."""
    if isinstance(value, str):
        stripped = value.strip()
        return None if stripped == "" else stripped
    return value


def get_pg_connection(role: str = "warehouse"):
    """Open a psycopg2 connection for either 'warehouse' or 'source' PostgreSQL."""
    import psycopg2

    if role == "source":
        host = os.getenv("SOURCE_PG_HOST", "localhost")
        port = int(os.getenv("SOURCE_PG_PORT", "5433"))
        dbname = os.getenv("SOURCE_PG_DB", "olist_oltp")
        user = os.getenv("SOURCE_PG_USER", "olist_user")
        password = os.getenv("SOURCE_PG_PASSWORD", "olist_pass")
    else:
        host = os.getenv("WAREHOUSE_PG_HOST", "localhost")
        port = int(os.getenv("WAREHOUSE_PG_PORT", "5434"))
        dbname = os.getenv("WAREHOUSE_PG_DB", "enterprise_dw")
        user = os.getenv("WAREHOUSE_PG_USER", "dw_user")
        password = os.getenv("WAREHOUSE_PG_PASSWORD", "dw_pass")

    return psycopg2.connect(host=host, port=port, dbname=dbname, user=user, password=password)


def read_csv_records(csv_path: Path) -> list[dict[str, str]]:
    if not csv_path.exists():
        raise FileNotFoundError(f"CSV source file not found: {csv_path}")
    with csv_path.open("r", encoding="utf-8") as fh:
        return list(csv.DictReader(fh))


def project_records(records: Iterable[Mapping[str, Any]], target_columns: Iterable[str]) -> list[dict[str, Any]]:
    """Project records onto target columns, keeping only columns present in the source."""
    records_list = list(records)
    if not records_list:
        return []
    available = set(records_list[0].keys())
    cols = [col for col in target_columns if col in available]
    return [{col: _clean_value(row.get(col)) for col in cols} for row in records_list]


def _deduplicate_by_conflict_key(rows: list[Mapping[str, Any]], conflict_cols: list[str]) -> list[Mapping[str, Any]]:
    """Keep last occurrence per conflict key so PostgreSQL multi-row ON CONFLICT never hits CardinalityViolation."""
    deduped: dict[tuple[Any, ...], Mapping[str, Any]] = {}
    for row in rows:
        key = tuple(row[col] for col in conflict_cols)
        deduped[key] = row
    return list(deduped.values())


def upsert_rows_sqlite_or_pg(
    conn,
    table: str,
    rows: Iterable[Mapping],
    conflict_cols: list[str],
    batch_size: int = 5000,
) -> int:
    rows_list = list(rows)
    if not rows_list:
        return 0
    cols = list(rows_list[0].keys())
    col_list = ", ".join(cols)
    conflict_list = ", ".join(conflict_cols)
    non_conflict_cols = [c for c in cols if c not in conflict_cols]
    if non_conflict_cols:
        update_clause = ", ".join([f"{c}=excluded.{c}" for c in non_conflict_cols])
        conflict_action = f"ON CONFLICT ({conflict_list}) DO UPDATE SET {update_clause}"
    else:
        conflict_action = f"ON CONFLICT ({conflict_list}) DO NOTHING"

    if _is_sqlite_connection(conn):
        placeholders = ", ".join(["?"] * len(cols))
        sql = f"INSERT INTO {table} ({col_list}) VALUES ({placeholders}) {conflict_action}"
        cur = conn.cursor()
        cur.executemany(sql, [tuple(r[c] for c in cols) for r in rows_list])
        conn.commit()
        return len(rows_list)

    from psycopg2.extras import execute_values

    deduped_rows = _deduplicate_by_conflict_key(rows_list, conflict_cols)
    sql = f"INSERT INTO {table} ({col_list}) VALUES %s {conflict_action}"
    values = [tuple(_clean_value(r[c]) for c in cols) for r in deduped_rows]
    with conn.cursor() as cur:
        execute_values(cur, sql, values, page_size=batch_size)
    conn.commit()
    return len(deduped_rows)


def ensure_warehouse_raw_columns(warehouse_conn) -> None:
    """Idempotently add real-Olist optional columns to warehouse raw tables if missing."""
    ddl_statements = [
        "ALTER TABLE raw.raw_orders_csv ADD COLUMN IF NOT EXISTS order_approved_at TIMESTAMP;",
        "ALTER TABLE raw.raw_orders_csv ADD COLUMN IF NOT EXISTS order_delivered_carrier_date TIMESTAMP;",
        "ALTER TABLE raw.raw_order_items_csv ADD COLUMN IF NOT EXISTS shipping_limit_date TIMESTAMP;",
    ]
    with warehouse_conn.cursor() as cur:
        for stmt in ddl_statements:
            cur.execute(stmt)
    warehouse_conn.commit()


def ingest_raw_csvs(
    raw_dir: Path,
    warehouse_conn=None,
    source_conn=None,
    load_customers_to_source: bool = True,
    load_customers_fallback: bool = False,
) -> dict[str, int]:
    """Ingest Olist CSVs idempotently into warehouse raw tables (and optionally source OLTP customers)."""
    close_wh = warehouse_conn is None
    close_src = source_conn is None and load_customers_to_source

    if warehouse_conn is None:
        warehouse_conn = get_pg_connection("warehouse")
    if load_customers_to_source and source_conn is None:
        source_conn = get_pg_connection("source")

    try:
        ensure_warehouse_raw_columns(warehouse_conn)

        orders_rows = project_records(read_csv_records(raw_dir / "orders.csv"), ORDERS_COLUMNS)
        items_rows = project_records(read_csv_records(raw_dir / "order_items.csv"), ORDER_ITEMS_COLUMNS)

        orders_loaded = upsert_rows_sqlite_or_pg(
            warehouse_conn, "raw.raw_orders_csv", orders_rows, ["order_id"]
        )
        items_loaded = upsert_rows_sqlite_or_pg(
            warehouse_conn, "raw.raw_order_items_csv", items_rows, ["order_id", "order_item_id"]
        )

        customers_oltp_loaded = 0
        customers_wh_loaded = 0
        customers_csv = raw_dir / "customers.csv"
        if customers_csv.exists():
            cust_rows = project_records(read_csv_records(customers_csv), CUSTOMERS_OLTP_COLUMNS)
            if load_customers_to_source and source_conn is not None:
                customers_oltp_loaded = upsert_rows_sqlite_or_pg(
                    source_conn, "oltp.customers", cust_rows, ["customer_id"]
                )
            if load_customers_fallback:
                ts_ms = int(time.time() * 1000)
                cdc_rows = [{**row, "cdc_op": "r", "cdc_ts_ms": ts_ms} for row in cust_rows]
                customers_wh_loaded = upsert_rows_sqlite_or_pg(
                    warehouse_conn, "raw.raw_customers_cdc", cdc_rows, ["customer_id"]
                )

        return {
            "orders_loaded": orders_loaded,
            "order_items_loaded": items_loaded,
            "customers_oltp_loaded": customers_oltp_loaded,
            "customers_warehouse_loaded": customers_wh_loaded,
        }
    finally:
        if close_wh:
            warehouse_conn.close()
        if close_src and source_conn is not None:
            source_conn.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Ingest Olist CSVs into PostgreSQL")
    parser.add_argument("--raw-dir", default="data/raw", help="Directory containing orders.csv, order_items.csv, customers.csv")
    parser.add_argument("--skip-source-customers", action="store_true", help="Do not upsert customers.csv into source oltp.customers")
    parser.add_argument("--fallback-warehouse-customers", action="store_true", help="Also upsert customers.csv directly into raw.raw_customers_cdc")
    args = parser.parse_args()

    t0 = time.perf_counter()
    result = ingest_raw_csvs(
        Path(args.raw_dir),
        load_customers_to_source=not args.skip_source_customers,
        load_customers_fallback=args.fallback_warehouse_customers,
    )
    elapsed = round(time.perf_counter() - t0, 2)
    print(f"CSV ingestion completed in {elapsed}s: {result}")
