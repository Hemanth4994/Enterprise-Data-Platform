"""Idempotent CSV ingestion into the warehouse raw layer."""
import csv
from pathlib import Path
from typing import Iterable, Mapping


def read_csv_records(csv_path: Path) -> list[dict[str, str]]:
    if not csv_path.exists():
        raise FileNotFoundError(f"CSV source file not found: {csv_path}")
    with csv_path.open("r", encoding="utf-8") as fh:
        return list(csv.DictReader(fh))


def upsert_rows_sqlite_or_pg(conn, table: str, rows: Iterable[Mapping], conflict_cols: list[str]) -> int:
    rows = list(rows)
    if not rows:
        return 0
    cols = list(rows[0].keys())
    placeholders = ", ".join(["?"] * len(cols))
    col_list = ", ".join(cols)
    conflict_list = ", ".join(conflict_cols)
    update_clause = ", ".join([f"{c}=excluded.{c}" for c in cols if c not in conflict_cols])
    sql = (
        f"INSERT INTO {table} ({col_list}) VALUES ({placeholders}) "
        f"ON CONFLICT ({conflict_list}) DO UPDATE SET {update_clause}"
    )
    cur = conn.cursor()
    cur.executemany(sql, [tuple(r[c] for c in cols) for r in rows])
    conn.commit()
    return len(rows)
