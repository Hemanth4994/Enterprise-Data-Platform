"""Normalize Debezium PostgreSQL CDC envelope events for warehouse upsert."""
from typing import Any, Optional


def parse_debezium_event(event: dict[str, Any]) -> Optional[dict[str, Any]]:
    payload = event.get("payload", event)
    op = payload.get("op")
    ts_ms = payload.get("ts_ms", 0)
    if op in ("c", "u", "r"):
        record = dict(payload.get("after") or {})
        record["cdc_op"] = op
        record["cdc_ts_ms"] = ts_ms
        return record
    if op == "d":
        record = dict(payload.get("before") or {})
        record["cdc_op"] = "d"
        record["cdc_ts_ms"] = ts_ms
        return record
    return None
