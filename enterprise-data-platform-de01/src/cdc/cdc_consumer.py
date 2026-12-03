"""Normalize Debezium PostgreSQL CDC envelope events and stream them into warehouse raw layer."""
import argparse
import json
import os
import time
from typing import Any, Optional

from src.ingestion.csv_ingestor import get_pg_connection, upsert_rows_sqlite_or_pg

CUSTOMER_CDC_COLUMNS = (
    "customer_id",
    "customer_unique_id",
    "customer_city",
    "customer_state",
    "cdc_op",
    "cdc_ts_ms",
)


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


def deduplicate_cdc_records(records: list[dict[str, Any]], key_col: str = "customer_id") -> list[dict[str, Any]]:
    """Keep the latest event per key (by cdc_ts_ms) so batch upserts stay deterministic."""
    latest: dict[Any, dict[str, Any]] = {}
    for rec in records:
        key = rec.get(key_col)
        if key is None:
            continue
        prev = latest.get(key)
        if prev is None or int(rec.get("cdc_ts_ms", 0)) >= int(prev.get("cdc_ts_ms", 0)):
            latest[key] = {col: rec.get(col) for col in CUSTOMER_CDC_COLUMNS}
    return list(latest.values())


def consume_customer_cdc_events(
    bootstrap_servers: str | None = None,
    topic: str = "olist_cdc.oltp.customers",
    group_id: str | None = "de01-customers-cdc-consumer",
    max_idle_ms: int = 5000,
    from_beginning: bool = True,
    warehouse_conn=None,
    join_timeout_ms: int = 15000,
) -> dict[str, int]:
    """Drain Debezium customer CDC events from Kafka and idempotently upsert into raw.raw_customers_cdc."""
    from kafka import KafkaConsumer

    servers = bootstrap_servers or os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:29092")
    consumer = KafkaConsumer(
        topic,
        bootstrap_servers=[s.strip() for s in servers.split(",") if s.strip()],
        group_id=group_id,
        auto_offset_reset="earliest" if from_beginning else "latest",
        enable_auto_commit=False,
    )

    events_read = 0
    parsed_records: list[dict[str, Any]] = []
    op_counts: dict[str, int] = {"r": 0, "c": 0, "u": 0, "d": 0}

    try:
        start_time = time.monotonic()
        last_activity_time: float | None = None

        while True:
            records_by_tp = consumer.poll(timeout_ms=1000, max_records=5000)
            now = time.monotonic()

            if records_by_tp:
                last_activity_time = now
                for messages in records_by_tp.values():
                    for msg in messages:
                        events_read += 1
                        if not msg.value:
                            continue
                        payload = json.loads(msg.value.decode("utf-8"))
                        parsed = parse_debezium_event(payload)
                        if parsed and parsed.get("customer_id"):
                            op = str(parsed.get("cdc_op", ""))
                            if op in op_counts:
                                op_counts[op] += 1
                            parsed_records.append(parsed)
                continue

            # Wait up to join_timeout_ms for initial Kafka group assignment before idling out
            if not consumer.assignment():
                if (now - start_time) * 1000 >= join_timeout_ms:
                    break
                continue

            if last_activity_time is None:
                last_activity_time = now
                continue

            if (now - last_activity_time) * 1000 >= max_idle_ms:
                break

        deduped = deduplicate_cdc_records(parsed_records, key_col="customer_id")
        upserted = 0
        if deduped:
            close_conn = warehouse_conn is None
            if warehouse_conn is None:
                warehouse_conn = get_pg_connection("warehouse")
            try:
                upserted = upsert_rows_sqlite_or_pg(
                    warehouse_conn,
                    "raw.raw_customers_cdc",
                    deduped,
                    ["customer_id"],
                )
            finally:
                if close_conn:
                    warehouse_conn.close()

        if group_id and events_read > 0:
            consumer.commit()
    finally:
        consumer.close()

    return {
        "events_read": events_read,
        "parsed_records": len(parsed_records),
        "unique_customers_upserted": upserted,
        **op_counts,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Consume Debezium customer CDC events from Kafka to Warehouse PG")
    parser.add_argument("--bootstrap-servers", default=None, help="Kafka bootstrap servers")
    parser.add_argument("--topic", default="olist_cdc.oltp.customers", help="Debezium Kafka topic")
    parser.add_argument("--group-id", default="de01-customers-cdc-consumer", help="Kafka consumer group ID")
    parser.add_argument("--max-idle-ms", type=int, default=5000, help="Idle timeout before exiting")
    parser.add_argument("--from-beginning", action="store_true", help="Read from earliest offset for fresh group")
    args = parser.parse_args()

    t0 = time.perf_counter()
    stats = consume_customer_cdc_events(
        bootstrap_servers=args.bootstrap_servers,
        topic=args.topic,
        group_id=args.group_id,
        max_idle_ms=args.max_idle_ms,
        from_beginning=args.from_beginning,
    )
    elapsed = round(time.perf_counter() - t0, 2)
    print(f"CDC consumption completed in {elapsed}s: {stats}")
