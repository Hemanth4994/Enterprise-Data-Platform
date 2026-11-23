"""Great Expectations-compatible data quality gate that halts the pipeline on bad data."""
import argparse
import sys
from pathlib import Path
import pandas as pd

VALID_STATUSES = {"delivered", "shipped", "processing", "canceled", "invoiced", "created"}


def validate_orders_and_items(orders_csv: Path, items_csv: Path) -> dict:
    orders = pd.read_csv(orders_csv)
    items = pd.read_csv(items_csv)
    failures = []

    # 1. Null checks
    for col in ("order_id", "customer_id", "order_status", "order_purchase_timestamp"):
        null_cnt = int(orders[col].isna().sum())
        if null_cnt > 0:
            failures.append(f"orders.{col} has {null_cnt} null values")

    # 2. Uniqueness check
    dup_cnt = int(orders["order_id"].duplicated().sum())
    if dup_cnt > 0:
        failures.append(f"orders.order_id has {dup_cnt} duplicate keys")

    # 3. Domain / accepted values check
    invalid_statuses = sorted(set(orders["order_status"].dropna().astype(str)) - VALID_STATUSES)
    if invalid_statuses:
        failures.append(f"orders.order_status has invalid values: {invalid_statuses}")

    # 4. Range checks on item prices & freight
    neg_prices = int((items["price"] < 0).sum())
    if neg_prices > 0:
        failures.append(f"order_items.price has {neg_prices} negative values")

    extreme_prices = int((items["price"] > 100000).sum())
    if extreme_prices > 0:
        failures.append(f"order_items.price has {extreme_prices} out-of-range values (>100000)")

    neg_freight = int((items["freight_value"] < 0).sum())
    if neg_freight > 0:
        failures.append(f"order_items.freight_value has {neg_freight} negative values")

    # 5. Referential integrity check
    orphan_items = int((~items["order_id"].isin(orders["order_id"])).sum())
    if orphan_items > 0:
        failures.append(f"order_items has {orphan_items} orphan rows with unknown order_id")

    return {
        "success": len(failures) == 0,
        "orders_checked": len(orders),
        "items_checked": len(items),
        "failures": failures,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Run DE-01 Data Quality Gate")
    parser.add_argument("--input", required=True, help="Path to orders CSV")
    parser.add_argument("--items", required=True, help="Path to order_items CSV")
    args = parser.parse_args()

    res = validate_orders_and_items(Path(args.input), Path(args.items))
    print(res)
    if not res["success"]:
        sys.exit(1)
