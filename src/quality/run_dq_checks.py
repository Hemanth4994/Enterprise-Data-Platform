"""Great Expectations-compatible data quality gate that halts the pipeline on bad data."""
import argparse
import sys
from pathlib import Path
import pandas as pd

# Full Olist order lifecycle statuses (including 'approved' and 'unavailable' in real Kaggle Olist data)
VALID_STATUSES = {
    "delivered",
    "shipped",
    "processing",
    "canceled",
    "invoiced",
    "created",
    "approved",
    "unavailable",
}


def validate_orders_and_items(
    orders_csv: Path,
    items_csv: Path,
    customers_csv: Path | None = None,
) -> dict:
    """Validate Olist orders, order_items, and optional customers CSVs before warehouse load."""
    orders = pd.read_csv(orders_csv, low_memory=False)
    items = pd.read_csv(items_csv, low_memory=False)
    failures: list[str] = []
    warnings: list[str] = []

    # 1. Required non-null checks on orders (delivery timestamps are legitimately nullable on non-delivered orders)
    for col in (
        "order_id",
        "customer_id",
        "order_status",
        "order_purchase_timestamp",
        "order_estimated_delivery_date",
    ):
        if col not in orders.columns:
            failures.append(f"orders missing required column: {col}")
            continue
        null_cnt = int(orders[col].isna().sum())
        if null_cnt > 0:
            failures.append(f"orders.{col} has {null_cnt} null values")

    # 2. Uniqueness check on orders.order_id
    dup_cnt = int(orders["order_id"].duplicated().sum())
    if dup_cnt > 0:
        failures.append(f"orders.order_id has {dup_cnt} duplicate keys")

    # 3. Domain / accepted values check on order_status
    normalized_statuses = orders["order_status"].dropna().astype(str).str.strip().str.lower()
    invalid_statuses = sorted(set(normalized_statuses) - VALID_STATUSES)
    if invalid_statuses:
        failures.append(f"orders.order_status has invalid values: {invalid_statuses}")

    # 4. Required non-null & composite PK uniqueness checks on order_items
    for col in ("order_id", "order_item_id", "product_id", "seller_id", "price", "freight_value"):
        if col not in items.columns:
            failures.append(f"order_items missing required column: {col}")
            continue
        null_cnt = int(items[col].isna().sum())
        if null_cnt > 0:
            failures.append(f"order_items.{col} has {null_cnt} null values")

    if {"order_id", "order_item_id"}.issubset(items.columns):
        item_dup_cnt = int(items.duplicated(subset=["order_id", "order_item_id"]).sum())
        if item_dup_cnt > 0:
            failures.append(f"order_items.(order_id, order_item_id) has {item_dup_cnt} duplicate keys")

    # 5. Range checks on item prices & freight
    neg_prices = int((items["price"] < 0).sum())
    if neg_prices > 0:
        failures.append(f"order_items.price has {neg_prices} negative values")

    extreme_prices = int((items["price"] > 100000).sum())
    if extreme_prices > 0:
        failures.append(f"order_items.price has {extreme_prices} out-of-range values (>100000)")

    neg_freight = int((items["freight_value"] < 0).sum())
    if neg_freight > 0:
        failures.append(f"order_items.freight_value has {neg_freight} negative values")

    # 6. Referential integrity check: order_items.order_id -> orders.order_id
    orphan_items = int((~items["order_id"].isin(orders["order_id"])).sum())
    if orphan_items > 0:
        failures.append(f"order_items has {orphan_items} orphan rows with unknown order_id")

    # 7. Optional customers checks & orders.customer_id referential integrity
    customers_checked = 0
    if customers_csv is not None:
        customers = pd.read_csv(customers_csv, low_memory=False)
        customers_checked = len(customers)
        for col in ("customer_id", "customer_unique_id", "customer_city", "customer_state"):
            if col not in customers.columns:
                failures.append(f"customers missing required column: {col}")
                continue
            null_cnt = int(customers[col].isna().sum())
            if null_cnt > 0:
                failures.append(f"customers.{col} has {null_cnt} null values")
        if "customer_id" in customers.columns:
            cust_dup_cnt = int(customers["customer_id"].duplicated().sum())
            if cust_dup_cnt > 0:
                failures.append(f"customers.customer_id has {cust_dup_cnt} duplicate keys")
            orphan_orders = int((~orders["customer_id"].isin(customers["customer_id"])).sum())
            if orphan_orders > 0:
                failures.append(f"orders has {orphan_orders} orphan rows with unknown customer_id")
        if "customer_state" in customers.columns:
            bad_states = int((customers["customer_state"].dropna().astype(str).str.strip().str.len() != 2).sum())
            if bad_states > 0:
                failures.append(f"customers.customer_state has {bad_states} non-2-letter state codes")

    # 8. Non-fatal observability profiles (real Olist edge cases documented cleanly)
    missing_deliv = int(orders["order_delivered_customer_date"].isna().sum())
    delivered_missing_deliv = int(
        ((normalized_statuses == "delivered") & orders["order_delivered_customer_date"].isna()).sum()
    )
    orders_without_items = int((~orders["order_id"].isin(items["order_id"])).sum())
    zero_freight_items = int((items["freight_value"] == 0).sum())

    if missing_deliv > 0:
        warnings.append(f"orders.order_delivered_customer_date is null on {missing_deliv} orders (expected for non-delivered statuses)")
    if delivered_missing_deliv > 0:
        warnings.append(f"{delivered_missing_deliv} orders with status='delivered' have null order_delivered_customer_date")
    if orders_without_items > 0:
        warnings.append(f"{orders_without_items} orders have 0 line items (mostly unavailable/canceled)")

    return {
        "success": len(failures) == 0,
        "orders_checked": len(orders),
        "items_checked": len(items),
        "customers_checked": customers_checked,
        "failures": failures,
        "warnings": warnings,
        "profile": {
            "orders_missing_delivery_date": missing_deliv,
            "delivered_orders_missing_delivery_date": delivered_missing_deliv,
            "orders_without_items": orders_without_items,
            "zero_freight_items": zero_freight_items,
            "status_counts": normalized_statuses.value_counts().to_dict(),
        },
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Run DE-01 Data Quality Gate")
    parser.add_argument("--input", required=True, help="Path to orders CSV")
    parser.add_argument("--items", required=True, help="Path to order_items CSV")
    parser.add_argument("--customers", required=False, default=None, help="Optional path to customers CSV")
    args = parser.parse_args()

    customers_path = Path(args.customers) if args.customers else None
    res = validate_orders_and_items(Path(args.input), Path(args.items), customers_path)
    print(res)
    if not res["success"]:
        sys.exit(1)
