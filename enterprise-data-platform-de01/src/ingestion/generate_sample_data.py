"""Generate deterministic Olist-aligned sample CSV files for local & CI testing."""
import csv
from datetime import datetime, timedelta
from pathlib import Path
import random


def generate_olist_sample(output_dir: Path, num_orders: int = 120, seed: int = 42) -> dict:
    rng = random.Random(seed)
    output_dir.mkdir(parents=True, exist_ok=True)

    cities = [
        ("Sao Paulo", "SP"),
        ("Rio de Janeiro", "RJ"),
        ("Belo Horizonte", "MG"),
        ("Curitiba", "PR"),
        ("Porto Alegre", "RS"),
    ]
    statuses = ["delivered", "delivered", "delivered", "shipped", "processing", "canceled"]
    base_dt = datetime(2026, 10, 1, 8, 0, 0)

    customers_path = output_dir / "customers.csv"
    orders_path = output_dir / "orders.csv"
    items_path = output_dir / "order_items.csv"

    customers = []
    for i in range(1, 41):
        city, state = cities[i % len(cities)]
        customers.append({
            "customer_id": f"cust_{i:03d}",
            "customer_unique_id": f"uniq_{i:03d}",
            "customer_city": city,
            "customer_state": state,
        })

    orders = []
    items = []
    for idx in range(1, num_orders + 1):
        cust = rng.choice(customers)
        purchase_dt = base_dt + timedelta(hours=idx * 4)
        status = rng.choice(statuses)
        est_dt = purchase_dt + timedelta(days=7)
        deliv_dt = (purchase_dt + timedelta(days=rng.randint(2, 6))).isoformat(sep=" ") if status == "delivered" else ""
        order_id = f"ord_{idx:05d}"
        orders.append({
            "order_id": order_id,
            "customer_id": cust["customer_id"],
            "order_status": status,
            "order_purchase_timestamp": purchase_dt.isoformat(sep=" "),
            "order_delivered_customer_date": deliv_dt,
            "order_estimated_delivery_date": est_dt.isoformat(sep=" "),
        })
        n_items = rng.randint(1, 3)
        for item_no in range(1, n_items + 1):
            items.append({
                "order_id": order_id,
                "order_item_id": item_no,
                "product_id": f"prod_{rng.randint(1, 25):03d}",
                "seller_id": f"sell_{rng.randint(1, 8):02d}",
                "price": round(rng.uniform(25.0, 450.0), 2),
                "freight_value": round(rng.uniform(8.0, 45.0), 2),
            })

    for path, rows in [(customers_path, customers), (orders_path, orders), (items_path, items)]:
        with path.open("w", newline="", encoding="utf-8") as fh:
            writer = csv.DictWriter(fh, fieldnames=list(rows[0].keys()))
            writer.writeheader()
            writer.writerows(rows)

    return {
        "customers": len(customers),
        "orders": len(orders),
        "order_items": len(items),
        "output_dir": str(output_dir),
    }


if __name__ == "__main__":
    stats = generate_olist_sample(Path("data/raw"))
    print(f"Generated sample dataset: {stats}")
