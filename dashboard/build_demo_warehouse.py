"""Build a self-contained demo warehouse for the dashboard.

The dashboard normally reads the PostgreSQL warehouse the ETL pipeline fills. For a demo that
anyone can open, it needs a database that ships with the repository: no Postgres, no marts to
load, no service to wire. This script builds one.

It reuses the repository's own data generator (`scripts/generate_mock_data.py`) rather than
inventing a second dataset, so the numbers on the demo page are the same shape as the ones the
pipeline produces locally. Everything in it is synthetic.

    python dashboard/build_demo_warehouse.py

Writes `dashboard/demo_warehouse.db` (SQLite). Re-run it any time; the output is deterministic
because the generator is seeded here.
"""

from __future__ import annotations

import json
import random
import sqlite3
import sys
from collections import defaultdict
from datetime import datetime, timedelta
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO_ROOT / "scripts"))

import generate_mock_data as gen  # noqa: E402  (path insert must come first)

DB_PATH = Path(__file__).resolve().parent / "demo_warehouse.db"
SEED = 20260903  # the day the platform was first committed; fixed so the demo is reproducible


def build_rows() -> dict[str, list[dict]]:
    random.seed(SEED)
    customers = gen.generate_customers(400)
    products = gen.generate_products(60)
    orders = gen.generate_orders(customers, products, 4000)
    return {"customers": customers, "products": products, "orders": orders}


def revenue_mart(orders: list[dict], products: list[dict]) -> list[dict]:
    price = {p["product_id"]: p for p in products}
    by_day: dict[str, dict] = defaultdict(
        lambda: {
            "total_revenue": 0.0,
            "total_orders": 0,
            "margin_weighted": 0.0,
            "electronics_revenue": 0.0,
            "clothing_revenue": 0.0,
            "home_revenue": 0.0,
        }
    )
    for order in orders:
        day = str(order["created_at"])[:10]
        bucket = by_day[day]
        bucket["total_revenue"] += float(order["amount"])
        bucket["total_orders"] += 1
        product = price.get(order["product_id"], {})
        category = str(product.get("category", "")).lower()
        if category in ("electronics", "clothing", "home"):
            bucket[f"{category}_revenue"] += float(order["amount"])
        cost = float(product.get("cost", 0.0))
        amount = float(order["amount"])
        if amount:
            bucket["margin_weighted"] += (amount - cost * int(order["quantity"])) / amount

    rows = []
    for day in sorted(by_day):
        bucket = by_day[day]
        orders_on_day = bucket["total_orders"] or 1
        rows.append(
            {
                "date_day": day,
                "total_revenue": round(bucket["total_revenue"], 2),
                "total_orders": bucket["total_orders"],
                "avg_order_value": round(bucket["total_revenue"] / orders_on_day, 2),
                "avg_gross_margin_pct": round(100.0 * bucket["margin_weighted"] / orders_on_day, 2),
                "electronics_revenue": round(bucket["electronics_revenue"], 2),
                "clothing_revenue": round(bucket["clothing_revenue"], 2),
                "home_revenue": round(bucket["home_revenue"], 2),
            }
        )
    return rows


def customer_mart(customers: list[dict], orders: list[dict]) -> list[dict]:
    totals: dict[str, dict] = defaultdict(lambda: {"orders": 0, "revenue": 0.0, "last": ""})
    for order in orders:
        bucket = totals[order["customer_id"]]
        bucket["orders"] += 1
        bucket["revenue"] += float(order["amount"])
        bucket["last"] = max(bucket["last"], str(order["created_at"]))

    rows = []
    for customer in customers:
        bucket = totals.get(customer["customer_id"])
        if not bucket or not bucket["orders"]:
            continue
        revenue = bucket["revenue"]
        rows.append(
            {
                "customer_full_name": f"{customer['first_name']} {customer['last_name']}",
                "customer_segment": customer["tier"].title(),
                "engagement_status": "Active" if bucket["orders"] >= 3 else "Occasional",
                "total_orders": bucket["orders"],
                "lifetime_revenue": round(revenue, 2),
                "clv_score": round(revenue * 0.35 + bucket["orders"] * 2.0, 2),
            }
        )
    return sorted(rows, key=lambda r: r["lifetime_revenue"], reverse=True)


def pipeline_runs() -> list[dict]:
    """Twenty runs of the two pipelines this repo actually has, ending yesterday."""
    end = datetime.utcnow().replace(minute=0, second=0, microsecond=0)
    rows = []
    for i in range(20):
        start = end - timedelta(hours=6 * (20 - i))
        failed = i in (3, 11)
        rows.append(
            {
                "pipeline_name": "daily_ingestion" if i % 2 == 0 else "hourly_events",
                "status": "failed" if failed else "success",
                "start_time": start.isoformat(sep=" ", timespec="seconds"),
                "end_time": (start + timedelta(minutes=4 if failed else 11)).isoformat(
                    sep=" ", timespec="seconds"
                ),
                "rows_processed": 0 if failed else 900 + i * 37,
                "rows_loaded": 0 if failed else 890 + i * 37,
                "error_message": "source API returned 503" if failed else None,
            }
        )
    return rows


def write_db(rows: dict[str, list[dict]], marts: dict[str, list[dict]]) -> None:
    if DB_PATH.exists():
        DB_PATH.unlink()
    conn = sqlite3.connect(DB_PATH)
    try:
        # raw + staging: the same generated rows, which is what the ETL would have loaded
        for table, payload in (
            ("customers", rows["customers"]),
            ("products", rows["products"]),
            ("orders", rows["orders"]),
            ("stg_customers", rows["customers"]),
            ("stg_products", rows["products"]),
            ("stg_orders", rows["orders"]),
            ("mart_revenue", marts["revenue"]),
            ("mart_customer_analytics", marts["customers"]),
            ("pipeline_runs", marts["runs"]),
        ):
            write_table(conn, table, payload)
        conn.commit()
    finally:
        conn.close()


def write_table(conn: sqlite3.Connection, name: str, payload: list[dict]) -> None:
    if not payload:
        return
    columns = list(payload[0].keys())
    conn.execute(f"DROP TABLE IF EXISTS {name}")
    conn.execute(f"CREATE TABLE {name} ({', '.join(c for c in columns)})")
    placeholders = ", ".join("?" for _ in columns)
    conn.executemany(
        f"INSERT INTO {name} VALUES ({placeholders})",
        [tuple(row.get(column) for column in columns) for row in payload],
    )


def main() -> None:
    rows = build_rows()
    marts = {
        "revenue": revenue_mart(rows["orders"], rows["products"]),
        "customers": customer_mart(rows["customers"], rows["orders"]),
        "runs": pipeline_runs(),
    }
    write_db(rows, marts)
    print(
        json.dumps(
            {
                "db": str(DB_PATH),
                "bytes": DB_PATH.stat().st_size,
                "revenue_days": len(marts["revenue"]),
                "customers": len(marts["customers"]),
                "pipeline_runs": len(marts["runs"]),
                "orders": len(rows["orders"]),
                "seed": SEED,
            },
            indent=2,
        )
    )


if __name__ == "__main__":
    main()
