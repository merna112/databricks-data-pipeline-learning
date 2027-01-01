"""A small, local Bronze -> Silver -> Gold data pipeline.

This project teaches data-engineering concepts that also appear in
Databricks (medallion architecture, Spark-style transformations, and
SQL analytics). It runs entirely with the Python standard library and
SQLite; it does not connect to Databricks.
"""

from __future__ import annotations

import csv
import json
import shutil
import sqlite3
from dataclasses import dataclass
from datetime import date
from pathlib import Path
from typing import Iterable


PROJECT_ROOT = Path(__file__).resolve().parents[1]
RAW_DIR = PROJECT_ROOT / "data" / "raw"
OUTPUT_DIR = PROJECT_ROOT / "output"
SQL_FILE = PROJECT_ROOT / "sql" / "gold_transforms.sql"


@dataclass(frozen=True)
class PipelineResult:
    raw_orders: int
    silver_orders: int
    rejected_orders: int
    duplicate_orders_removed: int
    gold_tables: tuple[str, ...]


def _read_csv(path: Path) -> list[dict[str, str]]:
    with path.open(newline="", encoding="utf-8") as file:
        return list(csv.DictReader(file))


def _write_csv(path: Path, rows: Iterable[dict[str, object]], fieldnames: list[str]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as file:
        writer = csv.DictWriter(file, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)


def ingest_bronze(raw_dir: Path, output_dir: Path) -> tuple[list[dict[str, str]], list[dict[str, str]]]:
    """Copy source files unchanged into Bronze, then read them for Silver.

    Bronze means: keep the data as it arrived. We do not clean it here,
    so the original input remains available for auditing and reprocessing.
    """
    bronze_dir = output_dir / "bronze"
    bronze_dir.mkdir(parents=True, exist_ok=True)
    shutil.copyfile(raw_dir / "orders.csv", bronze_dir / "orders.csv")
    shutil.copyfile(raw_dir / "customers.json", bronze_dir / "customers.json")

    orders = _read_csv(bronze_dir / "orders.csv")
    customers = json.loads((bronze_dir / "customers.json").read_text(encoding="utf-8"))
    return orders, customers


def clean_silver(
    raw_orders: list[dict[str, str]],
    raw_customers: list[dict[str, str]],
) -> tuple[list[dict[str, object]], list[dict[str, object]], list[dict[str, object]], int]:
    """Validate, type, deduplicate, and enrich orders for the Silver layer."""
    customers_by_id = {
        customer["customer_id"].strip(): {
            "customer_id": customer["customer_id"].strip(),
            "customer_name": customer["customer_name"].strip(),
            "city": customer["city"].strip(),
        }
        for customer in raw_customers
    }

    silver_orders: list[dict[str, object]] = []
    rejected_orders: list[dict[str, object]] = []
    seen_order_ids: set[int] = set()
    duplicates_removed = 0

    for raw in raw_orders:
        row = {key: (value or "").strip() for key, value in raw.items()}
        reason = ""

        try:
            order_id = int(row["order_id"])
            quantity = int(row["quantity"])
            unit_price = float(row["unit_price"])
            order_date = date.fromisoformat(row["order_date"]).isoformat()
        except (KeyError, TypeError, ValueError):
            reason = "invalid number or date"
            order_id = quantity = 0
            unit_price = 0.0
            order_date = row.get("order_date", "")

        if not reason and not row.get("customer_id"):
            reason = "missing customer_id"
        elif not reason and row["customer_id"] not in customers_by_id:
            reason = "unknown customer_id"
        elif not reason and quantity <= 0:
            reason = "quantity must be positive"
        elif not reason and unit_price < 0:
            reason = "unit_price must not be negative"
        elif not reason and row.get("status") not in {"completed", "cancelled"}:
            reason = "unsupported status"

        if reason:
            rejected_orders.append({**row, "rejection_reason": reason})
            continue

        if order_id in seen_order_ids:
            duplicates_removed += 1
            continue
        seen_order_ids.add(order_id)

        silver_orders.append(
            {
                "order_id": order_id,
                "customer_id": row["customer_id"],
                "product": row["product"],
                "quantity": quantity,
                "unit_price": round(unit_price, 2),
                "total_amount": round(quantity * unit_price, 2),
                "order_date": order_date,
                "status": row["status"],
            }
        )

    silver_customers = sorted(customers_by_id.values(), key=lambda item: item["customer_id"])
    silver_orders.sort(key=lambda item: int(item["order_id"]))
    return silver_orders, silver_customers, rejected_orders, duplicates_removed


def build_gold(
    silver_orders: list[dict[str, object]],
    silver_customers: list[dict[str, object]],
    output_dir: Path,
    sql_file: Path = SQL_FILE,
) -> tuple[str, ...]:
    """Load Silver into SQLite and run the SQL Gold transformations."""
    gold_dir = output_dir / "gold"
    gold_dir.mkdir(parents=True, exist_ok=True)
    database_path = gold_dir / "gold.db"

    with sqlite3.connect(database_path) as connection:
        connection.executescript(
            """
            DROP TABLE IF EXISTS silver_orders;
            DROP TABLE IF EXISTS silver_customers;
            CREATE TABLE silver_orders (
                order_id INTEGER PRIMARY KEY,
                customer_id TEXT NOT NULL,
                product TEXT NOT NULL,
                quantity INTEGER NOT NULL,
                unit_price REAL NOT NULL,
                total_amount REAL NOT NULL,
                order_date TEXT NOT NULL,
                status TEXT NOT NULL
            );
            CREATE TABLE silver_customers (
                customer_id TEXT PRIMARY KEY,
                customer_name TEXT NOT NULL,
                city TEXT NOT NULL
            );
            """
        )
        connection.executemany(
            """
            INSERT INTO silver_orders VALUES
            (:order_id, :customer_id, :product, :quantity, :unit_price,
             :total_amount, :order_date, :status)
            """,
            silver_orders,
        )
        connection.executemany(
            "INSERT INTO silver_customers VALUES (:customer_id, :customer_name, :city)",
            silver_customers,
        )
        connection.executescript(sql_file.read_text(encoding="utf-8"))

        gold_tables = ("daily_sales", "customer_sales", "product_sales")
        for table in gold_tables:
            cursor = connection.execute(f"SELECT * FROM {table}")
            columns = [description[0] for description in cursor.description]
            rows = [dict(zip(columns, values)) for values in cursor.fetchall()]
            _write_csv(gold_dir / f"{table}.csv", rows, columns)

    return gold_tables


def run_pipeline(
    raw_dir: Path = RAW_DIR,
    output_dir: Path = OUTPUT_DIR,
    sql_file: Path = SQL_FILE,
) -> PipelineResult:
    raw_orders, raw_customers = ingest_bronze(raw_dir, output_dir)
    silver_orders, silver_customers, rejected_orders, duplicates = clean_silver(
        raw_orders, raw_customers
    )

    silver_dir = output_dir / "silver"
    _write_csv(
        silver_dir / "orders.csv",
        silver_orders,
        [
            "order_id",
            "customer_id",
            "product",
            "quantity",
            "unit_price",
            "total_amount",
            "order_date",
            "status",
        ],
    )
    _write_csv(
        silver_dir / "customers.csv",
        silver_customers,
        ["customer_id", "customer_name", "city"],
    )
    _write_csv(
        silver_dir / "rejected_orders.csv",
        rejected_orders,
        [
            "order_id",
            "customer_id",
            "product",
            "quantity",
            "unit_price",
            "order_date",
            "status",
            "rejection_reason",
        ],
    )

    gold_tables = build_gold(silver_orders, silver_customers, output_dir, sql_file)
    return PipelineResult(
        raw_orders=len(raw_orders),
        silver_orders=len(silver_orders),
        rejected_orders=len(rejected_orders),
        duplicate_orders_removed=duplicates,
        gold_tables=gold_tables,
    )


def main() -> None:
    result = run_pipeline()
    print("Pipeline finished successfully")
    print(f"Raw orders: {result.raw_orders}")
    print(f"Silver orders: {result.silver_orders}")
    print(f"Rejected orders: {result.rejected_orders}")
    print(f"Duplicate orders removed: {result.duplicate_orders_removed}")
    print("Gold tables: " + ", ".join(result.gold_tables))
    print(f"Outputs: {OUTPUT_DIR}")


if __name__ == "__main__":
    main()
