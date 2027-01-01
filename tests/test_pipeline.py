import csv
import sqlite3
import sys
import tempfile
import unittest
from pathlib import Path


PROJECT_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT_ROOT / "src"))

from pipeline import clean_silver, run_pipeline  # noqa: E402


class PipelineTests(unittest.TestCase):
    def test_clean_silver_rejects_bad_rows_and_removes_duplicates(self) -> None:
        customers = [{"customer_id": "C001", "customer_name": "Amina", "city": "Cairo"}]
        orders = [
            {
                "order_id": "1",
                "customer_id": "C001",
                "product": "Keyboard",
                "quantity": "2",
                "unit_price": "10.50",
                "order_date": "2027-01-01",
                "status": "completed",
            },
            {
                "order_id": "1",
                "customer_id": "C001",
                "product": "Keyboard",
                "quantity": "2",
                "unit_price": "10.50",
                "order_date": "2027-01-01",
                "status": "completed",
            },
            {
                "order_id": "2",
                "customer_id": "C404",
                "product": "Mouse",
                "quantity": "1",
                "unit_price": "5",
                "order_date": "2027-01-01",
                "status": "completed",
            },
        ]

        silver, _, rejected, duplicates = clean_silver(orders, customers)

        self.assertEqual(len(silver), 1)
        self.assertEqual(silver[0]["total_amount"], 21.0)
        self.assertEqual(len(rejected), 1)
        self.assertEqual(rejected[0]["rejection_reason"], "unknown customer_id")
        self.assertEqual(duplicates, 1)

    def test_full_pipeline_creates_expected_layers_and_gold_totals(self) -> None:
        with tempfile.TemporaryDirectory() as temporary_directory:
            output_dir = Path(temporary_directory) / "output"
            result = run_pipeline(output_dir=output_dir)

            self.assertEqual(result.raw_orders, 12)
            self.assertEqual(result.silver_orders, 7)
            self.assertEqual(result.rejected_orders, 4)
            self.assertEqual(result.duplicate_orders_removed, 1)
            self.assertTrue((output_dir / "bronze" / "orders.csv").exists())
            self.assertTrue((output_dir / "silver" / "rejected_orders.csv").exists())

            with (output_dir / "gold" / "daily_sales.csv").open(
                newline="", encoding="utf-8"
            ) as file:
                daily_sales = list(csv.DictReader(file))
            self.assertEqual(
                [(row["order_date"], row["revenue_egp"]) for row in daily_sales],
                [
                    ("2027-01-01", "1850.5"),
                    ("2027-01-02", "6860.0"),
                    ("2027-01-03", "750.0"),
                    ("2027-01-04", "600.0"),
                ],
            )

            with sqlite3.connect(output_dir / "gold" / "gold.db") as connection:
                total_revenue = connection.execute(
                    "SELECT ROUND(SUM(revenue_egp), 2) FROM daily_sales"
                ).fetchone()[0]
            self.assertEqual(total_revenue, 10060.5)


if __name__ == "__main__":
    unittest.main()
