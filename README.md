# Databricks Data Pipeline Learning

A hands-on data engineering project that implements a local **Bronze / Silver / Gold** pipeline with Python and SQL. It models the core workflow used in modern lakehouse platforms and provides a foundation for rebuilding the same pipeline with **PySpark, Spark SQL, and Delta Lake on Databricks**.

> **Current status:** local learning project. The pipeline has not yet been executed on Databricks, and this repository does not claim production Databricks experience.

## Architecture

```mermaid
flowchart LR
    subgraph Sources["Source Data"]
        Orders["orders.csv"]
        Customers["customers.json"]
    end

    subgraph Bronze["Bronze Layer"]
        RawOrders["Raw Orders"]
        RawCustomers["Raw Customers"]
    end

    subgraph Silver["Silver Layer"]
        Validation["Type Casting<br/>Validation<br/>Deduplication"]
        CleanOrders["Clean Orders"]
        CleanCustomers["Clean Customers"]
        Rejected["Rejected Orders<br/>with Reasons"]
    end

    subgraph Gold["Gold Layer"]
        Daily["daily_sales"]
        CustomerSales["customer_sales"]
        ProductSales["product_sales"]
    end

    Orders --> RawOrders
    Customers --> RawCustomers
    RawOrders --> Validation
    RawCustomers --> Validation
    Validation --> CleanOrders
    Validation --> CleanCustomers
    Validation --> Rejected
    CleanOrders --> Daily
    CleanOrders --> CustomerSales
    CleanOrders --> ProductSales
    CleanCustomers --> CustomerSales
```

## Pipeline Design

| Layer | Responsibility | Implementation |
|---|---|---|
| **Bronze** | Preserve source data exactly as received for traceability and reprocessing | Copies raw CSV and JSON files without transformation |
| **Silver** | Produce trusted, analysis-ready records | Casts types, validates business rules, removes duplicates, calculates `total_amount`, and isolates rejected rows with explicit reasons |
| **Gold** | Serve aggregated datasets for reporting and analytics | Builds daily, customer-level, and product-level sales tables with SQL |

The sample dataset intentionally contains a duplicate order, an unknown customer, a negative quantity, an invalid price, and a missing customer. Cancelled orders remain in Silver because they are valid records, but they are excluded from Gold revenue calculations.

## Tech Stack

- **Python** for ingestion, validation, and pipeline orchestration
- **SQL** for Gold-layer transformations
- **SQLite** as the local analytical store
- **CSV and JSON** as source formats
- **Python `unittest`** for automated verification

## Repository Structure

```text
databricks-data-pipeline-learning/
├── data/
│   └── raw/
│       ├── customers.json
│       └── orders.csv
├── sql/
│   └── gold_transforms.sql
├── src/
│   └── pipeline.py
├── tests/
│   └── test_pipeline.py
└── README.md
```

Generated files are written to `output/` and excluded from version control.

## Run the Pipeline

```bash
python3 src/pipeline.py
```

Expected output:

```text
Pipeline finished successfully
Raw orders: 12
Silver orders: 7
Rejected orders: 4
Duplicate orders removed: 1
Gold tables: daily_sales, customer_sales, product_sales
```

## Run the Tests

```bash
python3 -m unittest discover -s tests -v
```

The tests verify Silver-layer rejection and deduplication rules, the complete pipeline output, and the expected completed-order revenue of **EGP 10,060.50**.

## Generated Outputs

```text
output/
├── bronze/
│   ├── customers.json
│   └── orders.csv
├── silver/
│   ├── customers.csv
│   ├── orders.csv
│   └── rejected_orders.csv
└── gold/
    ├── customer_sales.csv
    ├── daily_sales.csv
    ├── gold.db
    └── product_sales.csv
```

## Implementation Notes

- `ingest_bronze()` stores source files without modifying them.
- `clean_silver()` applies deterministic validation and data-quality rules.
- Invalid records are quarantined instead of being silently discarded.
- `build_gold()` loads trusted Silver data into SQLite and executes the SQL transformations in `sql/gold_transforms.sql`.
- Row counts, rejection reasons, and revenue totals make the pipeline output independently verifiable.

## Databricks Mapping

| Local implementation | Databricks equivalent |
|---|---|
| CSV and JSON files in Bronze | Files or Delta tables in a Bronze layer |
| Python validation and transformations | PySpark DataFrame transformations |
| SQLite and SQL | Spark SQL over Delta tables |
| Gold CSV files and SQLite tables | Delta tables for BI, reporting, and AI workloads |
| Manual local execution | Scheduled or event-driven Databricks Jobs |

## Roadmap

- [x] Implement Bronze, Silver, and Gold layers locally
- [x] Add validation, deduplication, and rejected-record handling
- [x] Add SQL-based Gold aggregations
- [x] Add automated pipeline tests
- [ ] Rebuild ingestion and Silver transformations with PySpark
- [ ] Persist each layer as a Delta table
- [ ] Run Gold transformations with Spark SQL
- [ ] Orchestrate the workflow with a Databricks Job
- [ ] Compare Databricks results with the verified local baseline

## Key Concepts

- Medallion architecture
- Batch data ingestion
- Data-quality validation and quarantine
- Deduplication
- Dimensional joins and aggregations
- Reproducible pipeline verification
- Lakehouse migration path to Databricks
