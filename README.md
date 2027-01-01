# Databricks Data Pipeline Learning

A hands-on data engineering project that implements a **Bronze / Silver / Gold** medallion pipeline locally with Python and SQL, then rebuilds and executes the same workflow on **Databricks Free Edition** with **PySpark, Spark SQL, Delta Lake, Unity Catalog Volumes, and serverless compute**.

> **Current status:** executed successfully on Databricks Free Edition on **1 January 2027**. The Databricks notebook imported the sample data from a Unity Catalog Volume, created eight Delta tables, and passed every assertion. This is a hands-on learning project, not a production Databricks deployment.

## Architecture

```mermaid
flowchart LR
    subgraph Sources["Source Data"]
        Orders["orders.csv"]
        Customers["customers.json"]
    end

    subgraph Databricks["Databricks Free Edition<br/>Serverless Workspace"]
        Volume["Unity Catalog Volume<br/>workspace.default.landing"]

        subgraph Bronze["Bronze Delta Tables<br/>PySpark Ingestion"]
            RawOrders["pipeline_learning_<br/>bronze_orders"]
            RawCustomers["pipeline_learning_<br/>bronze_customers"]
        end

        subgraph Silver["Silver Delta Tables<br/>PySpark Validation"]
            Validation["Type Casting<br/>Validation<br/>Deduplication"]
            CleanOrders["pipeline_learning_<br/>silver_orders"]
            CleanCustomers["pipeline_learning_<br/>silver_customers"]
            Rejected["pipeline_learning_<br/>silver_rejected_orders"]
        end

        subgraph Gold["Gold Delta Tables<br/>Spark SQL Aggregations"]
            Daily["pipeline_learning_<br/>gold_daily_sales"]
            CustomerSales["pipeline_learning_<br/>gold_customer_sales"]
            ProductSales["pipeline_learning_<br/>gold_product_sales"]
        end
    end

    Orders --> Volume
    Customers --> Volume
    Volume --> RawOrders
    Volume --> RawCustomers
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

## Verified Databricks Execution

The pipeline was executed in a Databricks Free Edition serverless workspace using:

- Unity Catalog Volume: `workspace.default.landing`
- Uploaded source files: `orders.csv` and `customers.json`
- Imported notebook: `databricks_pipeline`
- PySpark for Bronze ingestion and Silver transformations
- Spark SQL for Gold aggregations
- Delta Lake tables for every Bronze, Silver, and Gold dataset

All notebook assertions passed with results matching the verified local baseline:

| Metric | Result |
|---|---:|
| Raw orders | 12 |
| Silver orders | 7 |
| Rejected orders | 4 |
| Duplicate orders removed | 1 |
| Completed-order revenue | EGP 10,060.50 |
| Delta tables created | 8 |

### Delta Tables

- `pipeline_learning_bronze_orders`
- `pipeline_learning_bronze_customers`
- `pipeline_learning_silver_orders`
- `pipeline_learning_silver_customers`
- `pipeline_learning_silver_rejected_orders`
- `pipeline_learning_gold_daily_sales`
- `pipeline_learning_gold_customer_sales`
- `pipeline_learning_gold_product_sales`

## Pipeline Design

| Layer | Responsibility | Local implementation | Databricks implementation |
|---|---|---|---|
| **Bronze** | Preserve source data for traceability and reprocessing | Copies raw CSV and JSON files | PySpark reads files from a Unity Catalog Volume and writes Delta tables |
| **Silver** | Produce trusted, analysis-ready records | Python validation, deduplication, rejected-row handling, and `total_amount` calculation | PySpark type casting, validation, deduplication, rejected-row isolation, and Delta writes |
| **Gold** | Serve aggregated datasets for reporting and analytics | SQL transformations over SQLite | Spark SQL aggregations persisted as Delta tables |

The sample dataset intentionally contains a duplicate order, an unknown customer, a negative quantity, an invalid price, and a missing customer. Cancelled orders remain in Silver because they are valid records, but they are excluded from Gold revenue calculations.

## Tech Stack

- **Databricks Free Edition** with serverless compute
- **PySpark** for ingestion and Silver-layer transformations
- **Spark SQL** for Gold-layer aggregations
- **Delta Lake** for Bronze, Silver, and Gold tables
- **Unity Catalog** for the `workspace.default.landing` Volume
- **Python and SQL** for the equivalent local pipeline
- **SQLite** as the local analytical store
- **CSV and JSON** as source formats
- **Python `unittest`** for local automated verification

## Repository Structure

```text
databricks-data-pipeline-learning/
├── data/
│   └── raw/
│       ├── customers.json
│       └── orders.csv
├── notebooks/
│   ├── README.md
│   ├── databricks_pipeline.ipynb
│   └── databricks_pipeline.py
├── sql/
│   └── gold_transforms.sql
├── src/
│   └── pipeline.py
├── tests/
│   └── test_pipeline.py
└── README.md
```

Generated local files are written to `output/` and excluded from version control.

## Run on Databricks

1. Create or open the Unity Catalog Volume `workspace.default.landing`.
2. Upload `data/raw/orders.csv` and `data/raw/customers.json` to the Volume.
3. Import `notebooks/databricks_pipeline.py` as a Databricks notebook, or use `notebooks/databricks_pipeline.ipynb`.
4. Attach serverless compute.
5. Run all notebook cells.
6. Confirm the final assertion cell passes and the eight `pipeline_learning_*` Delta tables are created.

See [`notebooks/README.md`](notebooks/README.md) for configuration details and the legacy metastore fallback.

## Run the Local Pipeline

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

## Run the Local Tests

```bash
python3 -m unittest discover -s tests -v
```

The tests verify Silver-layer rejection and deduplication rules, the complete local pipeline output, and the expected completed-order revenue of **EGP 10,060.50**.

## Generated Local Outputs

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

- Bronze preserves source records before business-rule validation.
- Silver applies deterministic validation and data-quality rules.
- Invalid records are quarantined with explicit rejection reasons instead of being silently discarded.
- Deduplication is applied after validation.
- Gold uses joins and aggregations to produce daily, customer-level, and product-level sales datasets.
- Row counts, rejection reasons, revenue totals, and notebook assertions make both implementations independently verifiable.
- The Databricks results were compared with the local baseline and matched exactly.

## Roadmap

- [x] Implement Bronze, Silver, and Gold layers locally
- [x] Add validation, deduplication, and rejected-record handling
- [x] Add SQL-based Gold aggregations
- [x] Add automated local pipeline tests
- [x] Rebuild ingestion and Silver transformations with PySpark
- [x] Persist each layer as Delta tables
- [x] Run Gold transformations with Spark SQL
- [x] Execute the notebook on Databricks Free Edition serverless compute
- [x] Compare Databricks results with the verified local baseline
- [ ] Orchestrate the workflow with a Databricks Job
- [ ] Add incremental ingestion and Delta Lake merge operations

## Key Concepts

- Medallion architecture
- Batch data ingestion
- Unity Catalog Volumes
- PySpark DataFrame transformations
- Spark SQL aggregations
- Delta Lake tables
- Data-quality validation and quarantine
- Deduplication
- Reproducible pipeline verification
