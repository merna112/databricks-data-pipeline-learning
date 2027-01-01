# Databricks Notebook

`databricks_pipeline.py` is a Databricks source notebook that rebuilds the
local Bronze / Silver / Gold pipeline with PySpark, Spark SQL, and Delta Lake.
`databricks_pipeline.ipynb` contains the same cells for import tools that
prefer Jupyter format.

This notebook was executed successfully on **Databricks Free Edition**
serverless compute on **1 January 2027**. The source files were uploaded to
the Unity Catalog Volume `workspace.default.landing`, all assertions passed,
and the eight Delta tables listed below were created with results matching
the verified local baseline.

## Default Unity Catalog layout

- Catalog: `workspace`
- Schema: `default` (built into Free Edition)
- Volume: `landing`
- Source files:
  - `/Volumes/workspace/default/landing/orders.csv`
  - `/Volumes/workspace/default/landing/customers.json`

The notebook creates the Volume if it does not exist; the `default` schema is already available in Free Edition. Upload the
two files from `../data/raw/` into the Volume before running the ingestion
cell. If the Volume does not exist yet, create the Volume first in
Catalog Explorer, or run only the configuration and Volume cells,
upload the files, and then run the remaining cells.

Alternatively, upload the files to a Workspace folder and edit `ORDERS_PATH`
and `CUSTOMERS_PATH` in the configuration cell, for example:

```text
/Workspace/Users/<your-email>/databricks-data-pipeline-learning/data/raw/orders.csv
```

## Run

1. Import `databricks_pipeline.py` into Databricks as a notebook.
2. Confirm the source paths and catalog/schema names in the configuration
   cell.
3. Attach serverless compute or a cluster with Unity Catalog access.
4. Run all cells.
5. Confirm the final cell prints `All Databricks pipeline assertions passed.`

Verified Databricks results:

- Raw orders: 12
- Silver orders: 7
- Rejected orders: 4
- Duplicate orders removed: 1
- Completed-order revenue: EGP 10,060.50

## Tables created

- `pipeline_learning_bronze_orders`
- `pipeline_learning_bronze_customers`
- `pipeline_learning_silver_orders`
- `pipeline_learning_silver_customers`
- `pipeline_learning_silver_rejected_orders`
- `pipeline_learning_gold_daily_sales`
- `pipeline_learning_gold_customer_sales`
- `pipeline_learning_gold_product_sales`

All tables are Delta tables in the configured schema. Re-running the notebook
overwrites them with the same deterministic sample-data results.

## If Unity Catalog is unavailable

Set `USE_UNITY_CATALOG = False` in the configuration cell. The notebook then
uses the legacy `hive_metastore.default` namespace and does not try to create
a Volume. Replace both `/Volumes/...` source paths with paths accessible to
the cluster, such as DBFS paths where legacy DBFS access is still enabled.
The PySpark transformations, Spark SQL, Delta writes, and assertions remain
unchanged.
