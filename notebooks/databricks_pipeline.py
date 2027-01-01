# Databricks notebook source
# MAGIC %md
# MAGIC # Databricks Data Pipeline Learning
# MAGIC
# MAGIC This notebook rebuilds the local Bronze / Silver / Gold project with
# MAGIC **PySpark, Spark SQL, and Delta Lake**.
# MAGIC
# MAGIC **Before running:** upload `orders.csv` and `customers.json` to the
# MAGIC Unity Catalog Volume configured below, or change the two source paths
# MAGIC to Workspace / Volume paths that exist in your workspace.
# MAGIC
# MAGIC Expected verification results: 12 raw orders, 7 Silver orders,
# MAGIC 4 rejected orders, 1 duplicate removed, and EGP 10,060.50 in
# MAGIC completed-order revenue.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Configuration
# MAGIC
# MAGIC The defaults target Databricks Free Edition with Unity Catalog:
# MAGIC catalog `workspace`, the built-in `default` schema, and a managed
# MAGIC Volume named `landing`. Project tables use the
# MAGIC `pipeline_learning_` prefix to avoid name collisions in `default`.
# MAGIC
# MAGIC If Unity Catalog is unavailable, set `USE_UNITY_CATALOG = False`,
# MAGIC keep the legacy `hive_metastore.default` table namespace, upload the
# MAGIC files to a legacy-accessible location such as DBFS, and replace the
# MAGIC two `/Volumes/...` paths with those file paths. The transformations
# MAGIC and Delta table writes below remain the same.

# COMMAND ----------

import re
from decimal import Decimal

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

spark = SparkSession.getActiveSession() or SparkSession.builder.getOrCreate()

USE_UNITY_CATALOG = True

CATALOG = "workspace" if USE_UNITY_CATALOG else "hive_metastore"
SCHEMA = "default"
VOLUME = "landing"

# Edit these paths if the files were uploaded somewhere else.
# Workspace example:
# /Workspace/Users/<your-email>/databricks-data-pipeline-learning/data/raw/orders.csv
ORDERS_PATH = f"/Volumes/{CATALOG}/{SCHEMA}/{VOLUME}/orders.csv"
CUSTOMERS_PATH = f"/Volumes/{CATALOG}/{SCHEMA}/{VOLUME}/customers.json"

for identifier in (CATALOG, SCHEMA, VOLUME):
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", identifier):
        raise ValueError(f"Unsafe Databricks identifier: {identifier!r}")


def table_name(name: str) -> str:
    """Return a safely quoted three-part table name."""
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", name):
        raise ValueError(f"Unsafe table name: {name!r}")
    return f"`{CATALOG}`.`{SCHEMA}`.`{name}`"


BRONZE_ORDERS = table_name("pipeline_learning_bronze_orders")
BRONZE_CUSTOMERS = table_name("pipeline_learning_bronze_customers")
SILVER_ORDERS = table_name("pipeline_learning_silver_orders")
SILVER_CUSTOMERS = table_name("pipeline_learning_silver_customers")
SILVER_REJECTED_ORDERS = table_name("pipeline_learning_silver_rejected_orders")
GOLD_DAILY_SALES = table_name("pipeline_learning_gold_daily_sales")
GOLD_CUSTOMER_SALES = table_name("pipeline_learning_gold_customer_sales")
GOLD_PRODUCT_SALES = table_name("pipeline_learning_gold_product_sales")

print(f"Orders source:    {ORDERS_PATH}")
print(f"Customers source: {CUSTOMERS_PATH}")
print(f"Table namespace:  {CATALOG}.{SCHEMA}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Confirm the schema and create the landing Volume
# MAGIC
# MAGIC This cell is idempotent. If your workspace does not allow Volume
# MAGIC creation from a notebook, create it in Catalog Explorer and update
# MAGIC the configuration above to match.

# COMMAND ----------

spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{CATALOG}`.`{SCHEMA}`")

if USE_UNITY_CATALOG:
    spark.sql(
        f"CREATE VOLUME IF NOT EXISTS `{CATALOG}`.`{SCHEMA}`.`{VOLUME}`"
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Bronze: ingest source data without cleaning it
# MAGIC
# MAGIC Every source field is read as a string so invalid values such as
# MAGIC `not-a-price` survive ingestion and can be quarantined in Silver.
# MAGIC Ingestion metadata is added, but source values are not transformed.

# COMMAND ----------

orders_schema = StructType(
    [
        StructField("order_id", StringType(), True),
        StructField("customer_id", StringType(), True),
        StructField("product", StringType(), True),
        StructField("quantity", StringType(), True),
        StructField("unit_price", StringType(), True),
        StructField("order_date", StringType(), True),
        StructField("status", StringType(), True),
    ]
)

customers_schema = StructType(
    [
        StructField("customer_id", StringType(), True),
        StructField("customer_name", StringType(), True),
        StructField("city", StringType(), True),
    ]
)

bronze_orders_df = (
    spark.read.option("header", True)
    .schema(orders_schema)
    .csv(ORDERS_PATH)
    .withColumn("_ingested_at", F.current_timestamp())
    .withColumn("_source_file", F.lit(ORDERS_PATH))
)

bronze_customers_df = (
    spark.read.option("multiLine", True)
    .schema(customers_schema)
    .json(CUSTOMERS_PATH)
    .withColumn("_ingested_at", F.current_timestamp())
    .withColumn("_source_file", F.lit(CUSTOMERS_PATH))
)

(
    bronze_orders_df.write.format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(BRONZE_ORDERS)
)
(
    bronze_customers_df.write.format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(BRONZE_CUSTOMERS)
)

raw_orders_count = spark.table(BRONZE_ORDERS).count()
raw_customers_count = spark.table(BRONZE_CUSTOMERS).count()
print(f"Bronze orders: {raw_orders_count}")
print(f"Bronze customers: {raw_customers_count}")
display(spark.table(BRONZE_ORDERS).orderBy("order_id", "customer_id"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Silver: validate, type, deduplicate, and quarantine
# MAGIC
# MAGIC The rules intentionally match the local Python pipeline and are
# MAGIC evaluated in the same order:
# MAGIC
# MAGIC 1. Invalid number or date
# MAGIC 2. Missing `customer_id`
# MAGIC 3. Unknown `customer_id`
# MAGIC 4. Non-positive quantity
# MAGIC 5. Negative unit price
# MAGIC 6. Unsupported status
# MAGIC
# MAGIC Only valid rows participate in deduplication by `order_id`.

# COMMAND ----------

silver_customers_df = (
    spark.table(BRONZE_CUSTOMERS)
    .select(
        F.trim("customer_id").alias("customer_id"),
        F.trim("customer_name").alias("customer_name"),
        F.trim("city").alias("city"),
    )
    .dropDuplicates(["customer_id"])
)

known_customers_df = silver_customers_df.select(
    F.col("customer_id").alias("known_customer_id")
)

orders_with_rules_df = (
    spark.table(BRONZE_ORDERS)
    .select(
        F.trim("order_id").alias("order_id"),
        F.trim("customer_id").alias("customer_id"),
        F.trim("product").alias("product"),
        F.trim("quantity").alias("quantity"),
        F.trim("unit_price").alias("unit_price"),
        F.trim("order_date").alias("order_date"),
        F.trim("status").alias("status"),
    )
    .withColumn(
        "parsed_order_id",
        F.expr("try_cast(order_id AS BIGINT)"),
    )
    .withColumn(
        "parsed_quantity",
        F.expr("try_cast(quantity AS INT)"),
    )
    .withColumn(
        "parsed_unit_price",
        F.expr("try_cast(unit_price AS DECIMAL(12, 2))"),
    )
    .withColumn(
        "parsed_order_date",
        F.expr("try_cast(order_date AS DATE)"),
    )
    .join(
        known_customers_df,
        F.col("customer_id") == F.col("known_customer_id"),
        "left",
    )
    .withColumn(
        "rejection_reason",
        F.when(
            F.col("parsed_order_id").isNull()
            | F.col("parsed_quantity").isNull()
            | F.col("parsed_unit_price").isNull()
            | F.col("parsed_order_date").isNull(),
            F.lit("invalid number or date"),
        )
        .when(
            F.col("customer_id").isNull() | (F.col("customer_id") == ""),
            F.lit("missing customer_id"),
        )
        .when(
            F.col("known_customer_id").isNull(),
            F.lit("unknown customer_id"),
        )
        .when(
            F.col("parsed_quantity") <= 0,
            F.lit("quantity must be positive"),
        )
        .when(
            F.col("parsed_unit_price") < 0,
            F.lit("unit_price must not be negative"),
        )
        .when(
            ~F.col("status").isin("completed", "cancelled"),
            F.lit("unsupported status"),
        )
        .otherwise(F.lit(None).cast("string")),
    )
)

rejected_orders_df = orders_with_rules_df.where(
    F.col("rejection_reason").isNotNull()
).select(
    "order_id",
    "customer_id",
    "product",
    "quantity",
    "unit_price",
    "order_date",
    "status",
    "rejection_reason",
)

valid_orders_df = orders_with_rules_df.where(
    F.col("rejection_reason").isNull()
).select(
    F.col("parsed_order_id").alias("order_id"),
    "customer_id",
    "product",
    F.col("parsed_quantity").alias("quantity"),
    F.round(F.col("parsed_unit_price"), 2).alias("unit_price"),
    F.round(
        F.col("parsed_quantity") * F.col("parsed_unit_price"),
        2,
    ).alias("total_amount"),
    F.col("parsed_order_date").alias("order_date"),
    "status",
)

valid_orders_count = valid_orders_df.count()

dedupe_window = Window.partitionBy("order_id").orderBy(
    "order_date",
    "customer_id",
    "product",
    "quantity",
    "unit_price",
    "status",
)

silver_orders_df = (
    valid_orders_df.withColumn(
        "_duplicate_rank",
        F.row_number().over(dedupe_window),
    )
    .where(F.col("_duplicate_rank") == 1)
    .drop("_duplicate_rank")
)

silver_orders_count = silver_orders_df.count()
rejected_orders_count = rejected_orders_df.count()
duplicate_orders_removed = valid_orders_count - silver_orders_count

(
    silver_customers_df.write.format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(SILVER_CUSTOMERS)
)
(
    silver_orders_df.write.format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(SILVER_ORDERS)
)
(
    rejected_orders_df.write.format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(SILVER_REJECTED_ORDERS)
)

print(f"Silver orders: {silver_orders_count}")
print(f"Rejected orders: {rejected_orders_count}")
print(f"Duplicate orders removed: {duplicate_orders_removed}")
display(spark.table(SILVER_ORDERS).orderBy("order_id"))
display(spark.table(SILVER_REJECTED_ORDERS).orderBy("order_id"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Gold: build analytics tables with Spark SQL
# MAGIC
# MAGIC Cancelled orders remain in Silver but are excluded from every Gold
# MAGIC revenue calculation, matching the local SQLite transformations.

# COMMAND ----------

spark.sql(
    f"""
    CREATE OR REPLACE TABLE {GOLD_DAILY_SALES}
    USING DELTA
    AS
    SELECT
        order_date,
        COUNT(*) AS completed_orders,
        SUM(quantity) AS units_sold,
        ROUND(SUM(total_amount), 2) AS revenue_egp
    FROM {SILVER_ORDERS}
    WHERE status = 'completed'
    GROUP BY order_date
    """
)

spark.sql(
    f"""
    CREATE OR REPLACE TABLE {GOLD_CUSTOMER_SALES}
    USING DELTA
    AS
    SELECT
        o.customer_id,
        c.customer_name,
        c.city,
        COUNT(*) AS completed_orders,
        ROUND(SUM(o.total_amount), 2) AS revenue_egp
    FROM {SILVER_ORDERS} AS o
    JOIN {SILVER_CUSTOMERS} AS c
      ON c.customer_id = o.customer_id
    WHERE o.status = 'completed'
    GROUP BY o.customer_id, c.customer_name, c.city
    """
)

spark.sql(
    f"""
    CREATE OR REPLACE TABLE {GOLD_PRODUCT_SALES}
    USING DELTA
    AS
    SELECT
        product,
        COUNT(*) AS completed_orders,
        SUM(quantity) AS units_sold,
        ROUND(SUM(total_amount), 2) AS revenue_egp
    FROM {SILVER_ORDERS}
    WHERE status = 'completed'
    GROUP BY product
    """
)

display(spark.table(GOLD_DAILY_SALES).orderBy("order_date"))
display(
    spark.table(GOLD_CUSTOMER_SALES).orderBy(
        F.desc("revenue_egp"),
        "customer_id",
    )
)
display(
    spark.table(GOLD_PRODUCT_SALES).orderBy(
        F.desc("revenue_egp"),
        "product",
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Verify the Databricks results against the local baseline
# MAGIC
# MAGIC These assertions fail the notebook run if ingestion, validation,
# MAGIC deduplication, or Gold revenue differs from the verified local
# MAGIC pipeline.

# COMMAND ----------

total_revenue = (
    spark.table(GOLD_DAILY_SALES)
    .agg(F.round(F.sum("revenue_egp"), 2).alias("total_revenue_egp"))
    .first()["total_revenue_egp"]
)

assert raw_orders_count == 12, f"Expected 12 raw orders, got {raw_orders_count}"
assert silver_orders_count == 7, (
    f"Expected 7 Silver orders, got {silver_orders_count}"
)
assert rejected_orders_count == 4, (
    f"Expected 4 rejected orders, got {rejected_orders_count}"
)
assert duplicate_orders_removed == 1, (
    "Expected 1 duplicate removed, "
    f"got {duplicate_orders_removed}"
)
assert Decimal(str(total_revenue)) == Decimal("10060.50"), (
    f"Expected revenue EGP 10060.50, got {total_revenue}"
)

summary_df = spark.createDataFrame(
    [
        ("raw_orders", str(raw_orders_count)),
        ("silver_orders", str(silver_orders_count)),
        ("rejected_orders", str(rejected_orders_count)),
        ("duplicate_orders_removed", str(duplicate_orders_removed)),
        ("completed_order_revenue_egp", f"{Decimal(str(total_revenue)):.2f}"),
    ],
    ["metric", "value"],
)

display(summary_df)
print("All Databricks pipeline assertions passed.")
