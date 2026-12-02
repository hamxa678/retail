# Databricks notebook source
# MAGIC %md
# MAGIC # 00 · Setup
# MAGIC Creates schemas, volumes and the Silver / ops tables. Idempotent: safe to run on every job run.
# MAGIC
# MAGIC Silver tables use **liquid clustering** (`CLUSTER BY`) instead of the partition + `ZORDER` combo,
# MAGIC which is Databricks' current recommendation for new Delta tables.

# COMMAND ----------

import os
import sys

sys.path.append(os.path.abspath("../src"))

dbutils.widgets.text("catalog", "workspace")  # noqa: F821
from retail.config import Names  # noqa: E402
from retail.generator import STORES  # noqa: E402

names = Names(dbutils.widgets.get("catalog"))  # noqa: F821

# COMMAND ----------

for schema in ("retail_bronze", "retail_silver", "retail_gold", "retail_ops"):
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {names.catalog}.{schema}")  # noqa: F821

spark.sql(f"CREATE VOLUME IF NOT EXISTS {names.ops}.landing COMMENT 'Simulated Fivetran/ADF landing zone'")  # noqa: F821
spark.sql(f"CREATE VOLUME IF NOT EXISTS {names.ops}.checkpoints COMMENT 'Auto Loader schemas + stream checkpoints'")  # noqa: F821

# COMMAND ----------

# MAGIC %md ## Ops tables: schema registry, drift log, quarantine

# COMMAND ----------

ddl = [
    f"""CREATE TABLE IF NOT EXISTS {names.ops}.schema_registry (
        source STRING, schema_hash STRING, schema_json STRING, captured_at TIMESTAMP)
        COMMENT 'One row per distinct Bronze schema version per source'""",
    f"""CREATE TABLE IF NOT EXISTS {names.ops}.schema_drift_log (
        source STRING, detected_at TIMESTAMP, severity STRING,
        added ARRAY<STRING>, removed ARRAY<STRING>, type_changed STRING,
        renamed STRING, unmapped ARRAY<STRING>, missing_required ARRAY<STRING>,
        rescued_rows BIGINT)
        COMMENT 'Drift events and contract findings, written by 03_drift_check'""",
    f"""CREATE TABLE IF NOT EXISTS {names.ops}.quarantine (
        source STRING, reason STRING, record STRING, quarantined_at TIMESTAMP)
        COMMENT 'Rows rejected by Silver data-quality rules'""",
]

# COMMAND ----------

# MAGIC %md ## Silver tables (explicit schemas; MERGE targets)

# COMMAND ----------

ddl += [
    f"""CREATE TABLE IF NOT EXISTS {names.silver}.orders (
        order_id STRING NOT NULL, source_order_id STRING, channel STRING,
        order_ts TIMESTAMP, order_date DATE, status STRING, status_normalized STRING,
        customer_email STRING, store_id STRING, account_no STRING, currency STRING,
        order_amount DECIMAL(12,2), item_count INT,
        updated_at TIMESTAMP, _loaded_at TIMESTAMP)
        CLUSTER BY (order_date, channel)""",
    f"""CREATE TABLE IF NOT EXISTS {names.silver}.order_lines (
        order_id STRING NOT NULL, line_no INT NOT NULL, channel STRING, order_date DATE,
        sku STRING, qty INT, unit_price DECIMAL(12,2), discount_amount DECIMAL(12,2),
        line_amount DECIMAL(12,2), updated_at TIMESTAMP, _loaded_at TIMESTAMP)
        CLUSTER BY (order_date)""",
    f"""CREATE TABLE IF NOT EXISTS {names.silver}.customers (
        crm_id STRING NOT NULL, email STRING, first_name STRING, last_name STRING,
        region STRING, phone STRING, updated_at TIMESTAMP, _loaded_at TIMESTAMP)""",
    f"""CREATE TABLE IF NOT EXISTS {names.silver}.products (
        sku STRING NOT NULL, product_name STRING, category STRING,
        list_price DECIMAL(12,2), _loaded_at TIMESTAMP)""",
]

for stmt in ddl:
    spark.sql(stmt)  # noqa: F821

# Stores are reference data owned by the business, not a source feed.
spark.createDataFrame(STORES, "store_id STRING, city STRING, region STRING").write.mode("overwrite").saveAsTable(  # noqa: F821
    f"{names.silver}.stores"
)

print("Setup complete:", names)
