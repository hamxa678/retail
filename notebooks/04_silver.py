# Databricks notebook source
# MAGIC %md
# MAGIC # 04 · Silver: conform, validate, dedupe, MERGE
# MAGIC
# MAGIC Each Bronze table is read **incrementally** (Delta streaming source + checkpoint, `availableNow`), and every
# MAGIC micro-batch goes through the same steps:
# MAGIC
# MAGIC 1. **Contract projection**: raw columns → canonical typed columns (`retail.contracts`). Renamed columns are
# MAGIC    `coalesce`d; a missing required column raises instead of becoming NULL.
# MAGIC 2. **Quality rules**: bad rows go to `retail_ops.quarantine` with a reason, not into Silver.
# MAGIC 3. **Dedupe**: keep the latest version per business key (`updated_at`, then ingestion time). This step is what
# MAGIC    makes `MERGE` safe. Without it, two source rows matching one target row make `MERGE` fail.
# MAGIC 4. **MERGE**: upsert, only overwriting when the incoming version is not older (`s.updated_at >= t.updated_at`),
# MAGIC    so replays and out-of-order files can't roll data back.
# MAGIC
# MAGIC All three channels end up in one `orders` + `order_lines` model with a `channel` column.

# COMMAND ----------

import os
import sys

sys.path.append(os.path.abspath("../src"))

dbutils.widgets.text("catalog", "workspace")  # noqa: F821

from delta.tables import DeltaTable  # noqa: E402
from pyspark.sql import DataFrame, Window  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from retail.config import Names  # noqa: E402
from retail.contracts import CONTRACTS, flatten_schema_json, resolve, select_expressions  # noqa: E402
from retail.streaming import run_with_schema_retry  # noqa: E402

names = Names(dbutils.widgets.get("catalog"))  # noqa: F821
DEC = "decimal(12,2)"

# foreachBatch functions are pickled and run in a separate Python process that may not have `../src`
# on its path. Pickling our package *by value* ships the code with the function.
import retail  # noqa: E402
from pyspark import cloudpickle  # noqa: E402

cloudpickle.register_pickle_by_value(retail)

ORDER_COLS = [
    "order_id", "source_order_id", "channel", "order_ts", "order_date", "status", "status_normalized",
    "customer_email", "store_id", "account_no", "currency", "order_amount", "item_count", "updated_at",
]
LINE_COLS = [
    "order_id", "line_no", "channel", "order_date", "sku", "qty", "unit_price", "discount_amount",
    "line_amount", "updated_at",
]

# COMMAND ----------

# MAGIC %md ## Shared helpers

# COMMAND ----------


def conform(raw: DataFrame, source: str) -> DataFrame:
    contract = CONTRACTS[source]
    res = resolve(contract, set(flatten_schema_json(raw.schema.jsonValue())))
    if res.renamed or res.unmapped:
        print("  contract note:", res.summary())
    return raw.selectExpr(*select_expressions(contract, res), "_ingested_at")


def latest_per_key(df: DataFrame, keys: list[str], version: str) -> DataFrame:
    w = Window.partitionBy(*keys).orderBy(F.col(version).desc_nulls_last(), F.col("_ingested_at").desc())
    return df.withColumn("_rn", F.row_number().over(w)).where("_rn = 1").drop("_rn")


def quarantine(bad: DataFrame, source: str) -> None:
    if bad.isEmpty():
        return
    cols = [c for c in bad.columns if c != "_reason"]
    (
        bad.select(
            F.lit(source).alias("source"),
            F.col("_reason").alias("reason"),
            F.to_json(F.struct(*cols)).alias("record"),
            F.current_timestamp().alias("quarantined_at"),
        )
        .write.mode("append")
        .saveAsTable(f"{names.ops}.quarantine")
    )


def upsert(df: DataFrame, table: str, keys: list[str], cols: list[str], version: str | None = "updated_at") -> None:
    src = df.select(*cols).withColumn("_loaded_at", F.current_timestamp())
    cond = " AND ".join(f"t.{k} = s.{k}" for k in keys)
    merge = DeltaTable.forName(df.sparkSession, f"{names.silver}.{table}").alias("t").merge(src.alias("s"), cond)
    merge = merge.whenMatchedUpdateAll(condition=f"s.{version} >= t.{version}") if version else merge.whenMatchedUpdateAll()
    merge.whenNotMatchedInsertAll().execute()


def with_reason(df: DataFrame, rules: list[tuple[str, str]]) -> DataFrame:
    """rules: [(sql_condition_that_means_bad, reason)] → adds _reason (NULL when the row is good)."""
    expr = F.lit(None).cast("string")
    for cond, reason in reversed(rules):
        expr = F.when(F.expr(cond), F.lit(reason)).otherwise(expr)
    return df.withColumn("_reason", expr)


# COMMAND ----------

# MAGIC %md ## Per-source micro-batch handlers

# COMMAND ----------


def shopify_batch(raw: DataFrame, _batch_id: int) -> None:
    c = with_reason(
        conform(raw, "shopify_orders"),
        [("order_total IS NULL OR order_total < 0", "invalid order_total"), ("created_at IS NULL", "missing created_at")],
    )
    quarantine(c.where("_reason IS NOT NULL"), "shopify_orders")
    c = latest_per_key(c.where("_reason IS NULL"), ["order_id"], "updated_at")

    orders = c.select(
        F.concat(F.lit("SHOP-"), "order_id").alias("order_id"),
        F.col("order_id").alias("source_order_id"),
        F.lit("online").alias("channel"),
        F.col("created_at").alias("order_ts"),
        F.to_date("created_at").alias("order_date"),
        "status",
        F.when(F.col("status") == "refunded", "refunded").otherwise("completed").alias("status_normalized"),
        F.lower(F.trim("customer_email")).alias("customer_email"),
        F.lit(None).cast("string").alias("store_id"),
        F.lit(None).cast("string").alias("account_no"),
        "currency",
        F.col("order_total").alias("order_amount"),
        F.aggregate("line_items", F.lit(0), lambda acc, x: acc + x["quantity"].cast("int")).alias("item_count"),
        "updated_at",
    )
    lines = (
        c.select("order_id", "created_at", "updated_at", F.posexplode("line_items").alias("pos", "item"))
        .select(
            F.concat(F.lit("SHOP-"), "order_id").alias("order_id"),
            (F.col("pos") + 1).alias("line_no"),
            F.lit("online").alias("channel"),
            F.to_date("created_at").alias("order_date"),
            F.col("item.sku").alias("sku"),
            F.col("item.quantity").cast("int").alias("qty"),
            F.col("item.price").cast(DEC).alias("unit_price"),
            F.lit(0).cast(DEC).alias("discount_amount"),
            "updated_at",
        )
        .withColumn("line_amount", (F.col("qty") * F.col("unit_price")).cast(DEC))
    )
    upsert(orders, "orders", ["order_id"], ORDER_COLS)
    upsert(lines, "order_lines", ["order_id", "line_no"], LINE_COLS)


def pos_batch(raw: DataFrame, _batch_id: int) -> None:
    c = with_reason(
        conform(raw, "pos_sales"),
        [
            ("sku IS NULL", "missing sku"),
            ("qty IS NULL OR qty <= 0", "non-positive qty"),
            ("unit_price IS NULL OR unit_price < 0", "invalid unit_price"),
        ],
    )
    quarantine(c.where("_reason IS NOT NULL"), "pos_sales")
    c = latest_per_key(c.where("_reason IS NULL"), ["transaction_id", "line_no"], "ts")

    lines = c.select(
        F.concat(F.lit("POS-"), "transaction_id").alias("order_id"),
        "line_no",
        F.lit("store").alias("channel"),
        F.to_date("ts").alias("order_date"),
        "sku",
        "qty",
        "unit_price",
        F.coalesce("discount_amount", F.lit(0).cast(DEC)).alias("discount_amount"),
        F.col("ts").alias("updated_at"),
        "transaction_id",
        "store_id",
        "loyalty_email",
    ).withColumn("line_amount", (F.col("qty") * F.col("unit_price") - F.col("discount_amount")).cast(DEC))

    orders = lines.groupBy("order_id", "transaction_id").agg(
        F.min("updated_at").alias("order_ts"),
        F.first("store_id").alias("store_id"),
        F.max(F.nullif(F.lower(F.trim("loyalty_email")), F.lit(""))).alias("customer_email"),
        F.sum("line_amount").cast(DEC).alias("order_amount"),
        F.sum("qty").cast("int").alias("item_count"),
        F.max("updated_at").alias("updated_at"),
    ).select(
        "order_id",
        F.col("transaction_id").alias("source_order_id"),
        F.lit("store").alias("channel"),
        "order_ts",
        F.to_date("order_ts").alias("order_date"),
        F.lit("completed").alias("status"),
        F.lit("completed").alias("status_normalized"),
        "customer_email",
        "store_id",
        F.lit(None).cast("string").alias("account_no"),
        F.lit("EUR").alias("currency"),
        "order_amount",
        "item_count",
        "updated_at",
    )
    upsert(orders, "orders", ["order_id"], ORDER_COLS)
    upsert(lines, "order_lines", ["order_id", "line_no"], LINE_COLS)


def erp_batch(raw: DataFrame, _batch_id: int) -> None:
    c = with_reason(
        conform(raw, "erp_orders"),
        [("qty IS NULL OR qty <= 0", "non-positive qty"), ("unit_price IS NULL", "missing unit_price")],
    )
    quarantine(c.where("_reason IS NOT NULL"), "erp_orders")
    c = latest_per_key(c.where("_reason IS NULL"), ["order_no", "line_no"], "updated_at")

    lines = c.select(
        F.concat(F.lit("ERP-"), "order_no").alias("order_id"),
        "line_no",
        F.lit("wholesale").alias("channel"),
        "order_date",
        "sku",
        "qty",
        "unit_price",
        F.lit(0).cast(DEC).alias("discount_amount"),
        "updated_at",
        "order_no",
        "account_no",
        "status",
    ).withColumn("line_amount", (F.col("qty") * F.col("unit_price")).cast(DEC))

    orders = lines.groupBy("order_id", "order_no").agg(
        F.first("account_no").alias("account_no"),
        F.first("order_date").alias("order_date"),
        F.max_by("status", "updated_at").alias("status"),
        F.sum("line_amount").cast(DEC).alias("order_amount"),
        F.sum("qty").cast("int").alias("item_count"),
        F.max("updated_at").alias("updated_at"),
    ).select(
        "order_id",
        F.col("order_no").alias("source_order_id"),
        F.lit("wholesale").alias("channel"),
        F.col("order_date").cast("timestamp").alias("order_ts"),
        "order_date",
        "status",
        F.when(F.col("status") == "Open", "open").otherwise("completed").alias("status_normalized"),
        F.lit(None).cast("string").alias("customer_email"),
        F.lit(None).cast("string").alias("store_id"),
        "account_no",
        F.lit("EUR").alias("currency"),
        "order_amount",
        "item_count",
        "updated_at",
    )
    upsert(orders, "orders", ["order_id"], ORDER_COLS)
    upsert(lines, "order_lines", ["order_id", "line_no"], LINE_COLS)


def crm_batch(raw: DataFrame, _batch_id: int) -> None:
    c = with_reason(conform(raw, "crm_customers"), [("email IS NULL", "missing email")])
    quarantine(c.where("_reason IS NOT NULL"), "crm_customers")
    c = latest_per_key(c.where("_reason IS NULL"), ["crm_id"], "updated_at").withColumn(
        "email", F.lower(F.trim("email"))
    )
    upsert(c, "customers", ["crm_id"], ["crm_id", "email", "first_name", "last_name", "region", "phone", "updated_at"])


def products_batch(raw: DataFrame, _batch_id: int) -> None:
    c = latest_per_key(conform(raw, "erp_products"), ["sku"], "_ingested_at")
    upsert(c, "products", ["sku"], ["sku", "product_name", "category", "list_price"], version=None)


HANDLERS = {
    "erp_products": products_batch,
    "crm_customers": crm_batch,
    "shopify_orders": shopify_batch,
    "pos_sales": pos_batch,
    "erp_orders": erp_batch,
}

# COMMAND ----------

# MAGIC %md ## Run

# COMMAND ----------


def run_stream(source: str) -> None:
    (
        spark.readStream.table(names.bronze_table(source))  # noqa: F821
        .writeStream.foreachBatch(HANDLERS[source])
        .option("checkpointLocation", names.checkpoint("silver", source))
        .trigger(availableNow=True)
        .start()
        .awaitTermination()
    )


for source in HANDLERS:
    if not spark.catalog.tableExists(names.bronze_table(source)):  # noqa: F821
        print(f"{source}: no bronze table yet, skipping")
        continue
    print(f"{source}:")
    run_with_schema_retry(lambda s=source: run_stream(s))

for t in ("orders", "order_lines", "customers", "products"):
    print(f"silver.{t}: {spark.table(f'{names.silver}.{t}').count()} rows")  # noqa: F821
print(f"quarantine: {spark.table(f'{names.ops}.quarantine').count()} rows")  # noqa: F821
