# Databricks notebook source
# MAGIC %md
# MAGIC # 03 · Schema drift gate
# MAGIC
# MAGIC Runs between Bronze and Silver. For each source it:
# MAGIC 1. Snapshots the Bronze schema into `retail_ops.schema_registry` whenever it changes (versioned history).
# MAGIC 2. Diffs it against the previous version: **added / removed / type-changed** columns, nested fields included.
# MAGIC 3. Checks it against the source's **data contract**: renames resolved via aliases, unmapped new columns,
# MAGIC    missing required columns.
# MAGIC 4. Counts rows in `_rescued_data` (values that didn't fit the schema).
# MAGIC 5. Logs findings to `retail_ops.schema_drift_log`, then **fails the job** if a required column is missing,
# MAGIC    so Silver never runs on data it can't map. (The blog's approach filled missing columns with NULL and kept going.)

# COMMAND ----------

import json
import os
import sys

sys.path.append(os.path.abspath("../src"))

dbutils.widgets.text("catalog", "workspace")  # noqa: F821

from pyspark.sql import functions as F  # noqa: E402

from retail.config import Names  # noqa: E402
from retail.contracts import CONTRACTS, diff_schemas, flatten_schema_json, resolve, schema_hash  # noqa: E402

names = Names(dbutils.widgets.get("catalog"))  # noqa: F821

# COMMAND ----------


def latest_registered(source: str) -> dict[str, str] | None:
    rows = (
        spark.table(f"{names.ops}.schema_registry")  # noqa: F821
        .where(F.col("source") == source)
        .orderBy(F.col("captured_at").desc())
        .limit(1)
        .collect()
    )
    return json.loads(rows[0]["schema_json"]) if rows else None


breaking = []
log_rows = []

for source, contract in CONTRACTS.items():
    table = names.bronze_table(source)
    if not spark.catalog.tableExists(table):  # noqa: F821
        print(f"{source}: no bronze table yet, skipping")
        continue

    bronze = spark.table(table)  # noqa: F821
    current = flatten_schema_json(bronze.schema.jsonValue())
    previous = latest_registered(source)

    if previous is None or schema_hash(previous) != schema_hash(current):
        spark.createDataFrame(  # noqa: F821
            [(source, schema_hash(current), json.dumps(current))], "source STRING, schema_hash STRING, schema_json STRING"
        ).withColumn("captured_at", F.current_timestamp()).write.mode("append").saveAsTable(
            f"{names.ops}.schema_registry"
        )

    diff = diff_schemas(previous or current, current)
    res = resolve(contract, set(current))
    rescued = bronze.where(F.col("_rescued_data").isNotNull()).count() if "_rescued_data" in current else 0

    severity = (
        "breaking"
        if not res.ok
        else "warning"
        if (diff.has_drift or res.unmapped or rescued)
        else "info"
    )
    print(f"{severity.upper():8s} {res.summary()} diff(added={diff.added}, removed={diff.removed}, "
          f"type_changed={diff.type_changed}) rescued_rows={rescued}")

    if severity != "info" or diff.has_drift:
        log_rows.append(
            (
                source,
                severity,
                diff.added,
                diff.removed,
                json.dumps(diff.type_changed),
                json.dumps(res.renamed),
                res.unmapped,
                res.missing_required,
                rescued,
            )
        )
    if not res.ok:
        breaking.append(res.summary())

# COMMAND ----------

if log_rows:
    (
        spark.createDataFrame(  # noqa: F821
            log_rows,
            "source STRING, severity STRING, added ARRAY<STRING>, removed ARRAY<STRING>, type_changed STRING, "
            "renamed STRING, unmapped ARRAY<STRING>, missing_required ARRAY<STRING>, rescued_rows BIGINT",
        )
        .withColumn("detected_at", F.current_timestamp())
        .write.mode("append")
        .option("mergeSchema", "false")
        .saveAsTable(f"{names.ops}.schema_drift_log")
    )

if breaking:
    raise RuntimeError("Breaking schema drift, Silver will not run:\n" + "\n".join(breaking))

print("Drift gate passed.")
