# Databricks notebook source
# MAGIC %md
# MAGIC # 02 · Bronze ingest (Auto Loader)
# MAGIC
# MAGIC * Incremental: Auto Loader tracks which files were already loaded, so each run only reads new ones.
# MAGIC * Raw: every column is kept as a **string**, nested JSON keeps its structs/arrays. Typing happens in Silver,
# MAGIC   against a contract, so a type change upstream can't break ingestion.
# MAGIC * Drift-tolerant: `schemaEvolutionMode = addNewColumns` adds new source columns to the table.
# MAGIC   Anything that doesn't fit the schema goes to `_rescued_data` instead of being lost.
# MAGIC * Serverless needs `trigger(availableNow=True)`.

# COMMAND ----------

import os
import sys

sys.path.append(os.path.abspath("../src"))

dbutils.widgets.text("catalog", "workspace")  # noqa: F821

from pyspark.sql import functions as F  # noqa: E402

from retail.config import Names  # noqa: E402
from retail.generator import SOURCE_FORMATS  # noqa: E402
from retail.streaming import run_with_schema_retry  # noqa: E402

names = Names(dbutils.widgets.get("catalog"))  # noqa: F821

# COMMAND ----------


def ingest(source: str) -> None:
    fmt = SOURCE_FORMATS[source]
    reader = (
        spark.readStream.format("cloudFiles")  # noqa: F821
        .option("cloudFiles.format", fmt)
        .option("cloudFiles.schemaLocation", names.checkpoint("bronze_schema", source))
        .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
        .option("cloudFiles.inferColumnTypes", "false")
    )
    if fmt == "csv":
        reader = reader.option("header", "true")

    df = reader.load(f"{names.landing_path}/{source}").withColumns(
        {
            "_source_file": F.col("_metadata.file_path"),
            "_ingested_at": F.current_timestamp(),
        }
    )

    (
        df.writeStream.option("checkpointLocation", names.checkpoint("bronze", source))
        .option("mergeSchema", "true")
        .trigger(availableNow=True)
        .toTable(names.bronze_table(source))
        .awaitTermination()
    )


# COMMAND ----------

for source in SOURCE_FORMATS:
    if not os.path.exists(f"{names.landing_path}/{source}"):
        print(f"{source}: no files landed yet, skipping")
        continue
    attempts = run_with_schema_retry(lambda s=source: ingest(s))
    rows = spark.table(names.bronze_table(source)).count()  # noqa: F821
    print(f"{source}: ok after {attempts} attempt(s), {rows} rows in bronze")
