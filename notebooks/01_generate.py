# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Generate source data
# MAGIC Stands in for Fivetran (Shopify, Salesforce) and ADF (POS, ERP): writes the next simulated day of
# MAGIC files into the landing volume. Every run adds one batch; drift kicks in at batches 3–5
# MAGIC (see `src/retail/generator.py`).

# COMMAND ----------

import os
import sys

sys.path.append(os.path.abspath("../src"))

dbutils.widgets.text("catalog", "workspace")  # noqa: F821
dbutils.widgets.text("batches", "1")  # noqa: F821

from retail.config import Names  # noqa: E402
from retail.generator import next_batch_no, write_batch  # noqa: E402

names = Names(dbutils.widgets.get("catalog"))  # noqa: F821
n_batches = int(dbutils.widgets.get("batches"))  # noqa: F821

# COMMAND ----------

for _ in range(n_batches):
    batch = next_batch_no(names.landing_path)
    written = write_batch(names.landing_path, batch)
    print(f"batch {batch}:")
    for source, path in written.items():
        print(f"  {source:16s} -> {path}")
