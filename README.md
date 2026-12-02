# Retail Lakehouse on Databricks

A multi-channel retail data platform built on **Databricks Free Edition**: store (POS), eCommerce (Shopify),
CRM (Salesforce) and wholesale ERP (Dynamics) data unified into a medallion lakehouse, with
**contract-based schema-drift handling**, **incremental MERGE**, **data quality quarantine** and a
**tested dbt Gold layer**, orchestrated as a single Databricks job and deployed as a Databricks Asset Bundle.

The source systems are simulated by a generator that produces a new "day" of data per run and deliberately
injects the problems real pipelines meet: renamed and added columns, re-sent change records, duplicates and bad rows.

## Architecture

```mermaid
flowchart LR
    subgraph Sources["Simulated sources (01_generate)"]
        S1[Shopify orders<br/>nested JSON]
        S2[POS sales<br/>CSV]
        S3[Salesforce CRM<br/>JSON]
        S4[Dynamics ERP<br/>CSV]
    end
    L[(Landing volume<br/>/Volumes/.../landing)]
    B[(Bronze<br/>raw strings + _rescued_data)]
    G{Drift gate<br/>03_drift_check}
    SV[(Silver<br/>orders · order_lines<br/>customers · products · stores)]
    Q[(ops.quarantine)]
    R[(ops.schema_registry<br/>ops.schema_drift_log)]
    D[(Gold via dbt<br/>fct_daily_sales · dim_customers<br/>fct_product_performance)]
    BI[AI/BI dashboard]

    Sources --> L -->|Auto Loader<br/>addNewColumns| B --> G
    G -->|contract OK| SV
    G -.-> R
    SV -.bad rows.-> Q
    SV -->|dbt build + tests| D --> BI
```

| Layer | Tech | What it does |
|---|---|---|
| Ingestion | Python generator → UC volume (stands in for Fivetran / ADF) | Lands one simulated day per run |
| Bronze | Auto Loader, `availableNow` | Incremental file ingestion, all values kept as strings, new columns added automatically |
| Drift gate | `retail.contracts` + Delta ops tables | Versions schemas, diffs them, checks data contracts, fails on breaking drift |
| Silver | Delta streaming source + `foreachBatch` + `MERGE` | Conform → validate → dedupe → upsert, liquid clustering |
| Gold | dbt (dbt-databricks) on the SQL warehouse | Business marts + generic, relationship and reconciliation tests |
| Orchestration | One Databricks job (Asset Bundle) | setup → generate → bronze → drift gate → silver → dbt |
| CI | GitHub Actions | ruff, pytest, `dbt parse` |

## How it handles the hard parts

**Schema drift.** Each source has a *data contract* (`src/retail/contracts.py`) that maps canonical Silver
columns to the raw names that may carry them:

```python
Field("order_total", ("total_price", "current_total_price"), "decimal(12,2)")
```

After Auto Loader evolves Bronze, the table holds *both* the old and new column (old rows fill one, new rows the
other), so Silver `coalesce`s every alias present. The drift gate logs renames, added/removed/type-changed
columns (nested fields included), unmapped new columns and `_rescued_data` counts. If a **required** column has
no alias present, the job **fails before Silver** rather than writing NULLs into revenue.

**Change records and duplicates.** Every Silver micro-batch keeps only the latest version per business key
before `MERGE`, and the merge only overwrites when `s.updated_at >= t.updated_at`. Without the dedupe step,
`MERGE` errors when two source rows match one target row; without the version condition, a replayed old file
could roll data back.

**Bad data.** Rule-based validation (missing SKU, non-positive quantity, invalid price...) routes rows to
`retail_ops.quarantine` with a reason instead of silently dropping or loading them.

**Correctness of Gold.** Beyond `unique`/`not_null`/`accepted_values`/`relationships`, dbt runs a
**reconciliation test** (order header amount = sum of its lines, to the cent) and a grain-uniqueness test on
the daily fact.

### Drift timeline baked into the generator

| Run (batch) | What changes upstream | What you should see |
|---|---|---|
| 1 | Initial full load | Tables created; quarantine gets the POS bad rows |
| 2 | Shopify & ERP re-send yesterday's orders with new status | Statuses update via MERGE, no duplicate orders |
| 3 | Shopify renames `total_price` → `current_total_price` | Bronze evolves; drift log: `renamed={'order_total': ['current_total_price']}`; revenue unaffected |
| 4 | Shopify adds `source_name`, CRM adds `Phone` | Drift log `added=[...]`; mapped through the contract |
| 5 | POS adds `discount_amount` | Line and order amounts net of discount |

Try breaking it: delete `"total_price"` and `"current_total_price"` from the contract's aliases and rerun;
the drift gate fails the job with a `MISSING REQUIRED` message and Silver is untouched.

## Run it

**Prerequisites:** a [Databricks Free Edition](https://www.databricks.com/learn/free-edition) workspace,
the [Databricks CLI](https://docs.databricks.com/dev-tools/cli/install.html) (v0.250+), Python 3.10+.

```bash
# 1. Authenticate the CLI against your workspace
databricks auth login --host https://<your-workspace>.cloud.databricks.com

# 2. Deploy notebooks, code and the job
databricks bundle validate
databricks bundle deploy

# 3. Run it several times to walk through the drift timeline
for i in 1 2 3 4 5; do databricks bundle run retail_pipeline; done
```

If your SQL warehouse isn't called "Serverless Starter Warehouse", pass its id:
`databricks bundle deploy --var="warehouse_id=<id>"`.

Then explore in the SQL editor:

```sql
select * from workspace.retail_ops.schema_drift_log order by detected_at desc;
select * from workspace.retail_ops.quarantine;
select * from workspace.retail_gold.fct_daily_sales order by order_date desc;
```

and build a dashboard from `dashboards/dashboard_queries.sql`.

**Locally (no Databricks needed):**

```bash
pip install -r requirements-dev.txt
pytest -q                                          # generator, contracts, drift diff, retry logic
PYTHONPATH=src python -m retail.generator ./landing --batches 5   # inspect the raw files
```

## Project layout

```
databricks.yml                  bundle definition (variables, targets)
resources/retail_pipeline.job.yml   the job: 6 tasks, hourly schedule (paused)
src/retail/
  generator.py                  synthetic sources + drift / change records / bad rows
  contracts.py                  data contracts, schema flatten/diff, contract resolution
  streaming.py                  restart-on-schema-change helper
  config.py                     table / volume names
notebooks/
  00_setup.py                   schemas, volumes, Silver + ops DDL (liquid clustering)
  01_generate.py                land next batch
  02_bronze_ingest.py           Auto Loader
  03_drift_check.py             schema registry, drift log, contract gate
  04_silver.py                  conform → quarantine → dedupe → MERGE
dbt/                            Gold marts, sources, tests
dashboards/dashboard_queries.sql
tests/                          pytest for all pure-Python logic
```

## Design decisions and trade-offs

- **Bronze stores strings.** `inferColumnTypes=false` means an upstream type change (e.g. a price sent as a
  number instead of a string) can't fail ingestion; typing is done once, in Silver, against the contract.
- **Contract logic is plain Python.** It's unit-tested without Spark; notebooks are thin wrappers.
- **One orchestrator.** A single job owns ordering and retries end to end; dbt runs as a job task, not on its own schedule.
- **Liquid clustering over partitioning + ZORDER.** Fewer knobs, no small-partition problem at this data size.
- **Free Edition constraints shape the code:** serverless only (so `trigger(availableNow=True)`), restricted
  outbound internet (so data is generated inside the workspace), one small SQL warehouse, max 5 concurrent tasks.

## Known limitations / next steps

- Lines removed from a re-sent order are not deleted from `order_lines` (would need a per-order replace).
- `customers` is SCD type 1; region history is lost. An SCD2 dbt snapshot would add it.
- No PII masking yet: Unity Catalog column masks on `email` / `phone` are the natural next step for GDPR.
- Lakeflow Declarative Pipelines with expectations could replace notebooks 02–04; this version keeps the
  mechanics explicit on purpose.
