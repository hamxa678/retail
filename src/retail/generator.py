"""Synthetic retail data generator.

Simulates what Fivetran / ADF would land in the lake from four source systems:

    shopify_orders   JSON lines, nested customer + line_items   (eCommerce)
    pos_sales        CSV, one row per scanned item               (physical stores)
    crm_customers    JSON lines, Salesforce-style field names    (CRM)
    erp_orders       CSV, one row per order line                 (B2B wholesale ERP)
    erp_products     CSV, product master                         (ERP)

Realistic mess is injected on purpose so the pipeline has something to handle:

  * schema drift  - Shopify renames ``total_price`` -> ``current_total_price``
                    from batch 3, adds ``source_name`` from batch 4; POS adds a
                    ``discount_amount`` column from batch 5; CRM adds ``Phone``
                    from batch 4.
  * change records - orders from earlier batches are re-sent with a newer
                    ``updated_at`` and a new status (like CDC / API re-syncs).
  * duplicates    - a few records are emitted twice in the same batch.
  * bad rows      - occasional POS rows with a missing SKU or negative quantity.

Pure standard library so it runs anywhere: locally, in CI and in a Databricks
notebook (which writes into a Unity Catalog volume).
"""

from __future__ import annotations

import csv
import json
import random
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path

SOURCES = ("shopify_orders", "pos_sales", "crm_customers", "erp_orders", "erp_products")

# Formats as Auto Loader will read them.
SOURCE_FORMATS = {
    "shopify_orders": "json",
    "pos_sales": "csv",
    "crm_customers": "json",
    "erp_orders": "csv",
    "erp_products": "csv",
}

STORES = [
    # store_id, city, region
    ("ST-01", "Milan", "North"),
    ("ST-02", "Turin", "North"),
    ("ST-03", "Rome", "Centre"),
    ("ST-04", "Florence", "Centre"),
    ("ST-05", "Naples", "South"),
    ("ST-06", "Bari", "South"),
]
REGIONS = sorted({s[2] for s in STORES})

CATEGORIES = {
    "Outerwear": (79, 249),
    "Knitwear": (39, 129),
    "Denim": (49, 119),
    "Footwear": (59, 189),
    "Accessories": (9, 59),
}

B2B_ACCOUNTS = ["ACC-100", "ACC-101", "ACC-102", "ACC-103"]

FIRST_NAMES = ["Giulia", "Marco", "Sofia", "Luca", "Aisha", "Hamid", "Elena", "Paolo", "Sara", "Omar"]
LAST_NAMES = ["Rossi", "Bianchi", "Ferrari", "Esposito", "Romano", "Khan", "Conti", "Greco"]

BASE_DATE = datetime(2026, 1, 1, tzinfo=timezone.utc)

# Batch numbers at which drift is introduced (documented in README).
DRIFT = {
    "shopify_total_renamed": 3,
    "shopify_source_name_added": 4,
    "crm_phone_added": 4,
    "pos_discount_added": 5,
}


@dataclass(frozen=True)
class Product:
    sku: str
    name: str
    category: str
    list_price: float


def build_products(seed: int = 7) -> list[Product]:
    rnd = random.Random(seed)
    products = []
    n = 1
    for category, (lo, hi) in CATEGORIES.items():
        for i in range(6):
            products.append(
                Product(
                    sku=f"SKU-{n:04d}",
                    name=f"{category} item {i + 1}",
                    category=category,
                    list_price=round(rnd.uniform(lo, hi), 2),
                )
            )
            n += 1
    return products


PRODUCTS = build_products()


def build_customers(n: int = 300, seed: int = 11) -> list[dict]:
    rnd = random.Random(seed)
    customers = []
    for i in range(n):
        first = rnd.choice(FIRST_NAMES)
        last = rnd.choice(LAST_NAMES)
        customers.append(
            {
                "crm_id": f"003{i:012d}",
                "first_name": first,
                "last_name": last,
                # Mixed case on purpose: matching must normalise emails.
                "email": f"{first}.{last}{i}@example.com" if i % 5 else f"{first.upper()}.{last}{i}@Example.com",
                "region": rnd.choice(REGIONS),
            }
        )
    return customers


CUSTOMERS = build_customers()


def _iso(ts: datetime) -> str:
    return ts.strftime("%Y-%m-%dT%H:%M:%SZ")


def batch_time(batch_no: int) -> datetime:
    """Each batch represents one simulated day."""
    return BASE_DATE + timedelta(days=batch_no - 1)


# --------------------------------------------------------------------------- #
# Per-source record builders
# --------------------------------------------------------------------------- #


def _shopify_order(order_id: int, batch_no: int, status: str, updated: datetime) -> dict:
    # Order content must be stable across re-sends, so derive it from order_id.
    orng = random.Random(order_id)
    cust = orng.choice(CUSTOMERS)
    created = batch_time(_shopify_batch_of(order_id)) + timedelta(minutes=orng.randint(0, 1439))
    items = []
    for _ in range(orng.randint(1, 4)):
        p = orng.choice(PRODUCTS)
        items.append({"sku": p.sku, "quantity": str(orng.randint(1, 3)), "price": f"{p.list_price:.2f}"})
    total = sum(float(i["price"]) * int(i["quantity"]) for i in items)

    rec = {
        "id": str(order_id),
        "created_at": _iso(created),
        "updated_at": _iso(updated),
        "financial_status": status,
        "currency": "EUR",
        "customer": {
            "id": f"C{order_id % 9973}",
            "email": cust["email"],
            "first_name": cust["first_name"],
            "last_name": cust["last_name"],
        },
        "line_items": items,
    }
    total_key = "current_total_price" if batch_no >= DRIFT["shopify_total_renamed"] else "total_price"
    rec[total_key] = f"{total:.2f}"
    if batch_no >= DRIFT["shopify_source_name_added"]:
        rec["source_name"] = orng.choice(["web", "mobile_app"])
    return rec


SHOPIFY_ORDERS_PER_BATCH = 40
SHOPIFY_FIRST_ID = 100_000


def _shopify_batch_of(order_id: int) -> int:
    return (order_id - SHOPIFY_FIRST_ID) // SHOPIFY_ORDERS_PER_BATCH + 1


def shopify_records(batch_no: int, rnd: random.Random) -> list[dict]:
    now = batch_time(batch_no) + timedelta(hours=23)
    first = SHOPIFY_FIRST_ID + (batch_no - 1) * SHOPIFY_ORDERS_PER_BATCH
    recs = [_shopify_order(oid, batch_no, "paid", now) for oid in range(first, first + SHOPIFY_ORDERS_PER_BATCH)]

    # Change records: some orders from the previous batch get refunded / fulfilled.
    if batch_no > 1:
        prev_first = first - SHOPIFY_ORDERS_PER_BATCH
        for oid in rnd.sample(range(prev_first, first), 6):
            recs.append(_shopify_order(oid, batch_no, rnd.choice(["refunded", "fulfilled"]), now))

    # Exact duplicates within the batch (API pagination overlap).
    recs.extend(rnd.sample(recs, 3))
    return recs


def pos_rows(batch_no: int, rnd: random.Random) -> list[dict]:
    day = batch_time(batch_no)
    rows = []
    for t in range(60):
        store_id = rnd.choice(STORES)[0]
        txn_id = f"{store_id}-{batch_no:04d}-{t:04d}"
        ts = day + timedelta(minutes=rnd.randint(9 * 60, 20 * 60))
        loyalty = rnd.choice(CUSTOMERS)["email"] if rnd.random() < 0.4 else ""
        for line in range(rnd.randint(1, 3)):
            p = rnd.choice(PRODUCTS)
            row = {
                "transaction_id": txn_id,
                "line_no": str(line + 1),
                "store_id": store_id,
                "register_id": f"R{rnd.randint(1, 4)}",
                "ts": ts.strftime("%Y-%m-%d %H:%M:%S"),
                "sku": p.sku,
                "qty": str(rnd.randint(1, 2)),
                "unit_price": f"{p.list_price:.2f}",
                "loyalty_email": loyalty,
            }
            if batch_no >= DRIFT["pos_discount_added"]:
                row["discount_amount"] = f"{rnd.choice([0, 0, 0, 5, 10]):.2f}"
            rows.append(row)

    # Bad rows for the quarantine path.
    if rows:
        bad = dict(rows[0])
        bad["line_no"] = "99"
        bad["sku"] = ""
        rows.append(bad)
        bad2 = dict(rows[1])
        bad2["line_no"] = "98"
        bad2["qty"] = "-1"
        rows.append(bad2)
    return rows


def crm_records(batch_no: int, rnd: random.Random) -> list[dict]:
    now = batch_time(batch_no) + timedelta(hours=22)
    # Batch 1 is a full load; later batches carry only modified customers.
    pool = CUSTOMERS if batch_no == 1 else rnd.sample(CUSTOMERS, 25)
    recs = []
    for c in pool:
        rec = {
            "Id": c["crm_id"],
            "FirstName": c["first_name"],
            "LastName": c["last_name"],
            "Email": c["email"],
            "Region__c": c["region"] if batch_no == 1 else rnd.choice(REGIONS),
            "LastModifiedDate": _iso(now),
        }
        if batch_no >= DRIFT["crm_phone_added"]:
            rec["Phone"] = f"+39 3{rnd.randint(10, 99)} {rnd.randint(100000, 999999)}"
        recs.append(rec)
    return recs


ERP_ORDERS_PER_BATCH = 5


def _erp_order(so: str, order_day: datetime, status: str, modified: datetime) -> list[dict]:
    # Content derived from the order number so a re-send carries the same lines.
    orng = random.Random(so)
    account = orng.choice(B2B_ACCOUNTS)
    rows = []
    for line in range(orng.randint(2, 5)):
        p = orng.choice(PRODUCTS)
        rows.append(
            {
                "SalesOrderNumber": so,
                "LineNumber": str(line + 1),
                "AccountNumber": account,
                "OrderDate": order_day.strftime("%Y-%m-%d"),
                "ItemNumber": p.sku,
                "Quantity": str(orng.randint(10, 50)),
                # Wholesale price = 60% of list.
                "UnitPrice": f"{p.list_price * 0.6:.2f}",
                "Status": status,
                "ModifiedDateTime": _iso(modified),
            }
        )
    return rows


def erp_order_rows(batch_no: int, rnd: random.Random) -> list[dict]:
    day = batch_time(batch_no)
    modified = day + timedelta(hours=18)
    rows = []
    for o in range(ERP_ORDERS_PER_BATCH):
        rows.extend(_erp_order(f"SO-{batch_no:04d}-{o:02d}", day, "Open", modified))
    # Yesterday's orders get invoiced: full order re-sent with a new status.
    if batch_no > 1:
        prev = batch_time(batch_no - 1)
        for o in range(ERP_ORDERS_PER_BATCH):
            rows.extend(_erp_order(f"SO-{batch_no - 1:04d}-{o:02d}", prev, "Invoiced", modified))
    return rows


def product_rows() -> list[dict]:
    return [
        {"ItemNumber": p.sku, "ProductName": p.name, "Category": p.category, "ListPrice": f"{p.list_price:.2f}"}
        for p in PRODUCTS
    ]


# --------------------------------------------------------------------------- #
# Writers
# --------------------------------------------------------------------------- #


def _write_jsonl(path: Path, records: list[dict]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as f:
        for r in records:
            f.write(json.dumps(r) + "\n")


def _write_csv(path: Path, rows: list[dict]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fieldnames: list[str] = []
    for r in rows:
        for k in r:
            if k not in fieldnames:
                fieldnames.append(k)
    with path.open("w", encoding="utf-8", newline="") as f:
        w = csv.DictWriter(f, fieldnames=fieldnames)
        w.writeheader()
        w.writerows(rows)


def build_batch(batch_no: int, seed: int = 42) -> dict[str, list[dict]]:
    """Return {source: records} for one batch, without touching disk."""
    if batch_no < 1:
        raise ValueError("batch_no starts at 1")
    rnd = random.Random(seed * 10_000 + batch_no)
    out = {
        "shopify_orders": shopify_records(batch_no, rnd),
        "pos_sales": pos_rows(batch_no, rnd),
        "crm_customers": crm_records(batch_no, rnd),
        "erp_orders": erp_order_rows(batch_no, rnd),
    }
    if batch_no == 1:
        out["erp_products"] = product_rows()
    return out


def write_batch(landing_root: str | Path, batch_no: int, seed: int = 42) -> dict[str, str]:
    """Write one batch under ``landing_root/<source>/``; return written paths."""
    root = Path(landing_root)
    written = {}
    for source, records in build_batch(batch_no, seed).items():
        ext = "json" if SOURCE_FORMATS[source] == "json" else "csv"
        path = root / source / f"{source}_batch_{batch_no:04d}.{ext}"
        if ext == "json":
            _write_jsonl(path, records)
        else:
            _write_csv(path, records)
        written[source] = str(path)
    return written


def next_batch_no(landing_root: str | Path) -> int:
    """Next batch number, based on Shopify files already landed."""
    folder = Path(landing_root) / "shopify_orders"
    if not folder.exists():
        return 1
    nums = [int(p.stem.rsplit("_", 1)[-1]) for p in folder.glob("shopify_orders_batch_*.json")]
    return max(nums, default=0) + 1


if __name__ == "__main__":  # pragma: no cover
    import argparse

    ap = argparse.ArgumentParser(description="Write synthetic retail batches to a folder")
    ap.add_argument("out", help="landing folder")
    ap.add_argument("--batches", type=int, default=1)
    args = ap.parse_args()
    for _ in range(args.batches):
        b = next_batch_no(args.out)
        print(b, write_batch(args.out, b))
