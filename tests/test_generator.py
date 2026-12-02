import csv
import json

from retail import generator as g


def test_batches_are_deterministic():
    assert g.build_batch(2) == g.build_batch(2)
    assert g.build_batch(2) != g.build_batch(3)


def test_products_only_in_first_batch():
    assert "erp_products" in g.build_batch(1)
    assert "erp_products" not in g.build_batch(2)


def test_shopify_total_is_renamed_from_drift_batch():
    before = g.build_batch(g.DRIFT["shopify_total_renamed"] - 1)["shopify_orders"]
    after = g.build_batch(g.DRIFT["shopify_total_renamed"])["shopify_orders"]
    assert all("total_price" in r and "current_total_price" not in r for r in before)
    assert all("current_total_price" in r and "total_price" not in r for r in after)


def test_shopify_change_records_keep_content_but_bump_status():
    b1 = {r["id"]: r for r in g.build_batch(1)["shopify_orders"]}
    b2 = g.build_batch(2)["shopify_orders"]
    resent = [r for r in b2 if r["id"] in b1]
    assert resent, "batch 2 should re-send some batch-1 orders"
    for r in resent:
        assert r["financial_status"] in {"refunded", "fulfilled"}
        assert r["line_items"] == b1[r["id"]]["line_items"]
        assert r["updated_at"] > b1[r["id"]]["updated_at"]


def test_shopify_has_in_batch_duplicates():
    ids = [r["id"] for r in g.build_batch(1)["shopify_orders"]]
    assert len(ids) > len(set(ids))


def test_erp_resend_has_identical_lines():
    b1 = [r for r in g.build_batch(1)["erp_orders"] if r["SalesOrderNumber"] == "SO-0001-00"]
    b2 = [r for r in g.build_batch(2)["erp_orders"] if r["SalesOrderNumber"] == "SO-0001-00"]
    strip = lambda rows: [{k: v for k, v in r.items() if k not in ("Status", "ModifiedDateTime")} for r in rows]
    assert strip(b1) == strip(b2)
    assert {r["Status"] for r in b2} == {"Invoiced"}


def test_pos_contains_bad_rows():
    rows = g.build_batch(1)["pos_sales"]
    assert any(r["sku"] == "" for r in rows)
    assert any(int(r["qty"]) < 0 for r in rows)


def test_write_batch_and_next_batch_no(tmp_path):
    assert g.next_batch_no(tmp_path) == 1
    paths = g.write_batch(tmp_path, 1)
    assert g.next_batch_no(tmp_path) == 2

    with open(paths["shopify_orders"]) as f:
        first = json.loads(f.readline())
    assert "line_items" in first

    with open(paths["pos_sales"], newline="") as f:
        header = next(csv.reader(f))
    assert header[:3] == ["transaction_id", "line_no", "store_id"]
