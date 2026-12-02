import pytest

from retail import contracts as c
from retail import generator as g


def _observed_paths(records: list[dict]) -> set[str]:
    """Union of dotted paths across records, like Bronze after schema evolution."""
    paths: set[str] = set()

    def walk(d: dict, prefix: str = "") -> None:
        for k, v in d.items():
            p = f"{prefix}{k}"
            paths.add(p)
            if isinstance(v, dict):
                walk(v, p + ".")

    for r in records:
        walk(r)
    return paths


def test_every_source_satisfies_its_contract_across_drift():
    for batch in range(1, 7):
        for source, records in g.build_batch(batch).items():
            res = c.resolve(c.CONTRACTS[source], _observed_paths(records))
            assert res.ok, res.summary()
            assert res.unmapped == [], res.summary()


def test_rename_is_detected_and_coalesced_after_evolution():
    contract = c.CONTRACTS["shopify_orders"]
    # Bronze after evolution holds old AND new column.
    observed = _observed_paths(g.build_batch(2)["shopify_orders"] + g.build_batch(3)["shopify_orders"])
    res = c.resolve(contract, observed)
    assert res.present["order_total"] == ["total_price", "current_total_price"]
    assert res.renamed == {"order_total": ["current_total_price"]}
    exprs = c.select_expressions(contract, res)
    assert "CAST(coalesce(`total_price`, `current_total_price`) AS decimal(12,2)) AS order_total" in exprs


def test_missing_required_column_fails_fast():
    contract = c.CONTRACTS["shopify_orders"]
    observed = _observed_paths(g.build_batch(1)["shopify_orders"]) - {"total_price"}
    res = c.resolve(contract, observed)
    assert res.missing_required == ["order_total"]
    with pytest.raises(ValueError, match="Contract violation"):
        c.select_expressions(contract, res)


def test_missing_optional_becomes_null():
    contract = c.CONTRACTS["pos_sales"]
    res = c.resolve(contract, _observed_paths(g.build_batch(1)["pos_sales"]))
    assert "discount_amount" in res.missing_optional
    assert "CAST(NULL AS decimal(12,2)) AS discount_amount" in c.select_expressions(contract, res)


def test_unknown_new_column_is_reported_not_fatal():
    contract = c.CONTRACTS["crm_customers"]
    observed = _observed_paths(g.build_batch(1)["crm_customers"]) | {"Loyalty_Tier__c"}
    res = c.resolve(contract, observed)
    assert res.ok
    assert res.unmapped == ["Loyalty_Tier__c"]


def test_metadata_columns_ignored():
    contract = c.CONTRACTS["erp_products"]
    observed = _observed_paths(g.build_batch(1)["erp_products"]) | c.METADATA_COLUMNS
    assert c.resolve(contract, observed).unmapped == []


def test_nested_paths_are_quoted():
    contract = c.CONTRACTS["shopify_orders"]
    res = c.resolve(contract, _observed_paths(g.build_batch(1)["shopify_orders"]))
    assert "CAST(`customer`.`email` AS string) AS customer_email" in c.select_expressions(contract, res)


SPARK_SCHEMA = {
    "type": "struct",
    "fields": [
        {"name": "id", "type": "string", "nullable": True, "metadata": {}},
        {
            "name": "customer",
            "type": {
                "type": "struct",
                "fields": [{"name": "email", "type": "string", "nullable": True, "metadata": {}}],
            },
            "nullable": True,
            "metadata": {},
        },
        {
            "name": "line_items",
            "type": {"type": "array", "elementType": "string", "containsNull": True},
            "nullable": True,
            "metadata": {},
        },
        {"name": "_rescued_data", "type": "string", "nullable": True, "metadata": {}},
    ],
}


def test_flatten_schema_json():
    flat = c.flatten_schema_json(SPARK_SCHEMA)
    assert flat == {
        "id": "string",
        "customer": "struct",
        "customer.email": "string",
        "line_items": "array",
        "_rescued_data": "string",
    }


def test_diff_schemas():
    prev = {"id": "string", "total_price": "string", "_rescued_data": "string"}
    curr = {"id": "bigint", "total_price": "string", "current_total_price": "string"}
    d = c.diff_schemas(prev, curr)
    assert d.added == ["current_total_price"]
    assert d.removed == []
    assert d.type_changed == {"id": ("string", "bigint")}
    assert d.has_drift
    assert not c.diff_schemas(prev, prev).has_drift


def test_schema_hash_is_order_independent():
    assert c.schema_hash({"a": "x", "b": "y"}) == c.schema_hash({"b": "y", "a": "x"})
