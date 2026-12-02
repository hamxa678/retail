"""Data contracts and schema-drift logic (pure Python, unit-tested).

A *contract* says, for each source, which canonical columns Silver needs and
which raw column names (aliases) may carry them. This is how the pipeline
survives renames such as Shopify's ``total_price`` -> ``current_total_price``:

* After Auto Loader evolves the Bronze table, BOTH columns exist (old rows
  fill one, new rows the other), so Silver must ``coalesce`` every alias that is
  present, not pick one.
* A required canonical column with no alias present is a hard failure. We never
  silently fill required business fields with NULL.
* Columns that no contract covers are reported as "unmapped" so someone can
  decide whether to add them; they do not break the run.
"""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass, field

# Columns added by the pipeline itself, never part of a source contract.
METADATA_COLUMNS = frozenset({"_rescued_data", "_source_file", "_ingested_at"})


@dataclass(frozen=True)
class Field:
    name: str  # canonical Silver column name
    aliases: tuple[str, ...]  # raw column paths, preferred/original first
    type: str  # Spark SQL type used for the cast in Silver
    required: bool = True


@dataclass(frozen=True)
class Contract:
    source: str
    keys: tuple[str, ...]  # canonical business key
    version_col: str  # canonical column used to keep the latest change record
    fields: tuple[Field, ...]

    def field(self, name: str) -> Field:
        for f in self.fields:
            if f.name == name:
                return f
        raise KeyError(name)


DEC = "decimal(12,2)"

CONTRACTS: dict[str, Contract] = {
    "shopify_orders": Contract(
        source="shopify_orders",
        keys=("order_id",),
        version_col="updated_at",
        fields=(
            Field("order_id", ("id",), "string"),
            Field("created_at", ("created_at",), "timestamp"),
            Field("updated_at", ("updated_at",), "timestamp"),
            Field("status", ("financial_status",), "string"),
            Field("currency", ("currency",), "string", required=False),
            Field("customer_email", ("customer.email",), "string", required=False),
            Field("order_total", ("total_price", "current_total_price"), DEC),
            Field("source_name", ("source_name",), "string", required=False),
            Field("line_items", ("line_items",), "array"),
        ),
    ),
    "pos_sales": Contract(
        source="pos_sales",
        keys=("transaction_id", "line_no"),
        version_col="ts",
        fields=(
            Field("transaction_id", ("transaction_id",), "string"),
            Field("line_no", ("line_no",), "int"),
            Field("store_id", ("store_id",), "string"),
            Field("register_id", ("register_id",), "string", required=False),
            Field("ts", ("ts",), "timestamp"),
            Field("sku", ("sku",), "string"),
            Field("qty", ("qty",), "int"),
            Field("unit_price", ("unit_price",), DEC),
            Field("discount_amount", ("discount_amount",), DEC, required=False),
            Field("loyalty_email", ("loyalty_email",), "string", required=False),
        ),
    ),
    "crm_customers": Contract(
        source="crm_customers",
        keys=("crm_id",),
        version_col="updated_at",
        fields=(
            Field("crm_id", ("Id",), "string"),
            Field("first_name", ("FirstName",), "string", required=False),
            Field("last_name", ("LastName",), "string", required=False),
            Field("email", ("Email",), "string"),
            Field("region", ("Region__c",), "string", required=False),
            Field("phone", ("Phone",), "string", required=False),
            Field("updated_at", ("LastModifiedDate",), "timestamp"),
        ),
    ),
    "erp_orders": Contract(
        source="erp_orders",
        keys=("order_no", "line_no"),
        version_col="updated_at",
        fields=(
            Field("order_no", ("SalesOrderNumber",), "string"),
            Field("line_no", ("LineNumber",), "int"),
            Field("account_no", ("AccountNumber",), "string"),
            Field("order_date", ("OrderDate",), "date"),
            Field("sku", ("ItemNumber",), "string"),
            Field("qty", ("Quantity",), "int"),
            Field("unit_price", ("UnitPrice",), DEC),
            Field("status", ("Status",), "string"),
            Field("updated_at", ("ModifiedDateTime",), "timestamp"),
        ),
    ),
    "erp_products": Contract(
        source="erp_products",
        keys=("sku",),
        version_col="sku",
        fields=(
            Field("sku", ("ItemNumber",), "string"),
            Field("product_name", ("ProductName",), "string"),
            Field("category", ("Category",), "string"),
            Field("list_price", ("ListPrice",), DEC),
        ),
    ),
}


# --------------------------------------------------------------------------- #
# Schema helpers
# --------------------------------------------------------------------------- #


def flatten_schema_json(schema: dict, prefix: str = "") -> dict[str, str]:
    """Flatten a Spark ``StructType.jsonValue()`` dict to ``{dotted.path: type}``.

    Structs are descended into; arrays and maps are leaves (typed ``array`` /
    ``map``) because their element shape is handled explicitly in Silver.
    """
    out: dict[str, str] = {}
    for f in schema.get("fields", []):
        path = f"{prefix}{f['name']}"
        t = f["type"]
        if isinstance(t, dict) and t.get("type") == "struct":
            out[path] = "struct"
            out.update(flatten_schema_json(t, prefix=path + "."))
        elif isinstance(t, dict):
            out[path] = t.get("type", "unknown")
        else:
            out[path] = t
    return out


def schema_hash(flat: dict[str, str]) -> str:
    return hashlib.sha256(json.dumps(flat, sort_keys=True).encode()).hexdigest()[:16]


@dataclass
class SchemaDiff:
    added: list[str] = field(default_factory=list)
    removed: list[str] = field(default_factory=list)
    type_changed: dict[str, tuple[str, str]] = field(default_factory=dict)

    @property
    def has_drift(self) -> bool:
        return bool(self.added or self.removed or self.type_changed)


def diff_schemas(previous: dict[str, str], current: dict[str, str]) -> SchemaDiff:
    prev_cols = {k for k in previous if k not in METADATA_COLUMNS}
    curr_cols = {k for k in current if k not in METADATA_COLUMNS}
    return SchemaDiff(
        added=sorted(curr_cols - prev_cols),
        removed=sorted(prev_cols - curr_cols),
        type_changed={
            k: (previous[k], current[k]) for k in sorted(prev_cols & curr_cols) if previous[k] != current[k]
        },
    )


# --------------------------------------------------------------------------- #
# Contract resolution
# --------------------------------------------------------------------------- #


@dataclass
class Resolution:
    source: str
    present: dict[str, list[str]]  # canonical -> aliases found (coalesce in this order)
    missing_required: list[str]
    missing_optional: list[str]
    renamed: dict[str, list[str]]  # canonical -> non-preferred aliases in use
    unmapped: list[str]  # top-level raw columns no contract covers

    @property
    def ok(self) -> bool:
        return not self.missing_required

    def summary(self) -> str:
        parts = [f"[{self.source}]"]
        if self.missing_required:
            parts.append(f"MISSING REQUIRED={self.missing_required}")
        if self.renamed:
            parts.append(f"renamed={self.renamed}")
        if self.missing_optional:
            parts.append(f"missing_optional={self.missing_optional}")
        if self.unmapped:
            parts.append(f"unmapped={self.unmapped}")
        if len(parts) == 1:
            parts.append("matches contract")
        return " ".join(parts)


def resolve(contract: Contract, observed_paths: set[str] | list[str]) -> Resolution:
    observed = set(observed_paths) - METADATA_COLUMNS
    present: dict[str, list[str]] = {}
    missing_required, missing_optional = [], []
    renamed: dict[str, list[str]] = {}

    for f in contract.fields:
        found = [a for a in f.aliases if a in observed]
        if found:
            present[f.name] = found
            alt = [a for a in found if a != f.aliases[0]]
            if alt:
                renamed[f.name] = alt
        elif f.required:
            missing_required.append(f.name)
        else:
            missing_optional.append(f.name)

    covered_top = {a.split(".")[0] for f in contract.fields for a in f.aliases}
    top_level = {p.split(".")[0] for p in observed}
    unmapped = sorted(top_level - covered_top)

    return Resolution(
        source=contract.source,
        present=present,
        missing_required=missing_required,
        missing_optional=missing_optional,
        renamed=renamed,
        unmapped=unmapped,
    )


def select_expressions(contract: Contract, resolution: Resolution) -> list[str]:
    """Spark SQL expressions that project raw Bronze columns to canonical Silver ones.

    Raises if a required column cannot be resolved (fail fast, never NULL-fill).
    """
    if not resolution.ok:
        raise ValueError(f"Contract violation: {resolution.summary()}")
    exprs = []
    for f in contract.fields:
        aliases = resolution.present.get(f.name)
        if not aliases:
            src = "NULL"
        elif len(aliases) == 1:
            src = _quote(aliases[0])
        else:
            src = "coalesce(" + ", ".join(_quote(a) for a in aliases) + ")"
        if f.type == "array":
            exprs.append(f"{src} AS {f.name}")
        elif f.type == "timestamp":
            # ISO strings with trailing Z, or 'yyyy-MM-dd HH:mm:ss'
            exprs.append(f"to_timestamp({src}) AS {f.name}")
        else:
            exprs.append(f"CAST({src} AS {f.type}) AS {f.name}")
    return exprs


def _quote(path: str) -> str:
    return ".".join(f"`{p}`" for p in path.split("."))
