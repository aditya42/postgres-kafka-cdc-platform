"""Pure data quality checks; no database or environment dependencies."""
from collections import Counter
from decimal import Decimal, InvalidOperation

REQUIRED = {
    "customers": {"id", "email", "full_name", "country_code"},
    "orders": {"id", "customer_id", "status", "amount", "currency"},
    "order_items": {"id", "order_id", "sku", "quantity", "unit_price"},
}
OPTIONAL = {"orders": {"sales_channel"}}
MONEY = {"amount", "unit_price"}


def normalize(field, value):
    if field in MONEY and value is not None:
        try:
            decimal = Decimal(str(value))
            if decimal.is_finite():
                return format(decimal.normalize(), "f")
        except (InvalidOperation, ValueError):
            pass
    return value


def compare(table, source, target):
    """Report row, field, null, duplicate and schema defects without leaking values."""
    issues = []
    expected_fields = REQUIRED[table] | OPTIONAL.get(table, set())
    source_columns = set().union(*(row.keys() for row in source)) if source else set()
    target_columns = set().union(*(row.keys() for row in target)) if target else set()
    if source and target:
        for column in sorted(source_columns ^ target_columns):
            issues.append({"kind": "schema_drift", "column": column})
    for side, rows in (("source", source), ("target", target)):
        for row in rows:
            for column in sorted(REQUIRED[table]):
                if row.get(column) is None:
                    issues.append({"kind": "null_or_missing", "side": side,
                                   "id": row.get("id"), "column": column})
            for column in sorted(row.keys() - expected_fields):
                issues.append({"kind": "unexpected_column", "side": side,
                               "id": row.get("id"), "column": column})
        for key, count in Counter(row.get("id") for row in rows).items():
            if count > 1:
                issues.append({"kind": "duplicate_key", "side": side, "id": key})
    left = {row["id"]: row for row in source if row.get("id") is not None}
    right = {row["id"]: row for row in target if row.get("id") is not None}
    for key in sorted(left.keys() - right.keys()):
        issues.append({"kind": "missing_row", "id": key})
    for key in sorted(right.keys() - left.keys()):
        issues.append({"kind": "unexpected_row", "id": key})
    for key in sorted(left.keys() & right.keys()):
        for column in sorted(left[key].keys() | right[key].keys()):
            if (column not in left[key] or column not in right[key]
                    or normalize(column, left[key][column])
                    != normalize(column, right[key][column])):
                issues.append({"kind": "column_mismatch", "id": key, "column": column})
    return {"source_rows": len(source), "target_rows": len(target), "issues": issues}


def referential_integrity(tables):
    issues = []
    for table, field, parent in (("orders", "customer_id", "customers"),
                                 ("order_items", "order_id", "orders")):
        ids = {row.get("id") for row in tables[parent]}
        for row in tables[table]:
            if row.get(field) not in ids:
                issues.append({"kind": "orphan", "table": table, "id": row.get("id"),
                               "column": field})
    for row in tables["orders"]:
        if row.get("status") not in {"PENDING", "PAID", "SHIPPED", "CANCELLED"}:
            issues.append({"kind": "invalid_status", "table": "orders", "id": row.get("id")})
    return issues
