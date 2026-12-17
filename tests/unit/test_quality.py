from cdc_platform.quality import compare, referential_integrity


def test_column_and_row_discrepancies():
    source = [{"id": 1, "email": "a", "full_name": "A", "country_code": "US"}]
    target = [dict(source[0], country_code="GB"), dict(source[0], id=2)]
    kinds = {issue["kind"] for issue in compare("customers", source, target)["issues"]}
    assert kinds == {"column_mismatch", "unexpected_row"}


def test_null_duplicate_schema():
    row = {"id": 1, "customer_id": 1, "status": "PAID", "amount": "10.0", "currency": "USD"}
    target = [dict(row, amount=None, surprise=True), row]
    kinds = {issue["kind"] for issue in compare("orders", [row], target)["issues"]}
    assert {"null_or_missing", "duplicate_key", "schema_drift", "unexpected_column"} <= kinds


def test_decimal_equivalence_and_missing_rows():
    row = {"id": 1, "customer_id": 1, "status": "PAID", "amount": "10.0", "currency": "USD"}
    assert not compare("orders", [row], [dict(row, amount="10.00")])["issues"]
    assert compare("orders", [row], [])["issues"] == [{"kind": "missing_row", "id": 1}]


def test_referential_integrity():
    tables = {"customers": [], "orders": [{"id": 1, "customer_id": 99, "status": "PAID"}],
              "order_items": [{"id": 2, "order_id": 999}]}
    assert len(referential_integrity(tables)) == 2
