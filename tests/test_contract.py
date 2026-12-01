"""Unit tests for the data contract (run without Docker)."""
import re
from datetime import datetime
from decimal import Decimal
from pathlib import Path

import pytest

from olist_cdc.contract import Contract, bronze_arrow_schema, validate_event

ROOT = Path(__file__).resolve().parents[1]
CONTRACT = Contract.load(ROOT / "contracts" / "olist_cdc.yml")
ORDER = {
    "order_id": "e481f51cbdc54678b7cc49136f2d6af7",
    "customer_id": "9ef432eb6251297304e76186b10a928d",
    "order_status": "delivered",
    "order_purchase_timestamp": 1506941793000,
    "order_approved_at": 1506942435000,
    "order_delivered_carrier_date": None,
    "order_delivered_customer_date": None,
    "order_estimated_delivery_date": 1508284800000,
    "__op": "r", "__lsn": 123, "__source_ts_ms": 1, "__deleted": "false",
}


def test_contract_covers_postgres_ddl():
    ddl = (ROOT / "infra" / "postgres" / "01_schema.sql").read_text()
    for name, table in CONTRACT.tables.items():
        body = re.search(rf"CREATE TABLE olist\.{name} \((.*?)\n\);", ddl, re.S).group(1)
        ddl_cols = [ln.split()[0] for ln in body.strip().splitlines()
                    if ln.strip() and not ln.strip().startswith("PRIMARY KEY")]
        assert ddl_cols == table.column_names, name


def test_valid_event_is_typed():
    row, errors = validate_event(CONTRACT.tables["orders"], dict(ORDER))
    assert errors == []
    assert row["order_purchase_timestamp"] == datetime(2017, 10, 2, 10, 56, 33)
    assert row["_op"] == "r" and row["_deleted"] is False


def test_status_outside_contract_is_rejected():
    _, errors = validate_event(CONTRACT.tables["orders"], {**ORDER, "order_status": "teleported"})
    assert any("order_status" in e for e in errors)


@pytest.mark.parametrize("patch, fragment", [
    ({"order_id": None}, "non-nullable"),
    ({"order_purchase_timestamp": "2017-10-02"}, "epoch-millis"),
    ({"new_column": 1}, "schema drift"),
    ({"__op": "x"}, "__op"),
])
def test_contract_violations(patch, fragment):
    _, errors = validate_event(CONTRACT.tables["orders"], {**ORDER, **patch})
    assert any(fragment in e for e in errors), errors


def test_decimal_and_min_rules():
    item = {"order_id": "a" * 32, "order_item_id": 1, "product_id": "b" * 32, "seller_id": "c" * 32,
            "shipping_limit_date": 0, "price": "58.90", "freight_value": "13.29", "__op": "c"}
    row, errors = validate_event(CONTRACT.tables["order_items"], item)
    assert errors == [] and row["price"] == Decimal("58.90")
    _, errors = validate_event(CONTRACT.tables["order_items"], {**item, "price": "-1"})
    assert any("min" in e for e in errors)


def test_delete_before_image_skips_value_rules():
    row, errors = validate_event(CONTRACT.tables["orders"],
                                 {**ORDER, "order_status": "legacy_status", "__op": "d", "__deleted": "true"})
    assert errors == [] and row["_deleted"] is True


def test_bronze_schema_has_cdc_metadata():
    names = bronze_arrow_schema(CONTRACT.tables["customers"]).names
    assert names[-8:] == ["_op", "_deleted", "_lsn", "_source_ts_ms", "_kafka_partition",
                          "_kafka_offset", "_ingested_at", "_batch_id"]
