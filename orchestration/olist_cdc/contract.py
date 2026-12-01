"""Data contract: load contracts/olist_cdc.yml and validate Debezium change events.

A change event (after ExtractNewRecordState) is a flat JSON object holding the
row columns plus Debezium metadata fields (__op, __lsn, __source_ts_ms, __deleted).
"""
from __future__ import annotations

import re
from dataclasses import dataclass, field
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from functools import cached_property
from pathlib import Path
from typing import Any

import pyarrow as pa
import yaml

META_FIELDS = {"__op", "__lsn", "__source_ts_ms", "__deleted"}
VALID_OPS = {"r", "c", "u", "d"}
DECIMAL_TYPE = pa.decimal128(10, 2)
ARROW_TYPES = {
    "string": pa.string(),
    "int": pa.int32(),
    "decimal": DECIMAL_TYPE,
    "timestamp": pa.timestamp("us"),
}


@dataclass(frozen=True)
class ColumnSpec:
    name: str
    type: str
    nullable: bool = True
    allowed: tuple[str, ...] | None = None
    pattern: str | None = None
    min: float | None = None

    @cached_property
    def regex(self) -> re.Pattern[str] | None:
        return re.compile(self.pattern) if self.pattern else None


@dataclass(frozen=True)
class TableContract:
    name: str
    primary_key: tuple[str, ...]
    columns: tuple[ColumnSpec, ...]

    @property
    def column_names(self) -> list[str]:
        return [c.name for c in self.columns]


@dataclass
class Contract:
    id: str
    version: str
    allow_unknown_columns: bool
    tables: dict[str, TableContract] = field(default_factory=dict)

    @classmethod
    def load(cls, path: Path) -> "Contract":
        raw = yaml.safe_load(Path(path).read_text())
        tables = {}
        for name, spec in raw["tables"].items():
            cols = tuple(
                ColumnSpec(
                    name=col,
                    type=c["type"],
                    nullable=c.get("nullable", True),
                    allowed=tuple(c["allowed"]) if c.get("allowed") else None,
                    pattern=c.get("pattern"),
                    min=c.get("min"),
                )
                for col, c in spec["columns"].items()
            )
            for col in cols:
                if col.type not in ARROW_TYPES:
                    raise ValueError(f"{name}.{col.name}: unknown type {col.type}")
            pk = tuple(spec["primary_key"])
            missing = set(pk) - {c.name for c in cols}
            if missing:
                raise ValueError(f"{name}: primary key columns not declared: {missing}")
            tables[name] = TableContract(name=name, primary_key=pk, columns=cols)
        return cls(
            id=raw["id"],
            version=str(raw["version"]),
            allow_unknown_columns=bool(raw.get("allow_unknown_columns", False)),
            tables=tables,
        )


def _coerce(col: ColumnSpec, value: Any) -> Any:
    """Convert a JSON value to the Python value matching the contract type."""
    if col.type == "string":
        if not isinstance(value, str):
            raise TypeError(f"expected string, got {type(value).__name__}")
        return value
    if col.type == "int":
        if isinstance(value, bool) or not isinstance(value, int):
            raise TypeError(f"expected int, got {type(value).__name__}")
        return value
    if col.type == "decimal":
        try:
            dec = Decimal(str(value))
        except InvalidOperation as exc:
            raise TypeError(f"expected decimal, got {value!r}") from exc
        if not dec.is_finite():
            raise TypeError(f"non-finite decimal {value!r}")
        return dec.quantize(Decimal("0.01"))
    if col.type == "timestamp":
        if isinstance(value, bool) or not isinstance(value, int):
            raise TypeError(f"expected epoch-millis int, got {type(value).__name__}")
        return datetime.fromtimestamp(value / 1000, tz=timezone.utc).replace(tzinfo=None)
    raise TypeError(f"unsupported type {col.type}")


def validate_event(table: TableContract, event: dict[str, Any], allow_unknown: bool = False
                   ) -> tuple[dict[str, Any] | None, list[str]]:
    """Validate one change event. Returns (typed row, []) or (None, [errors])."""
    errors: list[str] = []
    op = event.get("__op")
    if op not in VALID_OPS:
        errors.append(f"__op: invalid operation {op!r}")
    deleted = str(event.get("__deleted", "false")).lower() == "true"

    if not allow_unknown:
        unknown = set(event) - set(table.column_names) - META_FIELDS
        if unknown:
            errors.append(f"unknown columns (schema drift): {sorted(unknown)}")

    row: dict[str, Any] = {}
    for col in table.columns:
        value = event.get(col.name)
        if value is None:
            if not col.nullable:
                errors.append(f"{col.name}: null in non-nullable column")
            row[col.name] = None
            continue
        try:
            typed = _coerce(col, value)
        except TypeError as exc:
            errors.append(f"{col.name}: {exc}")
            continue
        # Value rules apply to live rows; a delete's before-image is history.
        if not deleted:
            if col.allowed is not None and typed not in col.allowed:
                errors.append(f"{col.name}: {typed!r} not in allowed values")
            if col.regex is not None and not col.regex.match(typed):
                errors.append(f"{col.name}: {typed!r} does not match {col.pattern}")
            if col.min is not None and typed < col.min:
                errors.append(f"{col.name}: {typed} < min {col.min}")
        row[col.name] = typed

    if errors:
        return None, errors
    row["_op"] = op
    row["_deleted"] = deleted
    row["_lsn"] = event.get("__lsn")
    row["_source_ts_ms"] = event.get("__source_ts_ms")
    return row, []


def bronze_arrow_schema(table: TableContract) -> pa.Schema:
    fields = [pa.field(c.name, ARROW_TYPES[c.type], nullable=True) for c in table.columns]
    fields += [
        pa.field("_op", pa.string(), nullable=False),
        pa.field("_deleted", pa.bool_(), nullable=False),
        pa.field("_lsn", pa.int64(), nullable=True),
        pa.field("_source_ts_ms", pa.int64(), nullable=True),
        pa.field("_kafka_partition", pa.int32(), nullable=False),
        pa.field("_kafka_offset", pa.int64(), nullable=False),
        pa.field("_ingested_at", pa.timestamp("us"), nullable=False),
        pa.field("_batch_id", pa.string(), nullable=False),
    ]
    return pa.schema(fields)


DEAD_LETTER_SCHEMA = pa.schema([
    pa.field("source_table", pa.string(), nullable=False),
    pa.field("kafka_partition", pa.int32(), nullable=False),
    pa.field("kafka_offset", pa.int64(), nullable=False),
    pa.field("event_key", pa.string(), nullable=True),
    pa.field("event_value", pa.string(), nullable=True),
    pa.field("errors", pa.string(), nullable=False),
    pa.field("contract_version", pa.string(), nullable=False),
    pa.field("ingested_at", pa.timestamp("us"), nullable=False),
    pa.field("batch_id", pa.string(), nullable=False),
])
