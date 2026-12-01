"""Consume Debezium change events from Redpanda and append them to bronze Iceberg tables.

Bronze is an append-only changelog: one row per change event (snapshot read, insert,
update, delete) with Kafka coordinates. Every event is validated against the data
contract first; violations go to bronze.dead_letter.

Offsets are tracked in Iceberg itself (max _kafka_offset already written per partition),
so re-running a batch never re-appends events that already landed.
"""
from __future__ import annotations

import json
import logging
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone

import pyarrow as pa
from confluent_kafka import OFFSET_BEGINNING, Consumer, TopicPartition
from pyiceberg.catalog import Catalog
from pyiceberg.exceptions import NoSuchTableError
from pyiceberg.table import Table

from . import config
from .contract import DEAD_LETTER_SCHEMA, Contract, TableContract, bronze_arrow_schema, validate_event
from .lakehouse import ensure_namespace

LOGGER = logging.getLogger(__name__)
DLQ_TABLE = f"{config.BRONZE_NAMESPACE}.dead_letter"


@dataclass
class IngestStats:
    table: str
    consumed: int = 0
    appended: int = 0
    dead_lettered: int = 0
    skipped_tombstones: int = 0
    ops: dict[str, int] = field(default_factory=dict)


def _load_or_create(catalog: Catalog, identifier: str, schema: pa.Schema) -> Table:
    try:
        return catalog.load_table(identifier)
    except NoSuchTableError:
        LOGGER.info("Creating Iceberg table %s", identifier)
        return catalog.create_table(identifier, schema=schema)


def _committed_offsets(bronze: Table, dlq: Table, table_name: str) -> dict[int, int]:
    """Highest Kafka offset already persisted per partition (bronze + dead letter)."""
    out: dict[int, int] = {}
    parts = [bronze.scan(selected_fields=("_kafka_partition", "_kafka_offset")).to_arrow()
             .rename_columns(["p", "o"])]
    dl = dlq.scan(row_filter=f"source_table == '{table_name}'",
                  selected_fields=("kafka_partition", "kafka_offset")).to_arrow()
    parts.append(dl.rename_columns(["p", "o"]))
    for tbl in parts:
        if tbl.num_rows == 0:
            continue
        grouped = tbl.group_by("p").aggregate([("o", "max")])
        for p, o in zip(grouped["p"].to_pylist(), grouped["o_max"].to_pylist()):
            out[p] = max(out.get(p, -1), o)
    return out


def ingest_table(catalog: Catalog, contract: Contract, table: TableContract,
                 bootstrap: str = config.KAFKA_BOOTSTRAP, batch_id: str | None = None) -> IngestStats:
    batch_id = batch_id or uuid.uuid4().hex
    topic = config.TOPIC_PREFIX + table.name
    schema = bronze_arrow_schema(table)
    bronze = _load_or_create(catalog, f"{config.BRONZE_NAMESPACE}.{table.name}", schema)
    dlq = _load_or_create(catalog, DLQ_TABLE, DEAD_LETTER_SCHEMA)
    stats = IngestStats(table=table.name)

    consumer = Consumer({
        "bootstrap.servers": bootstrap,
        "group.id": "olist-bronze-ingest",
        "enable.auto.commit": False,
        "auto.offset.reset": "earliest",
    })
    try:
        meta = consumer.list_topics(topic, timeout=10).topics.get(topic)
        if meta is None or meta.error is not None:
            LOGGER.warning("Topic %s not found; nothing to ingest", topic)
            return stats
        done = _committed_offsets(bronze, dlq, table.name)
        assignments, ends = [], {}
        for p in meta.partitions:
            low, high = consumer.get_watermark_offsets(TopicPartition(topic, p), timeout=10)
            start = done.get(p, -1) + 1
            if start < high:
                assignments.append(TopicPartition(topic, p, max(start, low) if start > 0 else OFFSET_BEGINNING))
                ends[p] = high
        if not assignments:
            LOGGER.info("%s: up to date", table.name)
            return stats
        consumer.assign(assignments)

        rows: list[dict] = []
        bad: list[dict] = []
        now = datetime.now(timezone.utc).replace(tzinfo=None)
        remaining = set(ends)
        idle_polls = 0
        while remaining:
            batch = consumer.consume(num_messages=5000, timeout=5)
            idle_polls = 0 if batch else idle_polls + 1
            if idle_polls > 24:
                raise TimeoutError(f"{topic}: no messages for 120s before reaching end offsets {ends}")
            for msg in batch:
                if msg.error():
                    raise RuntimeError(f"Kafka error on {topic}: {msg.error()}")
                p, off = msg.partition(), msg.offset()
                if p not in remaining or off >= ends[p]:
                    continue
                stats.consumed += 1
                value = msg.value()
                if value is None:
                    stats.skipped_tombstones += 1
                else:
                    event = json.loads(value)
                    row, errors = validate_event(table, event, contract.allow_unknown_columns)
                    if errors:
                        bad.append({
                            "source_table": table.name, "kafka_partition": p, "kafka_offset": off,
                            "event_key": msg.key().decode() if msg.key() else None,
                            "event_value": value.decode(), "errors": "; ".join(errors),
                            "contract_version": contract.version, "ingested_at": now,
                            "batch_id": batch_id,
                        })
                    else:
                        row.update(_kafka_partition=p, _kafka_offset=off, _ingested_at=now, _batch_id=batch_id)
                        rows.append(row)
                        stats.ops[row["_op"]] = stats.ops.get(row["_op"], 0) + 1
                if off + 1 >= ends[p]:
                    remaining.discard(p)

        if bad:
            dlq.append(pa.Table.from_pylist(bad, schema=DEAD_LETTER_SCHEMA))
            stats.dead_lettered = len(bad)
            LOGGER.warning("%s: %d events quarantined to %s", table.name, len(bad), DLQ_TABLE)
        if rows:
            bronze.append(pa.Table.from_pylist(rows, schema=schema))
            stats.appended = len(rows)
        # Offsets also committed to the consumer group for observability (rpk group describe).
        consumer.commit(offsets=[TopicPartition(topic, p, end) for p, end in ends.items()], asynchronous=False)
        LOGGER.info("%s: %s", table.name, stats)
        return stats
    finally:
        consumer.close()


def ingest_all(catalog: Catalog, contract: Contract) -> dict[str, IngestStats]:
    ensure_namespace(catalog, config.BRONZE_NAMESPACE)
    batch_id = uuid.uuid4().hex
    return {t: ingest_table(catalog, contract, contract.tables[t], batch_id=batch_id) for t in config.TABLES}


def bronze_row_count(catalog: Catalog, table: str) -> int:
    tbl = catalog.load_table(f"{config.BRONZE_NAMESPACE}.{table}")
    return tbl.scan(selected_fields=("_kafka_offset",)).to_arrow().num_rows


__all__ = ["ingest_all", "ingest_table", "IngestStats", "bronze_row_count"]
