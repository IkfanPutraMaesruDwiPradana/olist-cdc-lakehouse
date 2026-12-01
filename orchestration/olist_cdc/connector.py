"""Register the Debezium Postgres connector on Kafka Connect and wait for the snapshot."""
from __future__ import annotations

import json
import logging
import time
from pathlib import Path

import requests
from confluent_kafka import Consumer, TopicPartition

from .config import TOPIC_PREFIX

LOGGER = logging.getLogger(__name__)


def register_connector(connect_url: str, config_path: Path) -> str:
    spec = json.loads(Path(config_path).read_text())
    name = spec["name"]
    # PUT is idempotent: creates or updates the connector config.
    resp = requests.put(f"{connect_url}/connectors/{name}/config", json=spec["config"], timeout=30)
    resp.raise_for_status()
    deadline = time.time() + 120
    while time.time() < deadline:
        status = requests.get(f"{connect_url}/connectors/{name}/status", timeout=10)
        if status.ok:
            body = status.json()
            tasks = body.get("tasks", [])
            if body["connector"]["state"] == "RUNNING" and tasks and all(t["state"] == "RUNNING" for t in tasks):
                LOGGER.info("Connector %s RUNNING", name)
                return name
            if any(t["state"] == "FAILED" for t in tasks):
                raise RuntimeError(f"Connector task failed: {tasks}")
        time.sleep(2)
    raise TimeoutError(f"Connector {name} not RUNNING after 120s")


def topic_end_offsets(bootstrap: str, tables: list[str]) -> dict[str, int]:
    consumer = Consumer({"bootstrap.servers": bootstrap, "group.id": "olist-offset-probe",
                         "enable.auto.commit": False})
    try:
        out = {}
        for table in tables:
            topic = TOPIC_PREFIX + table
            meta = consumer.list_topics(topic, timeout=10)
            parts = meta.topics.get(topic)
            if parts is None or parts.error is not None:
                out[table] = 0
                continue
            total = 0
            for p in parts.partitions:
                _, high = consumer.get_watermark_offsets(TopicPartition(topic, p), timeout=10)
                total += max(high, 0)
            out[table] = total
        return out
    finally:
        consumer.close()


def wait_for_offsets(bootstrap: str, expected: dict[str, int], timeout_s: int = 600) -> dict[str, int]:
    """Wait until each topic's end offset reaches the expected event count."""
    deadline = time.time() + timeout_s
    while time.time() < deadline:
        offsets = topic_end_offsets(bootstrap, list(expected))
        if all(offsets[t] >= n for t, n in expected.items()):
            LOGGER.info("Topics reached expected offsets: %s", offsets)
            return offsets
        LOGGER.info("Waiting for events: %s / %s", offsets, expected)
        time.sleep(5)
    raise TimeoutError(f"Topics did not reach expected offsets {expected} in {timeout_s}s")
