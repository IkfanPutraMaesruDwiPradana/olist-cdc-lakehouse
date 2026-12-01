"""Connection settings. Defaults match docker-compose.yml; override with env vars."""
from __future__ import annotations

import os
from pathlib import Path

PROJECT_ROOT = Path(os.getenv("OLIST_PROJECT_ROOT", Path(__file__).resolve().parents[2]))
CONTRACT_PATH = Path(os.getenv("OLIST_CONTRACT_PATH", PROJECT_ROOT / "contracts" / "olist_cdc.yml"))
CONNECTOR_PATH = PROJECT_ROOT / "infra" / "debezium" / "olist-connector.json"
DBT_PROJECT_DIR = Path(os.getenv("OLIST_DBT_DIR", PROJECT_ROOT / "dbt"))

DATA_DIR = Path(os.getenv("OLIST_DATA_DIR", "/data"))
RAW_DIR = DATA_DIR / "raw"
REPORT_DIR = Path(os.getenv("OLIST_REPORT_DIR", "/reports"))

PG_DSN = os.getenv("OLIST_PG_DSN", "postgresql://olist:olist@postgres:5432/olist")
KAFKA_BOOTSTRAP = os.getenv("OLIST_KAFKA_BOOTSTRAP", "redpanda:9092")
CONNECT_URL = os.getenv("OLIST_CONNECT_URL", "http://connect:8083")
TOPIC_PREFIX = "olist.olist."

ICEBERG_CATALOG_URI = os.getenv("OLIST_ICEBERG_URI", "http://iceberg-rest:8181")
S3_ENDPOINT = os.getenv("OLIST_S3_ENDPOINT", "http://seaweedfs:8333")
S3_ACCESS_KEY = os.getenv("AWS_ACCESS_KEY_ID", "lakehouse")
S3_SECRET_KEY = os.getenv("AWS_SECRET_ACCESS_KEY", "lakehouse-secret")
WAREHOUSE_BUCKET = "warehouse"
BRONZE_NAMESPACE = "bronze"

TRINO_HOST = os.getenv("OLIST_TRINO_HOST", "trino")
TRINO_PORT = int(os.getenv("OLIST_TRINO_PORT", "8080"))

# Source tables captured by CDC, in foreign-key-safe load order.
TABLES = ["customers", "sellers", "products", "orders", "order_items", "order_payments"]
