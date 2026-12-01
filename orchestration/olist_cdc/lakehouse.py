"""Iceberg catalog / object-store helpers."""
from __future__ import annotations

import logging

import boto3
from botocore.exceptions import ClientError
from pyiceberg.catalog import Catalog, load_catalog
from pyiceberg.exceptions import NamespaceAlreadyExistsError

from . import config

LOGGER = logging.getLogger(__name__)


def ensure_bucket(bucket: str = config.WAREHOUSE_BUCKET) -> None:
    s3 = boto3.client("s3", endpoint_url=config.S3_ENDPOINT,
                      aws_access_key_id=config.S3_ACCESS_KEY,
                      aws_secret_access_key=config.S3_SECRET_KEY, region_name="us-east-1")
    try:
        s3.head_bucket(Bucket=bucket)
    except ClientError:
        s3.create_bucket(Bucket=bucket)
        LOGGER.info("Created bucket %s", bucket)


def get_catalog() -> Catalog:
    return load_catalog(
        "lakehouse",
        **{
            "type": "rest",
            "uri": config.ICEBERG_CATALOG_URI,
            "s3.endpoint": config.S3_ENDPOINT,
            "s3.access-key-id": config.S3_ACCESS_KEY,
            "s3.secret-access-key": config.S3_SECRET_KEY,
            "s3.region": "us-east-1",
        },
    )


def ensure_namespace(catalog: Catalog, namespace: str) -> None:
    try:
        catalog.create_namespace(namespace)
    except NamespaceAlreadyExistsError:
        pass
