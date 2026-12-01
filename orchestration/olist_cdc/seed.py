"""Load the Olist CSVs into the Postgres source database (the OLTP side of CDC)."""
from __future__ import annotations

import csv
import logging
from pathlib import Path

import psycopg

from .config import TABLES

LOGGER = logging.getLogger(__name__)


def _header(path: Path) -> list[str]:
    with open(path, encoding="utf-8", newline="") as handle:
        return next(csv.reader(handle))


def seed_postgres(dsn: str, files: dict[str, str]) -> dict[str, int]:
    """Bulk-load each CSV with COPY. Idempotent: skips if the tables already hold data."""
    counts: dict[str, int] = {}
    with psycopg.connect(dsn, autocommit=False) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT count(*) FROM olist.customers")
            already = cur.fetchone()[0] > 0
            if already:
                LOGGER.info("Source tables already seeded; skipping COPY")
            for table in TABLES:
                path = Path(files[table])
                if not already:
                    cols = ", ".join(_header(path))
                    with open(path, "rb") as handle, cur.copy(
                        f"COPY olist.{table} ({cols}) FROM STDIN WITH (FORMAT csv, HEADER true)"
                    ) as copy:
                        while chunk := handle.read(1 << 20):
                            copy.write(chunk)
                cur.execute(f"SELECT count(*) FROM olist.{table}")
                counts[table] = cur.fetchone()[0]
                LOGGER.info("olist.%s rows=%d", table, counts[table])
        conn.commit()
    return counts


def source_counts(dsn: str) -> dict[str, int]:
    with psycopg.connect(dsn) as conn, conn.cursor() as cur:
        out = {}
        for table in TABLES:
            cur.execute(f"SELECT count(*) FROM olist.{table}")
            out[table] = cur.fetchone()[0]
        return out
