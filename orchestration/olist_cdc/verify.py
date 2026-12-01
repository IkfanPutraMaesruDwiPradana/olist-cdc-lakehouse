"""End-to-end verification: compare the lakehouse against the Postgres source of truth.

Every check queries real systems (Postgres + Trino over Iceberg) and the simulation
manifests stored in ops.simulation_runs. The report is written to REPORT_DIR/e2e_report.json
and the run fails if any check fails.
"""
from __future__ import annotations

import json
import logging
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path

import psycopg
import trino

from . import config
from .contract import Contract

LOGGER = logging.getLogger(__name__)


class Checker:
    def __init__(self) -> None:
        self.results: list[dict] = []

    def check(self, name: str, actual, expected) -> bool:
        ok = actual == expected
        self.results.append({"check": name, "ok": ok, "actual": actual, "expected": expected})
        (LOGGER.info if ok else LOGGER.error)("%s %s: actual=%s expected=%s",
                                              "PASS" if ok else "FAIL", name, actual, expected)
        return ok

    @property
    def failed(self) -> list[dict]:
        return [r for r in self.results if not r["ok"]]


def _jsonable(v):
    if isinstance(v, Decimal):
        return str(v)
    if isinstance(v, (set, frozenset)):
        return sorted(v)
    return v


def run_verification(report_dir: Path = config.REPORT_DIR) -> dict:
    contract = Contract.load(config.CONTRACT_PATH)
    tconn = trino.dbapi.connect(host=config.TRINO_HOST, port=config.TRINO_PORT, user="verify",
                                catalog="iceberg")
    tcur = tconn.cursor()

    def tq(sql: str, params=None):
        tcur.execute(sql, params) if params else tcur.execute(sql)
        return tcur.fetchall()

    c = Checker()
    with psycopg.connect(config.PG_DSN) as pg, pg.cursor() as cur:
        cur.execute("SELECT manifest FROM ops.simulation_runs ORDER BY run_id")
        manifests = [r[0] for r in cur.fetchall()]

        # ---- dead letters ---------------------------------------------------------------
        dlq = tq("SELECT source_table, event_value FROM bronze.dead_letter")
        c.check("dead_letter.count", len(dlq), sum(m["expected_dead_letters"] for m in manifests))
        dlq_keys: dict[str, set[tuple]] = {}
        for table, value in dlq:
            pk = contract.tables[table].primary_key
            ev = json.loads(value)
            dlq_keys.setdefault(table, set()).add(tuple(str(ev[k]) for k in pk))
        for m in manifests:
            viol = m["contract_violation"]
            c.check(f"dead_letter.contains[{viol['order_id']}]",
                    (viol["order_id"],) in dlq_keys.get("orders", set()), True)

        # ---- full key-set reconciliation, source vs silver ---------------------------------
        recon = {}
        for table in config.TABLES:
            pk = contract.tables[table].primary_key
            cols = ", ".join(pk)
            cur.execute(f"SELECT {cols} FROM olist.{table}")
            src = {tuple(str(v) for v in r) for r in cur.fetchall()}
            silver = {tuple(str(v) for v in r) for r in tq(f"SELECT {cols} FROM silver.stg_{table}")}
            expected = src - dlq_keys.get(table, set())   # quarantined rows are excluded by design
            recon[table] = {"source_rows": len(src), "silver_rows": len(silver),
                            "quarantined": len(src & dlq_keys.get(table, set()))}
            c.check(f"reconcile.{table}.row_count", len(silver), len(expected))
            c.check(f"reconcile.{table}.missing_keys", len(expected - silver), 0)
            c.check(f"reconcile.{table}.extra_keys", len(silver - expected), 0)

        # ---- value checksums ----------------------------------------------------------------
        cur.execute("SELECT sum(price), sum(freight_value) FROM olist.order_items")
        src_price, src_freight = cur.fetchone()
        sil_price, sil_freight = tq("SELECT sum(price), sum(freight_value) FROM silver.stg_order_items")[0]
        c.check("checksum.order_items.price", str(sil_price), str(src_price))
        c.check("checksum.order_items.freight_value", str(sil_freight), str(src_freight))
        cur.execute("SELECT sum(payment_value) FROM olist.order_payments")
        c.check("checksum.order_payments.payment_value",
                str(tq("SELECT sum(payment_value) FROM silver.stg_order_payments")[0][0]), str(cur.fetchone()[0]))
        cur.execute("SELECT order_status, count(*) FROM olist.orders GROUP BY 1")
        src_status = {k: v for k, v in cur.fetchall() if k != "teleported"}
        sil_status = dict(tq("SELECT order_status, count(*) FROM silver.stg_orders GROUP BY 1"))
        c.check("checksum.orders.status_distribution", sil_status, src_status)

    # ---- CDC event counts in bronze vs what the simulations applied -----------------------
    expected_events: dict[str, dict[str, int]] = {}
    for m in manifests:
        for table, ops in m["expected_valid_events"].items():
            for op, n in ops.items():
                expected_events.setdefault(table, {"c": 0, "u": 0, "d": 0})[op] += n
    for table in config.TABLES:
        got = dict(tq(f"SELECT _op, count(*) FROM bronze.{table} WHERE _op IN ('c','u','d') GROUP BY 1"))
        exp = expected_events.get(table, {"c": 0, "u": 0, "d": 0})
        c.check(f"bronze.{table}.change_events", {k: got.get(k, 0) for k in "cud"}, exp)

    # ---- SCD Type 2: customers -----------------------------------------------------------
    relocated = {}
    for m in manifests:
        for r in m["customers_relocated"]:
            relocated.setdefault(r["customer_id"], []).append(r)
    multi = tq("""SELECT customer_id, count(*) FROM snapshots.snp_customers
                  GROUP BY 1 HAVING count(*) > 1""")
    c.check("scd2.customers.keys_with_history", len(multi), len(relocated))
    c.check("scd2.customers.history_keys_match_relocations", {k for k, _ in multi} == set(relocated), True)
    rows = tq("""SELECT customer_id, customer_state, customer_city, dbt_valid_to IS NULL
                 FROM snapshots.snp_customers WHERE customer_id IN (
                     SELECT customer_id FROM snapshots.snp_customers GROUP BY 1 HAVING count(*) > 1)
                 ORDER BY customer_id, dbt_valid_from""")
    by_cust: dict[str, list] = {}
    for cid, state, city, current in rows:
        by_cust.setdefault(cid, []).append((state, city, current))
    mismatches = 0
    for cid, moves in relocated.items():
        versions = by_cust.get(cid, [])
        expected_versions = [(moves[0]["old"]["state"], moves[0]["old"]["city"], False)]
        expected_versions += [(mv["new"]["state"], mv["new"]["city"], False) for mv in moves]
        expected_versions[-1] = (*expected_versions[-1][:2], True)
        mismatches += versions != expected_versions
    c.check("scd2.customers.version_values_match_manifest", mismatches, 0)
    c.check("scd2.customers.current_versions",
            tq("SELECT count(*) FROM snapshots.snp_customers WHERE dbt_valid_to IS NULL")[0][0],
            recon["customers"]["silver_rows"])

    # ---- SCD Type 2: orders ------------------------------------------------------------
    deleted = sorted({o for m in manifests for o in m["orders_deleted"]})
    delivered = sorted({o for m in manifests for o in m["orders_delivered"]})
    inserted = sorted({o for m in manifests for o in m["orders_inserted"]})

    def in_list(ids):
        return ", ".join(f"'{i}'" for i in ids) or "''"

    c.check("scd2.orders.deleted_have_no_current_version",
            tq(f"SELECT count(*) FROM snapshots.snp_orders WHERE order_id IN ({in_list(deleted)}) "
               "AND dbt_valid_to IS NULL")[0][0], 0)
    c.check("scd2.orders.deleted_keep_closed_history",
            tq(f"SELECT count(DISTINCT order_id) FROM snapshots.snp_orders WHERE order_id IN ({in_list(deleted)}) "
               "AND dbt_valid_to IS NOT NULL")[0][0], len(deleted))
    c.check("scd2.orders.delivered_transition_shipped_to_delivered",
            tq(f"""SELECT count(DISTINCT a.order_id) FROM snapshots.snp_orders a
                   JOIN snapshots.snp_orders b ON a.order_id = b.order_id AND a.dbt_valid_to = b.dbt_valid_from
                   WHERE a.order_id IN ({in_list(delivered)})
                     AND a.order_status = 'shipped' AND b.order_status = 'delivered' AND b.dbt_valid_to IS NULL""")[0][0],
            len(delivered))
    c.check("gold.fct_orders.inserted_orders_present",
            tq(f"SELECT count(*) FROM gold.fct_orders WHERE order_id IN ({in_list(inserted)}) "
               "AND item_count > 0 AND payment_value > 0")[0][0], len(inserted))
    c.check("gold.dim_customers_scd2.rows_equal_snapshot",
            tq("SELECT count(*) FROM gold.dim_customers_scd2")[0][0],
            tq("SELECT count(*) FROM snapshots.snp_customers")[0][0])

    bronze_counts = {t: tq(f"SELECT _op, count(*) FROM bronze.{t} GROUP BY 1") for t in config.TABLES}
    report = {
        "generated_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "contract_version": contract.version,
        "simulation_runs": len(manifests),
        "passed": not c.failed,
        "n_checks": len(c.results),
        "n_failed": len(c.failed),
        "reconciliation": recon,
        "bronze_events_by_op": {t: dict(sorted(v)) for t, v in bronze_counts.items()},
        "scd2": {
            "customers_snapshot_rows": tq("SELECT count(*) FROM snapshots.snp_customers")[0][0],
            "customers_with_history": len(multi),
            "orders_snapshot_rows": tq("SELECT count(*) FROM snapshots.snp_orders")[0][0],
            "orders_with_history": tq("SELECT count(*) FROM (SELECT order_id FROM snapshots.snp_orders "
                                      "GROUP BY 1 HAVING count(*) > 1)")[0][0],
        },
        "checks": [{k: _jsonable(v) for k, v in r.items()} for r in c.results],
    }
    report_dir.mkdir(parents=True, exist_ok=True)
    (report_dir / "e2e_report.json").write_text(json.dumps(report, indent=2, default=_jsonable))
    if c.failed:
        raise AssertionError(f"{len(c.failed)} of {len(c.results)} checks failed: "
                             + "; ".join(r["check"] for r in c.failed))
    LOGGER.info("All %d checks passed", len(c.results))
    return report
