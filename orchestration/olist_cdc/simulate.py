"""Apply a deterministic batch of synthetic OLTP changes to the Postgres source.

The base data is the real Olist dataset; the CHANGES below are synthetic and exist only
to exercise CDC end-to-end (insert, update, delete, schema-contract violation). They are
seeded, so the same seed on the same data always produces the same change set.

Scenario (default sizes):
  * deliver   200 orders currently 'shipped'                -> UPDATE orders
  * cancel     50 orders in created/approved/invoiced/processing -> UPDATE orders
  * relocate  300 customers to another real (zip, city, state) -> UPDATE customers (SCD2)
  * insert    100 new orders for existing customers, with 1-3 items (real product/seller/price
              combinations) and one payment each              -> INSERT orders/items/payments
  * delete     30 'unavailable' orders with their items/payments -> DELETE
  * violate     1 order with order_status='teleported' (not in the contract) -> dead letter
"""
from __future__ import annotations

import json
import logging
import random
from dataclasses import asdict, dataclass
from datetime import timedelta
from decimal import Decimal

import psycopg

LOGGER = logging.getLogger(__name__)


@dataclass(frozen=True)
class SimulationConfig:
    seed: int = 42
    n_deliver: int = 200
    n_cancel: int = 50
    n_relocate: int = 300
    n_new_orders: int = 100
    n_delete: int = 30


def _ids(cur, sql: str, params=()) -> list[str]:
    cur.execute(sql, params)
    return [r[0] for r in cur.fetchall()]


def _hex32(rng: random.Random) -> str:
    return f"{rng.getrandbits(128):032x}"


def apply_changes(dsn: str, cfg: SimulationConfig = SimulationConfig()) -> dict:
    rng = random.Random(cfg.seed)
    events: dict[str, dict[str, int]] = {}

    def bump(table: str, op: str, n: int) -> None:
        events.setdefault(table, {"c": 0, "u": 0, "d": 0})[op] += n

    with psycopg.connect(dsn, autocommit=False) as conn, conn.cursor() as cur:
        # --- 1. deliver shipped orders --------------------------------------------------
        shipped = _ids(cur, "SELECT order_id FROM olist.orders WHERE order_status='shipped' ORDER BY order_id")
        delivered = sorted(rng.sample(shipped, min(cfg.n_deliver, len(shipped))))
        cur.execute(
            """UPDATE olist.orders
               SET order_status = 'delivered',
                   order_delivered_customer_date =
                       COALESCE(order_delivered_carrier_date, order_approved_at, order_purchase_timestamp)
                       + interval '7 days'
               WHERE order_id = ANY(%s)""", (delivered,))
        assert cur.rowcount == len(delivered)
        bump("orders", "u", cur.rowcount)

        # --- 2. cancel open orders ------------------------------------------------------
        open_orders = _ids(cur, """SELECT order_id FROM olist.orders
                                   WHERE order_status IN ('created','approved','invoiced','processing')
                                   ORDER BY order_id""")
        canceled = sorted(rng.sample(open_orders, min(cfg.n_cancel, len(open_orders))))
        cur.execute("UPDATE olist.orders SET order_status='canceled' WHERE order_id = ANY(%s)", (canceled,))
        bump("orders", "u", cur.rowcount)

        # --- 3. relocate customers (slowly changing dimension) ------------------------
        cur.execute("""SELECT customer_id, customer_zip_code_prefix, customer_city, customer_state
                       FROM olist.customers ORDER BY customer_id""")
        customers = cur.fetchall()
        movers = rng.sample(customers, cfg.n_relocate)
        relocations = []
        for cid, zip_, city, state in sorted(movers):
            while True:  # donor location from another real customer, in a different state
                _, dzip, dcity, dstate = customers[rng.randrange(len(customers))]
                if dstate != state:
                    break
            cur.execute("""UPDATE olist.customers SET customer_zip_code_prefix=%s, customer_city=%s,
                           customer_state=%s WHERE customer_id=%s""", (dzip, dcity, dstate, cid))
            relocations.append({"customer_id": cid,
                                "old": {"zip": zip_, "city": city, "state": state},
                                "new": {"zip": dzip, "city": dcity, "state": dstate}})
        bump("customers", "u", len(relocations))

        # --- 4. new orders ------------------------------------------------------------
        cur.execute("SELECT max(order_purchase_timestamp) FROM olist.orders")
        base_ts = cur.fetchone()[0]
        cur.execute("""SELECT product_id, seller_id, price, freight_value FROM olist.order_items
                       ORDER BY order_id, order_item_id""")
        item_pool = cur.fetchall()
        buyers = rng.sample([c[0] for c in customers], cfg.n_new_orders)
        new_orders, n_items = [], 0
        for i, cid in enumerate(sorted(buyers)):
            oid = _hex32(rng)
            ts = base_ts + timedelta(hours=i + 1)
            cur.execute("""INSERT INTO olist.orders (order_id, customer_id, order_status,
                           order_purchase_timestamp, order_estimated_delivery_date)
                           VALUES (%s, %s, 'created', %s, %s)""", (oid, cid, ts, ts + timedelta(days=20)))
            total = Decimal("0")
            for seq in range(1, rng.randint(1, 3) + 1):
                pid, sid, price, freight = item_pool[rng.randrange(len(item_pool))]
                cur.execute("""INSERT INTO olist.order_items VALUES (%s, %s, %s, %s, %s, %s, %s)""",
                            (oid, seq, pid, sid, ts + timedelta(days=6), price, freight))
                total += price + freight
                n_items += 1
            cur.execute("INSERT INTO olist.order_payments VALUES (%s, 1, 'credit_card', 1, %s)", (oid, total))
            new_orders.append(oid)
        bump("orders", "c", len(new_orders))
        bump("order_items", "c", n_items)
        bump("order_payments", "c", len(new_orders))

        # --- 5. delete unavailable orders (children first) ------------------------------
        unavailable = _ids(cur, "SELECT order_id FROM olist.orders WHERE order_status='unavailable' ORDER BY order_id")
        deleted = sorted(rng.sample(unavailable, min(cfg.n_delete, len(unavailable))))
        cur.execute("DELETE FROM olist.order_payments WHERE order_id = ANY(%s)", (deleted,))
        bump("order_payments", "d", cur.rowcount)
        cur.execute("DELETE FROM olist.order_items WHERE order_id = ANY(%s)", (deleted,))
        bump("order_items", "d", cur.rowcount)
        cur.execute("DELETE FROM olist.orders WHERE order_id = ANY(%s)", (deleted,))
        bump("orders", "d", cur.rowcount)

        # --- 6. one contract violation --------------------------------------------------
        bad_id = _hex32(rng)
        cur.execute("""INSERT INTO olist.orders (order_id, customer_id, order_status,
                       order_purchase_timestamp, order_estimated_delivery_date)
                       VALUES (%s, %s, 'teleported', %s, %s)""",
                    (bad_id, customers[0][0], base_ts, base_ts + timedelta(days=20)))

        manifest = {
            "config": asdict(cfg),
            "orders_delivered": delivered,
            "orders_canceled": canceled,
            "customers_relocated": relocations,
            "orders_inserted": new_orders,
            "order_items_inserted": n_items,
            "orders_deleted": deleted,
            "contract_violation": {"table": "orders", "order_id": bad_id, "order_status": "teleported"},
            "expected_valid_events": events,
            "expected_dead_letters": 1,
        }
        cur.execute("INSERT INTO ops.simulation_runs (seed, manifest) VALUES (%s, %s) RETURNING run_id",
                    (cfg.seed, json.dumps(manifest)))
        manifest["run_id"] = cur.fetchone()[0]
        conn.commit()
    LOGGER.info("Applied simulation run %s: %s", manifest["run_id"], events)
    return manifest


def latest_manifest(dsn: str) -> dict | None:
    with psycopg.connect(dsn) as conn, conn.cursor() as cur:
        cur.execute("SELECT run_id, manifest FROM ops.simulation_runs ORDER BY run_id DESC LIMIT 1")
        row = cur.fetchone()
    if not row:
        return None
    manifest = row[1]
    manifest["run_id"] = row[0]
    return manifest
