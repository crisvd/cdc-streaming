"""A reproducible OLTP workload against Postgres, with the awkward cases a CDC pipeline must survive:
multi-row transactions, rollbacks (must never appear downstream), deletes, primary-key updates, TOASTed text that an
update does not touch, quotes/unicode/brackets in text, NULLs, late corrections to old orders, and a column added mid-stream."""
from __future__ import annotations

import random
from datetime import datetime, timedelta

SCHEMA = """
DROP TABLE IF EXISTS orders; DROP TABLE IF EXISTS customers;
CREATE TABLE customers (id integer PRIMARY KEY, name text, segment text);
CREATE TABLE orders (id bigint PRIMARY KEY, customer_id integer, status text, amount numeric(12,2), order_ts timestamp, note text);
"""

NAMES = ["Ana", "O'Brien", "María José", "Zoë [VIP]", "Pérez:Soto", "李雷", "a  b", "x'y''z", "new-tuple: x", ""]
SEGMENTS = ["SMB", "Enterprise", "Consumer"]
STATUSES = ["pending", "paid", "shipped", "cancelled"]


class Workload:
    def __init__(self, dsn: str, seed: int = 1, start: datetime = datetime(2026, 1, 1)):
        import psycopg
        self.con = psycopg.connect(dsn, autocommit=False)
        self.rnd = random.Random(seed)
        self.clock = start
        self.customers: list[int] = []
        self.orders: list[int] = []
        self.next_customer = 1
        self.next_order = 1
        self.committed = 0
        self.rolled_back = 0
        self.column_added = False

    def init_schema(self) -> None:
        with self.con.transaction():
            self.con.execute(SCHEMA)

    def add_column(self) -> None:
        with self.con.transaction():
            self.con.execute("ALTER TABLE customers ADD COLUMN email text")
        self.column_added = True

    def _tick(self) -> datetime:
        self.clock += timedelta(seconds=self.rnd.randint(1, 40))
        return self.clock

    def step(self) -> None:
        r, rnd, con = self.rnd, self.rnd, self.con
        roll = rnd.random() < 0.05
        did = True   # does this transaction write anything? (an empty one leaves no trace in the WAL)
        with con.transaction(force_rollback=roll):
            kind = rnd.choices(["new_customer", "new_orders", "progress", "correct_amount", "delete_order", "rename_key", "touch_note", "late_order"],
                               [8, 30, 30, 8, 5, 1, 10, 8])[0]
            if kind == "new_customer" or not self.customers:
                cid = self.next_customer; self.next_customer += 1
                if self.column_added:
                    con.execute("INSERT INTO customers VALUES (%s,%s,%s,%s)", (cid, rnd.choice(NAMES), rnd.choice(SEGMENTS), f"c{cid}@example.test"))
                else:
                    con.execute("INSERT INTO customers VALUES (%s,%s,%s)", (cid, rnd.choice(NAMES), rnd.choice(SEGMENTS)))
                if not roll:
                    self.customers.append(cid)
            elif kind in ("new_orders", "late_order"):
                for _ in range(rnd.randint(1, 4)):
                    oid = self.next_order; self.next_order += 1
                    ts = self._tick() if kind == "new_orders" else self.clock - timedelta(seconds=rnd.randint(900, 7200))
                    note = rnd.choice([None, "gift", "".join(rnd.choice("0123456789abcdef") for _ in range(4000))])   # 4000 hex chars: TOASTed
                    con.execute("INSERT INTO orders VALUES (%s,%s,%s,%s,%s,%s)",
                                (oid, rnd.choice(self.customers), "pending", round(rnd.uniform(5, 900), 2), ts, note))
                    if not roll:
                        self.orders.append(oid)
            elif not self.orders:
                did = False
            else:
                oid = rnd.choice(self.orders)
                if kind == "progress":
                    con.execute("UPDATE orders SET status = %s WHERE id = %s", (rnd.choice(STATUSES), oid))
                elif kind == "correct_amount":
                    con.execute("UPDATE orders SET amount = %s WHERE id = %s", (round(rnd.uniform(5, 900), 2), oid))
                elif kind == "touch_note":
                    con.execute("UPDATE orders SET status = 'paid' WHERE id = %s", (oid,))      # note (TOAST) untouched -> not sent
                elif kind == "delete_order":
                    con.execute("DELETE FROM orders WHERE id = %s", (oid,))
                    if not roll:
                        self.orders.remove(oid)
                elif kind == "rename_key" and self.customers:
                    cid = rnd.choice(self.customers)
                    new = 1_000_000 + cid
                    did = new not in self.customers
                    if did:
                        con.execute("UPDATE customers SET id = %s WHERE id = %s", (new, cid))
                        if not roll:
                            self.customers[self.customers.index(cid)] = new
        if not did:
            return
        if roll:
            self.rolled_back += 1
        else:
            self.committed += 1

    def run(self, n: int) -> None:
        for _ in range(n):
            self.step()

    def close(self) -> None:
        self.con.close()
