"""Sink, consumer loop and incremental aggregate: no database needed (FakeSource), failure injection included."""
import os
import random
import tempfile
import unittest
from unittest import mock
from datetime import datetime, timedelta, timezone
from decimal import Decimal

from cdcstream.events import Change, Txn
from cdcstream.pipeline import Crash, Faults, quarantine_next, recompute_aggregate, run, snapshot
from cdcstream.sink import ApplyError, DuckSink
from cdcstream.source import FakeSource

T0 = datetime(2026, 1, 1)
T0_EPOCH = int(T0.replace(tzinfo=timezone.utc).timestamp())


def ins(table, **row):
    return Change(table, "I", row)


def upd(table, old_key=None, unchanged=(), **row):
    return Change(table, "U", row, old_key, frozenset(unchanged))


def dele(table, **key):
    return Change(table, "D", key)


def order(i, status="pending", amount="10.00", ts=T0, cust=1, note=None):
    return dict(id=i, customer_id=cust, status=status, amount=Decimal(amount), order_ts=ts, note=note)


def txns(*groups):
    return [Txn(xid=i + 1, commit_lsn=(i + 1) * 100, changes=list(g)) for i, g in enumerate(groups)]


def state(sink):
    return {"customers": sink.rows("customers"), "orders": sink.rows("orders"), "agg": sink.aggregate()}


class Apply(unittest.TestCase):
    def test_insert_update_delete(self):
        s = DuckSink()
        for t in txns([ins("customers", id=1, name="Ana", segment="SMB")],
                      [ins("orders", **order(1)), ins("orders", **order(2))],
                      [upd("orders", id=1, status="paid")],
                      [dele("orders", id=2)]):
            s.apply(t)
        self.assertEqual([(r["id"], r["status"]) for r in s.rows("orders")], [(1, "paid")])
        self.assertEqual(s.counters(), (4, 5))

    def test_primary_key_update_moves_the_row(self):
        s = DuckSink()
        s.apply(txns([ins("customers", id=1, name="Ana", segment="SMB")])[0])
        s.apply(Txn(2, 200, [upd("customers", old_key={"id": 1}, id=1000001, name="Ana", segment="SMB")]))
        self.assertEqual([r["id"] for r in s.rows("customers")], [1000001])

    def test_unchanged_toast_column_keeps_the_stored_value(self):
        s = DuckSink()
        s.apply(Txn(1, 100, [ins("orders", **order(1, note="x" * 5000))]))
        s.apply(Txn(2, 200, [upd("orders", unchanged=("note",), id=1, status="paid")]))
        r = s.rows("orders")[0]
        self.assertEqual((r["status"], len(r["note"])), ("paid", 5000))

    def test_unchanged_column_for_a_row_we_never_saw_fails_closed_and_leaves_no_trace(self):
        s = DuckSink()
        s.apply(Txn(1, 100, [ins("orders", **order(1))]))
        before = state(s)
        with self.assertRaises(ApplyError):
            s.apply(Txn(2, 200, [ins("orders", **order(2)), upd("orders", unchanged=("note",), id=99, status="paid")]))
        self.assertEqual(state(s), before, "the insert of order 2 in the same transaction must have been rolled back")
        self.assertEqual(s.checkpoint(), 100)

    def test_unknown_table_fails_closed(self):
        s = DuckSink()
        with self.assertRaises(ApplyError):
            s.apply(Txn(1, 100, [Change("payments", "I", {"id": 1})]))

    def test_additive_schema_change_is_followed(self):
        s = DuckSink()
        s.apply(Txn(1, 100, [ins("customers", id=1, name="Ana", segment="SMB")]))
        s.apply(Txn(2, 200, [Change("customers", "I", {"id": 2, "name": "Bo", "segment": "SMB", "email": "b@x.test"}, types={"email": "text"})]))
        rows = s.rows("customers")
        self.assertEqual([(r["id"], r["email"]) for r in rows], [(1, None), (2, "b@x.test")])

    def test_a_rolled_back_alter_table_does_not_poison_the_cache(self):
        s = DuckSink()
        bad = Txn(1, 100, [Change("customers", "I", {"id": 1, "name": "a", "segment": "s", "extra": 1}, types={"extra": "integer"}),
                           Change("payments", "I", {"id": 1})])
        with self.assertRaises(ApplyError):
            s.apply(bad)
        good = Txn(2, 200, [Change("customers", "I", {"id": 1, "name": "a", "segment": "s", "extra": 1}, types={"extra": "integer"})])
        s.apply(good)
        self.assertEqual(s.rows("customers")[0]["extra"], 1)


class Idempotence(unittest.TestCase):
    def test_redelivery_changes_nothing(self):
        s = DuckSink()
        ts = txns([ins("orders", **order(1))], [upd("orders", id=1, status="paid")], [dele("orders", id=1)])
        for t in ts:
            s.apply(t)
        snap, counters = state(s), s.counters()
        for t in ts + ts:
            self.assertFalse(s.apply(t))
        self.assertEqual((state(s), s.counters()), (snap, counters))

    def test_peek_that_redelivers_is_absorbed_by_the_checkpoint(self):
        ts = txns(*[[ins("orders", **order(i))] for i in range(1, 11)])
        src = FakeSource(ts)
        s = DuckSink()
        run(src, s, batch=3, max_batches=2)
        src.redeliver_last = 4
        st = run(src, s, batch=3)
        self.assertEqual(len(s.rows("orders")), 10)
        self.assertGreater(st.skipped, 0)
        self.assertEqual(s.counters()[0], 10)

    def test_crash_after_commit_before_confirm_then_restart_is_exact(self):
        rnd = random.Random(7)
        groups = [[ins("orders", **order(i, amount=f"{rnd.randint(1, 99)}.00", ts=T0 + timedelta(minutes=i)))] for i in range(1, 40)]
        groups += [[upd("orders", id=rnd.randint(1, 39), status="paid")] for _ in range(30)]
        ts = txns(*groups)
        reference = DuckSink()
        for t in ts:
            reference.apply(t)
        path = os.path.join(tempfile.mkdtemp(), "replica.duckdb")
        src = FakeSource(ts)
        crashes = 0
        for crash_at in (5, 17, 3, 25):                 # the consumer dies four times, always after a commit
            sink = DuckSink(path)
            try:
                run(src, sink, batch=10, faults=Faults(crash_after_apply_txn=crash_at))
            except Crash:
                crashes += 1
            finally:
                sink.close()
        sink = DuckSink(path)
        run(src, sink, batch=10)
        self.assertEqual(crashes, 4)
        self.assertEqual(state(sink), state(reference))
        self.assertEqual(sink.counters(), reference.counters())

    def test_crash_in_the_middle_of_a_transaction_leaves_nothing_behind(self):
        ts = txns([ins("orders", **order(1)), ins("orders", **order(2)), ins("orders", **order(3))])
        path = os.path.join(tempfile.mkdtemp(), "r.duckdb")
        sink = DuckSink(path)
        with self.assertRaises(Crash):
            run(FakeSource(ts), sink, faults=Faults(crash_mid_apply_change=(0, 2)))
        self.assertEqual(sink.rows("orders"), [])
        self.assertEqual(sink.counters(), (0, 0))
        sink.close()
        sink = DuckSink(path)
        run(FakeSource(ts), sink)
        self.assertEqual(len(sink.rows("orders")), 3)

    def test_source_is_confirmed_only_after_the_sink_committed(self):
        src = FakeSource(txns([ins("orders", **order(1))], [ins("orders", **order(2))]))
        with self.assertRaises(Crash):
            run(src, DuckSink(), faults=Faults(crash_after_apply_txn=1))
        self.assertEqual(src.confirmed, 0, "a crash before the confirmation must leave the source un-advanced")

    def test_quarantine_moves_past_a_poison_transaction_and_records_it(self):
        s = DuckSink()
        poison = Txn(1, 100, [Change("payments", "I", {"id": 1})])
        with self.assertRaises(ApplyError):
            s.apply(poison)
        s.quarantine(poison, "unknown table payments")
        s.apply(Txn(2, 200, [ins("orders", **order(1))]))
        self.assertEqual(len(s.rows("orders")), 1)
        self.assertEqual(s.con.execute("SELECT count(*) FROM _cdc_dlq").fetchone()[0], 1)

    def test_quarantine_next_applies_the_healthy_ones_and_records_only_the_first_that_fails(self):
        src, s = FakeSource(txns([ins("orders", **order(1))], [Change("payments", "I", {"id": 1})], [ins("orders", **order(2))])), DuckSink()
        self.assertEqual(quarantine_next(src, s, "not replicated").commit_lsn, 200)
        self.assertEqual(src.confirmed, 200)
        run(src, s)
        self.assertEqual([r["id"] for r in s.rows("orders")], [1, 2])
        self.assertIn("not replicated", s.con.execute("SELECT reason FROM _cdc_dlq").fetchone()[0])
        self.assertIsNone(quarantine_next(src, s, "nothing left"))


class FakePg:
    """Just enough of a psycopg connection for snapshot(): the column list and the rows of each table."""
    def __init__(self, tables):
        self.tables = tables

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def execute(self, sql, params=None):
        if "pg_attribute" in sql:
            return list(self.tables[params[0]][0].items())
        table = sql.split()[-1]
        if table in self.tables:
            columns, rows = self.tables[table]
            cur = mock.MagicMock(description=[mock.Mock() for _ in columns])
            for d, name in zip(cur.description, columns):
                d.name = name
            cur.__iter__.return_value = iter(rows)
            return cur


class Snapshot(unittest.TestCase):
    ORDERS = ({"id": "bigint", "customer_id": "integer", "status": "text", "amount": "numeric", "order_ts": "timestamp without time zone", "note": "text"},
              [(1, 1, "paid", Decimal("10.00"), T0, None)])

    def replica(self):
        s = DuckSink()
        s.apply(Txn(1, 100, [ins("customers", id=1, name="Ana", segment="SMB"), ins("orders", **order(1))]))
        return s

    def test_a_column_added_while_the_slot_was_lost_is_added_to_the_replica(self):
        s = self.replica()
        pg = FakePg({"customers": ({"id": "integer", "name": "text", "segment": "text", "email": "text"}, [(1, "Ana", "SMB", "a@x.test")]),
                     "orders": self.ORDERS})
        with mock.patch("psycopg.connect", return_value=pg):
            self.assertEqual(snapshot("", s, ["customers", "orders"]), 2)
        self.assertEqual(s.rows("customers"), [{"id": 1, "name": "Ana", "segment": "SMB", "email": "a@x.test"}])
        self.assertEqual(s.aggregate(), recompute_aggregate(s))

    def test_a_snapshot_that_fails_leaves_the_old_replica_in_place(self):
        s = self.replica()
        before = state(s)
        pg = FakePg({"customers": ({"id": "integer", "name": "text", "segment": "text", "email": "text"}, [(1, "Bo", "SMB", None), ("not a number", "x", "y", None)]),
                     "orders": self.ORDERS})
        with mock.patch("psycopg.connect", return_value=pg), self.assertRaises(Exception):
            snapshot("", s, ["customers", "orders"])
        self.assertEqual(state(s), before)


class Aggregate(unittest.TestCase):
    def test_incremental_equals_recompute_after_every_transaction(self):
        for seed in range(25):
            with self.subTest(seed=seed):
                rnd = random.Random(seed)
                s, live, nxt = DuckSink(), {}, 1
                for i in range(1, 60):
                    ch = []
                    for _ in range(rnd.randint(1, 3)):
                        k = rnd.random()
                        if k < 0.45 or not live:
                            row = order(nxt, status=rnd.choice(["pending", "paid"]), amount=f"{rnd.randint(1, 500)}.{rnd.randint(0, 99):02d}",
                                        ts=T0 + timedelta(seconds=rnd.randint(0, 4000)))
                            live[nxt] = row
                            ch.append(ins("orders", **row))
                            nxt += 1
                        elif k < 0.70:
                            oid = rnd.choice(list(live))
                            st = rnd.choice(["pending", "paid", "shipped"])
                            live[oid] = {**live[oid], "status": st}
                            ch.append(upd("orders", id=oid, status=st))
                        elif k < 0.85:
                            oid = rnd.choice(list(live))
                            ts = T0 + timedelta(seconds=rnd.randint(0, 4000))
                            live[oid] = {**live[oid], "order_ts": ts}
                            ch.append(upd("orders", id=oid, order_ts=ts))   # moves between windows
                        else:
                            oid = rnd.choice(list(live))
                            del live[oid]
                            ch.append(dele("orders", id=oid))
                    s.apply(Txn(i, i * 100, ch))
                    self.assertEqual(s.aggregate(), recompute_aggregate(s))

    def test_emit_once_at_the_watermark_misses_late_corrections_that_the_incremental_aggregate_keeps(self):
        s = DuckSink()
        w = s.agg.window_s
        ws = T0_EPOCH // w * w
        s.apply(Txn(1, 100, [ins("orders", **order(1, "paid", "100.00", T0 + timedelta(seconds=10)))]))
        # event time moves far ahead: the first window closes and is emitted as final with revenue 100
        s.apply(Txn(2, 200, [ins("orders", **order(2, "paid", "5.00", T0 + timedelta(seconds=w * 10)))]))
        emitted = {(r[0], r[1]): r[3] for r in s.con.execute("SELECT * FROM agg_emitted").fetchall()}
        self.assertEqual(emitted[(ws, "paid")], Decimal("100.00"))
        # a late correction to the closed window
        s.apply(Txn(3, 300, [upd("orders", id=1, amount=Decimal("250.00"))]))
        corrections = s.con.execute("SELECT corrections_after_close FROM agg_meta").fetchone()[0]
        self.assertEqual(corrections, 2, "retract + add both land in a closed window")
        self.assertEqual(s.aggregate()[(ws, "paid")][1], Decimal("250.00"))
        emitted = {(r[0], r[1]): r[3] for r in s.con.execute("SELECT * FROM agg_emitted").fetchall()}
        self.assertEqual(emitted[(ws, "paid")], Decimal("100.00"), "the emitted-once value is now stale; the live aggregate is right")

    def test_deleting_the_only_order_of_a_window_zeroes_it(self):
        s = DuckSink()
        s.apply(Txn(1, 100, [ins("orders", **order(1, "paid", "10.00"))]))
        s.apply(Txn(2, 200, [dele("orders", id=1)]))
        self.assertEqual(s.aggregate(), {})


if __name__ == "__main__":
    unittest.main()
