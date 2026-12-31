"""Integration tests against a real Postgres with wal_level=logical (docker compose up -d, or the CI service).
They are skipped, loudly, when no such database is reachable."""
import os
import random
import tempfile
import unittest

from cdcstream.cli import DSN, TABLES
from cdcstream.events import lsn_to_int
from cdcstream.pipeline import Crash, Faults, recompute_aggregate, run, snapshot
from cdcstream.sink import DuckSink
from cdcstream.source import PgSource
from cdcstream.verify import verify_against_postgres
from cdcstream.workload import Workload, SCHEMA


def _reachable():
    try:
        import psycopg
        with psycopg.connect(DSN, connect_timeout=3) as c:
            lvl = c.execute("SHOW wal_level").fetchone()[0]
            return lvl == "logical", f"wal_level={lvl}"
    except Exception as e:  # noqa: BLE001
        return False, f"{type(e).__name__}: {str(e)[:60]}"


OK, WHY = _reachable()


@unittest.skipUnless(OK, f"no Postgres with logical decoding reachable ({WHY})")
class PostgresCdc(unittest.TestCase):
    def setUp(self):
        import psycopg
        self.con = psycopg.connect(DSN, autocommit=True)
        self.con.execute(SCHEMA)
        self.src = PgSource(DSN, slot="cdc_test_slot")
        self.src.drop_slot()
        self.src.create_slot()
        self.sink = DuckSink(os.path.join(tempfile.mkdtemp(), "r.duckdb"), slot="cdc_test_slot")

    def tearDown(self):
        self.src.drop_slot()
        self.src.close()
        self.con.close()

    def test_decoded_transactions_rollback_invisible_and_advance_consumes(self):
        self.con.execute("INSERT INTO customers VALUES (1, 'Ana', 'SMB')")
        with self.con.transaction():
            self.con.execute("INSERT INTO customers VALUES (2, 'Bo', 'SMB')")
            self.con.execute("UPDATE customers SET segment = 'Enterprise' WHERE id = 2")
        try:
            with self.con.transaction():
                self.con.execute("INSERT INTO customers VALUES (3, 'Never', 'SMB')")
                raise RuntimeError("abort")
        except RuntimeError:
            pass
        txns = self.src.peek(100)
        self.assertEqual([[c.op for c in t.changes] for t in txns], [["I"], ["I", "U"]])
        self.assertTrue(all(c.row["id"] != 3 for t in txns for c in t.changes), "a rolled-back transaction must not appear")
        again = self.src.peek(100)
        self.assertEqual([t.commit_lsn for t in txns], [t.commit_lsn for t in again], "peek does not consume")
        self.src.advance(txns[-1].commit_lsn)
        self.assertEqual(self.src.peek(100), [], "advance to the last commit LSN consumes everything up to it")

    def test_key_update_toast_and_nasty_text_survive_the_round_trip(self):
        nasty = "O'Brien [VIP]: new-tuple: x ''  李雷"
        self.con.execute("INSERT INTO customers VALUES (1, %s, 'SMB')", (nasty,))
        self.con.execute("INSERT INTO orders VALUES (1, 1, 'pending', 10.50, '2026-01-01 00:00:00', %s)", ("".join(random.Random(1).choice("0123456789abcdef") for _ in range(4000)),))
        self.con.execute("UPDATE orders SET status = 'paid' WHERE id = 1")        # note untouched: TOAST not sent
        self.con.execute("UPDATE customers SET id = 1000001 WHERE id = 1")        # primary key change
        run(self.src, self.sink)
        diffs = verify_against_postgres(DSN, self.sink, TABLES)
        self.assertTrue(all(d.ok for d in diffs), [d for d in diffs if not d.ok])
        self.assertEqual(self.sink.rows("customers")[0]["name"], nasty)
        self.assertEqual(len(self.sink.rows("orders")[0]["note"]), 4000)

    def test_changes_between_slot_creation_and_snapshot_are_replayed_harmlessly(self):
        # rows written AFTER the slot exists but BEFORE the snapshot is taken are in the snapshot AND in the slot
        self.con.execute("INSERT INTO customers VALUES (1, 'Ana', 'SMB')")
        self.con.execute("INSERT INTO orders VALUES (1, 1, 'pending', 10, '2026-01-01', NULL)")
        snapshot(DSN, self.sink, TABLES)
        self.con.execute("UPDATE orders SET status = 'paid', amount = 99 WHERE id = 1")
        self.con.execute("DELETE FROM customers WHERE id = 1")
        run(self.src, self.sink)
        diffs = verify_against_postgres(DSN, self.sink, TABLES)
        self.assertTrue(all(d.ok for d in diffs))
        self.assertEqual(self.sink.aggregate(), recompute_aggregate(self.sink))

    def test_snapshot_after_a_column_was_added_at_the_source(self):
        self.con.execute("INSERT INTO customers VALUES (1, 'Ana', 'SMB')")
        run(self.src, self.sink)
        self.con.execute("ALTER TABLE customers ADD COLUMN email text")
        self.con.execute("UPDATE customers SET email = 'a@x.test' WHERE id = 1")
        self.src.drop_slot()            # the slot is lost with the change still in it
        self.src.create_slot()
        snapshot(DSN, self.sink, TABLES)
        self.assertEqual(self.sink.rows("customers")[0]["email"], "a@x.test")
        self.assertTrue(all(d.ok for d in verify_against_postgres(DSN, self.sink, TABLES)))

    def test_workload_with_crashes_converges(self):
        w = Workload(DSN, seed=3)
        w.customers, w.orders = [], []
        w.run(700)
        w.add_column()
        w.run(300)
        rnd = random.Random(1)
        path = self.sink.con.execute("PRAGMA database_list").fetchall()[0][2]
        self.sink.close()
        crashes = 0
        while True:
            sink = DuckSink(path, slot="cdc_test_slot")
            try:
                run(self.src, sink, batch=100, faults=Faults(crash_after_apply_txn=rnd.randint(3, 40)))
                sink.close()
                break
            except Crash:
                crashes += 1
                sink.close()
        sink = DuckSink(path, slot="cdc_test_slot")
        diffs = verify_against_postgres(DSN, sink, TABLES)
        self.assertGreater(crashes, 2)
        self.assertTrue(all(d.ok for d in diffs), [d for d in diffs if not d.ok])
        self.assertEqual(sink.aggregate(), recompute_aggregate(sink))
        self.assertGreater(w.rolled_back, 0)
        self.assertEqual(sink.counters()[0], w.committed, "every committed transaction applied exactly once, no rolled-back one")
        sink.close()
        w.close()

    def _confirmed(self) -> int:
        """The slot's confirmed_flush_lsn as an integer: what the consumer has acknowledged."""
        r = self.con.execute("SELECT confirmed_flush_lsn FROM pg_replication_slots WHERE slot_name = 'cdc_test_slot'").fetchone()
        return lsn_to_int(r[0])

    def test_lag_is_visible_and_drains(self):
        """What 'drained' means: every transaction the slot can decode has been applied AND acknowledged.

        It is NOT 'lag_bytes() == 0', and not 'lag_bytes() shrinks below a fraction of its old value' either: lag_bytes counts all
        WAL after confirmed_flush_lsn, including catalog-only WAL that logical decoding never emits (autovacuum's auto-ANALYZE
        writes pg_class/pg_statistic after a burst of inserts). That WAL can land after the last decoded commit and then
        nothing ever moves confirmed_flush_lsn past it. See test_lag_counts_wal_the_consumer_will_never_receive."""
        for i in range(200):
            self.con.execute("INSERT INTO customers VALUES (%s, 'x', 'SMB')", (i + 1,))
        before = self.src.lag_bytes()
        self.assertGreater(before, 0)
        last_commit = self.src.peek(1000)[-1].commit_lsn
        self.assertGreater(last_commit, self._confirmed(), "the slot should hold something to deliver")
        run(self.src, self.sink)
        self.assertEqual(self.src.peek(), [], "transactions still pending after run()")
        self.assertGreaterEqual(self._confirmed(), last_commit, "run() did not acknowledge the last decoded commit")

    def test_lag_counts_wal_the_consumer_will_never_receive(self):
        """Deterministic version of the race that made the old 'lag == 0' assertion fail once: after the consumer is fully
        caught up, ANALYZE (what autovacuum does on its own after a burst of inserts) writes catalog WAL. Nothing is decodable,
        nothing is pending, the confirmed position cannot move, and lag_bytes stays above zero."""
        for i in range(50):
            self.con.execute("INSERT INTO customers VALUES (%s, 'x', 'SMB')", (i + 1,))
        run(self.src, self.sink)
        self.assertEqual(self.src.peek(), [])
        confirmed = self._confirmed()
        self.con.execute("ANALYZE customers")
        self.assertEqual(self.src.peek(), [], "catalog-only WAL must not show up as a transaction to apply")
        self.assertGreater(self.src.lag_bytes(), 0, "lag_bytes counts WAL that will never be delivered")
        run(self.src, self.sink)
        self.assertEqual(self._confirmed(), confirmed, "nothing decodable, so the confirmed position cannot advance")


if __name__ == "__main__":
    unittest.main()
