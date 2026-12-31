from __future__ import annotations

import argparse
import os
import sys
import time

from .pipeline import quarantine_next, recompute_aggregate, run, snapshot
from .sink import DuckSink
from .source import PgSource
from .verify import verify_against_postgres
from .workload import Workload

DSN = os.environ.get("CDC_PG_DSN", "host=127.0.0.1 port=5435 dbname=cdc user=postgres password=cdc_dev connect_timeout=5")
REPLICA = os.environ.get("CDC_REPLICA", "work/replica.duckdb")
TABLES = ["customers", "orders"]


def _sink() -> DuckSink:
    os.makedirs(os.path.dirname(REPLICA) or ".", exist_ok=True)
    return DuckSink(REPLICA)


def setup(seed_steps: int, seed: int) -> None:
    """Fresh schema, some history, THEN the slot, THEN the snapshot (this order is the whole point)."""
    for p in (REPLICA, REPLICA + ".wal"):
        if os.path.exists(p):
            os.remove(p)
    w = Workload(DSN, seed=seed)
    w.init_schema()
    w.run(seed_steps)
    src = PgSource(DSN)
    src.drop_slot()
    point = src.create_slot()
    sink = _sink()
    n = snapshot(DSN, sink, TABLES)
    print(f"schema ready; {w.committed} committed transactions of history; slot created at LSN {point}; snapshot copied {n} rows")
    w.close()


def main(argv=None) -> int:
    p = argparse.ArgumentParser(prog="cdcstream")
    sub = p.add_subparsers(dest="cmd", required=True)
    s = sub.add_parser("setup"); s.add_argument("--seed-steps", type=int, default=200); s.add_argument("--seed", type=int, default=1)
    w = sub.add_parser("workload"); w.add_argument("--steps", type=int, default=500); w.add_argument("--seed", type=int, default=2)
    w.add_argument("--add-column", action="store_true", help="ALTER TABLE customers ADD COLUMN email before the workload")
    r = sub.add_parser("run"); r.add_argument("--batch", type=int, default=1000)
    sub.add_parser("verify")
    sub.add_parser("status")
    sub.add_parser("resync", help="drop and recreate the slot, re-snapshot (after a lost slot)")
    q = sub.add_parser("quarantine", help="record the transaction the consumer stops on and move past it (its changes are lost to the replica)")
    q.add_argument("--reason", required=True)
    e = sub.add_parser("evaluate"); e.add_argument("--report", default="reports/evaluation.md")
    a = p.parse_args(argv)

    if a.cmd == "setup":
        setup(a.seed_steps, a.seed)
    elif a.cmd == "workload":
        wl = Workload(DSN, seed=a.seed)
        # continue ids from what exists
        row = wl.con.execute("SELECT coalesce(max(id),0) FROM customers WHERE id < 1000000").fetchone()
        wl.next_customer = row[0] + 1
        wl.customers = [r[0] for r in wl.con.execute("SELECT id FROM customers").fetchall()]
        wl.next_order = wl.con.execute("SELECT coalesce(max(id),0) FROM orders").fetchone()[0] + 1
        wl.orders = [r[0] for r in wl.con.execute("SELECT id FROM orders").fetchall()]
        wl.con.rollback()
        if a.add_column:
            wl.add_column()
        wl.run(a.steps)
        print(f"{wl.committed} transactions committed, {wl.rolled_back} rolled back")
    elif a.cmd == "run":
        sink, src = _sink(), PgSource(DSN)
        t = time.perf_counter()
        st = run(src, sink, batch=a.batch)
        dt = time.perf_counter() - t
        print(f"applied {st.txns} transactions / {st.changes} changes in {dt:.2f}s ({st.changes / dt if dt else 0:.0f} changes/s); skipped (already applied) {st.skipped}")
    elif a.cmd == "verify":
        sink = _sink()
        diffs = verify_against_postgres(DSN, sink, TABLES)
        bad = False
        for d in diffs:
            print(f"{d.table}: source {d.source_rows} rows, replica {d.replica_rows} rows -> {'OK' if d.ok else 'DIFFERENT'}")
            if not d.ok:
                bad = True
                print(f"   missing {d.missing[:5]} extra {d.extra[:5]} different {d.different[:5]}")
        agg_ok = sink.aggregate() == recompute_aggregate(sink)
        print(f"aggregate equals a batch recompute from the replica: {agg_ok}")
        return 1 if bad or not agg_ok else 0
    elif a.cmd == "status":
        src, sink = PgSource(DSN), _sink()
        st = src.status()
        print(f"slot {src.slot}: active={st.active} wal_status={st.wal_status} retained={st.retained_bytes} B unconfirmed={st.unconfirmed_bytes} B")
        print(f"replica checkpoint LSN {sink.checkpoint()}; applied {sink.counters()[0]} transactions / {sink.counters()[1]} changes")
    elif a.cmd == "resync":
        src, sink = PgSource(DSN), _sink()
        src.drop_slot()
        point = src.create_slot()
        n = snapshot(DSN, sink, TABLES)
        print(f"new slot at LSN {point}; replica re-snapshotted ({n} rows). Now run `run` and `verify`.")
    elif a.cmd == "quarantine":
        t = quarantine_next(PgSource(DSN), _sink(), a.reason)
        print(f"transaction {t.xid} recorded in _cdc_dlq and skipped" if t else "no failing transaction in the next batch: nothing quarantined")
    elif a.cmd == "evaluate":
        from .evaluate import evaluate
        evaluate(a.report)
    return 0
