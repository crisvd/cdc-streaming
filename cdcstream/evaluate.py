"""The measured claims of the README. Each experiment runs against a real Postgres with logical decoding and prints
numbers; `evaluate()` writes reports/evaluation.md and reports/evaluation.json. Nothing here is simulated except the
workload (a seeded random OLTP generator): the database, the replication slot and the decoding are the real thing."""
from __future__ import annotations

import json
import os
import random
import tempfile
import time
from decimal import Decimal
from pathlib import Path

from .cli import DSN, TABLES
from .pipeline import Crash, Faults, rebuild_aggregate, recompute_aggregate, run, snapshot
from .sink import DuckSink
from .source import PgSource, SourceError
from .verify import verify_against_postgres
from .workload import Workload


def _fresh(seed_steps: int, seed: int):
    w = Workload(DSN, seed=seed)
    w.init_schema()
    w.run(seed_steps)
    src = PgSource(DSN)
    src.drop_slot()
    src.create_slot()
    sink = DuckSink(os.path.join(tempfile.mkdtemp(), "replica.duckdb"))
    snapshot(DSN, sink, TABLES)
    return w, src, sink


def _converged(sink: DuckSink) -> tuple[bool, dict]:
    diffs = verify_against_postgres(DSN, sink, TABLES)
    return all(d.ok for d in diffs) and sink.aggregate() == recompute_aggregate(sink), {d.table: (d.source_rows, d.replica_rows) for d in diffs}


def e1_crashes(steps=4000) -> dict:
    w, src, sink = _fresh(200, 11)
    w.run(steps // 3)
    w.add_column()                       # additive schema change in the middle of the stream
    w.run(steps - steps // 3)
    rnd = random.Random(5)
    crashes = skipped = applied = 0
    path = sink.con.execute("PRAGMA database_list").fetchall()[0][2]
    sink.close()
    while True:
        sink = DuckSink(path)
        f = Faults(crash_after_apply_txn=rnd.randint(5, 80)) if rnd.random() < 0.8 else Faults(crash_mid_apply_change=(rnd.randint(0, 3), 1))
        try:
            st = run(src, sink, batch=200, faults=f)
            skipped += st.skipped
            applied += st.txns
            ok, sizes = _converged(sink)
            break
        except Crash:
            crashes += 1
        finally:
            try:
                sink.close()
            except Exception:  # noqa: BLE001
                pass
    sink = DuckSink(path)
    ok, sizes = _converged(sink)
    txns_applied, changes_applied = sink.counters()
    res = {"workload_steps": steps, "committed_txns": w.committed, "rolled_back_txns": w.rolled_back, "consumer_crashes": crashes,
           "replica_equals_source": ok, "rows": sizes, "txns_applied_by_sink": txns_applied, "changes_applied": changes_applied,
           "email_column_followed": "email" in {r[0] for r in sink.con.execute("SELECT column_name FROM information_schema.columns WHERE table_name='customers'").fetchall()}}
    w.close(); src.close(); sink.close()
    return res


def e2_throughput(steps=15000) -> dict:
    w, src, sink = _fresh(0, 21)
    t = time.perf_counter()
    w.run(steps)
    t_workload = time.perf_counter() - t
    t = time.perf_counter()
    st = run(src, sink, batch=2000)
    dt = time.perf_counter() - t
    ok, _ = _converged(sink)
    res = {"steps": steps, "changes": st.changes, "txns": st.txns, "seconds_to_drain": round(dt, 2),
           "changes_per_s": round(st.changes / dt), "workload_seconds": round(t_workload, 1), "converged": ok}
    w.close(); src.close(); sink.close()
    return res


def e3_lag(steps=6000) -> dict:
    w, src, sink = _fresh(100, 31)
    before = src.status()
    w.run(steps)                                  # the consumer is down
    during = src.status()
    t = time.perf_counter()
    st = run(src, sink, batch=2000)
    dt = time.perf_counter() - t
    src.con.execute("CHECKPOINT")
    after = src.status()
    res = {"steps_while_down": steps, "retained_wal_kb_before": round((before.retained_bytes or 0) / 1024),
           "retained_wal_kb_after_outage": round((during.retained_bytes or 0) / 1024),
           "unconfirmed_kb_after_outage": round((during.unconfirmed_bytes or 0) / 1024),
           "catch_up_seconds": round(dt, 2), "changes_replayed": st.changes,
           "retained_wal_kb_after_catch_up": round((after.retained_bytes or 0) / 1024)}
    w.close(); src.close(); sink.close()
    return res


def e4_slot_lost() -> dict:
    w, src, sink = _fresh(100, 41)
    src.con.execute("ALTER SYSTEM SET max_slot_wal_keep_size = '32MB'")
    src.con.execute("SELECT pg_reload_conf()")
    try:
        w.run(300)
        junk = src.con
        junk.execute("DROP TABLE IF EXISTS junk")
        junk.execute("CREATE TABLE junk (id serial, pad text)")
        for _ in range(8):                          # roughly 100+ MB of WAL, none of it for our tables
            junk.execute("INSERT INTO junk (pad) SELECT repeat(md5(random()::text), 40) FROM generate_series(1, 20000)")
            junk.execute("CHECKPOINT")
        st = src.status()
        lost = st.wal_status
        try:
            src.peek(10)
            read_error = None
        except SourceError as e:
            read_error = str(e)[:120]
        # recovery: re-snapshot
        src.drop_slot()
        src.create_slot()
        snapshot(DSN, sink, TABLES)
        run(src, sink, batch=1000)
        w.run(200)
        run(src, sink, batch=1000)
        ok, _ = _converged(sink)
        res = {"wal_status_after_outage": lost, "read_error": read_error, "recovered_by_resync": ok}
    finally:
        src.con.execute("ALTER SYSTEM RESET max_slot_wal_keep_size")
        src.con.execute("SELECT pg_reload_conf()")
        src.con.execute("DROP TABLE IF EXISTS junk")
    w.close(); src.close(); sink.close()
    return res


def e5_streaming() -> dict:
    w, src, sink = _fresh(50, 51)
    w.run(5000)
    run(src, sink, batch=1000)
    final = sink.aggregate()
    emitted = {(r[0], r[1]): (r[2], r[3]) for r in sink.con.execute("SELECT window_start, grp, n, revenue FROM agg_emitted").fetchall()}
    meta = sink.con.execute("SELECT corrections_after_close, changes_total FROM agg_meta").fetchone()
    wrong = [k for k in final if emitted.get(k) != final[k]]
    never = [k for k in final if k not in emitted]
    truth = sum((v[1] for v in final.values()), Decimal(0))
    seen = sum((v[1] for v in emitted.values()), Decimal(0))
    ok = final == recompute_aggregate(sink)
    res = {"changes": meta[1], "corrections_after_close": meta[0], "windows": len(final), "windows_emitted_once": len(emitted),
           "windows_whose_emitted_value_is_wrong_or_missing": len(wrong), "windows_never_emitted": len(never),
           "revenue_truth": str(truth), "revenue_seen_by_emit_once": str(seen),
           "revenue_error_pct": round(float((seen - truth) / truth * 100), 2) if truth else 0.0,
           "incremental_equals_recompute": ok}
    w.close(); src.close(); sink.close()
    return res


def evaluate(report: str = "reports/evaluation.md") -> dict:
    out: dict = {}
    for name, fn in (("e1_crashes", e1_crashes), ("e2_throughput", e2_throughput), ("e3_lag", e3_lag),
                     ("e4_slot_lost", e4_slot_lost), ("e5_streaming", e5_streaming)):
        t = time.perf_counter()
        out[name] = fn()
        print(f"{name}: {json.dumps(out[name], default=str)}  ({time.perf_counter() - t:.0f}s)", flush=True)
    Path(report).parent.mkdir(parents=True, exist_ok=True)
    Path(report).with_suffix(".json").write_text(json.dumps(out, indent=2, default=str), encoding="utf-8")
    Path(report).write_text(render(out), encoding="utf-8")
    return out


def render(o: dict) -> str:
    e1, e2, e3, e4, e5 = (o[k] for k in ("e1_crashes", "e2_throughput", "e3_lag", "e4_slot_lost", "e5_streaming"))
    return f"""# Evaluation (generated by `python -m cdcstream evaluate`; real Postgres 16, logical decoding, seeded workload)

## 1. Does the replica converge when the consumer keeps dying?
{e1['committed_txns']} committed transactions + {e1['rolled_back_txns']} rolled back, a column added mid-stream, the consumer killed {e1['consumer_crashes']} times
(80% after committing a transaction and before confirming it, 20% in the middle of one).
- replica equals source (row-by-row diff, both tables) and aggregate equals a batch recompute: **{e1['replica_equals_source']}**
- rows (source, replica): {e1['rows']}
- transactions applied by the sink: {e1['txns_applied_by_sink']} (the rolled-back ones never reach it)
- the new `email` column was followed by the replica: {e1['email_column_followed']}

## 2. Throughput (single consumer process, one SQL statement per change)
{e2['changes']} changes in {e2['txns']} transactions drained in {e2['seconds_to_drain']} s = **{e2['changes_per_s']} changes/s**. Converged: {e2['converged']}.
This is a laptop, a Python consumer and per-row SQL. It is not a throughput claim about CDC in general.

## 3. What a stopped consumer costs
While the consumer was down, {e3['steps_while_down']} workload steps ran. The slot retained {e3['retained_wal_kb_after_outage']} KB of WAL
(before: {e3['retained_wal_kb_before']} KB). Catching up replayed {e3['changes_replayed']} changes in {e3['catch_up_seconds']} s;
after a checkpoint the retained WAL fell to {e3['retained_wal_kb_after_catch_up']} KB. A stopped consumer makes the source keep WAL: on a busy
database that fills the disk, which is why the slot needs monitoring and `max_slot_wal_keep_size`.

## 4. A slot that was lost
With `max_slot_wal_keep_size = 32MB` and more WAL than that generated while the consumer was down: `wal_status = {e4['wal_status_after_outage']}`.
Reading the slot: `{e4['read_error']}`. Recovery by `resync` (drop slot, new slot, re-snapshot, replay): replica equals source = **{e4['recovered_by_resync']}**.

## 5. Streaming aggregate: retraction vs emit-once
Tumbling 5-minute windows of revenue per order status, with updates and deletes in the stream ({e5['changes']} changes).
- The incremental aggregate (retractions, one transaction with the replica) equals a batch recompute: **{e5['incremental_equals_recompute']}**
- {e5['corrections_after_close']} changes landed in a window that an append-only job would already have published as final.
- An emit-once-at-the-watermark job (10 min allowed lateness) would have published a wrong or missing value for **{e5['windows_whose_emitted_value_is_wrong_or_missing']} of {e5['windows']} windows**
  (never published: {e5['windows_never_emitted']}); total revenue seen {e5['revenue_seen_by_emit_once']} vs truth {e5['revenue_truth']} ({e5['revenue_error_pct']}%).
"""


if __name__ == "__main__":
    evaluate()
