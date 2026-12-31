"""The consumer loop and the operations around it (snapshot, resync, verification)."""
from __future__ import annotations

from dataclasses import dataclass, field

import duckdb

from .events import Txn
from .sink import ApplyError, DuckSink


class Crash(RuntimeError):
    """Raised by fault injection to simulate the consumer process dying at a chosen point."""


@dataclass
class Faults:
    crash_after_apply_txn: int | None = None        # die after the Nth transaction committed in the sink, before confirming
    crash_mid_apply_change: tuple[int, int] | None = None   # (txn index, change index): die inside a transaction
    _seen: int = field(default=0, repr=False)


@dataclass
class RunStats:
    txns: int = 0
    skipped: int = 0
    changes: int = 0
    batches: int = 0


def run(source, sink: DuckSink, batch: int = 1000, max_batches: int | None = None, faults: Faults | None = None) -> RunStats:
    """Drain the source. The source is confirmed only AFTER the sink committed (at-least-once delivery)."""
    st = RunStats()
    f = faults or Faults()
    while max_batches is None or st.batches < max_batches:
        txns = source.peek(batch)
        if not txns:
            break
        st.batches += 1
        for t in txns:
            hook = None
            if f.crash_mid_apply_change and f._seen == f.crash_mid_apply_change[0]:
                at = f.crash_mid_apply_change[1]

                def hook(i, at=at):
                    if i == at:
                        raise Crash("died inside a transaction")
            applied = sink.apply(t, crash_hook=hook)
            if applied:
                st.txns += 1
                st.changes += len(t.changes)
                f._seen += 1
                if f.crash_after_apply_txn is not None and f._seen >= f.crash_after_apply_txn:
                    raise Crash("died after commit, before confirming to the source")
            else:
                st.skipped += 1
        source.advance(txns[-1].commit_lsn)
    return st


def quarantine_next(source, sink: DuckSink, reason: str) -> Txn | None:
    """Operator decision: apply the next batch up to the first transaction that fails, record that one and move past it.
    Returns it, or None when nothing in the batch failed (a healthy transaction is never skipped)."""
    txns = source.peek()
    for t in txns:
        try:
            sink.apply(t)
        except (ApplyError, duckdb.Error) as e:
            sink.quarantine(t, f"{reason} ({e})")
            source.advance(t.commit_lsn)
            return t
    if txns:
        source.advance(txns[-1].commit_lsn)
    return None


def snapshot(pg_dsn: str, sink: DuckSink, tables: list[str]) -> int:
    """Initial load. The slot must already exist (created BEFORE this call), so every change after the slot's
    consistent point is retained. The snapshot may already contain some of those changes: replaying them is harmless
    because applying a change is idempotent per key and the final state per key is decided by its last change (the one
    case that stops instead is in docs/DECISIONS.md, 5). One sink transaction: a failure leaves the old replica in place."""
    import psycopg
    n = 0
    sink.con.execute("BEGIN")
    try:
        with psycopg.connect(pg_dsn) as con:
            con.execute("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
            for t in tables:
                types = dict(con.execute("""SELECT attname, format_type(atttypid, NULL) FROM pg_attribute
                                            WHERE attrelid = %s::regclass AND attnum > 0 AND NOT attisdropped ORDER BY attnum""", (t,)))
                cols = list(types)
                sink.add_missing_columns(sink.specs[t], cols, types)
                sink.con.execute(f"DELETE FROM {t}")
                for row in con.execute(f"SELECT {', '.join(cols)} FROM {t}"):
                    sink.con.execute(f"INSERT OR REPLACE INTO {t} ({', '.join(cols)}) VALUES ({', '.join('?' for _ in cols)})", list(row))
                    n += 1
            con.execute("COMMIT")
        if sink.agg:
            rebuild_aggregate(sink)
        sink.con.execute("COMMIT")
    except BaseException:
        sink.con.execute("ROLLBACK")
        sink._cols.clear()
        raise
    return n


def rebuild_aggregate(sink: DuckSink) -> None:
    """Recompute the aggregate from the replica (after a snapshot, or as the reference in tests)."""
    a, c = sink.agg, sink.con
    c.execute("DELETE FROM agg_window")
    c.execute(f"""INSERT INTO agg_window SELECT CAST(epoch({a.time_col}) AS BIGINT) // {a.window_s} * {a.window_s} AS ws, {a.group_col},
                   COUNT(*), SUM({a.amount_col}) FROM {a.table} WHERE {a.time_col} IS NOT NULL GROUP BY 1, 2""")


def recompute_aggregate(sink: DuckSink) -> dict[tuple, tuple]:
    """What the aggregate SHOULD be, computed from the replica by a batch query."""
    a = sink.agg
    rows = sink.con.execute(f"""SELECT CAST(epoch({a.time_col}) AS BIGINT) // {a.window_s} * {a.window_s} AS ws, {a.group_col},
                   COUNT(*), SUM({a.amount_col}) FROM {a.table} WHERE {a.time_col} IS NOT NULL GROUP BY 1, 2""").fetchall()
    return {(r[0], r[1]): (r[2], r[3]) for r in rows}
