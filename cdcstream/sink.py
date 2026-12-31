"""The replica (DuckDB) and the incremental aggregate, updated in ONE transaction with the checkpoint.

Guarantees, and how each is obtained
  atomic per source transaction   BEGIN ... COMMIT around the whole Txn (replica rows + aggregate + checkpoint)
  idempotent / effectively-once   Txn with commit_lsn <= checkpoint is skipped, so redelivery changes nothing
  ordered                         the source returns transactions in commit order; a checkpoint never moves back
  fail closed                     a change the sink cannot apply (unknown table, update of a row it never saw with
                                  columns the server did not send) raises ApplyError and ROLLS BACK: no partial state
Schema evolution: a column that appears in events and not in the replica is added (additive change). Anything else
(drop, rename, type change) is NOT propagated automatically; see docs/DECISIONS.md.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

import duckdb

from .events import Change, Txn

PG_TO_DUCK = {
    "integer": "INTEGER", "bigint": "BIGINT", "smallint": "SMALLINT", "text": "VARCHAR", "character varying": "VARCHAR",
    "boolean": "BOOLEAN", "numeric": "DECIMAL(38,6)", "double precision": "DOUBLE", "real": "FLOAT", "date": "DATE",
    "timestamp without time zone": "TIMESTAMP", "timestamp with time zone": "TIMESTAMPTZ", "uuid": "UUID",
    "jsonb": "VARCHAR", "json": "VARCHAR",
}


class ApplyError(RuntimeError):
    pass


@dataclass(frozen=True)
class TableSpec:
    name: str
    pk: tuple[str, ...]
    ddl: str                      # column definitions for the replica table (without the primary key)


@dataclass(frozen=True)
class AggSpec:
    """Tumbling event-time windows over one table: SUM(amount) and COUNT per (window, status)."""
    table: str = "orders"
    time_col: str = "order_ts"
    group_col: str = "status"
    amount_col: str = "amount"
    window_s: int = 300
    allowed_lateness_s: int = 600


DEFAULT_TABLES = [
    TableSpec("customers", ("id",), "id INTEGER, name VARCHAR, segment VARCHAR"),
    TableSpec("orders", ("id",), "id BIGINT, customer_id INTEGER, status VARCHAR, amount DECIMAL(12,2), order_ts TIMESTAMP, note VARCHAR"),
]


def _epoch(ts: datetime) -> int:
    return int((ts if ts.tzinfo else ts.replace(tzinfo=timezone.utc)).timestamp())


class DuckSink:
    def __init__(self, path: str = ":memory:", tables: list[TableSpec] | None = None, agg: AggSpec | None = AggSpec(),
                 slot: str = "cdc_slot"):
        self.con = duckdb.connect(path)
        self.specs = {t.name: t for t in (tables or DEFAULT_TABLES)}
        self.agg = agg
        self.slot = slot
        self._cols: dict[str, set[str]] = {}
        self._init()

    def _init(self) -> None:
        c = self.con
        c.execute("CREATE TABLE IF NOT EXISTS _cdc_state (slot VARCHAR PRIMARY KEY, lsn UBIGINT NOT NULL, applied_txns BIGINT NOT NULL, applied_changes BIGINT NOT NULL)")
        c.execute("INSERT INTO _cdc_state SELECT ?, 0, 0, 0 WHERE NOT EXISTS (SELECT 1 FROM _cdc_state WHERE slot = ?)", [self.slot, self.slot])
        c.execute("CREATE TABLE IF NOT EXISTS _cdc_dlq (quarantined_at TIMESTAMP DEFAULT now(), commit_lsn UBIGINT, reason VARCHAR)")
        for s in self.specs.values():
            c.execute(f"CREATE TABLE IF NOT EXISTS {s.name} ({s.ddl}, PRIMARY KEY ({', '.join(s.pk)}))")
        if self.agg:
            c.execute("CREATE TABLE IF NOT EXISTS agg_window (window_start BIGINT, grp VARCHAR, n BIGINT, revenue DECIMAL(38,2), PRIMARY KEY (window_start, grp))")
            c.execute("CREATE TABLE IF NOT EXISTS agg_emitted (window_start BIGINT, grp VARCHAR, n BIGINT, revenue DECIMAL(38,2), PRIMARY KEY (window_start, grp))")
            c.execute("CREATE TABLE IF NOT EXISTS agg_meta (id INTEGER PRIMARY KEY, max_event_s BIGINT, closed_up_to BIGINT, corrections_after_close BIGINT, changes_total BIGINT)")
            c.execute("INSERT INTO agg_meta SELECT 1, 0, 0, 0, 0 WHERE NOT EXISTS (SELECT 1 FROM agg_meta)")

    # ---- checkpoint ----------------------------------------------------------------------------
    def checkpoint(self) -> int:
        return int(self.con.execute("SELECT lsn FROM _cdc_state WHERE slot = ?", [self.slot]).fetchone()[0])

    def counters(self) -> tuple[int, int]:
        return tuple(self.con.execute("SELECT applied_txns, applied_changes FROM _cdc_state WHERE slot = ?", [self.slot]).fetchone())

    # ---- apply ---------------------------------------------------------------------------------
    def apply(self, txn: Txn, crash_hook=None) -> bool:
        """Apply one source transaction atomically. Returns False when it was already applied (redelivery)."""
        if txn.commit_lsn <= self.checkpoint():
            return False
        c = self.con
        c.execute("BEGIN")
        try:
            for i, ch in enumerate(txn.changes):
                self._apply_change(ch)
                if crash_hook:
                    crash_hook(i)
            c.execute("UPDATE _cdc_state SET lsn = ?, applied_txns = applied_txns + 1, applied_changes = applied_changes + ? WHERE slot = ?",
                      [txn.commit_lsn, len(txn.changes), self.slot])
            c.execute("COMMIT")
        except BaseException:
            c.execute("ROLLBACK")
            self._cols.clear()      # a rolled-back ALTER TABLE must not stay in the cache
            raise
        return True

    def quarantine(self, txn: Txn, reason: str) -> None:
        """Operator decision after an ApplyError: record the transaction and move past it. NOT automatic."""
        self.con.execute("BEGIN")
        self.con.execute("INSERT INTO _cdc_dlq (commit_lsn, reason) VALUES (?, ?)", [txn.commit_lsn, reason])
        self.con.execute("UPDATE _cdc_state SET lsn = ? WHERE slot = ?", [txn.commit_lsn, self.slot])
        self.con.execute("COMMIT")

    def _apply_change(self, ch: Change) -> None:
        spec = self.specs.get(ch.table)
        if spec is None:
            raise ApplyError(f"change for unknown table {ch.table!r}")
        self.add_missing_columns(spec, list(ch.row) + list(ch.unchanged), ch.types)
        pk = spec.pk
        old = None
        want_old = self.agg is not None and ch.table == self.agg.table
        if ch.op == "I":
            if want_old:
                old = self._get(spec, {k: ch.row[k] for k in pk})
            self._upsert(spec, ch.row)
            new = ch.row
        elif ch.op == "D":
            key = {k: ch.row[k] for k in pk}
            old = self._get(spec, key) if want_old else None
            self.con.execute(f"DELETE FROM {spec.name} WHERE " + " AND ".join(f"{k} = ?" for k in pk), list(key.values()))
            new = None
        else:  # update
            key_new = {k: ch.row[k] for k in pk}
            key_old = {k: ch.old_key[k] for k in pk} if ch.old_key and all(k in ch.old_key for k in pk) else key_new
            current = self._get(spec, key_old)
            if key_old != key_new:
                self.con.execute(f"DELETE FROM {spec.name} WHERE " + " AND ".join(f"{k} = ?" for k in pk), list(key_old.values()))
            old = current
            if ch.unchanged:
                if current is None:
                    raise ApplyError(f"update of {ch.table}{key_old} with unsent columns {sorted(ch.unchanged)} but the row is not in the replica (needs a re-snapshot)")
                merged = {**current, **ch.row}
            else:
                merged = {**(current or {}), **ch.row}
            self._upsert(spec, merged)
            new = merged
        if want_old:
            self._aggregate(old, new)

    def add_missing_columns(self, spec: TableSpec, cols: list[str], types: dict[str, str]) -> None:
        if spec.name not in self._cols:
            self._cols[spec.name] = {r[0] for r in self.con.execute(f"SELECT column_name FROM information_schema.columns WHERE table_name = '{spec.name}'").fetchall()}
        have = self._cols[spec.name]
        for col in cols:
            if col not in have:
                typ = PG_TO_DUCK.get(types.get(col, "text"), "VARCHAR")
                self.con.execute(f"ALTER TABLE {spec.name} ADD COLUMN {col} {typ}")
                have.add(col)

    def _get(self, spec: TableSpec, key: dict) -> dict | None:
        cur = self.con.execute(f"SELECT * FROM {spec.name} WHERE " + " AND ".join(f"{k} = ?" for k in spec.pk), list(key.values()))
        row = cur.fetchone()
        return None if row is None else dict(zip([d[0] for d in cur.description], row))

    def _upsert(self, spec: TableSpec, row: dict) -> None:
        cols = list(row)
        self.con.execute(f"INSERT OR REPLACE INTO {spec.name} ({', '.join(cols)}) VALUES ({', '.join('?' for _ in cols)})", [row[c] for c in cols])

    # ---- incremental aggregate (with retractions) ---------------------------------------------
    def _bucket(self, row: dict | None):
        if not row or row.get(self.agg.time_col) is None:
            return None
        ws = _epoch(row[self.agg.time_col]) // self.agg.window_s * self.agg.window_s
        return ws, row.get(self.agg.group_col), row.get(self.agg.amount_col) or 0

    def _aggregate(self, old: dict | None, new: dict | None) -> None:
        a, c = self.agg, self.con
        ob, nb = self._bucket(old), self._bucket(new)
        max_event, closed_upto = c.execute("SELECT max_event_s, closed_up_to FROM agg_meta WHERE id = 1").fetchone()
        late = 0
        for sign, b in ((-1, ob), (1, nb)):
            if b is None:
                continue
            ws, grp, amount = b
            if ws + a.window_s <= closed_upto:
                late += 1     # this change lands in a window already emitted as final
            c.execute("INSERT INTO agg_window VALUES (?, ?, ?, ?) ON CONFLICT (window_start, grp) DO UPDATE SET n = n + EXCLUDED.n, revenue = revenue + EXCLUDED.revenue",
                      [ws, grp, sign, sign * amount])
        if nb is not None:
            max_event = max(max_event, nb[0] + a.window_s - 1)     # the watermark follows event time of NEW data
        # emit-once at the watermark (what an append-only stream job would publish), then keep counting the truth
        new_closed = max(closed_upto, (max_event - a.allowed_lateness_s) // a.window_s * a.window_s)
        if new_closed > closed_upto:
            c.execute("INSERT OR IGNORE INTO agg_emitted SELECT window_start, grp, n, revenue FROM agg_window WHERE window_start + ? <= ? AND window_start + ? > ?",
                      [a.window_s, new_closed, a.window_s, closed_upto])
        c.execute("UPDATE agg_meta SET max_event_s = ?, closed_up_to = ?, corrections_after_close = corrections_after_close + ?, changes_total = changes_total + 1 WHERE id = 1",
                  [max_event, new_closed, late])

    # ---- reads ---------------------------------------------------------------------------------
    def rows(self, table: str) -> list[dict]:
        spec = self.specs[table]
        cur = self.con.execute(f"SELECT * FROM {table} ORDER BY {', '.join(spec.pk)}")
        cols = [d[0] for d in cur.description]
        return [dict(zip(cols, r)) for r in cur.fetchall()]

    def aggregate(self) -> dict[tuple, tuple]:
        return {(r[0], r[1]): (r[2], r[3]) for r in self.con.execute("SELECT window_start, grp, n, revenue FROM agg_window WHERE n <> 0 OR revenue <> 0").fetchall()}

    def close(self) -> None:
        self.con.close()
