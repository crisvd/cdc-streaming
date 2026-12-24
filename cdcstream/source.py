"""Where the changes come from. Two sources with the same interface:

  PgSource    a Postgres logical replication slot (test_decoding), read with pg_logical_slot_peek_changes and
              confirmed with pg_replication_slot_advance ONLY after the sink committed. A crash between the two
              redelivers: that is at-least-once, and the sink's checkpoint makes the effect exactly-once.
  FakeSource  an in-memory log with the same peek/advance contract, plus switches to misbehave (redeliver,
              reorder inside a batch): lets the failure tests run without a database.
"""
from __future__ import annotations

from dataclasses import dataclass

from .decode import DecodeError, parse_change
from .events import Change, Txn, lsn_to_int, int_to_lsn


class SourceError(RuntimeError):
    pass


class FakeSource:
    def __init__(self, txns: list[Txn] | None = None):
        self.log: list[Txn] = list(txns or [])
        self.confirmed = 0
        self.redeliver_last = 0       # peek also returns this many already-confirmed transactions

    def append(self, txn: Txn) -> None:
        if self.log and txn.commit_lsn <= self.log[-1].commit_lsn:
            raise ValueError("commit LSNs must increase")
        self.log.append(txn)

    def peek(self, max_changes: int = 1000) -> list[Txn]:
        pending = [t for t in self.log if t.commit_lsn > self.confirmed]
        out, n = [], 0
        for t in pending:
            out.append(t)
            n += len(t.changes)
            if n >= max_changes:
                break
        if self.redeliver_last and out:      # a redelivery rides along with new data; an idle source is idle
            done = [t for t in self.log if t.commit_lsn <= self.confirmed][-self.redeliver_last:]
            out = done + out
        return out

    def advance(self, lsn: int) -> None:
        self.confirmed = max(self.confirmed, lsn)

    def lag_bytes(self) -> int:
        pending = [t for t in self.log if t.commit_lsn > self.confirmed]
        return (pending[-1].commit_lsn - self.confirmed) if pending else 0


@dataclass
class SlotStatus:
    active: bool
    wal_status: str | None
    retained_bytes: int | None
    unconfirmed_bytes: int | None


class PgSource:
    def __init__(self, dsn: str, slot: str = "cdc_slot"):
        import psycopg
        self.dsn, self.slot = dsn, slot
        self.con = psycopg.connect(dsn, autocommit=True)

    # -- slot lifecycle --------------------------------------------------------------------------
    def slot_exists(self) -> bool:
        return self.con.execute("SELECT 1 FROM pg_replication_slots WHERE slot_name = %s", (self.slot,)).fetchone() is not None

    def create_slot(self) -> int:
        """Create the slot; changes committed AFTER this point are retained. Returns the consistent point."""
        r = self.con.execute("SELECT lsn FROM pg_create_logical_replication_slot(%s, 'test_decoding')", (self.slot,)).fetchone()
        return lsn_to_int(r[0])

    def drop_slot(self) -> None:
        if self.slot_exists():
            self.con.execute("SELECT pg_drop_replication_slot(%s)", (self.slot,))

    def status(self) -> SlotStatus:
        r = self.con.execute("""SELECT active, wal_status,
              pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)::bigint,
              pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn)::bigint
            FROM pg_replication_slots WHERE slot_name = %s""", (self.slot,)).fetchone()
        if r is None:
            raise SourceError(f"slot {self.slot} does not exist")
        return SlotStatus(bool(r[0]), r[1], r[2], r[3])

    def lag_bytes(self) -> int:
        return int(self.status().unconfirmed_bytes or 0)

    # -- reading ---------------------------------------------------------------------------------
    def peek(self, max_changes: int = 1000) -> list[Txn]:
        try:
            rows = self.con.execute(
                "SELECT lsn, xid, data FROM pg_logical_slot_peek_changes(%s, NULL, %s, 'include-xids', '1', 'skip-empty-xacts', '1')",
                (self.slot, max_changes)).fetchall()
        except Exception as e:   # noqa: BLE001
            raise SourceError(f"cannot read slot {self.slot}: {e}") from e
        return parse_rows([(r[0], r[1], r[2]) for r in rows])

    def advance(self, lsn: int) -> None:
        self.con.execute("SELECT pg_replication_slot_advance(%s, %s::pg_lsn)", (self.slot, int_to_lsn(lsn)))

    def close(self) -> None:
        self.con.close()


def parse_rows(rows: list[tuple[str, int, str]]) -> list[Txn]:
    """(lsn, xid, data) rows from test_decoding -> complete transactions, in commit order."""
    txns: list[Txn] = []
    cur: Txn | None = None
    for lsn, xid, data in rows:
        if data.startswith("BEGIN"):
            if cur is not None:
                raise DecodeError("BEGIN inside an open transaction")
            cur = Txn(xid=int(xid), commit_lsn=0)
        elif data.startswith("COMMIT"):
            if cur is None:
                raise DecodeError("COMMIT without BEGIN")
            cur.commit_lsn = lsn_to_int(lsn)
            txns.append(cur)
            cur = None
        else:
            if cur is None:
                raise DecodeError("change outside a transaction")
            cur.changes.append(parse_change(data))
    if cur is not None:
        raise DecodeError("batch ended inside a transaction (the server should return whole transactions)")
    return txns
