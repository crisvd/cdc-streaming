"""Reconciliation: is the replica equal to the source? A diff, not a count (counts agree long after the data diverge)."""
from __future__ import annotations

from dataclasses import dataclass, field
from decimal import Decimal

from .sink import DuckSink


@dataclass
class TableDiff:
    table: str
    source_rows: int
    replica_rows: int
    missing: list = field(default_factory=list)     # in the source, not in the replica
    extra: list = field(default_factory=list)       # in the replica, not in the source
    different: list = field(default_factory=list)   # same key, different values

    @property
    def ok(self) -> bool:
        return not (self.missing or self.extra or self.different)


def _norm(v):
    if isinstance(v, Decimal):
        return str(v.quantize(Decimal("0.01")) if v == v.quantize(Decimal("0.01")) else v)
    return v


def diff_rows(table: str, pk: tuple[str, ...], source: list[dict], replica: list[dict], columns: list[str] | None = None) -> TableDiff:
    cols = columns or sorted({c for r in source for c in r})
    key = lambda r: tuple(r[k] for k in pk)
    s = {key(r): {c: _norm(r.get(c)) for c in cols} for r in source}
    t = {key(r): {c: _norm(r.get(c)) for c in cols} for r in replica}
    d = TableDiff(table, len(s), len(t))
    d.missing = sorted(set(s) - set(t))[:20]
    d.extra = sorted(set(t) - set(s))[:20]
    d.different = [k for k in sorted(set(s) & set(t)) if s[k] != t[k]][:20]
    if len(s) != len(source) or len(t) != len(replica):
        d.different.append(("duplicate keys",))
    return d


def verify_against_postgres(dsn: str, sink: DuckSink, tables: list[str]) -> list[TableDiff]:
    import psycopg
    out = []
    with psycopg.connect(dsn) as con:
        for t in tables:
            cur = con.execute(f"SELECT * FROM {t}")
            cols = [d.name for d in cur.description]
            src = [dict(zip(cols, r)) for r in cur.fetchall()]
            out.append(diff_rows(t, sink.specs[t].pk, src, sink.rows(t), cols))
    return out
