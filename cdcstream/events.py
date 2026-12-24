"""Plain data types shared by the source, the sink and the aggregator."""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


def lsn_to_int(lsn: str) -> int:
    """'16/B374D848' -> integer (Postgres prints the high and low 32 bits in hex)."""
    hi, lo = lsn.split("/")
    return (int(hi, 16) << 32) | int(lo, 16)


def int_to_lsn(v: int) -> str:
    return f"{v >> 32:X}/{v & 0xFFFFFFFF:X}"


@dataclass(frozen=True)
class Change:
    table: str
    op: str                        # 'I' insert, 'U' update, 'D' delete
    row: dict[str, Any]            # new tuple for I/U; the key columns (or whole old tuple) for D
    old_key: dict[str, Any] | None = None   # present only when the key itself changed (or REPLICA IDENTITY FULL)
    unchanged: frozenset = frozenset()      # columns the server did not send (TOASTed and not modified)
    types: dict[str, str] = field(default_factory=dict, compare=False)   # column -> Postgres type as printed by the plugin


@dataclass
class Txn:
    xid: int
    commit_lsn: int
    changes: list[Change] = field(default_factory=list)
