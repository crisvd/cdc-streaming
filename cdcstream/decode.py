"""Parser for the output of Postgres' `test_decoding` plugin.

    BEGIN 735
    table public.customers: INSERT: id[integer]:1 name[text]:'O''Brien' note[text]:null
    table public.customers: UPDATE: old-key: id[integer]:1 new-tuple: id[integer]:2 name[text]:'x'
    table public.customers: DELETE: id[integer]:1
    COMMIT 735

test_decoding is meant for testing; production systems use pgoutput or wal2json (usually through Debezium).
I use it because it ships with Postgres and needs no extension, and I say so in the README. The parser is the part
that is easy to get subtly wrong (quotes, spaces and brackets inside text), so it has its own tests."""
from __future__ import annotations

import re
from datetime import date, datetime
from decimal import Decimal
from typing import Any

from .events import Change

_HEAD = re.compile(r"^table (?P<schema>[^.]+)\.(?P<table>\S+?): (?P<op>INSERT|UPDATE|DELETE):(?P<rest>.*)$", re.S)
_COL = re.compile(r"(?P<name>[A-Za-z_][A-Za-z0-9_]*|\"[^\"]+\")\[(?P<type>[^\]]+)\]:")
UNCHANGED_TOAST = "unchanged-toast-datum"


class DecodeError(ValueError):
    pass


def _read_value(s: str, i: int) -> tuple[str, bool, int]:
    """Return (raw, quoted, next_index). Quoted text is delimited by single quotes with '' as the escape."""
    if i < len(s) and s[i] == "'":
        out, i = [], i + 1
        while True:
            j = s.find("'", i)
            if j < 0:
                raise DecodeError("unterminated quoted value")
            out.append(s[i:j])
            if j + 1 < len(s) and s[j + 1] == "'":
                out.append("'")
                i = j + 2
                continue
            return "".join(out), True, j + 1
    j = i
    while j < len(s) and s[j] != " ":
        j += 1
    return s[i:j], False, j


def _cast(raw: str, quoted: bool, typ: str) -> Any:
    if not quoted and raw == "null":
        return None
    base = typ.split("(")[0].strip()
    if quoted:
        try:
            if base in ("date",):
                return date.fromisoformat(raw)
            if base.startswith("timestamp"):
                return datetime.fromisoformat(raw)
        except ValueError as e:       # 'infinity', BC dates: valid in Postgres, not representable in Python
            raise DecodeError(f"unsupported {base} value {raw!r}") from e
        return raw
    if base in ("integer", "bigint", "smallint"):
        return int(raw)
    if base in ("numeric", "decimal"):
        return Decimal(raw)
    if base in ("real", "double precision"):
        return float(raw)
    if base == "boolean":
        return raw == "true"
    return raw


def _parse(s: str, i: int, stop: str | None, types: dict | None = None) -> tuple[dict[str, Any], set[str], int]:
    cols: dict[str, Any] = {}
    unchanged: set[str] = set()
    while i < len(s):
        while i < len(s) and s[i] == " ":
            i += 1
        if i >= len(s) or (stop and s.startswith(stop, i)):
            break
        m = _COL.match(s, i)
        if not m:
            raise DecodeError(f"cannot parse column at: {s[i:i + 40]!r}")
        name = m.group("name").strip('"')
        if types is not None:
            types[name] = m.group("type")
        raw, quoted, i = _read_value(s, m.end())
        if not quoted and raw == UNCHANGED_TOAST:
            unchanged.add(name)
        else:
            cols[name] = _cast(raw, quoted, m.group("type"))
        while i < len(s) and s[i] == " ":
            i += 1
    return cols, unchanged, i


def parse_columns(s: str) -> tuple[dict[str, Any], set[str]]:
    """Parse 'a[integer]:1 b[text]:'x y' ...' -> ({'a': 1, 'b': 'x y'}, columns sent as unchanged-toast)."""
    cols, unchanged, _ = _parse(s.strip(), 0, None)
    return cols, unchanged


def parse_change(line: str) -> Change:
    m = _HEAD.match(line)
    if not m:
        raise DecodeError(f"not a change line: {line[:80]!r}")
    table, op, rest = m.group("table"), m.group("op"), m.group("rest").strip()
    types: dict[str, str] = {}
    if op in ("INSERT", "DELETE"):
        row, unch, _ = _parse(rest, 0, None, types)
        return Change(table, "I" if op == "INSERT" else "D", row, None, frozenset(unch), types)
    old_key = None
    if rest.startswith("old-key:"):
        old_key, _, i = _parse(rest, len("old-key:"), "new-tuple:")
        if not rest.startswith("new-tuple:", i):
            raise DecodeError("UPDATE with old-key but no new-tuple")
        row, unch, _ = _parse(rest, i + len("new-tuple:"), None, types)
    else:
        row, unch, _ = _parse(rest, 0, None, types)
    return Change(table, "U", row, old_key, frozenset(unch), types)
