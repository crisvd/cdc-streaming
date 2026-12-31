import unittest
from datetime import datetime
from decimal import Decimal

from cdcstream.decode import DecodeError, parse_change, parse_columns
from cdcstream.events import int_to_lsn, lsn_to_int
from cdcstream.source import parse_rows


class Decode(unittest.TestCase):
    def test_insert_with_types_null_quotes_and_spaces(self):
        c = parse_change("table public.orders: INSERT: id[bigint]:7 customer_id[integer]:3 status[text]:'it''s paid' amount[numeric]:12.50 "
                         "order_ts[timestamp without time zone]:'2026-01-01 00:00:05' note[text]:null")
        self.assertEqual((c.table, c.op), ("orders", "I"))
        self.assertEqual(c.row, {"id": 7, "customer_id": 3, "status": "it's paid", "amount": Decimal("12.50"),
                                 "order_ts": datetime(2026, 1, 1, 0, 0, 5), "note": None})
        self.assertEqual(c.types["amount"], "numeric")

    def test_text_that_looks_like_the_protocol_does_not_confuse_the_parser(self):
        c = parse_change("table public.t: INSERT: id[integer]:1 name[text]:'new-tuple: x [a]:b INSERT: id[integer]:9' z[text]:'''' ")
        self.assertEqual(c.row, {"id": 1, "name": "new-tuple: x [a]:b INSERT: id[integer]:9", "z": "'"})

    def test_unicode_and_empty_string(self):
        c = parse_change("table public.t: INSERT: id[integer]:1 a[text]:'李雷' b[text]:''")
        self.assertEqual(c.row, {"id": 1, "a": "李雷", "b": ""})

    def test_update_without_key_change(self):
        c = parse_change("table public.orders: UPDATE: id[bigint]:7 status[text]:'shipped'")
        self.assertEqual((c.op, c.old_key, c.row), ("U", None, {"id": 7, "status": "shipped"}))

    def test_update_with_key_change_carries_the_old_key(self):
        c = parse_change("table public.customers: UPDATE: old-key: id[integer]:1 new-tuple: id[integer]:1000001 name[text]:'a'")
        self.assertEqual((c.old_key, c.row["id"]), ({"id": 1}, 1000001))

    def test_old_key_text_containing_new_tuple_marker(self):
        c = parse_change("table public.t: UPDATE: old-key: id[integer]:1 n[text]:'a new-tuple: b' new-tuple: id[integer]:2 n[text]:'c'")
        self.assertEqual((c.old_key, c.row), ({"id": 1, "n": "a new-tuple: b"}, {"id": 2, "n": "c"}))

    def test_unchanged_toast_columns_are_reported_not_invented(self):
        c = parse_change("table public.orders: UPDATE: id[bigint]:7 status[text]:'paid' note[text]:unchanged-toast-datum")
        self.assertEqual(c.row, {"id": 7, "status": "paid"})
        self.assertEqual(c.unchanged, frozenset({"note"}))

    def test_delete_has_the_key(self):
        c = parse_change("table public.orders: DELETE: id[bigint]:7")
        self.assertEqual((c.op, c.row), ("D", {"id": 7}))

    def test_garbage_is_an_error_not_a_silent_skip(self):
        for bad in ("hello", "table public.t: INSERT: id=1", "table public.t: INSERT: a[text]:'unterminated"):
            with self.assertRaises(DecodeError):
                parse_change(bad)

    def test_values_and_statements_it_does_not_support_are_decode_errors(self):
        for bad in ("table public.t: INSERT: ts[timestamp without time zone]:'infinity'", "table public.t: INSERT: d[date]:'0044-03-15 BC'",
                    "table public.t: INSERT: a[text[]]:'{x,y}'", "table public.t: TRUNCATE: (no-flags)"):
            with self.subTest(bad), self.assertRaises(DecodeError):
                parse_change(bad)

    def test_parse_columns_booleans_and_floats(self):
        cols, _ = parse_columns("a[boolean]:true b[boolean]:false c[double precision]:1.5 d[smallint]:-3")
        self.assertEqual(cols, {"a": True, "b": False, "c": 1.5, "d": -3})

    def test_lsn_round_trip(self):
        for s in ("0/0", "0/16B3748", "16/B374D848", "FFFFFFFF/FFFFFFFF"):
            self.assertEqual(int_to_lsn(lsn_to_int(s)), s)
        self.assertLess(lsn_to_int("0/FFFFFFFF"), lsn_to_int("1/0"))


class Transactions(unittest.TestCase):
    def test_groups_by_begin_commit_in_order(self):
        rows = [("0/10", 5, "BEGIN 5"), ("0/11", 5, "table public.t: INSERT: id[integer]:1"), ("0/20", 5, "COMMIT 5"),
                ("0/30", 6, "BEGIN 6"), ("0/31", 6, "table public.t: DELETE: id[integer]:1"), ("0/40", 6, "COMMIT 6")]
        t = parse_rows(rows)
        self.assertEqual([(x.xid, x.commit_lsn, [c.op for c in x.changes]) for x in t],
                         [(5, lsn_to_int("0/20"), ["I"]), (6, lsn_to_int("0/40"), ["D"])])

    def test_a_batch_cut_inside_a_transaction_is_refused(self):
        with self.assertRaises(DecodeError):
            parse_rows([("0/10", 5, "BEGIN 5"), ("0/11", 5, "table public.t: INSERT: id[integer]:1")])

    def test_change_outside_a_transaction_is_refused(self):
        with self.assertRaises(DecodeError):
            parse_rows([("0/11", 5, "table public.t: INSERT: id[integer]:1")])


if __name__ == "__main__":
    unittest.main()
