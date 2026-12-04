"""Unit tests for the modularized migrator package."""

import subprocess
import sys
import unittest
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import patch

import httpx

from migrator.context import parse_tables
from migrator.core import guards
from migrator.core.sql import dollar_quote, ident, lit, qualified
from migrator.core.tables import diff_table, dumps_exact
from migrator.core.url_rewriter import UrlRewriter


class GuardsTest(unittest.TestCase):
    def setUp(self) -> None:
        self._orig_ref = guards.SOURCE_REF
        guards.arm_cli_guard("src_proj_123")

    def tearDown(self) -> None:
        guards.arm_cli_guard(self._orig_ref)

    def test_http_guard_allows_reads_and_storage_list(self) -> None:
        guards._block_source_writes(httpx.Request("GET", "https://x.supabase.co/rest/v1/items"))
        guards._block_source_writes(httpx.Request("HEAD", "https://x.supabase.co/storage/v1/object/a/b"))
        guards._block_source_writes(httpx.Request("POST", "https://x.supabase.co/storage/v1/object/list/bucket"))

    def test_http_guard_blocks_writes(self) -> None:
        for method in ("POST", "PUT", "PATCH", "DELETE"):
            req = httpx.Request(method, "https://x.supabase.co/rest/v1/items")
            with self.assertRaises(guards.SourceWriteBlocked):
                guards._block_source_writes(req)

    def test_cli_guard_requires_armed_source_ref(self) -> None:
        guards.arm_cli_guard("")
        with self.assertRaises(guards.SourceWriteBlocked):
            guards.assert_cli_never_writes_source(["supabase", "db", "push", "--remote=dst"])

    def test_cli_guard_blocks_source_writes_and_yes(self) -> None:
        with self.assertRaises(guards.SourceWriteBlocked):
            guards.assert_cli_never_writes_source(["supabase", "db", "push", "--remote=src_proj_123"])
        with self.assertRaises(guards.SourceWriteBlocked):
            guards.assert_cli_never_writes_source(["supabase", "db", "query", "--remote=src_proj_123"])
        with self.assertRaises(guards.SourceWriteBlocked):
            guards.assert_cli_never_writes_source(
                ["supabase", "db", "query", "--remote=src_proj_123", "--read-only", "--yes"]
            )

    def test_cli_guard_allows_source_reads_and_target_commands(self) -> None:
        guards.assert_cli_never_writes_source(
            ["supabase", "db", "query", "--remote=src_proj_123", "--read-only"]
        )
        guards.assert_cli_never_writes_source(["supabase", "db", "push", "--remote=dst_proj_456", "--yes"])


class SqlAndJsonTest(unittest.TestCase):
    def test_sql_quoting(self) -> None:
        self.assertEqual(ident('a"b'), '"a""b"')
        self.assertEqual(qualified("public", "users"), '"public"."users"')
        self.assertEqual(lit("o'reilly"), "'o''reilly'")
        dq = dollar_quote("hello $j$ world")
        self.assertTrue(dq.startswith("$j") and dq.endswith("$"))
        tag = dq[: dq.index("$", 1) + 1]
        self.assertEqual(dq, f"{tag}hello $j$ world{tag}")

    def test_dumps_exact_preserves_decimal(self) -> None:
        payload = {"id": 9007199254740993, "amount": Decimal("1234567890.0010"), "nested": [Decimal("1.25")]}
        self.assertEqual(
            dumps_exact(payload),
            '{"id":9007199254740993,"amount":1234567890.0010,"nested":[1.25]}',
        )


class UrlRewriterAndTablesTest(unittest.TestCase):
    def test_url_rewriter_nested_and_leftover(self) -> None:
        rw = UrlRewriter("https://src.supabase.co", "https://dst.supabase.co")
        value = {
            "avatar": "https://src.supabase.co/storage/v1/object/public/avatars/a.png",
            "links": ["https://src.supabase.co/rest/v1/items"],
        }
        out = rw.apply(value, "public.profiles")
        self.assertEqual(out["avatar"], "https://dst.supabase.co/storage/v1/object/public/avatars/a.png")
        self.assertEqual(rw.rewritten, 1)
        self.assertEqual(rw.leftover, {"public.profiles": 1})

    def test_parse_tables(self) -> None:
        self.assertEqual(parse_tables("items, app.orders"), {("public", "items"), ("app", "orders")})

    def test_diff_table_with_pk_and_no_pk(self) -> None:
        fake_ctx = SimpleNamespace(
            src_ref="src",
            dst_ref="dst",
            compare_rewriter=UrlRewriter("https://src.supabase.co", "https://dst.supabase.co"),
        )
        with patch("migrator.core.tables.fetch_rows") as mock_fetch:
            mock_fetch.side_effect = [
                [
                    {"id": 1, "name": "a", "img": "https://src.supabase.co/storage/v1/object/p/1.png"},
                    {"id": 2, "name": "b2", "img": None},
                ],
                [
                    {"id": 1, "name": "a", "img": "https://dst.supabase.co/storage/v1/object/p/1.png"},
                    {"id": 3, "name": "c", "img": None},
                ],
            ]
            d = diff_table(fake_ctx, "public", "items", ["id"])
            self.assertFalse(d["no_pk"])
            self.assertEqual(d["only_src"], ["[2]"])
            self.assertEqual(d["only_dst"], ["[3]"])
            self.assertEqual(d["changed"], {})

            mock_fetch.side_effect = [
                [{"x": 1}, {"x": 2}],
                [{"x": 2}, {"x": 1}],
            ]
            d_nopk = diff_table(fake_ctx, "public", "logs", [])
            self.assertTrue(d_nopk["no_pk"])
            self.assertTrue(d_nopk["same"])


class EntrypointTest(unittest.TestCase):
    def test_help_entrypoints(self) -> None:
        for cmd in ([sys.executable, "supabase_migrate.py", "--help"], [sys.executable, "-m", "migrator", "--help"]):
            res = subprocess.run(cmd, capture_output=True, text=True)
            self.assertEqual(res.returncode, 0, res.stderr)
            self.assertIn("--preflight", res.stdout)
            self.assertIn("--post-migrate", res.stdout)


if __name__ == "__main__":
    unittest.main()
