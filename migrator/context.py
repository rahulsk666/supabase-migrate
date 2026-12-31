"""Migration runtime context and table filter parsing."""

import argparse
import sys
from pathlib import Path

from supabase import create_client

from migrator.config import SYSTEM_SCHEMAS, log, require_project
from migrator.core.guards import arm_cli_guard, create_source_client
from migrator.core.runner import query_db
from migrator.core.url_rewriter import UrlRewriter


def parse_tables(text: str) -> set[tuple[str, str]]:
    """Parse comma-separated table specs into (schema, table) tuples."""
    out = set()
    for item in text.split(","):
        item = item.strip()
        if item:
            schema, _, table = item.rpartition(".")
            out.add((schema or "public", table))
    return out


class Ctx:
    """Shared migration context holding clients, flags, URL rewriters, and schemas."""

    def __init__(self, args: argparse.Namespace) -> None:
        self.args = args
        self.dry_run: bool = args.dry_run
        self.src_ref, self.src_url, self.src_key = require_project("SRC")
        self.dst_ref, self.dst_url, self.dst_key = require_project("DST")
        if self.src_ref == self.dst_ref:
            log.error("SRC_PROJECT_REF and DST_PROJECT_REF are the same project.")
            sys.exit(1)
        arm_cli_guard(self.src_ref)
        self.src = create_source_client(self.src_url, self.src_key)
        self.dst = create_client(self.dst_url, self.dst_key)
        self.rewriter = UrlRewriter(self.src_url, self.dst_url)
        self.compare_rewriter = UrlRewriter(self.src_url, self.dst_url)
        self.project_dir = Path(args.project_dir).resolve() if args.project_dir else None
        if self.project_dir and not (self.project_dir / "supabase").is_dir():
            log.error("--project-dir %s has no supabase/ folder.", self.project_dir)
            sys.exit(1)
        self.schema_from = args.schema_from or ("migrations" if self.project_dir else "source")
        if self.schema_from == "migrations" and not self.project_dir:
            log.error("--schema-from migrations needs --project-dir (the folder containing supabase/).")
            sys.exit(1)
        self._schemas: list[str] | None = (
            [s.strip() for s in args.schemas.split(",") if s.strip()] if args.schemas else None
        )
        self.only = parse_tables(args.tables) if args.tables else None

    @property
    def schemas(self) -> list[str]:
        if self._schemas is None:
            rows = query_db(self.src_ref, """
                select distinct n.nspname as s
                from pg_class c join pg_namespace n on n.oid = c.relnamespace
                where c.relkind in ('r', 'p') and n.nspname not like 'pg\\_%'
            """)
            self._schemas = sorted(r["s"] for r in rows if r["s"] not in SYSTEM_SCHEMAS)
        return self._schemas
