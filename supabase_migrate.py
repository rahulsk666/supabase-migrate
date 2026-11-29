#!/usr/bin/env python3
"""
supabase-migrate: copy one Supabase project (SOURCE, e.g. production) to another
(TARGET) and keep it in sync until you switch over.

The source is only ever READ: API requests and Supabase CLI commands aimed at it
are checked and blocked before anything is sent unless they're reads.

What it copies
  schema     `supabase db push` of a migrations folder (--project-dir), or a schema
             dump of the source (--schema-from source, needs Docker)
  users      auth users via the admin API, same ids, with password hashes, metadata
             and bans
  data       every table in the app schemas (default: all non-Supabase schemas),
             read with read-only SQL and written with SQL with triggers OFF on the
             target (session_replication_role = replica), so no trigger side effects
             (points, notifications, webhooks, auto-created rows) fire
  storage    every bucket and file (only new/changed files on re-runs); storage URLs
             inside data are rewritten to the target project
  opt-in     --with-functions (Edge Functions + secrets), --post-migrate (auth/project
             config + database webhooks)

Credentials (.env in the current directory, or --env-file):
  SRC_PROJECT_REF, SRC_URL, SRC_SECRET_KEY     source project (read only)
  DST_PROJECT_REF, DST_URL, DST_SECRET_KEY     target project
Secret keys are sb_secret_ keys; create dedicated ones and delete them afterwards.
The Supabase CLI (v3+) must be logged in (`supabase login`) with access to both.

  python supabase_migrate.py --preflight      can these projects be migrated?
  python supabase_migrate.py --diff           what differs, row by row?
  python supabase_migrate.py --dry-run        what would a run do?
  python supabase_migrate.py                  migrate / catch up

See README.md.
"""

import argparse
import hashlib
import json
import logging
import os
import secrets
import shutil
import subprocess
import sys
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from decimal import Decimal
from pathlib import Path
from typing import Any, Callable

import httpx
from dotenv import dotenv_values, load_dotenv
from supabase import Client, create_client
from supabase.lib.client_options import SyncClientOptions
from supabase_auth.errors import AuthRetryableError

log = logging.getLogger("supabase-migrate")

# Versions this tool was tested with.
TESTED_SUPABASE_PY = "2.34.1"
MIN_CLI_MAJOR = 3

# Schemas owned by Supabase / Postgres: never treated as app data.
SYSTEM_SCHEMAS = {
    "auth", "storage", "realtime", "_realtime", "extensions", "graphql", "graphql_public",
    "net", "pgsodium", "pgsodium_masks", "vault", "supabase_functions", "supabase_migrations",
    "cron", "pgbouncer", "information_schema", "pg_catalog", "pg_toast", "_analytics",
    "_supavisor", "pgtle", "topology", "tiger", "tiger_data", "pgmq",
}

# Columns ignored when comparing rows (often touched by triggers / clients).
DIFF_IGNORE: set[str] = set()

PAGE_SIZE = 2000              # rows per read query
WRITE_PAYLOAD_BYTES = 1_500_000  # max JSON per write call (one transaction)


# ---------------------------------------------------------------------------
# Small helpers
# ---------------------------------------------------------------------------
def setup_logging(log_file: str) -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(message)s",
        handlers=[logging.StreamHandler(sys.stdout), logging.FileHandler(log_file)],
    )
    logging.getLogger("httpx").setLevel(logging.WARNING)  # no per-request noise


def require_env(name: str) -> str:
    val = os.getenv(name)
    if not val:
        log.error("Missing required environment variable: %s", name)
        sys.exit(1)
    return val


def require_project(prefix: str) -> tuple[str, str, str]:
    ref = require_env(f"{prefix}_PROJECT_REF")
    url = require_env(f"{prefix}_URL").rstrip("/")
    key = require_env(f"{prefix}_SECRET_KEY")
    if not key.startswith("sb_secret_"):
        log.error("%s_SECRET_KEY must be a secret key starting with 'sb_secret_'.", prefix)
        sys.exit(1)
    if ref not in url:
        log.error("%s_URL (%s) doesn't match %s_PROJECT_REF (%s).", prefix, url, prefix, ref)
        sys.exit(1)
    return ref, url, key


def ident(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def qualified(schema: str, table: str) -> str:
    return f"{ident(schema)}.{ident(table)}"


def lit(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def dollar_quote(payload: str) -> str:
    """Dollar-quote a string with a random tag that can't occur in it."""
    while True:
        tag = f"$j{secrets.token_hex(6)}$"
        if tag not in payload:
            return f"{tag}{payload}{tag}"


# ---------------------------------------------------------------------------
# Guards: the source project is read-only
# ---------------------------------------------------------------------------
class SourceWriteBlocked(RuntimeError):
    pass


def _block_source_writes(request: httpx.Request) -> None:
    """API guard: only GET/HEAD (plus Storage's list endpoint, a read that uses
    POST) may reach the source project."""
    if request.method in ("GET", "HEAD"):
        return
    if request.method == "POST" and request.url.path.startswith("/storage/v1/object/list/"):
        return
    raise SourceWriteBlocked(f"Blocked {request.method} {request.url.path} on the SOURCE project.")


def create_source_client(url: str, key: str) -> Client:
    http = httpx.Client(event_hooks={"request": [_block_source_writes]}, timeout=120)
    client = create_client(url, key, options=SyncClientOptions(httpx_client=http))
    auth_http = client.auth._http_client  # auth keeps its own HTTP client: guard it too
    auth_http.event_hooks["request"] = [*auth_http.event_hooks.get("request", []), _block_source_writes]
    return client


SOURCE_REF = ""  # set in main(); arms the CLI guard

# The only CLI commands allowed to name the source project. All of them read.
SOURCE_READ_COMMANDS = {
    ("config", "pull"),       # writes only a local temp file
    ("migration", "list"),
    ("db", "query"),          # only together with --read-only
    ("db", "dump"),           # pg_dump: reads, writes a local file
    ("functions", "list"),
    ("functions", "download"),  # writes only a local temp folder
}


def assert_cli_never_writes_source(cmd: list[str]) -> None:
    """CLI guard: refuse any `supabase` command that could change the source."""
    if not SOURCE_REF:
        raise SourceWriteBlocked("Source project ref not set: refusing to run Supabase CLI commands.")
    if cmd[:1] != ["supabase"] or not any(SOURCE_REF in arg for arg in cmd):
        return
    sub = tuple(cmd[1:3])
    allowed = sub in SOURCE_READ_COMMANDS and (sub != ("db", "query") or "--read-only" in cmd)
    if not allowed or "--yes" in cmd:
        raise SourceWriteBlocked(f"Blocked `supabase {' '.join(sub)}` against the SOURCE project.")


# ---------------------------------------------------------------------------
# Retries and running commands
# ---------------------------------------------------------------------------
RETRYABLE_SQLSTATES = {"40001", "40P01", "53300", "57014", "PGRST000", "PGRST001", "PGRST002", "PGRST003"}


def is_retryable(exc: Exception) -> bool:
    if isinstance(exc, SourceWriteBlocked):
        return False
    if isinstance(exc, (AuthRetryableError, httpx.TimeoutException, httpx.TransportError)):
        return True
    if isinstance(exc, CliError):
        return exc.transient
    status = getattr(exc, "status", None)
    response = getattr(exc, "response", None)
    if status is None and response is not None:
        status = getattr(response, "status_code", None)
    try:
        status = int(status) if status is not None else None
    except (TypeError, ValueError):
        status = None
    if status is not None:
        return status >= 500 or status in (408, 429)
    return True


def retry(fn: Callable, retries: int = 3, delay: float = 2.0) -> Any:
    for attempt in range(1, retries + 1):
        try:
            return fn()
        except Exception as exc:
            if attempt == retries or not is_retryable(exc):
                raise
            wait = delay * (2 ** (attempt - 1))
            log.warning("Attempt %d/%d failed (%s). Retrying in %.1fs...", attempt, retries, exc, wait)
            time.sleep(wait)


class CliError(RuntimeError):
    def __init__(self, message: str, transient: bool = False):
        super().__init__(message)
        self.transient = transient


TRANSIENT_HINTS = ("timeout", "timed out", "connection", "temporarily", "502", "503", "504", "reset by peer")


def run_cmd(cmd: list[str], dry_run: bool = False, cwd: str | None = None) -> None:
    assert_cli_never_writes_source(cmd)
    log.info("CMD: %s", " ".join(cmd))
    if dry_run:
        return
    result = subprocess.run(cmd, capture_output=True, text=True, cwd=cwd)
    if result.returncode != 0:
        log.error("Command failed:\nSTDOUT: %s\nSTDERR: %s", result.stdout[-2000:], result.stderr[-2000:])
        raise RuntimeError(f"Command failed with exit code {result.returncode}")


def _parse_cli_json(out: str) -> Any:
    start = min((i for i in (out.find("{"), out.find("[")) if i >= 0), default=-1)
    return json.loads(out[start:]) if start >= 0 else None


def cli_json(cmd: list[str]) -> Any:
    """Run a Supabase CLI command that prints JSON and return the parsed output."""
    assert_cli_never_writes_source(cmd)
    res = subprocess.run(cmd, capture_output=True, text=True)
    data = _parse_cli_json(res.stdout)
    if res.returncode != 0 or data is None or (isinstance(data, dict) and data.get("_tag") == "Error"):
        message = data.get("error", {}).get("message") if isinstance(data, dict) else res.stderr[-300:]
        raise CliError(f"`{' '.join(cmd[:3])}` failed: {message}")
    return data


def query_db(ref: str, sql: str, read_only: bool = True) -> list[dict]:
    """Run SQL on a project through the Supabase CLI (your `supabase login`
    session) and return the rows. The SQL goes through a private temp file
    (never the command line) and neither SQL nor output is logged: they can
    contain password hashes, secrets or personal data."""
    with tempfile.NamedTemporaryFile("w", suffix=".sql", delete=False) as fh:
        fh.write(sql)
        sql_file = fh.name
    os.chmod(sql_file, 0o600)
    cmd = ["supabase", "db", "query", f"--remote={ref}", "-f", sql_file, "--output-format", "json"]
    cmd.append("--read-only" if read_only else "--yes")
    try:
        assert_cli_never_writes_source(cmd)
        res = subprocess.run(cmd, capture_output=True, text=True)
    finally:
        os.unlink(sql_file)
    try:
        data = _parse_cli_json(res.stdout)
    except json.JSONDecodeError:
        data = None
    if res.returncode != 0 or data is None or (isinstance(data, dict) and data.get("_tag") == "Error"):
        message = (data.get("error", {}) or {}).get("message") if isinstance(data, dict) else res.stderr[-300:]
        transient = any(h in str(message).lower() for h in TRANSIENT_HINTS)
        raise CliError(f"query on {ref} failed: {message}", transient=transient)
    rows = data.get("rows", data) if isinstance(data, dict) else data
    return rows or []


# ---------------------------------------------------------------------------
# Storage URL rewriting
# ---------------------------------------------------------------------------
class UrlRewriter:
    """Swap the source project's Storage URL prefix for the target's in any
    string (including inside JSON values). Bucket names and paths are copied
    unchanged, so only the host differs."""

    def __init__(self, src_url: str, dst_url: str) -> None:
        self.old = f"{src_url}/storage/v1/"
        self.new = f"{dst_url}/storage/v1/"
        self.old_host = src_url.split("://", 1)[-1]
        self.rewritten = 0
        self.leftover: dict[str, int] = {}

    def apply(self, value: Any, where: str = "") -> Any:
        if isinstance(value, str):
            if self.old in value:
                self.rewritten += 1
                value = value.replace(self.old, self.new)
            if self.old_host in value:
                self.leftover[where] = self.leftover.get(where, 0) + 1
            return value
        if isinstance(value, dict):
            return {k: self.apply(v, where) for k, v in value.items()}
        if isinstance(value, list):
            return [self.apply(v, where) for v in value]
        return value


# ---------------------------------------------------------------------------
# Context
# ---------------------------------------------------------------------------
class Ctx:
    def __init__(self, args: argparse.Namespace) -> None:
        self.args = args
        self.dry_run: bool = args.dry_run
        self.src_ref, self.src_url, self.src_key = require_project("SRC")
        self.dst_ref, self.dst_url, self.dst_key = require_project("DST")
        if self.src_ref == self.dst_ref:
            log.error("SRC_PROJECT_REF and DST_PROJECT_REF are the same project.")
            sys.exit(1)
        global SOURCE_REF
        SOURCE_REF = self.src_ref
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


def parse_tables(text: str) -> set[tuple[str, str]]:
    out = set()
    for item in text.split(","):
        item = item.strip()
        if item:
            schema, _, table = item.rpartition(".")
            out.add((schema or "public", table))
    return out


# ---------------------------------------------------------------------------
# Tables, columns, rows (SQL through the CLI)
# ---------------------------------------------------------------------------
def discover_tables(ref: str, schemas: list[str]) -> dict[tuple[str, str], dict]:
    """Tables (incl. partitioned parents, excl. partitions) and their primary keys."""
    if not schemas:
        return {}
    rows = query_db(ref, f"""
        select n.nspname as s, c.relname as t,
               coalesce((select json_agg(a.attname order by k.ord)
                         from pg_index i
                         cross join lateral unnest(i.indkey) with ordinality as k(attnum, ord)
                         join pg_attribute a on a.attrelid = i.indrelid and a.attnum = k.attnum
                         where i.indrelid = c.oid and i.indisprimary), '[]'::json) as pk
        from pg_class c join pg_namespace n on n.oid = c.relnamespace
        where c.relkind in ('r', 'p') and not c.relispartition
          and n.nspname = any(array[{', '.join(lit(s) for s in schemas)}])
        order by 1, 2
    """)
    out = {}
    for r in rows:
        pk = r["pk"] if isinstance(r["pk"], list) else json.loads(r["pk"] or "[]")
        out[(r["s"], r["t"])] = {"pk": pk}
    return out


def select_tables(tables: dict[tuple[str, str], dict], only: set[tuple[str, str]] | None) -> dict:
    if not only:
        return tables
    unknown = sorted(f"{s}.{t}" for s, t in only - set(tables))
    if unknown:
        log.error("Unknown table(s) in --tables: %s", ", ".join(unknown))
        sys.exit(1)
    return {k: v for k, v in tables.items() if k in only}


def column_meta(ref: str, schemas: list[str]) -> dict[tuple[str, str], dict]:
    """Per table: insertable columns, whether identity ALWAYS needs OVERRIDING
    SYSTEM VALUE, and sequence-backed columns (to move sequences on after a copy)."""
    if not schemas:
        return {}
    rows = query_db(ref, f"""
        select table_schema as s, table_name as t, column_name as c,
               is_generated as g, identity_generation as ig,
               coalesce(column_default like 'nextval(%%', false) as serial
        from information_schema.columns
        where table_schema = any(array[{', '.join(lit(s) for s in schemas)}])
        order by table_schema, table_name, ordinal_position
    """.replace("%%", "%"))
    meta: dict[tuple[str, str], dict] = {}
    for r in rows:
        m = meta.setdefault((r["s"], r["t"]), {"cols": [], "insertable": [], "overriding": False, "seq": []})
        m["cols"].append(r["c"])
        if r["g"] != "ALWAYS":
            m["insertable"].append(r["c"])
        if r["ig"] == "ALWAYS":
            m["overriding"] = True
        if r["ig"] or r["serial"]:
            m["seq"].append(r["c"])
    return meta


def _exact_json(text: str) -> Any:
    """Parse JSON keeping numbers exact (big integers, numeric scale)."""
    return json.loads(text, parse_float=Decimal)


def dumps_exact(value: Any) -> str:
    """Serialise to JSON writing Decimals as number tokens (not strings), so
    numbers keep their exact value and type, also inside json/jsonb columns."""
    if isinstance(value, Decimal):
        return str(value)
    if isinstance(value, dict):
        return "{" + ",".join(f"{json.dumps(str(k))}:{dumps_exact(v)}" for k, v in value.items()) + "}"
    if isinstance(value, (list, tuple)):
        return "[" + ",".join(dumps_exact(v) for v in value) + "]"
    return json.dumps(value)


def fetch_rows(ref: str, schema: str, table: str, pk: list[str], columns: str = "*") -> list[dict]:
    """All rows of a table as JSON objects, paged by primary key. Read-only.
    Rows come back as JSON *text*: the CLI would otherwise re-encode numbers
    as 64-bit floats and corrupt big integers and numerics."""
    q = qualified(schema, table)
    if not pk:
        sql = f"select coalesce(json_agg(x), '[]'::json)::text as rows from (select {columns} from {q}) x"
        return _exact_json(retry(lambda: query_db(ref, sql))[0]["rows"])
    order = ", ".join(ident(c) for c in pk)
    out, offset = [], 0
    while True:
        sql = (f"select coalesce(json_agg(x), '[]'::json)::text as rows from "
               f"(select {columns} from {q} order by {order} limit {PAGE_SIZE} offset {offset}) x")
        page = _exact_json(retry(lambda s=sql: query_db(ref, s))[0]["rows"])
        out.extend(page)
        if len(page) < PAGE_SIZE:
            return out
        offset += PAGE_SIZE


def row_key(row: dict, pk: list[str]) -> str:
    return json.dumps([row.get(c) for c in pk], default=str)


def diff_table(ctx: Ctx, schema: str, table: str, pk: list[str]) -> dict[str, Any]:
    """Compare one table between projects (source values with storage URLs
    rewritten, so expected URL differences don't count). Read-only on both."""
    where = f"{schema}.{table}"
    src_rows = [ctx.compare_rewriter.apply(r, where) for r in fetch_rows(ctx.src_ref, schema, table, pk)]
    dst_rows = fetch_rows(ctx.dst_ref, schema, table, pk)
    if not pk:  # compare as multisets of rows
        enc = lambda r: json.dumps(r, sort_keys=True, default=str)  # noqa: E731
        same = sorted(map(enc, src_rows)) == sorted(map(enc, dst_rows))
        return {"no_pk": True, "src_rows": src_rows, "same": same,
                "only_src": [], "only_dst": [], "changed": {}}
    s = {row_key(r, pk): r for r in src_rows}
    d = {row_key(r, pk): r for r in dst_rows}
    changed = {}
    for k, r in s.items():
        o = d.get(k)
        if o is not None:
            cols = [c for c, v in r.items() if c not in DIFF_IGNORE and o.get(c) != v]
            if cols:
                changed[k] = cols
    return {"no_pk": False, "src_rows": s, "dst_rows": d,
            "only_src": [k for k in s if k not in d], "only_dst": [k for k in d if k not in s],
            "changed": changed}


# ---------------------------------------------------------------------------
# Phase: schema
# ---------------------------------------------------------------------------
def migrate_schema(ctx: Ctx) -> None:
    log.info("=== Schema (%s) ===", ctx.schema_from)
    if ctx.schema_from == "migrations":
        run_cmd(["supabase", "db", "push", f"--remote={ctx.dst_ref}", "--workdir", str(ctx.project_dir), "--yes"],
                ctx.dry_run)
        log.info("Schema push complete.")
        return

    # Dump the source schema (read-only, needs Docker) and apply it to the target.
    with tempfile.TemporaryDirectory(prefix="supabase-schema-") as tmp:
        dump = Path(tmp) / "schema.sql"
        run_cmd(["supabase", "db", "dump", f"--remote={ctx.src_ref}", "--schema", ",".join(ctx.schemas),
                 "-f", str(dump)], dry_run=False)
        sql = dump.read_text()
        # pg_dump can emit psql meta-commands (e.g. \restrict); the SQL API can't run them.
        sql = "\n".join(line for line in sql.splitlines() if not line.startswith("\\"))
        log.info("Source schema dumped: %d KB for schemas %s.", len(sql) // 1024, ", ".join(ctx.schemas))
        if ctx.dry_run:
            log.info("[DRY RUN] Would apply the dumped schema to the target.")
            return
        query_db(ctx.dst_ref, sql, read_only=False)
    log.info("Schema applied. Run --preflight: triggers/policies outside these schemas "
             "(e.g. on auth.users or storage.objects) are not part of the dump.")


# ---------------------------------------------------------------------------
# Phase: users (admin API + SQL for hashes and bans)
# ---------------------------------------------------------------------------
def list_users(client: Client) -> list[Any]:
    users, page = [], 1
    while True:
        batch = retry(lambda p=page: client.auth.admin.list_users(page=p, per_page=1000))
        users.extend(batch)
        if len(batch) < 1000:
            return users
        page += 1


def read_password_hashes(ref: str) -> dict[str, str]:
    rows = query_db(ref, "select id::text as id, encrypted_password as h from auth.users "
                         "where coalesce(encrypted_password, '') <> ''")
    return {r["id"]: r["h"] for r in rows}


def password_fingerprints(ref: str) -> dict[str, str]:
    rows = query_db(ref, "select id::text as id, md5(encrypted_password) as f from auth.users "
                         "where coalesce(encrypted_password, '') <> ''")
    return {r["id"]: r["f"] for r in rows}


def read_bans(ref: str) -> dict[str, str]:
    rows = query_db(ref, "select id::text as id, banned_until::text as b from auth.users "
                         "where banned_until is not null")
    return {r["id"]: r["b"] for r in rows}


def user_changes(ctx: Ctx, src_user: Any, dst_user: Any) -> dict[str, Any]:
    """Profile-level fields of an existing target user that differ from source."""
    want = ctx.rewriter.apply(src_user.user_metadata or {}, "auth.users")
    changes: dict[str, Any] = {}
    if (src_user.email or None) != (dst_user.email or None) and src_user.email:
        changes["email"] = src_user.email
        changes["email_confirm"] = bool(src_user.email_confirmed_at)
    if (src_user.phone or None) != (dst_user.phone or None) and src_user.phone:
        changes["phone"] = src_user.phone
        changes["phone_confirm"] = bool(src_user.phone_confirmed_at)
    if bool(src_user.email_confirmed_at) and not dst_user.email_confirmed_at:
        changes["email_confirm"] = True
    if want != (dst_user.user_metadata or {}):
        changes["user_metadata"] = want
    return changes


def migrate_users(ctx: Ctx) -> None:
    """Create missing users (same id, with their password hash), update changed
    ones, then make every password hash and ban match the source."""
    log.info("=== Users ===")
    src_users = list_users(ctx.src)
    dst_users = {u.id: u for u in list_users(ctx.dst)}
    hashes = read_password_hashes(ctx.src_ref)
    new = [u for u in src_users if u.id not in dst_users]
    changed = [(u, user_changes(ctx, u, dst_users[u.id])) for u in src_users if u.id in dst_users]
    changed = [(u, c) for u, c in changed if c]
    gone = [uid for uid in dst_users if uid not in {u.id for u in src_users}]
    log.info("Users: %d on source, %d to create, %d to update, %d only on target (kept).",
             len(src_users), len(new), len(changed), len(gone))

    if not ctx.dry_run:
        failed = []
        for idx, u in enumerate(new, 1):
            attrs: dict[str, Any] = {
                "id": u.id,
                "user_metadata": ctx.rewriter.apply(u.user_metadata or {}, "auth.users"),
                "app_metadata": u.app_metadata or {},
            }
            if u.email:
                attrs["email"] = u.email
                attrs["email_confirm"] = bool(u.email_confirmed_at)
            if u.phone:
                attrs["phone"] = u.phone
                attrs["phone_confirm"] = bool(u.phone_confirmed_at)
            if u.id in hashes:
                attrs["password_hash"] = hashes[u.id]
            try:
                retry(lambda a=attrs: ctx.dst.auth.admin.create_user(a), delay=1.5)
            except Exception as exc:
                log.error("Failed to create user %s: %s", u.id, exc)
                failed.append(u.id)
            if idx % 50 == 0 or idx == len(new):
                log.info("Users: %d/%d created", idx, len(new))
        for u, c in changed:
            try:
                retry(lambda uid=u.id, ch=c: ctx.dst.auth.admin.update_user_by_id(uid, ch), delay=1.5)
            except Exception as exc:
                log.error("Failed to update user %s: %s", u.id, exc)
                failed.append(u.id)
        if failed:
            raise RuntimeError(f"{len(failed)} users failed: {failed[:5]}")

    sync_passwords(ctx, hashes)
    sync_bans(ctx)
    hashes.clear()


def sync_passwords(ctx: Ctx, hashes: dict[str, str]) -> None:
    """Write any hash that still differs with SQL: the admin API only accepts
    password_hash when creating a user and silently ignores it on update."""
    src_fp = {uid: hashlib.md5(h.encode()).hexdigest() for uid, h in hashes.items()}
    dst_fp = password_fingerprints(ctx.dst_ref) if not ctx.dry_run else {}
    todo = [uid for uid in hashes if dst_fp.get(uid) != src_fp[uid]]
    log.info("Passwords: %d on source, %d to write.", len(hashes), len(todo))
    if ctx.dry_run or not todo:
        return
    for i in range(0, len(todo), 100):
        chunk = todo[i : i + 100]
        values = ", ".join(f"({lit(uid)}::uuid, {lit(hashes[uid])})" for uid in chunk)
        retry(lambda v=values: query_db(
            ctx.dst_ref,
            "update auth.users u set encrypted_password = v.h, updated_at = now() "
            f"from (values {v}) as v(id, h) where u.id = v.id;",
            read_only=False))
    after = password_fingerprints(ctx.dst_ref)
    wrong = [uid for uid in src_fp if uid in after and after[uid] != src_fp[uid]]
    if wrong:
        raise RuntimeError(f"{len(wrong)} passwords still differ after writing: {wrong[:5]}")
    log.info("Passwords match.")


def sync_bans(ctx: Ctx) -> None:
    src_bans, dst_bans = read_bans(ctx.src_ref), read_bans(ctx.dst_ref)
    to_set = {u: b for u, b in src_bans.items() if dst_bans.get(u) != b}
    to_clear = [u for u in dst_bans if u not in src_bans]
    log.info("Bans: %d on source, %d to set, %d to lift.", len(src_bans), len(to_set), len(to_clear))
    if ctx.dry_run or not (to_set or to_clear):
        return
    stmts = []
    if to_set:
        values = ", ".join(f"({lit(u)}::uuid, {lit(b)}::timestamptz)" for u, b in to_set.items())
        stmts.append("update auth.users u set banned_until = v.b, updated_at = now() "
                     f"from (values {values}) as v(id, b) where u.id = v.id;")
    if to_clear:
        stmts.append("update auth.users set banned_until = null, updated_at = now() where id in ("
                     + ", ".join(f"{lit(u)}::uuid" for u in to_clear) + ");")
    query_db(ctx.dst_ref, "\n".join(stmts), read_only=False)
    if read_bans(ctx.dst_ref) != {u: b for u, b in src_bans.items()}:
        raise RuntimeError("Bans still differ after syncing.")
    log.info("Bans match.")


# ---------------------------------------------------------------------------
# Phase: data (read-only SQL on source, triggers-off SQL on target)
# ---------------------------------------------------------------------------
def write_table(ctx: Ctx, schema: str, table: str, pk: list[str], meta: dict,
                upserts: list[dict], delete_keys: list[dict], replace_all: bool = False) -> None:
    """Apply one table's changes on the TARGET with triggers off
    (session_replication_role = replica): delete changed/extra rows by primary
    key (or every row for replace_all), insert the source rows, then move
    sequences past the highest id. Foreign keys aren't enforced in replica mode,
    so order between tables doesn't matter. Small tables go in one transaction."""
    q = qualified(schema, table)
    src_cols = set().union(*(r.keys() for r in upserts)) if upserts else set()
    cols = [c for c in meta["insertable"] if c in src_cols]
    overriding = " overriding system value" if meta["overriding"] else ""
    col_list = ", ".join(ident(c) for c in cols)

    statements: list[str] = []
    if replace_all:
        statements.append(f"delete from {q};")
    elif delete_keys:
        keys_json = dumps_exact(delete_keys)
        cond = " and ".join(f"t.{ident(c)} = k.{ident(c)}" for c in pk)
        statements.append(f"delete from {q} as t using jsonb_populate_recordset(null::{q}, "
                          f"{dollar_quote(keys_json)}::jsonb) as k where {cond};")

    # Chunk inserts by payload size.
    chunk: list[dict] = []
    size = 0
    def flush() -> None:
        nonlocal chunk, size
        if chunk:
            payload = dumps_exact(chunk)
            statements.append(f"insert into {q} ({col_list}){overriding} select {col_list} from "
                              f"jsonb_populate_recordset(null::{q}, {dollar_quote(payload)}::jsonb);")
        chunk, size = [], 0
    for r in upserts:
        n = len(dumps_exact(r))
        if chunk and size + n > WRITE_PAYLOAD_BYTES:
            flush()
        chunk.append(r)
        size += n
    flush()

    for c in meta["seq"]:
        statements.append(
            f"select setval(pg_get_serial_sequence({lit(q)}, {lit(c)}), "
            f"coalesce((select max({ident(c)}) from {q}), 0) + 1, false);")

    # Group statements into calls; each call is one transaction.
    calls: list[list[str]] = []
    current: list[str] = []
    current_size = 0
    for st in statements:
        if current and current_size + len(st) > WRITE_PAYLOAD_BYTES:
            calls.append(current)
            current, current_size = [], 0
        current.append(st)
        current_size += len(st)
    if current:
        calls.append(current)
    if len(calls) > 1:
        log.warning("  %s is large: written in %d transactions. If a later one fails, "
                    "re-run: the table is compared again.", f"{schema}.{table}", len(calls))
    for group in calls:
        sql = "set session_replication_role = replica;\nbegin;\n" + "\n".join(group) + "\ncommit;"
        retry(lambda s=sql: query_db(ctx.dst_ref, s, read_only=False))


def migrate_data(ctx: Ctx) -> None:
    log.info("=== Data (schemas: %s) ===", ", ".join(ctx.schemas))
    tables = select_tables(discover_tables(ctx.src_ref, ctx.schemas), ctx.only)
    meta = column_meta(ctx.dst_ref, ctx.schemas) if not ctx.dry_run or ctx.args.skip_schema else {}
    keep_extra = ctx.args.keep_extra_rows
    totals = {"new": 0, "changed": 0, "deleted": 0}
    for (s, t), info in sorted(tables.items()):
        pk = info["pk"]
        name = f"{s}.{t}"
        d = diff_table(ctx, s, t, pk)
        if d["no_pk"]:
            if d["same"]:
                continue
            log.info("  %-40s no primary key: replacing all %d rows", name, len(d["src_rows"]))
            if not ctx.dry_run:
                rows = [ctx.rewriter.apply(r, name) for r in d["src_rows"]]
                write_table(ctx, s, t, pk, meta[(s, t)], rows, [], replace_all=True)
            continue
        new_keys, changed_keys = d["only_src"], list(d["changed"])
        extra_keys = [] if keep_extra else d["only_dst"]
        if not (new_keys or changed_keys or extra_keys):
            continue
        totals["new"] += len(new_keys)
        totals["changed"] += len(changed_keys)
        totals["deleted"] += len(extra_keys)
        log.info("  %-40s %d new, %d changed, %d %s", name, len(new_keys), len(changed_keys),
                 len(d["only_dst"]), "only on target (kept)" if keep_extra else "deleted (not in source)")
        if ctx.dry_run:
            continue
        if (s, t) not in meta:
            raise RuntimeError(f"{name} doesn't exist on the target: run the schema phase first.")
        upserts = [ctx.rewriter.apply(d["src_rows"][k], name) for k in new_keys + changed_keys]
        # New keys are included so a retried (or partly applied) write never hits duplicates.
        delete_keys = [{c: d["src_rows"][k][c] for c in pk} for k in new_keys + changed_keys]
        delete_keys += [{c: d["dst_rows"][k][c] for c in pk} for k in extra_keys]
        write_table(ctx, s, t, pk, meta[(s, t)], upserts, delete_keys)

    log.info("Data: %d new, %d changed, %d deleted rows%s.", totals["new"], totals["changed"],
             totals["deleted"], " (dry run: nothing written)" if ctx.dry_run else "")
    log.info("Storage URLs rewritten to the target: %d values (in compared source rows).",
             ctx.compare_rewriter.rewritten)
    for where, n in sorted(ctx.compare_rewriter.leftover.items()):
        log.warning("  %s: %d values still mention the source project (not storage URLs). Check them.", where, n)


# ---------------------------------------------------------------------------
# Phase: storage
# ---------------------------------------------------------------------------
def list_all_files(client: Client, bucket_id: str, prefix: str = "") -> list[dict]:
    files, offset, page = [], 0, 100
    while True:
        items = retry(lambda o=offset: client.storage.from_(bucket_id).list(
            path=prefix, options={"limit": page, "offset": o, "sortBy": {"column": "name", "order": "asc"}}))
        if not items:
            break
        for item in items:
            name = item.get("name")
            if not name or name == ".emptyFolderPlaceholder":
                continue
            full = f"{prefix}/{name}".lstrip("/")
            if item.get("id") is None:
                files.extend(list_all_files(client, bucket_id, full))
            else:
                meta = item.get("metadata") or {}
                files.append({"path": full, "mimetype": meta.get("mimetype", "application/octet-stream"),
                              "etag": (meta.get("eTag") or "").strip('"'), "size": meta.get("size")})
        if len(items) < page:
            break
        offset += page
    return files


def same_file(a: dict | None, b: dict | None) -> bool:
    if not a or not b or not a.get("etag"):
        return False
    return a["etag"] == b.get("etag") and a.get("size") == b.get("size")


def migrate_storage(ctx: Ctx) -> None:
    log.info("=== Storage ===")
    dst_buckets = {b.id for b in ctx.dst.storage.list_buckets()}
    for bucket in ctx.src.storage.list_buckets():
        b = bucket.id
        if b not in dst_buckets:
            log.info("Creating bucket on target: %s (public=%s)", b, bucket.public)
            if not ctx.dry_run:
                ctx.dst.storage.create_bucket(b, options={
                    "public": bucket.public, "file_size_limit": bucket.file_size_limit,
                    "allowed_mime_types": bucket.allowed_mime_types})
        src_files = list_all_files(ctx.src, b)
        existing = {f["path"]: f for f in list_all_files(ctx.dst, b)} if b in dst_buckets else {}
        todo = [f for f in src_files if not same_file(f, existing.get(f["path"]))]
        log.info("Bucket '%s': %d files, %d new or changed, %d unchanged.", b, len(src_files), len(todo),
                 len(src_files) - len(todo))
        if ctx.dry_run or not todo:
            continue

        def copy(f: dict) -> None:
            data = ctx.src.storage.from_(b).download(f["path"])
            ctx.dst.storage.from_(b).upload(f["path"], data,
                                            file_options={"content-type": f["mimetype"], "upsert": "true"})

        failed = []
        with ThreadPoolExecutor(max_workers=ctx.args.workers) as pool:
            futures = {pool.submit(retry, lambda f=f: copy(f), 3, 1.5): f["path"] for f in todo}
            for idx, fut in enumerate(as_completed(futures), 1):
                try:
                    fut.result()
                except Exception as exc:
                    log.error("Failed to copy %s/%s: %s", b, futures[fut], exc)
                    failed.append(futures[fut])
                if idx % 25 == 0 or idx == len(todo):
                    log.info("Bucket '%s': %d/%d copied", b, idx, len(todo))
        if failed:
            raise RuntimeError(f"Bucket '{b}': {len(failed)} files failed: {failed[:5]}")
    log.info("Storage complete.")


# ---------------------------------------------------------------------------
# Opt-in: Edge Functions
# ---------------------------------------------------------------------------
def migrate_functions(ctx: Ctx) -> None:
    log.info("=== Edge Functions (%s) ===", ctx.args.functions_from)
    env_file = ctx.args.functions_env
    if env_file and Path(env_file).exists():
        run_cmd(["supabase", "secrets", "set", "--env-file", env_file, f"--remote={ctx.dst_ref}", "--yes"],
                ctx.dry_run)
    else:
        log.warning("No functions secrets file (%s): secrets not set. Values can't be read from the source.",
                    env_file)

    if ctx.args.functions_from == "dir":
        if not ctx.project_dir:
            raise RuntimeError("--functions-from dir needs --project-dir.")
        fdir = ctx.project_dir / "supabase" / "functions"
        slugs = sorted(p.name for p in fdir.iterdir() if p.is_dir() and not p.name.startswith(("_", ".")))
        for slug in slugs:
            run_cmd(["supabase", "functions", "deploy", slug, f"--remote={ctx.dst_ref}", "--use-api",
                     "--workdir", str(ctx.project_dir), "--yes"], ctx.dry_run)
        log.info("Deployed %d functions from %s.", len(slugs), fdir)
        return

    # From the source project: download each into a temp folder, deploy from there.
    listed = cli_json(["supabase", "functions", "list", f"--remote={ctx.src_ref}", "--output-format", "json"])
    functions = listed.get("functions", listed) if isinstance(listed, dict) else listed
    with tempfile.TemporaryDirectory(prefix="supabase-functions-") as tmp:
        (Path(tmp) / "supabase" / "functions").mkdir(parents=True)
        for fn in functions:
            slug = fn["slug"]
            run_cmd(["supabase", "functions", "download", slug, f"--remote={ctx.src_ref}", "--use-api",
                     "--workdir", tmp], ctx.dry_run)
            cmd = ["supabase", "functions", "deploy", slug, f"--remote={ctx.dst_ref}", "--use-api",
                   "--workdir", tmp, "--yes"]
            if fn.get("verify_jwt") is False:
                cmd.append("--no-verify-jwt")
            run_cmd(cmd, ctx.dry_run)
    log.info("Deployed %d functions from the source project.", len(functions))


# ---------------------------------------------------------------------------
# Opt-in: post-migrate (project config + database webhooks)
# ---------------------------------------------------------------------------
def copy_project_config(ctx: Ctx) -> None:
    """`supabase config pull` from the source into a TEMPORARY config, then
    `supabase config push` to the target. Your project's config is untouched.
    Masked credentials (OAuth secrets, SMS tokens, SMTP password) can't be read."""
    log.info("=== Post-migrate: project config ===")
    with tempfile.TemporaryDirectory(prefix="supabase-config-") as tmp:
        base = Path(tmp) / "supabase"
        base.mkdir()
        copied = False
        if ctx.project_dir:
            for name in ("config.toml", "config.jsonc", "config.json"):
                src_cfg = ctx.project_dir / "supabase" / name
                if src_cfg.exists():
                    shutil.copy(src_cfg, base / name)
                    copied = True
        if not copied:
            run_cmd(["supabase", "init", "--workdir", tmp, "--yes"])
        pull = ["supabase", "config", "pull", f"--remote={ctx.src_ref}", "--workdir", tmp, "--force"]
        if ctx.dry_run:
            pull.append("--dry-run")
        run_cmd(pull)
        run_cmd(["supabase", "config", "push", f"--remote={ctx.dst_ref}", "--workdir", tmp, "--yes"], ctx.dry_run)
    log.warning("Re-enter masked credentials on the target by hand (OAuth client secrets, SMS/Twilio tokens, "
                "SMTP password). Check Authentication > URL Configuration on the target.")


def read_source_webhooks(ctx: Ctx) -> list[dict]:
    """Database webhooks on the source: triggers calling supabase_functions.http_request."""
    rows = query_db(ctx.src_ref, """
        select n.nspname as s, c.relname as t, tg.tgname as name, tg.tgtype as type,
               encode(tg.tgargs, 'hex') as args
        from pg_trigger tg
        join pg_class c on c.oid = tg.tgrelid join pg_namespace n on n.oid = c.relnamespace
        join pg_proc p on p.oid = tg.tgfoid join pg_namespace pn on pn.oid = p.pronamespace
        where not tg.tgisinternal and pn.nspname = 'supabase_functions' and p.proname = 'http_request'
    """)
    hooks = []
    for r in rows:
        args = [a.decode() for a in bytes.fromhex(r["args"]).split(b"\x00")][:5]
        args += [""] * (5 - len(args))
        events = [e for bit, e in ((4, "insert"), (16, "update"), (8, "delete")) if r["type"] & bit]
        hooks.append({"schema": r["s"], "table": r["t"], "name": r["name"], "events": events,
                      "url": args[0], "method": args[1] or "POST", "headers": args[2] or "{}",
                      "params": args[3] or "{}", "timeout": args[4] or "5000"})
    return hooks


GENERIC_WEBHOOK_FUNCTION = """
create extension if not exists pg_net with schema extensions;
create or replace function public.migrated_webhook()
returns trigger language plpgsql security definer set search_path = public, extensions as $fn$
declare
  v_headers jsonb := coalesce(
    (select decrypted_secret::jsonb from vault.decrypted_secrets where name = tg_argv[1]), '{}'::jsonb);
  v_body jsonb := jsonb_build_object(
    'type', tg_op, 'table', tg_table_name, 'schema', tg_table_schema,
    'record', case when tg_op = 'DELETE' then null else to_jsonb(new) end,
    'old_record', case when tg_op = 'INSERT' then null else to_jsonb(old) end);
begin
  if upper(tg_argv[2]) = 'GET' then
    perform net.http_get(url := tg_argv[0], headers := v_headers, timeout_milliseconds := tg_argv[3]::int);
  else
    perform net.http_post(url := tg_argv[0], headers := v_headers, body := v_body,
                          timeout_milliseconds := tg_argv[3]::int);
  end if;
  return coalesce(new, old);
end;
$fn$;
revoke execute on function public.migrated_webhook() from public, anon, authenticated;
"""


def migrate_webhooks(ctx: Ctx) -> None:
    """Recreate every source database webhook on the target, with URLs pointing
    at the target project. If the target has Database Webhooks enabled the
    trigger is recreated as-is; otherwise a pg_net trigger sends the same
    payload, with headers (which may hold secrets) stored in Vault."""
    log.info("=== Post-migrate: database webhooks ===")
    hooks = read_source_webhooks(ctx)
    if not hooks:
        log.info("No database webhooks on the source.")
        return
    src_host, dst_host = ctx.src_url.split("://", 1)[-1], ctx.dst_url.split("://", 1)[-1]
    native = query_db(ctx.dst_ref, "select count(*) as n from pg_proc p join pg_namespace n "
                      "on n.oid = p.pronamespace where n.nspname = 'supabase_functions' "
                      "and p.proname = 'http_request'")[0]["n"]
    stmts = [] if native else [GENERIC_WEBHOOK_FUNCTION]
    for h in hooks:
        url = h["url"].replace(src_host, dst_host)
        q = qualified(h["schema"], h["table"])
        events = " or ".join(h["events"]) or "insert"
        stmts.append(f"drop trigger if exists {ident(h['name'])} on {q};")
        if native:
            fn = (f"supabase_functions.http_request({lit(url)}, {lit(h['method'])}, {lit(h['headers'])}, "
                  f"{lit(h['params'])}, {lit(h['timeout'])})")
        else:
            secret_name = f"webhook_headers_{h['schema']}_{h['table']}_{h['name']}"
            stmts.append(
                "do $do$ declare v_id uuid; begin "
                f"select id into v_id from vault.secrets where name = {lit(secret_name)}; "
                f"if v_id is null then perform vault.create_secret({lit(h['headers'])}, {lit(secret_name)}); "
                f"else perform vault.update_secret(v_id, {lit(h['headers'])}); end if; end $do$;")
            fn = f"public.migrated_webhook({lit(url)}, {lit(secret_name)}, {lit(h['method'])}, {lit(h['timeout'])})"
        stmts.append(f"create trigger {ident(h['name'])} after {events} on {q} for each row execute function {fn};")
        shown = url.split("?", 1)[0]
        log.info("  %s on %s.%s (%s) -> %s", h["name"], h["schema"], h["table"], events, shown)
    if ctx.dry_run:
        log.info("[DRY RUN] Would create %d webhooks (%s).", len(hooks),
                 "native Database Webhooks" if native else "pg_net + Vault")
        return
    query_db(ctx.dst_ref, "\n".join(stmts), read_only=False)  # headers may hold secrets: never logged
    log.info("Created %d webhooks on the target.", len(hooks))


# ---------------------------------------------------------------------------
# Diff and verification
# ---------------------------------------------------------------------------
def report_changes(ctx: Ctx, samples: int = 5) -> int:
    log.info("=== Changes: source vs target (read-only on both) ===")
    log.info("  new in source  = added on the source since the last copy (or never copied)")
    log.info("  only in target = deleted on the source since, or created directly on the target")
    log.info("  changed        = same row, different values (storage URLs compared after rewriting)")
    total = 0

    def show(label: str, items: list) -> None:
        if items:
            log.info("      %s: %s%s", label, ", ".join(map(str, items[:samples])), " …" if len(items) > samples else "")

    src_users = list_users(ctx.src)
    dst_users = {u.id: u for u in list_users(ctx.dst)}
    new_u = [u.id for u in src_users if u.id not in dst_users]
    gone_u = [i for i in dst_users if i not in {u.id for u in src_users}]
    changed_u = [u.id for u in src_users if u.id in dst_users and user_changes(ctx, u, dst_users[u.id])]
    s_fp, d_fp = password_fingerprints(ctx.src_ref), password_fingerprints(ctx.dst_ref)
    pw = [k for k, v in s_fp.items() if k in d_fp and d_fp[k] != v]
    s_b, d_b = read_bans(ctx.src_ref), read_bans(ctx.dst_ref)
    bans = [k for k in set(s_b) | set(d_b) if s_b.get(k) != d_b.get(k)]
    total += len(new_u) + len(gone_u) + len(changed_u) + len(pw) + len(bans)
    log.info("Users: %d new in source, %d only in target, %d changed, %d passwords changed, %d bans differ",
             len(new_u), len(gone_u), len(changed_u), len(pw), len(bans))
    for label, items in (("new in source", new_u), ("only in target", gone_u), ("changed", changed_u),
                         ("password changed", pw), ("ban differs", bans)):
        show(label, items)

    tables = select_tables(discover_tables(ctx.src_ref, ctx.schemas), ctx.only)
    log.info("Tables:")
    log.info("  %-40s %13s %14s %8s  %s", "table", "new in source", "only in target", "changed", "changed columns")
    identical = 0
    for (s, t), info in sorted(tables.items()):
        d = diff_table(ctx, s, t, info["pk"])
        name = f"{s}.{t}"
        if d["no_pk"]:
            if d["same"]:
                identical += 1
            else:
                total += 1
                log.info("  %-40s differs (no primary key: compared as a whole)", name)
            continue
        n = len(d["only_src"]) + len(d["only_dst"]) + len(d["changed"])
        if not n:
            identical += 1
            continue
        total += n
        counts: dict[str, int] = {}
        for cols in d["changed"].values():
            for c in cols:
                counts[c] = counts.get(c, 0) + 1
        cols_text = ", ".join(f"{c}({k})" for c, k in sorted(counts.items(), key=lambda x: -x[1])[:6])
        log.info("  %-40s %13d %14d %8d  %s", name, len(d["only_src"]), len(d["only_dst"]), len(d["changed"]), cols_text)
        show("new in source", d["only_src"])
        show("only in target", d["only_dst"])
        show("changed", list(d["changed"]))
    log.info("  (%d tables identical)", identical)

    if not ctx.only:
        log.info("Storage:")
        dst_buckets = {b.id for b in ctx.dst.storage.list_buckets()}
        for bucket in ctx.src.storage.list_buckets():
            sf = {f["path"]: f for f in list_all_files(ctx.src, bucket.id)}
            df = {f["path"]: f for f in list_all_files(ctx.dst, bucket.id)} if bucket.id in dst_buckets else {}
            new_f = sorted(p for p in sf if p not in df)
            gone_f = sorted(p for p in df if p not in sf)
            chg_f = sorted(p for p in sf if p in df and not same_file(sf[p], df[p]))
            total += len(new_f) + len(gone_f) + len(chg_f)
            log.info("  %-40s %d new in source, %d only in target, %d changed%s", bucket.id, len(new_f),
                     len(gone_f), len(chg_f), "" if bucket.id in dst_buckets else " (bucket missing on target)")
            show("new in source", new_f)
            show("only in target", gone_f)
            show("changed", chg_f)

    log.info("TOTAL: %s", f"{total} differences." if total else "no differences: the target matches the source.")
    return total


def count_rows(ref: str, schema: str, table: str) -> int:
    return int(query_db(ref, f"select count(*) as n from {qualified(schema, table)}")[0]["n"])


def verify(ctx: Ctx) -> bool:
    log.info("=== Verification (counts) ===")
    ok = True

    def report(label: str, s: int, d: int, extra_allowed: bool = False) -> None:
        nonlocal ok
        if s == d:
            status = "OK"
        elif extra_allowed and d > s:
            status = f"OK, {d - s} extra kept (--keep-extra-rows)"
        else:
            status = "MISMATCH"
            ok = False
        log.info("  %-45s | source=%-8d target=%-8d [%s]", label, s, d, status)

    report("auth.users", len(list_users(ctx.src)), len(list_users(ctx.dst)))
    s_fp, d_fp = password_fingerprints(ctx.src_ref), password_fingerprints(ctx.dst_ref)
    report("auth.users passwords (matching)", len(s_fp), sum(d_fp.get(k) == v for k, v in s_fp.items()))
    s_b, d_b = read_bans(ctx.src_ref), read_bans(ctx.dst_ref)
    report("auth.users bans (matching)", len(s_b), sum(d_b.get(k) == v for k, v in s_b.items()))
    for (s, t) in sorted(select_tables(discover_tables(ctx.src_ref, ctx.schemas), ctx.only)):
        try:
            report(f"{s}.{t}", count_rows(ctx.src_ref, s, t), count_rows(ctx.dst_ref, s, t),
                   extra_allowed=ctx.args.keep_extra_rows)
        except Exception as exc:
            log.error("  %-45s | count failed: %s", f"{s}.{t}", exc)
            ok = False
    if not ctx.only:
        for bucket in ctx.src.storage.list_buckets():
            report(f"storage:{bucket.id}", len(list_all_files(ctx.src, bucket.id)),
                   len(list_all_files(ctx.dst, bucket.id)))
    log.info("VERIFICATION %s", "PASSED." if ok else "FAILED: mismatches above.")
    return ok


# ---------------------------------------------------------------------------
# Preflight
# ---------------------------------------------------------------------------
FINGERPRINT_SQL = """
select 'function' as kind, n.nspname || '.' || p.proname || '(' || pg_get_function_identity_arguments(p.oid) || ')' as name,
       md5(pg_get_functiondef(p.oid)) as h
from pg_proc p join pg_namespace n on n.oid = p.pronamespace
where n.nspname = any(array[{schemas}]) and p.prokind = 'f'
union all
select 'trigger', n.nspname || '.' || c.relname || '.' || t.tgname, md5(pg_get_triggerdef(t.oid))
from pg_trigger t join pg_class c on c.oid = t.tgrelid join pg_namespace n on n.oid = c.relnamespace
where (n.nspname = any(array[{schemas}]) or n.nspname in ('auth', 'storage')) and not t.tgisinternal
union all
select 'policy', schemaname || '.' || tablename || ': ' || policyname,
       md5(coalesce(qual, '') || '|' || coalesce(with_check, '') || '|' || cmd || '|' || array_to_string(roles, ','))
from pg_policies where schemaname = any(array[{schemas}]) or schemaname = 'storage'
"""


class Preflight:
    def __init__(self) -> None:
        self.results: list[tuple[str, str, str]] = []

    def add(self, status: str, check: str, detail: str = "") -> None:
        self.results.append((status, check, detail))

    def run(self, check: str, fn: Callable[[], None]) -> None:
        try:
            fn()
        except Exception as exc:
            self.add("FAIL", check, f"check errored: {exc}")

    def report(self) -> bool:
        log.info("=== Preflight results ===")
        for status, check, detail in self.results:
            line = f"  [{status:4}] {check}" + (f": {detail}" if detail else "")
            (log.error if status == "FAIL" else log.warning if status == "WARN" else log.info)(line)
        c = {s: sum(1 for r in self.results if r[0] == s) for s in ("PASS", "WARN", "FAIL")}
        summary = f"PREFLIGHT: {c['PASS']} pass, {c['WARN']} warn, {c['FAIL']} fail."
        if c["FAIL"]:
            log.error("%s Fix the FAIL items before migrating (README: Preflight).", summary)
        else:
            log.info("%s Safe to migrate%s.", summary, "; read the WARN items" if c["WARN"] else "")
        return not c["FAIL"]


def run_preflight(ctx: Ctx) -> bool:
    log.info("=== Preflight (read-only on both projects) ===")
    pf = Preflight()
    st: dict[str, Any] = {}

    def setup() -> None:
        version = subprocess.run(["supabase", "--version"], capture_output=True, text=True).stdout.strip()
        major = int(version.split(".")[0]) if version[:1].isdigit() else 0
        pf.add("FAIL" if major < MIN_CLI_MAJOR else "PASS", "Supabase CLI",
               f"v{version}" if major >= MIN_CLI_MAJOR else f"{version or 'not found'}; v{MIN_CLI_MAJOR}+ required")
        from importlib.metadata import version as pkg_version
        lib = pkg_version("supabase")
        pf.add("PASS" if lib == TESTED_SUPABASE_PY else "WARN", "supabase-py",
               f"{lib}" + ("" if lib == TESTED_SUPABASE_PY else f"; tested with {TESTED_SUPABASE_PY}"))
        pf.add("PASS", "Source read-only guards", "API and CLI guards active")
        # Only needed when this run will actually dump the source schema.
        if ctx.schema_from == "source" and not ctx.args.skip_schema:
            docker = subprocess.run(["docker", "info"], capture_output=True).returncode == 0 if shutil.which("docker") else False
            pf.add("PASS" if docker else "FAIL", "Docker (for --schema-from source)",
                   "running" if docker else "not running: `supabase db dump` needs it")

    def access() -> None:
        query_db(ctx.src_ref, "select 1 as ok")
        query_db(ctx.dst_ref, "select 1 as ok")
        pf.add("PASS", "CLI login", "both projects reachable")
        ctx.src.auth.admin.list_users(page=1, per_page=1)
        ctx.dst.auth.admin.list_users(page=1, per_page=1)
        ctx.src.storage.list_buckets()
        ctx.dst.storage.list_buckets()
        pf.add("PASS", "Secret keys", "both work (auth + storage)")

    def source_tables() -> None:
        tables = discover_tables(ctx.src_ref, ctx.schemas)
        st["tables"] = tables
        pf.add("PASS" if tables else "WARN", "Schemas to copy",
               f"{', '.join(ctx.schemas) or 'none'} ({len(tables)} tables)")
        no_pk = sorted(f"{s}.{t}" for (s, t), i in tables.items() if not i["pk"])
        pf.add("WARN" if no_pk else "PASS", "Primary keys",
               f"no primary key (whole table replaced when it differs): {', '.join(no_pk[:6])}" if no_pk else "every table has one")
        sizes = query_db(ctx.src_ref, f"""
            select n.nspname || '.' || c.relname as t, c.reltuples::bigint as n
            from pg_class c join pg_namespace n on n.oid = c.relnamespace
            where c.relkind in ('r', 'p') and n.nspname = any(array[{', '.join(lit(s) for s in ctx.schemas) or "''"}])
            order by c.reltuples desc limit 1""") if ctx.schemas else []
        if sizes and int(sizes[0]["n"]) > 500_000:
            pf.add("WARN", "Table size", f"{sizes[0]['t']} has ~{sizes[0]['n']} rows; tables are compared in memory")
        else:
            pf.add("PASS", "Table size", f"largest ~{sizes[0]['n'] if sizes else 0} rows ({sizes[0]['t'] if sizes else '-'})")

    def schema_checks() -> None:
        def history(ref: str) -> set[str]:
            data = cli_json(["supabase", "migration", "list", f"--remote={ref}", "--output-format", "json"]
                            + (["--workdir", str(ctx.project_dir)] if ctx.project_dir else []))
            return {m["remote"] for m in data.get("migrations", []) if m.get("remote")}

        if ctx.schema_from == "migrations":
            local = {p.name.split("_")[0] for p in (ctx.project_dir / "supabase" / "migrations").glob("*.sql")}
            missing = sorted(history(ctx.src_ref) - local)
            pf.add("FAIL" if missing else "PASS", "Migration history",
                   f"source has migrations not in {ctx.project_dir}: {', '.join(missing[:6])}" if missing
                   else "every source migration is in the project folder")
        dst_tables = discover_tables(ctx.dst_ref, ctx.schemas)
        st["dst_has_schema"] = bool(dst_tables)
        if not dst_tables:
            pf.add("WARN", "Target schema", "not applied yet: drift and 'only in target' checks skipped. "
                   "Re-run --preflight after the schema phase")
            return
        missing_t = sorted(f"{s}.{t}" for (s, t) in set(st.get("tables", {})) - set(dst_tables))
        pf.add("FAIL" if missing_t else "PASS", "Tables on target",
               f"missing: {', '.join(missing_t[:8])}" if missing_t else "all present")
        sm, dm = column_meta(ctx.src_ref, ctx.schemas), column_meta(ctx.dst_ref, ctx.schemas)
        missing_c = sorted(f"{s}.{t}.{c}" for (s, t), m in sm.items() if (s, t) in dm
                           for c in m["cols"] if c not in dm[(s, t)]["cols"])
        pf.add("FAIL" if missing_c else "PASS", "Columns on target",
               f"missing: {', '.join(missing_c[:8])}" if missing_c else "all present")
        sql = FINGERPRINT_SQL.format(schemas=", ".join(lit(s) for s in ctx.schemas))
        hooks = {f"{h['schema']}.{h['table']}.{h['name']}" for h in read_source_webhooks(ctx)}
        old = {(r["kind"], r["name"]): r["h"] for r in query_db(ctx.src_ref, sql)}
        new = {(r["kind"], r["name"]): r["h"] for r in query_db(ctx.dst_ref, sql)}
        only_old = sorted(f"{k} {n}" for (k, n) in set(old) - set(new) if n not in hooks)
        diff = sorted(f"{k} {n}" for (k, n) in set(old) & set(new) if old[(k, n)] != new[(k, n)] and n not in hooks)
        pf.add("FAIL" if (only_old or diff) else "PASS", "Schema drift (functions/triggers/policies)",
               f"only on source: {only_old[:5] or 'none'}; different: {diff[:5] or 'none'}. Add them to the schema"
               if (only_old or diff) else f"{len(old)} objects match")
        ext_s = {r["e"] for r in query_db(ctx.src_ref, "select extname as e from pg_extension")}
        ext_d = {r["e"] for r in query_db(ctx.dst_ref, "select extname as e from pg_extension")}
        miss_e = sorted(ext_s - ext_d)
        pf.add("WARN" if miss_e else "PASS", "Extensions", f"only on source: {', '.join(miss_e)}" if miss_e else "match")

    def auth_checks() -> None:
        r = query_db(ctx.src_ref, """
            select (select count(*) from auth.mfa_factors) as mfa,
                   (select count(*) from auth.users where coalesce(encrypted_password, '') <> ''
                       and encrypted_password not like '$2%') as non_bcrypt,
                   (select count(*) from auth.users where is_anonymous) as anonymous,
                   (select count(*) from auth.users where banned_until is not null) as banned,
                   (select json_object_agg(provider, n) from
                      (select provider, count(*) as n from auth.identities group by 1) x) as providers
        """)[0]
        providers = r["providers"] or {}
        providers = json.loads(providers) if isinstance(providers, str) else providers
        social = {p: n for p, n in providers.items() if p not in ("email", "phone")}
        pf.add("WARN" if r["mfa"] else "PASS", "MFA factors",
               f"{r['mfa']} not copied: members must enrol again" if r["mfa"] else "none")
        pf.add("WARN" if r["non_bcrypt"] else "PASS", "Password hashes",
               f"{r['non_bcrypt']} aren't bcrypt (copied as-is; check sign-in)" if r["non_bcrypt"] else "all bcrypt")
        pf.add("WARN" if social else "PASS", "Sign-in providers",
               f"{social}: identities aren't copied; members re-link by email on first sign-in" if social else "email/phone only")
        pf.add("WARN" if r["anonymous"] else "PASS", "Anonymous users",
               f"{r['anonymous']} copied as normal users" if r["anonymous"] else "none")
        pf.add("PASS", "Banned users", f"{r['banned']} (copied)")

    def extras() -> None:
        hooks = read_source_webhooks(ctx)
        pf.add("PASS", "Database webhooks", f"{len(hooks)} (recreated by --post-migrate)")
        has_cron = query_db(ctx.src_ref, "select count(*) as n from pg_extension where extname = 'pg_cron'")[0]["n"]
        if has_cron:
            jobs = query_db(ctx.src_ref, "select jobname from cron.job")
            pf.add("WARN" if jobs else "PASS", "Cron jobs",
                   f"not copied: {', '.join(str(j['jobname']) for j in jobs[:6])}" if jobs else "none")
        else:
            pf.add("PASS", "Cron jobs", "pg_cron not installed")
        big = [f"{b.id}/{f['path']}" for b in ctx.src.storage.list_buckets()
               for f in list_all_files(ctx.src, b.id) if (f.get("size") or 0) > 50 * 1024 * 1024]
        pf.add("WARN" if big else "PASS", "File sizes",
               f"over 50 MB (held in memory): {', '.join(big[:5])}" if big else "all under 50 MB")

    def target_state() -> None:
        if not st.get("dst_has_schema") or ctx.args.keep_extra_rows:
            return
        only_new = {}
        for (s, t), info in select_tables(st["tables"], ctx.only).items():
            if info["pk"]:
                n = len(diff_table(ctx, s, t, info["pk"])["only_dst"])
                if n:
                    only_new[f"{s}.{t}"] = n
        if only_new:
            pf.add("WARN", "Rows only on the target",
                   f"{sum(only_new.values())} rows ({', '.join(f'{k}: {v}' for k, v in list(only_new.items())[:6])}) "
                   "would be DELETED by a run. Use --keep-extra-rows to keep them")
        else:
            pf.add("PASS", "Rows only on the target", "none")

    for name, fn in (("Setup", setup), ("Access", access), ("Source tables", source_tables),
                     ("Schema", schema_checks), ("Auth", auth_checks), ("Extras", extras)):
        pf.run(name, fn)
    if "tables" in st:
        pf.run("Target state", target_state)
    return pf.report()


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------
def main() -> None:
    p = argparse.ArgumentParser(description="Copy one Supabase project to another (source is read-only).")
    p.add_argument("--env-file", default=".env", help="Credentials file (default: .env).")
    p.add_argument("--log-file", default="migration.log", help="Log file (default: migration.log).")
    p.add_argument("--project-dir", help="Folder containing your app's supabase/ (migrations, functions, config).")
    p.add_argument("--schema-from", choices=["migrations", "source"],
                   help="Where the target's schema comes from: --project-dir migrations (default when "
                   "--project-dir is given) or a dump of the source (needs Docker).")
    p.add_argument("--schemas", help="App schemas to copy, comma-separated (default: every non-Supabase "
                   "schema with tables, e.g. public).")
    p.add_argument("--tables", help="Only these tables (schema.table or table for public). Data only; "
                   "also limits --diff and --verify-only.")
    p.add_argument("--keep-extra-rows", action="store_true",
                   help="Don't delete target rows that don't exist on the source.")
    p.add_argument("--preflight", action="store_true", help="Only check whether the projects can be migrated.")
    p.add_argument("--diff", action="store_true", help="Only show differences (read-only on both).")
    p.add_argument("--verify-only", action="store_true", help="Only compare counts.")
    p.add_argument("--dry-run", action="store_true", help="Show what would happen; write nothing.")
    p.add_argument("--skip-preflight", action="store_true", help="Don't run the automatic preflight.")
    p.add_argument("--skip-schema", action="store_true")
    p.add_argument("--skip-users", action="store_true")
    p.add_argument("--skip-data", action="store_true")
    p.add_argument("--skip-storage", action="store_true")
    p.add_argument("--with-functions", action="store_true", help="Also set secrets and deploy Edge Functions.")
    p.add_argument("--functions-from", choices=["dir", "source"], default=None,
                   help="Deploy functions from --project-dir (default when given) or download them from the source.")
    p.add_argument("--functions-env", default=".env.functions", help="Secrets file for Edge Functions.")
    p.add_argument("--post-migrate", action="store_true", help="Also copy project/auth config and database webhooks.")
    p.add_argument("--workers", type=int, default=5, help="Concurrent storage transfers.")
    args = p.parse_args()

    load_dotenv(args.env_file)
    setup_logging(args.log_file)
    if args.functions_from is None:
        args.functions_from = "dir" if args.project_dir else "source"
    if args.tables:
        args.skip_schema = args.skip_users = args.skip_storage = True
        if args.with_functions or args.post_migrate:
            p.error("--tables can't be combined with --with-functions or --post-migrate")

    ctx = Ctx(args)
    if args.preflight:
        sys.exit(0 if run_preflight(ctx) else 1)
    if args.diff:
        report_changes(ctx)
        sys.exit(0)
    if args.verify_only:
        sys.exit(0 if verify(ctx) else 1)

    if not args.dry_run:
        if args.skip_preflight:
            log.warning("Preflight skipped (--skip-preflight).")
        elif not run_preflight(ctx):
            log.error("Migration NOT started: preflight failed. Fix the FAIL items or pass --skip-preflight.")
            sys.exit(1)

    if not args.skip_schema:
        migrate_schema(ctx)
    if not args.skip_users:
        migrate_users(ctx)
    if not args.skip_data:
        migrate_data(ctx)
    if not args.skip_storage:
        migrate_storage(ctx)
    if args.with_functions:
        migrate_functions(ctx)
    if args.post_migrate:
        copy_project_config(ctx)
        migrate_webhooks(ctx)

    if not args.dry_run:
        sys.exit(0 if verify(ctx) else 1)


if __name__ == "__main__":
    main()
