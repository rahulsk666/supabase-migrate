"""Preflight readiness checks (read-only on both projects)."""

import json
import shutil
import subprocess
from typing import Any, Callable

from migrator.config import MIN_CLI_MAJOR, TESTED_SUPABASE_PY, log
from migrator.context import Ctx
from migrator.core.runner import cli_json, query_db
from migrator.core.sql import lit
from migrator.core.tables import column_meta, diff_table, discover_tables, select_tables
from migrator.phases.post_migrate import read_source_webhooks
from migrator.phases.storage import list_all_files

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
    """Collector and reporter for preflight check outcomes."""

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
    """Run all preflight checks and return True if no FAIL checks occurred."""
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
