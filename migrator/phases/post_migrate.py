"""Opt-in phase: post-migrate project config and database webhooks."""

import shutil
import tempfile
from pathlib import Path

from migrator.config import log
from migrator.context import Ctx
from migrator.core.runner import query_db, run_cmd
from migrator.core.sql import ident, lit, qualified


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
