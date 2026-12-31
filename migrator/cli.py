"""CLI argument parsing and migration orchestration."""

import argparse
import sys

from dotenv import load_dotenv

from migrator.checks.preflight import run_preflight
from migrator.checks.verify import report_changes, verify
from migrator.config import log, setup_logging
from migrator.context import Ctx
from migrator.phases.data import migrate_data
from migrator.phases.functions import migrate_functions
from migrator.phases.post_migrate import copy_project_config, migrate_webhooks
from migrator.phases.schema import migrate_schema
from migrator.phases.storage import migrate_storage
from migrator.phases.users import migrate_users


def prompt_yes(question: str, default: bool) -> bool:
    """Ask a yes/no question on a TTY. Empty answer uses default."""
    hint = "Y/n" if default else "y/N"
    answer = input(f"{question} [{hint}] ").strip().lower()
    if not answer:
        return default
    return answer in ("y", "yes")


def require_migrate_confirm(args: argparse.Namespace) -> None:
    """Refuse a real migrate unless a dry-run already happened or the user confirms.

    Interactive runs are prompted later, after a dry-run. Non-interactive runs
    must pass --confirm-migrate, and only after a dry-run with the same flags.
    """
    if args.dry_run or args.preflight or args.diff or args.verify_only:
        return
    if args.confirm_migrate:
        return
    if not sys.stdin.isatty():
        log.error("Migration NOT started: run --dry-run first, then re-run with --confirm-migrate.")
        sys.exit(1)


def run_phases(ctx: Ctx) -> None:
    """Run the selected migration phases."""
    if not ctx.args.skip_schema:
        migrate_schema(ctx)
    if not ctx.args.skip_users:
        migrate_users(ctx)
    if not ctx.args.skip_data:
        migrate_data(ctx)
    if not ctx.args.skip_storage:
        migrate_storage(ctx)
    if ctx.args.with_functions:
        migrate_functions(ctx)
    if ctx.args.post_migrate:
        copy_project_config(ctx)
        migrate_webhooks(ctx)


def main() -> None:
    """Parse CLI arguments and run the requested migration or check mode."""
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
    p.add_argument("--confirm-migrate", action="store_true",
                   help="Skip the interactive dry-run prompt. Use only after a dry-run with the same flags.")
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

    load_dotenv(args.env_file, override=True)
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

    require_migrate_confirm(args)

    if not args.dry_run and not args.confirm_migrate:
        log.info("A real migrate writes to the target. Source stays read-only.")
        if not prompt_yes("Run a dry-run first?", default=True):
            log.error("Migration NOT started: dry-run is required first.")
            sys.exit(1)
        args.dry_run = True
        ctx.dry_run = True
        run_phases(ctx)
        args.dry_run = False
        ctx.dry_run = False
        if not prompt_yes("Dry-run finished. Start the real migrate now?", default=False):
            log.info("Migration not started.")
            sys.exit(0)

    if not args.dry_run:
        if args.skip_preflight:
            log.warning("Preflight skipped (--skip-preflight).")
        elif not run_preflight(ctx):
            log.error("Migration NOT started: preflight failed. Fix the FAIL items or pass --skip-preflight.")
            sys.exit(1)

    run_phases(ctx)

    if not args.dry_run:
        sys.exit(0 if verify(ctx) else 1)
