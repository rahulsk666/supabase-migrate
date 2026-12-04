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
