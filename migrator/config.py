"""Configuration constants, logging setup, and environment validation."""

import logging
import os
import sys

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


def setup_logging(log_file: str) -> None:
    """Configure console + file logging and quiet noisy httpx logs."""
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(message)s",
        handlers=[logging.StreamHandler(sys.stdout), logging.FileHandler(log_file)],
    )
    logging.getLogger("httpx").setLevel(logging.WARNING)  # no per-request noise


def require_env(name: str) -> str:
    """Fetch a required environment variable or exit."""
    val = os.getenv(name)
    if not val:
        log.error("Missing required environment variable: %s", name)
        sys.exit(1)
    return val


def require_project(prefix: str) -> tuple[str, str, str]:
    """Read and validate SRC_* or DST_* project credentials from environment."""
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
