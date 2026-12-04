"""Phase: schema (push migrations or dump source schema)."""

import tempfile
from pathlib import Path

from migrator.config import log
from migrator.context import Ctx
from migrator.core.runner import query_db, run_cmd


def migrate_schema(ctx: Ctx) -> None:
    """Apply target schema from local migrations or a dump of the source."""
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
