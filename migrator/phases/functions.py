"""Opt-in phase: Edge Functions and secrets."""

import tempfile
from pathlib import Path

from migrator.config import log
from migrator.context import Ctx
from migrator.core.runner import cli_json, run_cmd


def migrate_functions(ctx: Ctx) -> None:
    """Set function secrets and deploy Edge Functions from local dir or source."""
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
