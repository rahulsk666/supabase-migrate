"""Phase: data (read-only SQL on source, triggers-off SQL on target)."""

from migrator.config import WRITE_PAYLOAD_BYTES, log
from migrator.context import Ctx
from migrator.core.runner import query_db, retry
from migrator.core.sql import dollar_quote, ident, lit, qualified
from migrator.core.tables import column_meta, diff_table, discover_tables, dumps_exact, select_tables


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
    """Compare and synchronize all selected app-schema tables."""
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
