"""Diff reporting and count verification between source and target."""

from migrator.config import log
from migrator.context import Ctx
from migrator.core.runner import query_db
from migrator.core.sql import qualified
from migrator.core.tables import diff_table, discover_tables, select_tables
from migrator.phases.storage import list_all_files, same_file
from migrator.phases.users import list_users, password_fingerprints, read_bans, user_changes


def report_changes(ctx: Ctx, samples: int = 5) -> int:
    """Report row-, user-, and file-level differences between source and target."""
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
    """Return total row count for a table."""
    return int(query_db(ref, f"select count(*) as n from {qualified(schema, table)}")[0]["n"])


def verify(ctx: Ctx) -> bool:
    """Compare user, password, ban, row, and storage file counts between projects."""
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
