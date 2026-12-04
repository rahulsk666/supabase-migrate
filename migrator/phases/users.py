"""Phase: users (admin API + SQL for password hashes and bans)."""

import hashlib
from typing import Any

from supabase import Client

from migrator.config import log
from migrator.context import Ctx
from migrator.core.runner import query_db, retry
from migrator.core.sql import lit


def list_users(client: Client) -> list[Any]:
    """Fetch all auth users via paginated admin API calls."""
    users, page = [], 1
    while True:
        batch = retry(lambda p=page: client.auth.admin.list_users(page=p, per_page=1000))
        users.extend(batch)
        if len(batch) < 1000:
            return users
        page += 1


def read_password_hashes(ref: str) -> dict[str, str]:
    """Read non-empty encrypted password hashes from auth.users."""
    rows = query_db(ref, "select id::text as id, encrypted_password as h from auth.users "
                         "where coalesce(encrypted_password, '') <> ''")
    return {r["id"]: r["h"] for r in rows}


def password_fingerprints(ref: str) -> dict[str, str]:
    """Read MD5 fingerprints of password hashes without transferring raw hashes."""
    rows = query_db(ref, "select id::text as id, md5(encrypted_password) as f from auth.users "
                         "where coalesce(encrypted_password, '') <> ''")
    return {r["id"]: r["f"] for r in rows}


def read_bans(ref: str) -> dict[str, str]:
    """Read banned_until timestamps for banned users."""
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
    """Synchronize auth.users.banned_until values from source to target."""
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
