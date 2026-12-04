"""Phase: storage (buckets and files)."""

from concurrent.futures import ThreadPoolExecutor, as_completed

from supabase import Client

from migrator.config import log
from migrator.context import Ctx
from migrator.core.runner import retry


def list_all_files(client: Client, bucket_id: str, prefix: str = "") -> list[dict]:
    """Recursively list all files in a storage bucket."""
    files, offset, page = [], 0, 100
    while True:
        items = retry(lambda o=offset: client.storage.from_(bucket_id).list(
            path=prefix, options={"limit": page, "offset": o, "sortBy": {"column": "name", "order": "asc"}}))
        if not items:
            break
        for item in items:
            name = item.get("name")
            if not name or name == ".emptyFolderPlaceholder":
                continue
            full = f"{prefix}/{name}".lstrip("/")
            if item.get("id") is None:
                files.extend(list_all_files(client, bucket_id, full))
            else:
                meta = item.get("metadata") or {}
                files.append({"path": full, "mimetype": meta.get("mimetype", "application/octet-stream"),
                              "etag": (meta.get("eTag") or "").strip('"'), "size": meta.get("size")})
        if len(items) < page:
            break
        offset += page
    return files


def same_file(a: dict | None, b: dict | None) -> bool:
    """Return True if two storage object metadata dicts match by eTag and size."""
    if not a or not b or not a.get("etag"):
        return False
    return a["etag"] == b.get("etag") and a.get("size") == b.get("size")


def migrate_storage(ctx: Ctx) -> None:
    """Create missing buckets and copy new or changed files to the target."""
    log.info("=== Storage ===")
    dst_buckets = {b.id for b in ctx.dst.storage.list_buckets()}
    for bucket in ctx.src.storage.list_buckets():
        b = bucket.id
        if b not in dst_buckets:
            log.info("Creating bucket on target: %s (public=%s)", b, bucket.public)
            if not ctx.dry_run:
                ctx.dst.storage.create_bucket(b, options={
                    "public": bucket.public, "file_size_limit": bucket.file_size_limit,
                    "allowed_mime_types": bucket.allowed_mime_types})
        src_files = list_all_files(ctx.src, b)
        existing = {f["path"]: f for f in list_all_files(ctx.dst, b)} if b in dst_buckets else {}
        todo = [f for f in src_files if not same_file(f, existing.get(f["path"]))]
        log.info("Bucket '%s': %d files, %d new or changed, %d unchanged.", b, len(src_files), len(todo),
                 len(src_files) - len(todo))
        if ctx.dry_run or not todo:
            continue

        def copy(f: dict) -> None:
            data = ctx.src.storage.from_(b).download(f["path"])
            ctx.dst.storage.from_(b).upload(f["path"], data,
                                            file_options={"content-type": f["mimetype"], "upsert": "true"})

        failed = []
        with ThreadPoolExecutor(max_workers=ctx.args.workers) as pool:
            futures = {pool.submit(retry, lambda f=f: copy(f), 3, 1.5): f["path"] for f in todo}
            for idx, fut in enumerate(as_completed(futures), 1):
                try:
                    fut.result()
                except Exception as exc:
                    log.error("Failed to copy %s/%s: %s", b, futures[fut], exc)
                    failed.append(futures[fut])
                if idx % 25 == 0 or idx == len(todo):
                    log.info("Bucket '%s': %d/%d copied", b, idx, len(todo))
        if failed:
            raise RuntimeError(f"Bucket '{b}': {len(failed)} files failed: {failed[:5]}")
    log.info("Storage complete.")
