"""Storage URL rewriting across migrated records and user metadata."""

from typing import Any


class UrlRewriter:
    """Swap the source project's Storage URL prefix for the target's in any
    string (including inside JSON values). Bucket names and paths are copied
    unchanged, so only the host differs."""

    def __init__(self, src_url: str, dst_url: str) -> None:
        self.old = f"{src_url}/storage/v1/"
        self.new = f"{dst_url}/storage/v1/"
        self.old_host = src_url.split("://", 1)[-1]
        self.rewritten = 0
        self.leftover: dict[str, int] = {}

    def apply(self, value: Any, where: str = "") -> Any:
        if isinstance(value, str):
            if self.old in value:
                self.rewritten += 1
                value = value.replace(self.old, self.new)
            if self.old_host in value:
                self.leftover[where] = self.leftover.get(where, 0) + 1
            return value
        if isinstance(value, dict):
            return {k: self.apply(v, where) for k, v in value.items()}
        if isinstance(value, list):
            return [self.apply(v, where) for v in value]
        return value
