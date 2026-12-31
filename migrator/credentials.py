"""Parse project URLs and reject keys that cannot run a migration."""

from __future__ import annotations

import base64
import hashlib
import json
import re
from typing import Any
from urllib.parse import urlparse

SECRET_PREFIX = "sb_secret_"
PUBLISHABLE_PREFIX = "sb_publishable_"
PROJECT_URL = re.compile(
    r"^https://([a-z0-9]{20})\.supabase\.co$",
    re.IGNORECASE,
)


class CredentialError(ValueError):
    """Raised when a URL or key cannot be used for a migration."""


def parse_project_url(url: str) -> tuple[str, str]:
    """Return (project_ref, normalized_url) from a Supabase project URL."""
    raw = (url or "").strip().rstrip("/")
    parsed = urlparse(raw)
    if parsed.scheme != "https" or parsed.path not in ("", "/") or parsed.query or parsed.fragment:
        raise CredentialError("URL must look like https://<project-ref>.supabase.co")
    match = PROJECT_URL.match(raw)
    if not match:
        raise CredentialError("URL must look like https://<project-ref>.supabase.co")
    ref = match.group(1).lower()
    return ref, f"https://{ref}.supabase.co"


def _jwt_role(key: str) -> str | None:
    """Read the role claim from a legacy JWT API key, without verifying it."""
    parts = key.split(".")
    if len(parts) != 3:
        return None
    payload = parts[1] + "=" * (-len(parts[1]) % 4)
    try:
        data = json.loads(base64.urlsafe_b64decode(payload.encode()))
    except (ValueError, json.JSONDecodeError):
        return None
    role = data.get("role")
    return str(role) if role else None


def validate_secret_key(key: str, label: str) -> str:
    """Accept only a secret key. Anon, publishable, and other keys are refused."""
    value = (key or "").strip()
    if not value:
        raise CredentialError(f"{label} secret key is required.")
    if value.startswith(PUBLISHABLE_PREFIX) or value.startswith("sb_anon"):
        raise CredentialError(
            f"{label} key is a publishable/anon key. Migration needs a secret key starting with sb_secret_."
        )
    role = _jwt_role(value) if value.startswith("eyJ") else None
    if role in ("anon", "authenticated"):
        raise CredentialError(
            f"{label} key is an anon key. Migration needs a secret key starting with sb_secret_."
        )
    if not value.startswith(SECRET_PREFIX):
        raise CredentialError(f"{label} key must be a secret key starting with sb_secret_.")
    return value


def credentials_from_form(src_url: str, src_key: str, dst_url: str, dst_key: str) -> dict[str, str]:
    """Validate form credentials and derive project refs from the URLs."""
    src_ref, src_norm = parse_project_url(src_url)
    dst_ref, dst_norm = parse_project_url(dst_url)
    if src_ref == dst_ref:
        raise CredentialError("Source and target must be different projects.")
    return {
        "SRC_PROJECT_REF": src_ref,
        "SRC_URL": src_norm,
        "SRC_SECRET_KEY": validate_secret_key(src_key, "Source"),
        "DST_PROJECT_REF": dst_ref,
        "DST_URL": dst_norm,
        "DST_SECRET_KEY": validate_secret_key(dst_key, "Target"),
    }


def run_fingerprint(creds: dict[str, str], flags: dict[str, Any]) -> str:
    """Stable fingerprint of the projects and flags a dry-run covered.

    Secret keys are hashed, never stored in the fingerprint itself.
    """
    payload = {
        "src_ref": creds["SRC_PROJECT_REF"],
        "dst_ref": creds["DST_PROJECT_REF"],
        "src_url": creds["SRC_URL"],
        "dst_url": creds["DST_URL"],
        "src_key": hashlib.sha256(creds["SRC_SECRET_KEY"].encode()).hexdigest(),
        "dst_key": hashlib.sha256(creds["DST_SECRET_KEY"].encode()).hexdigest(),
        "flags": flags,
    }
    blob = json.dumps(payload, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(blob.encode()).hexdigest()
