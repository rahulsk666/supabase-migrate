"""Retries, subprocess execution, and Supabase CLI / SQL helpers."""

import json
import os
import subprocess
import tempfile
import time
from typing import Any, Callable

import httpx
from supabase_auth.errors import AuthRetryableError

from migrator.config import log
from migrator.core.guards import SourceWriteBlocked, assert_cli_never_writes_source

RETRYABLE_SQLSTATES = {"40001", "40P01", "53300", "57014", "PGRST000", "PGRST001", "PGRST002", "PGRST003"}


class CliError(RuntimeError):
    """Error raised when a Supabase CLI invocation fails."""

    def __init__(self, message: str, transient: bool = False):
        super().__init__(message)
        self.transient = transient


TRANSIENT_HINTS = ("timeout", "timed out", "connection", "temporarily", "502", "503", "504", "reset by peer")


def is_retryable(exc: Exception) -> bool:
    """Return True if the exception represents a transient, retryable failure."""
    if isinstance(exc, SourceWriteBlocked):
        return False
    if isinstance(exc, (AuthRetryableError, httpx.TimeoutException, httpx.TransportError)):
        return True
    if isinstance(exc, CliError):
        return exc.transient
    status = getattr(exc, "status", None)
    response = getattr(exc, "response", None)
    if status is None and response is not None:
        status = getattr(response, "status_code", None)
    try:
        status = int(status) if status is not None else None
    except (TypeError, ValueError):
        status = None
    if status is not None:
        return status >= 500 or status in (408, 429)
    return True


def retry(fn: Callable, retries: int = 3, delay: float = 2.0) -> Any:
    """Run fn() with exponential backoff on retryable errors."""
    for attempt in range(1, retries + 1):
        try:
            return fn()
        except Exception as exc:
            if attempt == retries or not is_retryable(exc):
                raise
            wait = delay * (2 ** (attempt - 1))
            log.warning("Attempt %d/%d failed (%s). Retrying in %.1fs...", attempt, retries, exc, wait)
            time.sleep(wait)


def run_cmd(cmd: list[str], dry_run: bool = False, cwd: str | None = None) -> None:
    """Execute a CLI command after validating it cannot write to the source."""
    assert_cli_never_writes_source(cmd)
    log.info("CMD: %s", " ".join(cmd))
    if dry_run:
        return
    result = subprocess.run(cmd, capture_output=True, text=True, cwd=cwd)
    if result.returncode != 0:
        log.error("Command failed:\nSTDOUT: %s\nSTDERR: %s", result.stdout[-2000:], result.stderr[-2000:])
        raise RuntimeError(f"Command failed with exit code {result.returncode}")


def _parse_cli_json(out: str) -> Any:
    start = min((i for i in (out.find("{"), out.find("[")) if i >= 0), default=-1)
    return json.loads(out[start:]) if start >= 0 else None


def cli_json(cmd: list[str]) -> Any:
    """Run a Supabase CLI command that prints JSON and return the parsed output."""
    assert_cli_never_writes_source(cmd)
    res = subprocess.run(cmd, capture_output=True, text=True)
    data = _parse_cli_json(res.stdout)
    if res.returncode != 0 or data is None or (isinstance(data, dict) and data.get("_tag") == "Error"):
        message = data.get("error", {}).get("message") if isinstance(data, dict) else res.stderr[-300:]
        raise CliError(f"`{' '.join(cmd[:3])}` failed: {message}")
    return data


def query_db(ref: str, sql: str, read_only: bool = True) -> list[dict]:
    """Run SQL on a project through the Supabase CLI (your `supabase login`
    session) and return the rows. The SQL goes through a private temp file
    (never the command line) and neither SQL nor output is logged: they can
    contain password hashes, secrets or personal data."""
    with tempfile.NamedTemporaryFile("w", suffix=".sql", delete=False) as fh:
        fh.write(sql)
        sql_file = fh.name
    os.chmod(sql_file, 0o600)
    cmd = ["supabase", "db", "query", f"--remote={ref}", "-f", sql_file, "--output-format", "json"]
    cmd.append("--read-only" if read_only else "--yes")
    try:
        assert_cli_never_writes_source(cmd)
        res = subprocess.run(cmd, capture_output=True, text=True)
    finally:
        os.unlink(sql_file)
    try:
        data = _parse_cli_json(res.stdout)
    except json.JSONDecodeError:
        data = None
    if res.returncode != 0 or data is None or (isinstance(data, dict) and data.get("_tag") == "Error"):
        message = (data.get("error", {}) or {}).get("message") if isinstance(data, dict) else res.stderr[-300:]
        transient = any(h in str(message).lower() for h in TRANSIENT_HINTS)
        raise CliError(f"query on {ref} failed: {message}", transient=transient)
    rows = data.get("rows", data) if isinstance(data, dict) else data
    return rows or []
