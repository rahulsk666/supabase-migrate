"""Localhost-only UI server for supabase-migrate.

Binds to 127.0.0.1. Secret keys stay on this machine. The existing CLI is the
engine: this process writes a temp env file, runs the migrator as a subprocess,
and streams logs to the browser.
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import subprocess
import sys
import tempfile
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

from migrator.credentials import CredentialError, credentials_from_form, run_fingerprint

HOST = "127.0.0.1"
DEFAULT_PORT = 8765
STATIC_DIR = Path(__file__).resolve().parent / "static"
ROOT = Path(__file__).resolve().parent.parent
ACTIONS = ("preflight", "dry-run", "diff", "migrate", "verify")
FLAG_KEYS = (
    "project_dir",
    "functions_env",
    "schema_from",
    "skip_schema",
    "skip_users",
    "skip_data",
    "skip_storage",
    "keep_extra_rows",
    "with_functions",
    "post_migrate",
)


class JobState:
    """In-memory job, log, and dry-run fingerprint state."""

    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.running = False
        self.action = ""
        self.lines: list[str] = []
        self.exit_code: int | None = None
        self.dry_run_fingerprint = ""
        self.waiters: list[threading.Event] = []

    def snapshot(self) -> dict[str, Any]:
        with self.lock:
            return {
                "running": self.running,
                "action": self.action,
                "exit_code": self.exit_code,
                "dry_run_ok": bool(self.dry_run_fingerprint),
                "lines": list(self.lines),
            }

    def append(self, line: str) -> None:
        with self.lock:
            self.lines.append(line)
            waiters = list(self.waiters)
        for waiter in waiters:
            waiter.set()

    def subscribe(self) -> threading.Event:
        event = threading.Event()
        with self.lock:
            self.waiters.append(event)
        return event

    def unsubscribe(self, event: threading.Event) -> None:
        with self.lock:
            if event in self.waiters:
                self.waiters.remove(event)


STATE = JobState()


def normalize_flags(raw: dict[str, Any]) -> dict[str, Any]:
    """Keep only the flags that change a run."""
    flags: dict[str, Any] = {}
    for key in FLAG_KEYS:
        value = raw.get(key, False if key.startswith(("skip_", "keep_", "with_", "post_")) else "")
        if key in ("skip_schema", "skip_users", "skip_data", "skip_storage",
                   "keep_extra_rows", "with_functions", "post_migrate"):
            flags[key] = bool(value)
        else:
            flags[key] = str(value or "").strip()
    if flags["schema_from"] not in ("", "migrations", "source"):
        raise CredentialError("schema_from must be migrations or source.")
    return flags


def cli_args(action: str, flags: dict[str, Any], env_file: str, log_file: str) -> list[str]:
    """Build the migrator CLI command for one UI action."""
    cmd = [sys.executable, "-u", str(ROOT / "supabase_migrate.py"),
           "--env-file", env_file, "--log-file", log_file]
    if flags["project_dir"]:
        cmd += ["--project-dir", flags["project_dir"]]
    if flags["schema_from"]:
        cmd += ["--schema-from", flags["schema_from"]]
    if flags["functions_env"]:
        cmd += ["--functions-env", flags["functions_env"]]
    for flag, option in (
        ("skip_schema", "--skip-schema"),
        ("skip_users", "--skip-users"),
        ("skip_data", "--skip-data"),
        ("skip_storage", "--skip-storage"),
        ("keep_extra_rows", "--keep-extra-rows"),
        ("with_functions", "--with-functions"),
        ("post_migrate", "--post-migrate"),
    ):
        if flags[flag]:
            cmd.append(option)
    if action == "preflight":
        cmd.append("--preflight")
    elif action == "dry-run":
        cmd.append("--dry-run")
    elif action == "diff":
        cmd.append("--diff")
    elif action == "verify":
        cmd.append("--verify-only")
    elif action == "migrate":
        cmd.append("--confirm-migrate")
    else:
        raise CredentialError(f"Unknown action: {action}")
    return cmd


def write_env_file(path: Path, creds: dict[str, str]) -> None:
    """Write credentials to a private temp file."""
    lines = [f"{key}={value}" for key, value in creds.items()]
    path.write_text("\n".join(lines) + "\n")
    os.chmod(path, 0o600)


def run_job(action: str, creds: dict[str, str], flags: dict[str, Any], fingerprint: str) -> None:
    """Run one migrator subprocess and stream its output into STATE."""
    tmp = Path(tempfile.mkdtemp(prefix="supabase-migrate-ui-"))
    env_file = tmp / ".env"
    log_file = tmp / "migration.log"
    try:
        write_env_file(env_file, creds)
        cmd = cli_args(action, flags, str(env_file), str(log_file))
        STATE.append(f"$ {' '.join(cmd[2:])}")
        env = os.environ.copy()
        env["PYTHONUNBUFFERED"] = "1"
        proc = subprocess.Popen(
            cmd,
            cwd=str(ROOT),
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            env=env,
        )
        assert proc.stdout is not None
        for line in proc.stdout:
            STATE.append(line.rstrip("\n"))
        code = proc.wait()
        with STATE.lock:
            STATE.exit_code = code
            if action == "dry-run" and code == 0:
                STATE.dry_run_fingerprint = fingerprint
            elif action == "migrate":
                STATE.dry_run_fingerprint = ""
        STATE.append(f"exit {code}")
    except Exception as exc:
        STATE.append(f"UI error: {exc}")
        with STATE.lock:
            STATE.exit_code = 1
    finally:
        shutil.rmtree(tmp, ignore_errors=True)
        with STATE.lock:
            STATE.running = False
            waiters = list(STATE.waiters)
        for waiter in waiters:
            waiter.set()


def start_job(payload: dict[str, Any]) -> tuple[int, dict[str, Any]]:
    """Validate a UI request and start the matching migrator action."""
    action = str(payload.get("action") or "")
    if action not in ACTIONS:
        return 400, {"error": "Unknown action."}
    try:
        creds = credentials_from_form(
            str(payload.get("src_url") or ""),
            str(payload.get("src_key") or ""),
            str(payload.get("dst_url") or ""),
            str(payload.get("dst_key") or ""),
        )
        flags = normalize_flags(payload)
        fingerprint = run_fingerprint(creds, flags)
    except CredentialError as exc:
        return 400, {"error": str(exc)}

    with STATE.lock:
        if STATE.running:
            return 409, {"error": "A run is already in progress."}
        if action == "migrate" and STATE.dry_run_fingerprint != fingerprint:
            return 409, {
                "error": "Run a dry-run first with the same source, target, and flags.",
                "need_dry_run": True,
            }
        STATE.running = True
        STATE.action = action
        STATE.lines = []
        STATE.exit_code = None

    thread = threading.Thread(target=run_job, args=(action, creds, flags, fingerprint), daemon=True)
    thread.start()
    return 202, {"ok": True, "action": action}


def local_status() -> dict[str, Any]:
    """CLI availability for the UI header. Does not touch either project."""
    try:
        version = subprocess.run(["supabase", "--version"], capture_output=True, text=True).stdout.strip()
    except OSError:
        version = ""
    snap = STATE.snapshot()
    snap["cli"] = version or "not found"
    snap["host"] = HOST
    return snap


class Handler(BaseHTTPRequestHandler):
    """Serve the local UI and JSON/SSE endpoints."""

    server_version = "supabase-migrate-ui"

    def log_message(self, format: str, *args: Any) -> None:
        return

    def _host_ok(self) -> bool:
        host = (self.headers.get("Host") or "").split(":")[0]
        return host in ("127.0.0.1", "localhost")

    def _send(self, code: int, body: bytes, content_type: str) -> None:
        self.send_response(code)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def _json(self, code: int, payload: dict[str, Any]) -> None:
        self._send(code, json.dumps(payload).encode(), "application/json; charset=utf-8")

    def do_GET(self) -> None:  # noqa: N802
        if not self._host_ok():
            self._json(403, {"error": "Local UI only."})
            return
        path = urlparse(self.path).path
        if path in ("/", "/index.html"):
            page = (STATIC_DIR / "index.html").read_bytes()
            self._send(200, page, "text/html; charset=utf-8")
            return
        if path == "/api/status":
            self._json(200, local_status())
            return
        if path == "/api/events":
            self._sse()
            return
        self._json(404, {"error": "Not found."})

    def do_POST(self) -> None:  # noqa: N802
        if not self._host_ok():
            self._json(403, {"error": "Local UI only."})
            return
        if urlparse(self.path).path != "/api/run":
            self._json(404, {"error": "Not found."})
            return
        length = int(self.headers.get("Content-Length") or 0)
        if length > 100_000:
            self._json(413, {"error": "Request too large."})
            return
        try:
            payload = json.loads(self.rfile.read(length) or b"{}")
        except json.JSONDecodeError:
            self._json(400, {"error": "Invalid JSON."})
            return
        if not isinstance(payload, dict):
            self._json(400, {"error": "Invalid JSON."})
            return
        code, body = start_job(payload)
        self._json(code, body)

    def _sse(self) -> None:
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.send_header("Cache-Control", "no-store")
        self.send_header("Connection", "keep-alive")
        self.end_headers()
        sent = 0
        event = STATE.subscribe()
        try:
            while True:
                snap = STATE.snapshot()
                lines = snap["lines"]
                while sent < len(lines):
                    data = json.dumps({"line": lines[sent]})
                    self.wfile.write(f"data: {data}\n\n".encode())
                    sent += 1
                if not snap["running"] and sent >= len(lines) and snap["exit_code"] is not None:
                    done = json.dumps({"done": True, "exit_code": snap["exit_code"],
                                       "dry_run_ok": snap["dry_run_ok"]})
                    self.wfile.write(f"data: {done}\n\n".encode())
                    self.wfile.flush()
                    return
                self.wfile.flush()
                event.wait(timeout=0.5)
                event.clear()
        except (BrokenPipeError, ConnectionResetError):
            return
        finally:
            STATE.unsubscribe(event)


def make_server(port: int = DEFAULT_PORT) -> ThreadingHTTPServer:
    """Create a server bound only to localhost."""
    server = ThreadingHTTPServer((HOST, port), Handler)
    if server.server_address[0] != HOST:
        server.server_close()
        raise RuntimeError("UI server must bind to 127.0.0.1.")
    return server


def main() -> None:
    parser = argparse.ArgumentParser(description="Local UI for supabase-migrate. Binds to 127.0.0.1 only.")
    parser.add_argument("--port", type=int, default=DEFAULT_PORT)
    args = parser.parse_args()
    server = make_server(args.port)
    print(f"supabase-migrate UI: http://{HOST}:{args.port}", flush=True)
    print("Source stays read-only. A real migrate requires a dry-run first.", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nStopped.", flush=True)
    finally:
        server.server_close()


if __name__ == "__main__":
    main()
