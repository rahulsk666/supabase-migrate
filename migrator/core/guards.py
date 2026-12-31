"""Read-only guards ensuring the source project is never modified."""

import httpx
from supabase import Client, create_client
from supabase.lib.client_options import SyncClientOptions


class SourceWriteBlocked(RuntimeError):
    """Raised when an API request or CLI command attempts to write to the source."""


def _block_source_writes(request: httpx.Request) -> None:
    """API guard: only GET/HEAD (plus Storage's list endpoint, a read that uses
    POST) may reach the source project."""
    if request.method in ("GET", "HEAD"):
        return
    if request.method == "POST" and request.url.path.startswith("/storage/v1/object/list/"):
        return
    raise SourceWriteBlocked(f"Blocked {request.method} {request.url.path} on the SOURCE project.")


def create_source_client(url: str, key: str) -> Client:
    """Create a Supabase client with read-only request hooks attached."""
    http = httpx.Client(event_hooks={"request": [_block_source_writes]}, timeout=120)
    client = create_client(url, key, options=SyncClientOptions(httpx_client=http))
    auth_http = client.auth._http_client  # auth keeps its own HTTP client: guard it too
    auth_http.event_hooks["request"] = [*auth_http.event_hooks.get("request", []), _block_source_writes]
    return client


SOURCE_REF = ""  # set via arm_cli_guard(); arms the CLI guard

# The only CLI commands allowed to name the source project. All of them read.
SOURCE_READ_COMMANDS = {
    ("config", "pull"),       # writes only a local temp file
    ("migration", "list"),
    ("db", "query"),          # only together with --read-only
    ("db", "dump"),           # pg_dump: reads, writes a local file
    ("functions", "list"),
    ("functions", "download"),  # writes only a local temp folder
}


def arm_cli_guard(ref: str) -> None:
    """Arm the CLI guard with the source project ref."""
    global SOURCE_REF
    SOURCE_REF = ref


def assert_cli_never_writes_source(cmd: list[str]) -> None:
    """CLI guard: refuse any `supabase` command that could change the source."""
    if not SOURCE_REF:
        raise SourceWriteBlocked("Source project ref not set: refusing to run Supabase CLI commands.")
    if cmd[:1] != ["supabase"] or not any(SOURCE_REF in arg for arg in cmd):
        return
    sub = tuple(cmd[1:3])
    allowed = sub in SOURCE_READ_COMMANDS and (sub != ("db", "query") or "--read-only" in cmd)
    if not allowed or "--yes" in cmd:
        raise SourceWriteBlocked(f"Blocked `supabase {' '.join(sub)}` against the SOURCE project.")
