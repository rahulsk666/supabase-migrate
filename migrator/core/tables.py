"""Table discovery, column metadata, exact JSON handling, and row diffing."""

import json
import sys
from decimal import Decimal
from typing import Any

from migrator.config import DIFF_IGNORE, PAGE_SIZE, log
from migrator.context import Ctx
from migrator.core.runner import query_db, retry
from migrator.core.sql import ident, lit, qualified


def discover_tables(ref: str, schemas: list[str]) -> dict[tuple[str, str], dict]:
    """Tables (incl. partitioned parents, excl. partitions) and their primary keys."""
    if not schemas:
        return {}
    rows = query_db(ref, f"""
        select n.nspname as s, c.relname as t,
               coalesce((select json_agg(a.attname order by k.ord)
                         from pg_index i
                         cross join lateral unnest(i.indkey) with ordinality as k(attnum, ord)
                         join pg_attribute a on a.attrelid = i.indrelid and a.attnum = k.attnum
                         where i.indrelid = c.oid and i.indisprimary), '[]'::json) as pk
        from pg_class c join pg_namespace n on n.oid = c.relnamespace
        where c.relkind in ('r', 'p') and not c.relispartition
          and n.nspname = any(array[{', '.join(lit(s) for s in schemas)}])
        order by 1, 2
    """)
    out = {}
    for r in rows:
        pk = r["pk"] if isinstance(r["pk"], list) else json.loads(r["pk"] or "[]")
        out[(r["s"], r["t"])] = {"pk": pk}
    return out


def select_tables(tables: dict[tuple[str, str], dict], only: set[tuple[str, str]] | None) -> dict:
    """Filter discovered tables to `--tables` if specified."""
    if not only:
        return tables
    unknown = sorted(f"{s}.{t}" for s, t in only - set(tables))
    if unknown:
        log.error("Unknown table(s) in --tables: %s", ", ".join(unknown))
        sys.exit(1)
    return {k: v for k, v in tables.items() if k in only}


def column_meta(ref: str, schemas: list[str]) -> dict[tuple[str, str], dict]:
    """Per table: insertable columns, whether identity ALWAYS needs OVERRIDING
    SYSTEM VALUE, and sequence-backed columns (to move sequences on after a copy)."""
    if not schemas:
        return {}
    rows = query_db(ref, f"""
        select table_schema as s, table_name as t, column_name as c,
               is_generated as g, identity_generation as ig,
               coalesce(column_default like 'nextval(%%', false) as serial
        from information_schema.columns
        where table_schema = any(array[{', '.join(lit(s) for s in schemas)}])
        order by table_schema, table_name, ordinal_position
    """.replace("%%", "%"))
    meta: dict[tuple[str, str], dict] = {}
    for r in rows:
        m = meta.setdefault((r["s"], r["t"]), {"cols": [], "insertable": [], "overriding": False, "seq": []})
        m["cols"].append(r["c"])
        if r["g"] != "ALWAYS":
            m["insertable"].append(r["c"])
        if r["ig"] == "ALWAYS":
            m["overriding"] = True
        if r["ig"] or r["serial"]:
            m["seq"].append(r["c"])
    return meta


def _exact_json(text: str) -> Any:
    """Parse JSON keeping numbers exact (big integers, numeric scale)."""
    return json.loads(text, parse_float=Decimal)


def dumps_exact(value: Any) -> str:
    """Serialise to JSON writing Decimals as number tokens (not strings), so
    numbers keep their exact value and type, also inside json/jsonb columns."""
    if isinstance(value, Decimal):
        return str(value)
    if isinstance(value, dict):
        return "{" + ",".join(f"{json.dumps(str(k))}:{dumps_exact(v)}" for k, v in value.items()) + "}"
    if isinstance(value, (list, tuple)):
        return "[" + ",".join(dumps_exact(v) for v in value) + "]"
    return json.dumps(value)


def fetch_rows(ref: str, schema: str, table: str, pk: list[str], columns: str = "*") -> list[dict]:
    """All rows of a table as JSON objects, paged by primary key. Read-only.
    Rows come back as JSON *text*: the CLI would otherwise re-encode numbers
    as 64-bit floats and corrupt big integers and numerics."""
    q = qualified(schema, table)
    if not pk:
        sql = f"select coalesce(json_agg(x), '[]'::json)::text as rows from (select {columns} from {q}) x"
        return _exact_json(retry(lambda: query_db(ref, sql))[0]["rows"])
    order = ", ".join(ident(c) for c in pk)
    out, offset = [], 0
    while True:
        sql = (f"select coalesce(json_agg(x), '[]'::json)::text as rows from "
               f"(select {columns} from {q} order by {order} limit {PAGE_SIZE} offset {offset}) x")
        page = _exact_json(retry(lambda s=sql: query_db(ref, s))[0]["rows"])
        out.extend(page)
        if len(page) < PAGE_SIZE:
            return out
        offset += PAGE_SIZE


def row_key(row: dict, pk: list[str]) -> str:
    """Serialize primary key values of a row into a stable dictionary key."""
    return json.dumps([row.get(c) for c in pk], default=str)


def diff_table(ctx: Ctx, schema: str, table: str, pk: list[str]) -> dict[str, Any]:
    """Compare one table between projects (source values with storage URLs
    rewritten, so expected URL differences don't count). Read-only on both."""
    where = f"{schema}.{table}"
    src_rows = [ctx.compare_rewriter.apply(r, where) for r in fetch_rows(ctx.src_ref, schema, table, pk)]
    dst_rows = fetch_rows(ctx.dst_ref, schema, table, pk)
    if not pk:  # compare as multisets of rows
        enc = lambda r: json.dumps(r, sort_keys=True, default=str)  # noqa: E731
        same = sorted(map(enc, src_rows)) == sorted(map(enc, dst_rows))
        return {"no_pk": True, "src_rows": src_rows, "same": same,
                "only_src": [], "only_dst": [], "changed": {}}
    s = {row_key(r, pk): r for r in src_rows}
    d = {row_key(r, pk): r for r in dst_rows}
    changed = {}
    for k, r in s.items():
        o = d.get(k)
        if o is not None:
            cols = [c for c, v in r.items() if c not in DIFF_IGNORE and o.get(c) != v]
            if cols:
                changed[k] = cols
    return {"no_pk": False, "src_rows": s, "dst_rows": d,
            "only_src": [k for k in s if k not in d], "only_dst": [k for k in d if k not in s],
            "changed": changed}
