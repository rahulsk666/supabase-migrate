"""SQL identifier and literal quoting helpers."""

import secrets


def ident(name: str) -> str:
    """Quote a SQL identifier."""
    return '"' + name.replace('"', '""') + '"'


def qualified(schema: str, table: str) -> str:
    """Return a schema-qualified quoted table name."""
    return f"{ident(schema)}.{ident(table)}"


def lit(value: str) -> str:
    """Quote a SQL string literal."""
    return "'" + value.replace("'", "''") + "'"


def dollar_quote(payload: str) -> str:
    """Dollar-quote a string with a random tag that can't occur in it."""
    while True:
        tag = f"$j{secrets.token_hex(6)}$"
        if tag not in payload:
            return f"{tag}{payload}{tag}"
