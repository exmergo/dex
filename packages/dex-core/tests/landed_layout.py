"""The layout a raw log is recognized by (#2114), written as DDL and rows.

Shared by the DuckDB tests and the live cases, so each warehouse is held to one answer.
Two connections, each with its logs in one namespace and its ledger in another. ``shop``
has a log for each delete rule; ``crm`` has one ordered by when it was seen, whose
payload is text.

``PLANTED`` marks every payload, key, cursor and error: none may reach a report.
"""

from __future__ import annotations

from collections.abc import Callable, Iterable, Mapping
from typing import Any

PLANTED = "MARKER"

LOG = (
    ("_dex_stream", "text"),
    ("_dex_key", "text"),
    ("_dex_op", "text"),
    ("_dex_payload", "text"),
    ("_dex_observed_at", "timestamp"),
    ("_dex_run_id", "text"),
    ("_dex_seq", "integer"),
)
REQUESTS = (
    ("contract_version", "text"),
    ("request_id", "text"),
    ("verb", "text"),
    ("connection", "text"),
    ("status", "text"),
    ("reason_code", "text"),
    ("at", "timestamp"),
    ("result", "text"),
)
RUNS = (
    ("contract_version", "text"),
    ("run_id", "text"),
    ("request_id", "text"),
    ("stream", "text"),
    ("event", "text"),
    ("at", "timestamp"),
    ("slice", "text"),
    ("started_at", "timestamp"),
    ("kind", "text"),
    ("refresh", "text"),
    ("complete", "boolean"),
    ("cursor_end", "text"),
)
STREAMS = (
    ("contract_version", "text"),
    ("stream", "text"),
    ("landing_table", "text"),
    ("connector", "text"),
    ("at", "timestamp"),
    ("kind", "text"),
    ("key", "text"),
    ("delete_rule", "text"),
    ("order_rule", "text"),
    ("payload_format", "text"),
)

BY_UPDATED = '{"by":"cursor","path":"updated_at","type":"timestamp"}'
OBSERVED = '{"by":"observed"}'

#: Each stream's contract: kind, key, delete rule, order rule, payload format.
CONTRACTS = {
    "shop.events": ("change", '["id"]', "none", OBSERVED, "json"),
    "shop.orders": ("change", '["id"]', "tombstone", BY_UPDATED, "json"),
    "shop.deals": ("change", '["id"]', "absent_from_full", BY_UPDATED, "json"),
    "shop.products": ("full_only", '["id"]', "absent_from_full", OBSERVED, "json"),
    "shop.usage_daily": (
        "full_only",
        '["day","{parent.id}"]',
        "absent_from_slice",
        OBSERVED,
        "json",
    ),
    "crm.notes": ("full_only", "[]", "absent_from_full", OBSERVED, "text"),
}


def at(hour: int, day: int = 1) -> str:
    return f"2026-03-{day:02d} {hour:02d}:00:00"


def stream_row(stream: str, table: str, /, *, hour: int = 0, **change: Any) -> tuple:
    kind, key, rule, order, payload = CONTRACTS[stream]
    row = {
        "contract_version": "1",
        "stream": stream,
        "landing_table": table,
        "connector": stream.partition(".")[0],
        "at": at(hour),
        "kind": kind,
        "key": key,
        "delete_rule": rule,
        "order_rule": order,
        "payload_format": payload,
        **change,
    }
    return tuple(row[name] for name, _type in STREAMS)


def run_rows(
    stream: str,
    run: str,
    hour: int,
    *,
    event: str = "committed",
    complete: bool = True,
    refresh: str = "full",
    window: str | None = None,
) -> list[tuple]:
    kind = CONTRACTS[stream][0]
    shared = ("1", run, f"request-{run}", stream)
    tail = (window, at(hour), kind, refresh)
    return [
        (*shared, "started", at(hour), *tail, None, None),
        (*shared, event, at(hour), *tail, complete, PLANTED),
    ]


def log_rows(stream: str, run: str, hour: int, count: int = 3) -> list[tuple]:
    body = "{" + f'"id": "{PLANTED}", "updated_at": "{at(hour)}Z"' + "}"
    payload = PLANTED if CONTRACTS[stream][4] == "text" else body
    return [
        (stream, f"{PLANTED}-{n}", "upsert", payload, at(hour), run, n)
        for n in range(count)
    ]


def tables(
    connection: str, name: Callable[[str], str] = lambda table: table
) -> tuple[dict[str, tuple], dict[str, tuple]]:
    """``(logs, ledger)`` of one connection: table to ``(columns, rows)``. ``name``
    gives the landing table as the ledger spells it."""

    logs: dict[str, tuple] = {}
    runs: list[tuple] = []
    streams: list[tuple] = []
    for stream in CONTRACTS:
        owner, _, table = stream.partition(".")
        if owner != connection:
            continue
        rows: list[tuple] = []
        window = "w1" if table == "usage_daily" else None
        # Two complete loads, and a failed one after them that says nothing.
        for run, hour in ((f"{table}-1", 8), (f"{table}-2", 9)):
            rows += log_rows(stream, run, hour)
            runs += run_rows(stream, run, hour, window=window)
        runs += run_rows(
            stream, f"{table}-3", 10, event="failed", complete=False, window=window
        )
        streams.append(stream_row(stream, name(table)))
        logs[table] = (LOG, rows)
    asked = [("1", "request-1", "sync", connection, "succeeded", None, at(8), PLANTED)]
    ledger = {
        "requests": (REQUESTS, asked),
        "runs": (RUNS, runs),
        "streams": (STREAMS, streams),
    }
    return logs, ledger


def literal(value: Any, kind: str) -> str:
    if value is None:
        return "NULL"
    if kind == "text":
        return "'" + value.replace("'", "''") + "'"
    if kind == "timestamp":
        return f"TIMESTAMP '{value}'"
    return str(value).lower() if kind == "boolean" else str(value)


def statements(
    relation: str,
    columns: Iterable[tuple[str, str]],
    rows: list[tuple],
    types: Mapping[str, str],
    quote: str = '"',
) -> list[str]:
    """The table and its rows, in SQL every warehouse here reads."""

    columns = list(columns)
    defined = ", ".join(f"{quote}{n}{quote} {types[kind]}" for n, kind in columns)
    out = [f"CREATE TABLE {relation} ({defined})"]
    if rows:
        values = ", ".join(
            "("
            + ", ".join(literal(v, k) for v, (_n, k) in zip(row, columns, strict=True))
            + ")"
            for row in rows
        )
        out.append(f"INSERT INTO {relation} VALUES {values}")  # noqa: S608
    return out


DUCKDB_TYPES = {
    "text": "VARCHAR",
    "timestamp": "TIMESTAMP",
    "integer": "BIGINT",
    "boolean": "BOOLEAN",
}


def land_duckdb(
    path: Any,
    connections: Iterable[str] = ("shop", "crm"),
    *,
    qualified: bool = True,
) -> None:
    """Both connections in a DuckDB file, beside two tables of another kind."""

    import duckdb

    database = str(path).rsplit("/", 1)[-1].removesuffix(".duckdb")
    conn = duckdb.connect(str(path))
    for connection in connections:
        prefix = f"{database}." if qualified else ""
        logs, ledger = tables(
            connection, lambda t, c=connection, p=prefix: f"{p}raw_{c}.{t}"
        )
        for schema, held in (
            (f"raw_{connection}", logs),
            (f"{connection}_log", ledger),
        ):
            conn.execute(f"CREATE SCHEMA {schema}")
            for table, (columns, rows) in held.items():
                for sql in statements(f"{schema}.{table}", columns, rows, DUCKDB_TYPES):
                    conn.execute(sql)
    conn.execute(
        "CREATE TABLE customers AS SELECT i AS customer_id FROM range(20) t(i)"
    )
    conn.execute(
        "CREATE TABLE payments AS SELECT i AS payment_id, i % 20 AS customer_id "
        "FROM range(60) t(i)"
    )
    conn.close()
