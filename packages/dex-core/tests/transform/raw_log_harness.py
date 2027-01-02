"""One raw log per staging recipe, landed in steps, with the rows each step owes.

The harness behind ``test_raw_log_recipes.py`` on DuckDB and each connector's live case,
so every warehouse is held to the same rows. It drives the CLI a user drives: the logs
are declared, profiled, scaffolded, applied and built, then more loads land and the
models are built again.

The logs have the seven-column layout the declaration's documentation uses, beside one
``runs`` relation they share:

- ``orders``: ``tombstone``, ordered by a time in its payload;
- ``products``: ``absent_from_full``, every load full;
- ``deals``: ``absent_from_full``, some loads full;
- ``usage_daily``: ``absent_from_slice``.
"""

from __future__ import annotations

import json
from collections.abc import Callable, Iterable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import yaml

LOGS = ("orders", "products", "deals", "usage_daily")
WIDE = "1" * 60 + ".25"

LOG_COLUMNS = (
    ("_dex_stream", "text"),
    ("_dex_key", "text"),
    ("_dex_op", "text"),
    ("_dex_payload", "text"),
    ("_dex_observed_at", "timestamp"),
    ("_dex_run_id", "text"),
    ("_dex_seq", "integer"),
)
RUN_COLUMNS = (
    ("run_id", "text"),
    ("stream", "text"),
    ("event", "text"),
    ("started_at", "timestamp"),
    ("complete", "boolean"),
    ("refresh", "text"),
    ("slice", "text"),
)


def at(hour: int, day: int = 1) -> str:
    return f"2026-03-{day:02d} {hour:02d}:00:00"


@dataclass
class Landing:
    """Rows to append, by relation: the logs and ``runs``."""

    rows: dict[str, list[tuple[Any, ...]]] = field(default_factory=dict)

    def load(
        self,
        log: str,
        run: str,
        hour: int,
        records: Iterable[tuple[str, str | None]],
        *,
        event: str = "committed",
        complete: bool = True,
        refresh: str = "full",
        window: str | None = None,
        day: int = 1,
        op: str = "upsert",
    ) -> Landing:
        """One load of ``log``: its rows, and its events in ``runs``."""

        stream = f"shop.{log}"
        runs = self.rows.setdefault("runs", [])
        runs.append((run, stream, "started", at(hour, day), None, refresh, window))
        runs.append((run, stream, event, at(hour, day), complete, refresh, window))
        for seq, (key, payload) in enumerate(records):
            self.rows.setdefault(log, []).append(
                (stream, key, op, payload, at(hour, day), run, seq)
            )
        return self


def order(updated: str, status: str, amount: str = "1") -> str:
    return (
        f'{{"updated_at": "{updated}", "status": "{status}", "amount": {amount}, '
        '"customer": {"id": "c1"}}'
    )


def first() -> Landing:
    """The first loads. ``deals`` has no complete full load yet."""

    out = Landing()
    out.load(
        "orders",
        "o1",
        8,
        [
            ("a", order("2026-03-01T07:00:00Z", "new")),
            # Two offsets: read as text, or with the offset dropped, 09:30 wins.
            ("b", order("2026-03-01T09:30:00+05:00", "older")),
            ("b", order("2026-03-01T07:00:00Z", "newer")),
            ("c", order("2026-03-01T07:00:00Z", "new", WIDE)),
        ],
    )
    out.load("products", "p1", 8, [("a", '{"n": 1}'), ("b", '{"n": 1}')])
    out.load(
        "deals", "d1", 8, [("a", '{"n": 1}'), ("b", '{"n": 1}')], refresh="incremental"
    )
    out.load("deals", "d2", 9, [("c", '{"n": 2}')], complete=False)
    out.load(
        "usage_daily",
        "u1",
        8,
        [("w1|x", '{"cost": 10}'), ("w1|y", '{"cost": 5}')],
        window="w1",
    )
    out.load("usage_daily", "u2", 9, [("w2|x", '{"cost": 7}')], window="w2")
    return out


def second() -> Landing:
    """What a second day brings: every quiet mistake the recipes are there for."""

    out = Landing()
    # Observed later, and older by the record's own time.
    out.load("orders", "o2", 8, [("a", order("2026-02-01T00:00:00Z", "stale"))], day=2)
    out.load("orders", "o3", 9, [("c", None)], day=2, op="delete")
    out.load("orders", "o4", 10, [("d", order("2026-03-02T00:00:00Z", "new"))], day=2)
    # b is gone from the source. The failed load after it read nothing.
    out.load("products", "p2", 8, [("a", '{"n": 2}'), ("c", '{"n": 2}')], day=2)
    out.load("products", "p3", 9, [("a", '{"n": 3}')], day=2, event="failed")
    # A complete full load: b and c are gone, and d was seen after it started.
    out.load("deals", "d3", 8, [("a", '{"n": 3}')], day=2)
    out.load("deals", "d4", 9, [("d", '{"n": 4}')], day=2, refresh="incremental")
    # w1 restated: x changed its amount and y went away. w2 came back empty.
    out.load("usage_daily", "u3", 8, [("w1|x", '{"cost": 12}')], day=2, window="w1")
    out.load("usage_daily", "u4", 9, [], day=2, window="w2")
    out.load("usage_daily", "u5", 10, [("w3|x", '{"cost": 1}')], day=2, window="w3")
    out.load(
        "usage_daily",
        "u6",
        11,
        [("w1|x", '{"cost": 99}')],
        day=2,
        window="w1",
        complete=False,
    )
    return out


def third() -> Landing:
    """A deleted order's older version, landed after the delete."""

    return Landing().load(
        "orders", "o5", 8, [("c", order("2026-02-01T00:00:00Z", "stale"))], day=3
    )


#: Per model, the columns read back and the rows owed after each step.
READ = {
    "stg_orders": ("_dex_key", "_dex_run_id", "_dex_seq", "is_deleted"),
    "stg_products": ("_dex_key", "_dex_run_id"),
    "stg_deals": ("_dex_key", "_dex_run_id"),
    "stg_usage_daily": ("load_window", "_dex_key", "_dex_run_id"),
}
EXPECTED: list[dict[str, list[tuple[Any, ...]]]] = [
    {
        "stg_orders": [("a", "o1", 0, 0), ("b", "o1", 2, 0), ("c", "o1", 3, 0)],
        "stg_products": [("a", "p1"), ("b", "p1")],
        "stg_deals": [("a", "d1"), ("b", "d1"), ("c", "d2")],
        "stg_usage_daily": [
            ("w1", "w1|x", "u1"),
            ("w1", "w1|y", "u1"),
            ("w2", "w2|x", "u2"),
        ],
    },
    {
        "stg_orders": [
            ("a", "o1", 0, 0),
            ("b", "o1", 2, 0),
            # Its delete carries no payload, so no time of its own: see below.
            ("c", "o3", 0, 1),
            ("d", "o4", 0, 0),
        ],
        "stg_products": [("a", "p2"), ("c", "p2")],
        "stg_deals": [("a", "d3"), ("d", "d4")],
        "stg_usage_daily": [("w1", "w1|x", "u3"), ("w3", "w3|x", "u5")],
    },
]


def declaration(log: str) -> dict[str, Any]:
    out: dict[str, Any] = {
        "key": "_dex_key",
        "payload": "_dex_payload",
        "operation": "_dex_op",
        "observed_at": "_dex_observed_at",
        "order": ["_dex_observed_at", "_dex_seq", "_dex_run_id"],
        "load": "_dex_run_id",
        "loads": {
            "relation": "source('shop_raw', 'runs')",
            "id": "run_id",
            "match": {"stream": f"shop.{log}"},
            "started_at": "started_at",
            "complete": {"event": "committed", "complete": True},
        },
    }
    if log == "orders":
        out["order"].insert(0, {"payload_path": "updated_at", "type": "timestamp"})
        out["deletes"] = "tombstone"
    elif log == "products":
        out["loads"]["full"] = True
        out["deletes"] = "absent_from_full"
    elif log == "deals":
        out["loads"]["full"] = {"refresh": "full"}
        out["deletes"] = "absent_from_full"
    else:
        out["loads"]["window"] = "slice"
        out["deletes"] = "absent_from_slice"
    return out


def sources(
    schema: str,
    *,
    database: str | None = None,
    logs: Iterable[str] = LOGS,
    prefix: str = "",
    declare: Callable[[str], dict[str, Any]] = declaration,
) -> str:
    tables: list[dict[str, Any]] = [{"name": "runs", "identifier": f"{prefix}runs"}]
    tables += [
        {
            "name": f"{prefix}{log}",
            "config": {"meta": {"dex": {"raw_log": declare(log)}}},
        }
        for log in logs
    ]
    source: dict[str, Any] = {"name": "shop_raw", "schema": schema, "tables": tables}
    if database:
        source["database"] = database
    return yaml.safe_dump({"version": 2, "sources": [source]}, sort_keys=False)


def write_edits(path: Path, edits: list[dict[str, Any]]) -> Path:
    path.write_text(json.dumps({"edits": edits}), encoding="utf-8")
    return path


# --- the same steps on a live warehouse ---

#: The live relations' names. Listings that prove a command wrote nothing leave out
#: ``dex_parity_*`` (``beside_parity`` in ``tests/integration/conftest.py``).
LIVE_PREFIX = "dex_parity_log_"

#: Every relation the live case builds, for a caller to drop however it ends.
LIVE_RELATIONS = [
    *(f"{LIVE_PREFIX}{name}" for name in ("runs", *LOGS)),
    *(f"stg_{LIVE_PREFIX}{log}" for log in LOGS),
]

#: Each connector's spelling of the fixtures' types.
LIVE_TYPES: dict[str, dict[str, str]] = {
    "duckdb": {"text": "varchar", "timestamp": "timestamp"},
    "bigquery": {"text": "string", "integer": "int64", "boolean": "bool"},
    "snowflake": {"text": "varchar", "timestamp": "timestamp_ntz"},
    "databricks": {"text": "string"},
    "redshift": {"text": "varchar(65535)", "timestamp": "timestamptz"},
    "postgres": {"text": "text", "timestamp": "timestamptz"},
    "clickhouse": {
        "text": "Nullable(String)",
        "timestamp": "Nullable(DateTime64(6, 'UTC'))",
        "integer": "Nullable(Int64)",
        "boolean": "Nullable(Bool)",
    },
    "trino": {"text": "varchar", "timestamp": "timestamp(6) with time zone"},
}


def _type(connector: str, kind: str) -> str:
    known = {"text": "varchar", "integer": "bigint"}.get(kind, kind)
    return LIVE_TYPES[connector].get(kind, known)


def _literal(value: Any, connector: str, kind: str) -> str:
    if value is None:
        text = "null"
    elif isinstance(value, bool):
        text = str(value).lower()
    elif isinstance(value, int):
        text = str(value)
    else:
        if connector == "trino" and kind == "timestamp":
            value = f"{value} UTC"
        text = "'" + str(value).replace("'", "''") + "'"
    return f"cast({text} as {_type(connector, kind)})"


def _rows_sql(
    rows: Iterable[tuple[Any, ...]],
    columns: Iterable[tuple[str, str]],
    connector: str,
) -> str:
    listed = list(columns)
    return "\nunion all\n".join(
        "select "
        + ", ".join(
            f"{_literal(value, connector, kind)} as {name}"
            for value, (name, kind) in zip(row, listed, strict=True)
        )
        for row in rows
    )


def _owed(model: str, name: str, step: int, connector: str) -> str:
    """A dbt test that returns every row the model holds and does not owe, or owes
    and does not hold."""

    kinds = {**dict(LOG_COLUMNS), "load_window": "text", "is_deleted": "integer"}
    read = [(column, kinds[column]) for column in READ[model]]
    columns = ", ".join(column for column, _kind in read)
    held = ", ".join(
        "case when is_deleted then 1 else 0 end as is_deleted"
        if column == "is_deleted"
        else column
        for column, _kind in read
    )
    owed = _rows_sql(EXPECTED[step][model], read, connector)
    return (
        f"select {columns}, sum(n) as difference\n"  # noqa: S608
        "from (\n"
        f"select {columns}, 1 as n from (select {held} from "
        f"{{{{ ref('{name}') }}}}) as held\n"
        "union all\n"
        f"select {columns}, -1 as n from (\n{owed}\n) as owed\n"
        ") as both_sides\n"
        f"group by {columns}\n"
        "having sum(n) <> 0\n"
    )


def run_live(
    run: Callable[[list[str]], tuple[int, dict[str, Any]]],
    root: Path,
    *,
    connector: str,
    schema: str,
    database: str,
    budget: float | None,
) -> None:
    """Land, scaffold and build every log on ``connector``, holding each step to
    ``EXPECTED``. It builds :data:`LIVE_RELATIONS` in ``schema``.

    ``root`` holds a ``.dex/config.yml`` and the project ``transform init`` wrote. The
    logs are dbt models of literal rows, so nothing is written outside the dev schema,
    and are then read back as the sources a loader would have written."""

    from exmergo_dex_core.cache import CacheProvenance, ColumnProfile, Dataset, DexCache
    from exmergo_dex_core.storage import FilesystemStore

    [project] = [p.parent for p in root.glob("*/dbt_project.yml")]
    raw = project / "models" / "raw"
    raw.mkdir(parents=True, exist_ok=True)
    (project / "tests").mkdir(exist_ok=True)
    tables = {"runs": RUN_COLUMNS, **dict.fromkeys(LOGS, LOG_COLUMNS)}
    landed: dict[str, list[tuple[Any, ...]]] = {name: [] for name in tables}
    models = {f"stg_{log}": f"stg_{LIVE_PREFIX}{log}" for log in LOGS}

    def dex(*argv: str) -> dict[str, Any]:
        rc, envelope = run(["--repo-root", str(root), *argv])
        said = {k: envelope.get(k) for k in ("status", "errors", "warnings", "data")}
        assert rc == 0, json.dumps(said, indent=1)[:6000]
        assert envelope["status"] == "ok", json.dumps(said, indent=1)[:6000]
        return envelope

    def build(select: str, *more: str) -> None:
        argv = ["transform", "build", "--target", "dev", "--select", select, *more]
        if budget is not None:
            argv += ["--confirm", "--budget", str(budget)]
        dex(*argv)

    def land(landing: Landing) -> None:
        for name, rows in landing.rows.items():
            landed[name] += rows
        for name, columns in tables.items():
            (raw / f"{LIVE_PREFIX}{name}.sql").write_text(
                "{{ config(materialized='table') }}\n"
                + _rows_sql(landed[name], columns, connector)
                + "\n",
                encoding="utf-8",
            )
        build("path:models/raw")

    def check(step: int) -> None:
        for model, name in models.items():
            (project / "tests" / f"{name}_rows.sql").write_text(
                _owed(model, name, step, connector), encoding="utf-8"
            )
        # In full first, so what a run that failed left behind is not read.
        build("path:models/staging", *(["--full-refresh"] if step == 0 else []))

    land(first())
    store = FilesystemStore(root)
    store.save_cache(
        DexCache(
            provenance=CacheProvenance(connector=connector),
            datasets=[
                Dataset(
                    identifier=f"{database}.{schema}.{LIVE_PREFIX}{name}",
                    columns=[
                        # Snowflake reports an unquoted name in upper case.
                        ColumnProfile(
                            name=column.upper() if connector == "snowflake" else column,
                            data_type=_type(connector, kind),
                        )
                        for column, kind in columns
                    ],
                )
                for name, columns in tables.items()
            ],
        )
    )
    (project / "models" / "staging").mkdir(exist_ok=True)
    (project / "models" / "staging" / "raw_log_sources.yml").write_text(
        sources(schema, database=database, prefix=LIVE_PREFIX), encoding="utf-8"
    )
    argv = ["transform", "plan", "stage the logs"]
    for log in LOGS:
        argv += ["--scaffold", f"{LIVE_PREFIX}{log}"]
    dex(*argv)
    dex("transform", "apply")
    check(0)
    land(second())
    check(1)
    land(third())
    check(1)
