"""A declared raw log held to the warehouse by ``maintain verify`` (#2112).

The statements are what is under test, so the checks run against a real DuckDB
file. The end-to-end cases drive the CLI over a hand-written manifest.
"""

from __future__ import annotations

import copy
import json
import re
from pathlib import Path
from typing import Any

import pytest

from exmergo_dex_core.maintain import raw_logs as rl
from exmergo_dex_core.raw_log import DeclaredRawLog, parse_raw_log

duckdb = pytest.importorskip("duckdb")

LOG = (
    "(_dex_key varchar, _dex_op varchar, _dex_payload varchar, "
    "_dex_observed_at timestamptz, _dex_run_id varchar, _dex_seq bigint)"
)
RUNS = (
    "(run_id varchar, stream varchar, event varchar, started_at timestamptz, "
    "complete boolean, refresh varchar, slice varchar)"
)


def _declared(stream: str, **changes: Any) -> dict:
    declared = {
        "key": "_dex_key",
        "payload": "_dex_payload",
        "operation": "_dex_op",
        "order": ["_dex_observed_at", "_dex_seq"],
        "load": "_dex_run_id",
        "loads": {
            "relation": "source('ledger', 'runs')",
            "id": "run_id",
            "match": {"stream": stream},
            "started_at": "started_at",
            "complete": {"event": "committed", "complete": True},
            "full": {"refresh": "full"},
        },
        "deletes": "absent_from_full",
        "freshness": {"max_lag": "26h"},
    }
    loads = changes.pop("loads", {})
    declared.update(changes)
    declared["loads"].update(loads)
    return copy.deepcopy(declared)


def _log(table: str, **changes: Any) -> DeclaredRawLog:
    return DeclaredRawLog(
        source_name="raw",
        table=table,
        relation=f"other_db.raw.{table}",
        raw_log=parse_raw_log(_declared(f"shop.{table}", **changes)),
        loads_relation="other_db.ledger.runs",
        source="yaml",
    )


def _run_row(stream: str, hours: float, event="committed", complete="true") -> str:
    started = f"now() - to_seconds({int(hours * 3600)})"
    row = f"'r', 'shop.{stream}', '{event}', {started}, {complete}, 'full', null"
    return f"insert into ledger.runs values ({row})"  # noqa: S608


class _Recording:
    """The adapter, with every statement it was sent."""

    def __init__(self, inner: Any) -> None:
        self._inner = inner
        self.sent: list[str] = []

    def __getattr__(self, name: str) -> Any:
        return getattr(self._inner, name)

    def run_query(self, sql: str, **kwargs: Any) -> Any:
        self.sent.append(sql)
        return self._inner.run_query(sql, **kwargs)


def _verify(tmp_path: Path, logs: list[DeclaredRawLog], *statements: str, **kwargs):
    from exmergo_dex_core.adapters.duckdb import DuckDBAdapter

    path = tmp_path / "warehouse.duckdb"
    path.unlink(missing_ok=True)
    conn = duckdb.connect(str(path))
    for statement in (
        "create schema raw",
        "create schema ledger",
        f"create table ledger.runs {RUNS}",
        *(f"create table raw.{log.table} {LOG}" for log in logs),
        *statements,
    ):
        conn.execute(statement)
    conn.close()
    adapter = _Recording(DuckDBAdapter(path))
    try:
        check = rl.RawLogCheck(logs, {"raw.orders": ["stg_orders"]}, **kwargs)
        check.prepare(adapter, [m.identifier for m in adapter.list_objects()])
        result = check.run(adapter, lambda _estimate, _count: None)
        return result, adapter.sent
    finally:
        adapter.close()


def _fresh(result) -> dict:
    [record] = result.records
    return record["load_freshness"]


# --- the age of the latest complete load ----------------------------------------------


def test_a_load_within_the_limit_passes_with_an_old_newest_row(tmp_path: Path):
    result, sent = _verify(
        tmp_path,
        [_log("orders")],
        _run_row("orders", 25),
        "insert into raw.orders values ('k', 'upsert', '{}', '2001-01-01', 'r', 1)",
    )

    assert result.findings == []
    assert _fresh(result)["status"] == "satisfied"
    assert _fresh(result)["complete_loads_within"] == 1
    # The record carries the latest complete load's age within the limit too.
    assert abs(_fresh(result)["lag_seconds"] - 25 * 3600) < 60
    # The statement that judged it reads the loads relation and never the log.
    [freshness] = [sql for sql in sent if "dex_within_0" in sql]
    assert '"runs"' in freshness and '"orders"' not in freshness


@pytest.mark.parametrize(
    ("rows", "reason", "loads", "lag_hours"),
    [
        ([_run_row("orders", 27)], "older_than_limit", 1, 27),
        ([], "no_complete_load", 0, None),
        ([_run_row("orders", 1, "failed", "null")], "no_complete_load", 1, None),
        ([_run_row("orders", 1, "committed", "false")], "no_complete_load", 1, None),
        # A recent failure on top of an old success is not a fresh load, and does
        # not change the age either.
        (
            [_run_row("orders", 40), _run_row("orders", 1, "failed", "null")],
            "older_than_limit",
            2,
            40,
        ),
        # Another log's recent load is not this one's.
        ([_run_row("orders", 40), _run_row("items", 1)], "older_than_limit", 1, 40),
    ],
)
def test_a_log_with_no_recent_complete_load_is_reported_once(
    tmp_path: Path, rows, reason, loads, lag_hours
):
    result, _ = _verify(tmp_path, [_log("orders")], *rows)

    [found] = result.findings
    assert (found.code, found.identifier, found.severity) == (
        "raw_log_load_stale",
        "raw.orders",
        "high",
    )
    assert found.data["reason"] == reason
    assert found.data["loads"] == loads
    assert found.data["max_lag_seconds"] == 93600
    if lag_hours is None:
        assert "lag_seconds" not in found.data
        assert "lag_seconds" not in _fresh(result)
    else:
        assert abs(found.data["lag_seconds"] - lag_hours * 3600) < 60
        said = re.search(r"the latest started \S+ \((\d+) seconds\) ago", found.detail)
        assert said and int(said[1]) == found.data["lag_seconds"]
    assert found.data["loads_relation"] == "warehouse.ledger.runs"
    assert found.impacted_models == ["stg_orders"]
    assert _fresh(result)["reason_code"] == reason


@pytest.mark.parametrize(
    ("hours", "reason", "ahead"),
    [
        ([-3], "load_ahead_of_clock", 1),
        ([-3, -400], "load_ahead_of_clock", 2),
        ([-3, 27], "older_than_limit", 1),
    ],
)
def test_a_load_ahead_of_the_clock_keeps_no_log_fresh(
    tmp_path: Path, hours, reason, ahead
):
    rows = [_run_row("orders", h) for h in hours]
    result, sent = _verify(tmp_path, [_log("orders")], *rows)

    [found] = result.findings
    assert (found.code, found.data["reason"]) == ("raw_log_load_stale", reason)
    assert found.data["complete_loads"] == len(hours)
    assert found.data["complete_loads_ahead"] == ahead
    record = _fresh(result)
    assert (record["status"], record["reason_code"]) == ("contradicted", reason)
    assert record["complete_loads_within"] == 0
    assert record["complete_loads_ahead"] == ahead
    # Still one statement, and no result says when any load started.
    assert len([sql for sql in sent if "dex_loads_0" in sql]) == 1
    assert "started_at" not in json.dumps([found.data, found.detail])


def test_a_load_that_never_comes_due_keeps_no_log_fresh(tmp_path: Path):
    never = (
        "insert into ledger.runs values ('r', 'shop.orders', 'committed', "
        "'9999-12-31 00:00:00+00', true, 'full', null)"
    )
    result, _ = _verify(tmp_path, [_log("orders")], never, _run_row("orders", 40))
    [found] = result.findings
    assert found.data["reason"] == "older_than_limit"
    assert "9999" not in json.dumps([found.data, found.detail, result.records])


def test_a_load_ahead_beside_a_recent_one_is_counted_and_the_log_is_fresh(
    tmp_path: Path,
):
    result, _ = _verify(
        tmp_path, [_log("orders")], _run_row("orders", -3), _run_row("orders", 1)
    )
    assert result.findings == []
    record = _fresh(result)
    assert record["status"] == "satisfied"
    assert (record["complete_loads_within"], record["complete_loads_ahead"]) == (1, 1)


def test_a_failed_load_ahead_of_the_clock_is_not_counted_as_one(tmp_path: Path):
    result, _ = _verify(
        tmp_path, [_log("orders")], _run_row("orders", -3, "failed", "null")
    )
    assert _fresh(result)["reason_code"] == "no_complete_load"
    assert _fresh(result)["complete_loads_ahead"] == 0


@pytest.mark.parametrize(
    ("offset", "within", "ahead"),
    [(0, 1, 0), (1, 0, 1), (-26 * 3600, 1, 0), (-26 * 3600 - 1, 0, 0)],
)
def test_the_limit_holds_from_the_clock_back_to_max_lag(
    tmp_path: Path, monkeypatch, offset, within, ahead
):
    from exmergo_dex_core.maintain import freshness

    clock = 1_800_000_000
    monkeypatch.setattr(freshness, "now_sql", lambda _dialect: str(clock))
    result, _ = _verify(
        tmp_path,
        [_log("orders")],
        "insert into ledger.runs values ('r', 'shop.orders', 'committed', "  # noqa: S608
        f"to_timestamp({clock + offset}), true, 'full', null)",
    )
    record = _fresh(result)
    assert record["complete_loads_within"] == within
    assert record["complete_loads_ahead"] == ahead


@pytest.mark.parametrize(
    "dialect",
    [
        "duckdb",
        "bigquery",
        "snowflake",
        "databricks",
        "clickhouse",
        "trino",
        "postgres",
        "redshift",
    ],
)
def test_loads_ahead_are_counted_in_the_one_statement_of_every_dialect(dialect):
    loads = _log("orders").raw_log.loads
    live = {
        name: (name, "timestamp")
        for name in ("run_id", "stream", "event", "started_at", "complete", "refresh")
    }
    reader = rl.LoadsReader("raw.orders", "a.b.runs", loads, live, "tz", 60)
    [statement] = rl._loads_statements([reader], dialect, age=False)
    assert statement.sql.count("dex_within_0") == 1
    assert statement.sql.count("dex_ahead_0") == 1
    [both] = rl._loads_statements([reader], dialect, age=True)
    assert both.sql.count("dex_ahead_0") == both.sql.count("dex_age_0") == 1
    [aged] = rl._loads_statements([reader], dialect, age=True, within=False)
    assert "dex_ahead_0" not in aged.sql


def test_a_stale_load_says_how_old_it_is_in_one_statement(tmp_path: Path):
    """The issue's case: a limit of 26h and a latest complete load 50 hours ago."""

    result, sent = _verify(tmp_path, [_log("orders")], _run_row("orders", 50))

    [found] = result.findings
    assert abs(found.data["lag_seconds"] - 180000) < 60
    assert found.data["max_lag_seconds"] == 93600
    assert (
        f"the latest started 2d ({found.data['lag_seconds']} seconds) ago"
        in found.detail
    )
    # One statement reads the loads relation, as before: the age is one more
    # aggregate in it, and no timestamp leaves the warehouse.
    [freshness] = [sql for sql in sent if '"runs"' in sql]
    assert "dex_age_0" in freshness and "dex_within_0" in freshness
    stamp = re.compile(r"\d{4}-\d{2}-\d{2}")
    assert not any(stamp.search(str(value)) for value in found.data.values())
    assert not stamp.search(found.detail)


@pytest.mark.parametrize(("hours", "lag"), [([50, -1], 180000), ([-1], None)])
def test_the_age_is_of_the_latest_load_at_or_before_the_clock(
    tmp_path: Path, hours, lag
):
    rows = [_run_row("orders", hour) for hour in hours]
    result, _ = _verify(tmp_path, [_log("orders")], *rows)

    found = _fresh(result).get("lag_seconds")
    assert found is None if lag is None else abs(found - lag) < 60


def test_the_finding_is_the_same_one_while_it_lasts(tmp_path: Path):
    ids = {
        _verify(tmp_path, [_log("orders")], *rows)[0].findings[0].finding_id
        for rows in (
            [_run_row("orders", 30)],
            [_run_row("orders", 300)],
            [_run_row("orders", -3)],
            [],
        )
    }
    assert len(ids) == 1


def test_logs_that_share_a_relation_are_counted_together_and_judged_apart(
    tmp_path: Path,
):
    logs = [_log("orders"), _log("items")]
    result, sent = _verify(tmp_path, logs, _run_row("orders", 1), _run_row("items", 50))

    assert len([sql for sql in sent if "dex_loads_0" in sql]) == 1
    assert {r["log"]: r["load_freshness"]["status"] for r in result.records} == {
        "raw.orders": "satisfied",
        "raw.items": "contradicted",
    }


def test_one_log_the_warehouse_refuses_does_not_hide_the_others(tmp_path: Path):
    # `complete` is a boolean: comparing it with text is a conversion error.
    wrong = _log("items", loads={"complete": {"complete": "not a boolean"}})
    result, _ = _verify(
        tmp_path,
        [_log("orders"), wrong],
        _run_row("orders", 50),
        _run_row("items", 1),
    )

    by_log = {r["log"]: r["load_freshness"] for r in result.records}
    assert by_log["raw.orders"]["status"] == "contradicted"
    assert by_log["raw.items"]["status"] == "unchecked"
    assert by_log["raw.items"]["reason_code"] == "probe_refused"


@pytest.mark.parametrize(
    ("log", "statements", "code"),
    [
        (_log("orders"), ["drop table ledger.runs"], "loads_relation_not_found"),
        (
            _log("orders", loads={"started_at": "begun_at"}),
            [],
            "column_missing",
        ),
        (_log("orders", loads={"started_at": "stream"}), [], "not_temporal"),
    ],
)
def test_what_cannot_be_measured_is_unchecked_and_never_fresh(
    tmp_path: Path, log, statements, code
):
    result, _ = _verify(tmp_path, [log], *statements)
    assert _fresh(result)["status"] == "unchecked"
    assert _fresh(result)["reason_code"] == code


def test_a_relation_called_runs_in_another_schema_is_never_taken_for_it(tmp_path):
    result, _ = _verify(
        tmp_path,
        [_log("orders")],
        "drop table ledger.runs",
        "create table raw.runs (stream varchar)",
    )
    assert _fresh(result)["reason_code"] == "loads_relation_not_found"


def test_logs_that_do_not_say_which_loads_are_theirs_are_not_judged(tmp_path: Path):
    unnamed = _log("items")
    assert unnamed.raw_log is not None and unnamed.raw_log.loads is not None
    unnamed.raw_log.loads.match = None
    result, _ = _verify(
        tmp_path, [_log("orders"), unnamed], _run_row("orders", 1), scope=["raw.items"]
    )
    assert _fresh(result)["reason_code"] == "loads_not_separated"


def test_an_unconfirmed_scan_leaves_every_count_unchecked(tmp_path: Path):
    from exmergo_dex_core.adapters.duckdb import DuckDBAdapter

    _verify(tmp_path, [_log("orders")], _run_row("orders", 50))
    adapter = _Recording(DuckDBAdapter(tmp_path / "warehouse.duckdb"))
    check = rl.RawLogCheck([_log("orders")], {})
    check.prepare(adapter, [m.identifier for m in adapter.list_objects()])
    result = check.run(adapter, lambda _estimate, _count: object())
    adapter.close()

    [record] = result.records
    assert adapter.sent == [] and result.findings == []
    assert record["raw_log"]["reason_code"] == "not_confirmed"
    assert record["load_freshness"]["reason_code"] == "not_confirmed"
    assert set(result.suppressed) == set(rl.CLASSES)


# --- the declaration against the relations --------------------------------------------


def test_a_null_key_is_reported_and_its_rows_counted(tmp_path: Path):
    result, _ = _verify(
        tmp_path,
        [_log("orders")],
        _run_row("orders", 1),
        "insert into raw.orders select if(i < 3, null, 'k'), 'upsert', '{}', now(), "
        "'r', i from range(10) t(i)",
    )
    [found] = result.findings
    assert (found.code, found.column) == ("raw_log_key_null", "_dex_key")
    assert found.data["null_key_rows"] == 3 and found.data["row_count"] == 10
    assert result.records[0]["raw_log"]["status"] == "contradicted"


def test_a_repeated_key_is_the_log_working(tmp_path: Path):
    result, _ = _verify(
        tmp_path,
        [_log("orders")],
        _run_row("orders", 1),
        "insert into raw.orders select 'k', 'upsert', '{}', now(), 'r', i "
        "from range(10) t(i)",
    )
    assert result.findings == []
    assert result.records[0]["raw_log"] == {
        "missing_columns": [],
        "status": "satisfied",
        "row_count": 10,
        "null_keys": {"evidence": "counted", "rows": 0},
    }


def test_a_constraint_proves_the_key_without_reading_the_log(tmp_path: Path):
    result, sent = _verify(
        tmp_path,
        [_log("orders")],
        _run_row("orders", 1),
        "alter table raw.orders alter _dex_key set not null",
    )
    assert result.records[0]["raw_log"]["null_keys"] == {
        "evidence": "not_null_constraint",
        "rows": 0,
    }
    assert not any('"orders"' in sql for sql in sent)


def test_a_missing_column_is_named_on_either_relation(tmp_path: Path):
    log = _log("orders", payload="body", loads={"window": "slyce"})
    result, _ = _verify(tmp_path, [log], _run_row("orders", 1))

    assert {(f.code, f.column, f.data["field"]) for f in result.findings} == {
        ("raw_log_column_missing", "body", "payload"),
        ("raw_log_column_missing", "slyce", "loads.window"),
    }
    assert len({f.finding_id for f in result.findings}) == 2
    # Neither column says how old a load is, so the age is still judged.
    assert _fresh(result)["status"] == "satisfied"


def test_a_class_runs_alone(tmp_path: Path):
    result, sent = _verify(
        tmp_path, [_log("orders")], _run_row("orders", 1), classes={rl.FRESHNESS}
    )
    assert "raw_log" not in result.records[0]
    assert result.suppressed == {"raw_log": "not_selected"}
    assert len(sent) == 1 and '"orders"' not in sent[0]


def test_a_log_is_in_scope_by_its_name_or_by_a_model_that_reads_it():
    logs = [_log("orders"), _log("items")]
    read_by = {"raw.orders": ["stg_orders"]}

    def chosen(*scope: str, **kwargs) -> set[str]:
        return rl.RawLogCheck(logs, read_by, scope=scope, **kwargs).labels

    assert chosen("RAW.items") == {"raw.items"}
    assert chosen("stg_orders") == {"raw.orders"}
    assert chosen("stg_orders", by_reader=False) == set()


@pytest.mark.parametrize(
    "dialect",
    [
        *("duckdb", "bigquery", "snowflake", "databricks"),
        *("postgres", "redshift", "clickhouse", "trino"),
    ],
)
def test_every_dialect_gets_a_statement_its_parser_reads(dialect: str):
    import sqlglot

    log = _log("orders", loads={"match": {"stream": ["it's", "b\\c"]}})
    assert log.raw_log is not None and log.raw_log.loads is not None
    names = ("run_id", "stream", "event", "started_at", "complete", "refresh")
    reader = rl.LoadsReader(
        log.label,
        "db.ledger.runs",
        log.raw_log.loads,
        {name: (name.upper(), "TIMESTAMP") for name in names},
        "tz",
        93600,
    )
    for age in (False, True):
        for within in (False, True):
            sql = rl._loads_sql([reader, reader], dialect, age=age, within=within)
            tree = sqlglot.parse_one(sql, read=dialect)
            texts = {str(node.this) for node in tree.find_all(sqlglot.exp.Literal)}
            assert {"it's", "b\\c", "committed"} <= texts
            assert ("dex_within_1" in sql) is within and ("dex_age_1" in sql) is age


# --- through the command --------------------------------------------------------------


@pytest.fixture
def repo(tmp_path: Path, dex, monkeypatch: pytest.MonkeyPatch):
    import yaml

    import exmergo_dex_core.maintain.verify as verify_mod

    monkeypatch.setattr(
        verify_mod,
        "shadow_parse",
        lambda *a, **k: {
            "available": True,
            "reason": None,
            "success": True,
            "messages": [],
        },
    )
    conn = duckdb.connect(str(tmp_path / "warehouse.duckdb"))
    for statement in (
        "create schema raw",
        "create schema ledger",
        f"create table ledger.runs {RUNS}",
        f"create table raw.orders {LOG}",
        "insert into raw.orders values ('k', 'upsert', '{}', now(), 'r', 1)",
        _run_row("orders", 50),
        "create table stg_orders as select 1 as id",
    ):
        conn.execute(statement)
    conn.close()
    (tmp_path / ".dex").mkdir()
    (tmp_path / ".dex" / "config.yml").write_text(
        "connector: duckdb\nduckdb:\n  path: warehouse.duckdb\n"
    )
    (tmp_path / "dbt_project.yml").write_text("name: shop\nversion: '1.0'\n")
    (tmp_path / "models").mkdir()
    (tmp_path / "models" / "stg_orders.sql").write_text(
        "select 1 as id from {{ source('raw', 'orders') }}"
    )

    def declare(declared: dict) -> None:
        meta = {"dex": {"raw_log": declared}}
        document = {
            "sources": [
                {"name": "raw", "tables": [{"name": "orders", "meta": meta}]},
                {"name": "ledger", "tables": [{"name": "runs"}]},
            ]
        }
        (tmp_path / "models" / "_sources.yml").write_text(yaml.safe_dump(document))

        def source(schema: str, table: str, **more: Any) -> dict:
            return {
                "source_name": schema,
                "name": table,
                "package_name": "shop",
                "resource_type": "source",
                "relation_name": f'"warehouse"."{schema}"."{table}"',
                **more,
            }

        manifest = {
            "metadata": {"project_name": "shop"},
            "nodes": {
                "model.shop.stg_orders": {
                    "name": "stg_orders",
                    "resource_type": "model",
                    "package_name": "shop",
                    "relation_name": '"warehouse"."main"."stg_orders"',
                    "config": {"materialized": "table"},
                    "depends_on": {"nodes": ["source.shop.raw.orders"]},
                }
            },
            "sources": {
                "source.shop.raw.orders": source("raw", "orders", meta=meta),
                "source.shop.ledger.runs": source("ledger", "runs"),
            },
        }
        (tmp_path / "target").mkdir(exist_ok=True)
        (tmp_path / "target" / "manifest.json").write_text(json.dumps(manifest))

    declare(_declared("shop.orders"))

    class Repo:
        root = tmp_path

        def dex(self, *argv: str) -> dict:
            return dex("--repo-root", str(tmp_path), *argv)[1]

    Repo.declare = staticmethod(declare)
    return Repo()


@pytest.mark.parametrize("scope", [[], ["raw.orders"], ["stg_orders"]])
def test_verify_reports_a_stale_log_from_the_cli_as_from_python(repo, scope):
    from exmergo_dex_core import DexEngine

    data = repo.dex("maintain", "verify", *scope)["data"]

    [found] = [f for f in data["findings"] if f["code"].startswith("raw_log")]
    assert found["code"] == "raw_log_load_stale"
    assert found["impacted_models"] == ["stg_orders"]
    [record] = data["declared_logs"]
    assert record["log"] == "raw.orders" and record["models"] == ["stg_orders"]
    assert "raw_log" not in data["suppressed"]
    with DexEngine(repo_root=str(repo.root)) as engine:
        result = engine.verify(scope or None)
    # The two runs are seconds apart, and the age moves with the clock (#2220).
    assert _without_age(result.data()["declared_logs"]) == _without_age(
        data["declared_logs"]
    )
    assert _without_age(found) in _without_age(result.data()["findings"])


def _without_age(value: Any) -> Any:
    """``value`` with the latest load's age taken out, as a second read sees it."""

    if isinstance(value, dict):
        return {k: _without_age(v) for k, v in value.items() if k != "lag_seconds"}
    if isinstance(value, list):
        return [_without_age(item) for item in value]
    if isinstance(value, str):
        return re.sub(r"started \S+ \(\d+ seconds\) ago", "started _ ago", value)
    return value


def test_a_declaration_verify_cannot_read_is_said_and_stops_nothing(repo):
    repo.declare({"kee": 1})
    payload = repo.dex("maintain", "verify")

    [record] = payload["data"]["declared_logs"]
    assert record["raw_log"]["status"] == "unchecked"
    assert record["raw_log"]["reason_code"] == "unknown_key"
    assert any("raw_log.kee" in warning for warning in payload["warnings"])


def test_a_project_with_no_raw_log_says_so_and_adds_no_key(repo):
    (repo.root / "models" / "_sources.yml").write_text("sources: []\n")
    (repo.root / "target" / "manifest.json").write_text('{"nodes": {}, "sources": {}}')
    data = repo.dex("maintain", "verify")["data"]
    assert "declared_logs" not in data
    assert data["suppressed"]["raw_log"] == "no source table declares a raw_log"


def test_verify_codes_judges_a_log_in_values_free_mode_and_keeps_its_spend(repo):
    from exmergo_dex_core import DexEngine
    from exmergo_dex_core.verify_claims import Cadence, raw_log_claims

    manifest = json.loads((repo.root / "target" / "manifest.json").read_text())
    contract, fresh = raw_log_claims(manifest)
    engine = DexEngine(repo_root=str(repo.root), result_mode="values_free")

    [alone] = engine.verify_codes([fresh], cadence=Cadence.SCHEDULED)
    assert alone.status.value == "failed"
    [found] = alone.findings
    assert (found.code, found.reason) == ("raw_log_load_stale", "older_than_limit")
    assert set(found.counts) == {
        "loads",
        "complete_loads",
        "complete_loads_ahead",
        "lag_seconds",
        "max_lag_seconds",
    }
    assert (found.counts["loads"], found.counts["complete_loads"]) == (1, 1)
    assert found.counts["complete_loads_ahead"] == 0
    assert found.counts["lag_seconds"] > found.counts["max_lag_seconds"] == 93600
    assert alone.relation == "warehouse.raw.orders"
    # DuckDB bills nothing, and says so by saying nothing.
    assert engine.settled_spend() is None

    both = engine.verify_codes([contract, fresh], cadence=Cadence.SCHEDULED)
    assert [entry.status.value for entry in both] == ["passed", "failed"]


@pytest.mark.parametrize(
    ("hours", "reason", "complete"),
    [([-3], "load_ahead_of_clock", 1), ([-3, 40], "older_than_limit", 2)],
)
def test_verify_codes_fails_a_log_whose_recent_load_is_ahead_of_the_clock(
    repo, hours, reason, complete
):
    from exmergo_dex_core import DexEngine
    from exmergo_dex_core.verify_claims import Cadence, raw_log_claims

    conn = duckdb.connect(str(repo.root / "warehouse.duckdb"))
    conn.execute("delete from ledger.runs")
    for h in hours:
        conn.execute(_run_row("orders", h))
    conn.close()
    manifest = json.loads((repo.root / "target" / "manifest.json").read_text())
    _contract, fresh = raw_log_claims(manifest)
    engine = DexEngine(repo_root=str(repo.root), result_mode="values_free")

    [entry] = engine.verify_codes([fresh], cadence=Cadence.SCHEDULED)
    assert entry.status.value == "failed"
    [found] = entry.findings
    assert (found.code, found.reason) == ("raw_log_load_stale", reason)
    counts = dict(found.counts)
    # The age is of a load at or before the clock, never of the one ahead of it.
    lag = counts.pop("lag_seconds", None)
    assert lag is None if complete == 1 else abs(lag - 40 * 3600) < 60
    assert counts == {
        "loads": complete,
        "complete_loads": complete,
        "complete_loads_ahead": 1,
        "max_lag_seconds": 93600,
    }


def test_a_key_with_any_part_missing_is_a_missing_key(tmp_path: Path):
    log = _log("orders", key=["_dex_key", "_dex_op"])
    result, _ = _verify(
        tmp_path,
        [log],
        _run_row("orders", 1),
        "insert into raw.orders values (null, 'upsert', '{}', now(), 'r', 1), "
        "('k', null, '{}', now(), 'r', 2), ('k', 'upsert', '{}', now(), 'r', 3)",
    )
    assert result.records[0]["raw_log"]["null_keys"]["rows"] == 2
    assert [f.data["null_key_rows"] for f in result.findings] == [1, 1]


def test_each_log_runs_only_the_classes_asked_of_it(tmp_path: Path):
    result, sent = _verify(
        tmp_path,
        [_log("orders"), _log("items")],
        _run_row("items", 1),
        classes_of={
            "raw.orders": frozenset({rl.CONTRACT}),
            "raw.items": frozenset({rl.FRESHNESS}),
        },
    )
    assert [set(r) & set(rl.CLASSES) for r in result.records] == [
        {rl.CONTRACT},
        {rl.FRESHNESS},
    ]
    assert not any('"items"' in sql for sql in sent)
