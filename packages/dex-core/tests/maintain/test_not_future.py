"""A declared ``not_future`` checked by ``maintain verify`` (#2053).

The statement is what is under test, so the judging half runs against a real
DuckDB file. Each other dialect's expression is held to the shipped macro's in
``transform/test_not_future.py``.
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from exmergo_dex_core.maintain import declared_facts as facts_mod
from exmergo_dex_core.maintain import not_future as nf

duckdb = pytest.importorskip("duckdb")


def _model(columns: dict[str, dict]) -> dict:
    return {
        "name": "fct",
        "resource_type": "model",
        "relation_name": '"warehouse"."main"."fct"',
        "config": {"materialized": "table", "meta": {}},
        "columns": {
            name: {"name": name, "config": {"meta": {"dex": dex}}}
            for name, dex in columns.items()
        },
    }


def _rule(value=True, **more) -> dict:
    return {"role": "time", "not_future": value, **more}


def _run(tmp_path: Path, columns: dict[str, dict], statement: str, handshake=None):
    from exmergo_dex_core.adapters.duckdb import DuckDBAdapter

    target = tmp_path / "target"
    target.mkdir(exist_ok=True)
    (target / "manifest.json").write_text(
        json.dumps({"nodes": {"model.p.fct": _model(columns)}}), encoding="utf-8"
    )
    path = tmp_path / "warehouse.duckdb"
    conn = duckdb.connect(str(path))
    conn.execute(statement)
    conn.close()
    adapter = DuckDBAdapter(path)
    try:
        models, notes = facts_mod.plan(tmp_path)
        assert notes == []
        live = [meta.identifier for meta in adapter.list_objects()]
        prepared = facts_mod.prepare(adapter, models, live)
        return facts_mod.findings(adapter, prepared, handshake=handshake)
    finally:
        adapter.close()


def _table(*values: str) -> str:
    rows = " union all ".join(f"select {value} as t" for value in values)
    return f"create table fct as {rows}"


def _judge(tmp_path: Path, rule, *values: str) -> dict:
    [record] = _run(tmp_path, {"t": _rule(rule)}, _table(*values)).not_future
    return record


def _at(monkeypatch, instant: str) -> None:
    monkeypatch.setattr(nf, "clock_sql", lambda _dialect: f"TIMESTAMPTZ '{instant}'")


def test_the_rows_later_than_the_clock_are_counted_and_no_value_is_shown(
    tmp_path: Path,
):
    result = _run(
        tmp_path,
        {"t": _rule()},
        _table(
            "now() - interval 1 day",
            "now() + interval 1 day",
            "timestamptz '9999-12-31 00:00:00+00'",
            "'infinity'::timestamptz",
            "null",
        ),
    )
    [found] = result.findings
    assert (found.code, found.severity, found.column) == (
        "future_values",
        "medium",
        "t",
    )
    assert found.data["future_rows"] == 3
    assert found.data["non_null_count"] == 4
    assert "freshness_declared" not in found.data
    assert "9999" not in json.dumps(found.model_dump(mode="json"))
    assert result.not_future == [
        {
            "model": "fct",
            "column": "t",
            "status": "contradicted",
            "finding": "future_values",
            "rows": 5,
            "non_null_count": 4,
            "future_rows": 3,
        }
    ]


@pytest.mark.parametrize(
    ("value", "status"),
    [
        ("current_timestamp", "satisfied"),
        ("current_timestamp + interval 1 microsecond", "contradicted"),
    ],
)
def test_a_value_equal_to_the_clock_passes_and_one_past_it_fails(
    tmp_path: Path, value: str, status: str
):
    # A view reads the clock of the statement reading it, so it sits exactly there.
    result = _run(tmp_path, {"t": _rule()}, f"create view fct as select {value} as t")
    assert [r["status"] for r in result.not_future] == [status]


@pytest.mark.parametrize(
    ("ahead", "status"), [(300, "satisfied"), (301, "contradicted")]
)
def test_a_tolerance_moves_the_limit(tmp_path: Path, ahead: int, status: str):
    result = _run(
        tmp_path,
        {"t": _rule({"tolerance": "5m"})},
        f"create view fct as select current_timestamp + interval {ahead} second as t",
    )
    [record] = result.not_future
    assert (record["status"], record["tolerance"]) == (status, "5m")


@pytest.mark.parametrize(
    ("clock", "status"),
    [
        # Rome is UTC+1 in March before the change: its midnight is 23:00 UTC.
        ("2026-03-10 22:59:59+00", "contradicted"),
        ("2026-03-10 23:00:00+00", "satisfied"),
    ],
)
def test_a_date_is_held_to_the_declared_zones_day_on_both_sides_of_midnight(
    tmp_path: Path, monkeypatch, clock: str, status: str
):
    _at(monkeypatch, clock)
    rule = {"timezone": "Europe/Rome"}
    assert _judge(tmp_path, rule, "date '2026-03-11'")["status"] == status


def test_a_tolerance_across_midnight_admits_the_next_day(tmp_path: Path, monkeypatch):
    _at(monkeypatch, "2026-03-10 22:59:00+00")
    rule = {"timezone": "Europe/Rome", "tolerance": "1m"}
    assert _judge(tmp_path, rule, "date '2026-03-11'")["status"] == "satisfied"


def test_two_zones_a_day_apart_judge_one_date_differently(tmp_path: Path):
    # 26 hours apart, so whenever this runs their dates differ.
    today = "cast(now() at time zone 'Pacific/Kiritimati' as date)"
    result = _run(
        tmp_path,
        {
            "a": _rule({"timezone": "Pacific/Kiritimati"}),
            "b": _rule({"timezone": "Etc/GMT+12"}),
        },
        f"create view fct as select {today} as a, {today} as b",
    )
    assert {r["column"]: r["status"] for r in result.not_future} == {
        "a": "satisfied",
        "b": "contradicted",
    }


@pytest.mark.parametrize(
    ("rule", "status"),
    [(True, "contradicted"), ({"timezone": "Europe/Rome"}, "satisfied")],
)
def test_a_timestamp_with_no_zone_is_read_in_the_declared_one_else_utc(
    tmp_path: Path, monkeypatch, rule, status: str
):
    _at(monkeypatch, "2026-03-10 12:00:00+00")
    written_in_rome = "timestamp '2026-03-10 13:00:00'"
    assert _judge(tmp_path, rule, written_in_rome)["status"] == status


def test_a_zoned_timestamp_is_an_instant_whatever_the_zone(tmp_path: Path, monkeypatch):
    _at(monkeypatch, "2026-03-10 12:00:00+00")
    rule = {"timezone": "Asia/Tokyo"}
    late = _judge(tmp_path, rule, "timestamptz '2026-03-10 12:00:01+00'")
    assert late["status"] == "contradicted"


@pytest.mark.parametrize(
    ("statement", "reason"),
    [
        (_table("cast(null as timestamp)"), "all_null"),
        ("create table fct as select now() as t where 1 = 0", "no_rows"),
    ],
)
def test_no_value_is_nothing_to_judge(tmp_path: Path, statement: str, reason: str):
    result = _run(tmp_path, {"t": _rule()}, statement)
    [record] = result.not_future
    assert (record["status"], record["reason_code"]) == ("not_applicable", reason)
    assert result.findings == []


@pytest.mark.parametrize(
    ("value", "reason"),
    [("current_date", "timezone_missing"), ("'yesterday'", "not_temporal")],
)
def test_a_column_that_cannot_be_judged_is_unchecked_and_never_a_pass(
    tmp_path: Path, value: str, reason: str
):
    result = _run(tmp_path, {"t": _rule()}, _table(value))
    [record] = result.not_future
    assert (record["status"], record["reason_code"]) == ("unchecked", reason)
    assert "not_future" in result.suppressed
    assert any("not_future on fct.t was not checked" in note for note in result.notes)


def test_a_column_whose_type_cannot_be_read_is_never_guessed():
    from types import SimpleNamespace

    rule = nf.NotFutureRule("t", "UTC")
    model = SimpleNamespace(model="fct", not_future=(rule,), declared_types=())
    prepared = facts_mod.Prepared(dropped={"not_future": []})
    probe = SimpleNamespace(model=model, identifier="w.main.fct", not_future=None)
    nf.write_probe(probe, None, "duckdb", prepared)
    assert probe.not_future is None
    assert prepared.not_future_unwritten[("fct", "t")][0] == "type_unread"
    # Before the build the statement is only priced, so it is written.
    nf.write_probe(probe, None, "duckdb", prepared, pricing=True)
    assert probe.not_future is not None


def test_a_missing_column_and_a_declined_scan_are_unchecked(tmp_path: Path):
    missing = _run(tmp_path, {"gone": _rule()}, _table("now()"))
    assert missing.not_future[0]["reason_code"] == "column_missing"

    other = tmp_path / "other"
    other.mkdir()
    offered = _run(
        other, {"t": _rule()}, _table("now()"), handshake=lambda *_: object()
    )
    assert offered.not_future[0]["reason_code"] == "scan_offered"


def test_one_future_row_hides_a_stale_table_from_freshness_and_the_finding_says_so(
    tmp_path: Path,
):
    lag = {"max_lag": "6h", "basis": "capture"}
    result = _run(
        tmp_path,
        {"t": _rule(freshness=lag)},
        _table("now() - interval 9 day", "now() + interval 1 day"),
    )
    assert [r["status"] for r in result.freshness] == ["satisfied"]
    [found] = result.findings
    assert found.code == "future_values"
    assert found.data["freshness_declared"] is True
    assert "freshness" in found.detail


def test_a_personal_data_column_is_judged_by_counts(tmp_path: Path):
    result = _run(
        tmp_path,
        {"date_of_birth": _rule({"timezone": "UTC"})},
        "create table fct as select date '2999-01-01' as date_of_birth",
    )
    [found] = result.findings
    assert found.data["future_rows"] == 1
    assert "2999" not in json.dumps(found.model_dump(mode="json"))


@pytest.mark.parametrize(
    "value", [None, False, {}, {"timezone": "x' or 1=1"}, {"tolerance": "0s"}, "yes"]
)
def test_a_rule_the_schema_would_refuse_is_never_guessed_into_a_check(value):
    assert nf.read_rule("t", {"not_future": value}) is None


def test_the_cli_and_the_engine_return_the_same_records(tmp_path: Path, capsys):
    from exmergo_dex_core.cli import main
    from exmergo_dex_core.engine import DexEngine

    _run(tmp_path, {"t": _rule()}, _table("now() + interval 1 day"))
    (tmp_path / "dbt_project.yml").write_text("name: p\nversion: '1.0'\nprofile: p\n")
    (tmp_path / ".dex").mkdir()
    (tmp_path / ".dex" / "config.yml").write_text(
        f"connector: duckdb\nduckdb:\n  path: {tmp_path / 'warehouse.duckdb'}\n"
    )
    main(["--repo-root", str(tmp_path), "maintain", "verify"])
    shown = json.loads(capsys.readouterr().out)["data"]
    with DexEngine.from_repo(tmp_path) as engine:
        data = engine.verify().data()
    assert shown["not_future"] == data["not_future"]
    assert shown["findings"] == data["findings"]
    assert shown["not_future"][0]["status"] == "contradicted"
