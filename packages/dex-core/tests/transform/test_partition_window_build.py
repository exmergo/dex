"""The partition window's unit tests, in a real ``dbt build`` on DuckDB (#1739).

The plan writes the window into the model's branch; ``transform test
--scaffold`` reads the three programs that leaves (the full build, one
partition's window and the watermark a run with no partition takes) and writes
a test of each. Filled in, they are the behaviour evidence the plan check does
not give:

- with no vars, the rewritten model's watermark program returns the original
  model's rows, and the same test passes on the original;
- with a window, it returns exactly the window's rows, and the same test fails
  on the original model, which ignores the window, and on a window with an
  inclusive upper edge.

``incremental_replay`` on the partitioned model stays ``unchecked`` until a
window test and a watermark test both pass, and reads ``satisfied`` once they
do.
"""

from __future__ import annotations

import contextlib
import json
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest
import yaml

from exmergo_dex_core.cli import main

from .test_partition_window import DAILY, MODEL


def _run(argv: list[str], capsys) -> tuple[int, dict]:
    rc = main(argv)
    return rc, json.loads(capsys.readouterr().out)


@pytest.fixture(scope="module")
def scaffolded(tmp_path_factory: pytest.TempPathFactory) -> dict[str, Any]:
    """The events repository with the window written into its model by a
    declaration plan, applied, and its three unit tests scaffolded, applied
    and filled in."""

    duckdb = pytest.importorskip("duckdb")
    pytest.importorskip("dbt.cli.main")
    root = tmp_path_factory.mktemp("window")
    conn = duckdb.connect(str(root / "wh.duckdb"))
    conn.execute(
        "create table events (event_id integer, kind varchar, loaded_at timestamp)"
    )
    conn.execute(
        "insert into events values (1, 'a', '2024-01-01 10:00'), "
        "(2, 'b', '2024-01-02 10:00'), (3, 'c', null)"
    )
    conn.close()
    project = root / "proj"
    (project / "models").mkdir(parents=True)
    (project / "dbt_project.yml").write_text(
        'name: ev\nversion: "1.0.0"\nprofile: ev\nmodel-paths: ["models"]\n',
        encoding="utf-8",
    )
    (project / "profiles.yml").write_text(
        "ev:\n  target: dev\n  outputs:\n    dev:\n      type: duckdb\n"
        f"      path: {root / 'wh.duckdb'}\n",
        encoding="utf-8",
    )
    (project / "models" / "_sources.yml").write_text(
        "version: 2\nsources:\n  - name: wh\n    schema: main\n"
        "    tables:\n      - name: events\n",
        encoding="utf-8",
    )
    (project / "models" / "fct_events.sql").write_text(MODEL, encoding="utf-8")
    (root / ".dex").mkdir()
    (root / ".dex" / "config.yml").write_text(
        f"connector: duckdb\nduckdb:\n  path: {root / 'wh.duckdb'}\n",
        encoding="utf-8",
    )
    capsys = _Capture()
    base = ["--repo-root", str(root)]

    rc, mapped = capsys.run(main, [*base, "explore", "map"])
    assert rc == 0, mapped["errors"]
    payload = root / "declare.json"
    payload.write_text(
        json.dumps(
            {
                "declarations": [
                    {
                        "model": "fct_events",
                        "description": "One row per event.",
                        "partitions": DAILY,
                        "columns": {"loaded_at": {"role": "time"}},
                    }
                ]
            }
        ),
        encoding="utf-8",
    )
    rc, planned = capsys.run(
        main, [*base, "transform", "plan", "partitions", "--edits-file", str(payload)]
    )
    assert rc == 0, planned["errors"]
    window_plan = planned["data"]["plan_id"]
    rc, applied = capsys.run(main, [*base, "transform", "apply", window_plan])
    assert rc == 0, applied["errors"]

    rc, scaffold = capsys.run(
        main, [*base, "transform", "test", "--scaffold", "fct_events"]
    )
    assert rc == 0, scaffold["errors"]
    rc, applied = capsys.run(
        main, [*base, "transform", "apply", scaffold["data"]["plan_id"]]
    )
    assert rc == 0, applied["errors"]
    tests = project / "models" / "test_fct_events.yml"
    written = tests.read_text(encoding="utf-8")
    tests.write_text(_filled(written), encoding="utf-8")
    return {
        "root": root,
        "window_plan": window_plan,
        "scaffold": scaffold["data"],
        "written": written,
        "rewritten": (project / "models" / "fct_events.sql").read_text("utf-8"),
    }


class _Capture:
    """``capsys`` for a module-scoped fixture: the CLI's one JSON line."""

    def run(self, entry: Any, argv: list[str]) -> tuple[int, dict]:
        import contextlib
        import io

        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            rc = entry(argv)
        return rc, json.loads(out.getvalue())


def _filled(written: str) -> str:
    """The scaffold's three stubs, filled in: the full build passes its one
    row through; the watermark run (watermark 2024-01-02, strict ``>``) loads
    only the row after it; one partition's run, ``[2024-01-02, 2024-01-03)``,
    loads exactly the rows on ``min_date`` and just before ``max_date``."""

    full, watermark, window, tail = written.split("        - {}\n")
    return (
        full
        + '        - {event_id: 1, kind: "example", loaded_at: "2024-01-01 00:00:00"}\n'
        + watermark
        + "        - {event_id: 3}\n"
        + window
        + "        - {event_id: 2}\n        - {event_id: 3}\n"
        + tail
    )


def _build(root: Path, capsys, *extra: str) -> dict:
    _rc, built = _run(
        [
            "--repo-root",
            str(root),
            "transform",
            "build",
            "--target",
            "dev",
            "--select",
            "fct_events",
            "--full-refresh",
            *extra,
        ],
        capsys,
    )
    return built


def _statuses(built: dict) -> dict[str, str]:
    return {n["name"]: n["status"] for n in built["data"]["nodes"]}


def _model(root: Path) -> Path:
    return root / "proj" / "models" / "fct_events.sql"


def test_the_scaffold_writes_a_test_of_each_program(scaffolded) -> None:
    data = scaffolded["scaffold"]
    assert data["incremental"]["tests"] == [
        "test_fct_events",
        "test_fct_events_incremental",
        "test_fct_events_window",
    ]
    assert data["incremental"]["window"] == {
        "column": "loaded_at",
        "input": "events",
        "vars": {"min_date": "2024-01-02", "max_date": "2024-01-03"},
        "edges": "placed",
    }
    tests = yaml.safe_load(scaffolded["written"])["unit_tests"]
    _full, watermark, window = tests
    # The watermark run states that it passes no window, so a project that
    # sets the vars cannot turn it into a window test.
    assert watermark["overrides"] == {
        "macros": {"is_incremental": True},
        "vars": {"min_date": None, "max_date": None},
    }
    assert window["overrides"] == {
        "macros": {"is_incremental": True},
        "vars": {"min_date": "2024-01-02", "max_date": "2024-01-03"},
    }
    source, this = window["given"]
    assert this["input"] == "this" and this["format"] == "sql"
    assert [row["loaded_at"] for row in source["rows"]] == [
        "2024-01-01 23:59:59",
        "2024-01-02 00:00:00",
        "2024-01-02 23:59:59",
        "2024-01-03 00:00:00",
        None,
    ]
    assert len({row["event_id"] for row in source["rows"]}) == 5
    # The expectation stays the reader's: the stub is empty.
    assert window["expect"]["rows"] == [{}]


@contextlib.contextmanager
def _trial(root: Path, sql: str, *tests: str) -> Iterator[None]:
    """The model written as ``sql`` with only the unit ``tests`` named, put
    back afterwards: dbt skips a model's other unit tests once one fails, so
    each claim is read from a build of its own."""

    model = _model(root)
    schema = root / "proj" / "models" / "test_fct_events.yml"
    kept_sql, filled = model.read_text("utf-8"), schema.read_text("utf-8")
    kept = [t for t in yaml.safe_load(filled)["unit_tests"] if t["name"] in tests]
    try:
        model.write_text(sql, encoding="utf-8")
        schema.write_text(
            yaml.safe_dump({"version": 2, "unit_tests": kept}, sort_keys=False),
            encoding="utf-8",
        )
        yield
    finally:
        model.write_text(kept_sql, encoding="utf-8")
        schema.write_text(filled, encoding="utf-8")


def test_the_rewritten_model_passes_all_three_tests(scaffolded, capsys) -> None:
    assert _statuses(_build(scaffolded["root"], capsys)) == {
        "test_fct_events": "pass",
        "test_fct_events_incremental": "pass",
        "test_fct_events_window": "pass",
        "fct_events": "success",
    }


def test_the_original_returns_the_watermark_rows_and_ignores_the_window(
    scaffolded, capsys
) -> None:
    """The same filled tests on the model before the rewrite: its watermark
    program returns the rows the rewritten one does, and it ignores the
    window, so the window test is the one that tells them apart."""

    root = scaffolded["root"]
    with _trial(root, MODEL, "test_fct_events_incremental"):
        watermark = _statuses(_build(root, capsys))
    with _trial(root, MODEL, "test_fct_events_window"):
        window = _statuses(_build(root, capsys))

    assert watermark["test_fct_events_incremental"] == "pass"
    assert window["test_fct_events_window"] == "fail"


def test_a_window_with_an_inclusive_upper_edge_fails_its_test(
    scaffolded, capsys
) -> None:
    root = scaffolded["root"]
    inclusive = scaffolded["rewritten"].replace(
        "loaded_at < '{{ var(\"max_date\") }}'",
        "loaded_at <= '{{ var(\"max_date\") }}'",
    )
    assert inclusive != scaffolded["rewritten"]

    with _trial(root, inclusive, "test_fct_events_window"):
        planted = _statuses(_build(root, capsys))
    with _trial(root, inclusive, "test_fct_events_incremental"):
        watermark = _statuses(_build(root, capsys))

    assert planted["test_fct_events_window"] == "fail"
    assert watermark["test_fct_events_incremental"] == "pass"


def _replay(built: dict) -> list[dict]:
    return built["data"]["completion"]["obligations"]["incremental_replay"]


def test_replay_stays_unchecked_until_both_runs_pass(scaffolded, capsys) -> None:
    root = scaffolded["root"]
    tests = root / "proj" / "models" / "test_fct_events.yml"
    filled = tests.read_text(encoding="utf-8")
    document = yaml.safe_load(filled)
    plan = ["--for-plan", scaffolded["window_plan"]]

    def without(name: str) -> str:
        kept = [t for t in document["unit_tests"] if t["name"] != name]
        return yaml.safe_dump({"version": 2, "unit_tests": kept}, sort_keys=False)

    try:
        tests.write_text(without("test_fct_events_window"), encoding="utf-8")
        (no_window,) = _replay(_build(root, capsys, *plan))
        tests.write_text(without("test_fct_events_incremental"), encoding="utf-8")
        (no_watermark,) = _replay(_build(root, capsys, *plan))
    finally:
        tests.write_text(filled, encoding="utf-8")
    built = _build(root, capsys, *plan)
    (both,) = _replay(built)
    # No comparison is owed for the window rewrite: the plan check holds it.
    completion = built["data"]["completion"]
    assert not completion["obligations"].get("comparison")
    assert "comparison_not_run" not in json.dumps(completion.get("unverified"))

    assert (no_window["status"], no_window.get("reason_code")) == (
        "unchecked",
        "no_window_test",
    )
    assert (no_watermark["status"], no_watermark.get("reason_code")) == (
        "unchecked",
        "no_watermark_test",
    )
    assert both["status"] == "satisfied"


# --- a partitions written in YAML alone (#1903) -----------------------------------


def _replay_records(built: dict) -> list[dict]:
    return built["data"]["completion"]["obligations"].get("incremental_replay") or []


def test_a_yaml_only_partitions_owes_the_replay_until_both_runs_pass(
    tmp_path: Path, capsys
) -> None:
    """The model already reads both vars, so the declaration writes YAML
    alone; its ``--for-plan`` build still owes the window run's test."""

    duckdb = pytest.importorskip("duckdb")
    pytest.importorskip("dbt.cli.main")
    from exmergo_dex_core.transform import partition_window as pw

    root = tmp_path
    conn = duckdb.connect(str(root / "wh.duckdb"))
    conn.execute(
        "create table events (event_id integer, kind varchar, loaded_at timestamp)"
    )
    conn.execute("insert into events values (1, 'a', '2024-01-01 10:00')")
    conn.close()
    project = root / "proj"
    (project / "models").mkdir(parents=True)
    (project / "dbt_project.yml").write_text(
        'name: ev\nversion: "1.0.0"\nprofile: ev\nmodel-paths: ["models"]\n',
        encoding="utf-8",
    )
    (project / "profiles.yml").write_text(
        "ev:\n  target: dev\n  outputs:\n    dev:\n      type: duckdb\n"
        f"      path: {root / 'wh.duckdb'}\n",
        encoding="utf-8",
    )
    (project / "models" / "_sources.yml").write_text(
        "version: 2\nsources:\n  - name: wh\n    schema: main\n"
        "    tables:\n      - name: events\n",
        encoding="utf-8",
    )
    _model(root).write_text(
        pw.rewrite(MODEL, "fct_events", "loaded_at"), encoding="utf-8"
    )
    (root / ".dex").mkdir()
    (root / ".dex" / "config.yml").write_text(
        f"connector: duckdb\nduckdb:\n  path: {root / 'wh.duckdb'}\n",
        encoding="utf-8",
    )
    base = ["--repo-root", str(root)]

    def run(*argv: str) -> dict:
        rc, out = _run([*base, *argv], capsys)
        assert rc == 0, out["errors"]
        return out

    def build(*extra: str) -> dict:
        _rc, out = _run(
            [
                *base,
                *("transform", "build", "--target", "dev", "--select", "fct_events"),
                *extra,
            ],
            capsys,
        )
        return out

    def plan(declaration: dict) -> str:
        payload = root / "declare.json"
        payload.write_text(json.dumps({"declarations": [declaration]}), "utf-8")
        planned = run("transform", "plan", "partitions", "--edits-file", str(payload))
        return planned["data"]["plan_id"]

    run("explore", "map")
    declared = plan(
        {
            "model": "fct_events",
            "description": "One row per event.",
            "partitions": DAILY,
            "columns": {"loaded_at": {"role": "time"}},
        }
    )
    exported = run("transform", "export", declared)["data"]
    document = root / "plan.json"
    document.write_text(json.dumps(exported.get("plan") or exported), "utf-8")
    applied = run("transform", "apply", declared)
    assert applied["data"]["written"] == ["models/fct_events.yml"]

    (from_plan,) = _replay_records(build("--for-plan", declared))
    (from_document,) = _replay_records(build("--for-plan-file", str(document)))
    for record in (from_plan, from_document):
        assert (record["model"], record["status"], record.get("reason_code")) == (
            "fct_events",
            "unchecked",
            "no_window_test",
        )

    scaffold = run("transform", "test", "--scaffold", "fct_events")
    run("transform", "apply", scaffold["data"]["plan_id"])
    tests = project / "models" / "test_fct_events.yml"
    tests.write_text(_filled(tests.read_text("utf-8")), encoding="utf-8")
    (satisfied,) = _replay_records(build("--for-plan", declared))
    assert satisfied["status"] == "satisfied"

    # A YAML edit that keeps the partitions owes nothing.
    described = plan({"model": "fct_events", "description": "One event per row."})
    run("transform", "apply", described)
    assert _replay_records(build("--for-plan", described)) == []
