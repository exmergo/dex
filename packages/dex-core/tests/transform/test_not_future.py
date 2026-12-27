"""``not_future`` on a declared time column, and ``dex_not_future`` (#2053).

The field, its rendering and retirement, what a plan refuses, the macro's
expressions against ``maintain verify``'s, and the test run by dbt on DuckDB.
Whether the two agree row for row is the parity harness's question
(``test_generated_parity.py``).
"""

from __future__ import annotations

import json
import re
import subprocess
import sys
from pathlib import Path

import pytest
import yaml

from exmergo_dex_core import generated_tests as gt
from exmergo_dex_core.cli import main
from exmergo_dex_core.maintain import freshness as freshness_mod
from exmergo_dex_core.maintain import not_future as nf
from exmergo_dex_core.semantic_declarations import DeclarationError
from exmergo_dex_core.transform import scaffold
from exmergo_dex_core.transform.declarations import parse_declarations, render
from exmergo_dex_core.transform.plans import EditKind, PlanEdit
from exmergo_dex_core.transform.validate import validate_edit

NAME = gt.NOT_FUTURE
ROME = {"timezone": "Europe/Rome", "tolerance": "5m"}


def _declared(rule=True, role="time") -> dict:
    column = {"not_future": rule, "role": role}
    return {"model": "fct_orders", "columns": {"loaded_at": column}}


def _render(rule, content=None, generated=None, notes=None) -> str:
    [declaration] = parse_declarations([_declared(rule)])
    return render(
        content, declaration, notes=notes, render_tests=True, generated=generated
    )


def _column(content: str) -> dict:
    return yaml.safe_load(content)["models"][0]["columns"][0]


# --- the field and its rendering ----------------------------------------------------


@pytest.mark.parametrize(
    ("written", "stored", "arguments"),
    [
        (True, True, None),
        (
            {"timezone": "Europe/Rome", "tolerance": "300s"},
            ROME,
            {"timezone": "Europe/Rome", "tolerance_seconds": 300},
        ),
        ({"tolerance": "30s"}, {"tolerance": "30s"}, {"tolerance_seconds": 30}),
    ],
)
def test_it_renders_the_rule_and_one_test(written, stored, arguments):
    rows: list = []
    content = _render(written, generated=rows)
    column = _column(content)
    assert column["config"]["meta"]["dex"] == {"role": "time", "not_future": stored}
    [test] = column["data_tests"]
    assert test[NAME].get("arguments") == arguments
    assert test[NAME]["config"]["tags"] == [gt.EVERY_RUN]
    assert [row["status"] for row in rows] == ["added"]
    assert _render(written, content=content) == content


@pytest.mark.parametrize(
    "bad",
    [
        False,
        {},
        "yes",
        1,
        {"timezone": None},
        {"timezone": "Rome"},
        {"timezone": "UTC' or 1=1"},
        {"tolerance": "0s"},
        {"tolerance": 5},
        {"zone": "UTC"},
    ],
)
def test_a_rule_that_states_nothing_readable_is_refused(bad):
    with pytest.raises(DeclarationError, match="not_future"):
        parse_declarations([_declared(bad)])


def test_a_changed_rule_retires_the_test_for_the_old_one():
    once = _render(True)
    rows: list = []
    notes: list = []
    changed = _render(ROME, content=once, generated=rows, notes=notes)
    [test] = _column(changed)["data_tests"]
    assert test[NAME]["arguments"]["tolerance_seconds"] == 300
    retired = next(row for row in rows if row["status"] == "retired")
    assert retired["reason"] == "not_future_changed"
    assert any("time zone or tolerance" in note for note in notes)
    assert _render(ROME, content=changed) == changed
    # And back to the bare rule, whose test has no arguments.
    assert len(_column(_render(True, content=changed))["data_tests"]) == 1


def test_a_customized_test_for_the_old_rule_is_kept_and_reported():
    once = _render(ROME).replace("tags:", "severity: warn\n                tags:")
    rows: list = []
    notes: list = []
    changed = _render(True, content=once, generated=rows, notes=notes)
    assert len(_column(changed)["data_tests"]) == 2
    stale = next(row for row in rows if row["status"] == "stale")
    assert stale["kept"] == "customized"
    assert any("still holds the column to the old limit" in note for note in notes)


# --- the plan ---------------------------------------------------------------------


def _repo(tmp_path: Path, render_tests: str) -> Path:
    (tmp_path / ".dex").mkdir(exist_ok=True)
    (tmp_path / ".dex" / "config.yml").write_text(
        f"connector: duckdb\nduckdb:\n  path: {tmp_path / 'dev.duckdb'}\n"
        f"declarations:\n  render_tests: {render_tests}\n",
        encoding="utf-8",
    )
    return tmp_path


DATE_SQL = "select 1 as order_id, cast('2026-01-01' as date) as loaded_at\n"


def _plan(tmp_path: Path, capsys, sql: str, rule) -> dict:
    payload = tmp_path / "edits.json"
    payload.write_text(
        json.dumps(
            {
                "edits": [
                    {
                        "path": "models/marts/fct_orders.sql",
                        "kind": "model_sql",
                        "content": sql,
                    }
                ],
                "declarations": [_declared(rule)],
            }
        ),
        encoding="utf-8",
    )
    main(
        [
            "--repo-root",
            str(tmp_path),
            "transform",
            "plan",
            "orders",
            "--edits-file",
            str(payload),
        ]
    )
    return json.loads(capsys.readouterr().out)


def test_the_plan_writes_the_macro_and_accepts_a_date_with_its_zone(
    dbt_project_dir: Path, tmp_path: Path, capsys
):
    planned = _plan(_repo(tmp_path, "true"), capsys, DATE_SQL, ROME)
    assert planned["status"] == "ok", planned["errors"]
    assert f"macros/{NAME}.sql" in planned["data"]["paths"]
    assert not any("not_future" in str(w) for w in planned["warnings"])


def test_a_date_with_no_zone_is_refused_naming_the_fix(
    dbt_project_dir: Path, tmp_path: Path, capsys
):
    planned = _plan(_repo(tmp_path, "true"), capsys, DATE_SQL, True)
    assert planned["status"] == "error"
    message = " ".join(map(str, planned["errors"]))
    assert "fct_orders.loaded_at" in message and "timezone" in message


def test_a_rule_already_stated_is_held_to_new_sql(
    dbt_project_dir: Path, tmp_path: Path, capsys
):
    """The column becomes a date in a declaration that does not restate it."""

    repo = _repo(tmp_path, "true")
    stamp = "select 1 as order_id, cast('2026-01-01' as timestamp) as loaded_at\n"
    planned = _plan(repo, capsys, stamp, True)
    assert planned["status"] == "ok", planned["errors"]
    main(["--repo-root", str(repo), "transform", "apply", planned["data"]["plan_id"]])
    capsys.readouterr()
    refused = _plan(repo, capsys, DATE_SQL, None)
    assert refused["status"] == "error", refused
    assert "with no timezone" in " ".join(map(str, refused["errors"]))


def test_an_unread_type_with_no_zone_warns(
    dbt_project_dir: Path, tmp_path: Path, capsys
):
    sql = "select 1 as order_id, date_trunc('day', now()) as loaded_at\n"
    planned = _plan(_repo(tmp_path, "true"), capsys, sql, True)
    assert planned["status"] == "ok", planned["errors"]
    assert "its type could not be read" in str(planned["warnings"])


def test_a_shared_rule_does_not_reach_a_version_that_states_its_own_column():
    from exmergo_dex_core.transform.declarations import _check_not_future

    own = {"timezone": "UTC"}

    def files(v1_columns: list) -> dict[str, str]:
        entry = {
            "name": "m",
            "latest_version": 2,
            "columns": [{"name": "at"}],
            "versions": [{"v": 1, "columns": v1_columns}, {"v": 2}],
        }
        return {
            "models/m.yml": yaml.safe_dump({"version": 2, "models": [entry]}),
            "models/m_v1.sql": "select cast(now() as date) as at",
            "models/m_v2.sql": "select cast(now() as timestamp) as at",
        }

    column = {"role": "time", "not_future": True}
    [shared] = parse_declarations([{"model": "m", "columns": {"at": column}}])

    def check(v1_columns: list) -> list[str]:
        return _check_not_future(shared, files(v1_columns), "models/m_v2.sql", None)

    dex = {"role": "time", "not_future": own}
    stated = {"name": "at", "config": {"meta": {"dex": dex}}}
    excluded = {"include": "all", "exclude": ["at"]}
    assert check([excluded, stated]) == []
    assert check([excluded]) == []
    with pytest.raises(DeclarationError, match=r"m\.v1\.at"):
        check([{"include": "all"}])


# --- the macro file, and its expressions against maintain verify's ----------------


def _asset() -> str:
    return scaffold.macro_edit(NAME, "macros").new_content or ""


def test_the_shipped_macro_passes_the_macro_file_check():
    validate_edit(
        PlanEdit(
            path=f"macros/{NAME}.sql", kind=EditKind.MACRO_SQL, new_content=_asset()
        )
    )


class _ReturnedError(Exception):
    def __init__(self, value):
        self.value = value


def _macros(target_type: str):
    """The asset's macros under plain Jinja, with dbt's ``return`` and
    ``target`` stood in, so each dispatch can be rendered without dbt."""

    import jinja2

    def _return(value):
        raise _ReturnedError(value)

    text = re.sub(r"\{% test .*?\{% endtest %\}", "", _asset(), flags=re.DOTALL)
    env = jinja2.Environment(autoescape=False, extensions=["jinja2.ext.do"])  # noqa: S701
    env.globals.update({"return": _return, "target": {"type": target_type}})
    return env.from_string(text).module


def _call(module, name: str, *args):
    try:
        return str(getattr(module, name)(*args))
    except _ReturnedError as returned:
        return returned.value


def _norm(sql: str) -> str:
    return re.sub(r"\s+", " ", sql).strip().lower()


DIALECTS = (
    "duckdb",
    "postgres",
    "redshift",
    "bigquery",
    "snowflake",
    "databricks",
    "clickhouse",
    "trino",
)


def _dispatched(module, dialect: str, piece: str):
    """The macro dbt's dispatch picks: the adapter's own, else its parent's
    (Redshift has Postgres), else the default."""

    order = [dialect, *(["postgres"] if dialect == "redshift" else []), "default"]
    return next(
        n for p in order if hasattr(module, n := f"{p}__dex_not_future_{piece}")
    )


@pytest.mark.parametrize("dialect", DIALECTS)
@pytest.mark.parametrize("kind", ["date", "ntz", "tz", "unknown"])
@pytest.mark.parametrize("tolerance", [0, 300])
def test_each_dialects_limit_is_the_expression_maintain_verify_sends(
    dialect, kind, tolerance
):
    module = _macros(dialect)
    clock = _call(module, _dispatched(module, dialect, "clock")).strip()
    limit = _dispatched(module, dialect, "limit")
    rendered = _call(module, limit, clock, kind, "Europe/Rome", tolerance)
    assert _norm(rendered) == _norm(
        nf.limit_sql(dialect, kind, "Europe/Rome", tolerance)
    )


@pytest.mark.parametrize("dialect", DIALECTS)
def test_each_dialects_statement_is_one_read_only_select(dialect):
    from exmergo_dex_core.guards.sql_guard import assert_select_only

    for kind in ("date", "ntz", "tz"):
        counted = nf.future_sql(dialect, "t", kind, "Europe/Rome", 300)
        assert_select_only(f"SELECT {counted} FROM m", dialect=dialect)  # noqa: S608


@pytest.mark.parametrize(
    "dtype",
    [
        "TIMESTAMP",
        "TIMESTAMP WITH TIME ZONE",
        "timestamp without time zone",
        "DATETIME",
        "TIMESTAMP_NTZ",
        "TIMESTAMP_LTZ",
        "Nullable(DateTime64(3))",
        "Date32",
        "TIME",
        "INTERVAL",
        "VARCHAR",
    ],
)
@pytest.mark.parametrize("dialect", DIALECTS)
def test_the_macro_reads_a_type_as_maintain_verify_does(dialect, dtype):
    assert _call(_macros(dialect), "dex_not_future_kind", dtype) == (
        freshness_mod.temporal_kind(dialect, dtype)
    )


# --- what dbt runs, on DuckDB --------------------------------------------------------


def _dbt(tmp_path: Path, models: dict[str, tuple[str, dict]], clock: str | None = None):
    """Build ``models`` (name to SELECT and test arguments) as views, run the
    shipped test on each one's ``t``, and return (status, failures) by model.
    ``clock`` freezes the warehouse's clock, as a project overrides it."""

    pytest.importorskip("dbt.adapters.duckdb")
    dbt = Path(sys.executable).parent / "dbt"
    if not dbt.is_file():
        pytest.skip("needs dbt beside the interpreter")
    project = tmp_path / "proj"
    (project / "models").mkdir(parents=True)
    (project / "macros").mkdir()
    (project / "dbt_project.yml").write_text(
        "name: p\nversion: '1.0'\nprofile: p\nconfig-version: 2\n", encoding="utf-8"
    )
    (project / "profiles.yml").write_text(
        "p:\n  target: dev\n  outputs:\n    dev:\n      type: duckdb\n"
        f"      path: {tmp_path / 'w.duckdb'}\n      threads: 1\n",
        encoding="utf-8",
    )
    (project / "macros" / f"{NAME}.sql").write_text(_asset(), encoding="utf-8")
    if clock is not None:
        (project / "macros" / "clock.sql").write_text(
            "{% macro duckdb__dex_not_future_clock() %}"
            f"timestamptz '{clock}'{{% endmacro %}}\n",
            encoding="utf-8",
        )
    entries = []
    for name, (select, arguments) in models.items():
        kind = "ephemeral" if name.startswith("ephemeral") else "view"
        (project / "models" / f"{name}.sql").write_text(
            f"{{{{ config(materialized='{kind}') }}}}\n{select}\n", encoding="utf-8"
        )
        tests = [{NAME: {"arguments": arguments}}]
        entries.append({"name": name, "columns": [{"name": "t", "data_tests": tests}]})
    (project / "models" / "schema.yml").write_text(
        yaml.safe_dump({"version": 2, "models": entries}), encoding="utf-8"
    )
    args = ["--project-dir", str(project), "--profiles-dir", str(project)]
    subprocess.run(  # noqa: S603 - the venv's own dbt, on a fixture project
        [str(dbt), "build", *args], cwd=project, capture_output=True, check=False
    )
    ran = json.loads((project / "target" / "run_results.json").read_text())["results"]
    out = {}
    for name in models:
        [result] = [
            r for r in ran if r["unique_id"].startswith(f"test.p.{NAME}_{name}_t")
        ]
        out[name] = (result["status"], int(result["failures"] or 0))
    return out


def test_dbt_counts_the_rows_past_the_clock_and_errors_where_it_cannot_judge(
    tmp_path: Path,
):
    rows = " union all ".join(
        f"select {value} as t"
        for value in (
            "now()",
            "now() + interval 1 day",
            "'infinity'::timestamptz",
            "null",
        )
    )
    ahead = "select now() + interval 300 second as t"
    assert _dbt(
        tmp_path,
        {
            "mixed": (rows, {}),
            "equal": ("select now() as t", {}),
            "empty": ("select now() as t where 1 = 0", {}),
            "tolerated": (ahead, {"tolerance_seconds": 300}),
            "past_tolerance": (ahead, {"tolerance_seconds": 299}),
            "zoneless_date": ("select current_date as t", {}),
            "text": ("select 'tomorrow' as t", {}),
            "ephemeral_date": ("select current_date as t", {"timezone": "UTC"}),
            "bad_zone": ("select now() as t", {"timezone": "UTC' or 1=1"}),
        },
    ) == {
        "mixed": ("fail", 2),
        "equal": ("pass", 0),
        "empty": ("pass", 0),
        "tolerated": ("pass", 0),
        "past_tolerance": ("fail", 1),
        "zoneless_date": ("error", 0),
        "text": ("error", 0),
        "ephemeral_date": ("error", 0),
        "bad_zone": ("error", 0),
    }


@pytest.mark.parametrize(
    ("clock", "verdict"),
    [
        ("2026-03-10 22:59:59+00", ("fail", 1)),
        ("2026-03-10 23:00:00+00", ("pass", 0)),
    ],
)
def test_dbt_holds_a_date_to_the_zones_day_on_both_sides_of_midnight(
    tmp_path: Path, clock: str, verdict
):
    rome = {"timezone": "Europe/Rome"}
    ran = _dbt(tmp_path, {"day": ("select date '2026-03-11' as t", rome)}, clock)
    assert ran == {"day": verdict}
