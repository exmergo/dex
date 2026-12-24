"""``dex_date_format``: the generated test for a text column's date format (#2052).

A column declaring ``date_format`` renders this column test, with
``declarations.render_tests`` on: it fails with the count of non-NULL values
that are not a date written in that format. Whether the test agrees with
``maintain verify``'s ``date_format_mismatch`` is the parity harness's question
(``test_generated_parity.py``); these are the formats, the calendar the
expression accepts, the plan-time refusals and the rendering.
"""

from __future__ import annotations

import datetime
import json
import re
from pathlib import Path

import duckdb
import jinja2
import pytest
import sqlglot
import yaml

from exmergo_dex_core import date_formats as df
from exmergo_dex_core import generated_tests as gt
from exmergo_dex_core.cli import main
from exmergo_dex_core.semantic_declarations import COLUMN_FIELDS, ColumnDeclaration
from exmergo_dex_core.transform import scaffold
from exmergo_dex_core.transform.declarations import (
    DeclarationError,
    parse_declarations,
    render,
)

NAME = gt.DATE_FORMAT

SUPPORTED = (
    "YYYY-MM-DD",
    "DD/MM/YYYY",
    "MM.DD.YYYY",
    "DD MM YYYY",
    "YYYYMMDD",
    "YYYY-MM-DD HH:MI",
    "YYYY-MM-DDTHH:MI:SS",
    "YYYY-MM-DDTHH:MI:SS.FF3Z",
    "DD.MM.YYYY HH:MI:SS.FF9",
    "YYYYMMDDHHMISSFF6",
    "YYYYMMDDTHHMISSZ",
)


# --- the formats ------------------------------------------------------------------


@pytest.mark.parametrize("fmt", SUPPORTED)
def test_a_supported_format_is_kept_as_written(fmt):
    assert ColumnDeclaration(date_format=fmt).date_format == fmt


@pytest.mark.parametrize(
    "fmt",
    [
        "",
        "YYYY-MM",
        "YYYY-MM-MM",
        "yyyy-mm-dd",
        "%Y-%m-%d",
        "YY-MM-DD",
        "DD-MON-YYYY",
        "YYYY-MM-DD\n",
        " YYYY-MM-DD",
        "YYYY--MM-DD",
        "YYYY-MM-DDZ",
        "YYYY-MM-DD HH",
        "YYYY-MM-DD HH:MM",
        "YYYY-MM-DD HH:MI.FF3",
        "YYYY-MM-DD HH:MI:SS.FF0",
        "YYYY-MM-DD HH:MI:SS AM",
        "YYYY-MM-DDTHH:MI:SS+00:00",
        "YYYY-MM-DDTHH:MI:SSTZH:TZM",
        "YYYY'MM'DD",
    ],
)
def test_an_unsupported_format_is_refused_naming_what_is_supported(fmt):
    with pytest.raises(DeclarationError, match="YYYY, MM and DD, each once"):
        parse_declarations([{"model": "m", "columns": {"c": {"date_format": fmt}}}])


@pytest.mark.parametrize(
    ("data_type", "text"),
    [
        ("VARCHAR", True),
        ("character varying(20)", True),
        ("STRING", True),
        ("TEXT", True),
        ("Nullable(String)", True),
        ("LowCardinality(Nullable(String))", True),
        ("DATE", False),
        ("TIMESTAMP", False),
        ("INTEGER", False),
        ("VARCHAR[]", False),
        ("ARRAY<STRING>", False),
        ("Array(String)", False),
        ("STRUCT(a VARCHAR)", False),
        ("MAP(VARCHAR, VARCHAR)", False),
        ("ENUM('TEXT')", False),
    ],
)
def test_only_plain_text_holds_a_written_date(data_type, text):
    assert df.accepts(data_type) is text


# --- the calendar -----------------------------------------------------------------


@pytest.mark.parametrize("fmt", ["YYYY-MM-DD", "DD/MM/YYYY", "YYYYMMDD"])
def test_the_expression_accepts_the_calendar_and_nothing_else(fmt):
    """Every year from 0000 to 9999 with months 0 to 13 and days 0 to 32: the
    accepted strings are exactly the dates Python's own calendar holds."""

    days = (datetime.date.max - datetime.date.min).days + 1
    written = fmt.replace("YYYY", "%1$04d").replace("MM", "%2$02d")
    written = written.replace("DD", "%3$02d")
    con = duckdb.connect()
    accepted, real = con.execute(
        f"""
        with parts as (
            select y, m, d from range(0, 10000) t(y), range(0, 14) u(m),
                range(0, 33) v(d)
        ), texts as (
            select y, m, d, replace(replace(replace('{fmt}',
                'YYYY', lpad(y::varchar, 4, '0')), 'MM', lpad(m::varchar, 2, '0')),
                'DD', lpad(d::varchar, 2, '0')) as c
            from parts
        )
        select count(*), count(*) filter (
            y >= 1 and m between 1 and 12
            and d between 1 and day(last_day(make_date(greatest(y, 1)::int,
                least(greatest(m, 1), 12)::int, 1)))
        )
        from texts where not ({df.mismatch("c", fmt)})
        """  # noqa: S608
    ).fetchone()
    assert (accepted, real) == (days, days)


@pytest.mark.parametrize(
    ("fmt", "value", "ok"),
    [
        ("YYYY-MM-DD", "2024-02-29", True),
        ("YYYY-MM-DD", "1900-02-29", False),
        ("YYYY-MM-DD", "2000-02-29", True),
        ("YYYY-MM-DD", "0000-02-29", False),
        ("YYYY-MM-DD", "2026-2-3", False),
        ("YYYY-MM-DD", "2026-02-03\n", False),
        ("YYYY-MM-DD", "", False),
        ("YYYY-MM-DD", "\uff12\uff10\uff12\uff16-02-03", False),
        ("MM.DD.YYYY", "02x03x2026", False),
        ("YYYY-MM-DD HH:MI:SS", "2026-02-03 23:59:59", True),
        ("YYYY-MM-DD HH:MI:SS", "2026-02-03 24:00:00", False),
        ("YYYY-MM-DD HH:MI:SS", "2026-02-03 10:60:00", False),
        ("YYYY-MM-DD HH:MI:SS", "2026-02-03 10:00:60", False),
        ("YYYY-MM-DD HH:MI:SS", "2026-02-03T10:00:00", False),
        ("YYYY-MM-DDTHH:MI:SS.FF3Z", "2026-02-03T10:00:00.123Z", True),
        ("YYYY-MM-DDTHH:MI:SS.FF3Z", "2026-02-03T10:00:00.12Z", False),
        ("YYYY-MM-DDTHH:MI:SS.FF3Z", "2026-02-30T10:00:00.123Z", False),
        ("YYYY-MM-DDTHH:MI:SS.FF3Z", "2026-02-03T10:00:00.123", False),
    ],
)
def test_the_edges(fmt, value, ok):
    con = duckdb.connect()
    [(mismatched,)] = con.execute(
        f"select {df.mismatch('c', fmt)} from (select ? as c)",  # noqa: S608
        [value],
    ).fetchall()
    assert mismatched is not ok


def test_a_null_is_never_a_mismatch():
    con = duckdb.connect()
    condition = df.mismatch("c", "YYYY-MM-DD")
    assert con.execute(
        f"select count(case when {condition} then 1 end) "  # noqa: S608
        "from (select cast(null as varchar) as c)"
    ).fetchone() == (0,)


# --- the macro ----------------------------------------------------------------------


@pytest.mark.parametrize("fmt", SUPPORTED)
def test_the_macro_builds_the_same_expression(fmt):
    """The test's Jinja and verify's Python are two writings of one rule."""

    text = _asset()
    start = text.index("{% macro dex_date_format_shape(format) %}")
    end = text.index("{% endmacro %}", start) + len("{% endmacro %}")
    env = jinja2.Environment(extensions=["jinja2.ext.do"], autoescape=False)  # noqa: S701
    env.globals["modules"] = {"re": re}
    shape = env.from_string(text[start:end]).module.dex_date_format_shape(fmt)
    assert str(shape).strip() == f"{df.length(fmt)}|{df.pattern(fmt)}"


def _asset() -> str:
    path = Path(scaffold.__file__).parent / "assets" / "macros" / f"{NAME}.sql"
    return path.read_text(encoding="utf-8")


@pytest.mark.parametrize("dialect", sorted(gt.ALL_CONNECTORS))
def test_the_expression_reaches_every_dialect_unchanged(dialect):
    fmt = "DD.MM.YYYY HH:MI:SS.FF3Z"
    sql = f"SELECT COUNT(CASE WHEN {df.mismatch('c', fmt)} THEN 1 END) FROM t"  # noqa: S608
    written = sqlglot.transpile(sql, read="duckdb", write=dialect)[0]
    assert df.pattern(fmt) in written
    assert "\\" not in df.pattern(fmt) and "{" not in df.pattern(fmt)


def test_it_ships_as_an_every_run_test_on_every_connector():
    [kind] = [k for k in gt.kinds() if k.name == NAME]
    assert kind.cadence == gt.EVERY_RUN
    assert kind.dialects == gt.ALL_CONNECTORS
    assert kind.named_by_claim
    assert NAME in scaffold.MACRO_ASSETS
    assert "date_format" in COLUMN_FIELDS


# --- planning -----------------------------------------------------------------------


def _plan(repo: Path, capsys, sql: str, column: dict, also: list = ()) -> dict:
    payload = {
        "edits": [
            *also,
            {"path": "models/fct_orders.sql", "kind": "model_sql", "content": sql},
        ],
        "declarations": [{"model": "fct_orders", "columns": {"day": column}}],
    }
    edits = repo / "edits.json"
    edits.write_text(json.dumps(payload))
    argv = ["transform", "plan", "declare", "--edits-file", str(edits)]
    capsys.readouterr()
    main([*argv, "--repo", str(repo)])
    return json.loads(capsys.readouterr().out)


@pytest.fixture
def planned(dbt_project_dir: Path, tmp_path: Path, capsys):
    from .test_unit_range import _repo

    repo = _repo(tmp_path, "true")
    return lambda sql, column: _plan(repo, capsys, sql, column)


@pytest.mark.parametrize(
    ("expression", "status", "warned"),
    [
        ("'2026-02-03'", "ok", False),
        ("cast(1 as varchar)", "ok", False),
        ("concat('a', 'b')", "ok", True),
        ("cast('2026-02-03' as date)", "error", False),
        ("cast(20260203 as integer)", "error", False),
    ],
)
def test_the_column_must_hold_text(planned, expression, status, warned):
    out = planned(f"select {expression} as day\n", {"date_format": "YYYY-MM-DD"})
    assert out["status"] == status, out["errors"]
    said = any("could not be confirmed as text" in w for w in out["warnings"])
    assert said is warned
    if status == "error":
        assert "declares a date_format, but" in json.dumps(out["errors"])


# --- rendering ----------------------------------------------------------------------


def _render(fmt: str, *, content=None, generated=None, render_tests=True) -> str:
    [declaration] = parse_declarations(
        [{"model": "fct_orders", "columns": {"day": {"date_format": fmt}}}]
    )
    return render(content, declaration, render_tests=render_tests, generated=generated)


def _column(text: str) -> dict:
    [column] = yaml.safe_load(text)["models"][0]["columns"]
    return column


def test_it_renders_under_the_column_named_by_its_claim():
    text = _render("YYYY-MM-DD")
    column = _column(text)
    assert column["config"]["meta"]["dex"] == {"date_format": "YYYY-MM-DD"}
    [test] = column["data_tests"]
    body = test[NAME]
    claim = body["config"]["meta"]["dex"]["claim"]
    assert body["name"] == f"{NAME}_{claim}"
    assert body["arguments"] == {"format": "YYYY-MM-DD"}
    assert _render("YYYY-MM-DD", content=text) == text


def test_the_switch_off_still_records_the_format():
    column = _column(_render("YYYY-MM-DD", render_tests=False))
    assert column["config"]["meta"]["dex"]["date_format"] == "YYYY-MM-DD"
    assert "data_tests" not in column


@pytest.mark.parametrize("customized", [False, True])
def test_a_changed_format_replaces_the_test_dex_wrote(customized):
    text = _render("YYYY-MM-DD")
    if customized:
        text = text.replace("tags:", "severity: warn\n                tags:", 1)
    rows: list = []
    after = _column(_render("DD/MM/YYYY", content=text, generated=rows))
    formats = [t[NAME]["arguments"]["format"] for t in after["data_tests"]]
    [old] = [r for r in rows if r.get("reason") == "date_format_changed"]
    if customized:
        assert sorted(formats) == ["DD/MM/YYYY", "YYYY-MM-DD"]
        assert old["status"] == "stale"
    else:
        assert formats == ["DD/MM/YYYY"]
        assert old["status"] == "retired"


_VERSIONED = """\
version: 2
models:
  - name: m
    latest_version: 2
    columns:
      - name: day
    versions:
      - v: 1
      - v: 2
        columns:
          - include: all
            exclude: [day]
{own}"""


@pytest.mark.parametrize("own", ["", "          - name: day\n"])
def test_a_shared_format_does_not_reach_a_version_that_replaces_the_column(own):
    """v2 outputs a DATE of the same name: the shared entry's format is not its."""

    from exmergo_dex_core.transform import declarations as d

    files = {
        "models/m.yml": _VERSIONED.format(own=own),
        "models/m_v1.sql": "select cast('x' as varchar) as day",
        "models/m_v2.sql": "select cast('2026-01-01' as date) as day",
    }
    column = {"day": {"date_format": "YYYY-MM-DD"}}
    [shared] = parse_declarations([{"model": "m", "columns": column}])
    assert d._check_date_formats(shared, files, "models/m_v2.sql", None) == []

    inherited = {**files, "models/m.yml": files["models/m.yml"].split("        col")[0]}
    with pytest.raises(DeclarationError, match=r"m\.v2\.day.*DATE"):
        d._check_date_formats(shared, inherited, "models/m_v2.sql", None)
    [own_version] = parse_declarations([{"model": "m.v2", "columns": column}])
    with pytest.raises(DeclarationError, match=r"m\.v2\.day.*DATE"):
        d._check_date_formats(own_version, files, "models/m_v2.sql", None)


@pytest.mark.parametrize(
    ("source_type", "status"), [("date", "error"), ("varchar", "ok")]
)
def test_a_passed_through_columns_type_is_read_from_the_cache(
    dbt_project_dir: Path, tmp_path: Path, capsys, source_type, status
):
    from .test_unit_range import _repo

    repo = _repo(tmp_path, "true")
    con = duckdb.connect(str(tmp_path / "dev.duckdb"))
    con.execute(f"create table raw_days (day {source_type})")
    con.execute("insert into raw_days values ('2026-01-01')")
    con.close()
    main(["--repo-root", str(repo), "explore", "map"])
    sources = {
        "path": "models/_raw.yml",
        "kind": "schema_yml",
        "content": "version: 2\nsources:\n  - name: raw\n    schema: main\n"
        "    tables:\n      - name: raw_days\n",
    }
    sql = "select day from {{ source('raw', 'raw_days') }}\n"
    out = _plan(repo, capsys, sql, {"date_format": "YYYY-MM-DD"}, [sources])
    assert out["status"] == status, out["errors"]
    assert not any("could not be confirmed" in w for w in out["warnings"])
