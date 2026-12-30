"""The partition window in an incremental model's branch (#1739).

The plan that declares ``partitions`` writes the window Dagster passes
(``min_date``, ``max_date``) into the model's one ``{% if is_incremental() %}``
branch, as a nested ``{% if %}`` whose ``{% else %}`` is the branch verbatim.
``transform compare`` compiles the model ephemeral and never sees the branch,
so the rewrite is held by construction: the plan checks that the fallback is
the original branch verbatim and that the full build is byte-unchanged, and
refuses a rewrite that fails either, Dex's or an agent's, naming the model.
Each acceptance is a pair: a case built to break the guarantee, which must
fail, and a case built to hold it, which must pass.
"""

from __future__ import annotations

import json
import re
import time
from pathlib import Path
from typing import Any

import jinja2
import pytest
import sqlglot

from exmergo_dex_core.dbt_tests import IncrementalUnitTest, window_kind
from exmergo_dex_core.semantic_declarations import DeclarationError
from exmergo_dex_core.transform import partition_window as pw
from exmergo_dex_core.transform.plans import EditKind, EditOp, PlanEdit
from exmergo_dex_core.transform.row_attribution import (
    naming_resolver,
    render_model_sql,
)
from exmergo_dex_core.transform.test_scaffold import (
    THIS_PLACEHOLDER,
    _incremental_variants,
)

#: The model every case starts from: incremental, keyed, replacing by key.
MODEL = (
    "{{ config(materialized='incremental', unique_key='event_id', "
    "incremental_strategy='delete+insert') }}\n"
    "select event_id, kind, loaded_at\n"
    "from {{ source('wh', 'events') }}\n"
    "{% if is_incremental() %}\n"
    "where loaded_at > (select max(loaded_at) from {{ this }})\n"
    "{% endif %}\n"
)
BRANCH = "\nwhere loaded_at > (select max(loaded_at) from {{ this }})\n"
DAILY = {"grain": "day", "start": "2024-01-01"}


def _rewrite(sql: str, column: str = "loaded_at") -> str:
    return pw.rewrite(sql, "fct_events", column)


def _arms(sql: str) -> tuple[str, str]:
    shape = pw.nested_shape(sql)
    assert shape is not None
    return (
        sql[shape.window[0] : shape.window[1]],
        sql[shape.fallback[0] : shape.fallback[1]],
    )


# --- the shape the plan writes ----------------------------------------------------


def test_the_window_goes_inside_the_branch_and_the_branch_stays_its_fallback():
    rewritten = _rewrite(MODEL)

    window, fallback = _arms(rewritten)
    assert fallback == BRANCH
    assert window == (
        "\nwhere (loaded_at >= '{{ var(\"min_date\") }}' "
        "and loaded_at < '{{ var(\"max_date\") }}')\n"
    )
    assert pw.GUARD in rewritten
    assert pw.check_rewrite(MODEL, rewritten) is None
    # One predicate, never an OR of a test of the vars with the watermark.
    assert " or " not in window.lower()


def test_the_full_build_is_byte_unchanged():
    rewritten = _rewrite(MODEL)

    before = _incremental_variants(MODEL)
    after = _incremental_variants(rewritten)
    assert before is not None and after is not None
    assert after.full == before.full
    assert after.incremental == before.incremental
    assert after.window is not None and "min_date" in after.window


def test_the_scaffold_reads_three_programs_from_the_nested_shape():
    variants = _incremental_variants(_rewrite(MODEL))

    assert variants is not None
    assert "where" not in variants.full
    bound = f"(select max(loaded_at) from {THIS_PLACEHOLDER})"  # noqa: S608
    assert bound in variants.incremental
    assert "min_date" not in variants.incremental
    assert THIS_PLACEHOLDER not in (variants.window or "")


@pytest.mark.parametrize(
    "sql",
    [
        # another guard is any other nesting, refused as before
        MODEL.replace(
            "{% if is_incremental() %}\n",
            "{% if is_incremental() %}{% if var('min_date') %}x{% endif %}\n",
        ),
        # the guard outside the branch
        "{% if var('min_date', none) is not none and var('max_date', none) is not "
        "none %}select 1 as x from {{ ref('a') }}{% endif %}",
    ],
)
def test_any_other_nesting_is_still_not_read(sql: str):
    assert _incremental_variants(sql) is None


def test_the_window_program_renders_and_parses_with_the_vars():
    variants = _incremental_variants(_rewrite(MODEL))
    assert variants is not None and variants.window is not None

    rendered = render_model_sql(
        variants.window,
        naming_resolver,
        {"min_date": "2024-01-02", "max_date": "2024-01-03"},
    )
    parsed = sqlglot.parse_one(rendered, read="duckdb")
    assert parsed.find(sqlglot.exp.GTE) is not None
    assert "'2024-01-02'" in rendered and "'2024-01-03'" in rendered


# --- the plan check, pure ---------------------------------------------------------


def test_a_fallback_that_drops_the_watermark_is_refused_and_the_dex_rewrite_holds():
    rewritten = _rewrite(MODEL)
    _window, fallback = _arms(rewritten)
    dropped = rewritten.replace("{% else %}" + fallback, "{% else %}\nwhere 1 = 1\n", 1)

    assert pw.check_rewrite(MODEL, rewritten) is None
    reason = pw.check_rewrite(MODEL, dropped)
    assert reason is not None and "fallback" in reason


def test_a_rewrite_that_changes_the_full_build_is_refused():
    rewritten = _rewrite(MODEL)
    changed = rewritten.replace("select event_id, kind,", "select event_id,", 1)

    reason = pw.check_rewrite(MODEL, changed)
    assert reason is not None and "full build" in reason


def test_a_single_or_predicate_is_not_the_shape():
    flat = MODEL.replace(
        "where loaded_at > (select max(loaded_at) from {{ this }})",
        "where ('{{ var(\"min_date\", \"\") }}' != '' and loaded_at >= "
        '\'{{ var("min_date", "") }}\') or loaded_at > (select max(loaded_at) '
        "from {{ this }})",
    )

    reason = pw.check_rewrite(MODEL, flat)
    assert reason is not None and "shape" in reason


def test_text_beside_the_inner_block_is_refused():
    rewritten = _rewrite(MODEL)
    padded = rewritten.replace(
        "{% if is_incremental() %}", "{% if is_incremental() %} and 1 = 1 ", 1
    )

    reason = pw.check_rewrite(MODEL, padded)
    assert reason is not None and "beside" in reason


# --- hostile inputs, each a pair --------------------------------------------------


def test_a_branch_with_else_keeps_its_else_in_the_full_build():
    sql = MODEL.replace(
        "{% endif %}\n", "{% else %}\nwhere loaded_at >= '2020-01-01'\n{% endif %}\n"
    )
    rewritten = _rewrite(sql)

    assert pw.check_rewrite(sql, rewritten) is None
    assert rewritten.endswith(
        "{% endif %}{% else %}\nwhere loaded_at >= '2020-01-01'\n{% endif %}\n"
    )
    broken = rewritten.replace("'2020-01-01'", "'2021-01-01'")
    assert "full build" in (pw.check_rewrite(sql, broken) or "")


def test_two_watermark_comparisons_are_refused_and_one_rewrites():
    two = MODEL.replace(
        "(select max(loaded_at) from {{ this }})",
        "(select max(loaded_at) from {{ this }}) and event_id > "
        "(select max(event_id) from {{ this }})",
    )
    same = MODEL.replace(
        "(select max(loaded_at) from {{ this }})",
        "(select max(loaded_at) from {{ this }}) or loaded_at > "
        "(select max(loaded_at) from {{ this }})",
    )

    for sql in (two, same):
        with pytest.raises(DeclarationError, match=r"single watermark|2 |under an OR"):
            _rewrite(sql)
    # The same comparison ANDed twice is one boundary to the tree, but two
    # places to put a window in the text: refused by the text's own count.
    anded = MODEL.replace(
        "(select max(loaded_at) from {{ this }})",
        "(select max(loaded_at) from {{ this }}) and loaded_at > "
        "(select max(loaded_at) from {{ this }})",
    )
    with pytest.raises(DeclarationError, match=r"`\{\{ this \}\}` 2 times"):
        _rewrite(anded)
    assert pw.check_rewrite(MODEL, _rewrite(MODEL)) is None


def test_a_watermark_with_greater_or_equal_keeps_its_operator_in_the_fallback():
    sql = MODEL.replace("loaded_at > (", "loaded_at >= (")
    _window, fallback = _arms(_rewrite(sql))

    assert fallback == BRANCH.replace("loaded_at > (", "loaded_at >= (")


def test_a_watermark_under_coalesce_in_its_bound_rewrites_and_on_its_column_refuses():
    bound = MODEL.replace(
        "(select max(loaded_at) from {{ this }})",
        "coalesce((select max(loaded_at) from {{ this }}), '1900-01-01')",
    )
    column = MODEL.replace(
        "where loaded_at >", "where coalesce(loaded_at, '1900-01-01') >"
    )

    window, _fallback = _arms(_rewrite(bound))
    assert "coalesce" not in window and "loaded_at >= '{{" in window
    with pytest.raises(DeclarationError, match="single watermark"):
        _rewrite(column)


def test_a_lookback_after_the_bound_is_part_of_the_comparison_replaced():
    sql = MODEL.replace(
        "(select max(loaded_at) from {{ this }})",
        "(select max(loaded_at) from {{ this }}) - interval '3 days'",
    )
    window, fallback = _arms(_rewrite(sql))

    assert "interval" not in window
    assert "interval '3 days'" in fallback


def test_other_predicates_stay_in_both_arms():
    sql = MODEL.replace("{{ this }})\n", "{{ this }}) and kind <> 'test'\n")
    window, fallback = _arms(_rewrite(sql))

    assert window.endswith("and kind <> 'test'\n")
    assert fallback.endswith("and kind <> 'test'\n")


def test_a_time_column_whose_name_needs_quoting_keeps_its_quotes():
    sql = MODEL.replace("loaded_at", '"Loaded At"')
    rewritten = _rewrite(sql, "Loaded At")
    variants = _incremental_variants(rewritten)
    assert variants is not None and variants.window is not None
    rendered = render_model_sql(
        variants.window,
        naming_resolver,
        {"min_date": "2024-01-02", "max_date": "2024-01-03"},
    )

    assert "(\"Loaded At\" >= '2024-01-02'" in rendered
    sqlglot.parse_one(rendered, read="duckdb")
    # The break case: the declared name written bare does not parse as one
    # column, which is why the window takes the comparison's own spelling.
    with pytest.raises(sqlglot.errors.ParseError):
        sqlglot.parse_one(rendered.replace('"Loaded At"', "Loaded At"), read="duckdb")


def test_a_watermark_on_another_column_than_the_partitions_is_refused():
    sql = MODEL.replace(
        "select event_id, kind, loaded_at", "select event_id, kind, loaded_at, seen_at"
    )

    with pytest.raises(DeclarationError, match="one column"):
        _rewrite(sql, "seen_at")
    assert pw.check_rewrite(sql, _rewrite(sql, "loaded_at")) is None


def test_this_outside_the_branch_is_refused_and_inside_it_rewrites():
    outside = MODEL.replace(
        "from {{ source('wh', 'events') }}\n",
        "from {{ source('wh', 'events') }}\n"
        "where event_id not in (select event_id from {{ this }})\n",
    )

    with pytest.raises(DeclarationError, match="outside its"):
        _rewrite(outside)
    assert pw.nested_shape(_rewrite(MODEL)) is not None


@pytest.mark.parametrize(
    ("sql", "reason"),
    [
        (MODEL.split("{% if")[0], "no `{% if is_incremental() %}` branch"),
        ("{% set x = 1 %}\n" + MODEL, "`{% set %}`"),
        (MODEL + "{% if is_incremental() %}and 1 = 1{% endif %}\n", "2 `{%"),
        (MODEL.replace("{% endif %}\n", ""), "never closed"),
    ],
)
def test_a_branch_that_is_not_one_flat_block_is_refused_naming_why(sql, reason):
    with pytest.raises(DeclarationError, match=re.escape(reason)):
        _rewrite(sql)


def test_crlf_does_not_fool_the_check_either_way():
    crlf = MODEL.replace("\n", "\r\n")
    rewritten = _rewrite(crlf)

    # Dex keeps the file's line endings, and its rewrite passes.
    assert "\r\n" in rewritten and "\n" not in rewritten.replace("\r\n", "")
    assert pw.check_rewrite(crlf, rewritten) is None
    # The same program with LF endings is not refused.
    assert pw.check_rewrite(crlf, rewritten.replace("\r\n", "\n")) is None
    assert pw.check_rewrite(MODEL, rewritten) is None
    # A changed fallback is refused whatever the line endings.
    tampered = rewritten.replace("loaded_at > (", "loaded_at >= (")
    assert "fallback" in (pw.check_rewrite(crlf, tampered) or "")
    # A lone CR is a line ending too, as the project reads a file...
    cr = MODEL.replace("\n", "\r")
    assert pw.check_rewrite(cr, _rewrite(cr).replace("\r", "\n")) is None
    # ...and one where the branch had a space is still a change.
    split = rewritten.replace("loaded_at > (", "loaded_at >\r(")
    assert "fallback" in (pw.check_rewrite(crlf, split) or "")


def test_a_model_reading_min_date_for_another_purpose_is_read_as_neither():
    other = MODEL.replace(
        "from {{ source('wh', 'events') }}\n",
        "from {{ source('wh', 'events') }}\n"
        'where loaded_at >= \'{{ var("min_date", "2000-01-01") }}\'\n',
    ).replace("{% if is_incremental() %}\nwhere", "{% if is_incremental() %}\nand")

    assert pw.reads_window_vars(other) == {"min_date"}
    rewritten = _rewrite(other)
    assert pw.reads_window_vars(rewritten) == {"min_date", "max_date"}
    assert pw.check_rewrite(other, rewritten) is None


@pytest.mark.parametrize(
    ("passed", "arm"),
    [
        ({}, "watermark"),
        ({"min_date": "2024-01-02"}, "watermark"),
        ({"max_date": "2024-01-03"}, "watermark"),
        ({"min_date": None, "max_date": None}, "watermark"),
        ({"min_date": "2024-01-02", "max_date": "2024-01-03"}, "window"),
    ],
)
def test_only_both_vars_take_the_window_arm(passed, arm):
    template = jinja2.Template(pw.GUARD + "window{% else %}watermark{% endif %}")

    def var(name, default=None):
        return passed.get(name, default)

    assert template.render(var=var) == arm


def test_the_window_vars_are_the_orchestration_contracts():
    ejected = (
        Path(pw.__file__).resolve().parents[1] / "dagster" / "ejected.py"
    ).read_text(encoding="utf-8")
    from exmergo_dex_core import dbt_tests

    stated = f'WINDOW_VARS = ("{pw.WINDOW_VARS[0]}", "{pw.WINDOW_VARS[1]}")'
    assert stated in ejected
    assert dbt_tests.WINDOW_VARS == pw.WINDOW_VARS


# --- replaying a window (D3), pure --------------------------------------------------


def _files(sql: str, yaml_config: str = "", project_config: str = "") -> dict:
    files = {
        "dbt_project.yml": 'name: ev\nversion: "1.0.0"\nprofile: ev\n'
        'model-paths: ["models"]\n' + project_config,
        "models/fct_events.sql": sql,
    }
    if yaml_config:
        files["models/schema.yml"] = (
            "version: 2\nmodels:\n  - name: fct_events\n    config:\n" + yaml_config
        )
    return files


def _refusal(files: dict, dialect: str | None = "duckdb") -> tuple:
    return pw.replay_refusal(files, "models/fct_events.sql", "fct_events", dialect)


def _config(strategy: str | None = None, key: Any = "event_id") -> str:
    parts = ["materialized='incremental'"]
    if key is not None:
        parts.append(f"unique_key={key!r}")
    if strategy is not None:
        parts.append(f"incremental_strategy={strategy!r}")
    return MODEL.replace(MODEL.split("\n")[0], "{{ config(" + ", ".join(parts) + ") }}")


def test_append_is_refused_naming_the_fields_and_delete_insert_with_a_key_holds():
    refused, _ = _refusal(_files(_config("append")))
    assert refused is not None
    assert "incremental_strategy" in refused and "`append`" in refused
    assert _refusal(_files(_config("delete+insert"))) == (None, None)


@pytest.mark.parametrize("strategy", ["merge", "delete+insert", "delete_insert"])
def test_a_key_replacing_strategy_with_no_unique_key_is_refused(strategy):
    refused, _ = _refusal(_files(_config(strategy, key=None)))
    assert refused is not None
    assert "unique_key" in refused and "incremental_strategy" in refused
    assert _refusal(_files(_config(strategy))) == (None, None)


def test_a_unique_key_list_is_a_key_and_an_empty_one_is_not():
    assert _refusal(_files(_config("merge", key=["event_id", "kind"]))) == (None, None)
    refused, _ = _refusal(_files(_config("merge", key=[])))
    assert refused is not None and "unique_key" in refused


def test_the_strategy_is_read_from_each_of_dbts_three_places():
    bare = _config(None, key=None)
    in_yaml = _files(bare, yaml_config="      incremental_strategy: append\n")
    in_project = _files(
        bare,
        project_config="models:\n  ev:\n    +incremental_strategy: append\n",
    )
    model_wins = _files(
        _config("delete+insert"),
        yaml_config="      incremental_strategy: append\n",
    )

    for files in (_files(_config("append")), in_yaml, in_project):
        refused, _ = _refusal(files)
        assert refused is not None and "`append`" in refused
    assert _refusal(model_wins) == (None, None)


def test_a_strategy_set_by_jinja_is_a_note_not_a_refusal():
    conditional = (
        "{% if target.name == 'prod' %}{{ config(incremental_strategy='merge') }}"
        "{% else %}{{ config(incremental_strategy='append') }}{% endif %}\n"
    )
    by_var = _config(None).replace(
        "unique_key='event_id'",
        "unique_key='event_id', incremental_strategy=var('strategy')",
    )
    in_yaml = _files(
        _config(None, key=None),
        yaml_config="      incremental_strategy: \"{{ 'append' if true }}\"\n",
    )

    for files in (_files(conditional + _config(None)), _files(by_var), in_yaml):
        refused, note = _refusal(files)
        assert refused is None
        assert note is not None and "jinja" in note
    refused, _ = _refusal(_files(_config("append")))
    assert refused is not None


@pytest.mark.parametrize(
    ("dialect", "keyed", "strategy"),
    [
        ("duckdb", False, "delete+insert"),
        ("duckdb", True, None),
        ("postgres", False, "append"),
        ("postgres", True, None),
        ("redshift", False, "append"),
        ("snowflake", False, "merge"),
        ("snowflake", True, None),
        ("bigquery", False, "merge"),
        ("databricks", True, None),
        ("trino", True, "append"),
        ("clickhouse", True, None),
        ("clickhouse", False, "append"),
    ],
)
def test_the_adapter_default_decides_where_no_strategy_is_set(dialect, keyed, strategy):
    files = _files(_config(None, key="event_id" if keyed else None))

    refusal, note = _refusal(files, dialect)
    assert note is None
    if strategy is None:
        assert refusal is None
    else:
        # The refusal names the default the adapter runs, not only that one
        # was refused: a keyless default that replaced by key would be wrong.
        assert refusal is not None and "adapter's default" in refusal
        assert f"incremental_strategy is `{strategy}`" in refusal


def test_an_unknown_adapter_default_is_a_note():
    refusal, note = _refusal(_files(_config(None)), None)
    assert refusal is None and note is not None


# --- which incremental run a unit test pins (D4) ------------------------------------


@pytest.mark.parametrize(
    ("overrides", "kind"),
    [
        ({"macros": {"is_incremental": True}}, "watermark"),
        ({"vars": {"min_date": "2024-01-02", "max_date": "2024-01-03"}}, "window"),
        ({"vars": {"min_date": "2024-01-02"}}, "partial"),
        ({"vars": {"max_date": "2024-01-03"}}, "partial"),
        ({"vars": {"min_date": None, "max_date": None}}, "watermark"),
        ({"vars": {"other": 1}}, "watermark"),
    ],
)
def test_a_unit_test_is_read_as_the_window_the_watermark_or_neither(overrides, kind):
    assert window_kind({"overrides": overrides}) == kind


def test_an_incremental_unit_test_carries_its_kind():
    from exmergo_dex_core.dbt_tests import incremental_unit_tests

    node = {"unique_id": "model.ev.fct_events", "name": "fct_events"}
    manifest = {
        "unit_tests": {
            f"unit_test.ev.fct_events.{name}": {
                "name": name,
                "model": "fct_events",
                "depends_on": {"nodes": ["model.ev.fct_events"]},
                "overrides": overrides,
            }
            for name, overrides in {
                "full": {"macros": {"is_incremental": False}},
                "watermark": {"macros": {"is_incremental": True}},
                "window": {
                    "macros": {"is_incremental": True},
                    "vars": {"min_date": "2024-01-02", "max_date": "2024-01-03"},
                },
                "half": {
                    "macros": {"is_incremental": True},
                    "vars": {"min_date": "2024-01-02"},
                },
            }.items()
        }
    }

    found = incremental_unit_tests(manifest, node)
    assert {t.name: t.kind for t in found} == {
        "half": "partial",
        "watermark": "watermark",
        "window": "window",
    }
    assert IncrementalUnitTest("u", "n", "s").kind == "watermark"


def _evidence(statuses: dict[str, str]) -> Any:
    from types import SimpleNamespace

    return SimpleNamespace(
        coverage=None,
        nodes=[SimpleNamespace(unique_id=uid, status=s) for uid, s in statuses.items()],
    )


def _replay(facts: dict, statuses: dict[str, str]) -> Any:
    from exmergo_dex_core.transform.completion import _replay_obligations

    (obligation,) = _replay_obligations({"fct_events": facts}, _evidence(statuses))
    return obligation


_PARTITIONED = {
    "tests": ["w", "m", "h"],
    "partitioned": True,
    "kinds": {"w": "window", "m": "watermark", "h": "partial"},
}


@pytest.mark.parametrize(
    ("statuses", "status", "reason"),
    [
        ({}, "unchecked", "no_window_test"),
        ({"m": "pass"}, "unchecked", "no_window_test"),
        ({"m": "pass", "h": "pass"}, "unchecked", "no_window_test"),
        ({"w": "pass"}, "unchecked", "no_watermark_test"),
        ({"w": "pass", "h": "pass"}, "unchecked", "no_watermark_test"),
        ({"w": "pass", "m": "pass"}, "satisfied", None),
        ({"w": "pass", "m": "fail"}, "contradicted", None),
        ({"w": "pass", "m": "pass", "h": "fail"}, "contradicted", None),
    ],
)
def test_a_partitioned_model_needs_a_passing_test_of_each_run(statuses, status, reason):
    obligation = _replay(_PARTITIONED, statuses)

    assert (obligation.status, obligation.reason_code) == (status, reason)


def test_an_unpartitioned_model_reads_as_before():
    facts = {"tests": ["m"], "kinds": {"m": "watermark"}}

    assert _replay(facts, {"m": "pass"}).status == "satisfied"
    assert _replay(facts, {}).reason_code == "no_incremental_test"
    refreshed = {**facts, "full_refreshed": True}
    assert _replay(refreshed, {}).reason_code == "full_refresh_only"
    assert _replay({**_PARTITIONED, "full_refreshed": True}, {}).reason_code == (
        "full_refresh_only"
    )


# --- at plan, on a dbt project ------------------------------------------------------


@pytest.fixture
def events_repo(tmp_path: Path) -> Path:
    """A repository whose one model is an incremental over a raw table, with
    its dev target the warehouse file itself."""

    duckdb = pytest.importorskip("duckdb")
    pytest.importorskip("dbt.cli.main")
    conn = duckdb.connect(str(tmp_path / "wh.duckdb"))
    conn.execute(
        "create table events (event_id integer, kind varchar, loaded_at timestamp)"
    )
    conn.close()
    project = tmp_path / "proj"
    (project / "models").mkdir(parents=True)
    (project / "dbt_project.yml").write_text(
        'name: ev\nversion: "1.0.0"\nprofile: ev\nmodel-paths: ["models"]\n',
        encoding="utf-8",
    )
    (project / "profiles.yml").write_text(
        "ev:\n  target: dev\n  outputs:\n    dev:\n      type: duckdb\n"
        f"      path: {tmp_path / 'wh.duckdb'}\n",
        encoding="utf-8",
    )
    (project / "models" / "_sources.yml").write_text(
        "version: 2\nsources:\n  - name: wh\n    schema: main\n"
        "    tables:\n      - name: events\n",
        encoding="utf-8",
    )
    (project / "models" / "fct_events.sql").write_text(MODEL, encoding="utf-8")
    (tmp_path / ".dex").mkdir()
    (tmp_path / ".dex" / "config.yml").write_text(
        f"connector: duckdb\nduckdb:\n  path: {tmp_path / 'wh.duckdb'}\n",
        encoding="utf-8",
    )
    return tmp_path


def _declaration(**partitions: Any) -> dict[str, Any]:
    return {
        "model": "fct_events",
        "partitions": {**DAILY, **partitions},
        "columns": {"loaded_at": {"role": "time"}},
    }


def _plan(
    root: Path,
    *edits: PlanEdit,
    declarations: list | None = None,
    no_parse: bool = False,
) -> Any:
    from exmergo_dex_core.engine import DexEngine

    with DexEngine.from_repo(str(root)) as engine:
        return engine.plan(
            "partitions",
            edits=list(edits),
            declarations=declarations,
            no_parse=no_parse,
        )


def _sql_edit(content: str) -> PlanEdit:
    return PlanEdit(
        path="models/fct_events.sql", kind=EditKind.MODEL_SQL, new_content=content
    )


def _stored_sql(root: Path, plan_id: str) -> str | None:
    stored = json.loads((root / ".dex" / "plans" / f"{plan_id}.json").read_text())
    return next(
        (
            e["new_content"]
            for e in stored["edits"]
            if e["path"] == "models/fct_events.sql"
        ),
        None,
    )


def _write_model(root: Path, sql: str) -> None:
    (root / "proj" / "models" / "fct_events.sql").write_text(sql, encoding="utf-8")


def test_the_rewrite_dex_writes_plans(events_repo: Path):
    result = _plan(events_repo, declarations=[_declaration()])

    written = _stored_sql(events_repo, result.plan_id)
    assert written == _rewrite(MODEL)
    assert "models/fct_events.sql" in result.paths


def test_an_agents_rewrite_that_drops_the_fallback_is_refused_naming_the_model(
    events_repo: Path,
):
    rewritten = _rewrite(MODEL)
    _window, fallback = _arms(rewritten)
    dropped = rewritten.replace("{% else %}" + fallback, "{% else %}\n", 1)

    with pytest.raises(DeclarationError, match=r"'fct_events'.*fallback"):
        _plan(events_repo, _sql_edit(dropped), declarations=[_declaration()])
    assert _plan(
        events_repo, _sql_edit(rewritten), declarations=[_declaration()]
    ).plan_id


def test_an_agents_rewrite_that_changes_the_full_build_is_refused(events_repo: Path):
    changed = _rewrite(MODEL).replace("select event_id, kind,", "select event_id,", 1)

    with pytest.raises(DeclarationError, match=r"'fct_events'.*full build"):
        _plan(events_repo, _sql_edit(changed), declarations=[_declaration()])


def test_an_agents_rewrite_is_checked_where_the_yaml_already_holds_partitions(
    events_repo: Path,
):
    # Declared without the rewrite (#1738's state): a later plan that writes
    # the window by hand is held to the same check.
    (events_repo / "proj" / "models" / "schema.yml").write_text(
        "version: 2\nmodels:\n  - name: fct_events\n    config:\n      meta:\n"
        "        dex:\n          partitions: {grain: day, start: '2024-01-01'}\n"
        "    columns:\n      - name: loaded_at\n        config:\n"
        "          meta: {dex: {role: time}}\n",
        encoding="utf-8",
    )
    rewritten = _rewrite(MODEL)
    dropped = rewritten.replace("{% else %}" + _arms(rewritten)[1], "{% else %}\n")

    with pytest.raises(DeclarationError, match="fallback"):
        _plan(events_repo, _sql_edit(dropped))
    assert _plan(events_repo, _sql_edit(rewritten)).plan_id


def test_a_branch_that_cannot_be_rewritten_is_refused_and_one_reading_the_vars_plans(
    events_repo: Path,
):
    _write_model(events_repo, MODEL.split("{% if")[0])
    with pytest.raises(DeclarationError, match=re.escape("no `{% if is_incremental")):
        _plan(events_repo, declarations=[_declaration()])

    own = MODEL.split("{% if")[0] + (
        'where loaded_at >= \'{{ var("min_date", "1900-01-01") }}\'\n'
        '  and loaded_at < \'{{ var("max_date", "9999-01-01") }}\'\n'
    )
    _write_model(events_repo, own)
    result = _plan(events_repo, declarations=[_declaration()])
    assert result.plan_id and _stored_sql(events_repo, result.plan_id) is None


def test_a_rewrite_under_append_is_refused_naming_the_fields(events_repo: Path):
    _write_model(events_repo, _config("append"))
    with pytest.raises(DeclarationError, match=r"incremental_strategy.*append"):
        _plan(events_repo, declarations=[_declaration()])


def test_merge_with_no_unique_key_is_refused_and_delete_insert_with_one_plans(
    events_repo: Path,
):
    _write_model(events_repo, _config("merge", key=None))
    with pytest.raises(DeclarationError, match="unique_key"):
        _plan(events_repo, declarations=[_declaration()])
    _write_model(events_repo, _config("delete+insert", key=None))
    with pytest.raises(DeclarationError, match="unique_key"):
        _plan(events_repo, declarations=[_declaration()])

    _write_model(events_repo, _config("delete+insert"))
    assert _plan(events_repo, declarations=[_declaration()]).plan_id


def test_a_repeated_declaration_on_the_rewritten_model_writes_no_sql(
    events_repo: Path,
):
    _write_model(events_repo, _rewrite(MODEL))

    result = _plan(events_repo, declarations=[_declaration()])
    assert result.plan_id and _stored_sql(events_repo, result.plan_id) is None


def test_crlf_on_disk_plans_and_the_rewrite_is_one_program(events_repo: Path):
    path = events_repo / "proj" / "models" / "fct_events.sql"
    path.write_bytes(MODEL.replace("\n", "\r\n").encode("utf-8"))

    result = _plan(events_repo, declarations=[_declaration()])
    written = _stored_sql(events_repo, result.plan_id)
    assert written is not None
    assert pw.check_rewrite(MODEL.replace("\n", "\r\n"), written) is None


def test_a_versioned_model_has_each_versions_file_rewritten(events_repo: Path):
    models = events_repo / "proj" / "models"
    (models / "fct_events.sql").unlink()
    (models / "fct_events_v1.sql").write_text(MODEL, encoding="utf-8")
    (models / "fct_events_v2.sql").write_text(
        MODEL.replace("select event_id, kind, loaded_at", "select event_id, loaded_at"),
        encoding="utf-8",
    )
    (models / "schema.yml").write_text(
        "version: 2\nmodels:\n  - name: fct_events\n    latest_version: 2\n"
        "    versions:\n      - v: 1\n      - v: 2\n",
        encoding="utf-8",
    )

    result = _plan(events_repo, declarations=[_declaration()])
    stored = json.loads(
        (events_repo / ".dex" / "plans" / f"{result.plan_id}.json").read_text()
    )
    written = {
        e["path"]: e["new_content"]
        for e in stored["edits"]
        if e["path"].endswith(".sql")
    }
    assert set(written) == {
        "models/fct_events_v1.sql",
        "models/fct_events_v2.sql",
    }
    for content in written.values():
        assert pw.nested_shape(content) is not None

    # The break case: one version that cannot be rewritten refuses the whole
    # declaration, naming that version.
    (models / "fct_events_v2.sql").write_text(MODEL.split("{% if")[0], "utf-8")
    with pytest.raises(DeclarationError, match=re.escape("fct_events.v2")):
        _plan(events_repo, declarations=[_declaration()])


def test_the_window_is_not_written_for_partitions_the_yaml_only_retains(
    events_repo: Path,
):
    (events_repo / "proj" / "models" / "schema.yml").write_text(
        "version: 2\nmodels:\n  - name: fct_events\n    config:\n      meta:\n"
        "        dex:\n          partitions: {grain: day, start: '2024-01-01'}\n"
        "    columns:\n      - name: loaded_at\n        config:\n"
        "          meta: {dex: {role: time}}\n",
        encoding="utf-8",
    )
    declared = {"model": "fct_events", "description": "One row per event."}

    result = _plan(events_repo, declarations=[declared])
    assert _stored_sql(events_repo, result.plan_id) is None
    restated = _plan(events_repo, declarations=[{**declared, "partitions": DAILY}])
    assert _stored_sql(events_repo, restated.plan_id) == _rewrite(MODEL)


def test_the_window_rewrite_is_offered_no_comparison_and_another_rewrite_is(
    events_repo: Path,
):
    """``transform compare`` compiles the model ephemeral and never sees the
    branch, so the plan check, not a comparison, holds the window rewrite: no
    comparison is offered or owed for it. Any other rewrite keeps its offer."""

    window = _plan(events_repo, declarations=[_declaration()])
    assert window.refactor_comparison_offer is None
    assert any("held by the plan check" in note for note in window.notes)

    other = _plan(
        events_repo, _sql_edit(MODEL.replace("kind,", "upper(kind) as kind,"))
    )
    assert other.refactor_comparison_offer is not None
    assert other.refactor_comparison_offer["models"] == ["fct_events"]


# --- each setting, where its receiver reads it --------------------------------------


def test_partitions_column_picks_the_window_column_and_another_one_is_refused(
    events_repo: Path,
):
    two = MODEL.replace(
        "select event_id, kind, loaded_at",
        "select event_id, kind, loaded_at, loaded_at as seen_at",
    )
    _write_model(events_repo, two)
    columns = {"loaded_at": {"role": "time"}, "seen_at": {"role": "time"}}

    named = {**_declaration(column="loaded_at"), "columns": columns}
    written = _stored_sql(events_repo, _plan(events_repo, declarations=[named]).plan_id)
    assert written is not None and "(loaded_at >= '{{" in written
    other = {**_declaration(column="seen_at"), "columns": columns}
    with pytest.raises(DeclarationError, match="one column"):
        _plan(events_repo, declarations=[other])


def test_a_partitioned_model_reading_min_date_for_itself_is_rewritten_with_a_warning(
    events_repo: Path,
):
    other = MODEL.replace(
        "from {{ source('wh', 'events') }}\n",
        "from {{ source('wh', 'events') }}\n"
        'where loaded_at >= \'{{ var("min_date", "2000-01-01") }}\'\n',
    ).replace("{% if is_incremental() %}\nwhere", "{% if is_incremental() %}\nand")
    _write_model(events_repo, other)

    result = _plan(events_repo, declarations=[_declaration()])
    written = _stored_sql(events_repo, result.plan_id)
    assert written is not None and pw.nested_shape(written) is not None
    assert any("already reads var('min_date')" in w for w in result.warnings)


_WINDOW = {"min_date": "2024-01-01", "max_date": "2024-01-02"}


@pytest.mark.parametrize(
    ("project_vars", "warns"),
    [
        ({}, False),
        ({"dependency": _WINDOW}, False),
        ({"ev": _WINDOW}, True),
        (_WINDOW, True),
    ],
)
def test_plan_warns_only_about_the_root_projects_window_vars(
    events_repo: Path, project_vars, warns
):
    project = events_repo / "proj" / "dbt_project.yml"
    project.write_text(
        project.read_text(encoding="utf-8") + f"vars: {json.dumps(project_vars)}\n",
        encoding="utf-8",
    )
    result = _plan(events_repo, declarations=[_declaration()])
    assert any("dbt_project.yml sets" in w for w in result.warnings) is warns


def test_a_no_parse_plan_refuses_the_rewrite_and_plans_a_model_reading_the_vars(
    events_repo: Path,
):
    from exmergo_dex_core.transform.validate import EditValidationError

    with pytest.raises(EditValidationError, match="control flow"):
        _plan(events_repo, declarations=[_declaration()], no_parse=True)
    own = MODEL.split("{% if")[0] + (
        'where loaded_at >= \'{{ var("min_date", "1900-01-01") }}\'\n'
        '  and loaded_at < \'{{ var("max_date", "9999-01-01") }}\'\n'
    )
    _write_model(events_repo, own)
    assert _plan(events_repo, declarations=[_declaration()], no_parse=True).plan_id


def test_the_dialect_reaching_the_plan_is_the_configured_connectors(
    events_repo: Path,
):
    # DuckDB's default is delete+insert: with no strategy and no key the
    # window would be loaded twice, with a key it is replaced.
    bare = _config(None, key=None)
    _write_model(events_repo, bare)
    with pytest.raises(DeclarationError, match="duckdb adapter's default"):
        _plan(events_repo, declarations=[_declaration()])
    _write_model(events_repo, _config(None))
    assert _plan(events_repo, declarations=[_declaration()]).plan_id


@pytest.mark.parametrize(
    ("grain", "vars"),
    [
        ("day", {"min_date": "2024-01-02", "max_date": "2024-01-03"}),
        (
            "hour",
            {"min_date": "2024-01-02 03:00:00", "max_date": "2024-01-02 04:00:00"},
        ),
        (None, {"min_date": "2024-01-02", "max_date": "2024-01-03"}),
    ],
)
def test_the_window_test_passes_a_window_at_the_declared_grain(grain, vars):
    from types import SimpleNamespace

    from exmergo_dex_core.transform.test_scaffold import _edge_values, _window_vars

    meta = (
        f"        dex: {{partitions: {{grain: {grain}, start: '2024-01-01'}}}}\n"
        if grain
        else "        dex: {}\n"
    )
    view = SimpleNamespace(
        files={
            "models/schema.yml": SimpleNamespace(
                content="version: 2\nmodels:\n  - name: fct_events\n    config:\n"
                "      meta:\n" + meta
            )
        }
    )

    assert _window_vars(view, "fct_events") == vars
    before, on_min, before_max, on_max = _edge_values("TIMESTAMP", vars)
    assert str(on_min).startswith(vars["min_date"])
    assert str(on_max).startswith(vars["max_date"])
    assert before < on_min <= before_max < on_max


def _site_text(*parts: str) -> str:
    import importlib.util

    spec = importlib.util.find_spec("dbt")
    assert spec is not None and spec.submodule_search_locations
    base = Path(next(iter(spec.submodule_search_locations)))
    return (base.joinpath(*parts)).read_text(encoding="utf-8")


#: Each adapter's default, read from its own source at the version uv.lock pins:
#: (the file under the installed `dbt` package, the pattern it must hold).
_ADAPTER_SOURCES = {
    "duckdb": (
        ("include", "duckdb", "macros", "adapters.sql"),
        r"duckdb__get_incremental_default_sql.*?get_incremental_delete_insert_sql",
    ),
    "postgres": (
        (
            "include",
            "postgres",
            "macros",
            "materializations",
            "incremental_strategies.sql",
        ),
        r'postgres__get_incremental_default_sql.*?if arg_dict\["unique_key"\].*?'
        r"delete_insert_sql.*?else.*?append_sql",
    ),
    "snowflake": (
        ("include", "snowflake", "macros", "materializations", "incremental.sql"),
        r"snowflake__get_incremental_default_sql.*?get_incremental_merge_sql",
    ),
    "bigquery": (
        ("include", "bigquery", "macros", "materializations", "incremental.sql"),
        r"config\.get\(\"incremental_strategy\"\) or 'merge'",
    ),
    "databricks": (
        (
            "include",
            "databricks",
            "macros",
            "materializations",
            "incremental",
            "strategies.sql",
        ),
        r"config\.get\('incremental_strategy'\) or 'merge'",
    ),
    "trino": (
        ("include", "trino", "macros", "materializations", "incremental.sql"),
        None,  # no default of its own: dbt-core's default__ (append)
    ),
    "clickhouse": (
        ("adapters", "clickhouse", "impl.py"),
        r"if not unique_key:\s*return 'append'",
    ),
    "redshift": (
        ("adapters", "redshift", "__init__.py"),
        r'dependencies=\["postgres"\]',
    ),
}


@pytest.mark.parametrize("adapter", sorted(_ADAPTER_SOURCES))
def test_the_adapter_defaults_are_the_installed_adapters_own(adapter):
    """Each entry of the table, read from the adapter's own source at the
    version ``uv.lock`` pins: the receiver of an unset strategy is dbt's
    materialization, and this is what it does. An adapter not installed (a
    contributor's narrower extras) skips its own case only."""

    pytest.importorskip(f"dbt.adapters.{adapter}")
    parts, pattern = _ADAPTER_SOURCES[adapter]
    text = _site_text(*parts)
    if pattern is None:
        assert f"{adapter}__get_incremental_default_sql" not in text
        core = _site_text(
            "include",
            "global_project",
            "macros",
            "materializations",
            "models",
            "incremental",
            "strategies.sql",
        )
        assert re.search(
            r"default__get_incremental_default_sql.*?get_incremental_append_sql",
            core,
            re.DOTALL,
        )
    else:
        assert re.search(pattern, text, re.DOTALL)
    expected = {
        "duckdb": "delete+insert",
        "postgres": ("delete+insert", "append"),
        "redshift": ("delete+insert", "append"),
        "snowflake": "merge",
        "bigquery": "merge",
        "databricks": "merge",
        "trino": "append",
        "clickhouse": ("delete+insert", "append"),
    }
    assert pw.ADAPTER_DEFAULTS[adapter] == expected[adapter]


# --- the cold review's pairs ----------------------------------------------------------


@pytest.mark.parametrize(
    "predicate",
    [
        "not (loaded_at <= (select max(loaded_at) from {{ this }}))",
        "loaded_at > (select max(loaded_at) from {{ this }}) or kind = 'x'",
        "case when kind = 'x' then true "
        "else loaded_at > (select max(loaded_at) from {{ this }}) end",
        "loaded_at > (select max(loaded_at) from {{ this }}) is not false",
    ],
)
def test_a_watermark_under_or_not_case_or_is_is_refused_and_one_anded_rewrites(
    predicate,
):
    sql = MODEL.replace(
        "where loaded_at > (select max(loaded_at) from {{ this }})",
        f"where {predicate}",
    )

    with pytest.raises(DeclarationError, match="watermark"):
        _rewrite(sql)
    anded = MODEL.replace("{{ this }})\n", "{{ this }}) and (kind = 'x')\n")
    assert pw.check_rewrite(anded, _rewrite(anded)) is None


def test_a_closed_set_block_does_not_hide_a_conditional_config():
    conditional = (
        "{% set note %}a{% endset %}\n"
        "{% if target.name == 'prod' %}{{ config(materialized='incremental', "
        "incremental_strategy='append') }}{% endif %}\n"
    )
    refused, note = _refusal(_files(conditional + _config(None)))
    assert refused is None and note is not None and "jinja" in note

    plain = "{% set note %}a{% endset %}\n" + _config("append")
    refused, _ = _refusal(_files(plain))
    assert refused is not None


def test_insert_overwrite_that_replaces_the_whole_table_is_a_warning():
    snowflake, note = _refusal(_files(_config("insert_overwrite")), "snowflake")
    assert snowflake is None and note is not None and "whole table" in note
    _refused, note = _refusal(_files(_config("insert_overwrite")), "databricks")
    assert note is not None and "partition_by" in note
    partitioned = _config("insert_overwrite").replace(
        "materialized='incremental'",
        "materialized='incremental', partition_by='loaded_date'",
    )
    assert _refusal(_files(partitioned), "databricks") == (None, None)
    assert _refusal(_files(_config("insert_overwrite")), "bigquery") == (None, None)
    # The refusal's fix never suggests it.
    refused, _ = _refusal(_files(_config("append")))
    assert refused is not None and "insert_overwrite" not in refused


@pytest.mark.parametrize(
    ("files", "where"),
    [
        (_files(_config("append")), "models/fct_events.sql's config()"),
        (
            _files(
                _config(None, key=None),
                yaml_config="      incremental_strategy: append\n",
            ),
            "fct_events's YAML config",
        ),
        (
            _files(
                _config(None, key=None),
                project_config="models:\n  ev:\n    +incremental_strategy: append\n",
            ),
            "dbt_project.yml",
        ),
    ],
)
def test_the_refusal_names_where_the_strategy_is_set(files, where):
    refused, _ = _refusal(files)
    assert refused is not None and where in refused


def test_a_versions_own_yaml_config_sets_its_strategy():
    files = {
        "dbt_project.yml": 'name: ev\nversion: "1.0.0"\nprofile: ev\n'
        'model-paths: ["models"]\n',
        "models/fct_events_v1.sql": _config(None),
        "models/fct_events_v2.sql": _config(None),
        "models/schema.yml": "version: 2\nmodels:\n  - name: fct_events\n"
        "    latest_version: 2\n    versions:\n      - v: 1\n"
        "      - v: 2\n        config:\n          incremental_strategy: append\n",
    }

    v1 = pw.replay_refusal(files, "models/fct_events_v1.sql", "fct_events.v1", "duckdb")
    v2 = pw.replay_refusal(files, "models/fct_events_v2.sql", "fct_events.v2", "duckdb")
    assert v1 == (None, None)
    assert v2[0] is not None and "`append`" in v2[0]


def test_the_scaffold_reads_no_text_beside_the_window_block():
    rewritten = _rewrite(MODEL)
    lead = rewritten.replace(
        "{% if is_incremental() %}", "{% if is_incremental() %} and 1 = 1 ", 1
    )
    trail = rewritten.replace(
        "{% endif %}{% endif %}", "{% endif %} and 1 = 1 {% endif %}"
    )

    assert _incremental_variants(rewritten) is not None
    assert _incremental_variants(lead) is None
    assert _incremental_variants(trail) is None


def test_another_is_incremental_condition_is_refused_naming_it():
    sql = MODEL.replace(
        "{% if is_incremental() %}", "{% if is_incremental() and true %}"
    )

    with pytest.raises(DeclarationError, match="condition other than a plain"):
        _rewrite(sql)


def test_a_nested_edit_on_an_unpartitioned_model_keeps_its_comparison_offer(
    events_repo: Path,
):
    result = _plan(events_repo, _sql_edit(_rewrite(MODEL)))

    assert result.refactor_comparison_offer is not None
    assert not any("held by the plan check" in note for note in result.notes)


# --- an hour grain on a date column (#1739, ruled: refuse) ----------------------------


def _cast_model(to: str) -> str:
    return MODEL.replace(
        "select event_id, kind, loaded_at",
        f"select event_id, kind, cast(loaded_at as {to}) as loaded_at",
    )


def test_an_hour_grain_on_a_date_cast_is_refused_and_a_timestamp_plans(
    events_repo: Path,
):
    _write_model(events_repo, _cast_model("date"))
    with pytest.raises(DeclarationError, match=r"grain `hour` cut on 'loaded_at'"):
        _plan(events_repo, declarations=[_declaration(grain="hour")])
    # The same date column at a day grain plans: a day's window is a date.
    assert _plan(events_repo, declarations=[_declaration()]).plan_id

    _write_model(events_repo, _cast_model("timestamp"))
    result = _plan(events_repo, declarations=[_declaration(grain="hour")])
    assert result.plan_id
    assert not any("could not read" in w for w in result.warnings)


def test_an_hour_grain_on_a_yaml_date_is_refused_and_a_datetime_plans(
    events_repo: Path,
):
    schema = events_repo / "proj" / "models" / "schema.yml"

    def typed(data_type: str) -> None:
        schema.write_text(
            "version: 2\nmodels:\n  - name: fct_events\n    columns:\n"
            f"      - name: loaded_at\n        data_type: {data_type}\n",
            encoding="utf-8",
        )

    typed("date")
    with pytest.raises(DeclarationError, match="its YAML data_type"):
        _plan(events_repo, declarations=[_declaration(grain="hour")])
    typed("datetime")
    assert _plan(events_repo, declarations=[_declaration(grain="hour")]).plan_id


def test_an_hour_grain_on_an_unread_type_is_a_warning(events_repo: Path):
    hourly = _plan(events_repo, declarations=[_declaration(grain="hour")])
    assert any("whose type dex could not read" in w for w in hourly.warnings)
    daily = _plan(events_repo, declarations=[_declaration()])
    assert not any("whose type dex could not read" in w for w in daily.warnings)


def _cache(**relations: dict[str, str]) -> Any:
    from types import SimpleNamespace

    return SimpleNamespace(
        datasets=[
            SimpleNamespace(
                identifier=name,
                columns=[
                    SimpleNamespace(name=column, data_type=data_type)
                    for column, data_type in columns.items()
                ],
            )
            for name, columns in relations.items()
        ]
    )


def test_the_time_columns_type_is_read_from_the_cache_too():
    files = {"models/fct_events.sql": MODEL}
    path = "models/fct_events.sql"

    own = _cache(**{"main.fct_events": {"loaded_at": "DATE"}})
    assert pw.time_column_type(files, "fct_events", path, "loaded_at", own)[0] == (
        "DATE"
    )
    passed = _cache(**{"main.events": {"loaded_at": "TIMESTAMP"}})
    found, evidence = pw.time_column_type(
        files, "fct_events", path, "loaded_at", passed
    )
    assert found == "TIMESTAMP" and "events" in evidence
    assert pw.time_column_type(files, "fct_events", path, "loaded_at", None) == (
        None,
        "",
    )


def test_the_time_columns_type_is_read_by_a_sources_identifier():
    # source('wh', 'events') is stored as main.raw_events: the profile is
    # found through the YAML declaration, not the name the model writes
    # (#1908), and a profile of a plain events table does not stand in.
    files = {
        "models/fct_events.sql": MODEL,
        "models/_sources.yml": (
            "version: 2\nsources:\n  - name: wh\n    schema: main\n"
            "    tables:\n      - name: events\n        identifier: raw_events\n"
        ),
    }
    path = "models/fct_events.sql"

    dated = _cache(
        **{
            "main.raw_events": {"loaded_at": "DATE"},
            "main.events": {"loaded_at": "TIMESTAMP"},
        }
    )
    found, evidence = pw.time_column_type(files, "fct_events", path, "loaded_at", dated)
    assert found == "DATE" and "raw_events" in evidence

    stamped = _cache(**{"main.raw_events": {"loaded_at": "TIMESTAMP"}})
    found, evidence = pw.time_column_type(
        files, "fct_events", path, "loaded_at", stamped
    )
    assert found == "TIMESTAMP" and "raw_events" in evidence


def test_a_declared_identifier_never_profiled_does_not_fall_back_to_the_table_name():
    # Only an unrelated `main.events` is cached: the declared relation is
    # `main.raw_events`, so the type could not be read rather than read from
    # another table that shares the name the model writes (#2017).
    files = {
        "models/fct_events.sql": MODEL,
        "models/_sources.yml": (
            "version: 2\nsources:\n  - name: wh\n    schema: main\n"
            "    tables:\n      - name: events\n        identifier: raw_events\n"
        ),
    }
    cache = _cache(**{"main.events": {"loaded_at": "DATE"}})

    assert pw.time_column_type(
        files, "fct_events", "models/fct_events.sql", "loaded_at", cache
    ) == (None, "")


def test_a_cast_through_a_cte_is_the_type_the_model_outputs():
    # The raw column is a DATE, but the CTE casts it before the outer SELECT
    # passes it through bare: the cast, not the raw profile, is the type.
    files = {
        "models/fct_events.sql": (
            "with src as (select event_id, cast(loaded_at as timestamp) as "
            "loaded_at from {{ source('wh', 'events') }}) "
            "select event_id, loaded_at from src\n"
        )
    }
    cache = _cache(**{"main.events": {"loaded_at": "DATE"}})

    found, evidence = pw.time_column_type(
        files, "fct_events", "models/fct_events.sql", "loaded_at", cache
    )
    assert found == "TIMESTAMP" and "cast" in evidence

    # And a CTE casting the other way is refused on the cast, not the raw.
    files["models/fct_events.sql"] = (
        "with src as (select event_id, cast(loaded_at as date) as loaded_at "
        "from {{ source('wh', 'events') }}) select event_id, loaded_at from src\n"
    )
    stamped = _cache(**{"main.events": {"loaded_at": "TIMESTAMP"}})
    assert (
        pw.time_column_type(
            files, "fct_events", "models/fct_events.sql", "loaded_at", stamped
        )[0]
        == "DATE"
    )


def test_an_outer_cast_is_read_over_a_from_that_cannot_be_placed():
    # The cast names its type whatever the FROM holds, so a table function
    # beside the input does not hide it.
    files = {
        "models/fct_events.sql": (
            "select event_id, cast(loaded_at as timestamp) as loaded_at "
            "from {{ source('wh', 'events') }}, unnest([1, 2])\n"
        )
    }
    cache = _cache(**{"main.events": {"loaded_at": "DATE"}})

    found, evidence = pw.time_column_type(
        files, "fct_events", "models/fct_events.sql", "loaded_at", cache
    )
    assert found == "TIMESTAMP" and "cast" in evidence


def test_an_aliased_model_reads_its_alias_profile():
    files = {
        "models/fct_events.sql": MODEL.replace(
            "{{ config(materialized='incremental', unique_key='event_id', "
            "incremental_strategy='delete+insert') }}",
            "{{ config(materialized='incremental', unique_key='event_id', "
            "incremental_strategy='delete+insert', alias='fct_events_alias') }}",
        )
    }
    cache = _cache(
        **{
            "main.fct_events_alias": {"loaded_at": "DATE"},
            "main.fct_events": {"loaded_at": "TIMESTAMP"},
        }
    )

    found, evidence = pw.time_column_type(
        files, "fct_events", "models/fct_events.sql", "loaded_at", cache
    )
    assert found == "DATE" and "the model" in evidence


def test_a_ref_to_an_aliased_model_reads_the_alias_profile():
    files = {
        "models/fct_events.sql": (
            "select event_id, loaded_at from {{ ref('stg_events') }}\n"
        ),
        "models/stg_events.sql": (
            "{{ config(alias='stg_events_alias') }}\n"
            "select event_id, loaded_at from {{ source('wh', 'events') }}\n"
        ),
    }
    cache = _cache(
        **{
            "main.stg_events_alias": {"loaded_at": "DATE"},
            "main.stg_events": {"loaded_at": "TIMESTAMP"},
        }
    )

    found, evidence = pw.time_column_type(
        files, "fct_events", "models/fct_events.sql", "loaded_at", cache
    )
    assert found == "DATE" and "stg_events_alias" in evidence


def test_two_sources_with_the_same_table_name_read_no_type():
    sources_yml = (
        "version: 2\nsources:\n"
        "  - name: a\n    schema: a\n    tables:\n      - name: events\n"
        "  - name: b\n    schema: b\n    tables:\n      - name: events\n"
    )
    cache = _cache(
        **{
            "a.events": {"ts": "DATE"},
            "b.events": {"ts": "TIMESTAMP"},
        }
    )
    for sql in (
        "select b.* from {{ source('a', 'events') }} a\n"
        "join {{ source('b', 'events') }} b on a.id = b.id\n",
        "select b.ts from {{ source('a', 'events') }} a\n"
        "join {{ source('b', 'events') }} b on a.id = b.id\n",
    ):
        files = {
            "models/fct_events.sql": sql,
            "models/_sources.yml": sources_yml,
        }
        assert pw.time_column_type(
            files, "fct_events", "models/fct_events.sql", "ts", cache
        ) == (None, "")


def test_an_alias_outside_model_paths_is_ignored():
    files = {
        "dbt_project.yml": "name: demo\nmodel-paths: [models]\n",
        "models/fct_events.sql": (
            "select event_id, loaded_at from {{ ref('stg_events') }}\n"
        ),
        "models/stg_events.sql": (
            "select event_id, loaded_at from {{ source('wh', 'events') }}\n"
        ),
        "analyses/fct_events.sql": "{{ config(alias='old_fct') }}\nselect 1\n",
        "analyses/stg_events.sql": "{{ config(alias='old_stg') }}\nselect 1\n",
    }
    cache = _cache(
        **{
            "main.old_fct": {"loaded_at": "DATE"},
            "main.old_stg": {"loaded_at": "DATE"},
            "main.stg_events": {"loaded_at": "TIMESTAMP"},
        }
    )

    found, evidence = pw.time_column_type(
        files, "fct_events", "models/fct_events.sql", "loaded_at", cache
    )
    assert found == "TIMESTAMP" and "stg_events" in evidence

    # Custom model-paths in dbt_project.yml are honoured.
    custom = {
        "dbt_project.yml": "name: demo\nmodel-paths: [custom_models]\n",
        "custom_models/fct_events.sql": (
            "{{ config(alias='fct_custom') }}\n"
            "select event_id, loaded_at from {{ source('wh', 'events') }}\n"
        ),
    }
    custom_cache = _cache(**{"main.fct_custom": {"loaded_at": "DATE"}})
    assert (
        pw.time_column_type(
            custom,
            "fct_events",
            "custom_models/fct_events.sql",
            "loaded_at",
            custom_cache,
        )[0]
        == "DATE"
    )


@pytest.mark.parametrize(
    ("sql", "column", "expected"),
    [
        (
            "select * from {{ source('wh', 'events') }}\n",
            "loaded_at",
            "DATE",
        ),
        (
            "with r(id, ts) as (\n"
            "  select event_id, loaded_at from {{ source('wh', 'events') }}\n"
            ")\n"
            "select id, ts from r\n",
            "ts",
            "DATE",
        ),
        (
            "with r as (\n"
            "  select event_id, loaded_at + interval '1 hour' as loaded_at\n"
            "  from {{ source('wh', 'events') }}\n"
            ")\n"
            "select event_id, loaded_at from r\n",
            "loaded_at",
            None,
        ),
        (
            "select event_id, loaded_at\n"
            "from {{ source('wh', 'events') }} a\n"
            "join {{ source('wh', 'users') }} b on a.event_id = b.event_id\n",
            "loaded_at",
            None,
        ),
    ],
    ids=[
        "select_star",
        "cte_column_list",
        "computed_in_cte",
        "unqualified_over_join",
    ],
)
def test_time_column_type_tracing_paths(sql: str, column: str, expected: str | None):
    files = {"models/fct_events.sql": sql}
    cache = _cache(
        **{
            "main.events": {"loaded_at": "DATE"},
            "main.users": {"loaded_at": "TIMESTAMP"},
        }
    )

    found, _ = pw.time_column_type(
        files, "fct_events", "models/fct_events.sql", column, cache
    )
    assert found == expected


def test_an_hour_grain_over_a_source_identifier_refuses_a_date_and_plans_a_timestamp(
    tmp_path: Path,
):
    duckdb = pytest.importorskip("duckdb")
    pytest.importorskip("dbt.cli.main")
    from exmergo_dex_core.cli import main

    def repo(root: Path, data_type: str) -> Path:
        root.mkdir(parents=True)
        conn = duckdb.connect(str(root / "wh.duckdb"))
        conn.execute(
            "create table raw_events "
            f"(event_id integer, kind varchar, loaded_at {data_type})"
        )
        conn.execute("insert into raw_events values (1, 'a', '2024-01-01')")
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
            "    tables:\n      - name: events\n        identifier: raw_events\n",
            encoding="utf-8",
        )
        (project / "models" / "fct_events.sql").write_text(MODEL, encoding="utf-8")
        (root / ".dex").mkdir()
        (root / ".dex" / "config.yml").write_text(
            f"connector: duckdb\nduckdb:\n  path: {root / 'wh.duckdb'}\n",
            encoding="utf-8",
        )
        import contextlib
        import io

        with contextlib.redirect_stdout(io.StringIO()):
            assert main(["--repo-root", str(root), "explore", "map"]) == 0
        return root

    dated = repo(tmp_path / "dated", "date")
    with pytest.raises(DeclarationError, match=r"grain `hour` cut on 'loaded_at'"):
        _plan(dated, declarations=[_declaration(grain="hour")])

    stamped = repo(tmp_path / "stamped", "timestamp")
    result = _plan(stamped, declarations=[_declaration(grain="hour")])
    assert result.plan_id
    assert not any("could not read" in w for w in result.warnings)


# --- the pull request review's pairs --------------------------------------------------


def test_a_project_var_is_inherited_by_a_test_that_does_not_override_it():
    both = {"min_date", "max_date"}
    silent = {"overrides": {"macros": {"is_incremental": True}}}
    stated = {"overrides": {"vars": {"min_date": None, "max_date": None}}}

    # dbt keeps a project var a unit test does not override: with both set by
    # the project, a test that says nothing runs the window arm.
    assert window_kind(silent, both) == "window"
    assert window_kind(stated, both) == "watermark"
    assert window_kind(silent) == "watermark"
    assert window_kind(silent, {"min_date"}) == "partial"


@pytest.mark.parametrize(
    ("project_vars", "kind"),
    [
        ({}, "watermark"),
        (_WINDOW, "window"),
        ({"ev": _WINDOW}, "window"),
        ({"dependency": _WINDOW}, "watermark"),
        ({"dependency": {"min_date": "2024-01-01"}}, "watermark"),
        ({"ev": {"settings": _WINDOW}}, "watermark"),
        ({"min_date": "2024-01-01", "ev": {"max_date": "2024-01-02"}}, "window"),
        ({**_WINDOW, "ev": {"max_date": None}}, "partial"),
    ],
)
def test_replay_inputs_read_the_projects_vars(tmp_path: Path, project_vars, kind):
    from types import SimpleNamespace

    from exmergo_dex_core.transform.commands import _incremental_replay_inputs

    node = {
        "unique_id": "model.ev.fct_events",
        "name": "fct_events",
        "resource_type": "model",
        "original_file_path": "models/fct_events.sql",
        "config": {
            "materialized": "incremental",
            "meta": {"dex": {"partitions": DAILY}},
        },
    }
    unit = {
        "name": "silent",
        "model": "fct_events",
        "depends_on": {"nodes": ["model.ev.fct_events"]},
        "overrides": {"macros": {"is_incremental": True}},
    }
    manifest = {
        "nodes": {node["unique_id"]: node},
        "unit_tests": {"unit_test.ev.silent": unit},
    }
    inputs = {
        "edits": [_sql_edit(MODEL)],
        "manifest": manifest,
        "project": tmp_path,
    }
    result = SimpleNamespace(summary={})

    (tmp_path / "dbt_project.yml").write_text(
        f"name: ev\nvars: {json.dumps(project_vars)}\n", encoding="utf-8"
    )
    inherited = _incremental_replay_inputs(result, inputs)
    assert inherited["fct_events"]["kinds"] == {"unit_test.ev.silent": kind}


def test_a_watermark_on_another_clock_is_refused_and_a_passthrough_rewrites():
    two_clocks = MODEL.replace(
        "select event_id, kind, loaded_at",
        "select event_id, kind, loaded_at, ingested_at",
    ).replace(
        "where loaded_at > (select max(loaded_at)",
        "where ingested_at > (select max(loaded_at)",
    )
    renamed = MODEL.replace(
        "select event_id, kind, loaded_at", "select event_id, kind, raw_ts as loaded_at"
    ).replace("where loaded_at > (select", "where raw_ts > (select")
    cast = MODEL.replace(
        "select event_id, kind, loaded_at",
        "select event_id, kind, cast(loaded_at as timestamp) as loaded_at",
    )

    with pytest.raises(DeclarationError, match="another clock"):
        _rewrite(two_clocks)
    for sql in (renamed, cast):
        assert pw.check_rewrite(sql, _rewrite(sql)) is None


@pytest.mark.parametrize(
    "trimmed",
    ["{%- else %}", "{% else -%}", "{%- endif %}{% endif %}", "GUARD-"],
)
def test_whitespace_control_on_the_windows_own_tags_is_refused(trimmed):
    rewritten = _rewrite(MODEL)
    if trimmed == "GUARD-":
        changed = rewritten.replace(pw.GUARD, pw.GUARD[:-2] + "-%}")
    elif trimmed.startswith("{%- endif"):
        changed = rewritten.replace("{% endif %}{% endif %}", trimmed)
    else:
        changed = rewritten.replace("{% else %}", trimmed, 1)
    assert changed != rewritten

    reason = pw.check_rewrite(MODEL, changed)
    assert reason is not None and "whitespace control" in reason
    assert pw.check_rewrite(MODEL, rewritten) is None


def test_a_trim_that_lets_a_line_comment_swallow_the_next_predicate_is_refused():
    sql = MODEL.replace(
        "{% if is_incremental() %}\nwhere", "where true\n{% if is_incremental() %}\nand"
    ).replace("\n{% endif %}", " -- watermark\n{% endif %} and kind = 'x'")
    trimmed = sql.replace("{% endif %}", "{%- endif %}")

    with pytest.raises(DeclarationError, match=r"'fct_events'.*trim"):
        _rewrite(trimmed)

    rewritten = _rewrite(sql)
    assert pw.check_rewrite(sql, rewritten) is None
    assert _arms(rewritten)[1].endswith(" -- watermark\n")


def test_only_trims_that_reach_the_original_branch_are_refused():
    sql = MODEL.replace("{% endif %}", "{% else %}\nwhere true\n{%- endif %}")
    with pytest.raises(DeclarationError, match="trim"):
        _rewrite(sql.replace("{% else %}", "{%- else %}"))
    with pytest.raises(DeclarationError, match="trim"):
        _rewrite(sql.replace("is_incremental() %}", "is_incremental() -%}"))

    outward = sql.replace("{% if", "{%- if").replace("{% else %}", "{% else -%}")
    assert pw.check_rewrite(outward, _rewrite(outward)) is None
    compact = MODEL.replace("\n{% endif %}", "{%- endif %}")
    assert pw.check_rewrite(compact, _rewrite(compact)) is None
    compact_open = MODEL.replace("is_incremental() %}\n", "is_incremental() -%}")
    assert pw.check_rewrite(compact_open, _rewrite(compact_open)) is None


def test_an_explicit_default_strategy_reads_the_adapters_default():
    default = _config(None, key=None).replace(
        "materialized='incremental'",
        "materialized='incremental', incremental_strategy='default'",
    )
    refused, _ = _refusal(_files(default), "postgres")
    assert refused is not None and "incremental_strategy is `append`" in refused
    keyed = _config(None).replace(
        "materialized='incremental'",
        "materialized='incremental', incremental_strategy='default'",
    )
    assert _refusal(_files(keyed), "postgres") == (None, None)


def test_a_versions_own_column_replaces_the_shared_type():
    shared = (
        "version: 2\nmodels:\n  - name: fct_events\n    latest_version: 2\n"
        "    columns:\n      - name: loaded_at\n        data_type: date\n"
        "    versions:\n      - v: 1\n      - v: 2\n"
        "        columns:\n          - include: all\n            exclude: [loaded_at]\n"
        "          - name: loaded_at\n"
    )
    files = {
        "models/schema.yml": shared,
        "models/fct_events_v1.sql": MODEL,
        "models/fct_events_v2.sql": _cast_model("timestamp"),
    }

    v1, _ = pw.time_column_type(
        files, "fct_events.v1", "models/fct_events_v1.sql", "loaded_at"
    )
    v2, evidence = pw.time_column_type(
        files, "fct_events.v2", "models/fct_events_v2.sql", "loaded_at"
    )
    assert v1 == "date"
    assert v2 is not None and v2.upper() == "TIMESTAMP" and "cast" in evidence


def test_a_retained_hour_grain_reads_the_cache_and_refuses_a_date(tmp_path: Path):
    duckdb = pytest.importorskip("duckdb")
    pytest.importorskip("dbt.cli.main")
    from exmergo_dex_core.cli import main

    root = tmp_path
    conn = duckdb.connect(str(root / "wh.duckdb"))
    conn.execute("create table events (event_id integer, kind varchar, loaded_at date)")
    conn.execute("insert into events values (1, 'a', '2024-01-01')")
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
    (project / "models" / "schema.yml").write_text(
        "version: 2\nmodels:\n  - name: fct_events\n    config:\n      meta:\n"
        "        dex: {partitions: {grain: hour, start: '2024-01-01'}}\n"
        "    columns:\n      - name: loaded_at\n        config:\n"
        "          meta: {dex: {role: time}}\n",
        encoding="utf-8",
    )
    (root / ".dex").mkdir()
    (root / ".dex" / "config.yml").write_text(
        f"connector: duckdb\nduckdb:\n  path: {root / 'wh.duckdb'}\n",
        encoding="utf-8",
    )
    import contextlib
    import io

    def run(*argv: str) -> int:
        with contextlib.redirect_stdout(io.StringIO()):
            return main(["--repo-root", str(root), *argv])

    assert run("explore", "map") == 0
    # A declaration that only describes the model keeps the YAML's hour grain,
    # which the cache types as a date passed through from events.
    with pytest.raises(DeclarationError, match="grain `hour`"):
        _plan(
            root,
            declarations=[{"model": "fct_events", "description": "One row per event."}],
        )
    (project / "models" / "schema.yml").write_text(
        (project / "models" / "schema.yml")
        .read_text(encoding="utf-8")
        .replace("grain: hour", "grain: day"),
        encoding="utf-8",
    )
    assert _plan(
        root,
        declarations=[{"model": "fct_events", "description": "One row per event."}],
    ).plan_id


def test_an_incremental_test_gets_a_typed_this_or_a_named_refusal():
    from exmergo_dex_core.transform.test_scaffold import (
        TestScaffoldError,
        _output_types,
    )

    passed = {"id": ("events", "event_id"), "n": None}
    types = {"events": {"event_id": "INTEGER"}}
    assert _output_types("fct_events", passed, types, None) == {"id": "INTEGER"}

    computed = {"id": None, "event_time": None}
    cached = _cache(**{"main.fct_events": {"id": "INTEGER", "event_time": "TIMESTAMP"}})
    assert _output_types("fct_events", computed, types, cached) == {
        "id": "INTEGER",
        "event_time": "TIMESTAMP",
    }
    with pytest.raises(TestScaffoldError, match="explore profile"):
        _output_types("fct_events", computed, types, None)


def test_a_window_rewrite_whose_project_cannot_be_read_keeps_its_offer(
    tmp_path: Path,
):
    """The offer reads the project only for an edit that could be a window
    rewrite, and a project it cannot read holds no model: the stored plan is
    returned with its offer, never an error (here, no ``dbt_project.yml``)."""

    (tmp_path / "models").mkdir()
    (tmp_path / "models" / "fct_events.sql").write_text(MODEL, encoding="utf-8")

    assert pw.held_by_construction(tmp_path, [_sql_edit(_rewrite(MODEL))]) == set()
    assert pw.held_by_construction(tmp_path, [_sql_edit(MODEL + "\n")]) == set()


# --- the review's second pass -----------------------------------------------------


def test_a_computed_time_column_is_refused_and_a_star_passes_through():
    shifted = MODEL.replace(
        "select event_id, kind, loaded_at",
        "select event_id, kind, loaded_at + interval '1 day' as loaded_at",
    )
    star = MODEL.replace("select event_id, kind, loaded_at", "select *")

    with pytest.raises(DeclarationError, match="which it computes"):
        _rewrite(shifted)
    assert pw.check_rewrite(star, _rewrite(star)) is None


def test_the_project_vars_warning_says_how_replay_counts_the_test(
    events_repo: Path,
):
    project = events_repo / "proj" / "dbt_project.yml"
    project.write_text(
        project.read_text(encoding="utf-8")
        + "vars:\n  min_date: '2024-01-01'\n  max_date: '2024-01-02'\n",
        encoding="utf-8",
    )

    result = _plan(events_repo, declarations=[_declaration()])
    (warning,) = [w for w in result.warnings if "dbt_project.yml sets" in w]
    assert "counts as a window test" in warning
    assert "as the watermark test" not in warning


def test_a_model_file_that_cannot_be_read_holds_nothing(tmp_path: Path):
    (tmp_path / "models").mkdir()
    (tmp_path / "models" / "fct_events.sql").write_bytes(b"select \xff\xfe from x\n")

    assert pw.held_by_construction(tmp_path, [_sql_edit(_rewrite(MODEL))]) == set()


# --- the review's third pass ------------------------------------------------------


@pytest.mark.parametrize(
    "star",
    [
        "select * replace (loaded_at + interval '1 day' as loaded_at)",
        "select * rename (loaded_at as seen_at, seen_at as loaded_at)",
    ],
)
def test_a_star_that_changes_the_time_column_is_refused(star):
    sql = MODEL.replace("select event_id, kind, loaded_at", star)

    with pytest.raises(DeclarationError, match="which it computes"):
        _rewrite(sql)


@pytest.mark.parametrize(
    "star",
    ["select *", "select * exclude (kind)", "select * replace (upper(kind) as kind)"],
)
def test_a_star_that_keeps_the_time_column_rewrites(star):
    sql = MODEL.replace("select event_id, kind, loaded_at", star)

    assert pw.check_rewrite(sql, _rewrite(sql)) is None


_JOINED = (
    "{{ config(materialized='incremental', unique_key='event_id', "
    "incremental_strategy='delete+insert') }}\n"
    "select a.event_id, b.loaded_at\n"
    "from {{ ref('events_a') }} as a\n"
    "join {{ ref('events_b') }} as b on a.event_id = b.event_id\n"
    "{% if is_incremental() %}\n"
    "where b.loaded_at > (select max(loaded_at) from {{ this }})\n"
    "{% endif %}\n"
)


def test_a_watermark_on_another_relations_clock_is_refused_and_the_same_rewrites():
    other = _JOINED.replace("where b.loaded_at", "where a.loaded_at")

    with pytest.raises(
        DeclarationError, match=r"dex cannot tell which relation|another relation"
    ):
        _rewrite(other)
    assert pw.check_rewrite(_JOINED, _rewrite(_JOINED)) is None


def test_a_watermark_in_a_cte_traced_to_the_output_rewrites():
    cte = (
        "{{ config(materialized='incremental', unique_key='event_id', "
        "incremental_strategy='delete+insert') }}\n"
        "with fresh as (\n"
        "  select event_id, loaded_at from {{ source('wh', 'events') }}\n"
        "  {% if is_incremental() %}\n"
        "  where loaded_at > (select max(loaded_at) from {{ this }})\n"
        "  {% endif %}\n"
        ")\n"
        "select event_id, loaded_at from fresh\n"
    )

    assert pw.check_rewrite(cte, _rewrite(cte)) is None


def test_a_star_join_whose_qualifiers_differ_is_refused():
    star_join = _JOINED.replace(
        "select a.event_id, b.loaded_at", "select a.*, b.loaded_at"
    ).replace("where b.loaded_at", "where a.loaded_at")

    with pytest.raises(DeclarationError, match=r"another relation|cannot"):
        _rewrite(star_join)


def test_one_project_window_var_is_named_as_the_watermark_arm(events_repo: Path):
    project = events_repo / "proj" / "dbt_project.yml"
    project.write_text(
        project.read_text(encoding="utf-8") + "vars:\n  min_date: '2024-01-01'\n",
        encoding="utf-8",
    )

    result = _plan(events_repo, declarations=[_declaration()])
    (warning,) = [w for w in result.warnings if "dbt_project.yml sets" in w]
    assert "min_date only" in warning and "watermark arm" in warning
    assert "(partial)" in warning and "window arm" not in warning


# --- a model that reads the window vars itself (#1904) ------------------------------

#: The window the model writes for itself, inside its incremental branch.
OWN_WINDOW = (
    "where loaded_at >= '{{ var(\"min_date\") }}'\n"
    "  and loaded_at < '{{ var(\"max_date\") }}'\n"
)


def _own(strategy: str | None, key: Any = "event_id", *, inside: bool = True) -> str:
    """A model reading both vars: in its branch, or before it, with the branch
    keeping its plain watermark."""

    sql = _config(strategy, key)
    if inside:
        return sql.replace(BRANCH, "\n" + OWN_WINDOW, 1)
    head, tail = sql.split("{% if", 1)
    return (
        head
        + OWN_WINDOW
        + "{% if"
        + tail.replace("where loaded_at >", "and loaded_at >", 1)
    )


def test_a_model_accepted_as_written_under_append_is_refused_naming_the_fields(
    events_repo: Path,
):
    _write_model(events_repo, _own("append"))
    with pytest.raises(
        DeclarationError, match=r"'fct_events'.*incremental_strategy.*append"
    ):
        _plan(events_repo, declarations=[_declaration()])

    _write_model(events_repo, _own("delete+insert"))
    result = _plan(events_repo, declarations=[_declaration()])
    assert result.plan_id and _stored_sql(events_repo, result.plan_id) is None


def test_a_model_accepted_as_written_with_no_unique_key_is_refused(events_repo: Path):
    _write_model(events_repo, _own("merge", key=None))
    with pytest.raises(DeclarationError, match="unique_key"):
        _plan(events_repo, declarations=[_declaration()])


def test_a_model_reading_the_vars_only_outside_its_branch_is_refused_naming_why(
    events_repo: Path,
):
    _write_model(events_repo, _own("delete+insert", inside=False))
    with pytest.raises(
        DeclarationError, match=r"'fct_events'.*only outside its .*is_incremental"
    ):
        _plan(events_repo, declarations=[_declaration()])

    _write_model(events_repo, _own("delete+insert", inside=True))
    assert _plan(events_repo, declarations=[_declaration()]).plan_id


@pytest.mark.parametrize(
    ("sql", "refused", "noted"),
    [
        # No branch: every run reads the vars.
        (
            "select 1 where d >= '{{ var('min_date') }}' and d < "
            "'{{ var('max_date') }}'",
            False,
            False,
        ),
        # Read inside a nested block of the branch.
        (
            "{% if is_incremental() %}{% if true %}{{ var('min_date') }}"
            "{{ var('max_date') }}{% endif %}{% endif %}",
            False,
            False,
        ),
        # Read only in the branch's else arm, which the full build runs.
        (
            "{{ var('min_date') }}{% if is_incremental() %} where x > 1 {% else %}"
            "{{ var('max_date') }}{% endif %}",
            True,
            False,
        ),
        # Read only after the branch closes.
        (
            "{% if is_incremental() %} where x > 1 {% endif %}{{ var('min_date') }}"
            "{{ var('max_date') }}",
            True,
            False,
        ),
        # One read inside is a read of the window in the incremental run.
        (
            "{{ var('max_date') }}{% if is_incremental() %}{{ var('min_date') }}"
            "{% endif %}",
            False,
            False,
        ),
        # Another condition on is_incremental() is not read: a note.
        (
            "{% if not is_incremental() %}{% endif %}{{ var('min_date') }}"
            "{{ var('max_date') }}",
            False,
            True,
        ),
    ],
)
def test_the_branch_reader_finds_where_the_vars_are_read(sql, refused, noted):
    refusal, note = pw.branch_refusal(sql, "m")

    assert (refusal is not None) is refused
    assert (note is not None) is noted


# --- an edit to a windowed model, and the window arm itself (#1905) -----------------


def test_an_edit_that_drops_a_windowed_models_fallback_is_refused(events_repo: Path):
    windowed = _rewrite(MODEL)
    _write_model(events_repo, windowed)
    window, fallback = _arms(windowed)
    dropped = windowed.replace("{% else %}" + fallback, "{% else %}\n", 1)

    with pytest.raises(DeclarationError, match=r"'fct_events'.*windowed.*fallback"):
        _plan(events_repo, _sql_edit(dropped), declarations=[_declaration()])

    # A change to the window arm alone (another predicate beside the window)
    # keeps the fallback and the full build, and plans.
    narrowed = windowed.replace(window, window.rstrip("\n") + " and kind <> 'x'\n", 1)
    assert _plan(
        events_repo, _sql_edit(narrowed), declarations=[_declaration()]
    ).plan_id


def test_an_edit_that_changes_a_windowed_models_full_build_is_refused(
    events_repo: Path,
):
    windowed = _rewrite(MODEL)
    _write_model(events_repo, windowed)
    changed = windowed.replace("select event_id, kind,", "select event_id,", 1)

    with pytest.raises(DeclarationError, match=r"'fct_events'.*full build"):
        _plan(events_repo, _sql_edit(changed), declarations=[_declaration()])


def test_a_window_arm_selecting_every_row_is_refused_and_the_window_plans(
    events_repo: Path,
):
    rewritten = _rewrite(MODEL)
    window, _fallback = _arms(rewritten)
    every_row = rewritten.replace(window, "\nwhere 1=1\n", 1)

    with pytest.raises(DeclarationError, match=r"'fct_events'.*half-open window"):
        _plan(events_repo, _sql_edit(every_row), declarations=[_declaration()])
    assert _plan(
        events_repo, _sql_edit(rewritten), declarations=[_declaration()]
    ).plan_id


_MIN = "'{{ var(\"min_date\") }}'"
_MAX = "'{{ var(\"max_date\") }}'"


@pytest.mark.parametrize(
    ("arm", "refused"),
    [
        (f"where loaded_at >= {_MIN} and loaded_at < {_MAX}", False),
        # Either side of the operator, either order, a cast on either side.
        (f"where {_MAX} > loaded_at and {_MIN} <= loaded_at", False),
        (
            f"where cast(loaded_at as date) >= cast({_MIN} as date) "
            f"and loaded_at < {_MAX}",
            False,
        ),
        # Other predicates beside the window stay valid.
        (f"where kind = 'a' and (loaded_at >= {_MIN} and loaded_at < {_MAX})", False),
        ("where 1=1", True),
        # Closed at the top, or one bound only.
        (f"where loaded_at >= {_MIN} and loaded_at <= {_MAX}", True),
        (f"where loaded_at >= {_MIN}", True),
        # The bounds swapped, on another column, or under an OR.
        (f"where loaded_at >= {_MAX} and loaded_at < {_MIN}", True),
        (f"where kind >= {_MIN} and kind < {_MAX}", True),
        (f"where loaded_at >= {_MIN} and loaded_at < {_MAX} or kind = 'a'", True),
        # A bound shifted off the date reaches rows outside the window.
        (
            f"where loaded_at >= cast({_MIN} as timestamp) - interval '1 day' "
            f"and loaded_at < {_MAX}",
            True,
        ),
        # Bounds in a subquery a predicate reads filter its rows, not the model's.
        (
            "where exists (select 1 from {{ source('wh', 'events') }} o "  # noqa: S608
            f"where o.loaded_at >= {_MIN} and o.loaded_at < {_MAX})",
            True,
        ),
    ],
)
def test_the_window_arm_is_read_for_the_half_open_window(arm: str, refused: bool):
    rewritten = _rewrite(MODEL)
    window, _fallback = _arms(rewritten)
    candidate = rewritten.replace(window, f"\n{arm}\n", 1)

    assert (pw.window_arm_refusal(candidate, "loaded_at") is not None) is refused
    assert pw.window_arm_refusal(rewritten, "loaded_at") is None


# --- the clock traced through every scope (#1906) -----------------------------------


def _cte(projection: str) -> str:
    """A model whose CTE holds the watermark and projects ``projection``; the
    outer query passes ``loaded_at`` through."""

    return (
        "{{ config(materialized='incremental', unique_key='event_id', "  # noqa: S608
        "incremental_strategy='delete+insert') }}\n"
        "with fresh as (\n"
        f"  select {projection} from {{{{ source('wh', 'events') }}}}\n"
        "  {% if is_incremental() %}\n"
        "  where loaded_at > (select max(loaded_at) from {{ this }})\n"
        "  {% endif %}\n"
        ")\n"
        "select event_id, loaded_at from fresh\n"
    )


def test_a_cte_shifting_the_clock_under_its_own_name_is_refused():
    shifted = _cte("event_id, loaded_at + interval '1 day' as loaded_at")
    kept = _cte("event_id, loaded_at")

    with pytest.raises(DeclarationError, match="computes"):
        _rewrite(shifted)
    assert pw.check_rewrite(kept, _rewrite(kept)) is None


def test_a_cte_star_replacing_the_clock_is_refused_and_another_column_rewrites():
    replaced = _cte("* replace (loaded_at + interval '1 day' as loaded_at)")
    other = _cte("* replace (upper(kind) as kind)")

    with pytest.raises(DeclarationError, match="computes"):
        _rewrite(replaced)
    assert pw.check_rewrite(other, _rewrite(other)) is None


def test_a_join_outputting_both_clocks_follows_the_watermark_to_its_relation():
    both = _JOINED.replace(
        "select a.event_id, b.loaded_at",
        "select a.event_id, b.loaded_at, a.loaded_at as parent_loaded_at",
    )
    other = both.replace("where b.loaded_at", "where a.loaded_at")

    assert pw.check_rewrite(both, _rewrite(both)) is None
    with pytest.raises(DeclarationError, match="another relation's clock"):
        _rewrite(other)


def test_a_star_excluding_the_clock_is_refused_and_a_joined_one_keeping_it_rewrites():
    excluded = MODEL.replace(
        "select event_id, kind, loaded_at", "select * exclude (loaded_at)"
    )
    joined = _JOINED.replace(
        "select a.event_id, b.loaded_at", "select a.* exclude (loaded_at), b.loaded_at"
    )

    with pytest.raises(DeclarationError, match="computes"):
        _rewrite(excluded)
    assert pw.check_rewrite(joined, _rewrite(joined)) is None


def test_a_joined_star_is_refused_for_its_clock():
    star_join = _JOINED.replace(
        "select a.event_id, b.loaded_at", "select a.*, b.loaded_at"
    ).replace("where b.loaded_at", "where a.loaded_at")

    with pytest.raises(DeclarationError, match="another relation's clock"):
        _rewrite(star_join)


RENAMED = (
    "{{ config(materialized='incremental', unique_key='event_id', "
    "incremental_strategy='delete+insert') }}\n"
    "select event_id, raw_ts as loaded_at\n"
    "from {{ source('wh', 'events') }}\n"
    "{% if is_incremental() %}\n"
    "where raw_ts > (select max(loaded_at) from {{ this }})\n"
    "{% endif %}\n"
)


def test_the_window_arm_of_a_renamed_clock_is_read_on_its_input_column():
    rewritten = _rewrite(RENAMED)
    window, _fallback = _arms(rewritten)
    narrowed = rewritten.replace(
        window, window.replace("where ", "where event_id > 0 and ", 1), 1
    )
    bound = pw._passed_through(RENAMED, "loaded_at")

    assert bound == "raw_ts"
    assert pw.window_arm_refusal(rewritten, "loaded_at", bound) is None
    assert pw.window_arm_refusal(narrowed, "loaded_at", bound) is None
    # A window on the output name is another column of the input.
    assert pw.window_arm_refusal(rewritten, "loaded_at", "loaded_at") is not None


def test_a_cte_column_list_is_read_by_position():
    import sqlglot

    query = (
        "with fresh(event_id, loaded_at, original_at) as (\n"
        "  select e.event_id, {second} as shifted, {third} as loaded_at\n"
        "  from events e\n"
        ")\n"
        "select f.event_id, f.loaded_at from fresh f\n"
    )
    shifted = query.format(
        second="e.loaded_at + interval '1 day'", third="cast(e.loaded_at as timestamp)"
    )
    kept = query.format(second="e.loaded_at", third="e.loaded_at + interval '1 day'")

    def origin(sql: str) -> object:
        return pw._output_origin(sqlglot.parse_one(sql, read="duckdb"), {}, "loaded_at")

    assert origin(shifted) == ("computed",)
    assert origin(kept) == ("input", "events", "loaded_at")


def test_tables_in_two_schemas_are_two_relations():
    model = (
        "{{ config(materialized='incremental', unique_key='event_id', "
        "incremental_strategy='delete+insert') }}\n"
        "select a.event_id, b.loaded_at\n"
        "from schema_a.events a join schema_b.events b on a.event_id = b.event_id\n"
        "{% if is_incremental() %}\n"
        "where a.loaded_at > (select max(loaded_at) from {{ this }})\n"
        "{% endif %}\n"
    )

    output, watermark = pw._traced_clocks(model, "loaded_at")
    assert output == ("input", "schema_b.events", "loaded_at")
    assert watermark == ("input", "schema_a.events", "loaded_at")
    with pytest.raises(DeclarationError, match="another relation's clock"):
        _rewrite(model)


def test_stars_over_a_source_joined_to_itself_are_not_each_traced():
    levels = ["c0 as (select event_id, loaded_at from {{ source('wh', 'events') }})"]
    levels.extend(
        f"c{i} as (select event_id, loaded_at from (select a.*, b.* from "  # noqa: S608
        f"c{i - 1} a join c{i - 1} b on a.event_id = b.event_id) d)"
        for i in range(1, 30)
    )
    model = (
        "{{ config(materialized='incremental', unique_key='event_id', "  # noqa: S608
        "incremental_strategy='delete+insert') }}\n"
        "with " + ",\n".join(levels) + "\n"
        "select event_id, loaded_at from c29\n"
        "{% if is_incremental() %}\n"
        "where loaded_at > (select max(loaded_at) from {{ this }})\n"
        "{% endif %}\n"
    )

    started = time.monotonic()
    output, _watermark = pw._traced_clocks(model, "loaded_at")
    assert output is None  # two stars pass it: ambiguous, not followed
    assert time.monotonic() - started < 10


def test_a_partial_column_list_keeps_the_names_after_it():
    import sqlglot

    def origin(sql: str) -> object:
        return pw._output_origin(sqlglot.parse_one(sql, read="duckdb"), {}, "loaded_at")

    partial = (
        "with fresh(id) as (select event_id, loaded_at from events)\n"
        "select f.id, f.loaded_at from fresh f\n"
    )
    # The list renames the clock away: no output keeps its name.
    replaced = (
        "with fresh(loaded_at) as (select loaded_at + interval '1 day' as x, "
        "loaded_at from events)\nselect f.loaded_at from fresh f\n"
    )
    assert origin(partial) == ("input", "events", "loaded_at")
    assert origin(replaced) == ("computed",)


def test_a_quoted_cte_name_holding_a_dot_is_still_the_cte():
    import sqlglot

    query = (
        'with "fresh.events" as (select event_id, loaded_at from events)\n'
        'select f.event_id, f.loaded_at from "fresh.events" f\n'
    )
    parsed = sqlglot.parse_one(query, read="duckdb")
    assert pw._output_origin(parsed, {}, "loaded_at") == (
        "input",
        "events",
        "loaded_at",
    )


# --- a partitions written in YAML alone owes the replay (#1903) -------------------

_SCHEMA = (
    "version: 2\nmodels:\n  - name: fct_events\n{extra}    columns:\n"
    "      - name: loaded_at\n        config:\n"
    "          meta: {{dex: {{role: time}}}}\n"
)
_DECLARED_YAML = (
    "    config:\n      meta:\n        dex:\n"
    "          partitions: {grain: day, start: '2024-01-01'}\n"
)


def _schema(extra: str = "") -> str:
    return _SCHEMA.format(extra=extra)


@pytest.mark.parametrize(
    ("before", "after", "changed"),
    [
        (_schema(), _schema(_DECLARED_YAML), ["fct_events"]),  # added
        (
            _schema(_DECLARED_YAML),
            _schema(_DECLARED_YAML.replace("day", "hour")),
            ["fct_events"],
        ),  # changed
        (_schema(_DECLARED_YAML), _schema(), ["fct_events"]),  # removed
        (
            _schema(_DECLARED_YAML),
            _schema(
                "    description: One row per event.\n"
                + _DECLARED_YAML.replace(
                    "{grain: day, start: '2024-01-01'}",
                    "\n            start: '2024-01-01'\n            grain: day",
                )
            ),
            [],
        ),  # reflowed and described, partitions as they were
        (_schema(), _schema("    description: One row per event.\n"), []),
        (_schema(), "models: [unclosed", []),
    ],
)
def test_partitions_changes_reads_added_changed_and_removed(before, after, changed):
    path = "models/schema.yml"

    assert pw.partitions_changes({path: before}, {path: after}, [path]) == changed


def test_partitions_changes_names_a_version_by_its_label():
    path = "models/schema.yml"
    base = (
        "version: 2\nmodels:\n  - name: fct_events\n    latest_version: 1\n"
        "    versions:\n      - v: 1\n"
    )
    declared = base + _DECLARED_YAML.replace("    ", "        ", 1).replace(
        "\n      ", "\n          "
    ).replace("\n        dex", "\n            dex")

    changed = pw.partitions_changes({path: base}, {path: declared}, [path])

    assert changed == ["fct_events.v1"]


def test_moving_shared_partitions_onto_each_version_changes_no_version():
    path = "models/schema.yml"
    shared = (
        "version: 2\nmodels:\n  - name: fct_events\n    latest_version: 1\n"
        "    config:\n      meta:\n        dex:\n"
        "          partitions: {grain: day, start: '2024-01-01'}\n"
        "    versions:\n      - v: 1\n      - v: 2\n"
    )
    item = (
        "        config:\n          meta:\n            dex:\n"
        "              partitions: {grain: day, start: '2024-01-01'}\n"
    )
    moved = (
        "version: 2\nmodels:\n  - name: fct_events\n    latest_version: 1\n"
        f"    versions:\n      - v: 1\n{item}      - v: 2\n{item}"
    )

    assert pw.partitions_changes({path: shared}, {path: moved}, [path]) == []


def test_partitions_changes_with_no_before_counts_every_declared_model():
    path = "models/schema.yml"
    after = {path: _schema(_DECLARED_YAML)}

    assert pw.partitions_changes(None, after, [path]) == ["fct_events"]
    # A removal reads as no partitions after, so an unknown before counts it.
    assert pw.partitions_changes(None, {path: _schema()}, [path]) == ["fct_events"]


def _stored(root: Path, plan_id: str) -> dict[str, Any]:
    return json.loads((root / ".dex" / "plans" / f"{plan_id}.json").read_text())


def test_a_yaml_only_partitions_plan_records_the_model(events_repo: Path):
    # The model already reads both vars, so the declaration writes YAML alone.
    _write_model(events_repo, _rewrite(MODEL))

    result = _plan(events_repo, declarations=[_declaration()])

    assert _stored_sql(events_repo, result.plan_id) is None
    assert _stored(events_repo, result.plan_id)["partitions_changed"] == ["fct_events"]


def test_a_yaml_edit_that_keeps_the_partitions_records_none(events_repo: Path):
    _write_model(events_repo, _rewrite(MODEL))
    (events_repo / "proj" / "models" / "schema.yml").write_text(
        _schema(_DECLARED_YAML), encoding="utf-8"
    )

    result = _plan(
        events_repo,
        declarations=[{"model": "fct_events", "description": "One row per event."}],
    )

    assert _stored(events_repo, result.plan_id)["partitions_changed"] == []


def _yaml_manifest(partitioned: bool = True) -> dict[str, Any]:
    meta = {"dex": {"partitions": DAILY}} if partitioned else {}
    node = {
        "unique_id": "model.ev.fct_events",
        "name": "fct_events",
        "resource_type": "model",
        "original_file_path": "models/fct_events.sql",
        "config": {"materialized": "incremental", "meta": meta},
    }
    return {"nodes": {node["unique_id"]: node}, "unit_tests": {}}


def _yaml_edit(content: str, preimage: str | None) -> PlanEdit:
    from exmergo_dex_core.dbt_project import content_hash

    return PlanEdit(
        path="models/schema.yml",
        kind=EditKind.SCHEMA_YML,
        new_content=content,
        old_content_hash=content_hash(preimage) if preimage is not None else None,
    )


def _replay_inputs(inputs: dict[str, Any]) -> Any:
    from types import SimpleNamespace

    from exmergo_dex_core.transform.commands import _incremental_replay_inputs

    return _incremental_replay_inputs(SimpleNamespace(summary={}), inputs)


def _yaml_project(tmp_path: Path, schema: str) -> Path:
    (tmp_path / "models").mkdir(exist_ok=True)
    (tmp_path / "dbt_project.yml").write_text(
        'name: ev\nversion: "1.0.0"\nprofile: ev\nmodel-paths: ["models"]\n',
        encoding="utf-8",
    )
    (tmp_path / "models" / "fct_events.sql").write_text(
        _rewrite(MODEL), encoding="utf-8"
    )
    (tmp_path / "models" / "schema.yml").write_text(schema, encoding="utf-8")
    return tmp_path


def test_replay_inputs_cover_a_recorded_yaml_only_partitions(tmp_path: Path):
    edit = _yaml_edit(_schema(_DECLARED_YAML), _schema())
    inputs = {
        "edits": [edit],
        "manifest": _yaml_manifest(),
        "project": tmp_path,
        "partitions_changed": ["fct_events"],
    }

    found = _replay_inputs(inputs)
    assert found["fct_events"]["partitioned"] is True
    # An installed package's model of the same name is not the one declared.
    manifest = _yaml_manifest()
    node = manifest["nodes"].pop("model.ev.fct_events")
    manifest["nodes"]["model.pkg.fct_events"] = {
        **node,
        "unique_id": "model.pkg.fct_events",
        "package_name": "pkg",
        "original_file_path": "models/pkg_fct_events.sql",
    }
    manifest["metadata"] = {"project_name": "ev"}
    assert _replay_inputs({**inputs, "manifest": manifest}) is None
    assert found["fct_events"]["tests"] == []
    assert _replay_inputs({**inputs, "partitions_changed": []}) is None


def test_a_removed_partitions_reads_as_a_plain_incremental_model(tmp_path: Path):
    inputs = {
        "edits": [_yaml_edit(_schema(), _schema(_DECLARED_YAML))],
        "manifest": _yaml_manifest(partitioned=False),
        "project": tmp_path,
        "partitions_changed": ["fct_events"],
    }

    found = _replay_inputs(inputs)
    assert "partitioned" not in found["fct_events"]


def test_a_partitions_change_owes_the_replay_beside_other_required_models():
    from types import SimpleNamespace

    from exmergo_dex_core.transform.completion import _replay_obligations

    evidence = SimpleNamespace(
        coverage=SimpleNamespace(required=["dim_other"]), nodes=[]
    )
    declared = {"tests": [], "answers": ["fct_events"], "declared": True}
    edited = {"tests": [], "answers": ["fct_events"]}

    (owed,) = _replay_obligations({"fct_events": declared}, evidence)
    assert owed.reason_code == "no_incremental_test"
    assert _replay_obligations({"fct_events": edited}, evidence) == []


def test_an_unrecorded_plan_reads_the_change_from_git(tmp_path: Path):
    import subprocess

    project = _yaml_project(tmp_path, _schema(_DECLARED_YAML))
    git = ["git", "-C", str(tmp_path), "-c", "user.email=t@t", "-c", "user.name=t"]
    subprocess.run([*git, "init", "-q"], check=True)  # noqa: S603
    subprocess.run([*git, "add", "-A"], check=True)  # noqa: S603
    subprocess.run([*git, "commit", "-qm", "base"], check=True)  # noqa: S603
    described = _schema("    description: One row per event.\n" + _DECLARED_YAML)
    (project / "models" / "schema.yml").write_text(described, encoding="utf-8")
    base = {
        "manifest": _yaml_manifest(),
        "project": project,
        "repo_root": tmp_path,
        "project_dir": ".",
    }

    # HEAD is the preimage: the partitions were already there, so nothing owes.
    kept = _yaml_edit(described, _schema(_DECLARED_YAML))
    assert _replay_inputs({**base, "edits": [kept]}) is None
    # HEAD is not the preimage: the change cannot be read, so the model counts.
    unread = _yaml_edit(described, _schema())
    assert "fct_events" in _replay_inputs({**base, "edits": [unread]})
    # A file the plan creates had no partitions before it.
    created = _yaml_edit(described, None)
    assert "fct_events" in _replay_inputs({**base, "edits": [created]})


@pytest.mark.parametrize("unread_first", [True, False])
def test_a_removal_is_kept_beside_a_yaml_file_whose_earlier_state_is_unread(
    tmp_path: Path, unread_first: bool
):
    import subprocess

    from exmergo_dex_core.dbt_project import content_hash

    project = _yaml_project(tmp_path, _schema(_DECLARED_YAML))
    other = "version: 2\nmodels:\n  - name: dim_other\n"
    (project / "models" / "other.yml").write_text(other, encoding="utf-8")
    git = ["git", "-C", str(tmp_path), "-c", "user.email=t@t", "-c", "user.name=t"]
    subprocess.run([*git, "init", "-q"], check=True)  # noqa: S603
    subprocess.run([*git, "add", "-A"], check=True)  # noqa: S603
    subprocess.run([*git, "commit", "-qm", "base"], check=True)  # noqa: S603
    (project / "models" / "schema.yml").unlink()
    removed = PlanEdit(
        path="models/schema.yml",
        kind=EditKind.SCHEMA_YML,
        op=EditOp.DELETE,
        old_content_hash=content_hash(_schema(_DECLARED_YAML)),
    )

    def found(other_preimage: str) -> Any:
        edited = _yaml_edit(other, other_preimage).model_copy(
            update={"path": "models/other.yml"}
        )
        edits = [edited, removed] if unread_first else [removed, edited]
        return _replay_inputs(
            {
                "edits": edits,
                "manifest": _yaml_manifest(partitioned=False),
                "project": project,
                "repo_root": tmp_path,
                "project_dir": ".",
            }
        )

    assert "fct_events" in found(other)  # both earlier states read
    assert "fct_events" in found("version: 2\n")  # the other one is not HEAD's


def test_the_first_save_of_a_plan_holds_its_partitions_record(
    events_repo: Path, monkeypatch: pytest.MonkeyPatch
):
    # Never added by a later save: an apply in between would be read as the
    # state before the plan, or have its own record written over.
    from exmergo_dex_core.storage.filesystem import FilesystemStore

    _write_model(events_repo, _rewrite(MODEL))
    saved = []
    save = FilesystemStore.save_plan

    def keeping(self, plan):
        saved.append(plan.partitions_changed)
        return save(self, plan)

    monkeypatch.setattr(FilesystemStore, "save_plan", keeping)
    _plan(events_repo, declarations=[_declaration()])

    assert saved[0] == ["fct_events"]


def _deleted_schema(preimage: str) -> PlanEdit:
    from exmergo_dex_core.dbt_project import content_hash

    return PlanEdit(
        path="models/schema.yml",
        kind=EditKind.SCHEMA_YML,
        op=EditOp.DELETE,
        old_content_hash=content_hash(preimage),
    )


def test_an_unapplied_removal_is_read_from_the_file_not_from_head(tmp_path: Path):
    import subprocess

    other = "version: 2\nmodels:\n  - name: dim_other\n"
    project = _yaml_project(tmp_path, other)
    git = ["git", "-C", str(tmp_path), "-c", "user.email=t@t", "-c", "user.name=t"]
    subprocess.run([*git, "init", "-q"], check=True)  # noqa: S603
    subprocess.run([*git, "add", "-A"], check=True)  # noqa: S603
    subprocess.run([*git, "commit", "-qm", "base"], check=True)  # noqa: S603

    def found(on_disk: str) -> Any:
        (project / "models" / "schema.yml").write_text(on_disk, encoding="utf-8")
        return _replay_inputs(
            {
                "edits": [_deleted_schema(on_disk)],
                "manifest": _yaml_manifest(),
                "project": project,
                "repo_root": tmp_path,
                "project_dir": ".",
            }
        )

    assert "fct_events" in found(_schema(_DECLARED_YAML))
    # The file is the preimage and declares no partitions: nothing is removed.
    assert found(_schema()) is None


def test_a_removal_nothing_can_read_counts_the_models_left_with_no_entry(
    tmp_path: Path,
):
    project = _yaml_project(tmp_path, _schema(_DECLARED_YAML))
    (project / "models" / "schema.yml").unlink()
    inputs = {
        "edits": [_deleted_schema(_schema(_DECLARED_YAML))],
        "manifest": _yaml_manifest(partitioned=False),
        "project": project,
        "repo_root": None,
        "project_dir": ".",
    }

    assert "fct_events" in _replay_inputs(inputs)
    # dbt takes one entry per model, so one declared elsewhere was not in it.
    (project / "models" / "other.yml").write_text(_schema(), encoding="utf-8")
    assert _replay_inputs(inputs) is None
