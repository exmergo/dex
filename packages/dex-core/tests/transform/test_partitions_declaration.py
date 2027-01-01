"""``partitions`` on an incremental model, and the schedule entry it gives (#1738).

A model-level declaration field, ``partitions: {grain, start, column?}``: the
model is built in UTC day or hour partitions from ``start``, cut on its
``role: time`` column. It is refused, naming the field, on a model dbt does not
materialize ``incremental`` and on a model with no time column to cut on (or
several, with none named). The derivation carries it onto the model's
``dex_schedule.yml`` entry, which the Dex component builds apart (the
orchestration fixture's ``test_partitions.py``). Each acceptance is a pair.
"""

from __future__ import annotations

from typing import Any

import pytest
import yaml

from exmergo_dex_core import orchestration_derivation as od
from exmergo_dex_core.orchestration_schedule import load_schedule
from exmergo_dex_core.semantic_declarations import DeclarationError
from exmergo_dex_core.transform.declarations import parse_declarations

from .schedule_helpers import (
    SCHEDULE,
    apply,
    graph,
    pin_clock,
    plan,
    repo,
    settings,
)

#: An incremental model that reads the window itself, so the plan accepts it as
#: written and writes no SQL (#1739): these plans run with no dbt, and the
#: window rewrite (``test_partition_window.py``) writes jinja control flow,
#: which only a dbt compile checks.
INCREMENTAL = (
    "{{ config(materialized='incremental', unique_key='order_id') }}\n"
    "select order_id, loaded_at, shipped_at from {{ source('shop', 'orders') }}\n"
    'where loaded_at >= \'{{ var("min_date", "1900-01-01") }}\'\n'
    '  and loaded_at < \'{{ var("max_date", "9999-01-01") }}\'\n'
)
#: The same model with no materialization of its own, for the cases that set
#: it elsewhere; its unique_key stays, so a re-run window replaces its rows.
KEYED_ONLY = "{{ config(unique_key='order_id') }}\n" + INCREMENTAL.split("\n", 1)[1]
TABLE = (
    "{{ config(materialized='table') }}\n"
    "select order_id, loaded_at, shipped_at from {{ source('shop', 'orders') }}\n"
)
DAILY = {"grain": "day", "start": "2026-01-01"}


def _declaration(
    partitions: Any = DAILY, columns: dict[str, Any] | None = None
) -> dict[str, Any]:
    return {
        "model": "fct_orders",
        "partitions": partitions,
        "columns": {"loaded_at": {"role": "time"}} if columns is None else columns,
    }


def _repo(tmp_path, monkeypatch, sql: str = INCREMENTAL):
    pin_clock(monkeypatch)
    return repo(tmp_path, {"fct_orders": sql})


def _schedule(root) -> str:
    return (root / SCHEDULE).read_text(encoding="utf-8")


# --- the field ------------------------------------------------------------------------


def test_the_field_reads_a_grain_a_start_and_an_optional_column():
    [declaration] = parse_declarations([_declaration()])
    partitions = declaration.partitions
    assert partitions is not None
    assert (partitions.grain.value, partitions.start, partitions.column) == (
        "day",
        "2026-01-01",
        None,
    )


@pytest.mark.parametrize(
    ("partitions", "fragment"),
    [
        ({"grain": "week", "start": "2026-01-01"}, "grain"),
        ({"grain": "day", "start": "2026-02-30"}, "not a calendar day"),
        ({"grain": "day", "start": "01/01/2026"}, "YYYY-MM-DD"),
        ({"grain": "day"}, "start"),
        ({"grain": "day", "start": "2026-01-01", "window": "7d"}, "not a declaration"),
        ({"grain": "hour", "start": "2026-01-01", "column": " "}, "column"),
    ],
)
def test_a_malformed_partitions_is_refused(partitions, fragment):
    with pytest.raises(DeclarationError, match=fragment):
        parse_declarations([_declaration(partitions)])


# --- refused naming the field, as a pair ----------------------------------------------


def test_partitions_on_a_table_are_refused_naming_the_field(tmp_path, monkeypatch):
    root = _repo(tmp_path, monkeypatch, TABLE)
    with pytest.raises(DeclarationError, match=r"declares partitions.*`table`"):
        plan(root, declarations=[_declaration()])


def test_partitions_on_an_incremental_model_plan(tmp_path, monkeypatch):
    root = _repo(tmp_path, monkeypatch)
    result = plan(root, declarations=[_declaration()])
    assert result.plan_id is not None
    assert SCHEDULE in result.paths


def test_an_incremental_set_by_the_folder_config_plans(tmp_path, monkeypatch):
    root = _repo(tmp_path, monkeypatch, KEYED_ONLY)
    project = root / "analytics" / "dbt_project.yml"
    project.write_text(
        project.read_text(encoding="utf-8")
        + "models:\n  t:\n    +materialized: incremental\n",
        encoding="utf-8",
    )
    assert plan(root, declarations=[_declaration()]).plan_id is not None


def test_a_model_left_a_view_is_refused(tmp_path, monkeypatch):
    root = _repo(tmp_path, monkeypatch, INCREMENTAL.split("\n", 1)[1])
    with pytest.raises(DeclarationError, match="`view`"):
        plan(root, declarations=[_declaration()])


def test_no_time_column_is_refused_naming_the_field(tmp_path, monkeypatch):
    root = _repo(tmp_path, monkeypatch)
    with pytest.raises(DeclarationError, match="declares partitions, but no column"):
        plan(
            root,
            declarations=[_declaration(columns={"order_id": {"role": "key"}})],
        )


def test_a_time_column_the_yaml_already_declares_is_read(tmp_path, monkeypatch):
    root = _repo(tmp_path, monkeypatch)
    (root / "analytics" / "models" / "schema.yml").write_text(
        "version: 2\nmodels:\n  - name: fct_orders\n    columns:\n"
        "      - name: loaded_at\n        config: {meta: {dex: {role: time}}}\n",
        encoding="utf-8",
    )
    assert plan(root, declarations=[_declaration(columns={})]).plan_id is not None


def test_two_time_columns_with_none_named_are_refused(tmp_path, monkeypatch):
    root = _repo(tmp_path, monkeypatch)
    columns = {"loaded_at": {"role": "time"}, "shipped_at": {"role": "time"}}
    with pytest.raises(DeclarationError, match=r"name the one.*partitions\.column"):
        plan(root, declarations=[_declaration(columns=columns)])
    named = {**DAILY, "column": "loaded_at"}
    assert plan(root, declarations=[_declaration(named, columns)]).plan_id


def test_a_named_column_that_is_not_the_time_is_refused(tmp_path, monkeypatch):
    root = _repo(tmp_path, monkeypatch)
    columns = {"loaded_at": {"role": "time"}, "order_id": {"role": "key"}}
    with pytest.raises(DeclarationError, match="its role is `key`"):
        plan(
            root,
            declarations=[_declaration({**DAILY, "column": "order_id"}, columns)],
        )


# --- the schedule entry ---------------------------------------------------------------


def test_the_entry_carries_the_declared_partitions(tmp_path, monkeypatch):
    root = _repo(tmp_path, monkeypatch)
    apply(root, plan(root, declarations=[_declaration()]).plan_id)

    text = _schedule(root)
    assert 'partitions: {grain: day, start: "2026-01-01"}' in text
    (entry,) = load_schedule(text).models()
    assert entry.partitions is not None
    assert (entry.partitions.grain, entry.partitions.start) == ("day", "2026-01-01")


def test_the_yaml_holds_the_declaration_under_the_models_dex_meta(
    tmp_path, monkeypatch
):
    root = _repo(tmp_path, monkeypatch)
    apply(root, plan(root, declarations=[_declaration()]).plan_id)
    entries = [
        m
        for written in (root / "analytics" / "models").glob("*.yml")
        for m in yaml.safe_load(written.read_text(encoding="utf-8")).get("models") or []
    ]
    (model,) = (m for m in entries if m["name"] == "fct_orders")
    assert model["config"]["meta"]["dex"]["partitions"] == DAILY


def test_a_model_no_longer_incremental_keeps_no_partitions_and_warns(
    tmp_path, monkeypatch
):
    root = _repo(tmp_path, monkeypatch)
    apply(root, plan(root, declarations=[_declaration()]).plan_id)
    (root / "analytics" / "models" / "fct_orders.sql").write_text(
        TABLE, encoding="utf-8"
    )

    from .schedule_helpers import sql

    result = plan(root, sql("fct_orders", TABLE + "-- touched\n"))

    assert any("no longer materializes it incremental" in w for w in result.warnings)
    apply(root, result.plan_id)
    assert "partitions" not in _schedule(root)


def test_a_derivation_without_partitions_writes_no_partitions_line():
    derivation = od.derive(graph({"fct_orders": []}), settings())
    assert "partitions" not in derivation.text()
    with_partitions = od.derive(
        od.ProjectGraph(
            models={
                "fct_orders": od.ModelNode(
                    name="fct_orders",
                    partitions=(("grain", "hour"), ("start", "2026-01-01")),
                )
            },
            sources={},
            children={},
        ),
        settings(),
    )
    assert '  partitions: {grain: hour, start: "2026-01-01"}' in with_partitions.text()
    (entry,) = with_partitions.entries
    assert entry.row()["partitions"] == {"grain": "hour", "start": "2026-01-01"}


# --- what the review found ------------------------------------------------------------


def test_the_dictionary_form_of_config_reads_as_incremental(tmp_path, monkeypatch):
    root = _repo(
        tmp_path,
        monkeypatch,
        INCREMENTAL.replace(
            "config(materialized='incremental', unique_key='order_id')",
            "config({'materialized': 'incremental', 'unique_key': 'order_id'})",
        ),
    )
    result = plan(root, declarations=[_declaration()])
    assert result.plan_id is not None
    apply(root, result.plan_id)
    assert "partitions: {grain: day" in _schedule(root)


def test_an_inferred_column_the_sql_no_longer_outputs_is_refused(tmp_path, monkeypatch):
    root = _repo(tmp_path, monkeypatch)
    apply(root, plan(root, declarations=[_declaration()]).plan_id)
    narrowed = INCREMENTAL.replace("order_id, loaded_at, shipped_at", "order_id")
    from .schedule_helpers import sql

    with pytest.raises(DeclarationError, match="cut on 'loaded_at'"):
        plan(
            root,
            sql("fct_orders", narrowed),
            declarations=[_declaration(columns={})],
        )
    # The same edit with the time column kept plans.
    assert plan(
        root,
        sql("fct_orders", INCREMENTAL + "-- kept\n"),
        declarations=[_declaration(columns={})],
    ).plan_id


def test_kept_partitions_are_checked_against_a_changed_role(tmp_path, monkeypatch):
    root = _repo(tmp_path, monkeypatch)
    apply(root, plan(root, declarations=[_declaration()]).plan_id)
    without = {"model": "fct_orders", "columns": {"loaded_at": {"role": "attribute"}}}
    with pytest.raises(DeclarationError, match="no column of it has role `time`"):
        plan(root, declarations=[without])
    kept = {"model": "fct_orders", "columns": {"loaded_at": {"description": "Load."}}}
    assert plan(root, declarations=[kept]).plan_id


_VERSIONED_YML = """\
version: 2
models:
  - name: fct_orders
    latest_version: 2
    config: {config}
    columns:
      - name: loaded_at
        config: {{meta: {{dex: {{role: time}}}}}}
    versions:
      - v: 1
        config: {v1}
      - v: 2
        config: {v2}
"""


def _versioned(tmp_path, monkeypatch, *, shared="{}", v1="{}", v2="{}"):
    pin_clock(monkeypatch)
    root = repo(tmp_path, {"fct_orders_v1": KEYED_ONLY, "fct_orders_v2": KEYED_ONLY})
    (root / "analytics" / "models" / "fct_orders.yml").write_text(
        _VERSIONED_YML.format(config=shared, v1=v1, v2=v2), encoding="utf-8"
    )
    return root


def test_a_versions_own_incremental_config_is_read(tmp_path, monkeypatch):
    root = _versioned(tmp_path, monkeypatch, v2="{materialized: incremental}")
    declared = {"model": "fct_orders.v2", "partitions": DAILY}
    assert plan(root, declarations=[declared]).plan_id
    with pytest.raises(DeclarationError, match=r"fct_orders\.v1.*`view`"):
        plan(root, declarations=[{"model": "fct_orders.v1", "partitions": DAILY}])


def test_a_shared_declaration_needs_every_version_incremental(tmp_path, monkeypatch):
    root = _versioned(tmp_path, monkeypatch, v2="{materialized: incremental}")
    with pytest.raises(DeclarationError, match=r"its version fct_orders\.v1"):
        plan(root, declarations=[{"model": "fct_orders", "partitions": DAILY}])
    shared = _versioned(
        tmp_path / "shared", monkeypatch, shared="{materialized: incremental}"
    )
    result = plan(shared, declarations=[{"model": "fct_orders", "partitions": DAILY}])
    assert result.plan_id
    apply(shared, result.plan_id)
    assert _schedule(shared).count("partitions: {grain: day") == 2


def test_a_column_name_on_two_lines_is_refused_as_the_schedule_refuses_it():
    with pytest.raises(DeclarationError, match="one line"):
        parse_declarations([_declaration({**DAILY, "column": "event\ntime"})])
    [ok] = parse_declarations([_declaration({**DAILY, "column": "event time"})])
    assert ok.partitions.column == "event time"


_PER_VERSION_YML = """\
version: 2
models:
  - name: fct_orders
    latest_version: 2
    config: {materialized: incremental}
    columns:
      - name: loaded_at
        config: {meta: {dex: {role: time}}}
    versions:
      - v: 1
      - v: 2
%s
"""


def _per_version(tmp_path, monkeypatch, v2_columns: str = "", v2_sql: str = ""):
    pin_clock(monkeypatch)
    root = repo(
        tmp_path, {"fct_orders_v1": KEYED_ONLY, "fct_orders_v2": v2_sql or KEYED_ONLY}
    )
    (root / "analytics" / "models" / "fct_orders.yml").write_text(
        _PER_VERSION_YML % v2_columns, encoding="utf-8"
    )
    return root


def test_a_version_that_overrides_the_time_role_is_refused(tmp_path, monkeypatch):
    overridden = (
        "        columns:\n"
        "          - name: loaded_at\n"
        "            config: {meta: {dex: {role: attribute}}}"
    )
    root = _per_version(tmp_path, monkeypatch, v2_columns=overridden)
    with pytest.raises(DeclarationError, match=r"its version fct_orders\.v2"):
        plan(root, declarations=[{"model": "fct_orders", "partitions": DAILY}])
    held = _per_version(tmp_path / "held", monkeypatch)
    assert plan(held, declarations=[{"model": "fct_orders", "partitions": DAILY}])


def test_a_version_that_does_not_output_the_column_is_refused(tmp_path, monkeypatch):
    narrowed = "select order_id from {{ source('shop', 'orders') }}\n"
    root = _per_version(tmp_path, monkeypatch, v2_sql=narrowed)
    with pytest.raises(DeclarationError, match=r"fct_orders\.v2.*'loaded_at'"):
        plan(root, declarations=[{"model": "fct_orders", "partitions": DAILY}])


# --- the relation macro a partitioned run reads (#1740) -------------------------------

MACRO = "dex_relations_exist"


def _macro_paths(result) -> list[str]:
    return [p for p in result.paths if p.endswith(f"{MACRO}.sql")]


def _shipped() -> str:
    from exmergo_dex_core.transform.scaffold import macro_edit

    return macro_edit(MACRO, "macros").new_content or ""


def test_the_plan_writing_partitions_writes_the_relations_macro(tmp_path, monkeypatch):
    root = _repo(tmp_path, monkeypatch)
    result = plan(root, declarations=[_declaration()])

    assert SCHEDULE in result.paths
    assert f"macros/{MACRO}.sql" in result.paths
    apply(root, result.plan_id)
    written = root / "analytics" / "macros" / f"{MACRO}.sql"
    assert written.read_text(encoding="utf-8") == _shipped()
    # Written once: the next plan finds it defined.
    again = plan(root, declarations=[{**_declaration(), "description": "Orders."}])
    assert _macro_paths(again) == []


def test_a_schedule_without_partitions_writes_no_relations_macro(tmp_path, monkeypatch):
    root = _repo(tmp_path, monkeypatch)
    result = plan(
        root,
        declarations=[
            {"model": "fct_orders", "columns": {"loaded_at": {"role": "time"}}}
        ],
    )
    assert SCHEDULE in result.paths
    assert _macro_paths(result) == []


def test_the_macro_under_another_file_name_is_not_written_again(tmp_path, monkeypatch):
    root = _repo(tmp_path, monkeypatch)
    folder = root / "analytics" / "macros" / "ops"
    folder.mkdir(parents=True)
    (folder / "relation_reads.sql").write_text(_shipped(), encoding="utf-8")

    result = plan(root, declarations=[_declaration()])

    assert _macro_paths(result) == []


def test_a_project_macro_of_the_name_is_left_as_it_is(tmp_path, monkeypatch):
    root = _repo(tmp_path, monkeypatch)
    folder = root / "analytics" / "macros"
    folder.mkdir(parents=True)
    own = "{% macro dex_relations_exist(unique_ids=[]) %}{% endmacro %}\n"
    (folder / f"{MACRO}.sql").write_text(own, encoding="utf-8")

    result = plan(root, declarations=[_declaration()])

    assert _macro_paths(result) == []
    apply(root, result.plan_id)
    assert (folder / f"{MACRO}.sql").read_text(encoding="utf-8") == own


# --- the shipped macro's edge cases on a partitioned plan (#1912) --------------------


def _macro_paths_edit(root, paths: str):
    from exmergo_dex_core.transform.plans import EditKind, PlanEdit

    project = root / "analytics" / "dbt_project.yml"
    return PlanEdit(
        path="dbt_project.yml",
        kind=EditKind.PROJECT_YML,
        new_content=project.read_text(encoding="utf-8") + f"macro-paths: {paths}\n",
    )


def _withheld(result) -> str:
    (warning,) = [w for w in result.warnings if MACRO in w and "left out" in w]
    return warning


def test_empty_macro_paths_withhold_the_macro_with_a_warning(tmp_path, monkeypatch):
    root = _repo(tmp_path, monkeypatch)
    project = root / "analytics" / "dbt_project.yml"
    project.write_text(
        project.read_text(encoding="utf-8") + "macro-paths: []\n",
        encoding="utf-8",
    )

    result = plan(root, declarations=[_declaration()])

    assert SCHEDULE in result.paths
    assert _macro_paths(result) == []
    warning = _withheld(result)
    assert "`macro-paths` is empty" in warning
    assert f"dex transform macro {MACRO}" in warning


def test_empty_macro_paths_with_a_defined_copy_change_nothing(tmp_path, monkeypatch):
    root = _repo(tmp_path, monkeypatch)
    project = root / "analytics" / "dbt_project.yml"
    project.write_text(
        project.read_text(encoding="utf-8") + "macro-paths: []\n",
        encoding="utf-8",
    )
    folder = root / "analytics" / "tests"
    folder.mkdir(parents=True)
    (folder / f"{MACRO}.sql").write_text(_shipped(), encoding="utf-8")

    result = plan(root, declarations=[_declaration()])

    assert SCHEDULE in result.paths
    assert _macro_paths(result) == []
    warning = _withheld(result)
    assert "`macro-paths` is empty" in warning


def test_a_plan_moving_macro_paths_withholds_the_macro(tmp_path, monkeypatch):
    root = _repo(tmp_path, monkeypatch)

    result = plan(
        root,
        _macro_paths_edit(root, '["custom_macros"]'),
        declarations=[_declaration()],
    )

    assert SCHEDULE in result.paths
    # Neither the folder dbt stops reading nor the one this plan cannot
    # write into yet.
    assert _macro_paths(result) == []
    warning = _withheld(result)
    assert "custom_macros" in warning
    assert f"dex transform macro {MACRO}" in warning


def test_a_plan_moving_macro_paths_away_from_a_copy_withholds_it(tmp_path, monkeypatch):
    root = _repo(tmp_path, monkeypatch)
    folder = root / "analytics" / "macros"
    folder.mkdir(parents=True)
    (folder / f"{MACRO}.sql").write_text(_shipped(), encoding="utf-8")

    result = plan(
        root,
        _macro_paths_edit(root, '["custom_macros"]'),
        declarations=[_declaration()],
    )

    assert _macro_paths(result) == []
    assert "custom_macros" in _withheld(result)


def test_a_plan_keeping_a_macro_path_writes_the_macro_there(tmp_path, monkeypatch):
    root = _repo(tmp_path, monkeypatch)

    result = plan(
        root,
        _macro_paths_edit(root, '["custom_macros", "macros"]'),
        declarations=[_declaration()],
    )

    assert f"macros/{MACRO}.sql" in result.paths
    assert not [w for w in result.warnings if MACRO in w]


def test_a_plan_deleting_the_macro_file_is_refused(tmp_path, monkeypatch):
    from exmergo_dex_core.edits import EditOp
    from exmergo_dex_core.transform.plans import EditKind, PlanEdit
    from exmergo_dex_core.transform.scaffold import ScaffoldError

    root = _repo(tmp_path, monkeypatch)
    folder = root / "analytics" / "macros"
    folder.mkdir(parents=True)
    (folder / f"{MACRO}.sql").write_text(_shipped(), encoding="utf-8")
    delete = PlanEdit(
        path=f"macros/{MACRO}.sql", kind=EditKind.MACRO_SQL, op=EditOp.DELETE
    )

    with pytest.raises(ScaffoldError, match=f"deletes macros/{MACRO}.sql"):
        plan(root, delete, declarations=[_declaration()])


def test_a_plan_deleting_one_copy_keeps_the_defined_macro(tmp_path, monkeypatch):
    from exmergo_dex_core.edits import EditOp
    from exmergo_dex_core.transform.plans import EditKind, PlanEdit

    root = _repo(tmp_path, monkeypatch)
    folder = root / "analytics" / "macros"
    (folder / "ops").mkdir(parents=True)
    (folder / f"{MACRO}.sql").write_text(_shipped(), encoding="utf-8")
    (folder / "ops" / "relation_reads.sql").write_text(_shipped(), encoding="utf-8")
    delete = PlanEdit(
        path=f"macros/{MACRO}.sql", kind=EditKind.MACRO_SQL, op=EditOp.DELETE
    )

    result = plan(root, delete, declarations=[_declaration()])

    # The delete stands as a delete, with no generated content merged into it,
    # and the surviving copy is the macro the partitioned run reads.
    (diff,) = [d for d in result.diffs if d["path"] == f"macros/{MACRO}.sql"]
    assert diff["op"] == "delete"
    assert not [w for w in result.warnings if MACRO in w]


# --- the macro beside a model SQL edit (#1740) ----------------------------------------

#: An incremental model with a watermark in its one ``is_incremental()``
#: branch, which the plan declaring ``partitions`` rewrites into the window
#: (#1739). The rewrite carries jinja control flow, so these plans are parsed.
WATERMARKED = (
    "{{ config(materialized='incremental', unique_key='order_id', "
    "incremental_strategy='delete+insert') }}\n"
    "select order_id, loaded_at, shipped_at from {{ source('shop', 'orders') }}\n"
    "{% if is_incremental() %}\n"
    "where loaded_at > (select max(loaded_at) from {{ this }})\n"
    "{% endif %}\n"
)


def _parsed_plan(monkeypatch, root, *edits, **kwargs):
    """A plan dbt parses, as a window rewrite needs: the model's control flow
    is checked by dbt's compile. The code location the plan would load (#1724)
    is not this fixture's: the load check, which reads nothing the macro's
    placement does, is not run."""

    pytest.importorskip("dbt.cli.main")
    from exmergo_dex_core import DexEngine
    from exmergo_dex_core.transform import commands

    monkeypatch.setattr(commands, "_check_code_location", lambda *a, **k: None)
    # dbt's compile runs on the dev target, which has to exist.
    duckdb = pytest.importorskip("duckdb")
    with duckdb.connect(str(root / "dev.duckdb")) as connection:
        connection.execute("create schema if not exists shop")
        connection.execute(
            "create table if not exists shop.orders "
            "(order_id integer, loaded_at timestamp, shipped_at timestamp)"
        )

    with DexEngine.from_repo(str(root)) as engine:
        return engine.plan("schedule", edits=list(edits), **kwargs)


def test_a_plan_editing_other_model_sql_withholds_the_macro(tmp_path, monkeypatch):
    from .schedule_helpers import sql

    root = _repo(tmp_path, monkeypatch)
    result = plan(
        root,
        sql("fct_orders", INCREMENTAL + "-- touched\n"),
        declarations=[_declaration()],
    )

    assert SCHEDULE in result.paths
    assert _macro_paths(result) == []
    (warning,) = [w for w in result.warnings if MACRO in w]
    assert "fct_orders" in warning
    assert f"dex transform macro {MACRO}" in warning


def test_a_window_rewrite_alone_keeps_the_macro(tmp_path, monkeypatch):
    root = _repo(tmp_path, monkeypatch, WATERMARKED)
    result = _parsed_plan(monkeypatch, root, declarations=[_declaration()])

    # The plan writes the window into the model's branch, and that edit alone
    # is no other model SQL edit.
    assert "models/fct_orders.sql" in result.paths
    assert f"macros/{MACRO}.sql" in result.paths
    assert not [w for w in result.warnings if MACRO in w]


def test_a_window_rewrite_beside_another_sql_edit_withholds_the_macro(
    tmp_path, monkeypatch
):
    from .schedule_helpers import sql

    pin_clock(monkeypatch)
    root = repo(tmp_path, {"fct_orders": WATERMARKED, "dim_x": TABLE})
    result = _parsed_plan(
        monkeypatch,
        root,
        sql("dim_x", TABLE + "-- touched\n"),
        declarations=[_declaration()],
    )

    assert "models/fct_orders.sql" in result.paths
    assert _macro_paths(result) == []
    (warning,) = [w for w in result.warnings if MACRO in w]
    assert "dim_x" in warning
    assert "fct_orders" not in warning


def test_a_plan_already_global_keeps_the_macro(tmp_path, monkeypatch):
    from exmergo_dex_core.transform.plans import EditKind, PlanEdit

    from .schedule_helpers import sql

    root = _repo(tmp_path, monkeypatch)
    project = root / "analytics" / "dbt_project.yml"
    result = plan(
        root,
        sql("fct_orders", INCREMENTAL + "-- touched\n"),
        PlanEdit(
            path="dbt_project.yml",
            kind=EditKind.PROJECT_YML,
            new_content=project.read_text(encoding="utf-8") + "vars: {a: 1}\n",
        ),
        declarations=[_declaration()],
    )

    assert f"macros/{MACRO}.sql" in result.paths


def test_a_macro_edit_under_a_path_the_plan_leaves_defines_nothing(
    tmp_path, monkeypatch
):
    from exmergo_dex_core.transform.plans import EditKind, PlanEdit

    root = _repo(tmp_path, monkeypatch)
    own = PlanEdit(
        path=f"macros/{MACRO}.sql", kind=EditKind.MACRO_SQL, new_content=_shipped()
    )
    result = plan(
        root,
        own,
        _macro_paths_edit(root, '["custom_macros"]'),
        declarations=[_declaration()],
    )
    assert "custom_macros" in _withheld(result)
