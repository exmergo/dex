"""The schedule derived from the project as the plan leaves it (#1826).

The pre-edit manifest describes the project before the plan. Each case below is
one the plan supersedes (a path family dropped or added, a model enabled or
made a table, a source's identifier changed, a model versioned under a
hand-kept entry), run with and without a manifest on disk: in each the schedule
the plan writes names only the models the post-edit project builds, once each,
as the Dex component requires to load it.
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from exmergo_dex_core.edits import EditOp
from exmergo_dex_core.orchestration_schedule import load_schedule
from exmergo_dex_core.transform import orchestration_schedule_plan as osp
from exmergo_dex_core.transform.plans import EditKind, PlanEdit

from .schedule_helpers import SCHEDULE, apply, pin_clock, plan, repo, schedule_text

PROJECT = 'name: t\nversion: "1.0.0"\nprofile: t\nmodel-paths: {paths}\n'


def _manifest(root: Path, models: dict[str, dict], disabled: dict | None = None):
    """A compiled manifest of the project before the plan, at the path dbt
    writes it: each model with its config, the disabled ones apart."""

    nodes = {
        f"model.t.{name}": {
            "resource_type": "model",
            "name": name,
            "package_name": "t",
            "config": {"materialized": "view", "enabled": True, **config},
        }
        for name, config in models.items()
    }
    document = {
        "metadata": {"dbt_schema_version": "v12"},
        "nodes": nodes,
        "sources": {},
        "disabled": {
            f"model.t.{name}": [
                {"resource_type": "model", "name": name, "package_name": "t"}
            ]
            for name in disabled or {}
        },
    }
    target = root / "analytics" / "target"
    target.mkdir(exist_ok=True)
    (target / "manifest.json").write_text(json.dumps(document), encoding="utf-8")


def _models(root: Path) -> set[str]:
    return {
        e.name for e in load_schedule(schedule_text(root)).entries if e.kind == "model"
    }


def _project(paths: str) -> PlanEdit:
    return PlanEdit(
        path="dbt_project.yml",
        kind=EditKind.PROJECT_YML,
        new_content=PROJECT.format(paths=paths),
    )


def _sql(path: str, content: str) -> PlanEdit:
    return PlanEdit(path=path, kind=EditKind.MODEL_SQL, new_content=content)


# --- model paths ------------------------------------------------------------------


def _two_folders(tmp_path: Path, monkeypatch, manifest: bool) -> Path:
    pin_clock(monkeypatch)
    root = repo(tmp_path, {"fct_a": "select 1 as id\n"})
    project = root / "analytics"
    (project / "staging").mkdir()
    (project / "staging" / "stg_b.sql").write_text("select 2 as id\n", "utf-8")
    (project / "dbt_project.yml").write_text(
        PROJECT.format(paths='["models", "staging"]'), encoding="utf-8"
    )
    if manifest:
        _manifest(root, {"fct_a": {}, "stg_b": {}})
    apply(root, plan(root, _sql("models/fct_a.sql", "select 3 as id\n")).plan_id)
    assert _models(root) == {"fct_a", "stg_b"}
    return root


@pytest.mark.parametrize("manifest", [False, True])
def test_a_dropped_model_path_takes_its_models_out_of_the_schedule(
    tmp_path, monkeypatch, manifest
):
    root = _two_folders(tmp_path, monkeypatch, manifest)

    apply(root, plan(root, _project('["models"]')).plan_id)

    assert _models(root) == {"fct_a"}


@pytest.mark.parametrize("manifest", [False, True])
def test_an_added_model_path_brings_its_models_into_the_schedule(
    tmp_path, monkeypatch, manifest
):
    pin_clock(monkeypatch)
    root = repo(tmp_path, {"fct_a": "select 1 as id\n"})
    (root / "analytics" / "extra").mkdir()
    (root / "analytics" / "extra" / "stg_c.sql").write_text("select 2\n", "utf-8")
    if manifest:
        _manifest(root, {"fct_a": {}})

    apply(root, plan(root, _project('["models", "extra"]')).plan_id)

    assert _models(root) == {"fct_a", "stg_c"}


def test_a_project_edit_leaving_paths_and_models_alone_keeps_the_manifests_word(
    tmp_path, monkeypatch
):
    pin_clock(monkeypatch)
    root = repo(
        tmp_path,
        {"fct_a": "select 1 as id\n", "stg_b": "select 2 as id\n"},
    )
    # The manifest alone knows stg_b is disabled (say, by a macro's config).
    _manifest(root, {"fct_a": {}}, disabled={"stg_b": {}})
    vars_only = PROJECT.format(paths='["models"]') + "vars:\n  x: 1\n"
    edit = PlanEdit(
        path="dbt_project.yml", kind=EditKind.PROJECT_YML, new_content=vars_only
    )

    apply(root, plan(root, edit).plan_id)

    assert _models(root) == {"fct_a"}


# --- config the plan restates -------------------------------------------------------


@pytest.mark.parametrize("manifest", [False, True])
def test_a_model_the_plan_enables_gets_an_entry(tmp_path, monkeypatch, manifest):
    pin_clock(monkeypatch)
    off = "{{ config(enabled=false) }}\nselect 2 as id\n"
    root = repo(tmp_path, {"fct_a": "select 1 as id\n", "stg_b": off})
    if manifest:
        _manifest(root, {"fct_a": {}}, disabled={"stg_b": {}})

    on = "{{ config(enabled=true) }}\nselect 2 as id\n"
    apply(root, plan(root, _sql("models/stg_b.sql", on)).plan_id)

    assert _models(root) == {"fct_a", "stg_b"}


@pytest.mark.parametrize("manifest", [False, True])
def test_an_ephemeral_model_made_a_table_gets_an_entry(tmp_path, monkeypatch, manifest):
    pin_clock(monkeypatch)
    ephemeral = "{{ config(materialized='ephemeral') }}\nselect 2 as id\n"
    root = repo(tmp_path, {"fct_a": "select 1 as id\n", "stg_b": ephemeral})
    if manifest:
        _manifest(root, {"fct_a": {}, "stg_b": {"materialized": "ephemeral"}})

    table = "{{ config(materialized='table') }}\nselect 2 as id\n"
    apply(root, plan(root, _sql("models/stg_b.sql", table)).plan_id)

    assert _models(root) == {"fct_a", "stg_b"}


def test_an_unedited_model_keeps_the_manifests_ephemeral(tmp_path, monkeypatch):
    pin_clock(monkeypatch)
    root = repo(tmp_path, {"fct_a": "select 1 as id\n", "stg_b": "select 2\n"})
    # Made ephemeral where only dbt sees it; the plan edits another model.
    _manifest(root, {"fct_a": {}, "stg_b": {"materialized": "ephemeral"}})

    apply(root, plan(root, _sql("models/fct_a.sql", "select 3 as id\n")).plan_id)

    assert _models(root) == {"fct_a"}


# --- a source's relation ------------------------------------------------------------


def _source_files(identifier: str | None, database: str | None = None) -> dict:
    table = "      - name: orders\n        loaded_at_field: loaded_at\n"
    if identifier is not None:
        table += f"        identifier: {identifier}\n"
    head = "version: 2\nsources:\n  - name: shop\n"
    if database is not None:
        head += f"    database: {database}\n    schema: shop\n"
    return {"models/sources.yml": head + "    tables:\n" + table}


def _manifest_relation(relation: str) -> dict:
    return {
        "sources": {
            "source.t.shop.orders": {
                "source_name": "shop",
                "name": "orders",
                "relation_name": relation,
            }
        }
    }


def test_a_source_keeping_its_table_keeps_the_manifests_relation():
    sources = osp._sources(
        _source_files(None), _manifest_relation('"wh"."shop"."orders"'), None, []
    )
    # Quoting included (#1848): a quoted part's case is its identity, and the
    # probe price is what unquotes it for the catalog.
    assert sources["shop.orders"].relation == '"wh"."shop"."orders"'


def test_a_source_whose_identifier_changed_is_read_from_its_yaml():
    manifest = _manifest_relation('"wh"."shop"."orders"')

    # No database in the YAML: the relation is unknown, never the old table's.
    unknown = osp._sources(_source_files("orders_v2"), manifest, None, [])
    assert unknown["shop.orders"].relation is None
    stated = osp._sources(_source_files("orders_v2", database="wh"), manifest, None, [])
    assert stated["shop.orders"].relation == "wh.shop.orders_v2"
    # And with no manifest, as before.
    assert (
        osp._sources(_source_files("orders_v2"), None, None, [])["shop.orders"].relation
        is None
    )


def test_a_source_whose_schema_changed_is_read_from_its_yaml():
    manifest = _manifest_relation("wh.raw.orders")
    sources = osp._sources(_source_files(None, database="wh"), manifest, None, [])
    assert sources["shop.orders"].relation == "wh.shop.orders"


# --- a model versioned under a hand-kept entry ---------------------------------------

VERSIONS = """\
version: 2
models:
  - name: orders
    latest_version: 2
    versions:
      - v: 1
      - v: 2
"""


@pytest.mark.parametrize("manifest", [False, True])
def test_a_hand_kept_entry_stands_for_the_version_its_name_builds(
    tmp_path, monkeypatch, manifest
):
    pin_clock(monkeypatch)
    root = repo(tmp_path, {"orders": "select 1 as id\n"})
    if manifest:
        _manifest(root, {"orders": {}})
    apply(root, plan(root, _sql("models/orders.sql", "select 2 as id\n")).plan_id)
    text = schedule_text(root)
    edited = text.replace('cron: "0 5 * * *"', 'cron: "30 4 * * *"', 1)
    assert edited != text
    (root / SCHEDULE).write_text(edited, encoding="utf-8", newline="\n")

    result = plan(
        root,
        PlanEdit(path="models/orders.sql", op=EditOp.DELETE, kind=EditKind.MODEL_SQL),
        _sql("models/orders_v1.sql", "select 1 as id\n"),
        _sql("models/orders_v2.sql", "select 2 as id\n"),
        PlanEdit(
            path="models/orders.yml", kind=EditKind.SCHEMA_YML, new_content=VERSIONS
        ),
    )
    (divergence,) = [
        d
        for d in result.data()["orchestration"]["divergences"]
        if d["name"] == "orders"
    ]
    assert divergence["stands_for"] == "orders.v2"
    apply(root, result.plan_id)

    # The hand edit stands for v2; v1 is derived; no second entry for v2.
    assert _models(root) == {"orders", "orders.v1"}
    assert 'cron: "30 4 * * *"' in schedule_text(root)


def test_an_entry_dex_wrote_moves_to_the_version(tmp_path, monkeypatch):
    pin_clock(monkeypatch)
    root = repo(tmp_path, {"orders": "select 1 as id\n"})
    apply(root, plan(root, _sql("models/orders.sql", "select 2 as id\n")).plan_id)

    apply(
        root,
        plan(
            root,
            PlanEdit(
                path="models/orders.sql", op=EditOp.DELETE, kind=EditKind.MODEL_SQL
            ),
            _sql("models/orders_v1.sql", "select 1 as id\n"),
            _sql("models/orders_v2.sql", "select 2 as id\n"),
            PlanEdit(
                path="models/orders.yml",
                kind=EditKind.SCHEMA_YML,
                new_content=VERSIONS,
            ),
        ).plan_id,
    )

    assert _models(root) == {"orders.v1", "orders.v2"}


# --- review follow-ups ------------------------------------------------------------


def test_a_seed_folder_made_a_model_folder_brings_its_models_in(tmp_path, monkeypatch):
    pin_clock(monkeypatch)
    root = repo(tmp_path, {"fct_a": "select 1 as id\n"})
    project = root / "analytics"
    (project / "seeds").mkdir()
    (project / "seeds" / "stg_c.sql").write_text("select 2 as id\n", "utf-8")
    (project / "dbt_project.yml").write_text(
        PROJECT.format(paths='["models"]') + 'seed-paths: ["seeds"]\n', "utf-8"
    )
    edit = PlanEdit(
        path="dbt_project.yml",
        kind=EditKind.PROJECT_YML,
        new_content=PROJECT.format(paths='["models", "seeds"]')
        + 'seed-paths: ["data"]\n',
    )

    apply(root, plan(root, edit).plan_id)

    assert _models(root) == {"fct_a", "stg_c"}


@pytest.mark.parametrize(
    "layout",
    [
        "version: 2\nmodels: [{{name: stg_b, config: {{enabled: {on}}}}}]\n",
        "version: 2\nmodels:\n  - name: stg_b  # the roster\n"
        "    config:\n      enabled: {on}\n",
    ],
)
def test_a_model_enabled_in_yaml_of_any_layout_gets_an_entry(
    tmp_path, monkeypatch, layout
):
    pin_clock(monkeypatch)
    root = repo(tmp_path, {"fct_a": "select 1 as id\n", "stg_b": "select 2 as id\n"})
    (root / "analytics" / "models" / "props.yml").write_text(
        layout.format(on="false"), "utf-8"
    )
    _manifest(root, {"fct_a": {}}, disabled={"stg_b": {}})
    edit = PlanEdit(
        path="models/props.yml",
        kind=EditKind.SCHEMA_YML,
        new_content=layout.format(on="true"),
    )

    apply(root, plan(root, edit).plan_id)

    assert _models(root) == {"fct_a", "stg_b"}


def test_a_source_whose_schema_was_dropped_reads_the_source_name():
    # `schema: raw` removed: dbt reads the schema as the source's name.
    files = {
        "models/sources.yml": "version: 2\nsources:\n  - name: shop\n"
        "    database: wh\n    tables:\n      - name: orders\n"
    }
    sources = osp._sources(files, _manifest_relation("wh.raw.orders"), None, [])
    assert sources["shop.orders"].relation == "wh.shop.orders"


def test_a_root_model_path_keeps_its_models_when_another_path_changes(
    tmp_path, monkeypatch
):
    pin_clock(monkeypatch)
    root = repo(tmp_path, {})
    project = root / "analytics"
    (project / "a.sql").write_text("select 1 as id\n", "utf-8")
    (project / "dbt_project.yml").write_text(PROJECT.format(paths='["."]'), "utf-8")
    apply(root, plan(root, _sql("a.sql", "select 2 as id\n")).plan_id)
    assert _models(root) == {"a"}

    edit = PlanEdit(
        path="dbt_project.yml",
        kind=EditKind.PROJECT_YML,
        new_content=PROJECT.format(paths='["."]') + 'macro-paths: ["macros2"]\n',
    )
    apply(root, plan(root, edit).plan_id)

    assert _models(root) == {"a"}


@pytest.mark.parametrize(
    ("config", "setting"),
    [
        ("{{ config({'enabled': false}) }}", "disabled"),
        ("{{ config({'materialized': 'ephemeral'}) }}", "ephemeral"),
    ],
)
def test_a_dictionary_config_keeps_a_model_out_when_its_select_is_edited(
    tmp_path, monkeypatch, config, setting
):
    pin_clock(monkeypatch)
    root = repo(
        tmp_path, {"fct_a": "select 1 as id\n", "stg_b": f"{config}\nselect 2 as id\n"}
    )
    if setting == "disabled":
        _manifest(root, {"fct_a": {}}, disabled={"stg_b": {}})
    else:
        _manifest(root, {"fct_a": {}, "stg_b": {"materialized": "ephemeral"}})

    edited = _sql("models/stg_b.sql", f"{config}\nselect 3 as id\n")
    apply(root, plan(root, edited).plan_id)

    assert _models(root) == {"fct_a"}


@pytest.mark.parametrize(
    "nested", ["{'enabled': false}", "{'materialized': 'ephemeral'}"]
)
def test_a_setting_nested_in_meta_is_not_the_models_config(
    tmp_path, monkeypatch, nested
):
    pin_clock(monkeypatch)
    # `~` is Jinja, not Python: the reader falls back from parsing the call.
    config = f"{{{{ config({{'meta': {nested}, 'alias': 'a' ~ 'b'}}) }}}}"
    root = repo(
        tmp_path, {"fct_a": "select 1 as id\n", "stg_b": f"{config}\nselect 2 as id\n"}
    )
    _manifest(root, {"fct_a": {}, "stg_b": {}})

    edited = _sql("models/stg_b.sql", f"{config}\nselect 3 as id\n")
    apply(root, plan(root, edited).plan_id)

    assert _models(root) == {"fct_a", "stg_b"}


def test_a_top_level_setting_beside_jinja_is_still_read():
    from exmergo_dex_core.transform.materialization import call_value

    assert call_value("{'enabled': false, 'alias': 'a' ~ 'b'}", "enabled") == (
        True,
        "false",
    )
    assert call_value("enabled=false, alias='a' ~ 'b'", "enabled") == (True, "false")
    escaped = "{'meta': {'note': 'a\\'b' ~ 'c'}, 'enabled': false}"
    assert call_value(escaped, "enabled") == (True, "false")
    assert call_value(
        "{'meta': {'enabled': false}, 'alias': 'a' ~ 'b'}", "enabled"
    ) == (
        False,
        None,
    )
