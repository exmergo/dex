"""The ``orchestration_yml`` edit kind, held where Dagster receives it (#1721).

``tests/transform/test_orchestration_yml.py`` and its hostile pairs show what the
kind admits, refuses and classifies. Each test here takes one setting the kind
accepts (an admitted path form, an allowlisted component type, an admitted
template form, the stale-file check, the plan-document carry), plans and applies
it through the kind into a copy of a built fixture, and shows its effect in the
code location Dagster loads from that copy. Opt-in, as every test in this folder
is, with ``DEX_TEST_ORCHESTRATION=1``.
"""

from __future__ import annotations

import shutil
from dataclasses import replace
from pathlib import Path

import pytest
import yaml

from exmergo_dex_core import DexEngine
from exmergo_dex_core.transform.classify import ArtifactClass, classify_content
from exmergo_dex_core.transform.plans import EditKind, PlanEdit, PlanError

from .fixture import (
    COMPONENT,
    DEPLOY_TARGET,
    ORCHESTRATION_DIR,
    ROOT_MODULE,
    SCHEDULE,
    SCHEDULE_TEXT,
    OrchestrationFixture,
    requires_orchestration,
)
from .harness import FixtureLoadError, load_definitions

pytestmark = requires_orchestration

ROME = "Europe/Rome"
UNOBSERVED = ("shop/order_items", "shop/orders")
DEFS_DIR = f"{ORCHESTRATION_DIR}/src/{ROOT_MODULE}/defs"
DEFS_YAML = f"{DEFS_DIR}/{COMPONENT}/defs.yaml"
SCHEDULE_PATH = f"{ORCHESTRATION_DIR}/{SCHEDULE}"


@pytest.fixture(autouse=True)
def _no_load_check(monkeypatch):
    """No load check here: what these tests hold is the edit kind as
    the component applies it, and each would otherwise pay a load of its own.
    The check, `dg check defs` on a copy of the tree the plan leaves (#1724),
    has its own tests in tests/orchestration/test_plan_load_check.py and
    tests/transform/test_plan_load_check.py."""

    from exmergo_dex_core.transform import orchestration_load_check

    monkeypatch.setattr(
        orchestration_load_check, "check_code_location", lambda *a, **k: None
    )


def _copy(fixture: OrchestrationFixture, into: Path) -> OrchestrationFixture:
    """A copy of a built fixture, the warehouse included, so the engine the kind
    plans with opens the same configuration the fixture committed."""

    root = into / "copy"
    shutil.copytree(fixture.root, root)
    return replace(fixture, root=root)


def _edit(path: str, content: str | None) -> PlanEdit:
    from exmergo_dex_core.edits import EditOp

    op = EditOp.UPSERT if content is not None else EditOp.DELETE
    return PlanEdit(
        path=path, new_content=content, op=op, kind=EditKind.ORCHESTRATION_YML
    )


def _plan_and_apply(fixture: OrchestrationFixture, *edits: PlanEdit):
    with DexEngine.from_repo(str(fixture.root)) as engine:
        plan_id = engine.plan("orchestration", edits=list(edits)).plan_id
        return engine.apply(plan_id)


def _declarative(content: str, path: str) -> None:
    assert (
        classify_content(content, path=path).artifact_class is ArtifactClass.DECLARATIVE
    )


def _defs(fixture: OrchestrationFixture) -> dict:
    return yaml.safe_load(fixture.defs_yaml.read_text(encoding="utf-8"))


def _dump(document: dict) -> str:
    return yaml.safe_dump(document, sort_keys=False)


def _specs(definitions) -> dict:
    return {
        spec.key.to_user_string(): spec
        for assets_def in definitions.assets
        for spec in assets_def.specs
    }


def _on_cron(cron: str):
    import dagster as dg

    unobserved = dg.AssetSelection.assets(
        *(dg.AssetKey.from_user_string(key) for key in UNOBSERVED)
    )
    return (
        dg.AutomationCondition.on_cron(cron, cron_timezone=ROME)
        & dg.AutomationCondition.all_deps_blocking_checks_passed()
    ).ignore(unobserved)


# --- the schedule file at the orchestration project's root --------------------------


def test_a_schedule_applied_through_the_kind_is_the_one_the_component_applies(
    built, tmp_path
):
    fixture = _copy(built("scheduled"), tmp_path)
    changed = SCHEDULE_TEXT.replace('cron: "0 5 * * *"', 'cron: "0 4 * * *"', 1)
    _declarative(changed, SCHEDULE_PATH)
    assert _plan_and_apply(fixture, _edit(SCHEDULE_PATH, changed)).written == [
        SCHEDULE_PATH
    ]
    specs = _specs(load_definitions(fixture))
    assert specs["stg_orders"].automation_condition == _on_cron("0 4 * * *")


def test_a_schedule_the_kind_refuses_never_reaches_the_component(built, tmp_path):
    fixture = _copy(built("scheduled"), tmp_path)
    templated = SCHEDULE_TEXT.replace('"0 5 * * *"', '"{{ env.DBT_CRON }}"', 1)
    with DexEngine.from_repo(str(fixture.root)) as engine, pytest.raises(PlanError):
        engine.plan("o", edits=[_edit(SCHEDULE_PATH, templated)])
    specs = _specs(load_definitions(fixture))
    assert specs["stg_orders"].automation_condition == _on_cron("0 5 * * *")


# --- a defs.yaml under src/<name>/defs/, at any depth, carried by a plan document ---


def test_a_defs_yaml_moved_deeper_by_a_plan_document_loads_from_there(built, tmp_path):
    """The Dex component, its ``project`` through ``{{ context.project_root }}``,
    moved one folder deeper in one plan, exported, and applied from the
    document: Dagster loads the component from its new place."""

    fixture = _copy(built("scheduled"), tmp_path)
    document = _defs(fixture)
    document["attributes"]["project"]["project_dir"] = (
        "{{ context.project_root }}/../dbt"
    )
    content = _dump(document)
    moved = f"{DEFS_DIR}/nested/{COMPONENT}/defs.yaml"
    _declarative(content, moved)
    with DexEngine.from_repo(str(fixture.root)) as engine:
        plan_id = engine.plan(
            "move", edits=[_edit(DEFS_YAML, None), _edit(moved, content)]
        ).plan_id
        exported = engine.export_plan(plan_id)
        result = engine.apply_plan_document(
            exported.plan, expect_digest=exported.digest
        )
    assert sorted(result.written) == sorted([DEFS_YAML, moved])
    assert not fixture.defs_yaml.exists()
    specs = _specs(load_definitions(fixture))
    assert specs["stg_orders"].automation_condition == _on_cron("0 5 * * *")


# --- each allowlisted component type --------------------------------------------------


def test_dagsters_dbt_component_written_through_the_kind_loads(built, tmp_path):
    fixture = _copy(built("clean"), tmp_path)
    document = _defs(fixture)
    assert document["type"] == "dagster_dbt.DbtProjectComponent"
    document["attributes"]["project"]["project_dir"] = (
        "{{ context.project_root }}/../dbt"
    )
    content = _dump(document)
    _declarative(content, DEFS_YAML)
    assert _plan_and_apply(fixture, _edit(DEFS_YAML, content)).written == [DEFS_YAML]
    assert "stg_orders" in _specs(load_definitions(fixture))


def test_a_type_off_the_allowlist_classifies_executable_and_dagster_runs_it(
    built, tmp_path
):
    """The other half: a ``type`` naming any other class is not declarative,
    because Dagster imports and runs it. Here it names a module that does not
    exist, so the load fails on the import itself."""

    fixture = _copy(built("clean"), tmp_path)
    document = _defs(fixture)
    document["type"] = "dex_hostile_absent.Component"
    content = _dump(document)
    assert (
        classify_content(content, path=DEFS_YAML).artifact_class
        is ArtifactClass.EXECUTABLE
    )
    _plan_and_apply(fixture, _edit(DEFS_YAML, content))
    with pytest.raises(FixtureLoadError, match="dex_hostile_absent"):
        load_definitions(fixture)


# --- an admitted environment template -------------------------------------------------


def test_an_env_template_the_kind_admits_is_rendered_into_the_component(
    built, tmp_path, monkeypatch
):
    """``{{ env.DBT_TARGET }}`` in ``target`` reaches the component as the
    variable's value: ``prod`` loads, and ``dev``, Dex's own dev target, is
    refused by the component, which only the rendered value can tell it."""

    fixture = _copy(built("scheduled"), tmp_path)
    document = _defs(fixture)
    document["attributes"]["target"] = "{{ env.DBT_TARGET }}"
    content = _dump(document)
    _declarative(content, DEFS_YAML)
    _plan_and_apply(fixture, _edit(DEFS_YAML, content))

    monkeypatch.setenv("DBT_TARGET", "dev")
    with pytest.raises(FixtureLoadError, match="is the dev target Dex builds into"):
        load_definitions(fixture)
    monkeypatch.setenv("DBT_TARGET", DEPLOY_TARGET)
    assert "stg_orders" in _specs(load_definitions(fixture))


def test_a_dex_env_template_the_kind_admits_is_rendered_into_the_component(
    built, tmp_path, monkeypatch
):
    """The other admitted prefix, ``DEX_``, the same way: its value is the
    component's target."""

    fixture = _copy(built("scheduled"), tmp_path)
    document = _defs(fixture)
    document["attributes"]["target"] = "{{ env.DEX_DEPLOY_TARGET }}"
    content = _dump(document)
    _declarative(content, DEFS_YAML)
    _plan_and_apply(fixture, _edit(DEFS_YAML, content))
    monkeypatch.setenv("DEX_DEPLOY_TARGET", DEPLOY_TARGET)
    assert "stg_orders" in _specs(load_definitions(fixture))


# --- the stale-file check -------------------------------------------------------------


def test_a_hand_edit_after_planning_is_what_dagster_loads(built, tmp_path):
    fixture = _copy(built("scheduled"), tmp_path)
    planned = SCHEDULE_TEXT.replace('cron: "0 5 * * *"', 'cron: "0 4 * * *"', 1)
    hand = SCHEDULE_TEXT.replace('cron: "0 5 * * *"', 'cron: "0 3 * * *"', 1)
    with DexEngine.from_repo(str(fixture.root)) as engine:
        plan_id = engine.plan("o", edits=[_edit(SCHEDULE_PATH, planned)]).plan_id
        fixture.schedule.write_text(hand, encoding="utf-8", newline="\n")
        result = engine.apply(plan_id)
    assert result.written == []
    assert [c["path"] for c in result.conflicts] == [SCHEDULE_PATH]
    specs = _specs(load_definitions(fixture))
    assert specs["stg_orders"].automation_condition == _on_cron("0 3 * * *")
