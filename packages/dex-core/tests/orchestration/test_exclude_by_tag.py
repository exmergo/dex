"""A materialization excludes the held-out tests by tag, and keeps them excluded
over 200 dbt resources (#1886), through real Dagster and real dbt.

Opt-in with ``DEX_TEST_ORCHESTRATION=1``, which the fixture's CI job sets. Each
acceptance is a pair: a case built to break the guarantee, which must fail,
and one built to hold it, which must pass.

In a subsetted run whose selection holds more than 200 resources,
``dagster-dbt`` folds the runtime ``--exclude`` into a generated YAML selector,
one entry per whitespace-separated item, where dbt reads a comma as part of one
value. ``main``'s per-test selector (``fqn:...,resource_type:test``) then
excludes nothing; ``tag:dex_scheduled tag:dex_monitor`` reads the same either
way. The branch is reached here by lowering
``dagster_dbt.asset_utils._SELECTION_ARGS_THRESHOLD``, and recognised by the
warning ``dagster-dbt`` logs through ``dagster.builtin``.

What ran is read from what dbt and Dagster did, never from Dex's objects: the
nodes dbt's own ``run_results.json`` lists for the run, and the checks Dagster
recorded for it (``ASSET_CHECK_EVALUATION``).
"""

from __future__ import annotations

import json
import logging
import os
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import replace
from pathlib import Path

import pytest
import yaml

from exmergo_dex_core.check_cadence import TAG_EXCLUDE
from exmergo_dex_core.demo.project import PROJECT_NAME
from exmergo_dex_core.transform import orchestration_load_check as olc
from exmergo_dex_core.transform.plans import EditKind, PlanEdit

from .fixture import (
    BOTH_CADENCES,
    CHILD_MODEL,
    CHILD_TEST,
    DISABLED,
    EVERY_RUN_TEST,
    GRAPH,
    MARKER_ONLY,
    MONITOR_AT_ERROR,
    MONITOR_STAND_IN,
    SCHEDULED_FAILS,
    SCHEDULED_PASSES,
    SCHEDULED_WARNS,
    SINGULAR_SCHEDULED,
    SOURCE_SCHEDULED,
    STAGING_YML,
    TAG_ONLY,
    UNIT_SCHEDULED,
    OrchestrationFixture,
    requires_orchestration,
)
from .harness import load_definitions, materialize, nodes_run, run_results

pytestmark = requires_orchestration

PARENT = "stg_order_items"
#: A second staging model, in the same properties file as the parent.
SIBLING = "stg_orders"
#: #1882's pair: one name, two tests in one folder, so one fully qualified
#: name. The one on the parent is held out and fails; the one on the sibling
#: runs every time and passes.
TWIN = "twin_audit"
#: Tagged ``DEX_SCHEDULED``: Dex does not hold it out, and dbt's ``tag:``
#: reaches it only where it folds case (Windows).
UPPER = "upper_cadence"
#: The held-out tests the tag exclude reaches on the parent.
TAGGED_HELD = {
    SCHEDULED_FAILS,
    SCHEDULED_PASSES,
    SCHEDULED_WARNS,
    MONITOR_STAND_IN,
    TAG_ONLY,
    MONITOR_AT_ERROR,
}
#: The parent's tests every materialization runs, on both forms.
EVERY_RUN = {EVERY_RUN_TEST, "not_null_stg_order_items_order_item_id"}
#: The generated-selector branch's warning, as dagster-dbt 0.29 words it.
FOLDED = "exceeds threshold"


def _copy(fixture: OrchestrationFixture, into: Path) -> OrchestrationFixture:
    import shutil

    root = into / "copy"
    shutil.copytree(fixture.root, root, ignore=shutil.ignore_patterns("*.duckdb*"))
    return replace(fixture, root=root)


def _name(unique_id: str) -> str:
    parts = unique_id.split(".")
    return parts[-1] if unique_id.startswith("unit_test.") else parts[2]


def _names(nodes) -> set[str]:
    return {_name(unique_id) for unique_id in nodes}


def _tests_run(nodes) -> list[str]:
    """Each test dbt ran, by name: a name twice where two tests share it."""

    return sorted(
        _name(u) for u in nodes if u.startswith("test.") or u.startswith("unit_test.")
    )


def _split(fixture: OrchestrationFixture) -> dict:
    graph = json.loads((fixture.orchestration_dir / GRAPH).read_text(encoding="utf-8"))
    return graph["scheduled_checks"]


def _always(name: str, *, fail: bool, **config) -> dict:
    return {"always": {"name": name, "arguments": {"fail": fail}, "config": config}}


def _edit_yaml(path: Path, change) -> None:
    document = yaml.safe_load(path.read_text(encoding="utf-8"))
    change(document)
    path.write_text("version: 2\n\n" + yaml.safe_dump(document), encoding="utf-8")


def _add_twins(fixture: OrchestrationFixture) -> None:
    def change(document: dict) -> None:
        by_name = {m["name"]: m for m in document["models"]}
        by_name[PARENT]["data_tests"].append(
            _always(TWIN, fail=True, tags=["dex_scheduled"])
        )
        by_name[PARENT]["data_tests"].append(
            _always(UPPER, fail=False, tags=["DEX_SCHEDULED"])
        )
        by_name[SIBLING].setdefault("data_tests", []).append(_always(TWIN, fail=False))

    _edit_yaml(fixture.dbt_dir / STAGING_YML, change)


def _untag_child(fixture: OrchestrationFixture) -> None:
    def change(document: dict) -> None:
        (model,) = document["models"]
        model["config"].pop("tags")

    _edit_yaml(fixture.dbt_dir / "models" / "marts" / f"_{CHILD_MODEL}.yml", change)


@pytest.fixture(scope="module")
def by_tag(built, tmp_path_factory):
    """The cadenced fixture with ``order_item_lines`` untagged, so no node but a
    test carries a held-out tag, and #1882's twins and a case variant added."""

    fixture = _copy(built("cadenced"), tmp_path_factory.mktemp("by-tag"))
    _untag_child(fixture)
    _add_twins(fixture)
    return fixture, load_definitions(fixture)


@pytest.fixture(scope="module")
def per_test(built, tmp_path_factory):
    """The cadenced fixture as built, with #1882's twins added:
    ``order_item_lines`` carries ``dex_scheduled``, so the component keeps the
    per-test selectors."""

    fixture = _copy(built("cadenced"), tmp_path_factory.mktemp("per-test"))
    _add_twins(fixture)
    return fixture, load_definitions(fixture)


@contextmanager
def _folding(threshold: int | None) -> Iterator[list[str]]:
    """The generated-selector branch taken where ``threshold`` is given (any
    subset over it folds), and dagster-dbt's warnings on ``dagster.builtin``
    collected, as it logs through ``get_dagster_logger()``."""

    from dagster_dbt import asset_utils

    held = asset_utils._SELECTION_ARGS_THRESHOLD
    if threshold is not None:
        asset_utils._SELECTION_ARGS_THRESHOLD = threshold
    seen: list[str] = []

    class _Keep(logging.Handler):
        def emit(self, record: logging.LogRecord) -> None:
            seen.append(record.getMessage())

    handler = _Keep(level=logging.WARNING)
    logger = logging.getLogger("dagster.builtin")
    logger.addHandler(handler)
    try:
        yield seen
    finally:
        logger.removeHandler(handler)
        asset_utils._SELECTION_ARGS_THRESHOLD = held


def _materialize(fixture, definitions, select, threshold=None):
    """What dbt ran for one materialization of ``select``, the run, and
    whether dagster-dbt took the generated-selector branch."""

    before = run_results(fixture.root)
    with _folding(threshold) as seen:
        run = materialize(definitions, select)
    folded = any(FOLDED in line for line in seen)
    return nodes_run(fixture.root, before), run, folded


# --- the form the component chooses ----------------------------------------------


def test_with_no_tagged_node_the_component_excludes_by_tag(by_tag, per_test):
    fixture, _ = by_tag
    split = _split(fixture)
    assert split["exclude"] == {"form": "tag", "items": list(TAG_EXCLUDE)}
    kinds = {_name(c["unique_id"]): c["kind"] for c in split["cases"]}
    assert kinds[BOTH_CADENCES] == "both_cadences"
    assert kinds[MARKER_ONLY] == "marker_without_tag"
    assert {kinds[n] for n in (UNIT_SCHEDULED, SINGULAR_SCHEDULED)} == {"not_a_check"}
    # A source test is a check on its source's asset by default (#1756), so
    # the tagged one is held out, not a case.
    assert SOURCE_SCHEDULED not in kinds
    assert SOURCE_SCHEDULED in {_name(h["unique_id"]) for h in split["held_out"]}
    assert kinds[UPPER] == "case_variant"
    assert CHILD_MODEL not in kinds
    # A disabled held-out test is no case and in no list.
    assert DISABLED not in json.dumps(split)
    # The pair: a tagged model keeps the per-test selectors, and is named.
    fixture, _ = per_test
    split = _split(fixture)
    assert split["exclude"]["form"] == "per_test"
    assert all("," in item for item in split["exclude"]["items"])
    tagged = [c for c in split["cases"] if c["kind"] == "tagged_node"]
    assert [c["unique_id"] for c in tagged] == [f"model.{PROJECT_NAME}.{CHILD_MODEL}"]


# --- over the threshold, and below it -----------------------------------------------


@pytest.mark.parametrize("threshold", [None, 0])
def test_a_materialization_by_tag_runs_no_held_out_test_over_or_under_200(
    by_tag, threshold
):
    fixture, definitions = by_tag
    ran, run, folded = _materialize(fixture, definitions, [PARENT, SIBLING], threshold)
    assert folded is (threshold is not None)
    assert PARENT in _names(ran)
    tests = _tests_run(ran)
    assert not set(tests) & TAGGED_HELD
    assert not {c.check for c in run.checks} & TAGGED_HELD
    assert set(tests) >= EVERY_RUN
    # #1882's pair: the held-out twin is left out, its every-run twin runs.
    assert tests.count(TWIN) == 1
    (twin,) = (c for c in run.checks if c.check == TWIN)
    assert twin.asset == SIBLING and twin.passed
    # Each standing case moves as the changelog says: a test with both
    # cadence tags is excluded, a monitor with the marker alone runs.
    assert BOTH_CADENCES not in tests
    assert MARKER_ONLY in tests
    # A case variant is excluded where dbt folds case, and runs elsewhere.
    assert (UPPER in tests) is (os.path.normcase("A") != "a")


def test_the_per_test_form_over_200_still_runs_them_as_main_does(per_test):
    """The pair: where a tagged model keeps the per-test selectors, a run over
    the threshold folds them into the generated selector, dbt reads each comma
    item as one value matching nothing, and the held-out tests run, as on
    ``main``. The plan notes that node; the body says so."""

    fixture, definitions = per_test
    ran, _, folded = _materialize(fixture, definitions, [PARENT], 0)
    assert folded
    assert set(_tests_run(ran)) & TAGGED_HELD
    # Below the threshold the same form excludes them, as today.
    ran, _, folded = _materialize(fixture, definitions, [PARENT])
    assert not folded
    assert not set(_tests_run(ran)) & TAGGED_HELD


def test_the_twins_on_the_per_test_form_leave_the_held_out_one_in(per_test):
    """#1882's pair on ``main``'s form: no selector reaches the held-out twin
    alone, so it is left in the materialization, as #1878 left it."""

    fixture, definitions = per_test
    ran, _, _ = _materialize(fixture, definitions, [PARENT, SIBLING])
    assert _tests_run(ran).count(TWIN) == 2


# --- a tagged model keeps building ------------------------------------------------


def test_a_tagged_model_builds_with_its_own_tests_over_200(per_test):
    fixture, definitions = per_test
    materialize(definitions, [PARENT])
    ran, run, _ = _materialize(fixture, definitions, [CHILD_MODEL], 0)
    assert {CHILD_MODEL, CHILD_TEST} <= _names(ran)
    assert CHILD_MODEL in run.materialized


def test_the_tag_exclude_on_a_tagged_model_would_drop_it_and_its_tests(
    per_test, monkeypatch, tmp_path
):
    """The pair: why the per-test form stays. Forced to exclude by tag, the
    model carrying ``dex_scheduled`` is left out of its own materialization,
    with its untagged test, by dbt's eager indirect selection."""

    from exmergo_dex_core.dagster import ejected

    fixture = _copy(per_test[0], tmp_path)
    monkeypatch.setattr(ejected, "exclude_by_tag", lambda cases, fold: True)
    definitions = load_definitions(fixture, refresh=False)
    assert _split(fixture)["exclude"]["form"] == "tag"
    materialize(definitions, [PARENT])
    ran, run, _ = _materialize(fixture, definitions, [CHILD_MODEL])
    assert not {CHILD_MODEL, CHILD_TEST} & _names(ran)
    assert CHILD_MODEL not in run.materialized


# --- the comma, as dbt parses a generated selector ------------------------------------


def test_dbt_reads_each_tag_item_as_one_criterion_and_a_comma_item_as_one_value():
    """dbt's own parser over the selector shape dagster-dbt writes: each tag
    item is a ``tag`` criterion of its exact value; ``main``'s per-test item is
    one ``fqn`` criterion whose value holds the comma, so it matches nothing."""

    from argparse import Namespace

    from dbt import flags
    from dbt.graph.cli import parse_from_definition

    def excluded(items: list[str]) -> list:
        spec = parse_from_definition({"union": ["fqn:*", {"exclude": items}]}, True)
        # union minus exclude: the second component is what is excluded.
        return _criteria(spec.components[1])

    held = flags.get_flags()
    flags.set_flags(Namespace(INDIRECT_SELECTION="eager"))
    try:
        found = excluded(list(TAG_EXCLUDE))
        (planted,) = excluded(["fqn:shop.staging.audi[t],resource_type:test"])
    finally:
        flags.set_flags(held)
    assert [(str(c.method), c.value) for c in found] == [
        ("tag", "dex_scheduled"),
        ("tag", "dex_monitor"),
    ]
    assert str(planted.method) == "fqn" and "," in planted.value


def _criteria(spec) -> list:
    if hasattr(spec, "components"):
        return [c for part in spec.components for c in _criteria(part)]
    return [spec]


# --- the ejected location -------------------------------------------------------------


def test_an_ejected_location_excludes_by_tag_over_200(by_tag, tmp_path):
    from .test_eject import _eject

    fixture = _copy(by_tag[0], tmp_path)
    _eject(fixture)
    definitions = load_definitions(fixture)
    ran, _, folded = _materialize(fixture, definitions, [PARENT, SIBLING], 0)
    assert folded
    tests = _tests_run(ran)
    assert not set(tests) & TAGGED_HELD
    assert tests.count(TWIN) == 1
    assert set(tests) >= EVERY_RUN


# --- inherited tags -----------------------------------------------------------------


@pytest.fixture(scope="module")
def inherited(built, tmp_path_factory):
    """The tag form, with ``dex_scheduled`` reaching two tests by inheritance:
    from a column of ``stg_orders`` (its ``not_null``), and from
    ``data_tests: +tags`` on the marts folder (``child_every_run``)."""

    fixture = _copy(built("cadenced"), tmp_path_factory.mktemp("inherited"))
    _untag_child(fixture)

    def column(document: dict) -> None:
        by_name = {m["name"]: m for m in document["models"]}
        (key,) = by_name[SIBLING]["columns"]
        key["tags"] = ["dex_scheduled"]

    _edit_yaml(fixture.dbt_dir / STAGING_YML, column)
    project = fixture.dbt_dir / "dbt_project.yml"
    document = yaml.safe_load(project.read_text(encoding="utf-8"))
    document.setdefault("data_tests", {}).setdefault(PROJECT_NAME, {})["marts"] = {
        "+tags": ["dex_scheduled"]
    }
    project.write_text(yaml.safe_dump(document, sort_keys=False), encoding="utf-8")
    return fixture, load_definitions(fixture)


def test_a_tag_a_test_inherits_reaches_its_node_tags_and_is_excluded(inherited):
    fixture, definitions = inherited
    manifest = json.loads(
        (fixture.dbt_dir / "target" / "manifest.json").read_text(encoding="utf-8")
    )
    by_name = {
        n["name"]: n for n in manifest["nodes"].values() if n["resource_type"] == "test"
    }
    column_test = by_name[f"not_null_{SIBLING}_order_id"]
    # Both reach the node's tags, which dbt's tag: reads.
    assert "dex_scheduled" in column_test["tags"]
    assert "dex_scheduled" in by_name[CHILD_TEST]["tags"]
    assert _split(fixture)["exclude"]["form"] == "tag"
    before = run_results(fixture.root)
    materialize(definitions, [SIBLING, PARENT, CHILD_MODEL])
    tests = set(_tests_run(nodes_run(fixture.root, before)))
    # A column's tags reach every test on the column, both of its tests here.
    inheriting = {f"not_null_{SIBLING}_order_id", f"unique_{SIBLING}_order_id"}
    assert not tests & {*inheriting, CHILD_TEST}
    # The pair: a test on a column that carries no tag runs.
    assert "not_null_stg_order_items_order_item_id" in tests


# --- the plan, through a real load ----------------------------------------------------


def _plan(fixture: OrchestrationFixture, *edits: PlanEdit):
    from exmergo_dex_core import DexEngine

    with DexEngine.from_repo(str(fixture.root)) as engine:
        return engine.plan("held-out cases", edits=list(edits))


def _staging_edit(fixture: OrchestrationFixture, change) -> PlanEdit:
    path = fixture.dbt_dir / STAGING_YML
    document = yaml.safe_load(path.read_text(encoding="utf-8"))
    change(document)
    return PlanEdit(
        path=STAGING_YML,
        new_content="version: 2\n\n" + yaml.safe_dump(document),
        kind=EditKind.SCHEMA_YML,
    )


def _sql_edit(fixture: OrchestrationFixture, model: str) -> PlanEdit:
    path = fixture.dbt_dir / "models" / "staging" / f"{model}.sql"
    return PlanEdit(
        path=f"models/staging/{model}.sql",
        new_content=path.read_text(encoding="utf-8") + "-- edited\n",
        kind=EditKind.MODEL_SQL,
    )


def test_a_plan_adding_the_second_cadence_tag_is_refused_naming_the_test(
    by_tag, tmp_path
):
    fixture = _copy(by_tag[0], tmp_path)

    def both(document: dict) -> None:
        (model,) = (m for m in document["models"] if m["name"] == PARENT)
        for test in model["data_tests"]:
            if isinstance(test, dict) and test.get("always", {}).get("name") == (
                SCHEDULED_PASSES
            ):
                test["always"]["config"]["tags"].append("dex_every_run")

    with pytest.raises(olc.CodeLocationLoadError) as raised:
        _plan(fixture, _staging_edit(fixture, both))
    assert f"test.{PROJECT_NAME}.{SCHEDULED_PASSES}." in str(raised.value)


def test_the_standing_cases_are_noted_and_the_plan_goes_ahead(by_tag, tmp_path):
    fixture = _copy(by_tag[0], tmp_path)
    planned = _plan(fixture, _sql_edit(fixture, SIBLING))
    assert planned.plan_id
    report = planned.orchestration["held_out_check"]
    assert report["status"] == "noted" and report["exclude"] == "tag"
    noted = {_name(c["unique_id"]): c["kind"] for c in report["cases"]}
    assert noted[BOTH_CADENCES] == "both_cadences"
    assert noted[MARKER_ONLY] == "marker_without_tag"
    # A case variant is noted on Windows alone.
    assert (UPPER in noted) is olc.CASE_FOLDS


def _data_tests_tag(fixture: OrchestrationFixture, folder: str) -> PlanEdit:
    """``dbt_project.yml`` with ``+tags: [dex_scheduled]`` under ``data_tests``
    for the singular tests in ``tests/<folder>/`` alone."""

    path = fixture.dbt_dir / "dbt_project.yml"
    document = yaml.safe_load(path.read_text(encoding="utf-8"))
    document["data_tests"] = {PROJECT_NAME: {folder: {"+tags": ["dex_scheduled"]}}}
    return PlanEdit(
        path="dbt_project.yml",
        new_content=yaml.safe_dump(document, sort_keys=False),
        kind=EditKind.PROJECT_YML,
    )


def _two_folders(by_tag, tmp_path) -> OrchestrationFixture:
    """The fixture with a singular test over two models in each of the test
    folders ``a`` and ``b``, and ``dbt_project.yml`` tagging folder ``a``
    dex_scheduled before the plan: ``a``'s test is a case already."""

    fixture = _copy(by_tag[0], tmp_path)
    reads_two = (
        "select 1 as failed from {{ ref('stg_order_items') }} i\n"
        "join {{ ref('stg_orders') }} o on false\n"
    )
    for folder in ("a", "b"):
        (fixture.dbt_dir / "tests" / folder).mkdir(parents=True)
        (fixture.dbt_dir / "tests" / folder / f"in_{folder}.sql").write_text(
            reads_two, encoding="utf-8"
        )
    standing = _data_tests_tag(fixture, "a")
    (fixture.dbt_dir / "dbt_project.yml").write_text(
        standing.new_content, encoding="utf-8"
    )
    return fixture


def test_a_tag_moved_between_data_tests_folders_is_refused_where_it_makes_a_case(
    by_tag, tmp_path
):
    """The plan moves the tag from folder ``a`` to folder ``b``: the project
    file writes it as often as before, and dbt gives it to ``b``'s singular
    test, a case the code location did not have before the plan."""

    fixture = _two_folders(by_tag, tmp_path)
    with pytest.raises(olc.CodeLocationLoadError) as raised:
        _plan(fixture, _data_tests_tag(fixture, "b"))
    assert f"test.{PROJECT_NAME}.in_b" in str(raised.value)
    assert f"test.{PROJECT_NAME}.in_a" not in str(raised.value)


def test_the_same_move_to_a_folder_holding_no_test_makes_no_case(by_tag, tmp_path):
    """The pair of the test above: moved to folder ``c``, the tag reaches no
    test, so the plan makes no new case and goes ahead."""

    fixture = _two_folders(by_tag, tmp_path)
    planned = _plan(fixture, _data_tests_tag(fixture, "c"))
    assert planned.plan_id
    report = planned.orchestration["held_out_check"]
    assert report["before"] == {"status": "compared"}
    assert not [c for c in report["cases"] if c["unique_id"].endswith(".in_b")]


#: A folder tag ``dbt_project.yml`` renders for the target dbt parses for:
#: dex_scheduled on ``target`` alone, dex_every_run elsewhere. dbt renders no
#: template in a test's own tags, but it renders ``dbt_project.yml``.
def _scheduled_on(target: str) -> str:
    return (
        f"{{{{ 'dex_scheduled' if target.name == '{target}' else 'dex_every_run' }}}}"
    )


def _marts_tests(fixture: OrchestrationFixture, tags) -> PlanEdit:
    """``dbt_project.yml`` giving the data tests under ``models/marts`` the
    folder tags ``tags``."""

    path = fixture.dbt_dir / "dbt_project.yml"
    document = yaml.safe_load(path.read_text(encoding="utf-8"))
    document["data_tests"] = {PROJECT_NAME: {"marts": {"+tags": tags}}}
    return PlanEdit(
        path="dbt_project.yml",
        new_content=yaml.safe_dump(document, sort_keys=False),
        kind=EditKind.PROJECT_YML,
    )


def _every_run_child(fixture: OrchestrationFixture, folder_tags) -> None:
    """Before the plan: ``child_every_run`` carries dex_every_run itself, and
    the marts folder's tags are ``folder_tags``."""

    path = fixture.dbt_dir / "models" / "marts" / f"_{CHILD_MODEL}.yml"
    document = yaml.safe_load(path.read_text(encoding="utf-8"))
    (model,) = document["models"]
    for test in model["data_tests"]:
        if isinstance(test, dict) and test.get("always", {}).get("name") == CHILD_TEST:
            test["always"]["config"]["tags"] = ["dex_every_run"]
    path.write_text("version: 2\n\n" + yaml.safe_dump(document), encoding="utf-8")
    standing = _marts_tests(fixture, folder_tags)
    (fixture.dbt_dir / "dbt_project.yml").write_text(
        standing.new_content, encoding="utf-8"
    )


def test_a_case_new_on_the_components_target_is_refused_though_dev_had_it(
    by_tag, tmp_path
):
    """Before the plan the marts folder gives its tests dex_scheduled on dev
    alone, so ``child_every_run`` carries both cadences on dev and only
    dex_every_run on the component's target (``prod``). The plan makes the
    folder tag dex_scheduled everywhere: on ``prod`` the test now carries both
    and runs nowhere. A baseline read on dev holds the case already; the
    second load reads it on the component's target, where it is new."""

    fixture = _copy(by_tag[0], tmp_path)
    _every_run_child(fixture, _scheduled_on("dev"))
    with pytest.raises(olc.CodeLocationLoadError) as raised:
        _plan(fixture, _marts_tests(fixture, ["dex_scheduled"]))
    assert f"test.{PROJECT_NAME}.{CHILD_TEST}." in str(raised.value)


def test_a_case_standing_on_the_components_target_alone_stays_a_note(by_tag, tmp_path):
    """The reverse: the marts folder gives its tests dex_scheduled on ``prod``
    alone, before the plan and after it. On the component's target
    ``child_every_run`` is a case already standing, so a plan editing
    something else notes it, where a dev baseline would have refused it."""

    fixture = _copy(by_tag[0], tmp_path)
    _every_run_child(fixture, _scheduled_on("prod"))
    planned = _plan(fixture, _sql_edit(fixture, SIBLING))
    assert planned.plan_id
    report = planned.orchestration["held_out_check"]
    assert report["before"] == {"status": "compared"}
    noted = {_name(c["unique_id"]): c["kind"] for c in report["cases"]}
    assert noted[CHILD_TEST] == "both_cadences"


def test_a_plan_tagging_a_model_dex_scheduled_is_refused_naming_it(by_tag, tmp_path):
    fixture = _copy(by_tag[0], tmp_path)
    path = fixture.dbt_dir / "models" / "marts" / f"_{CHILD_MODEL}.yml"
    document = yaml.safe_load(path.read_text(encoding="utf-8"))
    document["models"][0]["config"]["tags"] = ["dex_scheduled"]
    edit = PlanEdit(
        path=f"models/marts/_{CHILD_MODEL}.yml",
        new_content="version: 2\n\n" + yaml.safe_dump(document),
        kind=EditKind.SCHEMA_YML,
    )
    with pytest.raises(olc.CodeLocationLoadError) as raised:
        _plan(fixture, edit)
    assert f"model.{PROJECT_NAME}.{CHILD_MODEL}" in str(raised.value)


def test_the_same_model_already_tagged_is_noted_with_the_fallback(per_test, tmp_path):
    fixture = _copy(per_test[0], tmp_path)
    planned = _plan(fixture, _sql_edit(fixture, SIBLING))
    assert planned.plan_id
    report = planned.orchestration["held_out_check"]
    assert report["exclude"] == "per_test"
    assert {
        "unique_id": f"model.{PROJECT_NAME}.{CHILD_MODEL}",
        "kind": "tagged_node",
    } in (report["cases"])
    model = f"model.{PROJECT_NAME}.{CHILD_MODEL} "
    (warning,) = [w for w in planned.warnings if w.startswith(model)]
    assert "above 200 resources" in warning


# --- the component's own settings, where dbt receives them ---------------------------


@pytest.fixture(scope="module")
def configured(built, tmp_path_factory):
    """The cadenced fixture as built (``order_item_lines`` tagged), with the
    component told to leave ``order_item_lines`` out (``exclude``). Source
    tests are checks by default (#1756); nothing here turns them on."""

    fixture = _copy(built("cadenced"), tmp_path_factory.mktemp("configured"))
    document = yaml.safe_load(fixture.defs_yaml.read_text(encoding="utf-8"))
    document["attributes"]["exclude"] = CHILD_MODEL
    fixture.defs_yaml.write_text(yaml.safe_dump(document), encoding="utf-8")
    return fixture, load_definitions(fixture)


@pytest.fixture(scope="module")
def source_checks_off(built, tmp_path_factory):
    """The cadenced fixture with ``translation_settings:
    enable_source_tests_as_checks: false``: the tagged source test is no
    check again."""

    fixture = _copy(built("cadenced"), tmp_path_factory.mktemp("source-checks-off"))
    document = yaml.safe_load(fixture.defs_yaml.read_text(encoding="utf-8"))
    document["attributes"].setdefault("translation_settings", {})[
        "enable_source_tests_as_checks"
    ] = False
    fixture.defs_yaml.write_text(yaml.safe_dump(document), encoding="utf-8")
    return fixture, load_definitions(fixture)


def test_a_tagged_model_the_component_leaves_out_does_not_hold_the_tag_form(
    configured, per_test
):
    """``exclude`` takes ``order_item_lines`` out of the component, and no test
    it runs reads that model: the tag exclude applies, and dbt runs no held-out
    test in a materialization over 200 resources. The pair is ``per_test``,
    the same tagged model materialized by the component."""

    fixture, definitions = configured
    split = _split(fixture)
    assert split["exclude"]["form"] == "tag"
    model = f"model.{PROJECT_NAME}.{CHILD_MODEL}"
    assert model not in {c["unique_id"] for c in split["cases"]}
    ran, _, folded = _materialize(fixture, definitions, [PARENT], 0)
    assert folded
    assert not set(_tests_run(ran)) & TAGGED_HELD
    assert _split(per_test[0])["exclude"]["form"] == "per_test"


def test_source_tests_made_checks_are_held_out_not_refused_cases(
    configured, source_checks_off
):
    """Source tests are checks by default (#1756), so the tagged source test
    is held out and excluded like any other, and no ``not_a_check`` case. The
    pair is ``source_checks_off``, where the setting is turned off and the
    same test is that case again."""

    fixture, _ = configured
    split = _split(fixture)
    held = {_name(h["unique_id"]) for h in split["held_out"]}
    assert SOURCE_SCHEDULED in held
    assert SOURCE_SCHEDULED not in {_name(c["unique_id"]) for c in split["cases"]}
    cases = {_name(c["unique_id"]): c for c in _split(source_checks_off[0])["cases"]}
    assert cases[SOURCE_SCHEDULED]["kind"] == "not_a_check"
    assert cases[SOURCE_SCHEDULED]["test_kind"] == "source_test"


def test_the_load_logs_each_case_naming_its_unique_id(by_tag, tmp_path):
    """Each case is logged at load, naming the unique id; a case variant only
    where dbt folds case. The pair: a test that is no case is never named."""

    with _logged() as seen:
        load_definitions(_copy(by_tag[0], tmp_path), refresh=False)
    both = [m for m in seen if m.startswith(f"test.{PROJECT_NAME}.{BOTH_CADENCES}.")]
    assert len(both) == 1 and "dex_every_run" in both[0]
    # The tag exclude is in force here, so the line says where the test is lost.
    assert "runs nowhere" in both[0]
    assert any(m.startswith(f"test.{PROJECT_NAME}.{MARKER_ONLY}.") for m in seen)
    upper = [m for m in seen if m.startswith(f"test.{PROJECT_NAME}.{UPPER}.")]
    assert bool(upper) is (os.path.normcase("A") == "a")
    assert not [m for m in seen if f".{EVERY_RUN_TEST}." in m]


def test_on_the_per_test_form_the_same_case_is_logged_as_that_form_runs_it(
    per_test, tmp_path
):
    """The pair of the test above: where a tagged model keeps one selector per
    test, the test with both cadence tags stays in each materialization, and
    its line says so rather than that it runs nowhere."""

    with _logged() as seen:
        load_definitions(_copy(per_test[0], tmp_path), refresh=False)
    (both,) = [m for m in seen if m.startswith(f"test.{PROJECT_NAME}.{BOTH_CADENCES}.")]
    assert "keeps it in each materialization" in both
    assert "runs nowhere" not in both


@contextmanager
def _logged() -> Iterator[list[str]]:
    """The warnings the ejected module logs while the block runs."""

    seen: list[str] = []

    class _Keep(logging.Handler):
        def emit(self, record: logging.LogRecord) -> None:
            seen.append(record.getMessage())

    handler = _Keep(level=logging.WARNING)
    logger = logging.getLogger("exmergo_dex_core.dagster.ejected")
    logger.addHandler(handler)
    try:
        yield seen
    finally:
        logger.removeHandler(handler)


@pytest.mark.parametrize(
    ("kind", "in_force", "kept"),
    [
        ("both_cadences", "runs nowhere", "keeps it in each materialization"),
        ("not_a_check", "excludes it from each materialization", "runs where dbt"),
        ("marker_without_tag", "runs in each materialization", "own selector"),
        ("tag_in_config_only", "runs in each materialization", "own selector"),
    ],
    ids=["both_cadences", "not_a_check", "marker_without_tag", "tag_in_config_only"],
)
def test_each_case_is_logged_as_the_exclude_in_force_reads_it(kind, in_force, kept):
    """With the tag exclude in force a case reads as the tag exclude runs it;
    with one selector per test, or no exclude (no check carries a held-out
    tag), the same case reads as that runs it. The pair: each text read under
    the other state is not the one logged."""

    from exmergo_dex_core.dagster import ejected

    case = {"unique_id": f"test.{PROJECT_NAME}.t", "kind": kind}
    with _logged() as seen:
        ejected._log_case(case, False, tag_in_force=True)
        ejected._log_case(case, False, tag_in_force=False)
    tag_line, kept_line = seen
    assert in_force in tag_line and kept not in tag_line
    assert kept in kept_line and in_force not in kept_line


@pytest.fixture(scope="module")
def checks_off(built, tmp_path_factory):
    """The tag form's copy with ``translation_settings: enable_asset_checks:
    false``: no dbt test is a check of the component, so no job can run one."""

    fixture = _copy(built("cadenced"), tmp_path_factory.mktemp("checks-off"))
    _untag_child(fixture)
    document = yaml.safe_load(fixture.defs_yaml.read_text(encoding="utf-8"))
    document["attributes"].setdefault("translation_settings", {})[
        "enable_asset_checks"
    ] = False
    fixture.defs_yaml.write_text(yaml.safe_dump(document), encoding="utf-8")
    return fixture, load_definitions(fixture)


def test_with_asset_checks_off_a_tagged_test_stays_where_dbt_runs_it(
    checks_off, by_tag
):
    """No test is a check, so nothing is held out and no job runs a tagged
    test: it stays in the materialization, as on ``main``, rather than being
    excluded to run nowhere. The pair is ``by_tag``, where checks are on and
    the same test is excluded."""

    fixture, definitions = checks_off
    split = _split(fixture)
    assert split["held_out"] == []
    assert split["exclude"]["items"] == []
    before = run_results(fixture.root)
    materialize(definitions, [PARENT])
    assert SCHEDULED_FAILS in _tests_run(nodes_run(fixture.root, before))
    assert _split(by_tag[0])["exclude"]["items"] == list(TAG_EXCLUDE)
