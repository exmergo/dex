"""Cadence tags split the checks between each materialization and a scheduled job
(#1725), through real Dagster and real dbt over the fixture's demo warehouse.

Opt-in with ``DEX_TEST_ORCHESTRATION=1``, which the fixture's CI job sets. Each
acceptance is a pair: a case built to break the guarantee, which must fail, and
one built to hold it, which must pass.

What ran is read from what dbt and Dagster did, never from Dex's objects: the
nodes dbt's own ``run_results.json`` lists for the run
(:func:`.harness.nodes_run`), and the checks Dagster recorded for it
(``ASSET_CHECK_EVALUATION``, :attr:`.harness.Materialization.checks`).

The monitors here are stand-ins: a generic test carrying Dex's monitor marks
(the ``dex_monitor`` tag and the ``meta.dex.monitor`` marker), since the fixture
cannot install Elementary offline.
"""

from __future__ import annotations

import copy
import json
import shutil
from collections.abc import Callable
from dataclasses import replace
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest
import yaml

from exmergo_dex_core.demo.project import PROJECT_NAME

from .build_through import (
    FIXED_SQL,
    NEW_ENTRY,
    NEW_MODEL,
    applied_plan,
    build,
    copy_fixture,
    model_edit,
    schedule_edit,
)
from .fixture import (
    BOTH_CADENCES,
    CADENCED_JOBS,
    CHILD_MODEL,
    CHILD_TEST,
    DISABLED,
    DUPLICATED_KEY_TEST,
    EVERY_RUN_TEST,
    GRAPH,
    MARKER_ONLY,
    MONITOR_AT_ERROR,
    MONITOR_STAND_IN,
    SCHEDULE_TEXT,
    SCHEDULED_FAILS,
    SCHEDULED_JOB,
    SCHEDULED_PASSES,
    SCHEDULED_WARNS,
    SINGULAR_SCHEDULED,
    SOURCE_SCHEDULED,
    STAGING_YML,
    TAG_ONLY,
    TEMPLATED,
    UNIT_SCHEDULED,
    VERSIONED_MODEL,
    OrchestrationFixture,
    requires_orchestration,
)
from .harness import (
    FixtureLoadError,
    load_definitions,
    materialize,
    nodes_run,
    run_job,
    run_results,
)

pytestmark = requires_orchestration

PARENT = "stg_order_items"
#: The tests held out of the materialization, by name. The source test is a
#: check on its source's asset by default (#1756), so it is held out too.
HELD_OUT = {
    SCHEDULED_FAILS,
    SCHEDULED_PASSES,
    SCHEDULED_WARNS,
    MONITOR_STAND_IN,
    TAG_ONLY,
    MONITOR_AT_ERROR,
    MARKER_ONLY,
    SOURCE_SCHEDULED,
}
#: The held-out tests the job's select reaches: a monitor by its tag.
IN_JOB = HELD_OUT - {MARKER_ONLY}
#: The tests on the parent that run in its materialization, by name.
IN_MATERIALIZATION = {
    BOTH_CADENCES,
    EVERY_RUN_TEST,
    DUPLICATED_KEY_TEST,
    "not_null_stg_order_items_order_item_id",
    # dbt keeps a templated tag as written, so it is no cadence tag.
    TEMPLATED,
}
#: Tagged dex_scheduled, and not a check: stay where dbt runs them.
NOT_CHECKS = {UNIT_SCHEDULED, SINGULAR_SCHEDULED}
#: Dagster's names for the derived entry's job and schedule: the entry's
#: name, the fixture's dbt project, and the digest of the two
#: (:func:`exmergo_dex_core.dagster.ejected.job_name`).
DAGSTER_JOB = "dex_scheduled_checks_analytics_e2eef67b"
DAGSTER_SCHEDULE = f"{DAGSTER_JOB}_schedule"


@pytest.fixture(scope="module")
def cadenced(built):
    """The cadenced fixture, loaded once: its component's state is stored
    inside it, so a copy whose dbt project is unchanged loads without
    parsing it again (``refresh=False``)."""

    fixture = built("cadenced")
    return fixture, load_definitions(fixture)


def _sides(fixture: OrchestrationFixture, *, refresh: bool = True, **breaks):
    """The fixture's definitions as ruled, under ``ruled``, and per break the
    same component loaded again from the state the first load stored, with
    the blocking rule replaced: no second parse of the dbt project."""

    from exmergo_dex_core.dagster import component

    sides = {"ruled": load_definitions(fixture, refresh=refresh)}
    for name, rule in breaks.items():
        with pytest.MonkeyPatch.context() as patch:
            patch.setattr(component, "blocks", rule)
            sides[name] = load_definitions(fixture, refresh=False)
    return sides


def _check_specs(definitions) -> dict:
    return {
        check.name: check
        for assets_def in definitions.assets
        for check in assets_def.check_specs
    }


def _name(unique_id: str) -> str:
    """A node's name from its unique id: a unit test's is the last part."""

    parts = unique_id.split(".")
    return parts[-1] if unique_id.startswith("unit_test.") else parts[2]


def _names(nodes: Any) -> set[str]:
    return {_name(unique_id) for unique_id in nodes}


def _graph(fixture: OrchestrationFixture) -> dict[str, Any]:
    return json.loads((fixture.orchestration_dir / GRAPH).read_text(encoding="utf-8"))


def _split(fixture: OrchestrationFixture) -> dict[str, Any]:
    return _graph(fixture)["scheduled_checks"]


def _copy(fixture: OrchestrationFixture, into: Path) -> OrchestrationFixture:
    root = into / "copy"
    shutil.copytree(fixture.root, root, ignore=shutil.ignore_patterns("*.duckdb*"))
    return replace(fixture, root=root)


def _with_jobs(
    fixture: OrchestrationFixture, jobs: str, entries: str | None = None
) -> None:
    fixture.schedule.write_text(
        (SCHEDULE_TEXT if entries is None else entries) + jobs,
        encoding="utf-8",
        newline="\n",
    )


def _job(name: str, select: str, cron: str = "0 3 * * *") -> str:
    return (
        f'jobs:\n  - name: {name}\n    cron: "{cron}"\n    tz: UTC\n'
        f'    select: "{select}"\n'
    )


def _edit_parent(fixture: OrchestrationFixture, change: Callable[[dict], None]):
    """Apply ``change`` to ``stg_order_items``' YAML entry."""

    path = fixture.dbt_dir / STAGING_YML
    document = yaml.safe_load(path.read_text(encoding="utf-8"))
    (model,) = (m for m in document["models"] if m["name"] == PARENT)
    change(model)
    path.write_text(
        "version: 2\n\n" + yaml.safe_dump({"models": document["models"]}),
        encoding="utf-8",
    )


def _child_requested(
    sides: dict[str, Any], steps: Callable[[Any], None]
) -> dict[str, int]:
    """Run ``steps`` once on one instance between two evaluations of the
    child's condition across its 06:30 Europe/Rome tick, each evaluation made
    with every side's definitions: per side, how often it was requested."""

    import dagster as dg

    selection = dg.AssetSelection.assets(CHILD_MODEL)
    with dg.DagsterInstance.ephemeral() as instance:
        before = {
            side: dg.evaluate_automation_conditions(
                defs=definitions,
                instance=instance,
                asset_selection=selection,
                evaluation_time=datetime(2026, 1, 5, 5, 0, tzinfo=UTC),
            )
            for side, definitions in sides.items()
        }
        steps(instance)
        return {
            side: dg.evaluate_automation_conditions(
                defs=definitions,
                instance=instance,
                asset_selection=selection,
                evaluation_time=datetime(2026, 1, 5, 5, 45, tzinfo=UTC),
                cursor=before[side].cursor,
            ).get_num_requested(dg.AssetKey(CHILD_MODEL))
            for side, definitions in sides.items()
        }


# --- where each test runs ---------------------------------------------------------


def test_a_held_out_test_does_not_run_in_a_materialization(cadenced):
    fixture, definitions = cadenced
    before = run_results(fixture.root)
    run = materialize(definitions, [PARENT])
    ran = _names(nodes_run(fixture.root, before))
    assert PARENT in ran
    assert not ran & HELD_OUT
    assert not {c.check for c in run.checks} & HELD_OUT
    # The pair: the parent's every-run tests run in the same materialization.
    assert ran >= IN_MATERIALIZATION
    assert {c.check for c in run.checks} >= IN_MATERIALIZATION


def test_a_dex_every_run_test_runs_in_the_materialization(cadenced):
    fixture, definitions = cadenced
    before = run_results(fixture.root)
    run = materialize(definitions, ["stg_shipments"])
    ran = _names(nodes_run(fixture.root, before))
    freshness = {name for name in ran if name.startswith("dex_freshness")}
    assert freshness, ran
    assert freshness <= {c.check for c in run.checks}


def test_the_job_runs_the_held_out_tests_and_never_a_model(cadenced):
    fixture, definitions = cadenced
    materialize(definitions, [PARENT])
    before = run_results(fixture.root)
    run = run_job(definitions, DAGSTER_JOB)
    nodes = nodes_run(fixture.root, before)
    assert _names(nodes) == IN_JOB
    assert all(unique_id.startswith("test.") for unique_id in nodes)
    assert run.materialized == ()
    # Dex verify's scheduled checks join the job beside the held-out tests
    # (#1728): each carries its dex_verify entry and is no dbt test.
    assert {c.check for c in run.checks if c.dex_verify is None} == IN_JOB
    assert {c.dex_verify["cadence"] for c in run.checks if c.dex_verify} == {
        "scheduled"
    }
    # The select reaches order_item_lines (tagged dex_scheduled), its own test,
    # and the tests that are not checks, by dbt's eager selection: none runs.
    assert not _names(nodes) & {CHILD_MODEL, CHILD_TEST, *NOT_CHECKS}
    (record,) = _split(fixture)["jobs"]
    assert record["built"] is True
    assert record["left_out"]["model"] >= 1
    assert record["left_out"]["test_not_a_check"] == len(NOT_CHECKS)


def test_a_model_tagged_dex_scheduled_keeps_its_own_tests_in_its_build(cadenced):
    fixture, definitions = cadenced
    materialize(definitions, [PARENT])
    before = run_results(fixture.root)
    run = materialize(definitions, [CHILD_MODEL])
    ran = _names(nodes_run(fixture.root, before))
    assert {CHILD_MODEL, CHILD_TEST, UNIT_SCHEDULED} <= ran
    assert CHILD_MODEL in run.materialized


def test_a_test_that_is_not_a_check_stays_where_dbt_runs_it(cadenced):
    fixture, definitions = cadenced
    split = _split(fixture)
    assert _names(split["not_checks"]) == NOT_CHECKS
    checks = _check_specs(definitions)
    assert not NOT_CHECKS & set(checks)
    # A disabled test is neither a check nor run anywhere.
    assert DISABLED not in checks
    assert DISABLED not in json.dumps(split)
    # The one held-out test no job reaches: a monitor with the marker alone.
    assert _names(split["unscheduled"]) == {MARKER_ONLY}


def test_a_templated_tag_is_read_alike_by_the_component_and_the_plan(cadenced):
    from exmergo_dex_core.transform.orchestration_jobs_plan import held_out_tests

    fixture, definitions = cadenced
    # dbt 1.12 renders no template in a test's tags, on any target: the
    # manifest the component's own load parsed holds it as written.
    held = _names(h["unique_id"] for h in _split(fixture)["held_out"])
    assert TEMPLATED not in held
    assert TEMPLATED in _check_specs(definitions)
    files = {STAGING_YML: (fixture.dbt_dir / STAGING_YML).read_text(encoding="utf-8")}
    assert TEMPLATED not in {t["test"] for t in held_out_tests(files)}
    # The pair: a plain dex_scheduled tag on the same file is held out by both.
    assert SCHEDULED_PASSES in held
    assert SCHEDULED_PASSES in {t["test"] for t in held_out_tests(files)}


# --- the job and its schedule ---------------------------------------------------


def test_the_schedule_holds_the_files_cron_and_zone(cadenced):
    import dagster as dg

    _, definitions = cadenced
    schedule = definitions.resolve_schedule_def(DAGSTER_SCHEDULE)
    assert schedule.cron_schedule == "0 3 * * *"
    assert schedule.execution_timezone == "Europe/Rome"
    assert schedule.job_name == DAGSTER_JOB
    assert schedule.default_status == dg.DefaultScheduleStatus.RUNNING


def test_the_settings_reach_the_schedule_through_the_plans_job(
    cadenced, built, tmp_path
):
    from dagster._utils.schedules import cron_string_iterator

    from exmergo_dex_core import check_cadence
    from exmergo_dex_core.engine import DexEngine
    from exmergo_dex_core.transform import orchestration_jobs_plan as jp

    fixture = _copy(built("cadenced"), tmp_path)
    config = fixture.root / ".dex" / "config.yml"
    document = yaml.safe_load(config.read_text(encoding="utf-8"))
    document["orchestration"].update(
        scheduled_checks_cron="30 2 * * *",
        default_schedule={"cron": "0 5 * * *", "tz": "Europe/Rome"},
    )
    config.write_text(yaml.safe_dump(document, sort_keys=False), encoding="utf-8")
    with DexEngine.from_repo(fixture.root) as engine:
        job = jp.derived_job(engine)
    _with_jobs(fixture, jp.jobs_block(job))
    # Only the schedule file changed: the state the first load stored serves.
    schedule = load_definitions(fixture, refresh=False).resolve_schedule_def(
        DAGSTER_SCHEDULE
    )
    assert (schedule.cron_schedule, schedule.execution_timezone) == (
        "30 2 * * *",
        "Europe/Rome",
    )
    # Dagster's own ticks across Rome's spring-forward day are the plan's.
    start = datetime(2027, 3, 27, 12, 0, tzinfo=UTC)
    ticks = cron_string_iterator(start.timestamp(), "30 2 * * *", "Europe/Rome")
    assert [next(ticks).isoformat() for _ in range(3)] == check_cadence.next_ticks(
        "30 2 * * *", "Europe/Rome", start
    )


def test_a_job_that_reaches_no_held_out_check_is_not_built(cadenced, built, tmp_path):
    from exmergo_dex_core.dagster.ejected import job_name

    fixture = _copy(built("cadenced"), tmp_path)
    _with_jobs(fixture, _job("odd", "tag:nothing_here"))
    definitions = load_definitions(fixture, refresh=False)
    assert not list(definitions.schedules or [])
    names = {j.name for j in definitions.jobs or []}
    assert not names & {"odd", job_name("odd", PROJECT_NAME)}
    (record,) = _split(fixture)["jobs"]
    assert record["built"] is False and record["reason"] == "reaches_no_check"


def test_a_job_reaching_upstream_reaches_the_held_out_source_check(
    cadenced, built, tmp_path
):
    """``+stg_orders`` reaches the model, its tests and its source: the model
    and the tests the materialization runs are left out and counted, and the
    held-out source test, a check on its source by default (#1756), is the
    one check the job is built for."""

    fixture = _copy(built("cadenced"), tmp_path)
    _with_jobs(fixture, _job("odd", "+stg_orders"))
    definitions = load_definitions(fixture, refresh=False)
    assert list(definitions.schedules or [])
    (record,) = _split(fixture)["jobs"]
    assert record["built"] is True
    assert _names(record["tests"]) == {SOURCE_SCHEDULED}
    assert record["left_out"]["model"] == 1
    assert record["left_out"]["test_run_by_materialization"] >= 2


def test_a_hand_job_runs_what_its_select_reaches_and_the_rest_is_said(
    cadenced, built, tmp_path
):
    fixture = _copy(built("cadenced"), tmp_path)
    _with_jobs(fixture, _job("monitors_only", "tag:dex_monitor", "0 4 * * 0"))
    definitions = load_definitions(fixture, refresh=False)
    from exmergo_dex_core.dagster.ejected import job_name

    name = job_name("monitors_only", PROJECT_NAME)
    assert definitions.resolve_job_def(name).name == name
    split = _split(fixture)
    (record,) = split["jobs"]
    assert _names(record["tests"]) == {MONITOR_STAND_IN, TAG_ONLY, MONITOR_AT_ERROR}
    # Nothing reaches the other held-out tests now: said, never silent.
    assert {SCHEDULED_FAILS, SCHEDULED_PASSES, MARKER_ONLY} <= _names(
        split["unscheduled"]
    )


def test_a_cron_naming_no_day_that_exists_refuses_the_load(built, tmp_path):
    fixture = _copy(built("cadenced"), tmp_path)
    _with_jobs(fixture, _job("never", "tag:dex_scheduled", "0 3 31 2 *"))
    with pytest.raises(FixtureLoadError) as raised:
        load_definitions(fixture)
    assert "job never" in str(raised.value)
    assert "names no day that exists" in str(raised.value)


def test_a_cron_on_a_day_that_exists_is_built_and_its_next_tick_recorded(
    cadenced, built, tmp_path
):
    from exmergo_dex_core.check_cadence import runs_per_day
    from exmergo_dex_core.dagster.ejected import job_name, schedule_name

    fixture = _copy(built("cadenced"), tmp_path)
    _with_jobs(fixture, _job("leap", "tag:dex_scheduled", "0 3 29 2 *"))
    definitions = load_definitions(fixture, refresh=False)
    schedule = definitions.resolve_schedule_def(
        schedule_name(job_name("leap", PROJECT_NAME))
    )
    assert schedule.cron_schedule == "0 3 29 2 *"
    (record,) = _split(fixture)["jobs"]
    # Whether the coming year holds a 29 February depends on today.
    assert record["never_fires"] is (
        runs_per_day("0 3 29 2 *", "UTC", datetime.now(UTC)) == 0
    )


def _held(test: str) -> dict[str, Any]:
    return {test: {"config": {"tags": ["dex_scheduled"]}}}


def test_a_job_with_no_entries_over_a_versioned_model(built, tmp_path):
    from exmergo_dex_core.transform.orchestration_jobs_plan import held_out_tests

    fixture = _copy(built("versioned"), tmp_path)
    path = fixture.dbt_dir / f"models/marts/{VERSIONED_MODEL}.yml"
    document = yaml.safe_load(path.read_text(encoding="utf-8"))
    (model,) = document["models"]
    # A shared test, which v1 inherits and v2 overrides with its own, and a
    # column's test, which both versions admit.
    model["data_tests"] = [
        {
            "not_null": {
                "arguments": {"column_name": "customer_id"},
                "config": {"tags": ["dex_scheduled"]},
            }
        }
    ]
    model["columns"] = [{"name": "customer_id", "data_tests": [_held("unique")]}]
    model["versions"] = [
        {"v": 1},
        {
            "v": 2,
            "data_tests": [
                {
                    "not_null": {
                        "arguments": {"column_name": "orders"},
                        "config": {"tags": ["dex_scheduled"]},
                    }
                }
            ],
        },
    ]
    text = "version: 2\n\n" + yaml.safe_dump(document)
    path.write_text(text, encoding="utf-8")
    _with_jobs(
        fixture,
        _job("versions", "tag:dex_scheduled"),
        entries="version: 1\nentries: []\n",
    )
    definitions = load_definitions(fixture)
    (record,) = _split(fixture)["jobs"]
    # One test per version that has it, each a check of its own version's asset.
    assert record["built"] is True and len(record["tests"]) == 4
    from exmergo_dex_core.dagster.ejected import job_name

    name = job_name("versions", PROJECT_NAME)
    assert definitions.resolve_job_def(name).name == name
    # The plan counts the job's tests as dbt attaches them (#1880): each one
    # the component's job holds, on the version dbt's manifest attaches it to.
    manifest = json.loads(
        (fixture.dbt_dir / "target" / "manifest.json").read_text(encoding="utf-8")
    )
    attached = sorted(
        manifest["nodes"][test]["attached_node"].split(".", 2)[2]
        for test in record["tests"]
    )
    assert attached == [
        f"{VERSIONED_MODEL}.v1",
        f"{VERSIONED_MODEL}.v1",
        f"{VERSIONED_MODEL}.v2",
        f"{VERSIONED_MODEL}.v2",
    ]
    files = {f"models/marts/{VERSIONED_MODEL}.yml": text}
    planned = sorted(t["model"] for t in held_out_tests(files) if t["reached"])
    assert planned == attached


def test_a_job_name_dagster_reserves_refuses_the_load(built, tmp_path):
    fixture = _copy(built("cadenced"), tmp_path)
    _with_jobs(fixture, _job("__ASSET_JOB", "tag:dex_scheduled"))
    with pytest.raises(FixtureLoadError) as raised:
        load_definitions(fixture)
    assert "Dagster reserves" in str(raised.value)


# --- blocking ------------------------------------------------------------------


def test_a_held_out_check_never_blocks_and_an_error_severity_test_does(cadenced):
    _, definitions = cadenced
    checks = _check_specs(definitions)
    for held in HELD_OUT:
        assert not checks[held].blocking, held
    assert checks["not_null_stg_order_items_order_item_id"].blocking
    assert checks[EVERY_RUN_TEST].blocking
    # Both cadences runs in the materialization, so its severity decides.
    assert checks[BOTH_CADENCES].blocking
    assert not checks[DUPLICATED_KEY_TEST].blocking  # warn in this variant


def _by_severity_but_monitors(node) -> bool:
    """A break: a monitor never blocks, every other test blocks at error
    severity, a ``dex_scheduled`` test included."""

    from exmergo_dex_core import check_cadence, dbt_tests

    return (
        not check_cadence.is_monitor(node)
        and dbt_tests.test_severity(dict(node)) == "error"
    )


def _monitors_by_severity(node) -> bool:
    """A break: a monitor blocks at error severity, as every test the
    materialization runs does; a ``dex_scheduled`` test still never blocks."""

    from exmergo_dex_core import check_cadence, dbt_tests

    scheduled = check_cadence.held_out(node) and not check_cadence.is_monitor(node)
    return not scheduled and dbt_tests.test_severity(dict(node)) == "error"


@pytest.fixture(scope="module")
def failing_job(cadenced, built, tmp_path_factory):
    """One run of the cadenced fixture: the parent materialized, then the 03:00
    job, whose error-severity ``dex_scheduled`` test and monitors fail. The
    child's requests on its next tick are read with the definitions as ruled
    and with each break, all over that one run: blocking is read from the
    definitions when Dagster evaluates the child, not when the run is made."""

    fixture = _copy(built("cadenced"), tmp_path_factory.mktemp("failing-job"))
    sides = _sides(
        fixture,
        refresh=False,
        scheduled_block=_by_severity_but_monitors,
        monitors_block=_monitors_by_severity,
    )
    jobs = []

    def steps(instance) -> None:
        materialize(sides["ruled"], [PARENT], instance)
        jobs.append(run_job(sides["ruled"], DAGSTER_JOB, instance))

    requested = _child_requested(sides, steps)
    return jobs[0], requested


def test_a_failed_error_severity_scheduled_test_does_not_stop_the_child(failing_job):
    """A ``dex_scheduled`` test at error severity fails in the 03:00 job: its
    failure is a failed check in that job's run, and the child still runs on
    its next tick. The pair: blocking by severity, it stops the child."""

    job, requested = failing_job
    (failed,) = (c for c in job.checks if c.check == SCHEDULED_FAILS)
    assert not failed.passed and not failed.blocking
    assert requested["ruled"] == 1
    assert requested["scheduled_block"] == 0


def test_a_failing_monitor_never_blocks_the_child(failing_job):
    job, requested = failing_job
    failed = {c.check for c in job.checks if not c.passed}
    monitors = {MONITOR_STAND_IN, TAG_ONLY, MONITOR_AT_ERROR}
    assert monitors <= failed
    assert not any(c.blocking for c in job.checks if c.check in monitors)
    assert requested["ruled"] == 1
    # The pair: a monitor blocking at error severity stops the child.
    assert requested["monitors_block"] == 0


def test_an_error_severity_unique_test_blocks_the_child(cadenced, built, tmp_path):
    # The acceptance's other half, on the same variant: a failing every-run
    # error-severity unique test stops the child, its held-out tests failing
    # too. Its pair is the failing job's run, where the same test is at warn.
    fixture = _copy(built("cadenced"), tmp_path)

    def change(model: dict) -> None:
        (column,) = model["columns"]
        column["data_tests"] = [
            {"unique": {"config": {"severity": "error"}}}
            if t == "unique" or (isinstance(t, dict) and "unique" in t)
            else t
            for t in column["data_tests"]
        ]

    _edit_parent(fixture, change)
    definitions = load_definitions(fixture)
    assert _check_specs(definitions)[DUPLICATED_KEY_TEST].blocking

    def steps(instance) -> None:
        materialize(definitions, [PARENT], instance)
        run_job(definitions, DAGSTER_JOB, instance)

    assert _child_requested({"ruled": definitions}, steps) == {"ruled": 0}


def test_a_held_out_check_never_blocks_so_a_parent_re_run_does_not_stop_the_child(
    cadenced, built, tmp_path
):
    """Dagster counts a check's latest evaluation only where it targets the
    parent's latest materialization. A held-out check runs only in the job, so
    once the parent re-runs it no longer does: were it blocking, it would stop
    the child though it passed. Why a held-out check never blocks (#1725).

    The break makes one check blocking by its error severity: the held-out
    test that passes in the job, so no failure confounds what is read. Only
    the blocking rule differs between the two sides, so the second load reads
    the state the first stored."""

    from exmergo_dex_core import dbt_tests

    def passed_check_blocks(node) -> bool:
        return (
            node.get("name") == SCHEDULED_PASSES
            and dbt_tests.test_severity(dict(node)) == "error"
        )

    fixture = _copy(built("cadenced"), tmp_path)
    sides = _sides(fixture, refresh=False, held_out_blocks=passed_check_blocks)

    def steps(instance) -> None:
        materialize(sides["ruled"], [PARENT], instance)
        job = run_job(sides["ruled"], DAGSTER_JOB, instance)
        (passed,) = (c for c in job.checks if c.check == SCHEDULED_PASSES)
        assert passed.passed
        materialize(sides["ruled"], [PARENT], instance)

    # The pair: the passed check blocking, the parent's re-run stops the child.
    assert _child_requested(sides, steps) == {"ruled": 1, "held_out_blocks": 0}


# --- a dev build leaves the held-out tests out ----------------------------------


@pytest.fixture(scope="module")
def dev_build_plan(built, tmp_path_factory):
    """A copy of the cadenced fixture with its own warehouse and an applied
    plan that edits ``stg_order_items``, whose held-out tests fail at error
    severity (``scheduled_fails``, the monitors), so ``transform build
    --for-plan`` materializes it through Dagster in ``dev_build``."""

    fixture = copy_fixture(built("cadenced"), tmp_path_factory.mktemp("dev_build"))
    staging = fixture.dbt_dir / "models" / "staging"
    # stg_orders too: the singular test, which is no check and runs where dbt
    # runs it, reads both, and the copy's dev target has built neither.
    rebuilt = [
        model_edit(
            name, (staging / f"{name}.sql").read_text(encoding="utf-8") + "-- rebuilt\n"
        )
        for name in (PARENT, "stg_orders")
    ]
    plan_id = applied_plan(
        fixture,
        *rebuilt,
        model_edit(NEW_MODEL, FIXED_SQL),
        schedule_edit(fixture, SCHEDULE_TEXT + NEW_ENTRY + CADENCED_JOBS),
    )
    return fixture, plan_id


def _dev_build_ran(fixture: OrchestrationFixture) -> dict[str, str]:
    """Each node the dev build's dbt ran, by name, with its status: read from
    the ``run_results.json`` it wrote into Dex's artifact directory."""

    (found,) = (fixture.dbt_dir / "target" / "dex").glob("*/run_results.json")
    document = json.loads(found.read_text(encoding="utf-8"))
    return {_name(r["unique_id"]): r["status"] for r in document["results"]}


def _not_passed(result) -> list[tuple[str, str]]:
    return [
        (node["name"], node["status"])
        for node in result.summary["nodes"]
        if node["status"] not in ("success", "pass")
    ]


def test_a_dev_build_leaves_the_held_out_tests_out(dev_build_plan):
    fixture, plan_id = dev_build_plan
    result = build(fixture, plan_id)
    assert result.summary["success"] is True, _not_passed(result)
    assert result.completion.orchestration.mode == "dev_build"
    ran = _dev_build_ran(fixture)
    assert ran[PARENT] == "success"
    assert not set(ran) & HELD_OUT
    # The parent's every-run tests run in the same build.
    assert set(ran) >= IN_MATERIALIZATION


def test_a_dev_build_without_the_exclusion_fails_on_a_held_out_test(
    dev_build_plan, monkeypatch
):
    """The pair: the same build with the exclusion removed runs the held-out
    tests, and their failures fail it, a non-blocking check's included."""

    from exmergo_dex_core.dagster import dev_build

    monkeypatch.setattr(dev_build, "materialization_args", lambda context, where: [])
    fixture, plan_id = dev_build_plan
    result = build(fixture, plan_id)
    assert result.summary["success"] is False
    ran = _dev_build_ran(fixture)
    assert ran[SCHEDULED_FAILS] == "fail"
    assert ran[MONITOR_AT_ERROR] == "fail"


# --- Dagster's names --------------------------------------------------------------


def test_one_components_job_and_schedule_carry_its_dbt_project(cadenced):
    from exmergo_dex_core.dagster.ejected import job_name

    fixture, definitions = cadenced
    assert job_name(SCHEDULED_JOB, PROJECT_NAME) == DAGSTER_JOB
    assert definitions.resolve_job_def(DAGSTER_JOB).name == DAGSTER_JOB
    schedule = definitions.resolve_schedule_def(DAGSTER_SCHEDULE)
    assert schedule.job_name == DAGSTER_JOB
    assert DAGSTER_SCHEDULE == "dex_scheduled_checks_analytics_e2eef67b_schedule"
    (record,) = _split(fixture)["jobs"]
    # The entry keeps the name dex_schedule.yml gives it.
    assert record["name"] == SCHEDULED_JOB
    assert (record["dagster_job"], record["schedule"]) == (
        DAGSTER_JOB,
        DAGSTER_SCHEDULE,
    )
    # A project name Dagster would refuse is normalized, with a digest.
    odd = job_name(SCHEDULED_JOB, "shop-analytics")
    assert odd.startswith("dex_scheduled_checks_shop_analytics_")
    assert odd != job_name(SCHEDULED_JOB, "shop_analytics")
    assert job_name(SCHEDULED_JOB, None) == SCHEDULED_JOB


@pytest.mark.parametrize("named_by_project", [True, False])
def test_two_components_in_one_code_location_load_together(
    cadenced, monkeypatch, named_by_project
):
    """Two Dex components, over the dbt projects ``analytics`` and ``finance``,
    each build the derived job: their definitions merged into one code
    location load. The pair: named as dex_schedule.yml writes the entry, the
    two jobs share a name and Dagster refuses the location."""

    import dagster as dg

    from exmergo_dex_core.dagster import ejected
    from exmergo_dex_core.orchestration_schedule import read_schedule

    fixture, definitions = cadenced
    if not named_by_project:
        monkeypatch.setattr(ejected, "job_name", lambda job, project: job)
    manifest = json.loads(
        (fixture.dbt_dir / "target" / "manifest.json").read_text(encoding="utf-8")
    )
    where = ejected.placement(definitions, manifest)
    schedule = read_schedule(fixture.schedule)
    built_jobs = []
    for project in ("analytics", "finance"):
        named = {
            **manifest,
            "metadata": {**manifest["metadata"], "project_name": project},
        }
        built_jobs += [
            job
            for job in ejected.build_jobs(schedule, named, where, project=None)
            if job.built
        ]
    location = dg.Definitions(
        assets=list(definitions.assets or []),
        jobs=[job.definition for job in built_jobs],
        schedules=[job.schedule for job in built_jobs],
    )
    if named_by_project:
        dg.Definitions.validate_loadable(location)
        assert {job.dagster_name for job in built_jobs} == {
            "dex_scheduled_checks_analytics_e2eef67b",
            "dex_scheduled_checks_finance_e352ef46",
        }
    else:
        with pytest.raises(Exception, match="dex_scheduled_checks"):
            dg.Definitions.validate_loadable(location)


#: Two (project, job) pairs ``<job>_<project>`` joins into one name.
JOINED_ALIKE = (("sales", "audit_daily"), ("daily_sales", "audit"))


@pytest.mark.parametrize("joined", [False, True])
def test_two_pairs_that_join_alike_load_together_with_distinct_names(
    cadenced, monkeypatch, tmp_path, joined
):
    """The job ``audit_daily`` of the dbt project ``sales`` and the job
    ``audit`` of ``daily_sales``, merged into one code location, load with
    distinct names. The pair: named ``<job>_<project>``, both jobs are
    ``audit_daily_sales`` and Dagster refuses the location."""

    import dagster as dg

    from exmergo_dex_core.dagster import ejected
    from exmergo_dex_core.orchestration_schedule import read_schedule

    fixture, definitions = cadenced
    if joined:
        monkeypatch.setattr(
            ejected, "job_name", lambda job, project: f"{job}_{project}"
        )
    manifest = json.loads(
        (fixture.dbt_dir / "target" / "manifest.json").read_text(encoding="utf-8")
    )
    where = ejected.placement(definitions, manifest)
    built_jobs = []
    for project, job in JOINED_ALIKE:
        path = tmp_path / project / "dex_schedule.yml"
        path.parent.mkdir()
        path.write_text(
            SCHEDULE_TEXT + _job(job, "tag:dex_scheduled tag:dex_monitor"),
            encoding="utf-8",
            newline="\n",
        )
        named = {
            **manifest,
            "metadata": {**manifest["metadata"], "project_name": project},
        }
        built_jobs += [
            job
            for job in ejected.build_jobs(
                read_schedule(path), named, where, project=None
            )
            if job.built
        ]
    location = dg.Definitions(
        assets=list(definitions.assets or []),
        jobs=[job.definition for job in built_jobs],
        schedules=[job.schedule for job in built_jobs],
    )
    if joined:
        with pytest.raises(Exception, match="audit_daily_sales"):
            dg.Definitions.validate_loadable(location)
        return
    dg.Definitions.validate_loadable(location)
    assert [job.dagster_name for job in built_jobs] == [
        "audit_daily_sales_fa014521",
        "audit_daily_sales_c6b0a619",
    ]
    assert len({job.schedule.name for job in built_jobs}) == 2
    # Each entry keeps the name dex_schedule.yml gives it.
    assert [job.job.name for job in built_jobs] == ["audit_daily", "audit"]


# --- the exclusion reaches the held-out tests alone ------------------------------

#: A model in a folder named as a held-out test of the folder above
#: (``models/staging/scheduled_fails/``), so its fqn begins with the test's.
UNDER_A_TEST = "under_a_test_name"
UNDER_A_TEST_CHECK = "under_a_test_name_passes"
#: A table model under a held-out test that passes
#: (``models/staging/scheduled_passes/``, #1887), with a job of that test alone.
UNDER_A_PASSING_TEST = "unexpected_write"
PASSING_JOB = "passing_only"
#: A model of the held-out test's own name in the test's folder: its fqn is
#: the test's (``analytics.staging.scheduled_fails``).
SAME_FQN_MODEL = f"model.{PROJECT_NAME}.{SCHEDULED_FAILS}"


@pytest.fixture(scope="module")
def colliding(built, tmp_path_factory):
    """The cadenced fixture with :data:`UNDER_A_TEST` and an every-run test of
    its own, under ``models/staging/scheduled_fails/``: the test
    ``scheduled_fails`` (``models/staging/_staging.yml``) has the fqn
    ``analytics.staging.scheduled_fails``, which begins the model's. Beside
    them, :data:`SAME_FQN_MODEL`, a model of that fqn exactly, and
    :data:`UNDER_A_PASSING_TEST` with :data:`PASSING_JOB`."""

    fixture = _copy(built("cadenced"), tmp_path_factory.mktemp("colliding"))
    folder = fixture.dbt_dir / "models" / "staging" / SCHEDULED_FAILS
    folder.mkdir()
    (folder.parent / f"{SCHEDULED_FAILS}.sql").write_text(
        "select 1 as id\n", encoding="utf-8"
    )
    (folder / f"{UNDER_A_TEST}.sql").write_text("select 1 as id\n", encoding="utf-8")
    (folder / f"_{UNDER_A_TEST}.yml").write_text(
        "version: 2\n\n"
        + yaml.safe_dump(
            {
                "models": [
                    {
                        "name": UNDER_A_TEST,
                        "data_tests": [
                            {
                                "always": {
                                    "name": UNDER_A_TEST_CHECK,
                                    "arguments": {"fail": False},
                                }
                            }
                        ],
                    }
                ]
            }
        ),
        encoding="utf-8",
    )
    passing = folder.parent / SCHEDULED_PASSES
    passing.mkdir()
    (passing / f"{UNDER_A_PASSING_TEST}.sql").write_text(
        "{{ config(materialized='table') }}\nselect 1 as id\n", encoding="utf-8"
    )
    _with_jobs(fixture, _job(PASSING_JOB, SCHEDULED_PASSES))
    return fixture, load_definitions(fixture)


def _tests_run(nodes: dict[str, str]) -> set[str]:
    return {_name(u) for u in nodes if not u.startswith("model.")}


def test_a_model_under_a_held_out_tests_name_is_still_built(colliding):
    fixture, definitions = colliding
    before = run_results(fixture.root)
    run = materialize(definitions, [PARENT, UNDER_A_TEST, SCHEDULED_FAILS])
    nodes = nodes_run(fixture.root, before)
    assert {PARENT, UNDER_A_TEST, UNDER_A_TEST_CHECK} <= _names(nodes)
    assert SAME_FQN_MODEL in nodes
    assert {UNDER_A_TEST, SCHEDULED_FAILS} <= set(run.materialized)
    # The held-out test is still left out.
    assert not _tests_run(nodes) & HELD_OUT


def _run_to_dbts_end(definitions: Any, name: str) -> Any:
    """Run the job ``name`` and wait for each dbt it started: dbt runs on to
    its end after Dagster fails the run (#1887)."""

    from dagster_dbt import DbtCliResource

    started = []
    cli = DbtCliResource.cli

    def keeping(self, *args, **kwargs):
        started.append(cli(self, *args, **kwargs))
        return started[-1]

    with pytest.MonkeyPatch.context() as patched:
        patched.setattr(DbtCliResource, "cli", keeping)
        run = run_job(definitions, name)
    for invocation in started:
        invocation.process.wait(timeout=600)
    return run


@pytest.mark.parametrize("threshold", [None, 0])
def test_a_job_whose_tests_name_begins_a_models_builds_no_model(
    colliding, built, threshold, monkeypatch
):
    """On the command line, and in the selector dagster-dbt generates over its
    threshold (#1887), read from the warehouse's catalog. The pairs: a
    materializing run passes no flag, and the job without it writes the table,
    then fails."""

    from exmergo_dex_core.dagster import component
    from exmergo_dex_core.dagster.ejected import job_name

    from .partition_runs import dbt_args_since, drop_relation, relation_exists
    from .test_exclude_by_tag import FOLDED, _folding

    fixture, definitions = colliding
    # The copy's profile still names the built fixture's warehouse.
    warehouse = built("cadenced")
    job = job_name(PASSING_JOB, PROJECT_NAME)
    before = run_results(fixture.root)
    with _folding(threshold) as seen:
        assert PARENT in materialize(definitions, [PARENT]).materialized
    assert any(FOLDED in line for line in seen) is (threshold is not None)
    assert [a["resource_types"] for a in dbt_args_since(fixture, before)] == [[]]
    before = run_results(fixture.root)
    with _folding(threshold) as seen:
        run = _run_to_dbts_end(definitions, job)
    assert not relation_exists(warehouse, "main", UNDER_A_PASSING_TEST)
    assert any(FOLDED in line for line in seen) is (threshold is not None)
    assert run.success and run.materialized == ()
    assert [c.check for c in run.checks] == [SCHEDULED_PASSES]
    assert _names(nodes_run(fixture.root, before)) == {SCHEDULED_PASSES}
    args = dbt_args_since(fixture, before)
    assert [a["resource_types"] for a in args] == [["test"]]

    monkeypatch.setattr(component, "materialization_args", lambda context, where: [])
    try:
        with _folding(threshold):
            unflagged = _run_to_dbts_end(definitions, job)
        assert relation_exists(warehouse, "main", UNDER_A_PASSING_TEST)
        assert not unflagged.success and unflagged.materialized == ()
    finally:
        # The module's copies share this warehouse.
        drop_relation(warehouse, "main", UNDER_A_PASSING_TEST)


def test_a_run_of_checks_alone_is_restricted_where_nothing_is_held_out():
    """A check launched by hand in a location with no held-out test (#1887)."""

    from types import SimpleNamespace

    from exmergo_dex_core.dagster.ejected import materialization_args

    checks_alone = SimpleNamespace(selected_asset_keys=set())
    assert materialization_args(checks_alone, None) == ["--resource-type", "test"]
    materializing = SimpleNamespace(selected_asset_keys={PARENT})
    assert materialization_args(materializing, None) == []


@pytest.mark.parametrize(
    ("cli_args", "recorded"),
    [
        (["run"], ("run", [])),
        (["build", "--resource-type", "model"], ("build", ["model"])),
        (["build", "--resource-types=model"], ("build", ["model"])),
    ],
)
def test_a_job_is_passed_no_flag_its_cli_args_refuse_or_settle(
    cadenced, built, tmp_path, cli_args, recorded
):
    """`dbt run` has no ``--resource-type``, and one the component's own
    ``cli_args`` pass stands, never widened to tests: the job still runs dbt,
    which finds nothing to run, as before #1887."""

    from .partition_runs import dbt_args_since

    fixture = _copy(built("cadenced"), tmp_path)
    document = yaml.safe_load(fixture.defs_yaml.read_text(encoding="utf-8"))
    document["attributes"]["cli_args"] = cli_args
    fixture.defs_yaml.write_text(yaml.safe_dump(document), encoding="utf-8")
    definitions = load_definitions(fixture, refresh=False)
    before = run_results(fixture.root)
    run = run_job(definitions, DAGSTER_JOB)
    assert run.success and run.materialized == ()
    args = dbt_args_since(fixture, before)
    assert [(a["which"], a.get("resource_types") or []) for a in args] == [recorded]


def test_a_bare_fqn_exclusion_drops_the_model_under_the_test(colliding, monkeypatch):
    """The pair: excluded by its bare fqn, as dbt reads a dotted selector, the
    test takes the model under it and that model's every-run test with it,
    and the model of its own fqn."""

    from exmergo_dex_core.dagster import ejected

    fixture, _ = colliding
    monkeypatch.setattr(
        ejected,
        "selector_for_test",
        lambda fqn, name=None: ".".join(str(part) for part in fqn),
    )
    definitions = load_definitions(fixture, refresh=False)
    before = run_results(fixture.root)
    materialize(definitions, [PARENT, UNDER_A_TEST, SCHEDULED_FAILS])
    nodes = nodes_run(fixture.root, before)
    assert PARENT in _names(nodes)
    assert not _names(nodes) & {UNDER_A_TEST, UNDER_A_TEST_CHECK}
    assert SAME_FQN_MODEL not in nodes


def test_a_selector_reaches_its_test_alone_as_dbt_reads_it():
    """Read with dbt-core's own ``fqn`` matcher: the selector reaches the
    test's fqn and neither a longer one nor a sibling, a wildcard character in
    a name is matched as itself, and a space or a comma, which dbt reads as a
    union or an intersection, never reaches the selection string. The pair is
    the bare fqn, which reaches the longer one."""

    from dbt.graph.selector_methods import is_selected_node

    from exmergo_dex_core.dagster.ejected import selector_for_test

    def reaches(selector: str, fqn: list[str]) -> bool:
        value = selector.removeprefix("fqn:").removesuffix(",resource_type:test")
        return is_selected_node(fqn, value, False)

    audit = selector_for_test(["shop", "staging", "audit"])
    assert audit == "fqn:shop.staging.audi[t],resource_type:test"
    assert reaches(audit, ["shop", "staging", "audit"])
    assert not reaches(audit, ["shop", "staging", "audit", "customers"])
    assert not reaches(audit, ["shop", "staging", "audit_daily"])
    assert reaches("fqn:shop.staging.audit", ["shop", "staging", "audit", "x"])
    starred = selector_for_test(["shop", "my dir,x", "a*b"])
    assert " " not in starred and starred.count(",") == 1
    assert reaches(starred, ["shop", "my dir,x", "a*b"])
    assert not reaches(starred, ["shop", "my dir,x", "aXb"])


def _twinned(fixture: OrchestrationFixture) -> tuple[dict, str, str]:
    """The fixture's manifest with a test that is not held out whose fqn,
    without its project, is ``scheduled_fails``' fqn: dbt allows two tests of
    one name, and its ``fqn`` method also matches a node's fqn without its
    first part."""

    manifest = json.loads(
        (fixture.dbt_dir / "target" / "manifest.json").read_text(encoding="utf-8")
    )
    (held,) = (
        u for u, n in manifest["nodes"].items() if n.get("name") == SCHEDULED_FAILS
    )
    twin = copy.deepcopy(manifest["nodes"][held])
    twin_id = f"{held}0"
    twin["unique_id"] = twin_id
    twin["fqn"] = [PROJECT_NAME, *twin["fqn"]]
    twin["tags"] = []
    twin["config"]["tags"] = []
    manifest["nodes"][twin_id] = twin
    manifest["child_map"][twin_id] = []
    return manifest, held, twin_id


@pytest.mark.parametrize("guarded", [True, False])
def test_a_held_out_test_no_selector_can_reach_alone_is_left_in(
    cadenced, monkeypatch, guarded
):
    """Read with dbt's own selection over the manifest: the exclusion reaches
    the held-out tests it names and nothing else; one sharing its fqn with a
    test that is not held out is left in the materialization. The pair:
    without that guard, its selector reaches the other test too."""

    from dagster_dbt.utils import select_unique_ids

    from exmergo_dex_core.dagster import ejected

    fixture, definitions = cadenced
    if not guarded:
        monkeypatch.setattr(ejected, "_selects", lambda selector, fqn: False)
    manifest, held, twin = _twinned(fixture)
    where = ejected.placement(definitions, manifest)
    reached = set(select_unique_ids(" ".join(where.exclude), "", "", None, manifest))
    if guarded:
        assert where.inseparable == (held,)
        assert reached == set(where.held_out) - {held}
        return
    assert where.inseparable == ()
    assert twin in reached


# --- the eject -------------------------------------------------------------------


def test_an_ejected_location_holds_the_same_split(cadenced, built, tmp_path):
    from .test_eject import _eject

    _, component = cadenced
    ejected = _copy(built("cadenced"), tmp_path)
    _eject(ejected)
    definitions = load_definitions(ejected)
    assert {n: c.blocking for n, c in _check_specs(definitions).items()} == {
        n: c.blocking for n, c in _check_specs(component).items()
    }
    selected = {}
    for name, side in (("component", component), ("ejected", definitions)):
        schedule = side.resolve_schedule_def(DAGSTER_SCHEDULE)
        assert (schedule.cron_schedule, schedule.execution_timezone) == (
            "0 3 * * *",
            "Europe/Rome",
        )
        job = side.resolve_job_def(DAGSTER_JOB)
        selected[name] = sorted(
            key.to_user_string() for key in job.asset_layer.asset_graph.asset_check_keys
        )
    # The eject does not carry Dex verify's checks (#1728): the component's
    # job holds them beside the held-out tests, the ejected job does not.
    dex_checks = {
        key.to_user_string()
        for checks_def in component.asset_checks or ()
        for key in checks_def.check_keys
    }
    assert dex_checks
    assert not dex_checks & set(selected["ejected"])
    assert [k for k in selected["component"] if k not in dex_checks] == selected[
        "ejected"
    ]
    # The materialization leaves the held-out tests out, as the component's does.
    before = run_results(ejected.root)
    materialize(definitions, [PARENT])
    ran = _names(nodes_run(ejected.root, before))
    assert PARENT in ran and not ran & HELD_OUT
    assert ran >= IN_MATERIALIZATION
    # Its job is restricted to tests, as the component's is (#1887).
    from .partition_runs import dbt_args_since

    before = run_results(ejected.root)
    # Not success: the fixture's job holds tests that fail by design.
    assert run_job(definitions, DAGSTER_JOB).materialized == ()
    assert all(u.startswith("test.") for u in nodes_run(ejected.root, before))
    args = dbt_args_since(ejected, before)
    assert [a["resource_types"] for a in args] == [["test"]]
