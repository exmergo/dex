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

import shutil
from dataclasses import replace
from datetime import UTC, datetime
from pathlib import Path

import pytest
import yaml

from .fixture import (
    BOTH_CADENCES,
    CHILD_MODEL,
    CHILD_TEST,
    DUPLICATED_KEY_TEST,
    EVERY_RUN_TEST,
    MARKER_ONLY,
    MONITOR_AT_ERROR,
    MONITOR_STAND_IN,
    SCHEDULED_FAILS,
    SCHEDULED_JOB,
    SCHEDULED_PASSES,
    SCHEDULED_WARNS,
    STAGING_YML,
    TAG_ONLY,
    OrchestrationFixture,
    requires_orchestration,
)
from .harness import (
    load_definitions,
    materialize,
    nodes_run,
    run_job,
    run_results,
)

pytestmark = requires_orchestration

PARENT = "stg_order_items"
#: The tests held out of the materialization, by name.
HELD_OUT = {
    SCHEDULED_FAILS,
    SCHEDULED_PASSES,
    SCHEDULED_WARNS,
    MONITOR_STAND_IN,
    TAG_ONLY,
    MONITOR_AT_ERROR,
    MARKER_ONLY,
}
#: The held-out tests the derived job's select reaches: a monitor by its tag.
IN_JOB = HELD_OUT - {MARKER_ONLY}
#: The tests on the parent that run in its materialization, by name.
IN_MATERIALIZATION = {
    BOTH_CADENCES,
    EVERY_RUN_TEST,
    DUPLICATED_KEY_TEST,
    "not_null_stg_order_items_order_item_id",
}


@pytest.fixture(scope="module")
def cadenced(built):
    fixture = built("cadenced")
    return fixture, load_definitions(fixture)


def _check_specs(definitions) -> dict:
    return {
        check.name: check
        for assets_def in definitions.assets
        for check in assets_def.check_specs
    }


def _names(nodes: dict[str, str]) -> set[str]:
    """Test and model names from ``run_results.json`` unique ids."""

    return {unique_id.split(".")[2] for unique_id in nodes}


def _copy(fixture: OrchestrationFixture, into: Path) -> OrchestrationFixture:
    root = into / "copy"
    shutil.copytree(fixture.root, root, ignore=shutil.ignore_patterns("*.duckdb*"))
    return replace(fixture, root=root)


# --- where each test runs ---------------------------------------------------------


def test_a_held_out_test_does_not_run_in_a_materialization(cadenced):
    fixture, definitions = cadenced
    before = run_results(fixture.root)
    run = materialize(definitions, [PARENT])
    ran = _names(nodes_run(fixture.root, before))
    assert PARENT in ran
    assert not ran & HELD_OUT
    assert not {c.check for c in run.checks} & HELD_OUT
    # The pair: the every-run tests, and Dex's own every-run one on shipments
    # below, run in the same materialization.
    assert IN_MATERIALIZATION <= ran
    assert IN_MATERIALIZATION <= {c.check for c in run.checks}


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
    before = run_results(fixture.root)
    run = run_job(definitions, SCHEDULED_JOB)
    nodes = nodes_run(fixture.root, before)
    assert _names(nodes) == IN_JOB
    assert all(unique_id.startswith("test.") for unique_id in nodes)
    assert run.materialized == ()
    assert {c.check for c in run.checks} == IN_JOB
    # The job's select reaches order_item_lines (tagged dex_scheduled) and its
    # own test, by dbt's eager selection: neither runs in the job.
    assert CHILD_MODEL not in _names(nodes)
    assert CHILD_TEST not in _names(nodes)


# --- blocking ------------------------------------------------------------------


def test_a_monitor_never_blocks_and_an_error_severity_test_does(cadenced):
    _, definitions = cadenced
    checks = _check_specs(definitions)
    for monitor in (MONITOR_STAND_IN, MARKER_ONLY, TAG_ONLY, MONITOR_AT_ERROR):
        assert not checks[monitor].blocking, monitor
    assert checks["not_null_stg_order_items_order_item_id"].blocking
    assert checks[EVERY_RUN_TEST].blocking


@pytest.mark.parametrize("held_out_blocks", [True, False])
def test_probe_a_held_out_blocking_check_after_a_passing_job(
    built, tmp_path, monkeypatch, held_out_blocks
):
    """Probe: with every held-out test passing, run the job, then materialize
    the parent, then ask whether the child runs on its tick."""

    import dagster as dg

    from exmergo_dex_core import check_cadence
    from exmergo_dex_core.dagster import component

    if not held_out_blocks:
        monkeypatch.setattr(
            component,
            "blocks",
            lambda node: check_cadence.blocks(node)
            and not check_cadence.held_out(node),
        )
    fixture = _copy(built("cadenced"), tmp_path)
    path = fixture.dbt_dir / STAGING_YML
    path.write_text(
        path.read_text(encoding="utf-8").replace("fail: true", "fail: false"),
        encoding="utf-8",
    )
    definitions = load_definitions(fixture)
    selection = dg.AssetSelection.assets(CHILD_MODEL)
    with dg.DagsterInstance.ephemeral() as instance:
        before = dg.evaluate_automation_conditions(
            defs=definitions,
            instance=instance,
            asset_selection=selection,
            evaluation_time=datetime(2026, 1, 5, 5, 0, tzinfo=UTC),
        )
        materialize(definitions, [PARENT], instance)
        job = run_job(definitions, SCHEDULED_JOB, instance)
        materialize(definitions, [PARENT], instance)
        after = dg.evaluate_automation_conditions(
            defs=definitions,
            instance=instance,
            asset_selection=selection,
            evaluation_time=datetime(2026, 1, 5, 5, 45, tzinfo=UTC),
            cursor=before.cursor,
        )
        out = Path("C:/Users/danay/AppData/Local/Temp/claude/s/053956142516/scratchpad")
        (out / f"probe_{held_out_blocks}.txt").write_text(
            f"REQUESTED {after.get_num_requested(dg.AssetKey(CHILD_MODEL))}\n"
            f"JOB { [(c.check, c.passed, c.blocking) for c in job.checks] }\n"
        )
