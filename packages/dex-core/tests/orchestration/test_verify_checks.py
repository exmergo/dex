"""Dex verify as non-blocking asset checks on each dbt model (#1728), through
real Dagster and real dbt over the fixture's demo warehouse.

Opt-in with ``DEX_TEST_ORCHESTRATION=1``, which the fixture's CI job sets. Each
acceptance is a pair: a case built to break the guarantee, which must fail,
and one built to hold it, which must pass.

What ran is read from what Dagster recorded (``ASSET_CHECK_EVALUATION`` and its
``dex_verify`` entry), never from Dex's objects. The budget gate on a billed
connector, and the claims' keys, are ``tests/maintain/test_verify_codes.py``'s:
the fixture is DuckDB, which bills nothing.
"""

from __future__ import annotations

import json
from datetime import UTC, datetime
from typing import Any

import pytest

from .fixture import (
    CAPTURED_MODEL,
    CHILD_MODEL,
    GHOST_COLUMN,
    GRAPH,
    OrchestrationFixture,
    requires_orchestration,
)
from .harness import load_definitions, materialize, query, run_job

pytestmark = requires_orchestration

PARENT = "stg_order_items"
#: Dagster's name for the variant's job (:func:`.ejected.job_name`).
DAGSTER_JOB = "dex_scheduled_checks_analytics_e2eef67b"
#: Every model the variant builds.
MODELS = [
    "stg_orders",
    "stg_order_items",
    "stg_shipments",
    CHILD_MODEL,
    CAPTURED_MODEL,
    "metricflow_time_spine",
]


@pytest.fixture(scope="module")
def verified(built):
    """The variant, loaded, materialized once and its job run once, on one
    instance: what every test below reads."""

    import dagster as dg

    fixture = built("verified")
    definitions = load_definitions(fixture)
    with dg.DagsterInstance.ephemeral() as instance:
        run = materialize(definitions, MODELS, instance)
        job = run_job(definitions, DAGSTER_JOB, instance)
    return fixture, definitions, run, job


def _dex(checks) -> dict[tuple[str, str], Any]:
    """The Dex verify checks among ``checks``, by asset and kind (and column)."""

    out: dict[tuple[str, str], Any] = {}
    for check in checks:
        entry = check.dex_verify
        if entry is None:
            continue
        kind = entry["kind"] + (f":{entry['column']}" if entry["column"] else "")
        out[(check.asset, kind)] = check
    return out


def _specs(definitions) -> dict[str, Any]:
    return {
        spec.key.to_user_string(): spec
        for checks_def in definitions.asset_checks or ()
        for spec in checks_def.check_specs
        if "dex/claim" in (spec.metadata or {})
    }


def test_a_documented_column_never_built_fails_and_a_matching_contract_passes(
    verified,
):
    _, _, run, _ = verified
    checks = _dex(run.checks)
    broken = checks[(PARENT, "columns")]
    assert not broken.passed
    assert broken.severity == "ERROR"
    (finding,) = [
        f for f in broken.dex_verify["findings"] if f["code"] == "column_missing"
    ]
    assert finding["columns"] == [GHOST_COLUMN]
    # The pair: the time spine builds exactly the column it documents.
    held = checks[("metricflow_time_spine", "columns")]
    assert held.passed
    assert held.dex_verify["status"] == "passed"
    assert held.dex_verify["version"] == 2
    assert held.dex_verify["relation"].endswith(".metricflow_time_spine")


def test_the_free_classes_run_in_the_materialization_and_the_paid_ones_do_not(
    verified,
):
    _, _, run, job = verified
    in_run = {entry["cadence"] for entry in (c.dex_verify for c in run.checks) if entry}
    assert in_run == {"materialization"}
    kinds = {key[1].split(":")[0] for key in _dex(run.checks)}
    assert kinds == {"relation", "columns", "row_population"}
    # The pair: the scheduled job runs the paid ones, and no free one.
    in_job = {entry["cadence"] for entry in (c.dex_verify for c in job.checks) if entry}
    assert in_job == {"scheduled"}
    assert (CAPTURED_MODEL, "deadline:captured_at") in _dex(job.checks)
    assert ("stg_shipments", "grain") in _dex(job.checks)


def test_the_scheduled_job_materializes_nothing(verified):
    _, _, _, job = verified
    assert job.success
    assert job.materialized == ()


def test_a_missed_business_deadline_warns_and_a_missed_capture_deadline_errors(
    verified,
):
    _, _, _, job = verified
    checks = _dex(job.checks)
    business = checks[(CAPTURED_MODEL, "deadline:placed_on")]
    capture = checks[(CAPTURED_MODEL, "deadline:captured_at")]
    for check in (business, capture):
        assert not check.passed
        (finding,) = check.dex_verify["findings"]
        assert (finding["code"], finding["reason"]) == ("deadline_missed", "not_today")
    assert business.severity == "WARN"
    assert capture.severity == "ERROR"


def test_every_dex_check_is_non_blocking(verified):
    _, definitions, run, job = verified
    specs = _specs(definitions)
    assert specs
    assert not any(spec.blocking for spec in specs.values())
    assert not any(c.blocking for c in run.checks + job.checks if c.dex_verify)


def _child_requested(definitions_by_side: dict[str, Any], fixture) -> dict[str, int]:
    """Materialize the parent (its ``columns`` check fails at ERROR), then
    evaluate the child's condition across its 06:30 Europe/Rome tick."""

    import dagster as dg

    selection = dg.AssetSelection.assets(CHILD_MODEL)
    out: dict[str, int] = {}
    for side, definitions in definitions_by_side.items():
        with dg.DagsterInstance.ephemeral() as instance:
            before = dg.evaluate_automation_conditions(
                defs=definitions,
                instance=instance,
                asset_selection=selection,
                evaluation_time=datetime(2026, 1, 5, 5, 0, tzinfo=UTC),
            )
            run = materialize(definitions, [PARENT], instance)
            (failed,) = [
                c
                for c in run.checks
                if c.asset == PARENT and (c.dex_verify or {}).get("kind") == "columns"
            ]
            assert not failed.passed and failed.severity == "ERROR"
            out[side] = dg.evaluate_automation_conditions(
                defs=definitions,
                instance=instance,
                asset_selection=selection,
                evaluation_time=datetime(2026, 1, 5, 5, 45, tzinfo=UTC),
                cursor=before.cursor,
            ).get_num_requested(dg.AssetKey(CHILD_MODEL))
    return out


def test_a_failed_dex_check_never_stops_the_child(verified):
    from exmergo_dex_core.dagster import verify_checks

    fixture, definitions, _, _ = verified
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(verify_checks, "BLOCKING", True)
        blocking = load_definitions(fixture, refresh=False)
    requested = _child_requested({"ruled": definitions, "blocking": blocking}, fixture)
    assert requested["ruled"] == 1
    # The pair: the same failure on a blocking check stops the child.
    assert requested["blocking"] == 0


def test_each_check_is_named_and_keyed_by_its_claim(verified):
    fixture, definitions, _, _ = verified
    specs = _specs(definitions)
    for key, spec in specs.items():
        claim = spec.metadata["dex/claim"]
        assert key.endswith(claim[:8]), key
    graph = json.loads((fixture.orchestration_dir / GRAPH).read_text())
    recorded = graph["dex_checks"]
    assert {f"{c['asset']}:{c['check']}" for c in recorded["checks"]} == set(specs)
    scheduled = [c for c in recorded["checks"] if c["cadence"] == "scheduled"]
    assert scheduled
    assert all(c["in_jobs"] == ["dex_scheduled_checks"] for c in scheduled)
    assert recorded["unscheduled"] == []


def test_with_no_scheduled_job_the_paid_checks_are_said_to_run_nowhere(built, tmp_path):
    import shutil
    from dataclasses import replace

    from .fixture import SCHEDULE_TEXT

    source = built("verified")
    root = tmp_path / "copy"
    shutil.copytree(source.root, root)
    fixture = replace(source, root=root)
    # The break: no jobs entry, so no job holds the paid checks.
    fixture.schedule.write_text(SCHEDULE_TEXT, encoding="utf-8", newline="\n")
    load_definitions(fixture)
    graph = json.loads((fixture.orchestration_dir / GRAPH).read_text())
    assert graph["dex_checks"]["unscheduled"]


def _table_values(fixture: OrchestrationFixture) -> set[str]:
    """Every text and timestamp value in the warehouse's tables, as written."""

    values: set[str] = set()
    columns = query(
        fixture,
        "select table_schema, table_name, column_name from information_schema.columns "
        "where data_type in ('VARCHAR', 'TIMESTAMP', 'DATE', "
        "'TIMESTAMP WITH TIME ZONE')",
    )
    for schema, table, column in columns:
        for (value,) in query(
            fixture,
            f'select distinct cast("{column}" as varchar) from "{schema}"."{table}" '  # noqa: S608
            f'where "{column}" is not null',
        ):
            values.add(str(value))
    return values


def _strings(value: Any) -> set[str]:
    """Every string anywhere in ``value``."""

    if isinstance(value, dict):
        return {s for inner in value.values() for s in _strings(inner)}
    if isinstance(value, list):
        return {s for inner in value for s in _strings(inner)}
    return {value} if isinstance(value, str) else set()


def test_no_dex_check_carries_a_value_from_the_tables(verified):
    fixture, _, run, job = verified
    entries = [c.dex_verify for c in run.checks + job.checks if c.dex_verify]
    values = _table_values(fixture)
    assert len(values) > 100
    # The calibration: an entry carrying a carrier's name, which the search
    # finds, so an empty answer below is not a search that cannot see.
    planted = json.loads(json.dumps(entries[0]))
    carrier = next(v for v in sorted(values) if "carrier" not in v and len(v) > 3)
    planted["findings"] = [{"code": "x", "columns": [carrier]}]
    assert _strings(planted) & values
    leaked = {s for entry in entries for s in _strings(entry)} & values
    assert leaked == set(), leaked
