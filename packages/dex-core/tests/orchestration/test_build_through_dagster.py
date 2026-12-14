"""``transform build --for-plan`` materializes an orchestration plan through
Dagster, on the dev target (#1726).

Real Dagster and real dbt over the orchestration fixture, opt-in with
``DEX_TEST_ORCHESTRATION=1`` as every test in this folder is. Each acceptance
is a pair: a case built to break the guarantee, which must fail, and one built
to hold it, which must pass. "Built" and "skipped" are read from what Dagster
and dbt did: ``data.completion.orchestration`` is derived from the run's
``ASSET_MATERIALIZATION`` and ``ASSET_CHECK_EVALUATION`` events together with
the ``run_results.json`` the run's own dbt wrote, and the tests read that file
too.

Every test builds into its own copy of the fixture, warehouse included, so no
two share a DuckDB file.

The parts that need no Dagster (which plans take the path, the selection, the
static refusals, the record and its budget) are in
``tests/transform/test_orchestration_build.py``.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import textwrap

import pytest

from .build_through import (
    BROKEN_SQL,
    FIXED_SQL,
    NEW_ENTRY,
    NEW_MODEL,
    PARENT,
    add_output,
    applied_plan,
    build,
    by_model,
    copy_fixture,
    dg_check_defs,
    fresh_build,
    model_edit,
    run_results,
    schedule_edit,
    with_config,
)
from .fixture import (
    CHILD_MODEL,
    DUPLICATED_KEY_TEST,
    SCHEDULE_TEXT,
    requires_orchestration,
)

pytestmark = requires_orchestration

# --- acceptance 1: a new schedule entry over a broken model -------------------------


def test_a_new_entry_over_a_broken_model_fails_the_build_naming_it(
    built, tmp_path, capfd
):
    fixture = copy_fixture(built("scheduled"), tmp_path)
    plan_id = applied_plan(
        fixture,
        model_edit(NEW_MODEL, BROKEN_SQL),
        schedule_edit(fixture, SCHEDULE_TEXT + NEW_ENTRY),
    )
    capfd.readouterr()
    result = build(fixture, plan_id)
    out, err = capfd.readouterr()
    # The CLI's stdout is one envelope, and dbt's own words reach no stream:
    # dagster-dbt's echo is kept off stdout, Dagster's console logger is held
    # silent, and the build reports dbt's message redacted, as a plain build does.
    assert NEW_MODEL not in out + err
    assert "no_such_column" not in out + err
    completion = result.completion
    assert result.summary["success"] is False
    assert [b.node for b in completion.blockers] == [NEW_MODEL]
    assert completion.deliverables.failed.names == [NEW_MODEL]
    assert completion.deliverables.built.count == 0
    assert completion.orchestration.mode == "dev_build"
    assert by_model(completion)[NEW_MODEL].status == "failed"
    assert completion.orchestration.materialized == 0
    statuses = {r["unique_id"]: r["status"] for r in run_results(fixture)["results"]}
    assert statuses[f"model.analytics.{NEW_MODEL}"] == "error"


def test_the_fixed_plan_builds_and_its_models_are_built(built, tmp_path):
    fixture = copy_fixture(built("scheduled"), tmp_path)
    plan_id = applied_plan(
        fixture,
        model_edit(NEW_MODEL, FIXED_SQL),
        schedule_edit(fixture, SCHEDULE_TEXT + NEW_ENTRY),
    )
    result = build(fixture, plan_id)
    completion = result.completion
    assert result.summary["success"] is True, result.summary
    assert completion.blockers == []
    assert completion.deliverables.built.names == [NEW_MODEL]
    assert by_model(completion)[NEW_MODEL].status == "built"
    assert completion.orchestration.run == "succeeded"
    assert completion.orchestration.agrees is True
    # Read from the run itself: one materialization, and dbt's own result.
    assert completion.orchestration.materialized == 1
    results = run_results(fixture)
    assert {r["unique_id"]: r["status"] for r in results["results"]}[
        f"model.analytics.{NEW_MODEL}"
    ] == "success"
    assert results["args"]["target"] == "dev"
    assert completion.orchestration.mode == "dev_build"
    # --verify ran on what the run built.
    assert completion.verification.ran is True


# --- acceptance 2: a prod target is refused before Dagster is imported -----------


@pytest.fixture(scope="module")
def guarded(built, tmp_path_factory):
    """A copy with a production target named like nothing production
    (``analytics``) and a dev target that is not ``dev`` (``ci``), and an
    applied plan that touched orchestration."""

    fixture = copy_fixture(built("scheduled"), tmp_path_factory.mktemp("guarded"))
    with_config(fixture, dbt_prod_target="analytics", dbt_target="ci")
    add_output(fixture, "ci")
    add_output(fixture, "analytics")
    plan_id = applied_plan(
        fixture,
        model_edit(NEW_MODEL, FIXED_SQL),
        schedule_edit(fixture, SCHEDULE_TEXT + NEW_ENTRY),
    )
    return fixture, plan_id


@pytest.mark.parametrize(
    ("target", "refusal"),
    [
        ("prod", "looks like production"),
        ("PROD", "looks like production"),
        ("production", "looks like production"),
        ("main", "looks like production"),
        ("analytics", "is the production target"),
    ],
)
def test_a_target_the_guard_refuses_is_refused_before_dagster_is_imported(
    guarded, tmp_path, target, refusal
):
    fixture, plan_id = guarded
    found = fresh_build(fixture, plan_id, target, tmp_path)
    assert found["outcome"].startswith("ProdTargetRefusedError"), found
    assert refusal in found["outcome"]
    assert found["dagster"] == []


def test_the_configured_dev_target_runs_through_dagster_on_that_target(
    guarded, tmp_path
):
    fixture, plan_id = guarded
    found = fresh_build(fixture, plan_id, "ci", tmp_path)
    assert found["outcome"] == "built", found
    assert "dagster" in found["dagster"]
    assert run_results(fixture)["args"]["target"] == "ci"


def test_values_free_mode_refuses_the_build_before_dagster_is_imported(
    guarded, tmp_path
):
    fixture, plan_id = guarded
    script = tmp_path / "values_free.py"
    script.write_text(
        textwrap.dedent(
            """\
            import contextlib, io, json, sys
            from exmergo_dex_core.cli import main

            out = io.StringIO()
            with contextlib.redirect_stdout(out):
                main(["transform", "build", "--target", "ci", "--for-plan",
                      sys.argv[1]])
            envelope = json.loads(out.getvalue())
            print(json.dumps({
                "status": envelope["status"],
                "code": (envelope.get("data") or {}).get("code"),
                "dagster": sorted(m for m in sys.modules
                                  if m.split(".")[0].startswith("dagster")),
            }))
            """
        ),
        encoding="utf-8",
    )
    done = subprocess.run(  # noqa: S603 - this interpreter, a script it wrote
        [sys.executable, str(script), plan_id],
        cwd=fixture.root,
        env={**os.environ, "DEX_RESULT_MODE": "values_free"},
        capture_output=True,
        text=True,
        timeout=300,
        check=False,
    )
    assert done.returncode == 0, done.stderr
    found = json.loads(done.stdout.strip().splitlines()[-1])
    assert found["status"] == "error"
    assert found["code"] == "command_not_values_free"
    assert found["dagster"] == []


# --- acceptance 3: the dev-target project loads only in Dex's build ----------------


CHANGED_ORDERS = SCHEDULE_TEXT.replace('cron: "0 5 * * *"', 'cron: "15 5 * * *"', 1)


def test_the_dev_target_project_refuses_to_load_underdg_check_defs(built, tmp_path):
    fixture = copy_fixture(built("dev_target"), tmp_path)
    checked = dg_check_defs(fixture)
    assert checked.returncode != 0
    assert "is the dev target Dex builds into" in checked.stdout + checked.stderr


def test_the_same_project_loads_and_materializes_under_this_build(built, tmp_path):
    fixture = copy_fixture(built("dev_target"), tmp_path)
    plan_id = applied_plan(fixture, schedule_edit(fixture, CHANGED_ORDERS))
    result = build(fixture, plan_id)
    assert result.summary["success"] is True, result.summary
    assert by_model(result.completion)["stg_orders"].status == "built"
    assert result.completion.orchestration.materialized == 1
    # The build left deployment as it was: dg check defs still refuses.
    assert dg_check_defs(fixture).returncode != 0


# --- acceptance 4: a failing blocking test skips its children ----------------------

CHANGED_PAIR = SCHEDULE_TEXT.replace("fail_window: 1d", "fail_window: 2d").replace(
    'cron: "30 6 * * *"', 'cron: "45 6 * * *"'
)


def test_a_failing_blocking_test_skips_its_children(built, tmp_path):
    fixture = copy_fixture(built("scheduled_error"), tmp_path)
    plan_id = applied_plan(fixture, schedule_edit(fixture, CHANGED_PAIR))
    result = build(fixture, plan_id)
    models = by_model(result.completion)
    assert models[CHILD_MODEL].status == "skipped"
    assert models[PARENT].status == "built"
    assert models[PARENT].blocking_failed == [DUPLICATED_KEY_TEST]
    assert result.completion.deliverables.skipped.count == 0  # coverage undetermined
    statuses = {r["unique_id"]: r["status"] for r in run_results(fixture)["results"]}
    assert statuses[f"model.analytics.{CHILD_MODEL}"] == "skipped"
    assert result.completion.orchestration.agrees is True
    # The two entries the plan changed, read against the schedule apply
    # recorded before it wrote the plan's, and nothing else.
    assert result.completion.orchestration.selected == 2


def test_with_the_test_at_warn_its_children_are_built(built, tmp_path):
    fixture = copy_fixture(built("scheduled"), tmp_path)
    plan_id = applied_plan(fixture, schedule_edit(fixture, CHANGED_PAIR))
    result = build(fixture, plan_id)
    models = by_model(result.completion)
    assert models[CHILD_MODEL].status == "built"
    assert models[PARENT].status == "built"
    # The warn test failed, and blocks nothing.
    assert models[PARENT].blocking_failed == []
    statuses = {r["unique_id"]: r["status"] for r in run_results(fixture)["results"]}
    assert statuses[f"model.analytics.{CHILD_MODEL}"] == "success"
    assert result.completion.orchestration.materialized == 2
    assert result.completion.orchestration.selected == 2
