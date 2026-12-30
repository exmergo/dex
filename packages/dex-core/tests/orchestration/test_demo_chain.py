"""The end-to-end acceptance on ``dex demo`` (#1744): #1716's *Done when*.

One chain, run once by the module's fixture, in the issue's order, and one test
per stage reading what that stage did:

1. Declare the mart's deadline and ``stg_order_items``' grain, which setup
   removed and the demo never declared.
2. Plan: the schedule is derived, and the code location loads (the plan's load
   check, ``dg check defs``, runs).
3. Apply, then build on dev through Dagster.
4. Run the schedule on one Dagster instance kept on disk: the automation
   conditions evaluated at fixed times and the runs they request, the
   observation sensor ticked with landed rows, and the scheduled-checks job.
5. The loader delivers the set-aside batch again.
6. The Dex grain check and the dbt unique test fail, and the diagnosis sensor
   writes its diagnosis.
7. ``maintain incidents`` reads the incident from the served instance, opened by
   Dagster, and ``maintain diagnose`` names ``duplicate_load``, agreeing with the
   sensor's entry.
8. A plan adds a partitioned model; a whole-range full refresh runs, then a
   one-week backfill as one run and one ``dbt build``, on the same instance.
   The run is the one Dagster launches for a backfill under the assets'
   single-run policy, which the test reads on the asset; no daemon runs here.

All of it under a guard that refuses any Python socket that is not loopback,
and any Python name lookup that would leave the machine, in this process and
every Python process it starts, with the plan load check's closed
loopback proxy set and Dagster's and dbt's telemetry off. Each "ran" is read
from what Dagster, dbt or the warehouse did. The break cases are their own
modules: ``test_demo_chain_breaks.py`` (no deadline, a broken code location, a
never-built partitioned model) and ``test_demo_chain_clean.py`` (a clean batch).

Opt-in with ``DEX_TEST_ORCHESTRATION=1``, like the rest of this folder.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import date, timedelta
from pathlib import Path
from typing import Any

import pytest
import yaml

from exmergo_dex_core.demo.project import MART_MODEL, PROJECT_DIR
from exmergo_dex_core.transform.orchestration_load_check import CLOSED_PROXY, LOOPBACK

from .demo_chain import (
    DEPLOY_SCHEMA,
    DEV_SCHEMA,
    MODELS,
    PARTITIONED_MODEL,
    RELATIONS_MACRO,
    ROLES,
    SHIPMENTS,
    STAGED,
    UNIQUE,
    Partitioned,
    PartitionedRun,
    Story,
    chain,
    entries,
    execute,
    network_guard,
    partitioned,
    query,
    run_partitions,
)
from .fixture import requires_orchestration
from .partition_runs import builds, failure, materialized, relation_reads

pytestmark = requires_orchestration

#: Step 8's shipments landed after the full refresh: one captured inside the
#: week, one the day before it.
IN_WEEK = "landed-in-week"
BEFORE_WEEK = "landed-before-week"


@dataclass
class Told:
    story: Story
    step: Partitioned
    full: PartitionedRun
    week: PartitionedRun
    attempts: list[dict[str, Any]]
    children: list[tuple[str, str]]


@pytest.fixture(scope="module")
def told(tmp_path_factory: pytest.TempPathFactory) -> Told:
    """The chain, steps 1 to 8, run once under the network guard."""

    from .harness import persistent_instance

    folder = tmp_path_factory.mktemp("chain")
    with network_guard(folder / "guard") as guard:
        story = chain(folder, guard, double_load=True)
        step = partitioned(story.made)
        first, last = step.keys[0], step.keys[-1]
        assert story.home is not None
        # Step 8 runs on the chain's own instance, after step 7 served it.
        with persistent_instance(story.home, pools={}) as instance:
            full = run_partitions(
                story.made, step, first, last, full_refresh=True, instance=instance
            )
            _land_around_the_week(story, step)
            week = run_partitions(
                story.made, step, *step.week, full_refresh=None, instance=instance
            )
        children = guard.children(story.control[1])
        return Told(story, step, full, week, guard.attempts(), children)


def _land_around_the_week(story: Story, step: Partitioned) -> None:
    week_start = date.fromisoformat(step.week[0])
    for shipment, day in (
        (IN_WEEK, week_start),
        (BEFORE_WEEK, week_start - timedelta(days=1)),
    ):
        stamp = f"timestamp '{day.isoformat()} 12:00:00'"
        execute(
            story.made,
            f"insert into {SHIPMENTS} (shipment_id, carrier, parcels, shipped_at, "  # noqa: S608
            f"loaded_at) values ('{shipment}', 'north', 1, {stamp}, {stamp})",
        )


def _checks(run: Any) -> dict[str, Any]:
    return {check.check: check for check in run.checks}


def _dex(run: Any) -> dict[tuple[str, str], Any]:
    """The Dex verify checks of a run, by asset and kind."""

    return {
        (check.asset, check.dex_verify["kind"]): check
        for check in run.checks
        if check.dex_verify is not None
    }


def _entry(plan: Any, model: str) -> dict[str, Any]:
    (found,) = (
        e for e in plan.data()["orchestration"]["entries"] if e.get("model") == model
    )
    return found


# --- no network -----------------------------------------------------------------------


def test_no_process_the_chain_started_reached_past_loopback(told: Told):
    """The guard ran in the processes the chain started (dbt, `dg check defs`,
    the webserver), so an empty record is a finding, not a guard that never
    started."""

    assert told.attempts == []
    assert ROLES - {role for _, role in told.children} == set(), told.children
    assert told.story.telemetry_enabled is False


def test_the_guard_refuses_a_planted_child_that_reaches_out(told: Told):
    """The positive control: a child started under the same environment tries
    a connection and the lookup `dbt --version` makes, and both are refused
    and recorded. It also shows what every child receives: the closed loopback
    proxy, loopback exempt from it, and both telemetry settings off."""

    done, attempts = told.story.control
    lines = done.stdout.splitlines()
    assert [line.split(":")[0] for line in lines] == ["env", "refused", "refused"], (
        lines
    )
    assert json.loads(lines[0].split(":", 1)[1]) == {
        "HTTPS_PROXY": CLOSED_PROXY,
        "NO_PROXY": LOOPBACK,
        "DO_NOT_TRACK": "1",
        "DBT_SEND_ANONYMOUS_USAGE_STATS": "False",
    }
    assert [(a["kind"], a["host"]) for a in attempts] == [
        ("connect", "192.0.2.1"),
        ("lookup", "pypi.org"),
    ]


# --- steps 1 and 2: the declarations, the derived schedule, the load ------------------


def test_step_1_the_declarations_land_in_the_project(told: Told):
    dbt = told.story.made.root / PROJECT_DIR
    mart = yaml.safe_load(
        (dbt / "models" / "marts" / f"{MART_MODEL}.yml").read_text("utf-8")
    )
    (model,) = mart["models"]
    (loaded_at,) = (c for c in model["columns"] if c["name"] == "loaded_at")
    freshness = loaded_at["config"]["meta"]["dex"]["freshness"]
    assert freshness["deadline"] == "07:00"
    assert freshness["timezone"] == "Europe/Rome"
    staged = [
        m
        for path in (dbt / "models" / "staging").glob("*.yml")
        for m in (yaml.safe_load(path.read_text("utf-8")) or {}).get("models") or []
        if m["name"] == STAGED
    ]
    assert [m["config"]["meta"]["dex"]["grain"] for m in staged] == [["order_item_id"]]


def test_step_2_the_plan_derives_the_deadline_and_the_location_loads(told: Told):
    report = told.story.plan.data()["orchestration"]
    assert report["load"] == {"status": "loaded", "command": "dg check defs"}
    assert report["written"] is True
    entry = _entry(told.story.plan, MART_MODEL)
    assert entry["evidence"]["kind"] == "declaration"
    assert entry["evidence"]["field"] == "freshness.deadline"
    assert entry["tz"] == "Europe/Rome"
    assert entry["freshness"]["deadline_cron"] == "0 7 * * *"
    # The file the plan wrote is the one Dagster then read.
    schedule = told.story.made.schedule.read_text("utf-8")
    assert 'deadline_cron: "0 7 * * *"' in schedule


# --- step 3: apply, then the dev build through Dagster --------------------------------


def test_step_3_the_dev_build_ran_dbt_through_dagster_into_the_dev_target(told: Told):
    story = told.story
    orchestration = story.build.completion.orchestration
    assert orchestration is not None and orchestration.mode == "dev_build"
    # What dbt says it ran, read as soon as the build returned: one build on
    # the dev target, every node passing.
    (ran,) = story.build_runs
    assert ran["args"]["which"] == "build"
    assert ran["args"]["target"] == "dev"
    # Started by the Dagster component: dbt was handed the project through the
    # orchestration project's `project_dir` (`../dbt` from it), where Dex's
    # own build names the dbt project directly.
    project_dir = Path(ran["args"]["project_dir"])
    assert "orchestration" in project_dir.parts
    assert project_dir.resolve() == story.made.dbt_dir.resolve()
    statuses = set(ran["results"].values())
    assert statuses <= {"success", "pass"}, ran["results"]
    built = {uid.split(".")[-1] for uid in ran["results"] if uid.startswith("model.")}
    assert built == set(MODELS)
    # What the warehouse holds: every model in the dev schema, none before.
    for model in MODELS:
        assert (DEV_SCHEMA, model) not in story.dev_before
        assert (DEV_SCHEMA, model) in story.dev_after
    # The engine's own verdict: a run Dagster fails after dbt exits 0 leaves
    # dbt's and the warehouse's readings above as they are.
    assert story.build.summary["success"] is True, story.build.summary


# --- step 4: the schedule -------------------------------------------------------------


def test_step_4_the_conditions_request_the_chain_at_their_ticks(told: Told):
    runs = told.story.evaluations
    assert runs["day 0, before the ticks"].requested == ()
    assert runs["day 0, after the ticks"].requested == (
        "metricflow_time_spine",
        STAGED,
        "stg_orders",
    )
    # The mart's chain waits for its observed source to land, then its parent.
    assert runs["day 0, the rows landed"].requested == ("stg_shipments",)
    assert runs["day 0, the parent built"].requested == (MART_MODEL,)
    for name in (
        "day 0, after the ticks",
        "day 0, the rows landed",
        "day 0, the parent built",
    ):
        run = runs[name].run
        assert run is not None and run.success, name
        assert run.materialized == runs[name].requested
    # What the warehouse holds: the runs built into the deployment's schema.
    built = {name for (schema, name) in _relations(told) if schema == DEPLOY_SCHEMA}
    assert set(MODELS) <= built


def _relations(told: Told) -> set[tuple[str, str]]:
    from .demo_chain import relations

    return set(relations(told.story.made))


def test_step_4_the_sensor_observes_a_baseline_then_the_landed_rows(told: Told):
    (baseline,) = entries(told.story.baseline, "dex_observation")
    assert baseline["status"] == "baseline"
    (landed,) = entries(told.story.landed, "dex_observation")
    assert landed["status"] == "new_data"
    assert landed["arrived_rows"] == 2


def test_step_4_every_check_class_the_demo_declares_runs(told: Told):
    clean = told.story.clean
    day_0 = [
        run
        for name, evaluation in told.story.evaluations.items()
        if name.startswith("day 0") and (run := evaluation.run) is not None
    ]
    # Every-run dbt tests, in the run that materializes their model, all
    # passing with the batch set aside.
    tests = [c for run in day_0 for c in run.checks if c.dex_verify is None]
    assert {c.check for c in tests} >= {UNIQUE, "unique_stg_orders_order_id"}
    assert all(c.passed for c in tests), [c.check for c in tests if not c.passed]
    # Dex's free checks after each materialization: every model the runs
    # built has its relation checked, and the order items every free class.
    free = {
        (asset, kind)
        for run in day_0
        for (asset, kind), check in _dex(run).items()
        if check.dex_verify["cadence"] == "materialization"
    }
    built = {asset for run in day_0 for asset in run.materialized}
    assert built == set(MODELS)
    assert {(asset, "relation") for asset in built} <= free
    assert {
        (STAGED, "relation"),
        (STAGED, "columns"),
        (STAGED, "row_population"),
    } <= free
    assert all(
        check.passed for (_, kind), check in _dex(clean).items() if kind == "relation"
    )
    # Its paid checks in the scheduled-checks job, which materializes nothing.
    job = told.story.jobs["clean"]
    assert job.success and job.materialized == ()
    paid = _dex(job)
    assert {e.dex_verify["cadence"] for e in paid.values()} == {"scheduled"}
    assert paid[(STAGED, "grain")].passed is True
    assert ("stg_shipments", "freshness") in paid
    assert (MART_MODEL, "deadline") in paid


# --- steps 5 and 6: the batch again, and what catches it ------------------------------


def test_step_5_the_loader_delivers_the_batch_again(told: Told):
    assert told.story.duplicated["clean"] == 0
    assert told.story.added_rows > 0
    assert told.story.duplicated["second"] == told.story.added_rows


def test_step_6_the_unique_test_and_the_grain_check_fail(told: Told):
    story = told.story
    assert story.evaluations["day 1, after the ticks"].requested == (
        "metricflow_time_spine",
        STAGED,
        "stg_orders",
    )
    assert _checks(story.second)[UNIQUE].passed is False
    grain = _dex(story.jobs["second"])[(STAGED, "grain")]
    assert grain.passed is False
    assert grain.severity == "ERROR"
    assert [f["code"] for f in grain.dex_verify["findings"]] == ["grain_broken"]


def test_step_6_the_sensor_writes_one_diagnosis_naming_the_duplicate_load(told: Told):
    story = told.story
    assert entries(story.ticks["clean"], "dex_diagnosis") == []
    (entry,) = entries(story.ticks["second"], "dex_diagnosis")
    assert entry["status"] == "diagnosed"
    assert entry["verdict"] == "cause"
    assert [c["kind"] for c in entry["causes"]] == ["duplicate_load"]
    assert entry["after_run"] == story.clean.run_id
    assert entry["through_run"] == story.second.run_id
    assert entry["incident"]["first_run"] == story.second.run_id
    # Stored on the failed check's asset, once.
    (event,) = story.ticks["second"].asset_events
    assert event.asset_key.to_user_string() == STAGED
    assert story.stored_diagnoses == [entry]


# --- step 7: maintain reads Dagster ---------------------------------------------------


def _incident(told: Told) -> dict[str, Any]:
    (incident,) = told.story.incidents["incidents"]
    return incident


def test_step_7_maintain_incidents_reads_the_incident_dagster_opened(told: Told):
    story = told.story
    incident = _incident(told)
    assert incident["subject"]["key"].split(".")[2] == UNIQUE
    assert incident["opening_source"] == "dagster"
    assert incident["state"] == "open"
    assert incident["onset"]["after"]["run"] == story.clean.run_id
    assert incident["onset"]["through"]["run"] == story.second.run_id
    dagster = story.incidents["sources"]["dagster"]
    assert dagster["status"] == "read"
    assert dagster["runs"] > 0


def test_step_7_the_incident_is_the_one_the_sensor_diagnosed(told: Told):
    from exmergo_dex_core.maintain.diagnosis_codes import incident_id

    incident = _incident(told)
    (entry,) = entries(told.story.ticks["second"], "dex_diagnosis")
    assert (
        incident_id(
            incident["subject"]["kind"],
            incident["subject"]["key"],
            incident["first_observed"]["run"],
        )
        == entry["incident"]["id"]
    )


def test_step_7_maintain_diagnose_names_the_duplicate_load_over_the_sensors_range(
    told: Told,
):
    (entry,) = entries(told.story.ticks["second"], "dex_diagnosis")
    (diagnosis,) = told.story.diagnosed["diagnoses"]
    assert diagnosis["subject"] == _incident(told)["subject"]["key"]
    assert diagnosis["verdict"] == "cause"
    (cause,) = diagnosis["causes"]
    assert cause["kind"] == "duplicate_load"
    assert cause["finding"] == "declared_grain_not_unique"
    assert diagnosis["range"]["after"]["run"] == entry["after_run"]
    assert diagnosis["range"]["through"]["run"] == entry["through_run"]


# --- step 8: a partitioned backfill ---------------------------------------------------


def test_step_8_the_plan_schedules_the_model_in_daily_partitions(told: Told):
    step = told.step
    entry = _entry(step.plan, PARTITIONED_MODEL)
    assert entry["partitions"] == {"grain": "day", "start": step.start}
    # One clock: the start and the range are read from the same moment.
    assert step.keys[0] == step.start
    assert step.keys[-1] == (step.now.date() - timedelta(days=1)).isoformat()
    sql = (
        told.story.made.dbt_dir / "models" / "marts" / f"{PARTITIONED_MODEL}.sql"
    ).read_text("utf-8")
    assert "var('min_date'" in sql
    # The plan that writes the model's SQL leaves the relations macro to a
    # plan of its own, and says so; that plan wrote it.
    assert any(RELATIONS_MACRO in w for w in step.plan.warnings)
    assert step.macro.plan_id
    assert (told.story.made.dbt_dir / step.macro.path).is_file()


def test_step_8_a_whole_range_full_refresh_builds_every_partition(told: Told):
    full = told.full
    assert full.result.success, failure(full.result)
    assert len(relation_reads(full.started)) == 1
    (build,) = builds(full.started)
    assert "--full-refresh" in build
    ran = [a for a in full.dbt_args if a.get("which") == "build"]
    assert ran and all(a.get("full_refresh") is True for a in ran)
    assert materialized(full.result, PARTITIONED_MODEL) == told.step.keys
    # A table, never a view, holding every row of its parent (#1925 aside).
    assert full.relation == "BASE TABLE"
    # The parent's rows then, before the week's shipments landed.
    ((parent,),) = query(
        told.story.made,
        f"select count(*) from {DEPLOY_SCHEMA}.stg_shipments "  # noqa: S608
        f"where shipment_id not in ('{IN_WEEK}', '{BEFORE_WEEK}')",
    )
    assert full.rows == parent


def test_step_8_a_one_week_backfill_is_one_run_and_one_dbt_build(told: Told):
    import dagster as dg

    from .partition_runs import assets_def

    week = told.week
    first, last = told.step.week
    # What makes Dagster launch a backfill of the range as this one run.
    policy = assets_def(told.step.definitions, PARTITIONED_MODEL).backfill_policy
    assert policy == dg.BackfillPolicy.single_run()
    assert week.result.success, failure(week.result)
    assert len(relation_reads(week.started)) == 1
    (build,) = builds(week.started)
    assert "--full-refresh" not in build
    at = build.index("--vars")
    assert json.loads(build[at + 1]) == {
        "min_date": first,
        "max_date": (date.fromisoformat(last) + timedelta(days=1)).isoformat(),
    }
    ran = [a for a in week.dbt_args if a.get("which") == "build"]
    assert len(ran) == 1 and not ran[0].get("full_refresh")
    assert materialized(week.result, PARTITIONED_MODEL) == told.step.keys[-7:]
    # The rows dbt processed: the shipment inside the week, not the one
    # before it.
    landed = query(
        told.story.made,
        f"select shipment_id from {DEPLOY_SCHEMA}.{PARTITIONED_MODEL} "  # noqa: S608
        f"where shipment_id in ('{IN_WEEK}', '{BEFORE_WEEK}')",
    )
    assert landed == [(IN_WEEK,)]
    assert week.rows == told.full.rows + 1


def test_the_chain_runs_in_one_tree(told: Told):
    """Every relation the chain built is in the demo's own warehouse file."""

    root: Path = told.story.made.root
    stray = [p for p in root.rglob("*.duckdb") if p != root / "dex_demo.duckdb"]
    assert stray == []
