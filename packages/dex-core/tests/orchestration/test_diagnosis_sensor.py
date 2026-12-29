"""The diagnosis sensor writes a failing test's cause into Dagster (#1730).

Every case runs the ``scheduled_error`` fixture: the Dex component over the demo's
dbt project, with ``unique`` on ``stg_order_items.order_item_id`` at ``error``.
The demo's loader delivered one batch twice; :func:`_clean` sets it aside before
the first build, so the test passes, and :func:`_load_twice` puts it back, so the
next build fails. The sensor is evaluated in-process after each run, on the same
ephemeral instance the runs wrote to.

Each acceptance criterion is a pair: a case built to break the guarantee, which
must fail, and one built to hold it, which must pass.
"""

from __future__ import annotations

import json
import logging
from collections.abc import Iterator, Sequence
from contextlib import nullcontext
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import pytest

from .fixture import OrchestrationFixture, build, requires_orchestration
from .harness import load_definitions

pytestmark = requires_orchestration

ORDER_ITEMS = "main.order_items"
STAGED = "stg_order_items"
UNIQUE = "unique_stg_order_items_order_item_id"

#: The canary's sentinels: one in the rows the loader delivered twice, one in
#: the text a failing cast's error quotes, one in a run's tag.
ROW_SENTINEL = "918273"
CAST_SENTINEL = "dexcanarycastzq"
TAG_SENTINEL = "dexcanarytagzq"
SENTINELS = (ROW_SENTINEL, CAST_SENTINEL, TAG_SENTINEL)

CANARY_TEST = "canary_cast"


def _execute(fixture: OrchestrationFixture, sql: Sequence[str]) -> None:
    import duckdb

    with duckdb.connect(str(fixture.warehouse)) as connection:
        for statement in sql:
            connection.execute(statement)


def _clean(fixture: OrchestrationFixture, *, quantity: int | None = None) -> None:
    """Set the batch delivered twice aside, so ``order_item_id`` is unique.
    With ``quantity``, the rows set aside carry it, a value to search for."""

    stamp = f", {quantity} as quantity" if quantity is not None else ""
    _execute(
        fixture,
        [
            "create table main._twice as select * exclude (quantity)"  # noqa: S608
            + (stamp or ", quantity")
            + f" from {ORDER_ITEMS} qualify row_number() over "
            "(partition by order_item_id order by order_item_id) > 1",
            f"create or replace table {ORDER_ITEMS} as select * from {ORDER_ITEMS} "  # noqa: S608
            "qualify row_number() over "
            "(partition by order_item_id order by order_item_id) = 1",
        ],
    )


def _dedupe(fixture: OrchestrationFixture) -> None:
    """The loader's batch repaired: one row per key again."""

    _execute(
        fixture,
        [
            f"create or replace table {ORDER_ITEMS} as select * from {ORDER_ITEMS} "  # noqa: S608
            "qualify row_number() over "
            "(partition by order_item_id order by order_item_id) = 1"
        ],
    )


def _load_twice(fixture: OrchestrationFixture) -> None:
    """The loader delivers the batch again."""

    _execute(
        fixture,
        [f"insert into {ORDER_ITEMS} by name select * from main._twice"],  # noqa: S608
    )


def _run(
    definitions: Any, instance: Any, select: Sequence[str], tags: dict[str, str] | None
) -> Any:
    import dagster as dg

    job = definitions.resolve_implicit_global_asset_job_def()
    return job.execute_in_process(
        instance=instance,
        asset_selection=[dg.AssetKey.from_user_string(name) for name in select],
        raise_on_error=False,
        tags=tags or {},
    )


def _tick(definitions: Any, instance: Any, cursor: str | None) -> Any:
    """Evaluate ``dex_diagnose`` once, and store what it wrote, as the daemon
    stores a sensor's asset events."""

    import dagster as dg

    from exmergo_dex_core.dagster.sensor import SENSOR_NAME

    (sensor,) = (s for s in definitions.sensors if s.name.startswith(SENSOR_NAME))
    result = sensor(
        dg.build_sensor_context(
            instance=instance, definitions=definitions, cursor=cursor
        )
    )
    for event in result.asset_events or ():
        instance.report_runless_asset_event(event)
    return result


def _entries(result: Any) -> list[dict[str, Any]]:
    from exmergo_dex_core.dagster.sensor import METADATA_KEY

    return [
        event.metadata[METADATA_KEY].value
        for event in result.asset_events or ()
        if METADATA_KEY in event.metadata
    ]


@dataclass
class Story:
    """One fixture's runs and the sensor's ticks after each."""

    fixture: OrchestrationFixture
    definitions: Any
    instance: Any
    runs: dict[str, Any] = field(default_factory=dict)
    ticks: dict[str, Any] = field(default_factory=dict)


@pytest.fixture(scope="module")
def story(tmp_path_factory: pytest.TempPathFactory) -> Iterator[Story]:
    """Clean build, tick; the batch again, build, tick; tick again; a tick
    with no cursor; a later build where the test still fails, tick."""

    import dagster as dg

    fixture = build(tmp_path_factory.mktemp("diagnosis"), "scheduled_error")
    _clean(fixture)
    definitions = load_definitions(fixture)
    with dg.DagsterInstance.ephemeral() as instance:
        told = Story(fixture, definitions, instance)
        told.runs["clean"] = _run(definitions, instance, [STAGED], None)
        told.ticks["clean"] = _tick(definitions, instance, None)
        _load_twice(fixture)
        told.runs["twice"] = _run(definitions, instance, [STAGED], None)
        told.ticks["twice"] = _tick(definitions, instance, told.ticks["clean"].cursor)
        told.ticks["again"] = _tick(definitions, instance, told.ticks["twice"].cursor)
        told.ticks["reset"] = _tick(definitions, instance, None)
        told.runs["still"] = _run(definitions, instance, [STAGED], None)
        told.ticks["still"] = _tick(definitions, instance, told.ticks["again"].cursor)
        # One pass does not close an incident (two consecutive passes do), so a
        # failure right after it is the same incident.
        _dedupe(fixture)
        told.runs["flap_pass"] = _run(definitions, instance, [STAGED], None)
        _load_twice(fixture)
        told.runs["flap_fail"] = _run(definitions, instance, [STAGED], None)
        told.ticks["flap"] = _tick(definitions, instance, told.ticks["still"].cursor)
        # Two passes close it; the next failure is a new incident.
        _dedupe(fixture)
        told.runs["pass_1"] = _run(definitions, instance, [STAGED], None)
        told.runs["pass_2"] = _run(definitions, instance, [STAGED], None)
        _load_twice(fixture)
        told.runs["again_twice"] = _run(definitions, instance, [STAGED], None)
        told.ticks["new"] = _tick(definitions, instance, told.ticks["flap"].cursor)
        # A failure that closes before the sensor reads it: two passes close
        # the open incident, a failure opens another, and two more passes
        # close that one too before the next tick.
        _dedupe(fixture)
        _run(definitions, instance, [STAGED], None)
        _run(definitions, instance, [STAGED], None)
        _tick(definitions, instance, told.ticks["new"].cursor)
        _load_twice(fixture)
        told.runs["brief"] = _run(definitions, instance, [STAGED], None)
        _dedupe(fixture)
        _run(definitions, instance, [STAGED], None)
        _run(definitions, instance, [STAGED], None)
        told.ticks["closed"] = _tick(definitions, instance, None)
        yield told


# --- acceptance: the batch loaded twice, and the same with it clean -----------------


def test_the_failing_unique_test_carries_a_diagnosis_naming_the_duplicate_load(
    story: Story,
):
    failed = {
        e.check_name: e.passed
        for e in story.runs["twice"].get_asset_check_evaluations()
    }
    assert failed[UNIQUE] is False
    [entry] = _entries(story.ticks["twice"])

    assert entry["schema"] == "dex.dagster.diagnosis"
    assert entry["version"] == 1
    assert entry["status"] == "diagnosed"
    assert entry["verdict"] == "cause"
    [cause] = entry["causes"]
    assert cause["kind"] == "duplicate_load"
    assert cause["check"] == "grain_axis"
    assert cause["relation"].endswith("order_items")
    assert entry["after_run"] == story.runs["clean"].run_id
    assert entry["through_run"] == story.runs["twice"].run_id
    assert entry["incident"]["first_run"] == story.runs["twice"].run_id
    assert [step["code"] for step in entry["next_steps"]] == ["keep_one_row_per_key"]
    assert entry["spend"] == {
        "paradigm": "free_local",
        "offered": False,
        "lock_scope": "host",
    }


def test_the_entry_sits_on_the_failed_checks_asset(story: Story):
    [event] = story.ticks["twice"].asset_events
    assert event.asset_key.to_user_string() == STAGED


def test_with_the_batch_clean_no_diagnosis_is_written(story: Story):
    passed = {
        e.check_name: e.passed
        for e in story.runs["clean"].get_asset_check_evaluations()
    }
    assert passed[UNIQUE] is True
    assert _entries(story.ticks["clean"]) == []
    assert story.ticks["clean"].skip_reason is not None


def test_the_entry_reads_back_as_the_published_type(story: Story):
    # The published schema is generated from this type, and a unit test holds
    # the file to it (tests/maintain/test_diagnose_codes.py).
    from exmergo_dex_core.maintain.diagnosis_codes import DiagnosisCodes

    [entry] = _entries(story.ticks["twice"])
    assert DiagnosisCodes.model_validate(entry).metadata() == entry


# --- one diagnosis per incident -----------------------------------------------------


def test_two_ticks_over_the_same_failure_write_one_diagnosis(story: Story):
    assert len(_entries(story.ticks["twice"])) == 1
    assert _entries(story.ticks["again"]) == []


def test_a_tick_with_no_cursor_finds_the_diagnosis_already_written(story: Story):
    assert _entries(story.ticks["reset"]) == []


def test_a_later_run_where_the_test_still_fails_is_the_same_incident(story: Story):
    failed = {
        e.check_name: e.passed
        for e in story.runs["still"].get_asset_check_evaluations()
    }
    assert failed[UNIQUE] is False
    assert _entries(story.ticks["still"]) == []


def test_a_failure_one_pass_after_another_is_the_same_incident(story: Story):
    passed = {
        e.check_name: e.passed
        for e in story.runs["flap_pass"].get_asset_check_evaluations()
    }
    assert passed[UNIQUE] is True
    assert _entries(story.ticks["flap"]) == []


def test_a_failure_after_the_incident_closed_is_a_new_one(story: Story):
    [entry] = _entries(story.ticks["new"])
    [first] = _entries(story.ticks["twice"])

    assert entry["incident"]["id"] != first["incident"]["id"]
    assert entry["incident"]["first_run"] == story.runs["again_twice"].run_id
    assert entry["after_run"] == story.runs["pass_2"].run_id
    assert [c["kind"] for c in entry["causes"]] == ["duplicate_load"]


def test_the_written_entries_are_one_per_incident(story: Story):
    import dagster as dg

    from exmergo_dex_core.dagster.sensor import METADATA_KEY

    records = story.instance.fetch_observations(
        dg.AssetKey.from_user_string(STAGED), limit=50
    ).records
    ids = [
        r.asset_observation.metadata[METADATA_KEY].value["incident"]["id"]
        for r in records
        if METADATA_KEY in r.asset_observation.metadata
    ]
    assert len(ids) == len(set(ids)) == 3


def test_a_run_that_failed_with_no_failed_check_writes_nothing(story: Story):
    import dagster as dg

    @dg.op
    def breaks() -> None:
        raise RuntimeError("a model that did not build")

    @dg.job
    def unbuilt() -> None:
        breaks()

    with dg.DagsterInstance.ephemeral() as instance:
        assert not unbuilt.execute_in_process(
            instance=instance, raise_on_error=False
        ).success
        result = _tick(story.definitions, instance, None)

    assert _entries(result) == []


# --- the canary: no value from a row, an error or a tag reaches an output ----------


@dataclass
class Canary:
    run: Any
    tick: Any
    logs: str
    stdout: str
    run_logs: str
    stored: str
    source: str


def _canary(
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
    capfd: pytest.CaptureFixture[str],
    *,
    instance: Any = None,
) -> Canary:
    import dagster as dg

    from exmergo_dex_core.dagster import reader

    fixture = build(tmp_path, "scheduled_error")
    tests = fixture.dbt_dir / "tests"
    tests.mkdir(exist_ok=True)
    (tests / f"{CANARY_TEST}.sql").write_text(
        # In the filter, so the cast runs on every row: dbt counts a test's rows,
        # and a cast only selected would be pruned before it could fail.
        f"select order_item_id from {{{{ ref('{STAGED}') }}}}\n"  # noqa: S608
        f"where cast('{CAST_SENTINEL}' || order_item_id as integer) > 0\n",
        encoding="utf-8",
    )
    _clean(fixture, quantity=int(ROW_SENTINEL))
    definitions = load_definitions(fixture)
    caplog.set_level(logging.DEBUG)
    with (
        nullcontext(instance)
        if instance is not None
        else dg.DagsterInstance.ephemeral()
    ) as instance:
        _run(definitions, instance, [STAGED], None)
        _tick(definitions, instance, None)
        _load_twice(fixture)
        run = _run(definitions, instance, [STAGED], {"dex_canary": TAG_SENTINEL})
        capfd.readouterr()
        caplog.clear()
        tick = _tick(definitions, instance, None)
        captured = capfd.readouterr()
        run_logs = json.dumps(
            [
                {
                    "message": entry.user_message,
                    "error": str(
                        getattr(entry.dagster_event, "event_specific_data", "")
                    ),
                }
                for entry in instance.all_logs(run.run_id)
            ]
        )
        stored = json.dumps(
            [
                r.asset_observation.metadata["dex_diagnosis"].value
                for r in instance.fetch_observations(
                    dg.AssetKey.from_user_string(STAGED), limit=50
                ).records
                if "dex_diagnosis" in r.asset_observation.metadata
            ]
        )
        targets = {
            key: target
            for key, target in _targets(definitions).items()
            if key.asset_key.to_user_string() == STAGED
        }
        source = repr(
            reader.source(
                {t: reader.evaluations(instance, k) for k, t in targets.items()}
            )
        )
    return Canary(
        run=run,
        tick=tick,
        logs="\n".join(r.getMessage() for r in caplog.records),
        stdout=captured.out + captured.err,
        run_logs=run_logs,
        stored=stored,
        source=source,
    )


def _targets(definitions: Any) -> dict[Any, Any]:
    """Each dbt test's check on the definitions, as the reader takes it: the
    test's ``unique_id`` from the check spec's own metadata."""

    import dagster as dg
    from dagster_dbt.asset_utils import DAGSTER_DBT_UNIQUE_ID_METADATA_KEY

    from exmergo_dex_core.dagster.reader import CheckTarget

    found: dict[Any, Any] = {}
    for assets_def in definitions.assets or ():
        if not isinstance(assets_def, dg.AssetsDefinition):
            continue
        for check in assets_def.check_specs:
            test = check.metadata.get(DAGSTER_DBT_UNIQUE_ID_METADATA_KEY)
            if isinstance(test, str):
                found[check.key] = CheckTarget(
                    key=check.key, test=test, model=check.asset_key.path[-1]
                )
    return found


def _leaks(canary: Canary) -> dict[str, list[str]]:
    outputs = {
        "dex_diagnosis written": json.dumps(
            [e.metadata["dex_diagnosis"].value for e in canary.tick.asset_events or ()]
        ),
        "dex_diagnosis stored": canary.stored,
        "sensor result": repr(canary.tick),
        "logs": canary.logs,
        "stdout and stderr": canary.stdout,
        "reader output": canary.source,
    }
    return {
        name: [s for s in SENTINELS if s in text.lower()]
        for name, text in outputs.items()
        if any(s in text.lower() for s in SENTINELS)
    }


def test_the_canary_finds_every_sentinel_where_it_was_planted(
    tmp_path: Path, caplog: pytest.LogCaptureFixture, capfd: pytest.CaptureFixture[str]
):
    """The positive control: each sentinel is where the canary searches from,
    so a clean search is evidence and not a search for nothing."""

    canary = _canary(tmp_path, caplog, capfd)

    assert CAST_SENTINEL in canary.run_logs.lower()
    assert canary.run.dagster_run.tags.get("dex_canary") == TAG_SENTINEL
    assert _entries(canary.tick), "the sensor wrote no diagnosis to search"
    assert _leaks(canary) == {}


def test_a_reader_that_takes_event_messages_turns_the_canary_red(
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
    capfd: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
):
    import dagster as dg

    from exmergo_dex_core.dagster import reader

    shipped = reader.failed_checks

    def chatty(instance: dg.DagsterInstance, run_id: str) -> list[dg.AssetCheckKey]:
        # The defect the canary exists for: a reader that reads an event's
        # message, here to log what it saw.
        for entry in instance.all_logs(run_id):
            logging.getLogger("exmergo_dex_core.dagster").info(
                "saw %s %s",
                entry.user_message,
                getattr(entry.dagster_event, "event_specific_data", ""),
            )
        return shipped(instance, run_id)

    monkeypatch.setattr(reader, "failed_checks", chatty)
    canary = _canary(tmp_path, caplog, capfd)

    assert CAST_SENTINEL in _leaks(canary).get("logs", [])


def test_an_incident_that_closed_before_the_tick_still_gets_an_entry(story: Story):
    [entry] = _entries(story.ticks["closed"])

    assert entry["status"] == "not_diagnosed"
    assert entry["reason"] == "not_open"
    assert entry["incident"]["first_run"] == story.runs["brief"].run_id
    assert entry["verdict"] is None


# --- the sensor's name ------------------------------------------------------------


def test_the_sensor_is_named_after_its_dbt_project(story: Story):
    names = [s.name for s in story.definitions.sensors]
    assert "dex_diagnose_analytics" in names


def test_two_projects_name_two_sensors():
    from exmergo_dex_core.dagster.sensor import SENSOR_NAME, sensor_name

    assert sensor_name("analytics") == "dex_diagnose_analytics"
    assert sensor_name("analytics") != sensor_name("finance")
    assert sensor_name("shop") != sensor_name("shop_")
    assert sensor_name("Shop") != sensor_name("shop")
    odd = sensor_name("shop-analytics")
    assert odd.startswith("dex_diagnose_shop_analytics_")
    assert odd != sensor_name("shop_analytics")
    assert odd == sensor_name("shop-analytics")
    assert sensor_name(None) == SENSOR_NAME
