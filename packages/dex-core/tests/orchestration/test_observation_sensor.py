"""The source observation sensor: a chain runs because its data arrived (#1729).

Every case runs the ``scheduled`` fixture: the Dex component over the demo's dbt
project, with ``dex_schedule.yml`` observing ``shop.shipments`` (a ``metadata``
probe on ``loaded_at``, which DuckDB reads through the scan statement, since it
keeps no last-modified time and bills nothing) and leaving ``shop.orders``,
which has no ``loaded_at_field``, unobserved. The sensor is evaluated in-process
on an ephemeral instance, and its observations reported to it as the daemon
would.

What "the dependent chain runs" means is read from Dagster's own automation:
a probe asset reading the source with ``any_deps_updated()`` is requested
exactly when the source's data version changed.

Each acceptance criterion is a pair: a case built to break the guarantee, which
must fail, and one built to hold it, which must pass.
"""

from __future__ import annotations

import json
from collections.abc import Iterator
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest
import yaml

from .fixture import OrchestrationFixture, build, requires_orchestration
from .harness import load_definitions

pytestmark = requires_orchestration

SHIPMENTS = "main.shipments"
CARRIER_SENTINEL = "dexcanarycarrierzq"


def _execute(fixture: OrchestrationFixture, *sql: str) -> None:
    import duckdb

    with duckdb.connect(str(fixture.warehouse)) as connection:
        for statement in sql:
            connection.execute(statement)


def _land(fixture: OrchestrationFixture, rows: int = 1) -> None:
    """New rows from the loader, captured now."""

    stamp = datetime.now(UTC).replace(tzinfo=None, microsecond=0).isoformat(sep=" ")
    for n in range(rows):
        _execute(
            fixture,
            f"insert into {SHIPMENTS} (shipment_id, carrier, parcels, shipped_at, "  # noqa: S608
            f"loaded_at) values ('canary-{datetime.now(UTC).timestamp()}-{n}', "
            f"'{CARRIER_SENTINEL}', 1, timestamp '{stamp}', timestamp '{stamp}')",
        )


@dataclass
class Story:
    """The definitions, the instance the sensor writes to, and each tick's
    result in order."""

    fixture: OrchestrationFixture
    definitions: Any
    instance: Any
    cursor: str | None = None
    ticks: list[Any] = field(default_factory=list)
    automation_cursor: Any = None

    @property
    def sensor(self) -> Any:
        sensors = self.definitions.sensors or ()
        [sensor] = [s for s in sensors if s.name.startswith("dex_observe")]
        return sensor

    @property
    def source_key(self) -> Any:
        [key] = [
            asset.key
            for asset in self.definitions.assets or ()
            if getattr(asset, "is_observable", False)
            and asset.key.path[-1] == "shipments"
        ]
        return key

    def tick(self) -> Any:
        import dagster as dg

        context = dg.build_sensor_context(
            instance=self.instance,
            cursor=self.cursor,
            definitions=self.definitions,
        )
        result = self.sensor(context)
        for event in result.asset_events:
            self.instance.report_runless_asset_event(event)
        self.cursor = result.cursor
        self.ticks.append(result)
        return result

    def entry(self, result: Any) -> dict[str, Any]:
        [event] = [e for e in result.asset_events if e.asset_key == self.source_key]
        value = event.metadata["dex_observation"]
        return value.data if hasattr(value, "data") else value

    def version(self) -> str | None:
        from exmergo_dex_core.dagster.observation import latest_version

        return latest_version(self.instance, self.source_key)

    def requested(self) -> set[str]:
        """What Dagster's automation requests now, over the observed source and
        a probe asset that runs when the source's data version changes."""

        import dagster as dg

        source = next(
            a
            for a in self.definitions.assets
            if getattr(a, "is_observable", False) and a.key == self.source_key
        )

        @dg.asset(
            key="dex_observation_probe",
            deps=[self.source_key],
            automation_condition=dg.AutomationCondition.any_deps_updated(),
        )
        def probe() -> None: ...

        result = dg.evaluate_automation_conditions(
            defs=[source, probe],
            instance=self.instance,
            cursor=self.automation_cursor,
        )
        self.automation_cursor = result.cursor
        return {
            key.to_user_string()
            for key in (r.key for r in result.results)
            if result.get_num_requested(key)
        }


@pytest.fixture(scope="module")
def loaded(built) -> tuple[OrchestrationFixture, Any]:
    """The fixture and its definitions, loaded once per module."""

    fixture = built("scheduled")
    return fixture, load_definitions(fixture)


@pytest.fixture
def story(loaded) -> Iterator[Story]:
    """A fresh instance and cursor per test, so each test arranges what it
    needs (its own baseline) and runs alone. The warehouse is the module's, so
    rows landed by one test are already in the next one's baseline."""

    import dagster as dg

    fixture, definitions = loaded
    with dg.instance_for_test() as instance:
        # A deployment's instance holds events before the sensor's first tick.
        # On an empty one Dagster's automation has no cursor to compare from,
        # and reads any first event as an update, version or not.
        instance.report_runless_asset_event(dg.AssetMaterialization("elsewhere"))
        yield Story(fixture, definitions, instance)


def _baseline(story: Story) -> None:
    story.requested()
    assert story.entry(story.tick())["status"] == "baseline"
    assert story.requested() == set()


def _new_version(story: Story) -> str:
    _baseline(story)
    _land(story.fixture)
    assert story.entry(story.tick())["status"] == "new_data"
    version = story.version()
    assert version is not None
    story.requested()
    return version


# --- what the component defines -------------------------------------------------------


def test_the_observed_source_is_an_observable_asset_and_the_unobserved_one_is_not(
    story: Story,
):
    observable = {
        asset.key.path[-1]
        for asset in story.definitions.assets or ()
        if getattr(asset, "is_observable", False)
    }
    assert observable == {"shipments"}


def test_one_observation_sensor_ticks_at_the_configured_interval(story: Story):
    sensor = story.sensor
    assert sensor.name == "dex_observe_analytics"
    interval = story.fixture.config.orchestration.observation.minimum_interval_seconds
    assert sensor.minimum_interval_seconds == interval


def test_the_graph_file_says_which_source_is_observed(story: Story):
    graph = json.loads(
        (story.fixture.schedule.parent / "dex_schedule.graph.json").read_text()
    )
    observed = {s["unique_id"]: s["observed"] for s in graph["sources"]}
    assert observed == {
        "source.analytics.shop.shipments": True,
        "source.analytics.shop.orders": False,
        "source.analytics.shop.order_items": False,
    }


# --- acceptance: new rows change the version and start the chain -------------------
#
# Each test arranges its own baseline on a fresh instance.


def test_the_first_tick_reads_a_baseline_and_changes_no_version(story: Story):
    assert story.requested() == set()
    result = story.tick()
    entry = story.entry(result)
    assert entry["status"] == "baseline"
    assert (entry["rung"], entry["requested_rung"]) == ("scan", "metadata")
    assert entry["schema"] == "dex.dagster.observation"
    assert story.version() is None
    assert story.requested() == set()


def test_a_tick_with_no_new_rows_changes_nothing_and_nothing_runs(story: Story):
    _baseline(story)
    result = story.tick()
    assert story.entry(result)["status"] == "no_new_data"
    assert story.version() is None
    assert story.requested() == set()


def test_rows_landing_change_the_version_and_the_chain_is_requested(story: Story):
    _baseline(story)
    _land(story.fixture, rows=2)
    result = story.tick()
    entry = story.entry(result)
    assert entry["status"] == "new_data"
    assert entry["arrived_rows"] == 2
    first = story.version()
    assert first is not None
    assert story.requested() == {"dex_observation_probe"}

    # Unchanged afterwards: the same version, carried, and nothing requested.
    again = story.tick()
    assert story.entry(again)["status"] == "no_new_data"
    assert story.version() == first
    assert story.requested() == set()

    # More rows: a new version again.
    _land(story.fixture)
    story.tick()
    assert story.version() not in (None, first)
    assert story.requested() == {"dex_observation_probe"}


def test_a_reset_cursor_reads_a_baseline_and_keeps_the_version(story: Story):
    held = _new_version(story)
    story.cursor = None
    result = story.tick()
    assert story.entry(result)["status"] == "baseline"
    assert story.version() == held
    assert story.requested() == set()


def test_an_unchecked_tick_carries_the_version_and_starts_nothing(
    story: Story, monkeypatch: pytest.MonkeyPatch
):
    from exmergo_dex_core import orchestration_observe

    held_version = _new_version(story)
    held_cursor = story.cursor

    def refused(engine: Any, sources: Any, **_: Any) -> list[Any]:
        return [
            orchestration_observe.ProbeReading(
                unique_id=s.unique_id,
                status="unchecked",
                rung=s.rung,
                requested_rung=s.rung,
                reason="over_ceiling",
            )
            for s in sources
        ]

    monkeypatch.setattr(orchestration_observe, "observe", refused)
    _land(story.fixture)
    result = story.tick()
    entry = story.entry(result)
    assert (entry["status"], entry["reason"]) == ("unchecked", "over_ceiling")
    assert story.version() == held_version
    assert story.cursor == held_cursor
    assert story.requested() == set()

    # The rows that landed while the tick was unchecked are new data on the
    # next tick that reads.
    monkeypatch.undo()
    result = story.tick()
    assert story.entry(result)["status"] == "new_data"
    assert story.requested() == {"dex_observation_probe"}


def test_an_observation_dropping_the_version_would_start_the_chain(story: Story):
    # The calibration for carrying the version on every tick: Dagster reads a
    # version that went missing as a change, so a sensor that wrote unchanged
    # ticks without one would start the chain on each of them.
    import dagster as dg

    _new_version(story)
    story.instance.report_runless_asset_event(dg.AssetObservation(story.source_key))
    assert story.requested() == {"dex_observation_probe"}


def test_no_observation_carries_a_value_from_the_table(story: Story, capfd, caplog):
    capfd.readouterr()
    caplog.clear()
    _new_version(story)
    stored = story.instance.fetch_observations(story.source_key, limit=10).records
    assert stored
    captured = capfd.readouterr()
    text = json.dumps(
        [story.entry(t) for t in story.ticks]
        + [story.cursor, repr(story.ticks), captured.out, captured.err, caplog.text]
        + [repr(record.asset_observation) for record in stored],
        default=str,
    )
    assert CARRIER_SENTINEL not in text
    assert "canary-" not in text


# --- observation off ---------------------------------------------------------------


def _with_observation_off(root: Path) -> OrchestrationFixture:
    fixture = build(root, "scheduled")
    path = fixture.root / ".dex" / "config.yml"
    config = yaml.safe_load(path.read_text())
    config.setdefault("orchestration", {}).setdefault("observation", {})["enabled"] = (
        False
    )
    path.write_text(yaml.safe_dump(config, sort_keys=False))
    return fixture


def test_observation_off_defines_no_sensor_and_the_consumer_keeps_its_cron(
    tmp_path: Path, story: Story
):
    off = load_definitions(_with_observation_off(tmp_path))
    assert not [s for s in off.sensors or () if s.name.startswith("dex_observe")]
    assert not [a for a in off.assets or () if getattr(a, "is_observable", False)]
    graph = json.loads(
        (tmp_path / story.fixture.schedule.relative_to(story.fixture.root))
        .with_name("dex_schedule.graph.json")
        .read_text()
    )
    assert graph["ignored_sources"] == sorted(s["key"] for s in graph["sources"]), (
        "with observation off, every consumer ignores every source"
    )
    assert {s["observed"] for s in graph["sources"]} == {False}
