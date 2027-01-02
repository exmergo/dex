"""What an ``on_cron`` model reads at its tick (#1957): a contract with Dagster's
automation, pinned on Dagster's own evaluator.

Dagster's ``on_cron`` counts a dependency only where it updated after the tick,
so a source that landed before the tick, or a parent on an earlier cron, left
the model unbuilt. The rule under test reads each of those against the model's
own last build instead.

Each case writes a ``dex_schedule.yml`` and a dbt manifest by hand, takes every
condition from the ejected translator (which the component shares the rule with;
``test_eject.py`` holds the two to the same conditions on a real project), and
plays a few days: observations as the sensor reports them, the evaluator at
fixed times, and a real Dagster run of whatever it requested. What was requested
comes from the evaluator, never from Dex. No dbt runs.

The days are Monday 4 January 2027 on, in UTC. A log reads ``0 05:00 stg+mart``:
on day 0, the evaluation at 05:00 requested both.
"""

# No `from __future__ import annotations`: Dagster reads the asset functions'
# annotations to find their config class.

from collections.abc import Iterable
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest

dg = pytest.importorskip("dagster")
pytest.importorskip("dagster_dbt")

from dagster._core.test_utils import freeze_time  # noqa: E402

from exmergo_dex_core.dagster import component as component_mod  # noqa: E402
from exmergo_dex_core.dagster import ejected as ejected_mod  # noqa: E402
from exmergo_dex_core.orchestration_schedule import load_schedule  # noqa: E402

MONDAY = datetime(2027, 1, 4, tzinfo=UTC)
FIVE = "0 5 * * *"
HALF_PAST_SIX = "30 6 * * *"
SEVEN = "0 7 * * *"
SEVENTEEN = "0 17 * * *"
DOWNSTREAM = "downstream"
EPHEMERAL = "ephemeral"
#: No entry names either (#2257). Their names start with the kind.
SNAPSHOT = "snapshot"
SEED = "seed"
NO_ENTRY = (None, EPHEMERAL, SNAPSHOT, SEED)
#: A source no ``observation`` entry names. Every other capital is observed.
RAW = "RAW"


@dataclass(frozen=True)
class Project:
    """``models`` maps each name to what it reads and its trigger: a cron,
    ``downstream``, ``ephemeral``, ``snapshot``, ``seed``, or None for no entry.
    A capital is a source."""

    models: dict[str, tuple[tuple[str, ...], str | None]]
    partitioned: frozenset[str] = frozenset()
    #: The daily deadline each model declares, where it declares one.
    deadlines: dict[str, str] = field(default_factory=dict)
    #: The assets with an error-severity test.
    tested: frozenset[str] = frozenset()

    @property
    def sources(self) -> list[str]:
        return sorted({d for deps, _ in self.models.values() for d in deps if _is(d)})

    @property
    def observed(self) -> list[str]:
        return [s for s in self.sources if s != RAW]

    @property
    def assets(self) -> list[str]:
        return [m for m, (_, trigger) in self.models.items() if trigger != EPHEMERAL]

    def schedule(self) -> Any:
        lines = ["version: 1", "entries:"]
        for name, (_, trigger) in self.models.items():
            if trigger in NO_ENTRY:
                continue
            lines.append(f"  - model: {name}")
            if trigger == DOWNSTREAM:
                lines.append("    trigger: downstream")
            else:
                lines += ["    trigger: on_cron", f'    cron: "{trigger}"']
                lines.append("    tz: UTC")
            if name in self.deadlines:
                lines += [
                    "    freshness:",
                    "      kind: materialized_by",
                    f'      deadline_cron: "{self.deadlines[name]}"',
                    "      lower_bound_delta: 2h",
                ]
            if name in self.partitioned:
                lines.append('    partitions: {grain: day, start: "2026-12-01"}')
        for source in self.observed:
            lines += [f"  - source: shop.{source}", "    trigger: observation"]
            lines.append("    probe: {rung: scan, column: loaded_at}")
        return load_schedule("\n".join(lines) + "\n")

    def manifest(self) -> dict[str, Any]:
        def node(kind: str, name: str, deps: Any = (), **extra: Any) -> dict[str, Any]:
            return {
                "unique_id": _uid(name),
                "resource_type": kind,
                "name": name,
                "package_name": "t",
                "fqn": ["t", name],
                "original_file_path": f"models/{name}.sql",
                "path": f"{name}.sql",
                "config": {"enabled": True, "materialized": "table", "meta": {}},
                "tags": [],
                "meta": {},
                "depends_on": {"nodes": [_uid(d) for d in deps], "macros": []},
                "description": "",
                "columns": {},
                "schema": "main",
                "database": "d",
                "alias": name,
                **extra,
            }

        nodes = {
            _uid(m): node(_uid(m).split(".")[0], m, deps)
            for m, (deps, _) in self.models.items()
        }
        for name, (_, trigger) in self.models.items():
            if trigger == EPHEMERAL:
                nodes[_uid(name)]["config"]["materialized"] = EPHEMERAL
        return {
            "metadata": {"project_name": "t", "adapter_type": "duckdb"},
            "nodes": nodes,
            "sources": {
                _uid(s): node("source", s, source_name="shop", identifier=s)
                for s in self.sources
            },
            "groups": {},
        }

    def definitions(self, *, todays_rule: bool = False) -> Any:
        """The assets with the conditions and dependencies the translator gives
        them. With ``todays_rule``, the condition as it was before #1957."""

        manifest, schedule = self.manifest(), self.schedule()
        translator = ejected_mod.ScheduleTranslator(schedule, code_references=False)
        entries = {_uid(e.name): e for e in schedule.models()}
        unobserved = dg.AssetSelection.assets(_key(RAW))
        assets: list[Any] = [dg.AssetSpec(_key(s)) for s in self.sources if s == RAW]
        assets.extend(_observable(source) for source in self.observed)
        for name in self.assets:
            spec = translator.get_asset_spec(manifest, _uid(name), None)
            condition = spec.automation_condition
            if todays_rule and _uid(name) in entries:
                condition = ejected_mod._condition(entries[_uid(name)], unobserved)
            assert condition is None or condition.is_serializable
            assets.append(
                _asset(
                    name,
                    spec.deps,
                    condition,
                    name in self.partitioned,
                    name in self.tested,
                )
            )
        return dg.Definitions(assets)


def _is(name: str) -> bool:
    return name.isupper()


def _uid(name: str) -> str:
    if _is(name):
        return f"source.t.shop.{name}"
    kind = next((k for k in (SNAPSHOT, SEED) if name.startswith(k)), "model")
    return f"{kind}.t.{name}"


def _key(name: str) -> Any:
    return dg.AssetKey(["shop", name] if _is(name) else [name])


def _observable(name: str) -> Any:
    @dg.observable_source_asset(key=_key(name))
    def source() -> Any:
        return dg.DataVersion("never run")

    return source


class _Fails(dg.Config):
    """The models that fail in this run."""

    names: list[str] = []  # noqa: RUF012 (a Dagster config field)
    #: Those that are built, and whose test then fails.
    tests: list[str] = []  # noqa: RUF012


#: What a model's build does while it runs, by model: set by :func:`play` for
#: one run at a time.
MID_BUILD: dict[str, Any] = {}


def _asset(
    name: str, deps: Any, condition: Any, partitioned: bool, tested: bool
) -> Any:
    partitions = dg.DailyPartitionsDefinition("2026-12-01") if partitioned else None
    test = dg.AssetCheckSpec("not_null", asset=_key(name), blocking=True)

    @dg.asset(
        key=_key(name),
        deps=list(deps),
        automation_condition=condition,
        partitions_def=partitions,
        check_specs=[test] if tested else [],
    )
    def model(config: _Fails) -> dg.MaterializeResult:
        if name in MID_BUILD:
            MID_BUILD[name]()
        if name in config.names:
            raise RuntimeError("the build failed")
        result = dg.AssetCheckResult(passed=name not in config.tests)
        return dg.MaterializeResult(check_results=[result] if tested else [])

    return model


def at(day: int, clock: str) -> datetime:
    hour, minute = clock.split(":")
    return MONDAY + timedelta(days=day, hours=int(hour), minutes=int(minute))


@dataclass
class Days:
    """What happens, besides the ticks. ``lands`` is each source's loads;
    ``lands_during`` loads every source while the run requested then is going;
    ``builds`` is what a person builds by hand; ``fails`` a build that fails."""

    count: int
    lands: dict[str, list[datetime]] = field(default_factory=dict)
    lands_during: list[datetime] = field(default_factory=list)
    builds: dict[datetime, list[str]] = field(default_factory=dict)
    #: Each source loads while the mart's build requested then is running, and
    #: the evaluator runs twice before that build ends.
    lands_mid_build: list[datetime] = field(default_factory=list)
    lands_after_build: list[datetime] = field(default_factory=list)
    fails: dict[datetime, list[str]] = field(default_factory=dict)
    fails_test: dict[datetime, list[str]] = field(default_factory=dict)
    clock: tuple[str, ...] = ("04:00", "04:30", "05:00", "05:30", "06:30", "17:00")


def daily(clock: str, days: int = 3, source: str = "S") -> dict[str, list[datetime]]:
    return {source: [at(d, clock) for d in range(days)]}


def play(project: Project, days: Days, *, todays_rule: bool = False) -> list[str]:
    """Every request the evaluator made, in order."""

    definitions = project.definitions(todays_rule=todays_rule)
    job = definitions.resolve_implicit_global_asset_job_def()
    versions = dict.fromkeys(project.observed, 0)
    cursor = None
    log: list[str] = []

    with dg.DagsterInstance.ephemeral() as instance:

        def observe() -> None:
            for source, version in versions.items():
                instance.report_runless_asset_event(
                    dg.AssetObservation(
                        _key(source), tags={"dagster/data_version": str(version)}
                    )
                )

        def land() -> None:
            for source in versions:
                versions[source] += 1
            observe()

        def evaluate(at_time: datetime, latest: str) -> list[str]:
            nonlocal cursor
            with freeze_time(at_time):
                result = dg.evaluate_automation_conditions(
                    defs=definitions,
                    instance=instance,
                    evaluation_time=at_time,
                    cursor=cursor,
                )
            cursor = result.cursor
            names = [n for n in project.assets if result.get_num_requested(_key(n))]
            for name in set(names) & project.partitioned:
                assert result.get_requested_partitions(_key(name)) == {latest}
            return names

        def run(
            names: list[str],
            partition: str,
            fails: list[str],
            fails_test: Iterable[str] = (),
        ) -> None:
            # A partitioned model and an unpartitioned one never share a run.
            for partitioned in (False, True):
                part = [n for n in names if (n in project.partitioned) is partitioned]
                if part:
                    done = job.execute_in_process(
                        instance=instance,
                        asset_selection=[_key(n) for n in part],
                        partition_key=partition if partitioned else None,
                        run_config={
                            "ops": {
                                n: {"config": {"names": fails, "tests": [*fails_test]}}
                                for n in part
                            }
                        },
                        raise_on_error=False,
                    )
                    # Only a build the case fails may fail.
                    failed = set(part) & {*fails, *fails_test}
                    assert done.success is not bool(failed), part

        # Every model is built before the first day.
        with freeze_time(MONDAY - timedelta(hours=3)):
            observe()
            run(project.assets, "2027-01-02", [])
        for day in range(days.count):
            latest = (MONDAY + timedelta(days=day - 1)).date().isoformat()
            for clock in days.clock:
                now = at(day, clock)
                with freeze_time(now):
                    for source, loads in days.lands.items():
                        versions[source] += now in loads
                    observe()
                    if now in days.builds:
                        run(days.builds[now], latest, [])
                with freeze_time(now + timedelta(seconds=2)):
                    if now in days.lands_after_build:
                        land()
                # The evaluation, then the daemon's next one.
                for seconds in (5, 65):
                    evaluated = now + timedelta(seconds=seconds)
                    names = evaluate(evaluated, latest)
                    if not names:
                        continue
                    log.append(f"{day} {clock} {'+'.join(names)}")
                    if now in days.lands_during:
                        with freeze_time(evaluated + timedelta(seconds=5)):
                            land()
                    # The first build requested in that slot only.
                    if now in days.lands_mid_build and seconds == 5:

                        def mid_build(
                            started: datetime = evaluated, day_key: str = latest
                        ) -> None:
                            # The run is in progress. The first evaluation
                            # is the one after the request, which reads it;
                            # the load lands after it, so the second reads
                            # only that the run is still going.
                            assert (
                                evaluate(started + timedelta(seconds=30), day_key) == []
                            )
                            with freeze_time(started + timedelta(seconds=35)):
                                land()
                            assert (
                                evaluate(started + timedelta(seconds=45), day_key) == []
                            )

                        MID_BUILD["mart"] = mid_build
                    with freeze_time(evaluated + timedelta(seconds=20)):
                        try:
                            run(
                                names,
                                latest,
                                days.fails.get(now, []),
                                days.fails_test.get(now, []),
                            )
                        finally:
                            MID_BUILD.clear()
    return log


CHAIN = Project({"stg": (("S",), DOWNSTREAM), "mart": (("stg",), FIVE)})


# --- an observed source -------------------------------------------------------------


def test_the_two_modules_apply_one_rule():
    assert component_mod._condition is ejected_mod._condition
    assert component_mod.cron_inputs is ejected_mod.cron_inputs


@pytest.fixture(params=["no deadline", "deadline"])
def chain(request) -> Project:
    """The chain as a default schedule gives it, and with the mart due by
    07:00, whose condition also reads a load that comes between the two."""

    deadlines = {"mart": SEVEN} if request.param == "deadline" else {}
    return Project(CHAIN.models, deadlines=deadlines)


def test_a_load_before_the_tick_is_built_at_the_tick_once(chain: Project):
    assert play(chain, Days(3, lands=daily("04:30"))) == [
        "0 05:00 stg+mart",
        "1 05:00 stg+mart",
        "2 05:00 stg+mart",
    ]


def test_the_condition_before_this_rule_misses_that_load():
    """The control: the harness sees the defect. The first deadline is missed,
    and each load is spent on the tick before it."""

    assert play(CHAIN, Days(3, lands=daily("04:30")), todays_rule=True) == [
        "1 04:30 stg+mart",
        "2 04:30 stg+mart",
    ]


def test_a_load_after_the_tick_is_built_when_it_is_observed(chain: Project):
    days = Days(2, lands=daily("05:30"))
    expected = ["0 05:30 stg+mart", "1 05:30 stg+mart"]
    assert play(chain, days) == expected
    assert play(chain, days, todays_rule=True) == expected


def test_with_no_load_since_the_last_build_nothing_is_requested(chain: Project):
    assert play(chain, Days(2)) == []
    assert play(chain, Days(3, lands={"S": [at(0, "04:30")]})) == ["0 05:00 stg+mart"]


def test_after_a_late_load_the_next_early_load_is_built_at_its_tick(chain: Project):
    lands = {"S": [at(0, "05:30"), at(1, "04:30"), at(2, "04:30")]}
    assert play(chain, Days(3, lands=lands)) == [
        "0 05:30 stg+mart",
        "1 05:00 stg+mart",
        "2 05:00 stg+mart",
    ]


def test_on_a_weekday_schedule_mondays_build_holds_mondays_load():
    project = Project({"stg": (("S",), DOWNSTREAM), "mart": (("stg",), "0 5 * * 1-5")})
    days = Days(8, lands=daily("04:30", 8), clock=("04:00", "04:30", "05:00"))
    assert play(project, days) == [
        f"{day} 05:00 stg+mart" for day in (0, 1, 2, 3, 4, 7)
    ]


def test_after_a_day_with_no_load_the_next_load_serves_the_open_tick(chain: Project):
    """Documented, not a miss: the data is there before the deadline."""

    lands = {"S": [at(0, "04:30"), at(2, "04:30")]}
    assert play(chain, Days(3, lands=lands)) == ["0 05:00 stg+mart", "2 04:30 stg+mart"]


def test_a_model_reading_its_source_directly_follows_the_same_rule():
    project = Project({"stg": (("S",), FIVE)})
    assert play(project, Days(2, lands=daily("04:30"))) == [
        "0 05:00 stg",
        "1 05:00 stg",
    ]


def test_a_failed_build_is_tried_again_at_the_next_tick(chain: Project):
    days = Days(
        3, lands={"S": [at(0, "04:30")]}, fails={at(0, "05:00"): ["stg", "mart"]}
    )
    assert play(chain, days) == ["0 05:00 stg+mart", "1 05:00 stg+mart"]


def test_a_load_while_the_build_runs_is_built_after_it(chain: Project):
    """At the next tick, or, where a deadline is still ahead, once that build
    has ended."""

    days = Days(3, lands={"S": [at(0, "04:30")]}, lands_during=[at(0, "05:00")])
    again = "0 05:30 stg+mart" if chain.deadlines else "1 05:00 stg+mart"
    assert play(chain, days) == ["0 05:00 stg+mart", again]


def test_a_load_while_a_long_build_runs_is_built_after_it(chain: Project):
    """The load is seen while the run is in progress, after the evaluation that
    requested it: Dagster's request no longer says so, the run does."""

    days = Days(3, lands={"S": [at(0, "04:30")]}, lands_mid_build=[at(0, "05:00")])
    # With a deadline ahead, as soon as that build has ended.
    again = "0 05:00 stg+mart" if chain.deadlines else "1 05:00 stg+mart"
    assert play(chain, days) == ["0 05:00 stg+mart", again]


def test_a_build_by_hand_after_the_load_leaves_the_tick_nothing_to_build(
    chain: Project,
):
    days = Days(
        2, lands={"S": [at(0, "04:00")]}, builds={at(0, "04:30"): ["stg", "mart"]}
    )
    assert play(chain, days) == []


def test_a_load_seen_in_the_same_evaluation_as_a_builds_end_is_kept(chain: Project):
    days = Days(
        2,
        builds={at(0, "04:30"): ["stg", "mart"]},
        lands_after_build=[at(0, "04:30")],
    )
    assert play(chain, days) == ["0 05:00 stg+mart"]


def test_a_staging_model_two_marts_share_is_built_for_each_at_its_tick():
    project = Project(
        {
            "stg": (("S",), DOWNSTREAM),
            "early": (("stg",), FIVE),
            "late": (("stg",), SEVENTEEN),
        }
    )
    assert play(project, Days(2, lands=daily("04:30"))) == [
        "0 05:00 stg+early",
        "0 17:00 stg+late",
        "1 05:00 stg+early",
        "1 17:00 stg+late",
    ]


def test_two_sources_are_built_together_once_the_last_one_lands():
    project = Project(
        {
            "a": (("A",), DOWNSTREAM),
            "b": (("B",), DOWNSTREAM),
            "mart": (("a", "b"), FIVE),
        }
    )
    both = daily("04:30", source="A") | daily("05:30", source="B")
    assert play(project, Days(2, lands=both)) == [
        "0 05:30 a+b+mart",
        "1 05:30 a+b+mart",
    ]
    assert play(project, Days(2, lands=daily("04:30", source="A"))) == []


def test_an_ephemeral_model_between_them_is_read_through():
    project = Project(
        {"stg": (("S",), EPHEMERAL), "mart": (("stg",), FIVE)},
    )
    assert play(project, Days(2, lands=daily("04:30"))) == [
        "0 05:00 mart",
        "1 05:00 mart",
    ]


# --- a load that comes between the tick and the deadline ---------------------------

#: A Monday to Friday mart, on a source that loads every day after its tick.
WEEKDAYS = {"stg": (("S",), DOWNSTREAM), "mart": (("stg",), "0 5 * * 1-5")}
LATE_CLOCK = ("04:00", "05:00", "05:30", "06:30", "08:00")


def _weekdays(deadline: str | None = "0 7 * * 1-5") -> Project:
    return Project(WEEKDAYS, deadlines={"mart": deadline} if deadline else {})


def test_mondays_late_load_is_built_though_the_weekends_built_the_tick():
    """Monday's tick builds what the weekend left, and the day's own load, which
    the deadline is for, is built when it lands."""

    days = Days(9, lands=daily("05:30", 9), clock=LATE_CLOCK)
    assert play(_weekdays(), days) == [
        *(f"{day} 05:30 stg+mart" for day in range(5)),
        "7 05:00 stg+mart",
        "7 05:30 stg+mart",
        "8 05:30 stg+mart",
    ]


def test_without_a_deadline_that_load_waits_for_the_next_tick():
    """The pair: nothing tells a late load from the next day's early one."""

    days = Days(9, lands=daily("05:30", 9), clock=LATE_CLOCK)
    assert play(_weekdays(None), days) == [
        *(f"{day} 05:30 stg+mart" for day in range(5)),
        "7 05:00 stg+mart",
        "8 05:00 stg+mart",
    ]


def test_a_load_after_the_deadline_waits_for_the_next_tick():
    project = Project(CHAIN.models, deadlines={"mart": SEVEN})
    lands = {"S": [at(0, "04:00"), at(0, "08:00")]}
    days = Days(2, lands=lands, clock=("03:00", *LATE_CLOCK))
    assert play(project, days) == ["0 05:00 stg+mart", "1 05:00 stg+mart"]


def test_a_source_that_loads_all_day_costs_one_more_build_a_tick():
    project = Project(CHAIN.models, deadlines={"mart": SEVEN})
    clock = ("03:00", "04:00", "05:00", "05:30", "06:00", "06:30", "08:00")
    lands = {"S": [at(d, c) for d in range(2) for c in clock]}
    assert play(project, Days(2, lands=lands, clock=clock)) == [
        "0 05:00 stg+mart",
        "0 05:30 stg+mart",
        "1 05:00 stg+mart",
        "1 05:30 stg+mart",
    ]


def test_each_of_two_late_sources_is_built():
    project = Project(
        {
            "a": (("A",), DOWNSTREAM),
            "b": (("B",), DOWNSTREAM),
            "mart": (("a", "b"), FIVE),
        },
        deadlines={"mart": SEVEN},
    )
    lands = {
        "A": [at(0, "04:00"), at(0, "05:30")],
        "B": [at(0, "04:00"), at(0, "06:30")],
    }
    days = Days(2, lands=lands, clock=("03:00", *LATE_CLOCK))
    assert play(project, days) == [
        "0 05:00 a+b+mart",
        "0 05:30 a+b+mart",
        "0 06:30 a+b+mart",
    ]


def test_a_late_load_reaches_a_child_on_a_later_cron():
    """The parent is built again for the late load, and its child, already
    built at its own tick, after it."""

    project = Project(
        {"stg": (("S",), FIVE), "mart": (("stg",), "0 6 * * *")},
        deadlines={"stg": SEVEN, "mart": "0 8 * * *"},
    )
    lands = {"S": [at(0, "04:00"), at(0, "06:30")]}
    days = Days(2, lands=lands, clock=("03:00", "04:00", "05:00", "06:00", "06:30"))
    assert play(project, days) == [
        "0 05:00 stg",
        "0 06:00 mart",
        "0 06:30 stg",
        "0 06:30 mart",
    ]


# --- partitions ---------------------------------------------------------------------


@pytest.mark.parametrize("partitioned", ["stg", "mart"])
def test_a_partitioned_model_is_built_at_the_tick(partitioned: str):
    """The two never share a run, so the mart follows its parent."""

    project = Project(CHAIN.models, partitioned=frozenset({partitioned}))
    assert play(project, Days(2, lands=daily("04:30"))) == [
        "0 05:00 stg",
        "0 05:00 mart",
        "1 05:00 stg",
        "1 05:00 mart",
    ]


def test_a_load_before_midnight_builds_the_partition_that_closes_at_midnight():
    project = Project({"fct": (("S",), FIVE)}, partitioned=frozenset({"fct"}))
    days = Days(
        3,
        lands={"S": [at(0, "04:00"), at(0, "23:30")]},
        clock=("03:00", "04:00", "05:00", "23:30"),
    )
    assert play(project, days) == ["0 05:00 fct", "1 05:00 fct"]


# --- a parent on a cron of its own --------------------------------------------------


def _two_crons(source: str, parent: str = FIVE, child: str = HALF_PAST_SIX) -> Project:
    return Project({"stg": ((source,), parent), "mart": (("stg",), child)})


def test_a_child_of_an_earlier_cron_is_built_at_its_own_tick():
    assert play(_two_crons(RAW), Days(2)) == [
        "0 05:00 stg",
        "0 06:30 mart",
        "1 05:00 stg",
        "1 06:30 mart",
    ]


def test_the_condition_before_this_rule_builds_that_child_a_day_late():
    assert play(_two_crons(RAW), Days(2), todays_rule=True) == [
        "0 05:00 stg",
        "1 05:00 stg+mart",
    ]


def test_a_failed_parent_holds_its_child_back():
    days = Days(2, fails={at(1, "05:00"): ["stg"]})
    assert play(_two_crons(RAW), days) == ["0 05:00 stg", "0 06:30 mart", "1 05:00 stg"]


def test_a_parent_that_runs_more_often_does_not_hold_its_child_to_the_next_run():
    project = _two_crons(RAW, parent="0 */4 * * *", child=FIVE)
    days = Days(1, clock=("03:00", "04:00", "05:00", "08:00"))
    assert play(project, days) == ["0 04:00 stg", "0 05:00 mart", "0 08:00 stg"]


def test_a_child_waits_for_a_parent_whose_source_has_not_landed():
    """The parent rightly skips a tick with no load, and so does the child."""

    lands = {"S": [at(0, "04:30")]}
    assert play(_two_crons("S"), Days(2, lands=lands)) == [
        "0 05:00 stg",
        "0 06:30 mart",
    ]


def test_a_parent_that_skipped_its_latest_tick_still_feeds_its_child():
    """The parent runs at 04:00 and, with no load since, not at 08:00."""

    project = _two_crons("S", parent="0 */4 * * *", child="0 9 * * *")
    days = Days(
        1,
        lands={"S": [at(0, "03:30")]},
        clock=("03:00", "03:30", "04:00", "08:00", "09:00"),
    )
    assert play(project, days) == ["0 04:00 stg", "0 09:00 mart"]


def test_a_parents_own_build_after_one_in_the_childs_run_is_still_late():
    """The parent is built in the child's run first, which tells the child
    nothing, then by a run of its own, which is news: the child is built again
    before its deadline."""

    project = Project(
        {"stg": (("S",), FIVE), "mart": (("stg",), "0 6 * * *")},
        deadlines={"stg": SEVEN, "mart": "0 8 * * *"},
    )
    lands = {"S": [at(0, "04:00"), at(0, "06:15"), at(0, "06:30")]}
    days = Days(1, lands=lands, clock=("03:00", "04:00", "06:15", "06:30"))
    assert play(project, days) == [
        "0 06:15 stg+mart",
        "0 06:30 stg",
        "0 06:30 mart",
    ]


def test_a_parent_built_in_the_childs_own_run_is_not_news_to_it():
    """A load after both ticks builds both in one run. The next day's tick waits
    for the next load rather than building the mart from what it already read."""

    days = Days(2, lands=daily("17:00"))
    assert play(_two_crons("S"), days) == ["0 17:00 stg+mart", "1 17:00 stg+mart"]


def test_a_model_between_two_crons_is_built_for_each_child():
    project = Project(
        {
            "stg": (("S",), FIVE),
            "mid": (("stg",), DOWNSTREAM),
            "one": (("mid",), HALF_PAST_SIX),
            "two": (("mid",), SEVENTEEN),
        }
    )
    assert play(project, Days(2, lands=daily("04:30"))) == [
        "0 05:00 stg",
        "0 06:30 mid+one",
        "0 17:00 mid+two",
        "1 05:00 stg",
        "1 06:30 mid+one",
        "1 17:00 mid+two",
    ]


@pytest.mark.parametrize("source", [RAW, "S"])
def test_a_partitioned_parent_and_child_are_built_for_the_same_day(source: str):
    project = Project(_two_crons(source).models, partitioned=frozenset({"stg", "mart"}))
    lands = {} if source == RAW else daily("04:30")
    assert play(project, Days(2, lands=lands)) == [
        "0 05:00 stg",
        "0 06:30 mart",
        "1 05:00 stg",
        "1 06:30 mart",
    ]


# --- a seed or a snapshot between them (#2257) ---------------------------------------

#: The chain, with a snapshot of the staging model between it and the mart.
HISTORY = {
    "stg": (("S",), DOWNSTREAM),
    "snapshot": (("stg",), SNAPSHOT),
    "mart": (("snapshot",), FIVE),
}


def test_a_late_load_reaches_the_mart_through_a_snapshot():
    """The snapshot is in both builds of the day: the tick's, and the one more
    its mart's deadline asks for."""

    project = Project(HISTORY, deadlines={"mart": SEVEN})
    lands = {"S": [at(0, "04:30"), at(0, "05:30")]}
    assert play(project, Days(2, lands=lands)) == [
        "0 05:00 stg+snapshot+mart",
        "0 05:30 stg+snapshot+mart",
    ]


def test_a_snapshot_of_a_snapshot_runs_at_each_cron_that_reads_it():
    project = Project(
        {
            "snapshot_a": ((RAW,), SNAPSHOT),
            "snapshot_b": (("snapshot_a",), SNAPSHOT),
            "early": (("snapshot_b",), FIVE),
            "late": (("snapshot_b",), SEVENTEEN),
        }
    )
    assert play(project, Days(2)) == [
        "0 05:00 snapshot_a+snapshot_b+early",
        "0 17:00 snapshot_a+snapshot_b+late",
        "1 05:00 snapshot_a+snapshot_b+early",
        "1 17:00 snapshot_a+snapshot_b+late",
    ]


def test_a_partitioned_mart_is_built_at_the_tick_after_its_snapshot_or_over_a_seed():
    """A partitioned model shares no run with the snapshot, so it follows it. A
    seed asks for nothing."""

    partitioned = frozenset({"mart"})
    over_snapshot = {"snapshot": ((RAW,), SNAPSHOT), "mart": (("snapshot",), FIVE)}
    assert play(Project(over_snapshot, partitioned), Days(2)) == [
        "0 05:00 snapshot",
        "0 05:00 mart",
        "1 05:00 snapshot",
        "1 05:00 mart",
    ]
    over_seed = {"seed": ((), SEED), "mart": (("seed",), FIVE)}
    assert play(Project(over_seed, partitioned), Days(2)) == [
        "0 05:00 mart",
        "1 05:00 mart",
    ]


@pytest.mark.parametrize(
    ("parent", "trigger"), [("stg", DOWNSTREAM), ("snapshot", SNAPSHOT)]
)
def test_a_failed_test_on_either_holds_the_mart_for_that_tick_alone(
    parent: str, trigger: str
):
    """A snapshot as a staging model. The partitioned mart has a run of its own,
    so what the failed test of the day before held back is seen: it is not
    requested that day, and is the next, when the test passes."""

    project = Project(
        {parent: ((RAW,), trigger), "mart": ((parent,), FIVE)},
        partitioned=frozenset({"mart"}),
        tested=frozenset({parent}),
    )
    assert play(project, Days(3, fails_test={at(1, "05:00"): [parent]})) == [
        f"0 05:00 {parent}",
        "0 05:00 mart",
        f"1 05:00 {parent}",
        f"2 05:00 {parent}",
        "2 05:00 mart",
    ]


# --- what the conditions hold -------------------------------------------------------


def _conditions(project: Project, **translator: Any) -> dict[str, Any]:
    built = ejected_mod.ScheduleTranslator(
        project.schedule(), code_references=False, **translator
    )
    applied = built.applied(project.manifest(), None)
    return {
        uid.rsplit(".", 1)[-1]: condition for uid, (condition, _) in applied.items()
    }


def _plain(cron: str) -> Any:
    return dg.AutomationCondition.on_cron(cron, cron_timezone="UTC") & (
        dg.AutomationCondition.all_deps_blocking_checks_passed()
    )


def test_a_model_with_neither_keeps_dagsters_own_condition():
    """No observed source and no parent on another cron: nothing changes."""

    project = Project(
        {
            "stg": ((RAW,), FIVE),
            "mid": (("stg",), DOWNSTREAM),
            "mart": (("mid",), FIVE),
        }
    )
    ignored = dg.AssetSelection.assets(_key(RAW))
    conditions = _conditions(project)
    assert conditions["stg"] == _plain(FIVE).ignore(ignored)
    assert conditions["mart"] == _plain(FIVE).ignore(ignored)


def test_a_model_the_component_leaves_out_is_named_by_no_condition():
    """Its key is in no asset graph of this component's, nor is what it reads,
    and Dagster fails an evaluation that names such a key."""

    project = Project(
        {
            "stg": (("S",), DOWNSTREAM),
            "other": (("S",), FIVE),
            "mart": (("stg", "other"), HALF_PAST_SIX),
        }
    )
    assert "stg" not in str(_plain(HALF_PAST_SIX))
    everything = _conditions(project)["mart"]
    assert everything != _plain(HALF_PAST_SIX)
    alone = _conditions(project, selected={_uid("mart")})["mart"]
    assert alone == _plain(HALF_PAST_SIX)


def test_a_snapshot_the_component_leaves_out_is_not_read_through():
    """Nothing here runs it, so the source above it says nothing of the mart."""

    project = Project(HISTORY)
    everything = _conditions(project)["mart"]
    assert everything != _plain(FIVE)
    alone = _conditions(project, selected={_uid("mart"), _uid("stg")})["mart"]
    assert alone == _plain(FIVE)


def test_a_condition_a_snapshots_own_meta_gives_it_stands():
    def condition(meta: dict[str, Any]) -> Any:
        manifest = Project(HISTORY).manifest()
        manifest["nodes"][_uid("snapshot")]["meta"] = meta
        translator = ejected_mod.ScheduleTranslator(
            Project(HISTORY).schedule(), code_references=False
        )
        spec = translator.get_asset_spec(manifest, _uid("snapshot"), None)
        return spec.automation_condition

    eager = {"auto_materialize_policy": {"type": "eager"}}
    assert condition({}) == dg.AutomationCondition.any_downstream_conditions()
    assert condition({"dagster": eager}) == (
        dg.AutoMaterializePolicy.eager().to_automation_condition()
    )


def _sinces(condition: Any) -> list[Any]:
    own = [condition] if type(condition).__name__ == "SinceCondition" else []
    return own + [s for child in condition.children for s in _sinces(child)]


def _read_by(model: str) -> Any:
    """Everything ``model``'s condition reads of the source, on the source."""

    project = Project({model: (("S",), FIVE)}, deadlines={model: SEVEN})
    (entry,) = project.schedule().models()
    inputs = ejected_mod.CronInputs(_key(model), sources=(_key("S"),))
    late = ejected_mod._late_again(entry, inputs)
    (arrived,) = [c for c in late.children if c.name == "shop/S"]
    return arrived.operand | ejected_mod._changed_since_built(_key(model), _key("S"))


def test_no_two_inputs_share_the_state_dagster_keeps():
    """Dagster keeps a ``since``'s state by its target and its two children's
    names. Two that share one under one asset overwrite each other, silently."""

    target = _key("S")
    ids = [
        since.get_node_unique_id(parent_unique_id=None, index=None, target_key=target)
        for model in ("one", "two")
        for since in _sinces(_read_by(model))
    ]
    # Two for what changed since the model's build and one for a late load; the
    # first change since a tick is one fact, whichever model reads it.
    assert len(ids) == 8
    assert len(set(ids)) == 7
