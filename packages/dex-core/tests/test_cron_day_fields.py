"""The two day fields of a cron, combined as Dagster combines them (#1941).

Dagster's iterator (its bundled croniter) reads a day field as restricting
nothing when one of its items is a bare ``*``, or when it names every day it can
and the other day field's text holds a ``*``; where both fields restrict, a day
fires where either matches. Both of Dex's tick walkers read the fields through
:func:`exmergo_dex_core.cron.restricted_day_fields`: the core one
(:func:`exmergo_dex_core.cron.ticks`, ``count_ticks``), which the maintain
timeline counts missed runs with, and the plan's schedule view
(:func:`exmergo_dex_core.transform.orchestration_schedule_view.ticks`).

Each clause has a case that fires it and one that keeps it quiet. The contract
cases hold both walkers to Dagster's own iterator, where it is installed.
"""

from __future__ import annotations

from datetime import UTC, date, datetime, timedelta

import pytest

from exmergo_dex_core.cron import count_ticks, restricted_day_fields, ticks
from exmergo_dex_core.maintain.schedule_adherence import shared_cron
from exmergo_dex_core.maintain.timeline import GapSchedule, _missed_runs
from exmergo_dex_core.orchestration_schedule import load_schedule
from exmergo_dex_core.transform import orchestration_schedule_view as view

#: The issue's window: after 2026-03-26 00:00 UTC, through 2026-04-03 00:00 UTC.
START = datetime(2026, 3, 26, tzinfo=UTC)
END = datetime(2026, 4, 3, tzinfo=UTC)
YEAR_START = datetime(2026, 1, 1, tzinfo=UTC)
YEAR_END = datetime(2027, 1, 1, tzinfo=UTC)
ZONES = ("UTC", "America/New_York")


def _schedule(cron: str) -> GapSchedule:
    """The entry the issue loads, read as the timeline reads a declared cron."""

    text = f"""\
version: 1
entries:
  - model: orders
    trigger: on_cron
    cron: "{cron}"
    tz: UTC
"""
    declared = shared_cron(load_schedule(text))
    assert declared == (cron, "UTC")
    return GapSchedule(basis="declared", cron=declared[0], tz=declared[1])


def _core_days(cron: str) -> list[date]:
    return [t.date() for t in ticks(cron, "UTC", START, END)]


def _view_days(cron: str) -> list[date]:
    return [
        t.date() for t in view.ticks(cron, "UTC", START + timedelta(seconds=1), END)
    ]


def _days(*days: tuple[int, int]) -> list[date]:
    return [date(2026, month, day) for month, day in days]


# --- the issue's acceptance -------------------------------------------------------


@pytest.mark.parametrize(
    ("cron", "missed"),
    [
        pytest.param("0 0 */2 * 1", 5, id="stepped-day-of-month"),
        pytest.param("0 0 1 * */2", 4, id="stepped-day-of-week"),
        pytest.param("0 0 * * *", 7, id="daily"),
        pytest.param("0 0 * * 1", 0, id="monday-only"),
        pytest.param("0 0 1 * 1", 1, id="first-or-monday"),
    ],
)
def test_the_timeline_counts_the_missed_runs_dagster_fires(cron, missed):
    # The last observation, at the window's end, fills one tick.
    assert _missed_runs(START, END, _schedule(cron)) == missed
    assert count_ticks(cron, "UTC", START, END) == missed + 1


# 2026-03-26 is a Thursday, so the window's Mondays are 30 March only.
ISSUE_DAYS = [
    pytest.param(
        "0 0 */2 * 1",
        _days((3, 27), (3, 29), (3, 30), (3, 31), (4, 1), (4, 3)),
        id="odd-days-or-monday",
    ),
    pytest.param(
        "0 0 1 * */2",
        _days((3, 28), (3, 29), (3, 31), (4, 1), (4, 2)),
        id="first-or-sun-tue-thu-sat",
    ),
    pytest.param(
        "0 0 * * *",
        _days((3, 27), (3, 28), (3, 29), (3, 30), (3, 31), (4, 1), (4, 2), (4, 3)),
        id="daily",
    ),
    pytest.param("0 0 * * 1", _days((3, 30)), id="monday-only"),
    pytest.param("0 0 1 * 1", _days((3, 30), (4, 1)), id="first-or-monday"),
]


@pytest.mark.parametrize(("cron", "expected"), ISSUE_DAYS)
def test_both_walkers_fire_the_issue_s_expressions_on_dagster_s_days(cron, expected):
    assert _core_days(cron) == expected
    assert _view_days(cron) == expected


# --- one case per clause, firing and quiet -----------------------------------------

CLAUSES = [
    # A bare `*` item restricts nothing.
    pytest.param("*", "1", (False, True), id="bare-star-fires"),
    pytest.param("5,*", "1", (False, True), id="bare-star-item-fires"),
    pytest.param("1", "1,*", (True, False), id="bare-star-item-weekday-fires"),
    pytest.param("*/1", "1", (True, True), id="stepped-star-is-no-bare-star"),
    # A field naming every day restricts nothing where the other holds a `*`.
    pytest.param("*/1", "*/2", (False, True), id="every-day-beside-a-star-fires"),
    pytest.param("1-31", "1,*/2", (False, True), id="star-anywhere-in-the-other"),
    pytest.param("*/2", "0-6", (True, False), id="every-weekday-beside-a-star"),
    pytest.param("*/2", "1-7", (True, False), id="seven-is-sunday"),
    pytest.param("*/2", "0-7", (True, False), id="zero-to-seven-is-every-weekday"),
    pytest.param("*/2", "SUN-SAT", (True, False), id="named-every-weekday"),
    pytest.param("*/1", "1", (True, True), id="every-day-no-star-beside-it"),
    pytest.param("1-31", "1-5", (True, True), id="every-day-numbers-beside-numbers"),
    pytest.param("*/2", "*/2", (True, True), id="not-every-day-beside-a-star"),
    pytest.param("*/2", "1-6", (True, True), id="not-every-weekday-beside-a-star"),
]


@pytest.mark.parametrize(("day", "weekday", "restricted"), CLAUSES)
def test_each_day_field_restricts_as_dagster_reads_it(day, weekday, restricted):
    assert restricted_day_fields(day, weekday) == restricted


WALKED = [
    # Both restrict: a day fires where either matches.
    pytest.param(
        "0 0 */2 * */2",
        _days((3, 27), (3, 28), (3, 29), (3, 31), (4, 1), (4, 2), (4, 3)),
        id="both-restrict-union",
    ),
    pytest.param(
        "0 0 */1 * 1",
        _days((3, 27), (3, 28), (3, 29), (3, 30), (3, 31), (4, 1), (4, 2), (4, 3)),
        id="every-day-with-no-star-beside-restricts",
    ),
    # One restricts nothing: a day fires where both match.
    pytest.param(
        "0 0 */2 * 0-6",
        _days((3, 27), (3, 29), (3, 31), (4, 1), (4, 3)),
        id="every-weekday-beside-a-star-odd-days-only",
    ),
    pytest.param(
        "0 0 */2 * 1-7",
        _days((3, 27), (3, 29), (3, 31), (4, 1), (4, 3)),
        id="one-to-seven-beside-a-star-odd-days-only",
    ),
    pytest.param(
        "0 0 1-31 * */2",
        _days((3, 28), (3, 29), (3, 31), (4, 2)),
        id="every-day-beside-a-star-sun-tue-thu-sat",
    ),
    pytest.param(
        "0 0 5,* * 1",
        _days((3, 30)),
        id="bare-star-item-monday-only",
    ),
]


@pytest.mark.parametrize(("cron", "expected"), WALKED)
def test_both_walkers_combine_the_day_fields_by_the_rule(cron, expected):
    assert _core_days(cron) == expected
    assert _view_days(cron) == expected


# --- the contract: Dagster's own iterator -----------------------------------------

DAY_OF_MONTH = ("*", "*/1", "*/2", "*/7", "1-31", "1", "1,15", "2-30/2", "5,*")
DAY_OF_WEEK = (
    *("*", "*/1", "*/2", "0-6", "0-7", "1-7", "1-5", "1", "7"),
    *("MON", "SUN-SAT", "1,*"),
)
PAIRINGS = [f"0 0 {d} * {w}" for d in DAY_OF_MONTH for w in DAY_OF_WEEK]


def _dagster(cron: str, tz: str, start: datetime, end: datetime) -> list[datetime]:
    """Dagster's ticks of ``cron`` in ``tz`` after ``start``, up to ``end``."""

    schedules = pytest.importorskip("dagster._utils.schedules")
    out: list[datetime] = []
    for instant in schedules.schedule_execution_time_iterator(
        start.timestamp() + 1, cron, tz
    ):
        at = instant.astimezone(UTC)
        if at > end:
            return out
        out.append(at)
    return out


@pytest.mark.parametrize("cron", PAIRINGS)
def test_every_pairing_of_day_fields_ticks_as_dagster_does(cron):
    for start, end in ((START, END), (YEAR_START, YEAR_END)):
        for tz in ZONES:
            expected = _dagster(cron, tz, start, end)
            assert ticks(cron, tz, start, end) == expected, (cron, tz, start)
            assert count_ticks(cron, tz, start, end) == len(expected)
            walked = list(view.ticks(cron, tz, start + timedelta(seconds=1), end))
            assert walked == expected, (cron, tz, start)
