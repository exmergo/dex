"""An unrestricted every-hour cron, ticked as Dagster ticks it (#1943).

Dagster's iterator places ``0 * * * *`` at its minute past each UTC hour,
whatever zone the schedule names. In ``Australia/Lord_Howe``, whose clocks
move half an hour, reading the minute on the local clock instead disagrees
on both the number and the placement of the ticks: 191 against Dagster's
192 over the eight days from 2026-04-02, where the fall change repeats no
local hour, and 193 against 192 from 2026-10-01, where the skipped local
hour is placed at the end of its gap beside the hour after it, and the
first tick is at 00:30 UTC where Dagster's is at 01:00 UTC. Both of Dex's
tick walkers read the case through
:func:`exmergo_dex_core.cron.every_hour_utc_minutes`: the core one
(:func:`exmergo_dex_core.cron.ticks`, ``count_ticks``), which the maintain
heartbeat counts missed runs with, and the plan's schedule view
(:func:`exmergo_dex_core.transform.orchestration_schedule_view.ticks`).

Each guarantee is a pair: a case built to break it, which must fail, and one
built to hold it, which must pass. The contract cases hold both lists to
Dagster's own iterator, where it is installed, so an upstream change to
this placement fails here rather than drifting silently.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from itertools import pairwise

import pytest

from exmergo_dex_core.cron import count_ticks, every_hour_utc_minutes, ticks
from exmergo_dex_core.maintain.schedule_adherence import shared_cron
from exmergo_dex_core.maintain.timeline import GapSchedule, _missed_runs
from exmergo_dex_core.orchestration_schedule import load_schedule
from exmergo_dex_core.transform import orchestration_schedule_view as view

LORD_HOWE = "Australia/Lord_Howe"
ROME = "Europe/Rome"
HOURLY = "0 * * * *"

#: The issue's windows: eight UTC days from midnight, start excluded, end
#: included. The fall change is 2026-04-05 02:00 local (+11:00 to +10:30)
#: and the spring change 2026-10-04 02:00 local (+10:30 to +11:00).
WINDOWS = [
    pytest.param(datetime(2026, 4, 2, tzinfo=UTC), id="fall"),
    pytest.param(datetime(2026, 10, 1, tzinfo=UTC), id="spring"),
]


def _window(start: datetime) -> tuple[datetime, datetime]:
    return start, start + timedelta(days=8)


def _utc_hourly(start: datetime, minute: int = 0) -> list[datetime]:
    return [start + timedelta(hours=i, minutes=minute) for i in range(1, 193)]


def _dagster(cron: str, tz: str, start: datetime, end: datetime) -> list[datetime]:
    """Dagster's ticks of ``cron`` in ``tz`` after ``start``, up to ``end``,
    read as the issue reads them: the iterator starts one second after the
    lower bound and its ticks are converted to UTC."""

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


# --- the issue's acceptance -------------------------------------------------------


@pytest.mark.parametrize("start", WINDOWS)
def test_both_walkers_tick_the_issue_s_windows_on_the_utc_hour(start):
    start, end = _window(start)
    expected = _utc_hourly(start)
    assert len(expected) == 192
    assert ticks(HOURLY, LORD_HOWE, start, end) == expected
    assert count_ticks(HOURLY, LORD_HOWE, start, end) == 192
    walked = list(view.ticks(HOURLY, LORD_HOWE, start + timedelta(seconds=1), end))
    assert walked == expected


def test_the_october_window_opens_at_one_utc_not_half_past_midnight():
    start, end = _window(datetime(2026, 10, 1, tzinfo=UTC))
    found = ticks(HOURLY, LORD_HOWE, start, end)
    assert found[0] == datetime(2026, 10, 1, 1, tzinfo=UTC)
    assert datetime(2026, 10, 1, 0, 30, tzinfo=UTC) not in found
    # The spring change adds no tick at the end of the skipped half hour:
    # 2026-10-03 15:30 UTC is 02:30 local, the first instant after the gap.
    assert datetime(2026, 10, 3, 15, 30, tzinfo=UTC) not in found


def test_the_april_window_holds_no_ninety_minute_gap():
    start, end = _window(datetime(2026, 4, 2, tzinfo=UTC))
    found = ticks(HOURLY, LORD_HOWE, start, end)
    gaps = {later - earlier for earlier, later in pairwise(found)}
    assert gaps == {timedelta(hours=1)}
    # The fall change repeats 01:30 to 01:59 local; no tick is placed at
    # the second pass beside the hourly ones.
    assert datetime(2026, 4, 4, 15, 30, tzinfo=UTC) not in found


@pytest.mark.parametrize("start", WINDOWS)
def test_the_heartbeat_counts_the_missed_runs_dagster_fires(start):
    start, end = _window(start)
    text = f"""\
version: 1
entries:
  - model: orders
    trigger: on_cron
    cron: "{HOURLY}"
    tz: {LORD_HOWE}
"""
    declared = shared_cron(load_schedule(text))
    assert declared == (HOURLY, LORD_HOWE)
    schedule = GapSchedule(basis="declared", cron=declared[0], tz=declared[1])
    # The last observation, at the window's end, fills one of the 192 ticks.
    assert _missed_runs(start, end, schedule) == 191


@pytest.mark.parametrize("start", WINDOWS)
def test_the_issue_s_lists_are_dagsters(start):
    """The contract: both lists are Dagster's iterator's, instant for
    instant, on the supported scheduler."""

    start, end = _window(start)
    theirs = _dagster(HOURLY, LORD_HOWE, start, end)
    assert theirs == _utc_hourly(start)
    assert ticks(HOURLY, LORD_HOWE, start, end) == theirs
    walked = list(view.ticks(HOURLY, LORD_HOWE, start + timedelta(seconds=1), end))
    assert walked == theirs


# --- the case, firing and quiet ---------------------------------------------------


@pytest.mark.parametrize(
    ("cron", "minutes"),
    [
        pytest.param("0 * * * *", (0,), id="hourly-fires"),
        pytest.param("0 0-23 * * *", (0,), id="every-hour-written-out-fires"),
        pytest.param("0 */1 * * *", (0,), id="stepped-hour-fires"),
        pytest.param("0,30 * * * *", (0, 30), id="two-minutes-fire"),
        pytest.param("30 * * * *", (30,), id="half-past-fires"),
        pytest.param("0 * * 1-12 *", (0,), id="every-month-written-out-fires"),
        pytest.param("0 1 * * *", None, id="a-fixed-hour-is-quiet"),
        pytest.param("0 */2 * * *", None, id="some-hours-are-quiet"),
        pytest.param("0 * */2 * *", None, id="a-restricting-day-is-quiet"),
        pytest.param("0 * * 1 *", None, id="a-restricting-month-is-quiet"),
        pytest.param("0 * * * 1", None, id="a-restricting-weekday-is-quiet"),
    ],
)
def test_only_an_unrestricted_every_hour_cron_ticks_on_the_utc_hour(cron, minutes):
    assert every_hour_utc_minutes(cron) == minutes


@pytest.mark.parametrize("cron", ["0 0-23 * * *", "0 */1 * * *"])
def test_the_same_hourly_cron_however_written_ticks_the_same(cron):
    start, end = _window(datetime(2026, 10, 1, tzinfo=UTC))
    assert ticks(cron, LORD_HOWE, start, end) == _utc_hourly(start)
    assert ticks(cron, LORD_HOWE, start, end) == _dagster(cron, LORD_HOWE, start, end)


def test_a_half_past_hourly_cron_ticks_at_half_past_each_utc_hour():
    start, end = _window(datetime(2026, 10, 1, tzinfo=UTC))
    expected = [start + timedelta(minutes=30), *_utc_hourly(start, minute=30)[:-1]]
    assert ticks("30 * * * *", LORD_HOWE, start, end) == expected
    assert ticks("30 * * * *", LORD_HOWE, start, end) == _dagster(
        "30 * * * *", LORD_HOWE, start, end
    )


def test_a_fixed_local_hour_keeps_its_local_meaning():
    """The pair: a cron naming an hour is still placed on the local clock,
    so the half-hour change still moves it by half an hour in UTC."""

    fall = ticks(
        "0 1 * * *",
        LORD_HOWE,
        datetime(2026, 4, 4, tzinfo=UTC),
        datetime(2026, 4, 7, tzinfo=UTC),
    )
    assert fall == [
        datetime(2026, 4, 4, 14, tzinfo=UTC),  # 01:00 at +11:00
        datetime(2026, 4, 5, 14, 30, tzinfo=UTC),  # 01:00 at +10:30
        datetime(2026, 4, 6, 14, 30, tzinfo=UTC),
    ]
    spring = ticks(
        "0 2 * * *",
        LORD_HOWE,
        datetime(2026, 10, 3, tzinfo=UTC),
        datetime(2026, 10, 5, tzinfo=UTC),
    )
    assert spring == [
        # 02:00 is skipped on 2026-10-04: the first instant after the gap,
        # 02:30 at +11:00.
        datetime(2026, 10, 3, 15, 30, tzinfo=UTC),
        datetime(2026, 10, 4, 15, tzinfo=UTC),  # 02:00 at +11:00
    ]


# --- the controls: UTC and Rome ---------------------------------------------------


@pytest.mark.parametrize("tz", ["UTC", ROME])
@pytest.mark.parametrize("start", WINDOWS)
def test_the_hourly_controls_tick_as_before(tz, start):
    start, end = _window(start)
    assert ticks(HOURLY, tz, start, end) == _utc_hourly(start)
    assert ticks(HOURLY, tz, start, end) == _dagster(HOURLY, tz, start, end)


def test_rome_s_repeated_hour_still_ticks_on_both_passes():
    # Rome sets its clocks back at 03:00 on 2027-10-31, so 02:00 local is
    # held at 00:00 UTC and again at 01:00 UTC: both are hourly ticks.
    start = datetime(2027, 10, 30, 23, tzinfo=UTC)
    end = datetime(2027, 10, 31, 3, tzinfo=UTC)
    expected = [start + timedelta(hours=i) for i in range(1, 5)]
    assert ticks(HOURLY, ROME, start, end) == expected
    assert list(view.ticks(HOURLY, ROME, start + timedelta(seconds=1), end)) == expected
    assert ticks(HOURLY, ROME, start, end) == _dagster(HOURLY, ROME, start, end)


def test_rome_s_skipped_hour_still_holds_no_extra_tick():
    # Rome sets its clocks forward at 02:00 on 2027-03-28, so that local
    # day holds 23 hourly ticks: the skipped hour and the hour after the
    # gap share the one instant at 01:00 UTC.
    start = datetime(2027, 3, 27, 22, 30, tzinfo=UTC)
    end = datetime(2027, 3, 28, 21, 30, tzinfo=UTC)
    found = ticks(HOURLY, ROME, start, end)
    assert len(found) == 23
    assert found == _dagster(HOURLY, ROME, start, end)
