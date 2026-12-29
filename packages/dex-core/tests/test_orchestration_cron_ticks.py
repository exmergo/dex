"""The scheduled-checks job's cron, read as Dagster ticks it (#1881).

Where a repeated hour or a skipped time puts the ticks, and whether a job ever
fires, read by the plan (:func:`exmergo_dex_core.check_cadence.next_ticks`,
:func:`~exmergo_dex_core.check_cadence.runs_in_year`) and by the load
(:func:`exmergo_dex_core.dagster.ejected.build_jobs`). The outside behaviour
these rely on is Dagster's own iterator, ``cron_string_iterator``, which the
contract cases read beside each pair.

Each guarantee is a pair: a case built to break it, which must fail, and one
built to hold it, which must pass.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest

from exmergo_dex_core import check_cadence as cc
from exmergo_dex_core.transform import orchestration_schedule_view as view

ROME = "Europe/Rome"
YEAR = timedelta(days=366)


def _z(text: str) -> datetime:
    return datetime.fromisoformat(text.replace("Z", "+00:00"))


def _utc(instants: list[str]) -> list[datetime]:
    return [datetime.fromisoformat(i).astimezone(UTC) for i in instants]


def _dagster(cron: str, tz: str, start: datetime, end: datetime) -> list[datetime]:
    """Dagster's ticks of ``cron`` in ``tz`` after ``start``, up to ``end``."""

    schedules = pytest.importorskip("dagster._utils.schedules")
    out: list[datetime] = []
    for instant in schedules.cron_string_iterator(start.timestamp(), cron, tz):
        at = instant.astimezone(UTC)
        if at > end:
            return out
        out.append(at)
    return out


# --- order: a repeated hour ---------------------------------------------------------

#: Rome sets its clocks back at 03:00 on 2027-10-31, so 02:00 to 02:59 local is
#: held twice: 00:00Z to 00:59Z, then 01:00Z to 01:59Z.
ORDER = [
    pytest.param(
        "0,30 * * * *",
        ROME,
        "2027-10-31T00:00:00Z",
        ["2027-10-31T00:30Z", "2027-10-31T01:00Z", "2027-10-31T01:30Z"],
        id="rome-0,30",
    ),
    pytest.param(
        "0,20,40 * * * *",
        ROME,
        "2027-10-30T23:59:00Z",
        ["2027-10-31T00:00Z", "2027-10-31T00:20Z", "2027-10-31T00:40Z"],
        id="rome-0,20,40",
    ),
    # The pair: the same crons in UTC, where no hour repeats, read as before.
    pytest.param(
        "0,30 * * * *",
        "UTC",
        "2027-10-31T00:00:00Z",
        ["2027-10-31T00:30Z", "2027-10-31T01:00Z", "2027-10-31T01:30Z"],
        id="utc-0,30",
    ),
    pytest.param(
        "0,20,40 * * * *",
        "UTC",
        "2027-10-30T23:59:00Z",
        ["2027-10-31T00:00Z", "2027-10-31T00:20Z", "2027-10-31T00:40Z"],
        id="utc-0,20,40",
    ),
]


@pytest.mark.parametrize(("cron", "tz", "now", "expected"), ORDER)
def test_the_next_ticks_in_a_repeated_hour_are_in_order(cron, tz, now, expected):
    """A break: the two passes of a repeated minute yielded together put a
    later tick before an earlier one, and the first three miss one."""

    assert _utc(cc.next_ticks(cron, tz, _z(now))) == [_z(e) for e in expected]


@pytest.mark.parametrize(("cron", "tz", "now", "expected"), ORDER)
def test_the_next_ticks_in_a_repeated_hour_are_dagsters(cron, tz, now, expected):
    """The contract: the next ticks are the first three of Dagster's iterator,
    in its order."""

    start = _z(now) + timedelta(seconds=1)
    theirs = _dagster(cron, tz, start, start + timedelta(days=1))[:3]
    assert _utc(cc.next_ticks(cron, tz, _z(now))) == theirs
    assert [_z(e) for e in expected] == theirs


@pytest.mark.parametrize(
    ("cron", "tz"),
    [
        pytest.param("0,30 * * * *", ROME, id="rome-0,30"),
        pytest.param("0,20,40 * * * *", ROME, id="rome-0,20,40"),
        pytest.param("0,30 * * * *", "UTC", id="utc-0,30"),
    ],
)
def test_the_ticks_across_a_repeated_hour_are_dagsters_in_order(cron, tz):
    """Every tick across the day the clocks go back, as Dagster yields them."""

    start, end = _z("2027-10-30T12:10:00Z"), _z("2027-11-01T12:10:00Z")
    mine = list(view.ticks(cron, tz, start, end))
    assert mine == sorted(mine)
    assert mine == _dagster(cron, tz, start, end)


# --- once: times the clocks skip ----------------------------------------------------

#: Rome sets its clocks forward at 02:00 on 2027-03-28 (and 2028-03-26), so 02:00
#: to 02:59 local is skipped, and a time in it is placed at 03:00 (01:00Z).
SPRING = _z("2027-03-27T12:00:00Z")


def test_skipped_times_sharing_an_instant_tick_once():
    """A break: 02:00 and 02:30 both placed at 03:00 yield that instant twice,
    and the next ticks hold it twice."""

    cron = "0,30 2 * * *"
    assert _utc(cc.next_ticks(cron, ROME, SPRING)) == [
        _z("2027-03-28T01:00Z"),
        _z("2027-03-29T00:00Z"),
        _z("2027-03-29T00:30Z"),
    ]
    year = list(view.ticks(cron, ROME, SPRING, SPRING + YEAR))
    assert len(year) == len(set(year))
    # Two a day for 366 days, but one on each of the two spring-forward days.
    assert cc.runs_in_year(cron, ROME, SPRING) == 730


def test_a_skipped_hour_and_the_hour_after_the_gap_tick_once():
    """A break: 02:00, skipped and placed at 03:00, and 03:00 itself, yield one
    instant twice: the spring-forward day holds 23 hourly ticks, not 24."""

    start, end = _z("2027-03-27T22:30:00Z"), _z("2027-03-28T21:30:00Z")
    mine = list(view.ticks("0 * * * *", ROME, start, end))
    assert len(mine) == 23
    assert len(set(mine)) == 23


def test_a_time_never_skipped_ticks_as_before():
    """The pair: 03:30 is never skipped, so every day of the year holds it once."""

    year = list(view.ticks("30 3 * * *", ROME, SPRING, SPRING + YEAR))
    assert len(year) == len(set(year)) == 366
    assert cc.runs_in_year("30 3 * * *", ROME, SPRING) == 366


@pytest.mark.parametrize(
    ("cron", "start", "end"),
    [
        pytest.param("0,30 2 * * *", SPRING, SPRING + YEAR, id="rome-0,30-2"),
        pytest.param(
            "0 * * * *",
            _z("2027-03-27T12:10:00Z"),
            _z("2027-03-29T12:10:00Z"),
            id="rome-hourly",
        ),
        pytest.param("30 3 * * *", SPRING, SPRING + YEAR, id="rome-30-3"),
    ],
)
def test_the_ticks_across_skipped_times_are_dagsters_once_each(cron, start, end):
    """The contract: Dagster's iterator fires a shared instant once, and the
    ticks are its ticks, in its order."""

    theirs = _dagster(cron, ROME, start, end)
    assert len(theirs) == len(set(theirs))
    assert list(view.ticks(cron, ROME, start, end)) == theirs
    if end - start == YEAR:
        assert cc.runs_in_year(cron, ROME, start) == len(theirs)


# --- cheaply: whether a job ever fires ----------------------------------------------

#: The year from 2028-03-01 holds no 29 February; the year from 2027-03-01 does.
NO_LEAP_DAY = _z("2028-03-01T00:00:00Z")
LEAP_DAY = _z("2027-03-01T00:00:00Z")

SCHEDULE = """\
version: 1
entries: []
jobs:
  - {name: leap, cron: "0 3 29 2 *", tz: UTC, select: "tag:dex_scheduled"}
  - {name: minutely, cron: "* * * * *", tz: UTC, select: "tag:dex_scheduled"}
"""


def _never_fires(monkeypatch, now: datetime) -> tuple[dict[str, bool], int]:
    """Each job's ``never_fires`` as the load reads it from ``now``, and how
    many ticks the reading drew. A count of a year's ticks reads as many draws
    as the year holds; ``runs_per_day`` or ``runs_in_year`` reached through
    :mod:`~exmergo_dex_core.check_cadence` fails the test outright."""

    dg = pytest.importorskip("dagster")
    pytest.importorskip("dagster_dbt")
    import dagster_dbt.utils

    from exmergo_dex_core.dagster import ejected
    from exmergo_dex_core.orchestration_schedule import load_schedule

    def counted(*_args, **_kwargs):
        raise AssertionError("the load counted the coming year's ticks")

    monkeypatch.setattr(cc, "runs_per_day", counted)
    monkeypatch.setattr(cc, "runs_in_year", counted)
    drawn = [0]
    real = view.ticks

    def ticks(*args, **kwargs):
        for instant in real(*args, **kwargs):
            drawn[0] += 1
            yield instant

    monkeypatch.setattr(view, "ticks", ticks)
    test = "test.t.not_null_x_id"
    key = dg.AssetCheckKey(dg.AssetKey("x"), "not_null_x_id")
    monkeypatch.setattr(dagster_dbt.utils, "select_unique_ids", lambda *a: {test})
    where = ejected.Placement(held_out={test: key}, exclude=(), not_checks=())
    manifest = {"metadata": {"project_name": "t"}, "nodes": {test: {}}}
    built = ejected.build_jobs(
        load_schedule(SCHEDULE), manifest, where, project=None, now=now
    )
    assert all(job.built for job in built)
    return {job.job.name: job.never_fires for job in built}, drawn[0]


def test_the_load_reads_never_fires_without_counting_a_year(monkeypatch):
    """A break: a job that never fires is read by counting the coming year's
    ticks (a year of minutes for ``* * * * *``) on every load. Here a 29
    February the year from now does not hold is still said to never fire, and
    the minutely job is read at its first tick."""

    never, drawn = _never_fires(monkeypatch, NO_LEAP_DAY)
    assert never == {"leap": True, "minutely": False}
    assert drawn == 1


def test_a_job_whose_year_holds_its_day_is_said_to_fire(monkeypatch):
    """The pair: from a year that holds a 29 February, both jobs fire, each
    read at its first tick."""

    never, drawn = _never_fires(monkeypatch, LEAP_DAY)
    assert never == {"leap": False, "minutely": False}
    assert drawn == 2


@pytest.mark.parametrize(
    ("cron", "tz", "now", "fires"),
    [
        pytest.param("0 3 29 2 *", "UTC", NO_LEAP_DAY, False, id="leap-day-missing"),
        pytest.param("0 3 29 2 *", "UTC", LEAP_DAY, True, id="leap-day-held"),
        pytest.param("0 3 31 2 *", "UTC", LEAP_DAY, False, id="no-such-day"),
        pytest.param("* * * * *", "UTC", NO_LEAP_DAY, True, id="minutely"),
        pytest.param("30 2 * * *", ROME, SPRING, True, id="skipped-time"),
    ],
)
def test_fires_answers_as_runs_per_day(cron, tz, now, fires):
    """``fires`` and the count it stands in for agree."""

    assert cc.fires(cron, tz, now) is fires
    assert (cc.runs_per_day(cron, tz, now) > 0) is fires
