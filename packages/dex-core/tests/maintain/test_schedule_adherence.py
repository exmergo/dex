"""Dagster's runs held to the schedule dex_schedule.yml declares (#1733)."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest

from exmergo_dex_core.cron import TooManyTicksError, ticks
from exmergo_dex_core.maintain.dagster_runs import DagsterRun
from exmergo_dex_core.maintain.observations import RunRef
from exmergo_dex_core.maintain.schedule_adherence import (
    NO_RUNS,
    model_adherence,
    shared_cron,
)
from exmergo_dex_core.maintain.timeline import Heartbeat, build_timeline
from exmergo_dex_core.orchestration_schedule import load_schedule

DAILY = """\
version: 1
entries:
  - model: stg_orders
    trigger: on_cron
    cron: "0 5 * * *"
    tz: UTC
"""


def _at(day: int, hour: int = 5, minute: int = 1) -> datetime:
    return datetime(2026, 6, day, hour, minute, tzinfo=UTC)


def _run(run_id: str, at: datetime, keys: tuple[str, ...] | None = ("stg_orders",)):
    return DagsterRun(
        run_id=run_id,
        status="SUCCESS",
        started_at=at,
        ended_at=at + timedelta(minutes=5),
        asset_keys=keys,
        checks=(),
    )


def _refs(times: list[datetime]) -> tuple[RunRef, ...]:
    return tuple(
        RunRef(run=f"r{i}", sequence=i, at=at) for i, at in enumerate(times, start=1)
    )


# --- cron ticks --------------------------------------------------------------------


def test_ticks_read_the_clocks_changing_as_dagster_does():
    skipped = ticks(
        "30 2 * * *",
        "Europe/Rome",
        datetime(2026, 3, 28, tzinfo=UTC),
        datetime(2026, 3, 31, tzinfo=UTC),
    )
    # 02:30 does not exist in Rome on 29 March 2026: it fires at the first
    # instant after the gap, 03:00 CEST.
    assert skipped == [
        datetime(2026, 3, 28, 1, 30, tzinfo=UTC),
        datetime(2026, 3, 29, 1, 0, tzinfo=UTC),
        datetime(2026, 3, 30, 0, 30, tzinfo=UTC),
    ]
    repeated = ticks(
        "30 2 * * *",
        "Europe/Rome",
        datetime(2026, 10, 25, tzinfo=UTC),
        datetime(2026, 10, 26, tzinfo=UTC),
    )
    # 02:30 happens twice on 25 October 2026: it fires once, at the second.
    assert repeated == [datetime(2026, 10, 25, 1, 30, tzinfo=UTC)]
    hourly = ticks(
        "30 * * * *",
        "Europe/Rome",
        datetime(2026, 10, 24, 23, 59, tzinfo=UTC),
        datetime(2026, 10, 25, 1, 59, tzinfo=UTC),
    )
    # An hourly cron fires on both passes of the repeated hour.
    assert hourly == [
        datetime(2026, 10, 25, 0, 30, tzinfo=UTC),
        datetime(2026, 10, 25, 1, 30, tzinfo=UTC),
    ]


def test_a_stepped_day_field_keeps_its_steps():
    fired = ticks(
        "0 5 */2 * *",
        "UTC",
        datetime(2026, 1, 1, tzinfo=UTC),
        datetime(2026, 1, 10, tzinfo=UTC),
    )
    assert [t.day for t in fired] == [1, 3, 5, 7, 9]


def test_a_long_gap_is_counted_exactly_never_at_the_tick_limit():
    from exmergo_dex_core.cron import count_ticks

    counted = count_ticks(
        "* * * * *",
        "UTC",
        datetime(2026, 1, 1, tzinfo=UTC),
        datetime(2026, 4, 1, tzinfo=UTC),
    )
    assert counted == 129600


def test_ticks_match_either_day_where_both_are_restricted():
    fired = ticks(
        "0 9 1 * MON",
        "UTC",
        datetime(2026, 1, 1, tzinfo=UTC),
        datetime(2026, 2, 1, tzinfo=UTC),
    )
    assert [t.day for t in fired] == [1, 5, 12, 19, 26]  # the 1st, and Mondays

    with pytest.raises(TooManyTicksError):
        ticks(
            "* * * * *",
            "UTC",
            datetime(2025, 1, 1, tzinfo=UTC),
            datetime(2026, 1, 1, tzinfo=UTC),
        )


# --- the timeline's declared schedule ----------------------------------------------


def test_a_daily_schedule_with_one_day_missing_reports_one_declared_missed_run():
    days = [_at(1), _at(2), _at(4), _at(5)]
    declared = build_timeline(
        "dagster",
        Heartbeat(basis="orchestrator", runs=_refs(days)),
        declared_cron=("0 5 * * *", "UTC"),
    )
    assert declared.heartbeat == "orchestrator"
    assert declared.schedule.basis == "declared"
    assert declared.schedule.cron == "0 5 * * *"
    assert declared.schedule.missed_after_seconds is None
    missed = [e for e in declared.entries if e.kind == "missed"]
    assert [(e.reason, e.missed_runs, e.before_run) for e in missed] == [
        ("missed_run", 1, "r3")
    ]

    derived = build_timeline(
        "dagster", Heartbeat(basis="orchestrator", runs=_refs(days))
    )
    assert derived.schedule.basis == "derived"
    assert [e.missed_runs for e in derived.entries if e.kind == "missed"] == [1]


def test_runs_started_by_hand_between_ticks_are_not_read_as_a_schedule():
    days = [_at(1), _at(2), _at(4), _at(5)]
    by_hand = [_at(1, 14, m) for m in range(0, 50, 10)] + [_at(4, 9), _at(4, 9, 30)]
    times = sorted(days + by_hand)
    declared = build_timeline(
        "dagster",
        Heartbeat(basis="orchestrator", runs=_refs(times)),
        declared_cron=("0 5 * * *", "UTC"),
    )
    assert [e.missed_runs for e in declared.entries if e.kind == "missed"] == [1]

    # With no schedule declared, the burst shrinks the derived gap: the
    # declared one is what keeps the count to the day that was missed.
    derived = build_timeline(
        "dagster", Heartbeat(basis="orchestrator", runs=_refs(times))
    )
    assert derived.schedule.basis == "derived"
    assert derived.schedule.gap_seconds is not None
    assert derived.schedule.gap_seconds < 86400


def test_a_schedule_is_declared_as_a_cron_or_a_gap_not_both():
    with pytest.raises(ValueError, match="not both"):
        build_timeline(
            "dagster",
            Heartbeat(basis="orchestrator"),
            expected_gap_seconds=60,
            declared_cron=("0 5 * * *", "UTC"),
        )


# --- each model held to its own cron -----------------------------------------------


def test_each_model_s_missed_runs_are_a_count_and_on_time_a_ratio():
    schedule = load_schedule(DAILY)
    runs = [
        _run("a", _at(1)),
        _run("b", _at(2, 5, 40)),  # late: after the grace
        _run("c", _at(4)),
        _run("d", _at(4, 13)),  # by hand
        _run("e", _at(5, 4, 0), keys=("stg_customers",)),  # another model
        _run("f", _at(5)),
    ]
    (row,) = model_adherence(runs, schedule, now=_at(5, 12))
    assert row.to_json() == {
        "model": "stg_orders",
        "basis": "declared",
        "cron": "0 5 * * *",
        "tz": "UTC",
        "asset_key": "stg_orders",
        "runs": 5,
        "ticks": 5,
        "missed_runs": 1,
        "on_time": {"numerator": 3, "denominator": 5},
    }


def test_the_graph_names_the_asset_and_a_run_naming_no_selection_is_unknown():
    schedule = load_schedule(DAILY)
    (entry,) = schedule.models()
    graph = {"assets": [{"key": "shop/stg_orders", "entry": entry.text}]}
    runs = [
        _run("b", _at(2), keys=("shop/stg_orders",)),
        _run("c", _at(3), keys=("stg_orders",)),  # not the graph's asset
    ]
    (row,) = model_adherence(runs, schedule, graph=graph, now=_at(3, 12))
    assert row.asset_key == "shop/stg_orders"
    assert (row.runs.value, row.missed_runs.value) == (1, 1)

    # A run naming no selection ran every asset of a job the history does not
    # name: credited to no model, it leaves the counts unknown.
    unselected = [*runs, _run("a", _at(3, 5, 2), keys=None)]
    (row,) = model_adherence(unselected, schedule, graph=graph, now=_at(3, 12))
    assert row.runs.value == 1
    assert row.missed_runs.reason_code == "job_membership_unknown"
    assert row.on_time.reason_code == "job_membership_unknown"


def test_the_first_tick_counts_once_its_grace_has_passed():
    schedule = load_schedule(DAILY)
    first = datetime(2026, 6, 1, 5, 10, tzinfo=UTC)
    (row,) = model_adherence(
        [_run("a", first)], schedule, now=datetime(2026, 6, 1, 5, 20, tzinfo=UTC)
    )
    assert (row.ticks.value, row.missed_runs.value) == (1, 0)
    assert row.on_time.to_json() == {"numerator": 1, "denominator": 1}


def test_the_last_tick_counted_is_bounded_by_the_next_one():
    schedule = load_schedule(DAILY.replace('"0 5 * * *"', '"*/5 * * * *"'))
    noon = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)
    now = noon + timedelta(minutes=22)
    late = [_run("a", noon), _run("b", noon + timedelta(minutes=10))]
    (row,) = model_adherence(late, schedule, now=now)
    assert (row.ticks.value, row.missed_runs.value) == (2, 1)
    assert row.on_time.to_json() == {"numerator": 1, "denominator": 2}

    filled = [_run("a", noon), _run("b", noon + timedelta(minutes=6))]
    (row,) = model_adherence(filled, schedule, now=now)
    assert row.missed_runs.value == 0


def test_a_tick_more_than_a_year_back_is_found():
    schedule = load_schedule(DAILY.replace('"0 5 * * *"', '"0 5 29 2 *"'))
    (row,) = model_adherence(
        [_run("a", datetime(2026, 6, 1, 5, tzinfo=UTC))],
        schedule,
        now=datetime(2026, 6, 2, tzinfo=UTC),
    )
    assert (row.ticks.value, row.missed_runs.value) == (1, 0)  # 29 Feb 2024
    assert row.on_time.to_json() == {"numerator": 0, "denominator": 1}


def test_an_unread_history_is_unchecked_never_zero_missed_runs():
    schedule = load_schedule(DAILY)
    (row,) = model_adherence(None, schedule, reason_code="unreachable")
    assert row.to_json()["missed_runs"] == {
        "status": "unchecked",
        "reason_code": "unreachable",
    }
    assert row.to_json()["on_time"] == {
        "status": "unchecked",
        "reason_code": "unreachable",
    }

    (none,) = model_adherence([], schedule, now=_at(3))
    assert none.runs.value == 0
    assert none.missed_runs.reason_code == NO_RUNS


def test_only_one_cron_shared_by_every_on_cron_model_declares_the_heartbeat():
    assert shared_cron(load_schedule(DAILY)) == ("0 5 * * *", "UTC")
    two = load_schedule(
        DAILY
        + """\
  - model: stg_customers
    trigger: on_cron
    cron: "0 6 * * *"
    tz: UTC
"""
    )
    assert shared_cron(two) is None
    assert shared_cron(None) is None


def test_a_skipped_time_moved_onto_the_next_day_s_tick_fires_once():
    # Nuuk skips 23:00 on 28 March 2026; moved past the gap it lands on the
    # instant of 29 March's midnight.
    fired = ticks(
        "0 0,23 * * *",
        "America/Nuuk",
        datetime(2026, 3, 28, 12, tzinfo=UTC),
        datetime(2026, 3, 29, 12, tzinfo=UTC),
    )
    assert fired == [datetime(2026, 3, 29, 1, 0, tzinfo=UTC)]


def test_several_assets_with_the_model_s_name_are_unchecked_never_no_runs():
    schedule = load_schedule(DAILY)
    runs = [
        _run("a", _at(1), keys=("a/stg_orders",)),
        _run("b", _at(2), keys=("b/stg_orders",)),
    ]
    (row,) = model_adherence(runs, schedule, now=_at(3, 12))
    assert row.runs.reason_code == "asset_ambiguous"
    assert row.missed_runs.reason_code == "asset_ambiguous"
