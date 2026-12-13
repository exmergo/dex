"""Hostile inputs to the schedule derivation (#1723), by channel.

Each case is a pair where it can be: one built to break the derivation's rule,
which must be refused, warned about or kept from the file, and one built to
hold it. Time zones and calendars, deadlines and leads, lags, the graph, the
catalog, and the file on disk. The clock is pinned throughout.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
from datetime import UTC, datetime
from pathlib import Path

import pytest

from exmergo_dex_core import orchestration_derivation as od
from exmergo_dex_core.orchestration_schedule import load_schedule
from exmergo_dex_core.transform.plans import PlanError

from .schedule_helpers import (
    NOW,
    ROME,
    SCHEDULE,
    apply,
    deadline,
    entry,
    graph,
    lag,
    pin_clock,
    plan,
    repo,
    row,
    schedule_text,
    schema,
    settings,
    sql,
    yml,
)


def _derive(models, edges=(), sources=None, catalog=None, **overrides):
    derivation = od.derive(
        graph(models, edges, sources, {s: f"p.d.{s}" for s in sources or {}}),
        settings(**overrides),
        catalog,
    )
    load_schedule(derivation.text())
    return derivation


def _delta(derivation, name: str = "m") -> str:
    return dict(entry(derivation, name).freshness or ())["lower_bound_delta"]


# --- 1. time zones: each zone's own largest shift ----------------------------------


@pytest.mark.parametrize(
    ("tz", "shift"),
    [
        (ROME, 3600),
        ("UTC", 0),
        ("Australia/Lord_Howe", 1800),
        ("Asia/Kolkata", 0),
        ("Australia/Sydney", 3600),
        ("America/Sao_Paulo", 0),
    ],
)
def test_each_zone_shifts_by_its_own_largest_change_never_a_fixed_hour(tz, shift):
    shifts = od.zone_shifts(tz, NOW, NOW.replace(year=2028))
    assert max((abs(c) for _, c in shifts), default=0) == shift


@pytest.mark.parametrize(
    ("tz", "at", "delta"),
    [
        (ROME, "03:30", "3h"),
        ("UTC", "03:30", "2h"),
        # Lord Howe moves half an hour at 02:00 local, both ways.
        ("Australia/Lord_Howe", "03:00", "150m"),
        ("Asia/Kolkata", "03:30", "2h"),
        # Sydney's changes fall in April and October, at 03:00 and 02:00.
        ("Australia/Sydney", "03:30", "3h"),
        # Sao Paulo has kept no DST since 2019.
        ("America/Sao_Paulo", "01:00", "2h"),
    ],
)
def test_a_window_holding_a_change_takes_the_zones_shift(tz, at, delta):
    derivation = _derive({"m": [deadline(at, tz=tz, days=None)]})
    assert _delta(derivation) == delta
    noted = any("clocks change" in n for n in row(derivation, "m")["notes"])
    assert noted is (delta != "2h")


def test_europes_changes_fall_on_sundays_so_a_weekday_0330_deadline_takes_none():
    every_day = _derive({"m": [deadline("03:30", days=None)]})
    weekdays = _derive({"m": [deadline("03:30")]})
    assert _delta(every_day) == "3h"
    assert _delta(weekdays) == "2h"


# --- 2. zone names, read exactly as zoneinfo reads them ----------------------------


def _declared_zone(tmp_path, monkeypatch, tz: str):
    pin_clock(monkeypatch)
    root = repo(tmp_path, {"m": "select 1 as id\n"})
    freshness = {"deadline": "07:00", "timezone": tz, "basis": "capture"}
    return plan(root, yml(schema({"m": {"loaded_at": freshness}})))


def _zoneinfo_verdict(tz: str) -> str:
    """How this platform's ``zoneinfo`` reads ``tz``: ``listed`` (it loads and
    the IANA list holds it as spelled), ``unlisted`` (it loads, as a
    case-insensitive disk lets ``europe/rome`` load, and the list does not hold
    it), or ``refused``."""

    from zoneinfo import ZoneInfo, available_timezones

    try:
        ZoneInfo(tz)
    except Exception:
        return "refused"
    return "listed" if tz in available_timezones() else "unlisted"


@pytest.mark.parametrize("tz", ["Mars/Olympus_Mons", "europe/rome", "US/Eastern", ROME])
def test_a_zone_name_is_read_exactly_as_zoneinfo_reads_it_never_guessed(
    tmp_path, monkeypatch, tz
):
    verdict = _zoneinfo_verdict(tz)
    if verdict == "unlisted":
        # Found here, refused on another platform: the plan is refused rather
        # than derived on one platform and refused to load on the other.
        with pytest.raises(PlanError, match="as the IANA database lists it"):
            _declared_zone(tmp_path, monkeypatch, tz)
        return
    report = _declared_zone(tmp_path, monkeypatch, tz).data()["orchestration"]
    (only,) = report["entries"]
    if verdict == "listed":
        # Read as written: an alias stays the alias, never its target.
        assert only["tz"] == tz
        assert only["evidence"]["field"] == "freshness.deadline"
    else:
        # Not read as a deadline: the model is on the default schedule, and
        # the note names the declaration that could not be read.
        assert only["evidence"] == {"kind": "default"}
        assert any("does not read as a declaration" in n for n in report["notes"])


def test_the_names_a_zone_is_held_to_are_read_here_as_expected():
    assert _zoneinfo_verdict("Mars/Olympus_Mons") == "refused"
    assert _zoneinfo_verdict(ROME) == "listed"
    assert _zoneinfo_verdict("europe/rome") != "listed"


def test_a_zone_one_platform_finds_and_another_refuses_is_refused_naming_the_model():
    assert od.zone_problem("europe/rome") is not None
    assert od.zone_problem(ROME) is None
    derivation = od.derive(graph({"m": [deadline(tz="europe/rome")]}), settings())
    assert "model m" in derivation.refused["m"]
    assert "as the IANA database lists it" in derivation.refused["m"]


def test_a_default_zone_spelled_off_the_list_refuses_the_plan(tmp_path, monkeypatch):
    pin_clock(monkeypatch)
    root = repo(tmp_path, {"m": "select 1 as id\n"})
    config = root / ".dex" / "config.yml"
    import yaml

    document = yaml.safe_load(config.read_text(encoding="utf-8"))
    document["orchestration"]["default_schedule"] = {"cron": "0 5 * * *", "tz": "UTC"}
    config.write_text(yaml.safe_dump(document), encoding="utf-8")
    assert SCHEDULE in plan(root, sql("m", "select 2 as id\n")).paths
    # Not reachable through a config this platform's zoneinfo refuses; the
    # derivation's own check is held directly.
    with pytest.raises(PlanError, match=r"orchestration\.default_schedule\.tz"):
        from exmergo_dex_core.transform import orchestration_schedule_plan as osp

        class _Orchestration:
            deadline_lead_seconds = 7200

            class default_schedule:  # noqa: N801 - the config's own shape
                cron = "0 5 * * *"
                tz = "utc"

        class _Config:
            orchestration = _Orchestration
            connector = "duckdb"

        class _Engine:
            config = _Config
            connector = None

        osp._settings(_Engine)


# --- 3. a local time that does not exist, or happens twice -------------------------


def test_a_0230_rome_deadline_names_the_skipped_and_the_repeated_day():
    derivation = _derive({"m": [deadline("02:30", days=None)]})
    assert _delta(derivation) == "3h"
    notes = " ".join(row(derivation, "m")["notes"])
    assert "02:30 does not exist in Europe/Rome on 2027-03-28" in notes
    assert "first time after the gap" in notes
    assert "02:30 happens twice in Europe/Rome on 2027-10-31" in notes
    assert "once, at the second" in notes


def test_a_trigger_at_a_skipped_time_is_named_too():
    # 04:30 less 2h triggers at 02:30, which Rome skips on 2027-03-28.
    notes = " ".join(row(_derive({"m": [deadline("04:30", days=None)]}), "m")["notes"])
    assert "trigger time 02:30 does not exist" in notes


def test_a_0700_rome_deadline_names_no_such_day():
    assert row(_derive({"m": [deadline("07:00", days=None)]}), "m")["notes"] == []


# --- 4. the coming year, from a pinned clock ---------------------------------------


@pytest.mark.parametrize(
    ("now", "first"),
    [
        (datetime(2026, 12, 31, 23, 0, tzinfo=UTC), "2027-03-28"),
        (datetime(2027, 1, 1, 0, 0, tzinfo=UTC), "2027-03-28"),
        (datetime(2027, 11, 1, 0, 0, tzinfo=UTC), "2028-03-26"),
    ],
)
def test_the_coming_year_holds_the_transitions_it_should(now, first):
    derivation = _derive({"m": [deadline("03:30", days=None)]}, now=now)
    (note,) = [n for n in row(derivation, "m")["notes"] if "clocks change" in n]
    assert first in note


def test_no_wall_clock_is_read_by_the_derivation(monkeypatch):
    import datetime as real

    class _Frozen(real.datetime):
        @classmethod
        def now(cls, tz=None):  # pragma: no cover - fails the test if called
            raise AssertionError("the derivation read the wall clock")

    monkeypatch.setattr(od, "datetime", _Frozen)
    _derive({"m": [deadline("03:30", days=None)]})


# --- 5. a lead crossing midnight, and the days a declaration admits ---------------


@pytest.mark.parametrize(
    ("days", "trigger", "policy"),
    [
        (("mon", "tue", "wed", "thu", "fri"), "0-4", "1-5"),
        (("mon",), "0", "1"),
        (("sat", "sun"), "5-6", "0,6"),
        (None, "*", "*"),
        (("mon", "wed", "fri"), "0,2,4", "1,3,5"),
    ],
)
def test_a_lead_crossing_midnight_shifts_each_day_back_wrapping_monday(
    days, trigger, policy
):
    derived = entry(_derive({"m": [deadline("01:00", days=days)]}), "m")
    assert derived.cron == f"0 23 * * {trigger}"
    assert dict(derived.freshness or ())["deadline_cron"] == f"0 1 * * {policy}"


def _days_plan(tmp_path, monkeypatch, days):
    pin_clock(monkeypatch)
    root = repo(tmp_path, {"m": "select 1 as id\n"})
    freshness = {
        "deadline": "01:00",
        "timezone": ROME,
        "days": days,
        "basis": "capture",
    }
    return plan(root, yml(schema({"m": {"loaded_at": freshness}})))


def test_full_names_and_duplicates_read_as_the_declaration_stores_them(
    tmp_path, monkeypatch
):
    result = _days_plan(tmp_path, monkeypatch, ["Monday", "mon", "Friday"])
    (only,) = result.data()["orchestration"]["entries"]
    assert only["cron"] == "0 23 * * 0,4"


@pytest.mark.parametrize("days", [[], "mon-fri"])
def test_an_empty_set_or_a_range_is_no_declaration(tmp_path, monkeypatch, days):
    result = _days_plan(tmp_path, monkeypatch, days)
    report = result.data()["orchestration"]
    (only,) = report["entries"]
    assert only["evidence"] == {"kind": "default"}
    assert any("does not read as a declaration" in n for n in report["notes"])


# --- 6. leads ---------------------------------------------------------------------


def test_a_lead_with_minutes_triggers_on_its_minute():
    derived = entry(_derive({"m": [deadline("07:00")]}, lead_seconds=105 * 60), "m")
    assert derived.cron == "15 5 * * 1-5"
    assert dict(derived.freshness or ())["lower_bound_delta"] == "105m"


def test_a_lead_with_seconds_is_taken_to_the_whole_minute_with_a_note():
    derivation = _derive({"m": [deadline("07:00")]}, lead_seconds=90)
    derived = entry(derivation, "m")
    assert derived.cron == "58 6 * * 1-5"
    assert dict(derived.freshness or ())["lower_bound_delta"] == "2m"
    assert any("whole minute" in n for n in row(derivation, "m")["notes"])


def test_a_lead_of_zero_is_refused_by_the_config_and_under_a_minute_here():
    from exmergo_dex_core.config import OrchestrationConfig

    with pytest.raises(ValueError, match="longer than zero"):
        OrchestrationConfig(deadline_lead="0m")
    derivation = od.derive(graph({"m": [deadline()]}), settings(lead_seconds=0))
    assert "under a minute" in derivation.refused["m"]


def test_a_lead_equal_to_the_deadlines_interval_derives_where_no_clock_changes():
    weekly = od.derive(
        graph({"m": [deadline("07:00", tz="UTC", days=("mon",))]}),
        settings(lead_seconds=86400),
    )
    assert weekly.refused == {}
    assert entry(weekly, "m").cron == "0 7 * * 0"
    daily = od.derive(
        graph({"m": [deadline("07:00", tz="UTC", days=None)]}),
        settings(lead_seconds=86400),
    )
    # Dagster takes a lower bound equal to the interval.
    assert dict(entry(daily, "m").freshness or ())["lower_bound_delta"] == "1d"
    in_rome = od.derive(
        graph({"m": [deadline("07:00", days=None)]}),
        settings(lead_seconds=86400),
    )
    assert "m" in in_rome.refused


# --- 7. several freshness declarations on one model --------------------------------


def test_the_ranking_is_capture_deadline_business_deadline_capture_lag_business_lag():
    declared = [
        lag(3600, column="a", basis="business"),
        lag(3600, column="b", basis="capture"),
        deadline("06:00", column="c", basis="business"),
        deadline("09:00", column="d", basis="capture"),
    ]
    derivation = _derive({"m": declared})
    assert row(derivation, "m")["carried"] == {
        "column": "d",
        "field": "freshness.deadline",
        "basis": "capture",
    }
    assert entry(derivation, "m").not_carried == (
        "columns.c.freshness.deadline",
        "columns.b.freshness.max_lag",
        "columns.a.freshness.max_lag",
    )


def test_ties_go_to_the_earlier_deadline_else_the_column_name():
    earlier = _derive(
        {"m": [deadline("08:00", column="a"), deadline("07:00", column="z")]}
    )
    assert row(earlier, "m")["carried"]["column"] == "z"
    named = _derive(
        {"m": [deadline("07:00", column="z"), deadline("07:00", column="a")]}
    )
    assert row(named, "m")["carried"]["column"] == "a"
    lags = _derive({"m": [lag(7200, column="z"), lag(3600, column="a")]})
    assert row(lags, "m")["carried"]["column"] == "a"


def test_a_dropped_deadline_on_more_days_warns_and_one_on_fewer_does_not():
    more = _derive(
        {"m": [deadline(column="a"), deadline(column="b", basis="business", days=None)]}
    )
    assert any("would need a trigger" in w for w in row(more, "m")["warnings"])
    fewer = _derive(
        {"m": [deadline(column="a", days=None), deadline(column="b", basis="business")]}
    )
    assert not any("would need a trigger" in w for w in row(fewer, "m")["warnings"])


def test_a_dropped_business_lag_never_needs_a_faster_trigger():
    derivation = _derive({"m": [deadline(), lag(60, column="b", basis="business")]})
    assert row(derivation, "m")["warnings"] == []


# --- 8. capture lags ---------------------------------------------------------------


@pytest.mark.parametrize(
    ("lag_seconds", "cron", "margin", "warns"),
    [
        (6 * 3600, "0 */4 * * *", "2h", False),
        # A day leaves 25h only 1h, under the 2h margin: 12h is taken.
        (25 * 3600, "0 */12 * * *", "13h", False),
        # 7h does not divide a day; 6h would leave 1h: 4h leaves 3h.
        (7 * 3600, "0 */4 * * *", "3h", False),
        # No cadence leaves 30m a 2h margin: the longest under it, and a warning.
        (30 * 60, "*/20 * * * *", "10m", True),
    ],
)
def test_a_capture_lag_derives_a_cadence_the_margin_rule_admits_or_warns(
    lag_seconds, cron, margin, warns
):
    derivation = _derive({"m": [lag(lag_seconds)]})
    derived = entry(derivation, "m")
    assert derived.cron == cron
    assert dict(derived.freshness or ())["margin"] == margin
    assert bool(derivation.warnings) is warns


def test_in_a_zone_with_dst_an_hourly_cadence_leaves_room_for_the_shift():
    derivation = _derive({"m": [lag(25 * 3600)]}, default_tz=ROME)
    derived = entry(derivation, "m")
    assert derived.cron == "0 */12 * * *"
    assert dict(derived.freshness or ())["margin"] == "12h"
    assert any("stretches by 1h" in n for n in row(derivation, "m")["notes"])
    minutes = entry(
        _derive({"m": [lag(30 * 60)]}, default_tz=ROME, lag_margin_seconds=600), "m"
    )
    assert minutes.cron == "*/20 * * * *"


def test_a_lag_no_cadence_fits_under_warns_and_one_under_a_minute_is_refused():
    derivation = _derive({"m": [lag(60)]})
    assert entry(derivation, "m").cron == "* * * * *"
    assert "margin" not in dict(entry(derivation, "m").freshness or ())
    assert any("no cadence" in w for w in derivation.warnings)
    refused = od.derive(graph({"m": [lag(30)]}), settings())
    assert "under a minute" in refused.refused["m"]


# --- 9. business lags --------------------------------------------------------------


def test_a_business_lag_with_a_triggered_consumer_runs_downstream():
    derivation = _derive(
        {"stg": [lag(3600, basis="business")], "mart": [deadline()]}, [("stg", "mart")]
    )
    derived = entry(derivation, "stg")
    assert derived.trigger == "downstream"
    assert dict(derived.freshness or ()) == {
        "kind": "materialized_within",
        "fail_window": "2h",
        "warn_window": "1h",
    }
    assert row(derivation, "stg")["warnings"] == []


def test_a_business_lag_with_no_triggered_consumer_falls_back_to_the_default():
    derivation = _derive(
        {"stg": [lag(3600, basis="business")]},
        default_cron="15 4 * * *",
        default_tz="America/Chicago",
    )
    derived = entry(derivation, "stg")
    assert (derived.trigger, derived.cron, derived.tz) == (
        "on_cron",
        "15 4 * * *",
        "America/Chicago",
    )
    assert dict(derived.evidence) == {"kind": "default"}
    assert dict(derived.freshness or ())["warn_window"] == "1h"
    assert row(derivation, "stg")["warnings"] == []
    assert any("default schedule" in n for n in row(derivation, "stg")["notes"])


def test_a_business_lag_on_the_default_schedule_is_a_trigger_for_its_parent():
    derivation = _derive(
        {"stg": [], "lagged": [lag(3600, basis="business")]}, [("stg", "lagged")]
    )
    assert entry(derivation, "lagged").trigger == "on_cron"
    assert entry(derivation, "stg").trigger == "downstream"


# --- 10. the graph -----------------------------------------------------------------


def test_a_chain_of_three_undeclared_models_under_a_declared_leaf_all_run_downstream():
    derivation = _derive(
        {"a": [], "b": [], "c": [], "leaf": [deadline()]},
        [("a", "b"), ("b", "c"), ("c", "leaf")],
    )
    assert [entry(derivation, n).trigger for n in ("a", "b", "c")] == ["downstream"] * 3
    assert entry(derivation, "leaf").trigger == "on_cron"


def test_a_diamond_whose_children_declare_different_triggers_runs_downstream():
    derivation = _derive(
        {"top": [], "left": [deadline()], "right": [lag(6 * 3600)]},
        [("top", "left"), ("top", "right")],
    )
    assert entry(derivation, "top").trigger == "downstream"
    assert row(derivation, "top")["consumers"] == ["left", "right"]


VERSIONED_YML = """\
version: 2
models:
  - name: orders
    latest_version: 2
    versions:
      - v: 1
      - v: 2
"""


def _graph_repo(tmp_path, monkeypatch, models, extra=None):
    pin_clock(monkeypatch)
    root = repo(tmp_path, models)
    for path, text in (extra or {}).items():
        target = root / "analytics" / path
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(text, encoding="utf-8")
    return root


def _entries(result) -> dict[str, dict]:
    return {
        r.get("model") or r.get("source"): r
        for r in result.data()["orchestration"]["entries"]
    }


def test_each_version_of_a_versioned_model_gets_an_entry_by_its_label(
    tmp_path, monkeypatch
):
    root = _graph_repo(
        tmp_path,
        monkeypatch,
        {
            "orders_v1": "select 1 as id\n",
            "orders_v2": "select 2 as id\n",
            "report": "select * from {{ ref('orders') }}\n",
        },
        {"models/versions.yml": VERSIONED_YML},
    )
    entries = _entries(
        plan(root, sql("report", "select *, 1 as one from {{ ref('orders') }}\n"))
    )
    assert entries["orders.v2"]["trigger"] == "downstream"
    assert entries["orders.v1"]["trigger"] == "on_cron"
    assert "orders" not in entries


def test_a_disabled_and_an_ephemeral_model_get_no_entry_and_the_edge_runs_through(
    tmp_path, monkeypatch
):
    root = _graph_repo(
        tmp_path,
        monkeypatch,
        {
            "stg": "select 1 as id\n",
            "eph": (
                "{{ config(materialized='ephemeral') }}\n"
                "select * from {{ ref('stg') }}\n"
            ),
            "off": "{{ config(enabled=false) }}\nselect 1 as id\n",
            "mart": "select * from {{ ref('eph') }}\n",
        },
    )
    entries = _entries(
        plan(root, sql("mart", "select *, 1 as one from {{ ref('eph') }}\n"))
    )
    assert "eph" not in entries
    assert "off" not in entries
    # stg reaches mart through the ephemeral model: it runs downstream of it.
    assert entries["stg"]["trigger"] == "downstream"
    assert entries["mart"]["trigger"] == "on_cron"


def test_a_model_disabled_in_its_yaml_gets_no_entry(tmp_path, monkeypatch):
    root = _graph_repo(
        tmp_path,
        monkeypatch,
        {"retired": "select 1 as id\n", "kept": "select 1 as id\n"},
        {
            "models/retired.yml": (
                "version: 2\nmodels:\n  - name: retired\n    config:\n"
                "      enabled: false\n"
            )
        },
    )
    entries = _entries(plan(root, sql("kept", "select 2 as id\n")))
    assert "retired" not in entries
    assert "kept" in entries


def test_a_package_model_of_the_projects_name_gives_one_entry(tmp_path, monkeypatch):
    root = _graph_repo(
        tmp_path,
        monkeypatch,
        {"orders": "select 1 as id\n", "mart": "select * from {{ ref('orders') }}\n"},
        {
            "dbt_packages/pkg/dbt_project.yml": 'name: pkg\nversion: "1"\n',
            "dbt_packages/pkg/models/orders.sql": "select 9 as id\n",
        },
    )
    result = plan(root, sql("mart", "select *, 1 as one from {{ ref('orders') }}\n"))
    names = [r.get("model") for r in result.data()["orchestration"]["entries"]]
    assert names.count("orders") == 1
    assert _entries(result)["orders"]["trigger"] == "downstream"


# --- 12. sources --------------------------------------------------------------------


def test_sources_with_and_without_loaded_at_field_and_one_nothing_reads():
    derivation = _derive(
        {"stg_o": [], "stg_i": []},
        [("shop.orders", "stg_o"), ("shop.items", "stg_i")],
        {"shop.orders": "loaded_at", "shop.items": None, "shop.unread": "loaded_at"},
        default_cron="15 4 * * *",
        default_tz="America/Chicago",
    )
    observed = entry(derivation, "shop.orders")
    assert observed.trigger == "observation"
    assert dict(observed.evidence) == {
        "kind": "declaration",
        "field": "loaded_at_field",
    }
    assert [e.name for e in derivation.entries if e.kind == "source"] == ["shop.orders"]
    (items,) = [n for n in derivation.notes if "shop.items" in n]
    # Its earliest consumer is on the default schedule: the note names that cron.
    assert '"15 4 * * *" (America/Chicago)' in items
    (unread,) = [n for n in derivation.notes if "shop.unread" in n]
    assert "no model reads it" in unread


def test_an_unobserved_source_under_a_downstream_reader_names_the_cron_below():
    derivation = _derive(
        {"stg": [], "mart": [deadline("07:00")]},
        [("shop.items", "stg"), ("stg", "mart")],
        {"shop.items": None},
    )
    (note,) = [n for n in derivation.notes if "shop.items" in n]
    assert '"0 5 * * 1-5" (Europe/Rome)' in note


# --- 13. the catalog ----------------------------------------------------------------


@pytest.mark.parametrize(
    ("reading", "rung", "reason"),
    [
        (
            od.PartitionReading("read", "column", "loaded_at"),
            "pruned",
            "partitioned_on_column",
        ),
        (od.PartitionReading("read"), "scan", "not_partitioned"),
        (
            od.PartitionReading("read", "column", "event_date"),
            "scan",
            "partitioned_on_other_column",
        ),
        (
            od.PartitionReading("read", None, None, ("loaded_at", "id")),
            "pruned",
            "clustered_on_column",
        ),
        (
            od.PartitionReading("read", None, None, ("id", "loaded_at")),
            "scan",
            "clustered_on_other_columns",
        ),
        (
            od.PartitionReading("read", "ingestion_time"),
            "scan",
            "partitioned_on_ingestion_time",
        ),
        (od.PartitionReading("missing"), "scan", "catalog_missing"),
        (od.PartitionReading("unreadable"), "scan", "catalog_unreadable"),
    ],
)
def test_the_rung_is_never_guessed_cheaper_than_the_catalog_shows(
    reading, rung, reason
):
    derivation = _derive(
        {"stg": [deadline()]},
        [("shop.orders", "stg")],
        {"shop.orders": "loaded_at"},
        catalog=lambda _source: reading,
        partition_metadata=True,
    )
    assert dict(entry(derivation, "shop.orders").probe or ())["rung"] == rung
    assert row(derivation, "shop.orders")["probe_reason"] == reason


def test_a_connector_with_no_partition_metadata_scans_for_a_capture_consumer():
    read: list[str] = []
    derivation = _derive(
        {"stg": [deadline()]},
        [("shop.orders", "stg")],
        {"shop.orders": "loaded_at"},
        catalog=lambda s: read.append(s.name) or od.PartitionReading("read"),
    )
    assert dict(entry(derivation, "shop.orders").probe or ())["rung"] == "scan"
    assert row(derivation, "shop.orders")["probe_reason"] == "no_partition_metadata"
    assert read == []  # no catalog read where the connector has none


def test_the_bigquery_reader_reads_partitioning_and_clustering_from_tables_get():
    from types import SimpleNamespace

    from exmergo_dex_core.adapters.bigquery import BigQueryAdapter

    class _NotFoundError(Exception):
        pass

    adapter = BigQueryAdapter.__new__(BigQueryAdapter)
    adapter._api_exceptions = SimpleNamespace(NotFound=_NotFoundError)
    adapter._notes = {}
    adapter._tables = {
        "p.d.by_field": SimpleNamespace(
            time_partitioning=SimpleNamespace(field="loaded_at"),
            range_partitioning=None,
            clustering_fields=["id"],
        ),
        "p.d.ingestion": SimpleNamespace(
            time_partitioning=SimpleNamespace(field=None),
            range_partitioning=None,
            clustering_fields=None,
        ),
        "p.d.plain": SimpleNamespace(
            time_partitioning=None, range_partitioning=None, clustering_fields=None
        ),
    }

    def _get(identifier):
        raise _NotFoundError(identifier)

    adapter._client = SimpleNamespace(get_table=_get)
    assert adapter.partitioning("p.d.by_field") == {
        "status": "read",
        "partition_kind": "column",
        "partitioned_on": "loaded_at",
        "clustered_on": ("id",),
    }
    assert adapter.partitioning("p.d.ingestion")["partition_kind"] == "ingestion_time"
    assert adapter.partitioning("p.d.plain")["partition_kind"] is None
    assert adapter.partitioning("p.d.gone") == {"status": "missing"}


def test_a_plans_catalog_read_that_fails_is_unreadable_never_partitioned(tmp_path):
    from exmergo_dex_core.transform import orchestration_schedule_plan as osp

    class _Engine:
        def _adapter(self, command):
            raise RuntimeError("no credentials here")

    read = osp._catalog(_Engine(), None)
    source = od.SourceNode("shop.orders", "loaded_at", "p.d.orders")
    assert read(source).status == "unreadable"
    assert read(od.SourceNode("shop.x", "loaded_at", None)).status == "missing"


# --- 14. the file on disk ------------------------------------------------------------


def _two_models(tmp_path, monkeypatch):
    pin_clock(monkeypatch)
    root = repo(
        tmp_path,
        {
            "stg_a": "select * from {{ source('shop', 'orders') }}\n",
            "stg_b": "select 1 as id\n",
        },
    )
    apply(root, plan(root, yml(_both("07:00"))).plan_id)
    return root


def _both(at: str, *, also: str | None = None) -> str:
    freshness = {"deadline": at, "timezone": ROME, "basis": "capture"}
    models = {
        "stg_a": {"loaded_at": dict(freshness)},
        "stg_b": {"loaded_at": dict(freshness)},
    }
    if also:
        models[also] = {"loaded_at": dict(freshness)}
    return schema(models)


def test_no_file_writes_the_whole_derivation(tmp_path, monkeypatch):
    root = _two_models(tmp_path, monkeypatch)
    text = schedule_text(root)
    assert text.startswith("# Derived by `dex transform plan`")
    assert [e.name for e in load_schedule(text).entries] == [
        "stg_a",
        "stg_b",
        "shop.orders",
    ]


def test_a_hand_added_entry_for_an_undeclared_model_stands_and_is_reported(
    tmp_path, monkeypatch
):
    root = _two_models(tmp_path, monkeypatch)
    added = (
        '  - model: stg_c\n    trigger: on_cron\n    cron: "0 3 * * *"\n    tz: UTC\n'
    )
    text = schedule_text(root).replace(
        "  - source: shop.orders", added + "  - source: shop.orders"
    )
    (root / "analytics/models/stg_c.sql").write_text(
        "select 3 as id\n", encoding="utf-8"
    )
    (root / SCHEDULE).write_text(text, encoding="utf-8", newline="\n")
    result = plan(root, yml(_both("08:00")))
    (divergence,) = result.data()["orchestration"]["divergences"]
    assert (divergence["name"], divergence["reason"]) == ("stg_c", "added")
    apply(root, result.plan_id)
    assert added in schedule_text(root)


def test_a_hand_kept_entry_for_a_deleted_model_stands_and_warns(tmp_path, monkeypatch):
    from exmergo_dex_core.edits import EditOp
    from exmergo_dex_core.transform.plans import EditKind, PlanEdit

    root = _two_models(tmp_path, monkeypatch)
    text = schedule_text(root)
    at = text.index("  - model: stg_b")
    text = text[:at] + text[at:].replace('cron: "0 5 * * *"', 'cron: "0 4 * * *"', 1)
    (root / SCHEDULE).write_text(text, encoding="utf-8", newline="\n")
    result = plan(
        root,
        PlanEdit(path="models/stg_b.sql", op=EditOp.DELETE, kind=EditKind.MODEL_SQL),
        yml(
            schema(
                {
                    "stg_a": {
                        "loaded_at": {
                            "deadline": "07:00",
                            "timezone": ROME,
                            "basis": "capture",
                        }
                    }
                }
            )
        ),
    )
    report = result.data()["orchestration"]
    # 04:00 is also outside the 2h before its 07:00 deadline (#1724).
    (divergence,) = [
        d for d in report["divergences"] if d["reason"] != "outside_window"
    ]
    assert (divergence["name"], divergence["derived"]) == ("stg_b", None)
    assert any("manifest lacks" in w for w in result.warnings)


def test_an_entry_dex_wrote_for_a_model_since_deleted_goes(tmp_path, monkeypatch):
    from exmergo_dex_core.edits import EditOp
    from exmergo_dex_core.transform.plans import EditKind, PlanEdit

    root = _two_models(tmp_path, monkeypatch)
    result = plan(
        root,
        PlanEdit(path="models/stg_b.sql", op=EditOp.DELETE, kind=EditKind.MODEL_SQL),
        yml(
            schema(
                {
                    "stg_a": {
                        "loaded_at": {
                            "deadline": "07:00",
                            "timezone": ROME,
                            "basis": "capture",
                        }
                    }
                }
            )
        ),
    )
    assert result.data()["orchestration"]["divergences"] == []
    apply(root, result.plan_id)
    assert "stg_b" not in schedule_text(root)


def test_an_entry_removed_by_hand_is_not_put_back(tmp_path, monkeypatch):
    root = _two_models(tmp_path, monkeypatch)
    text = schedule_text(root)
    start = text.index("  - model: stg_b")
    end = text.index("  - source: shop.orders")
    (root / SCHEDULE).write_text(
        text[:start] + text[end:], encoding="utf-8", newline="\n"
    )
    result = plan(root, yml(_both("08:00")))
    (divergence,) = result.data()["orchestration"]["divergences"]
    assert (divergence["name"], divergence["reason"]) == ("stg_b", "removed")
    apply(root, result.plan_id)
    assert "model: stg_b" not in schedule_text(root)


def test_with_no_record_of_what_dex_wrote_a_missing_entry_is_added(
    tmp_path, monkeypatch
):
    pin_clock(monkeypatch)
    root = repo(tmp_path, {"stg_a": "select 1 as id\n"})
    # As `transform init --orchestrator dagster` writes it: no entries.
    (root / SCHEDULE).write_text("version: 1\nentries: []\n", encoding="utf-8")
    result = plan(root, sql("stg_a", "select 2 as id\n"))
    assert result.data()["orchestration"]["reference"]["kind"] == "tree_before_plan"
    apply(root, result.plan_id)
    text = schedule_text(root)
    assert text.startswith("version: 1\nentries:\n  - model: stg_a\n")
    load_schedule(text)


# --- 15. comments, CRLF, a BOM, anchors, flow style, a malformed file ---------------


def test_comments_and_a_hand_edit_survive_a_splice_byte_for_byte(tmp_path, monkeypatch):
    root = _two_models(tmp_path, monkeypatch)
    text = schedule_text(root)
    edited = "# the team's own comment\n" + text.replace(
        '    cron: "0 5 * * *"', '    cron: "0 4 * * *"  # earlier on purpose', 1
    )
    (root / SCHEDULE).write_text(edited, encoding="utf-8", newline="\n")
    apply(root, plan(root, yml(_both("08:00"))).plan_id)
    after = schedule_text(root)
    assert after.startswith("# the team's own comment\n")
    assert '    cron: "0 4 * * *"  # earlier on purpose\n' in after
    assert 'deadline_cron: "0 8 * * *"' in after  # stg_b, re-derived


def test_a_crlf_file_is_read_as_the_edit_kind_reads_it_and_still_spliced(
    tmp_path, monkeypatch
):
    root = _two_models(tmp_path, monkeypatch)
    text = schedule_text(root)
    (root / SCHEDULE).write_bytes(text.replace("\n", "\r\n").encode("utf-8"))
    result = plan(root, yml(_both("08:00")))
    report = result.data()["orchestration"]
    assert report["divergences"] == []  # line endings are not a hand edit
    apply(root, result.plan_id)
    assert 'deadline_cron: "0 8 * * *"' in schedule_text(root)


def test_a_bom_is_kept(tmp_path, monkeypatch):
    root = _two_models(tmp_path, monkeypatch)
    text = schedule_text(root)
    (root / SCHEDULE).write_text("\ufeff" + text, encoding="utf-8", newline="\n")
    apply(root, plan(root, yml(_both("08:00"))).plan_id)
    assert (root / SCHEDULE).read_bytes().startswith(b"\xef\xbb\xbf")


def test_an_anchored_entry_is_a_hand_edit_and_is_never_spliced(tmp_path, monkeypatch):
    root = _two_models(tmp_path, monkeypatch)
    text = schedule_text(root).replace(
        "  - model: stg_a\n", "  - &first\n    model: stg_a\n", 1
    )
    load_schedule(text)
    (root / SCHEDULE).write_text(text, encoding="utf-8", newline="\n")
    result = plan(root, yml(_both("08:00")))
    names = [d["name"] for d in result.data()["orchestration"]["divergences"]]
    assert names == ["stg_a"]
    apply(root, result.plan_id)
    assert "  - &first\n    model: stg_a\n" in schedule_text(root)


def test_flow_style_entries_are_not_spliced_and_the_derivation_is_reported(
    tmp_path, monkeypatch
):
    pin_clock(monkeypatch)
    root = repo(tmp_path, {"stg_a": "select 1 as id\n"})
    flow = "version: 1\nentries: [{model: stg_a, trigger: none}]\n"
    (root / SCHEDULE).write_text(flow, encoding="utf-8")
    result = plan(root, sql("stg_a", "select 2 as id\n"))
    report = result.data()["orchestration"]
    # A hand-written entry nothing derived: it stands, and nothing is spliced
    # into it; the file gains only the derived job (#1725).
    assert [d["name"] for d in report["divergences"]] == ["stg_a"]
    apply(root, result.plan_id)
    after = (root / SCHEDULE).read_text(encoding="utf-8")
    assert after.startswith(flow)
    assert [j.name for j in load_schedule(after).jobs] == ["dex_scheduled_checks"]


def test_a_flow_sequence_that_needs_an_entry_added_is_left_as_it_is(
    tmp_path, monkeypatch
):
    pin_clock(monkeypatch)
    root = repo(tmp_path, {"stg_a": "select 1 as id\n", "stg_b": "select 1 as id\n"})
    flow = "version: 1\nentries: [{model: stg_a, trigger: none}]\n"
    (root / SCHEDULE).write_text(flow, encoding="utf-8")
    result = plan(root, sql("stg_b", "select 2 as id\n"))
    report = result.data()["orchestration"]
    assert report["written"] is False
    assert SCHEDULE not in result.paths
    assert any("flow sequence" in w for w in result.warnings)


def test_a_malformed_file_refuses_the_plan_and_is_never_overwritten(
    tmp_path, monkeypatch
):
    pin_clock(monkeypatch)
    root = repo(tmp_path, {"stg_a": "select 1 as id\n"})
    broken = "version: 1\nentries:\n  - model: stg_a\n    trigger: sometimes\n"
    (root / SCHEDULE).write_text(broken, encoding="utf-8")
    with pytest.raises(
        PlanError, match="does not load, so the derivation does not overwrite it"
    ):
        plan(root, sql("stg_a", "select 2 as id\n"))
    assert (root / SCHEDULE).read_text(encoding="utf-8") == broken


def test_a_payload_writing_the_schedule_itself_is_not_derived_over(
    tmp_path, monkeypatch
):
    from exmergo_dex_core.transform.plans import EditKind, PlanEdit

    pin_clock(monkeypatch)
    root = repo(tmp_path, {"stg_a": "select 1 as id\n"})
    own = "version: 1\nentries:\n  - model: stg_a\n    trigger: none\n"
    result = plan(
        root,
        sql("stg_a", "select 2 as id\n"),
        PlanEdit(path=SCHEDULE, new_content=own, kind=EditKind.ORCHESTRATION_YML),
    )
    assert result.data()["orchestration"]["derived"] is False
    apply(root, result.plan_id)
    assert schedule_text(root) == own


# --- 16. determinism -----------------------------------------------------------------


def test_models_read_in_another_order_give_the_same_bytes():
    models = {f"m{i}": ([deadline()] if i % 3 == 0 else []) for i in range(12)}
    edges = [(f"m{i}", f"m{i + 1}") for i in range(11)]
    forward = od.derive(graph(models, edges), settings()).text()
    backward = od.derive(
        graph(dict(reversed(list(models.items()))), list(reversed(edges))), settings()
    ).text()
    assert forward == backward
    assert "\r" not in forward and "\\" not in forward


_SEEDED = """
import sys
from datetime import UTC, datetime
from exmergo_dex_core import orchestration_derivation as od
rome = od.Declared("deadline", "c", "capture", (7, 0), "Europe/Rome", ("mon",))
models = {
    f"m{i}": od.ModelNode(f"m{i}", (rome,) if i % 2 else ()) for i in range(10)
}
children = {f"m{i}": frozenset({f"m{i + 1}", f"m{(i + 3) % 10}"}) for i in range(9)}
g = od.ProjectGraph(models=models, sources={}, children=children)
s = od.Settings(7200, "0 5 * * *", "UTC", datetime(2027, 1, 10, tzinfo=UTC))
sys.stdout.write(od.derive(g, s).text())
"""


def test_another_hash_seed_gives_the_same_bytes():
    outputs = set()
    for seed in ("0", "1", "4242"):
        done = subprocess.run(  # noqa: S603  (a fixed argv, no shell)
            [sys.executable, "-c", _SEEDED],
            capture_output=True,
            env={**os.environ, "PYTHONHASHSEED": seed},
            check=True,
        )
        outputs.add(done.stdout)
    assert len(outputs) == 1


def test_the_plans_content_is_lf_with_forward_slashes(tmp_path, monkeypatch):
    pin_clock(monkeypatch)
    root = repo(tmp_path, {"stg_a": "select 1 as id\n"})
    result = plan(root, sql("stg_a", "select 2 as id\n"))
    assert SCHEDULE in result.paths
    from exmergo_dex_core import DexEngine

    with DexEngine.from_repo(str(root)) as engine:
        stored = engine.require_full_store("t").load_plan(result.plan_id)
    (edit,) = [e for e in stored.edits if e.path == SCHEDULE]
    assert "\r" not in (edit.new_content or "")
    assert "/" in edit.path and "\\" not in edit.path
    assert json.dumps(stored.orchestration).count("\\r") == 0
    assert Path(SCHEDULE).as_posix() == SCHEDULE


def test_with_no_file_and_nothing_to_schedule_no_empty_file_is_written(
    tmp_path, monkeypatch
):
    from exmergo_dex_core.edits import EditOp
    from exmergo_dex_core.transform.plans import EditKind, PlanEdit

    pin_clock(monkeypatch)
    root = repo(tmp_path, {"only": "select 1 as id\n"})
    gone = plan(
        root,
        PlanEdit(path="models/only.sql", op=EditOp.DELETE, kind=EditKind.MODEL_SQL),
    )
    assert gone.paths == ["models/only.sql"]
    assert gone.data()["orchestration"]["written"] is False
    kept = plan(root, sql("only", "select 2 as id\n"))
    assert SCHEDULE in kept.paths


# --- the rules behind the cases above, held one by one -------------------------------


def test_a_model_named_as_a_yaml_boolean_is_written_quoted_and_reads_back():
    derivation = _derive({"yes": [], "on": []})
    text = derivation.text()
    assert '- model: "yes"' in text and '- model: "on"' in text
    assert [e.name for e in load_schedule(text).entries] == ["on", "yes"]


def test_dagster_ticks_a_skipped_time_after_the_gap_and_a_repeated_one_at_the_second():
    from datetime import date

    skipped = od._tick(date(2027, 3, 28), 2, 30, ROME)
    assert (skipped.placed, skipped.instant) == (
        "skipped",
        datetime(2027, 3, 28, 1, 0, tzinfo=UTC),
    )
    repeated = od._tick(date(2027, 10, 31), 2, 30, ROME)
    assert (repeated.placed, repeated.instant) == (
        "repeated",
        datetime(2027, 10, 31, 1, 30, tzinfo=UTC),
    )
    plain = od._tick(date(2027, 10, 30), 2, 30, ROME)
    assert (plain.placed, plain.instant) == (
        "exact",
        datetime(2027, 10, 30, 0, 30, tzinfo=UTC),
    )


def test_a_capture_consumer_two_models_below_a_source_still_needs_a_capture_read():
    derivation = _derive(
        {"stg": [], "mart": [deadline()]},
        [("shop.orders", "stg"), ("stg", "mart")],
        {"shop.orders": "loaded_at"},
    )
    assert dict(entry(derivation, "shop.orders").probe or ())["rung"] == "scan"
    no_capture = _derive(
        {"stg": [], "mart": []},
        [("shop.orders", "stg"), ("stg", "mart")],
        {"shop.orders": "loaded_at"},
    )
    assert dict(entry(no_capture, "shop.orders").probe or ())["rung"] == "metadata"


def test_a_model_the_schedule_cannot_name_gets_no_entry_and_a_note(
    tmp_path, monkeypatch
):
    pin_clock(monkeypatch)
    root = repo(tmp_path, {"good": "select 1 as id\n", "bad-name": "select 1 as id\n"})
    result = plan(root, sql("good", "select 2 as id\n"))
    report = result.data()["orchestration"]
    assert [r["model"] for r in report["entries"]] == ["good"]
    assert any(
        "model bad-name: the schedule file cannot name it" in n for n in report["notes"]
    )


def test_a_loaded_at_field_on_the_source_holds_for_each_table(tmp_path, monkeypatch):
    pin_clock(monkeypatch)
    sources = (
        "version: 2\nsources:\n  - name: shop\n    loaded_at_field: landed_at\n"
        "    tables:\n      - name: orders\n      - name: items\n"
        "        loaded_at_field: items_at\n"
    )
    root = repo(
        tmp_path,
        {
            "stg_o": "select * from {{ source('shop', 'orders') }}\n",
            "stg_i": "select * from {{ source('shop', 'items') }}\n",
        },
        sources=sources,
    )
    entries = _entries(
        plan(
            root,
            sql("stg_o", "select *, 1 as one from {{ source('shop', 'orders') }}\n"),
        )
    )
    assert entries["shop.orders"]["probe"]["column"] == "landed_at"
    assert entries["shop.items"]["probe"]["column"] == "items_at"


def test_the_newest_applied_derivation_is_what_dex_last_wrote(tmp_path, monkeypatch):
    root = _two_models(tmp_path, monkeypatch)
    apply(root, plan(root, yml(_both("08:00"))).plan_id)
    result = plan(root, yml(_both("09:00")))
    report = result.data()["orchestration"]
    assert report["divergences"] == []
    assert {r["status"] for r in report["entries"] if "model" in r} == {"changed"}


def test_an_unchanged_entry_is_reported_unchanged(tmp_path, monkeypatch):
    root = _two_models(tmp_path, monkeypatch)
    result = plan(root, sql("stg_b", "select 2 as id\n"))
    report = result.data()["orchestration"]
    assert {r["status"] for r in report["entries"]} == {"unchanged"}
    assert report["written"] is False


def test_a_comment_between_entries_survives_its_neighbours_re_derivation(
    tmp_path, monkeypatch
):
    root = _two_models(tmp_path, monkeypatch)
    text = schedule_text(root).replace(
        "  - model: stg_b\n", "  # stg_b feeds the board\n  - model: stg_b\n", 1
    )
    (root / SCHEDULE).write_text(text, encoding="utf-8", newline="\n")
    apply(root, plan(root, yml(_both("08:00"))).plan_id)
    after = schedule_text(root)
    assert "  # stg_b feeds the board\n  - model: stg_b\n" in after
    assert after.count('deadline_cron: "0 8 * * *"') == 2


def test_entries_written_at_column_zero_are_re_derived_at_column_zero(
    tmp_path, monkeypatch
):
    root = _two_models(tmp_path, monkeypatch)
    lines = schedule_text(root).split("\n")
    at = lines.index("entries:")
    # The entries flattened; the derived job (#1725) after them as written.
    jobs = lines.index("jobs:")
    flat = "\n".join(
        lines[: at + 1] + [line[2:] for line in lines[at + 1 : jobs]] + lines[jobs:]
    )
    load_schedule(flat)
    (root / SCHEDULE).write_text(flat, encoding="utf-8", newline="\n")
    result = plan(root, yml(_both("08:00")))
    assert result.data()["orchestration"]["divergences"] == []
    apply(root, result.plan_id)
    after = schedule_text(root)
    load_schedule(after)
    assert "\n- model: stg_a\n" in after
    assert after.count('deadline_cron: "0 8 * * *"') == 2


def test_a_new_entry_lands_after_the_last_entry_and_before_the_jobs(
    tmp_path, monkeypatch
):
    root = _two_models(tmp_path, monkeypatch)
    jobs = (
        'jobs:\n  - name: dex_scheduled_checks\n    cron: "0 3 * * *"\n'
        '    tz: UTC\n    select: "tag:dex_scheduled"\n'
    )
    # The derived job (#1725) replaced by a hand-written one, which stands.
    derived = schedule_text(root)
    (root / SCHEDULE).write_text(
        derived[: derived.index("jobs:\n")] + jobs, encoding="utf-8", newline="\n"
    )
    (root / "analytics/models/stg_c.sql").write_text(
        "select 3 as id\n", encoding="utf-8"
    )
    apply(root, plan(root, sql("stg_c", "select 4 as id\n")).plan_id)
    after = schedule_text(root)
    load_schedule(after)
    assert after.endswith(jobs)
    assert after.index("model: stg_c") > after.index("source: shop.orders")


def test_a_refused_entry_edited_by_hand_stands_rather_than_refusing_the_plan(
    tmp_path, monkeypatch
):
    pin_clock(monkeypatch)
    root = repo(tmp_path, {"fct_daily": "select 1 as id\n"})
    daily = {"loaded_at": {"deadline": "07:00", "timezone": ROME, "basis": "capture"}}
    apply(root, plan(root, yml(schema({"fct_daily": daily}))).plan_id)
    edited = schedule_text(root).replace('cron: "0 5 * * *"', 'cron: "0 4 * * *"')
    (root / SCHEDULE).write_text(edited, encoding="utf-8", newline="\n")
    config = root / ".dex" / "config.yml"
    import yaml

    document = yaml.safe_load(config.read_text(encoding="utf-8"))
    document["orchestration"]["deadline_lead"] = "1410m"
    config.write_text(yaml.safe_dump(document), encoding="utf-8")
    result = plan(root, sql("fct_daily", "select 2 as id\n"))
    # 04:00 is also outside the 2h before its 07:00 deadline (#1724).
    (divergence,) = [
        d
        for d in result.data()["orchestration"]["divergences"]
        if d["reason"] != "outside_window"
    ]
    assert (divergence["name"], divergence["derived"]) == ("fct_daily", None)
    assert any(
        "the entry edited by hand stands in its place: model fct_daily" in w
        for w in result.warnings
    )


# --- the cold review's cases -------------------------------------------------------


def test_an_hourly_cadence_keeps_its_length_in_a_zone_with_dst():
    derived = entry(
        _derive({"m": [lag(2 * 3600)]}, default_tz=ROME, lag_margin_seconds=1800),
        "m",
    )
    assert derived.cron == "0 * * * *"
    assert dict(derived.freshness or ())["margin"] == "1h"


def test_a_folder_disabled_in_dbt_project_yml_gives_its_models_no_entry(
    tmp_path, monkeypatch
):
    root = _graph_repo(
        tmp_path,
        monkeypatch,
        {"kept": "select 1 as id\n"},
        {"models/legacy/old.sql": "select 1 as id\n"},
    )
    project = root / "analytics" / "dbt_project.yml"
    project.write_text(
        project.read_text(encoding="utf-8")
        + "models:\n  t:\n    legacy:\n      +enabled: false\n",
        encoding="utf-8",
    )
    entries = _entries(plan(root, sql("kept", "select 2 as id\n")))
    assert "old" not in entries
    assert "kept" in entries


def test_a_model_enabled_over_its_folders_disable_keeps_its_entry(
    tmp_path, monkeypatch
):
    root = _graph_repo(
        tmp_path,
        monkeypatch,
        {"kept": "select 1 as id\n"},
        {"models/legacy/back.sql": "{{ config(enabled=true) }}\nselect 1 as id\n"},
    )
    project = root / "analytics" / "dbt_project.yml"
    project.write_text(
        project.read_text(encoding="utf-8")
        + "models:\n  t:\n    legacy:\n      +enabled: false\n",
        encoding="utf-8",
    )
    assert "back" in _entries(plan(root, sql("kept", "select 2 as id\n")))


def test_a_commented_out_config_is_read_as_nothing_and_a_nested_call_is_read(
    tmp_path, monkeypatch
):
    root = _graph_repo(
        tmp_path,
        monkeypatch,
        {
            "jinja_comment": "{# {{ config(enabled=false) }} #}\nselect 1 as id\n",
            "sql_comment": "-- {{ config(enabled=false) }}\nselect 1 as id\n",
            "nested": (
                "{{ config(tags=['a'], meta={'k': fn('x')}, enabled=false) }}\n"
                "select 1 as id\n"
            ),
        },
    )
    entries = _entries(plan(root, sql("sql_comment", "select 2 as id\n")))
    assert "jinja_comment" in entries and "sql_comment" in entries
    assert "nested" not in entries


def test_a_snapshot_between_models_is_drawn_through(tmp_path, monkeypatch):
    snapshot = (
        "{% snapshot snap %}\n{{ config(unique_key='id', strategy='check', "
        "check_cols='all', target_schema='s') }}\n"
        "select * from {{ ref('stg') }}\n{% endsnapshot %}\n"
    )
    root = _graph_repo(
        tmp_path,
        monkeypatch,
        {
            "stg": "select * from {{ source('shop', 'orders') }}\n",
            "mart": "select * from {{ ref('snap') }}\n",
        },
        {"snapshots/snap.sql": snapshot},
    )
    deadline_yml = schema(
        {
            "mart": {
                "loaded_at": {"deadline": "07:00", "timezone": ROME, "basis": "capture"}
            }
        }
    )
    entries = _entries(plan(root, yml(deadline_yml)))
    assert "snap" not in entries
    assert entries["stg"]["trigger"] == "downstream"
    assert entries["shop.orders"]["probe"]["rung"] == "scan"


def test_a_package_model_the_project_reads_gets_no_entry_and_a_note(
    tmp_path, monkeypatch
):
    root = _graph_repo(
        tmp_path,
        monkeypatch,
        {"mart": "select * from {{ ref('pkg_events') }}\n"},
        {
            "dbt_packages/pkg/dbt_project.yml": 'name: pkg\nversion: "1"\n',
            "dbt_packages/pkg/models/pkg_events.sql": "select 1 as id\n",
        },
    )
    result = plan(
        root, sql("mart", "select *, 1 as one from {{ ref('pkg_events') }}\n")
    )
    report = result.data()["orchestration"]
    assert "pkg_events" not in _entries(result)
    assert any(
        "model pkg_events: an installed package's model" in n for n in report["notes"]
    )


def test_a_source_outside_the_allowlist_is_not_read_for_its_partitioning():
    from exmergo_dex_core.transform import orchestration_schedule_plan as osp

    asked: list[str] = []

    class _Adapter:
        def in_scope(self, namespace):
            return namespace == "p.allowed"

        def partitioning(self, relation):
            asked.append(relation)
            return {
                "status": "read",
                "partition_kind": "column",
                "partitioned_on": "loaded_at",
            }

    class _Engine:
        def _adapter(self, command):
            return _Adapter()

    read = osp._catalog(_Engine(), None)
    outside = read(od.SourceNode("shop.o", "loaded_at", "p.other.orders"))
    inside = read(od.SourceNode("shop.i", "loaded_at", "p.allowed.items"))
    assert outside.status == "outside_allowlist"
    assert inside.status == "read"
    assert asked == ["p.allowed.items"]
    derivation = _derive(
        {"stg": [deadline()]},
        [("shop.orders", "stg")],
        {"shop.orders": "loaded_at"},
        catalog=lambda _source: outside,
        partition_metadata=True,
    )
    assert row(derivation, "shop.orders")["probe_reason"] == "outside_allowlist"


def test_an_unwritten_derivation_is_not_recorded_as_what_dex_last_wrote(
    tmp_path, monkeypatch
):
    pin_clock(monkeypatch)
    root = repo(tmp_path, {"stg_a": "select 1 as id\n", "stg_b": "select 1 as id\n"})
    flow = "version: 1\nentries: [{model: stg_a, trigger: none}]\n"
    (root / SCHEDULE).write_text(flow, encoding="utf-8")
    result = plan(root, sql("stg_b", "select 2 as id\n"))
    assert result.data()["orchestration"]["written"] is False
    from exmergo_dex_core import DexEngine

    with DexEngine.from_repo(str(root)) as engine:
        stored = engine.require_full_store("t").load_plan(result.plan_id)
    assert stored.orchestration is None


def test_declare_and_rename_carry_data_orchestration(tmp_path, monkeypatch):
    from exmergo_dex_core import DexEngine
    from exmergo_dex_core.transform import orchestration_load_check

    pin_clock(monkeypatch)
    # The repository holds no Dagster project to load; what is held here is the
    # report the two verbs carry. The load they run is held in
    # tests/transform/test_plan_load_check.py (#1724).
    monkeypatch.setattr(
        orchestration_load_check, "check_code_location", lambda *a, **k: None
    )
    root = repo(
        tmp_path,
        {"stg_a": "select 1 as id\n", "mart": "select * from {{ ref('stg_a') }}\n"},
    )
    with DexEngine.from_repo(str(root)) as engine:
        renamed = engine.rename("model", "mart", "fct_mart")
        report = renamed.data()["orchestration"]
        assert [r["model"] for r in report["entries"]] == ["fct_mart", "stg_a"]
        assert "divergences" in report
        declared = engine.declare(
            ["stg_a"], declarations=[{"model": "stg_a", "description": "One row."}]
        )
        assert declared.plan_id
        assert declared.data()["orchestration"]["derived"] is True


def test_a_sunday_only_0330_rome_deadline_takes_the_shift_a_monday_one_none():
    assert _delta(_derive({"m": [deadline("03:30", days=("sun",))]})) == "3h"
    assert _delta(_derive({"m": [deadline("03:30", days=("mon",))]})) == "2h"


# --- the seam with `transform init --orchestrator dagster` (#1722) ------------------


def _scaffolded(tmp_path, monkeypatch, capsys, *, take_the_proposal: bool):
    """A repository whose orchestration project `transform init --orchestrator
    dagster` wrote, with its empty schedule, and its proposed settings taken or
    left untaken."""

    import json
    import shlex
    import shutil

    import yaml

    from exmergo_dex_core.cli import main

    pin_clock(monkeypatch)
    # The CLI reads a values-free pin from the environment, which a Dagster
    # deployment load sets for its process; this test is about the CLI.
    monkeypatch.delenv("DEX_RESULT_MODE", raising=False)
    monkeypatch.delenv("DEX_SESSION_CEILING_CAP", raising=False)
    root = repo(tmp_path, {"stg_a": "select * from {{ source('shop', 'orders') }}\n"})
    config = root / ".dex" / "config.yml"
    document = yaml.safe_load(config.read_text(encoding="utf-8"))
    document.pop("orchestration")
    config.write_text(yaml.safe_dump(document, sort_keys=False), encoding="utf-8")
    shutil.rmtree(root / "orchestration")

    def run(*argv: str) -> dict:
        assert main(["--repo-root", str(root), *argv]) == 0
        return json.loads(capsys.readouterr().out)

    scaffold = run("transform", "init", "--orchestrator", "dagster")
    if take_the_proposal:
        command = scaffold["data"]["orchestration"]["config"]["command"]
        run(*shlex.split(command)[1:], "--confirm")
    return root


_ROME_0700 = {"loaded_at": {"deadline": "07:00", "timezone": ROME, "basis": "capture"}}


def test_a_plan_after_the_scaffold_derives_into_its_empty_schedule(
    tmp_path, monkeypatch, capsys
):
    from exmergo_dex_core.transform.orchestration_init import EMPTY_SCHEDULE

    root = _scaffolded(tmp_path, monkeypatch, capsys, take_the_proposal=True)
    assert schedule_text(root) == EMPTY_SCHEDULE
    result = plan(root, yml(schema({"stg_a": _ROME_0700})))
    report = result.data()["orchestration"]
    assert report["reference"]["kind"] == "tree_before_plan"
    rows = {r.get("model") or r.get("source"): r for r in report["entries"]}
    assert rows["stg_a"]["status"] == "added"
    assert rows["stg_a"]["cron"] == "0 5 * * *"
    assert report["divergences"] == []
    apply(root, result.plan_id)
    text = schedule_text(root)
    schedule = load_schedule(text)
    assert [e.name for e in schedule.entries] == ["stg_a", "shop.orders"]
    # The scaffold's comment keeps its bytes, and its `jobs: []` becomes the
    # derived job (#1725).
    assert text.startswith(EMPTY_SCHEDULE.split("version: 1")[0])
    assert [j.name for j in schedule.jobs] == ["dex_scheduled_checks"]
    assert text.endswith('select: "tag:dex_scheduled tag:dex_monitor"\n')


def test_without_orchestration_vendor_the_scaffolds_schedule_is_not_derived(
    tmp_path, monkeypatch, capsys
):
    from exmergo_dex_core.transform.orchestration_init import EMPTY_SCHEDULE

    root = _scaffolded(tmp_path, monkeypatch, capsys, take_the_proposal=False)
    result = plan(root, yml(schema({"stg_a": _ROME_0700})))
    assert "orchestration" not in result.data()
    assert result.paths == ["models/schema.yml"]
    apply(root, result.plan_id)
    assert schedule_text(root) == EMPTY_SCHEDULE


# --- 13. scaling: deep chains, cycles, and single-pass schema parsing ----------------


def test_a_two_thousand_model_chain_derives_without_recursion_error():
    count = 2000
    names = [f"m_{i:04d}" for i in range(count)]
    edges = [(names[i], names[i + 1]) for i in range(count - 1)]

    derivation = _derive(dict.fromkeys(names, ()), edges)

    assert not derivation.warnings
    assert entry(derivation, names[-1]).trigger == "on_cron"
    assert entry(derivation, names[0]).trigger == "downstream"
    assert row(derivation, names[0])["consumers"] == [names[-1]]


def test_a_dependency_cycle_derives_and_warns():
    derivation = _derive(
        {"a": (), "b": (), "upstream": ()},
        edges=[("upstream", "a"), ("a", "b"), ("b", "a")],
    )

    assert entry(derivation, "upstream").trigger == "downstream"
    assert any("cycle" in w and "a" in w and "b" in w for w in derivation.warnings)

    self_loop = _derive({"solo": ()}, edges=[("solo", "solo")])
    assert any("cycle" in w and "solo" in w for w in self_loop.warnings)


def test_index_declared_parses_each_schema_once_and_preserves_versions(monkeypatch):
    import yaml

    from exmergo_dex_core.transform import drafting

    schema_doc = yaml.safe_dump(
        {
            "version": 2,
            "models": [
                {
                    "name": f"m_{i:03d}",
                    "columns": [
                        {
                            "name": "loaded_at",
                            "config": {
                                "meta": {
                                    "dex": {
                                        "role": "time",
                                        "freshness": {
                                            "basis": "capture",
                                            "max_lag": "24h",
                                        },
                                    }
                                }
                            },
                        }
                    ],
                }
                for i in range(100)
            ]
            + [
                {
                    "name": "dim_teams",
                    "description": "shared",
                    "columns": [{"name": "team_id", "description": "pk"}],
                    "versions": [
                        {"v": 1},
                        {
                            "v": 2,
                            "columns": [
                                {"include": "all"},
                                {
                                    "name": "loaded_at",
                                    "config": {
                                        "meta": {
                                            "dex": {
                                                "role": "time",
                                                "freshness": {
                                                    "basis": "capture",
                                                    "max_lag": "6h",
                                                },
                                            }
                                        }
                                    },
                                },
                            ],
                        },
                    ],
                }
            ],
        },
        sort_keys=False,
    )
    files = {
        "dbt_project.yml": (
            'name: t\nversion: "1.0.0"\nprofile: t\nmodel-paths: ["models"]\n'
        ),
        "models/schema.yml": schema_doc,
        "models/dim_teams_v1.sql": "select 1 as team_id\n",
        "models/dim_teams_v2.sql": (
            "select 1 as team_id, current_timestamp as loaded_at\n"
        ),
    }

    target_names = (
        "m_000",
        "m_050",
        "m_099",
        "dim_teams",
        "dim_teams.v1",
        "dim_teams.v2",
        "dim_teams_v2",
    )
    expected = {name: drafting.read_declared(files, name) for name in target_names}

    real_safe_load = yaml.safe_load
    schema_loads = 0

    def counted_safe_load(stream, *args, **kwargs):
        nonlocal schema_loads
        if isinstance(stream, str) and "dim_teams" in stream:
            schema_loads += 1
        return real_safe_load(stream, *args, **kwargs)

    from exmergo_dex_core import model_versions as mv

    monkeypatch.setattr(mv, "_CACHE", {})
    monkeypatch.setattr(yaml, "safe_load", counted_safe_load)
    lookup = drafting.index_declared(files)
    for i in range(100):
        got = lookup(f"m_{i:03d}")
        assert "loaded_at" in got["columns"]
    for name, want in expected.items():
        assert lookup(name) == want

    # Constant number of YAML parses (1 for version map, 1 for model index), not O(N).
    assert schema_loads <= 2


def test_schedule_derivation_yaml_parses_do_not_grow_with_model_count(
    tmp_path, monkeypatch
):
    import yaml

    from exmergo_dex_core.transform import orchestration_schedule_plan as osp

    real_safe_load = yaml.safe_load

    def run_count(model_count: int) -> int:
        root = tmp_path / f"repo_{model_count}"
        models_sql = {
            f"m_{i:03d}": "select 1 as loaded_at\n" for i in range(model_count)
        }
        models_decl = {
            f"m_{i:03d}": {"loaded_at": {"basis": "capture", "max_lag": "24h"}}
            for i in range(model_count)
        }
        project = repo(root, models_sql)
        parses = 0
        orig_graph = osp._graph

        def counted_load(stream, *args, **kwargs):
            nonlocal parses
            if isinstance(stream, str) and "m_000" in stream:
                parses += 1
            return real_safe_load(stream, *args, **kwargs)

        def wrapped_graph(view, edits, **kwargs):
            nonlocal parses
            parses = 0
            monkeypatch.setattr(yaml, "safe_load", counted_load)
            try:
                return orig_graph(view, edits, **kwargs)
            finally:
                monkeypatch.setattr(yaml, "safe_load", real_safe_load)

        monkeypatch.setattr(osp, "_graph", wrapped_graph)
        result = plan(project, yml(schema(models_decl)))
        monkeypatch.undo()
        assert result.data()["orchestration"]["entries"]
        return parses

    small_parses = run_count(5)
    many_parses = run_count(60)
    assert small_parses == many_parses


def test_cycle_reaching_explicit_cron_does_not_add_provisional_consumer():
    derivation = _derive(
        {
            "a": (),
            "b": (),
            "c": (),
            "z": (lag(86400),),
        },
        edges=[("a", "c"), ("b", "c"), ("c", "b"), ("b", "z")],
    )
    assert entry(derivation, "z").trigger == "on_cron"
    assert entry(derivation, "a").trigger == "downstream"
    assert entry(derivation, "b").trigger == "downstream"
    assert entry(derivation, "c").trigger == "downstream"
    assert row(derivation, "a")["consumers"] == ["z"]
    assert row(derivation, "b")["consumers"] == ["z"]
    assert row(derivation, "c")["consumers"] == ["z"]
    assert derivation.warnings == ["dependency cycle among models: b, c"]


def test_derive_schedule_reuses_declaration_index_when_yaml_unchanged(
    tmp_path, monkeypatch
):
    import shutil

    from exmergo_dex_core import model_versions as mv
    from exmergo_dex_core.transform import drafting
    from exmergo_dex_core.transform import orchestration_schedule_plan as osp

    root = tmp_path / "repo_shared_decl"
    project = repo(
        root,
        {"a": "select 1 as loaded_at\n", "b": "select 1 as loaded_at\n"},
    )
    first = plan(
        project,
        yml(
            schema(
                {
                    "a": {"loaded_at": {"basis": "capture", "max_lag": "24h"}},
                    "b": {"loaded_at": {"basis": "capture", "max_lag": "24h"}},
                }
            )
        ),
    )
    apply(project, first.plan_id)
    assert (root / SCHEDULE).exists()

    shutil.rmtree(root / ".dex" / "plans")

    orig_index_declared = drafting.index_declared
    orig_graph = osp._graph
    index_calls_in_graph = 0
    graph_calls = 0
    in_graph = False

    def counted_index_declared(files):
        nonlocal index_calls_in_graph
        if in_graph:
            index_calls_in_graph += 1
        return orig_index_declared(files)

    def counted_graph(view, edits, **kwargs):
        nonlocal graph_calls, in_graph
        graph_calls += 1
        in_graph = True
        try:
            return orig_graph(view, edits, **kwargs)
        finally:
            in_graph = False

    monkeypatch.setattr(mv, "_CACHE", {})
    monkeypatch.setattr(drafting, "index_declared", counted_index_declared)
    monkeypatch.setattr(osp, "_graph", counted_graph)
    second = plan(project, sql("b", "select 2 as loaded_at\n"))
    assert second.data()["orchestration"]["reference"]["kind"] == "tree_before_plan"
    assert graph_calls == 2
    assert index_calls_in_graph == 1


def test_draft_reuses_supplied_declared_index(monkeypatch):
    import yaml

    from exmergo_dex_core import model_versions as mv
    from exmergo_dex_core.transform import drafting

    schema_doc = yaml.safe_dump(
        {
            "version": 2,
            "models": [
                {
                    "name": f"m_{i}",
                    "columns": [{"name": "loaded_at", "description": "ts"}],
                }
                for i in range(5)
            ],
        },
        sort_keys=False,
    )
    files = {
        "dbt_project.yml": (
            'name: t\nversion: "1.0.0"\nprofile: t\nmodel-paths: ["models"]\n'
        ),
        "models/schema.yml": schema_doc,
        **{f"models/m_{i}.sql": "select 1 as loaded_at\n" for i in range(5)},
    }

    orig_index_declared = drafting.index_declared
    orig_read_declared = drafting.read_declared
    index_calls = 0
    read_calls = 0

    def counted_index(files_arg):
        nonlocal index_calls
        index_calls += 1
        return orig_index_declared(files_arg)

    def counted_read(*args, **kwargs):
        nonlocal read_calls
        read_calls += 1
        return orig_read_declared(*args, **kwargs)

    monkeypatch.setattr(mv, "_CACHE", {})
    monkeypatch.setattr(drafting, "index_declared", counted_index)
    monkeypatch.setattr(drafting, "read_declared", counted_read)
    shared = drafting.index_declared(files)
    for i in range(5):
        drafts, _ = drafting.draft(
            [f"m_{i}"],
            files,
            ["models"],
            cache=None,
            dialect="duckdb",
            declared_index=shared,
        )
        assert f"m_{i}" in drafts
    assert index_calls == 1
    assert read_calls == 0
