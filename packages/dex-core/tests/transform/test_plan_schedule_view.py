"""What ``data.orchestration`` shows of the schedule a plan leaves (#1724).

The rows changed first, the orphans, a hand-kept trigger outside its window,
and the probe price, each as a pair: a case built to break the guarantee and
one built to hold it. The plan-level cases run ``transform plan`` with
``--no-parse`` on a DuckDB repository, so no ``dg`` runs; the rest run the
module's functions on a derivation and the schedule file it renders. The
clock is pinned: no test reads the wall clock.
"""

from __future__ import annotations

import itertools
import json
import subprocess
import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
import yaml

from exmergo_dex_core import DexEngine
from exmergo_dex_core import orchestration_derivation as od
from exmergo_dex_core.adapters import adapter_declarations, get_dialect
from exmergo_dex_core.adapters.base import ObjectMeta
from exmergo_dex_core.config import DexConfig
from exmergo_dex_core.envelope import Paradigm
from exmergo_dex_core.orchestration_probe import (
    ROWS_CURRENT,
    probe_read,
    statement_relations,
)
from exmergo_dex_core.orchestration_schedule import load_schedule
from exmergo_dex_core.results import to_envelope
from exmergo_dex_core.transform import orchestration_schedule_view as view
from exmergo_dex_core.transform import probe_cost

from .schedule_helpers import (
    NOW,
    ROME,
    SCHEDULE,
    airflow,
    apply,
    deadline,
    graph,
    pin_clock,
    plan,
    repo,
    schedule_text,
    schema,
    settings,
    sql,
    yml,
)

WEEKDAY_DEADLINE = {
    "deadline": "07:00",
    "timezone": ROME,
    "days": ["mon", "tue", "wed", "thu", "fri"],
    "basis": "capture",
}


def _rewrite(text: str, kind: str, name: str, lines: list[str] | None) -> str:
    """``text`` with the entry for ``kind name`` replaced by ``lines`` (each
    written at the entry's own indentation), or removed where ``None``."""

    (found,) = (
        e for e in load_schedule(text).entries if (e.kind, e.name) == (kind, name)
    )
    rows = text.split("\n")
    first = found.line - 1
    count = len(found.text.rstrip("\n").split("\n"))
    indent = rows[first][: len(rows[first]) - len(rows[first].lstrip())]
    rows[first : first + count] = [indent + line for line in lines or []]
    out = "\n".join(rows)
    load_schedule(out)
    return out


def _hand_edit(root: Path, kind: str, name: str, lines: list[str] | None) -> None:
    edited = _rewrite(schedule_text(root), kind, name, lines)
    (root / SCHEDULE).write_text(edited, encoding="utf-8", newline="\n")


# --- the rows, changed first ---------------------------------------------------------


def test_a_plan_that_changes_a_deadline_shows_that_models_row_first_with_its_new_cron(
    tmp_path, monkeypatch
):
    pin_clock(monkeypatch)
    root = repo(tmp_path, {"a_stg": "select 1 as id\n", "z_mart": "select 1 as id\n"})
    both = {"a_stg": {"loaded_at": WEEKDAY_DEADLINE}}
    both["z_mart"] = {"loaded_at": WEEKDAY_DEADLINE}
    apply(root, plan(root, yml(schema(both))).plan_id)
    later = {**both, "z_mart": {"loaded_at": {**WEEKDAY_DEADLINE, "deadline": "08:00"}}}
    rows = plan(root, yml(schema(later))).data()["orchestration"]["entries"]
    first = rows[0]
    assert (first["model"], first["status"], first["cron"]) == (
        "z_mart",
        "changed",
        "0 6 * * 1-5",
    )
    assert [r.get("model") for r in rows[1:]] == ["a_stg"]


def test_with_nothing_changed_the_rows_stay_in_name_order(tmp_path, monkeypatch):
    pin_clock(monkeypatch)
    root = repo(tmp_path, {"a_stg": "select 1 as id\n", "z_mart": "select 1 as id\n"})
    both = {"a_stg": {"loaded_at": WEEKDAY_DEADLINE}}
    both["z_mart"] = {"loaded_at": WEEKDAY_DEADLINE}
    apply(root, plan(root, yml(schema(both))).plan_id)
    rows = plan(root, sql("a_stg", "select 2 as id\n")).data()["orchestration"][
        "entries"
    ]
    assert [(r["model"], r["status"]) for r in rows] == [
        ("a_stg", "unchanged"),
        ("z_mart", "unchanged"),
    ]


ROWS = [
    {"model": "b", "status": "unchanged"},
    {"model": "d", "status": "hand_edit_stands"},
    {"source": "shop.orders", "status": "unchanged"},
    {"model": "a", "status": "unchanged"},
    {"model": "e", "status": "added"},
    {"model": "c", "status": "changed"},
    {"source": "shop.items", "status": "hand_removal_stands"},
]
ORDERED = [
    ("model", "c"),
    ("model", "d"),
    ("model", "e"),
    ("source", "shop.items"),
    ("model", "a"),
    ("model", "b"),
    ("source", "shop.orders"),
]


def _keys(rows):
    return [
        ("model", r["model"]) if "model" in r else ("source", r["source"]) for r in rows
    ]


def test_changed_rows_come_first_in_one_order_whatever_order_they_were_read_in():
    orders = {tuple(_keys(view.ordered(list(p)))) for p in itertools.permutations(ROWS)}
    assert orders == {tuple(ORDERED)}


def test_unchanged_rows_alone_keep_models_before_sources_by_name():
    unchanged = [r for r in ROWS if r["status"] == "unchanged"]
    assert _keys(view.ordered(unchanged)) == [
        ("model", "a"),
        ("model", "b"),
        ("source", "shop.orders"),
    ]


_SEEDED = """
import json, sys
sys.path.insert(0, {src!r})
from exmergo_dex_core.transform.orchestration_schedule_view import ordered
names = {{"m%d" % i for i in range(40)}}
rows = [{{"model": n, "status": "changed" if int(n[1:]) % 3 else "unchanged"}}
        for n in names]
print(json.dumps([r["model"] for r in ordered(rows)]))
"""


def test_the_order_is_the_same_under_another_hash_seed(tmp_path):
    import exmergo_dex_core

    src = str(Path(exmergo_dex_core.__file__).parent.parent)
    script = tmp_path / "seeded.py"
    script.write_text(_SEEDED.format(src=src), encoding="utf-8")
    seen = set()
    for seed in ("0", "1", "4242"):
        out = subprocess.run(  # noqa: S603  (a fixed argv, no shell)
            [sys.executable, str(script)],
            env={**_env(), "PYTHONHASHSEED": seed},
            capture_output=True,
            text=True,
            check=True,
            timeout=60,
        )
        seen.add(out.stdout)
    assert len(seen) == 1


def _env() -> dict[str, str]:
    import os

    return {k: v for k, v in os.environ.items() if k != "PYTHONHASHSEED"}


# --- orphans -------------------------------------------------------------------------


CHAIN = {"stg": [], "int": [], "mart": [deadline()]}
CHAIN_EDGES = [("shop.orders", "stg"), ("stg", "int"), ("int", "mart")]


def _orphans(models, edges, edit=None, sources=None):
    g = graph(models, edges, sources or {"shop.orders": "loaded_at"})
    derivation = od.derive(g, settings())
    text = derivation.text()
    if edit is not None:
        text = edit(text)
    return view.orphans(g, derivation, load_schedule(text), path=SCHEDULE)


def test_a_fully_scheduled_project_lists_no_orphans():
    assert _orphans(CHAIN, CHAIN_EDGES) == ([], [])


def test_a_mart_hand_edited_to_downstream_with_nothing_below_is_an_orphan():
    found, warnings = _orphans(
        {"stg": [], "mart": []},
        [("shop.orders", "stg"), ("stg", "mart")],
        lambda t: _rewrite(
            t, "model", "mart", ["- model: mart", "  trigger: downstream"]
        ),
    )
    assert [(o["model"], o["reason"]) for o in found] == [
        ("mart", "no_scheduled_model_below"),
        ("stg", "no_scheduled_model_below"),
    ]
    assert found[0]["declaration"] == {"setting": "orchestration.default_schedule"}
    assert any(
        "model mart is not scheduled" in w
        and "orchestration.default_schedule" in w
        and 'cron "0 5 * * *"' in w
        for w in warnings
    )


def test_a_marts_entry_removed_by_hand_is_an_orphan_naming_its_declaration():
    found, warnings = _orphans(
        CHAIN, CHAIN_EDGES, lambda t: _rewrite(t, "model", "mart", None)
    )
    by_model = {o["model"]: o for o in found}
    assert by_model["mart"]["reason"] == "no_entry"
    assert by_model["mart"]["declaration"] == {
        "model": "mart",
        "path": "columns.loaded_at.freshness.deadline",
    }
    assert any(
        "model mart is not scheduled" in w
        and "columns.loaded_at.freshness.deadline on model mart" in w
        for w in warnings
    )


def test_a_downstream_chain_whose_scheduled_model_was_removed_names_its_declaration():
    found, warnings = _orphans(
        CHAIN, CHAIN_EDGES, lambda t: _rewrite(t, "model", "mart", None)
    )
    assert [(o["model"], o["reason"]) for o in found] == [
        ("int", "no_scheduled_model_below"),
        ("mart", "no_entry"),
        ("stg", "no_scheduled_model_below"),
    ]
    for name in ("int", "stg"):
        (record,) = (o for o in found if o["model"] == name)
        assert record["declaration"] == {
            "model": "mart",
            "path": "columns.loaded_at.freshness.deadline",
        }
    assert sum("on model mart would schedule it" in w for w in warnings) == 3


def test_a_business_lag_on_the_default_schedule_names_the_setting_not_the_lag():
    lagged = od.Declared(kind="lag", column="c", basis="business", lag_seconds=6 * 3600)
    found, warnings = _orphans(
        {"stg": [], "mart": [lagged]},
        [("shop.orders", "stg"), ("stg", "mart")],
        lambda t: _rewrite(t, "model", "mart", ["- model: mart", "  trigger: none"]),
    )
    by_model = {o["model"]: o for o in found}
    assert by_model["mart"]["declaration"] == {
        "setting": "orchestration.default_schedule"
    }
    assert by_model["stg"]["declaration"] == {
        "setting": "orchestration.default_schedule"
    }
    assert not any("freshness.max_lag" in w for w in warnings)


def test_a_trigger_set_to_none_by_hand_is_an_orphan():
    found, _ = _orphans(
        CHAIN,
        CHAIN_EDGES,
        lambda t: _rewrite(t, "model", "mart", ["- model: mart", "  trigger: none"]),
    )
    (mart,) = (o for o in found if o["model"] == "mart")
    assert (mart["reason"], mart["trigger"]) == ("trigger_none", "none")


def test_a_downstream_model_reached_two_levels_below_is_not_an_orphan():
    # stg and int run downstream of mart: reached through int, at depth two.
    found, _ = _orphans(CHAIN, CHAIN_EDGES)
    assert found == []


def test_a_source_no_trigger_reaches_is_never_an_orphan():
    found, _ = _orphans(
        CHAIN,
        CHAIN_EDGES,
        lambda t: _rewrite(
            t, "source", "shop.orders", ["- source: shop.orders", "  trigger: none"]
        ),
    )
    assert found == []
    unread, _ = _orphans(CHAIN, CHAIN_EDGES, sources={"shop.items": "loaded_at"})
    assert unread == []


def test_an_entry_naming_a_versioned_models_bare_name_reaches_its_versions():
    g = graph({"orders.v1": [], "orders.v2": []})
    derivation = od.derive(g, settings())
    text = _rewrite(
        _rewrite(derivation.text(), "model", "orders.v1", None),
        "model",
        "orders.v2",
        ["- model: orders", "  trigger: on_cron", '  cron: "0 5 * * *"', "  tz: UTC"],
    )
    found, _ = view.orphans(g, derivation, load_schedule(text), path=SCHEDULE)
    assert found == []


@pytest.mark.parametrize("bare_first", [True, False])
def test_an_explicit_version_entry_is_read_whatever_the_order_of_a_bare_one(
    bare_first,
):
    g = graph({"orders.v1": [], "orders.v2": []})
    derivation = od.derive(g, settings())
    bare = (
        '  - model: orders\n    trigger: on_cron\n    cron: "0 5 * * *"\n    tz: UTC\n'
    )
    explicit = "  - model: orders.v1\n    trigger: none\n"
    body = bare + explicit if bare_first else explicit + bare
    schedule = load_schedule("version: 1\nentries:\n" + body)
    found, _ = view.orphans(g, derivation, schedule, path=SCHEDULE)
    assert [(o["model"], o["reason"]) for o in found] == [("orders.v1", "trigger_none")]


def test_a_hand_edit_that_leaves_a_mart_unscheduled_is_listed_on_the_plan(
    tmp_path, monkeypatch
):
    pin_clock(monkeypatch)
    root = repo(
        tmp_path,
        {
            "stg_a": "select * from {{ source('shop', 'orders') }}\n",
            "mart": "select * from {{ ref('stg_a') }}\n",
        },
    )
    apply(
        root, plan(root, sql("mart", "select * from {{ ref('stg_a') }} -- 1\n")).plan_id
    )
    _hand_edit(root, "model", "mart", ["- model: mart", "  trigger: downstream"])
    result = plan(root, sql("stg_a", "select 2 as id\n"))
    report = result.data()["orchestration"]
    assert "mart" in [o["model"] for o in report["orphans"]]
    assert any("model mart is not scheduled" in w for w in result.warnings)
    # A downstream entry has no window of its own: it is not judged.
    assert not any("was not judged" in w for w in result.warnings)


def test_the_same_project_fully_scheduled_lists_no_orphans_on_the_plan(
    tmp_path, monkeypatch
):
    pin_clock(monkeypatch)
    root = repo(
        tmp_path,
        {
            "stg_a": "select * from {{ source('shop', 'orders') }}\n",
            "mart": "select * from {{ ref('stg_a') }}\n",
        },
    )
    apply(
        root, plan(root, sql("mart", "select * from {{ ref('stg_a') }} -- 1\n")).plan_id
    )
    result = plan(root, sql("stg_a", "select 2 as id\n"))
    assert result.data()["orchestration"]["orphans"] == []
    assert not any("is not scheduled" in w for w in result.warnings)


# --- a trigger outside its window ----------------------------------------------------


def _entry(lines: list[str]):
    text = "version: 1\nentries:\n" + "".join(f"  {line}\n" for line in lines)
    (found,) = load_schedule(text).entries
    return found


def _deadline_entry(cron: str, deadline_cron: str, delta: str, tz: str = ROME):
    return _entry(
        [
            "- model: m",
            "  trigger: on_cron",
            f'  cron: "{cron}"',
            f"  tz: {tz}",
            "  freshness:",
            "    kind: materialized_by",
            f'    deadline_cron: "{deadline_cron}"',
            f"    lower_bound_delta: {delta}",
        ]
    )


def _lag_entry(cron: str, window: str, tz: str = ROME):
    return _entry(
        [
            "- model: m",
            "  trigger: on_cron",
            f'  cron: "{cron}"',
            f"  tz: {tz}",
            "  freshness:",
            "    kind: materialized_within",
            f"    fail_window: {window}",
        ]
    )


def _misses(entry) -> list[str]:
    """Every day of the coming year the entry misses its window, not only the
    first, read by judging from just after each miss."""

    from zoneinfo import ZoneInfo

    zone = ZoneInfo(entry.tz or "UTC")
    days: list[str] = []
    at = NOW
    limit = NOW + timedelta(days=366)
    while (missed := view.judge(entry, at)) is not None:
        day = datetime.fromisoformat(missed["day"])
        if day.replace(tzinfo=UTC) > limit:
            break
        days.append(missed["day"])
        # The next local midnight, so the day after a miss is judged too.
        at = (day + timedelta(days=1)).replace(tzinfo=zone)
    return days


def test_a_trigger_outside_its_deadline_window_every_day_is_found_on_the_first():
    missed = view.judge(_deadline_entry("30 7 * * *", "0 7 * * *", "2h"), NOW)
    assert missed is not None
    assert (missed["policy"], missed["day"]) == ("materialized_by", "2027-01-11")
    assert "no trigger tick in the 2h before the deadline at 07:00" in missed["detail"]


def test_the_same_trigger_inside_its_window_is_not():
    assert view.judge(_deadline_entry("0 5 * * *", "0 7 * * *", "2h"), NOW) is None


def test_a_window_shortened_by_hand_is_missed_on_the_fall_back_day_only():
    # 01:30 to 03:30 in Rome: 1h on 2027-03-28 (inside), 3h on 2027-10-31.
    entry = _deadline_entry("30 1 * * *", "30 3 * * *", "2h")
    assert _misses(entry) == ["2027-10-31"]
    derived_delta = _deadline_entry("30 1 * * *", "30 3 * * *", "3h")
    assert view.judge(derived_delta, NOW) is None


def test_a_trigger_the_clocks_skip_lands_on_the_deadline_on_the_spring_day_only():
    # 02:30 does not exist on 2027-03-28: Dagster ticks at 03:00, the deadline
    # itself, which is too late; every other day it is 30 minutes before.
    entry = _deadline_entry("30 2 * * *", "0 3 * * *", "1h")
    assert _misses(entry) == ["2027-03-28"]
    earlier = _deadline_entry("30 1 * * *", "0 3 * * *", "3h")
    assert view.judge(earlier, NOW) is None


def test_a_monthly_deadline_reads_its_triggers_back_its_whole_window():
    # A trigger on the 1st inside a 20-day window before the 15th: met, from
    # 2027-01-10 (past an eight-day lookback) as from 2027-01-08.
    met = _deadline_entry("0 0 1 * *", "0 7 15 * *", "20d", tz="UTC")
    assert view.judge(met, NOW) is None
    assert view.judge(met, datetime(2027, 1, 8, tzinfo=UTC)) is None
    # Before the 25th, the 1st is 24 days back: missed.
    missed = view.judge(
        _deadline_entry("0 0 1 * *", "0 7 25 * *", "20d", tz="UTC"), NOW
    )
    assert missed is not None and missed["day"] == "2027-01-25"


def test_a_lower_bound_longer_than_the_year_is_not_judged_never_a_false_miss():
    answer = view.judge(
        _deadline_entry("0 0 1 1 *", "0 7 15 1 *", "400d", tz="UTC"), NOW
    )
    assert answer is not None
    assert "lower_bound_delta of 400d is longer than the year" in answer["not_judged"]


def test_a_lead_crossing_midnight_with_unshifted_weekdays_misses_mondays():
    unshifted = _deadline_entry("0 23 * * 1-5", "0 1 * * 1-5", "2h")
    missed = view.judge(unshifted, NOW)
    assert missed is not None
    assert datetime.fromisoformat(missed["day"]).weekday() == 0  # a Monday
    shifted = _deadline_entry("0 23 * * 0-4", "0 1 * * 1-5", "2h")
    assert view.judge(shifted, NOW) is None


def test_lord_howes_thirty_minute_shift_is_missed_on_its_fall_back_day():
    tz = "Australia/Lord_Howe"
    short = _deadline_entry("0 1 * * *", "0 3 * * *", "2h", tz=tz)
    assert _misses(short) == ["2027-04-04"]
    derived = _deadline_entry("0 1 * * *", "0 3 * * *", "150m", tz=tz)
    assert view.judge(derived, NOW) is None


def test_in_utc_a_trigger_after_its_deadline_misses_every_day_and_one_before_never():
    assert view.judge(_deadline_entry("0 8 * * *", "0 7 * * *", "2h", "UTC"), NOW)
    assert (
        view.judge(_deadline_entry("30 5 * * *", "0 7 * * *", "2h", "UTC"), NOW) is None
    )


def test_a_lag_cadence_whose_gap_passes_the_lag_only_on_the_fall_back_day():
    six = _lag_entry("0 */6 * * *", "6h")
    assert _misses(six) == ["2027-10-31"]
    missed = view.judge(six, NOW)
    assert missed is not None and "7h between two ticks" in missed["detail"]
    assert view.judge(_lag_entry("0 */3 * * *", "6h"), NOW) is None


def test_a_minute_cadence_keeps_both_passes_of_the_repeated_hour():
    assert view.judge(_lag_entry("*/15 * * * *", "20m"), NOW) is None


def test_a_cron_that_never_ticks_misses_its_lag():
    missed = view.judge(_lag_entry("0 0 30 2 *", "1d"), NOW)
    assert missed is not None and "does not tick" in missed["detail"]


def test_the_day_after_a_miss_is_judged_too():
    # Missed every day: the walker must find 2027-01-12 right after 01-11.
    entry = _deadline_entry("30 7 * * *", "0 7 * * *", "2h")
    assert _misses(entry)[:3] == ["2027-01-11", "2027-01-12", "2027-01-13"]


def test_a_minute_cron_against_long_and_short_windows_is_judged_quickly():
    import time

    began = time.monotonic()
    for window in ("366d", "367d", "10000d", "1000000d"):
        assert view.judge(_lag_entry("* * * * *", window), NOW) is None
    assert time.monotonic() - began < 0.5

    # A short window that holds all year still judges cleanly.
    assert view.judge(_lag_entry("* * * * *", "2h", tz=ROME), NOW) is None

    # A cron that never ticks with an extreme window never overflows date.min.
    never_start = time.monotonic()
    never = view.judge(_lag_entry("0 0 30 2 *", "1000000d", tz="UTC"), NOW)
    assert never is not None and "does not tick" in never["detail"]
    assert time.monotonic() - never_start < 0.5


def test_the_last_run_is_the_latest_one_before_now():
    # 13:00 in Rome: the last run is 12:00, not 01:00, so the next one, at
    # 01:00, comes inside 13 hours.
    entry = _lag_entry("0 1,12 * * *", "13h", tz=ROME)
    assert view.judge(entry, datetime(2027, 1, 13, 12, tzinfo=UTC)) is None


def test_the_last_run_can_fall_on_a_day_the_clocks_change():
    # Sunday 2026-10-25, the day the clocks go back in Rome.
    entry = _lag_entry("0 12 * * 0", "8d", tz=ROME)
    assert view.judge(entry, datetime(2026, 10, 26, tzinfo=UTC)) is None


def test_a_leap_day_cron_against_a_two_year_window_is_judged():
    # The 2024-02-29 run expires on 2026-02-28, within the year from
    # 2025-03-01: the judge finds the miss instead of skipping it (#1851).
    entry = _lag_entry("0 0 29 2 *", "730d", tz="UTC")
    schedule = SimpleNamespace(models=lambda: [entry])
    found, warnings = view.outside_window(
        schedule,
        [{"kind": "model", "name": "m", "reason": "edited"}],
        od.Derivation(entries=[]),
        path=SCHEDULE,
        now=datetime(2025, 3, 1, tzinfo=UTC),
    )
    assert [d["day"] for d in found] == ["2026-02-28"]
    assert not any("was not judged" in w for w in warnings)

    # From 2024-03-01 the 2024-02-29 run's 730d window passes on 2026-02-28,
    # after the coming year ends on 2025-03-02: no miss within the year.
    after_year_found, after_year_warnings = view.outside_window(
        schedule,
        [{"kind": "model", "name": "m", "reason": "edited"}],
        od.Derivation(entries=[]),
        path=SCHEDULE,
        now=datetime(2024, 3, 1, tzinfo=UTC),
    )
    assert after_year_found == []
    assert after_year_warnings == []

    # A window wider than the four-year leap gap never misses.
    assert (
        view.judge(
            _lag_entry("0 0 29 2 *", "1500d", tz="UTC"),
            datetime(2025, 3, 1, tzinfo=UTC),
        )
        is None
    )

    # Against 366d from 2025-03-01 the 2024-02-29 run still expires on
    # 2025-03-01 itself.
    inside = _lag_entry("0 0 29 2 *", "366d", tz="UTC")
    judged, said = view.outside_window(
        SimpleNamespace(models=lambda: [inside]),
        [{"kind": "model", "name": "m", "reason": "edited"}],
        od.Derivation(entries=[]),
        path=SCHEDULE,
        now=datetime(2025, 3, 1, tzinfo=UTC),
    )
    assert [d["day"] for d in judged] == ["2025-03-01"]
    assert not any("was not judged" in w for w in said)


def test_an_entry_the_judge_cannot_read_is_warned_about_never_a_refusal(
    monkeypatch,
):
    def broken(*_args):
        raise OverflowError("date value out of range")

    monkeypatch.setattr(view, "judge", broken)
    entry = _lag_entry("0 */6 * * *", "6h")
    schedule = SimpleNamespace(models=lambda: [entry])
    found, warnings = view.outside_window(
        schedule,
        [{"kind": "model", "name": "m", "reason": "edited"}],
        od.Derivation(entries=[]),
        path=SCHEDULE,
        now=NOW,
    )
    assert found == []
    assert any("was not judged" in w and "OverflowError" in w for w in warnings)


@pytest.mark.parametrize(
    "lines",
    [
        ["- model: m", "  trigger: downstream"],
        ["- model: m", "  trigger: none"],
        ["- model: m", "  trigger: on_cron", '  cron: "0 5 * * *"', "  tz: UTC"],
    ],
    ids=["downstream", "none", "no_policy"],
)
def test_a_hand_kept_entry_with_no_trigger_or_policy_is_neither_judged_nor_warned(
    lines,
):
    schedule = SimpleNamespace(models=lambda: [_entry(lines)])
    found, warnings = view.outside_window(
        schedule,
        [{"kind": "model", "name": "m", "reason": "edited"}],
        od.Derivation(entries=[]),
        path=SCHEDULE,
        now=NOW,
    )
    assert (found, warnings) == ([], [])


def test_a_cron_that_ticks_once_a_year_misses_a_one_day_window():
    missed = view.judge(_lag_entry("0 0 1 1 *", "1d", tz="UTC"), NOW)
    assert missed is not None
    assert missed["day"] == "2027-01-11"  # the day after the plan
    assert view.judge(_lag_entry("0 0 * * *", "1d", tz="UTC"), NOW) is None


def test_a_gap_past_the_window_is_dated_the_day_it_passes():
    # Ticks on 1 February: the next is a year on, past a 300-day window.
    missed = view.judge(_lag_entry("0 0 1 2 *", "300d", tz="UTC"), NOW)
    assert missed is not None
    assert missed["day"] == "2027-11-28"  # 2027-02-01 plus 300 days
    assert view.judge(_lag_entry("0 0 1 2 *", "366d", tz="UTC"), NOW) is None


def test_a_window_that_passes_after_the_year_is_no_miss_within_it():
    # From 2027-01-10 the year ends 2028-01-11. Against 365d, the gap after
    # 2028-01-01 (to 2029-01-01, 366 days) passes on 2028-12-31: no miss.
    late = _lag_entry("0 0 1 1 *", "365d", tz="UTC")
    assert view.judge(late, NOW) is None
    # Against 300d the gap after 2027-01-01 passes on 2027-10-28, within it.
    early = view.judge(_lag_entry("0 0 1 1 *", "300d", tz="UTC"), NOW)
    assert early is not None and early["day"] == "2027-10-28"


def test_a_window_that_passes_exactly_at_the_year_end_is_no_miss():
    # From 2027-10-01 the year ends 2028-10-01, 215 days after the only leap-day
    # tick at 2028-02-29. A 215d window passes exactly at that edge, so it is no
    # miss within the year; a 214d one passes a day earlier, on 2028-09-30.
    start = datetime(2027, 10, 1, tzinfo=UTC)
    assert view.judge(_lag_entry("0 0 29 2 *", "215d", tz="UTC"), start) is None
    shorter = view.judge(_lag_entry("0 0 29 2 *", "214d", tz="UTC"), start)
    assert shorter is not None and shorter["day"] == "2028-09-30"


def test_a_between_ticks_window_that_passes_at_the_year_end_is_no_miss():
    # From 2027-12-31 the 366-day gap reaches the 2029-01-01 tick, so the
    # 365-day window ends 2028-12-31, exactly at the horizon: no miss.
    start = datetime(2027, 12, 31, tzinfo=UTC)
    assert view.judge(_lag_entry("0 0 1 1 *", "365d", tz="UTC"), start) is None


def test_a_gap_after_the_last_tick_that_passes_after_the_year_is_no_miss():
    # From 2027-03-10 the year's one 29 February tick is 2028-02-29, 356 days
    # on; against 365d its window passes on 2029-02-28, after the year ends on
    # 2028-03-11. Against 1d from 2028-02-28 it passes within the year
    # (test_a_gap_after_the_years_last_tick_is_judged).
    spring = datetime(2027, 3, 10, tzinfo=UTC)
    assert view.judge(_lag_entry("0 0 29 2 *", "365d", tz="UTC"), spring) is None


def test_a_gap_after_the_years_last_tick_is_judged():
    # 29 February ticks once in four years: from 2028-02-28, the one tick in
    # the year has no successor within a day.
    eve = datetime(2028, 2, 28, 12, tzinfo=UTC)
    missed = view.judge(_lag_entry("0 0 29 2 *", "1d", tz="UTC"), eve)
    assert missed is not None
    assert missed["day"] == "2028-03-01"
    assert "no tick in the 1d after" in missed["detail"]
    daily = _lag_entry("0 0 * * *", "1d", tz="UTC")
    assert view.judge(daily, eve) is None


@pytest.mark.parametrize(
    ("declared", "tz"),
    [
        (deadline("07:00"), ROME),
        (deadline("03:30", days=None), ROME),
        (deadline("01:00"), ROME),
        (deadline("03:00", tz="Australia/Lord_Howe", days=None), None),
        (deadline("07:00", tz="UTC", days=None), None),
        (
            od.Declared(kind="lag", column="c", basis="capture", lag_seconds=6 * 3600),
            ROME,
        ),
        (
            od.Declared(kind="lag", column="c", basis="capture", lag_seconds=25 * 3600),
            ROME,
        ),
        (
            od.Declared(kind="lag", column="c", basis="capture", lag_seconds=3 * 3600),
            "UTC",
        ),
    ],
)
def test_the_judge_finds_every_derived_trigger_inside_its_window(declared, tz):
    derivation = od.derive(graph({"m": [declared]}), settings(default_tz=tz or "UTC"))
    (entry,) = load_schedule(derivation.text()).entries
    assert view.judge(entry, NOW) is None


def _utc(*parts: int) -> datetime:
    return datetime(*parts, tzinfo=UTC)


def test_a_time_the_clocks_skip_ticks_after_the_gap_and_a_repeated_one_at_the_second():
    spring = list(view.ticks("30 2 * * *", ROME, _utc(2027, 3, 27), _utc(2027, 3, 29)))
    assert spring == [_utc(2027, 3, 27, 1, 30), _utc(2027, 3, 28, 1, 0)]
    fall = list(view.ticks("30 2 * * *", ROME, _utc(2027, 10, 31), _utc(2027, 11, 1)))
    assert fall == [_utc(2027, 10, 31, 1, 30)]


def test_a_cron_that_ticks_every_hour_however_written_ticks_both_passes():
    window = (_utc(2027, 10, 30, 22), _utc(2027, 10, 31, 23))
    every = list(view.ticks("0 * * * *", ROME, *window))
    assert len(every) == 26  # 2027-10-31 holds 25 hours in Rome
    for cron in ("0 0-23 * * *", "0 */1 * * *"):
        assert list(view.ticks(cron, ROME, *window)) == every
    assert view.judge(_lag_entry("0 0-23 * * *", "1h"), NOW) is None


def test_a_stepped_day_of_the_month_is_restricted_and_read_with_the_weekday():
    days = {
        t.date().day
        for t in view.ticks("0 12 */2 * 1", "UTC", _utc(2027, 2, 1), _utc(2027, 2, 28))
    }
    # Every odd day, or a Monday (the 1st, 8th, 15th, 22nd).
    assert days == set(range(1, 28, 2)) | {8, 22}


def test_a_cron_restricting_both_days_ticks_on_either():
    days = {
        t.date().isoformat()
        for t in view.ticks("0 12 1 * 1", "UTC", _utc(2027, 2, 1), _utc(2027, 2, 16))
    }
    # The 1st (a Monday), and every Monday: either matches.
    assert days == {"2027-02-01", "2027-02-08", "2027-02-15"}
    only = {
        t.date().isoformat()
        for t in view.ticks("0 12 1 * *", "UTC", _utc(2027, 2, 1), _utc(2027, 2, 16))
    }
    assert only == {"2027-02-01"}


def test_a_range_ticks_on_every_day_it_spans():
    # 2027-02-01 is a Monday: Monday to Friday is five ticks, never one.
    week = (_utc(2027, 2, 1), _utc(2027, 2, 8))
    days = [t.day for t in view.ticks("0 5 * * 1-5", "UTC", *week)]
    assert days == [1, 2, 3, 4, 5]
    assert [t.day for t in view.ticks("0 5 1-3 * *", "UTC", *week)] == [1, 2, 3]


def test_names_and_a_sunday_written_seven_read_as_numbers():
    window = (_utc(2027, 2, 1), _utc(2027, 2, 15))
    assert list(view.ticks("0 5 * FEB MON-FRI", "UTC", *window)) == list(
        view.ticks("0 5 * 2 1-5", "UTC", *window)
    )
    assert list(view.ticks("0 5 * * 7", "UTC", *window)) == list(
        view.ticks("0 5 * * 0", "UTC", *window)
    )
    assert len(list(view.ticks("0 5 * * 7", "UTC", *window))) == 2


def _window_plan(tmp_path, monkeypatch, edit: str | None):
    pin_clock(monkeypatch)
    root = repo(tmp_path, {"stg_a": "select 1 as id\n", "stg_b": "select 1 as id\n"})
    declared = schema({"stg_a": {"loaded_at": WEEKDAY_DEADLINE}})
    apply(root, plan(root, yml(declared)).plan_id)
    if edit is not None:
        text = schedule_text(root).replace('cron: "0 5 * * 1-5"', edit, 1)
        (root / SCHEDULE).write_text(text, encoding="utf-8", newline="\n")
    return plan(root, sql("stg_b", "select 2 as id\n"))


def test_a_hand_edit_moving_a_trigger_past_its_deadline_window_is_a_divergence(
    tmp_path, monkeypatch
):
    result = _window_plan(tmp_path, monkeypatch, 'cron: "30 7 * * 1-5"')
    divergences = result.data()["orchestration"]["divergences"]
    (late,) = (d for d in divergences if d["reason"] == "outside_window")
    assert (late["kind"], late["name"], late["policy"]) == (
        "model",
        "stg_a",
        "materialized_by",
    )
    assert late["derived"]["cron"] == "0 5 * * 1-5"
    assert any(d["reason"] == "edited" for d in divergences)
    assert any("ticks outside its materialized_by window" in w for w in result.warnings)


def test_the_derived_trigger_is_not(tmp_path, monkeypatch):
    result = _window_plan(tmp_path, monkeypatch, None)
    assert result.data()["orchestration"]["divergences"] == []


def test_a_hand_edit_inside_the_window_is_an_edit_and_not_outside_it(
    tmp_path, monkeypatch
):
    result = _window_plan(tmp_path, monkeypatch, 'cron: "15 5 * * 1-5"')
    reasons = [d["reason"] for d in result.data()["orchestration"]["divergences"]]
    assert reasons == ["edited"]


def test_an_entry_dex_wrote_is_not_judged_even_where_its_window_is_missed(
    tmp_path, monkeypatch
):
    # A business lag with nothing below runs on the daily default schedule,
    # and fails at twice the lag: a 6h lag is missed every day, as the
    # derivation's own note says. It is Dex's, so it is no divergence.
    pin_clock(monkeypatch)
    root = repo(tmp_path, {"stg_a": "select 1 as id\n", "stg_b": "select 1 as id\n"})
    lagged = {"max_lag": "6h", "basis": "business"}
    apply(root, plan(root, yml(schema({"stg_a": {"loaded_at": lagged}}))).plan_id)
    (entry,) = (
        e for e in load_schedule(schedule_text(root)).entries if e.name == "stg_a"
    )
    assert view.judge(entry, NOW) is not None
    result = plan(root, sql("stg_b", "select 2 as id\n"))
    assert result.data()["orchestration"]["divergences"] == []


# --- the probe price -----------------------------------------------------------------


class _Adapter:
    """A connector whose catalog knows ``sizes`` (identifier to ``(bytes,
    object_type)``) and prices a statement at its summed bytes."""

    def __init__(
        self,
        sizes: dict,
        *,
        name: str = "bigquery",
        paradigm: Paradigm = Paradigm.BYTES_SCANNED,
        billed: bool = False,
    ) -> None:
        self.sizes = sizes
        self.name = name
        self.paradigm = paradigm
        self.billed = billed
        self.asked: list[str] = []

    def catalog_meta(self, identifier: str) -> ObjectMeta:
        self.asked.append(identifier)
        if identifier not in self.sizes:
            raise LookupError(identifier)
        size, kind = self.sizes[identifier]
        return ObjectMeta(
            identifier=identifier,
            object_type=kind,
            schema=identifier.split(".")[-2],
            name=identifier.split(".")[-1],
            row_count=None,
            byte_size=size,
            column_count=1,
        )

    def size_estimate(self, byte_sizes) -> float:
        return float(sum(byte_sizes))

    def catalog_read_billed(self) -> bool:
        return self.billed


def _engine(connector: str = "bigquery", interval: str = "15m", **target):
    config = DexConfig(
        connector=connector,
        orchestration={
            "vendor": "dagster",
            "observation": {"minimum_interval": interval},
        },
        **{connector: target},
    )
    return SimpleNamespace(config=config, connector=None)


def _observed(**rungs: str) -> list:
    """The ``observation`` entries of a schedule naming each source's rung."""

    lines = []
    for name, rung in rungs.items():
        lines += [
            f"  - source: {name}",
            "    trigger: observation",
            f"    probe: {{rung: {rung}, column: loaded_at}}",
        ]
    return list(
        load_schedule("version: 1\nentries:\n" + "\n".join(lines) + "\n").sources()
    )


RELATIONS = {"shop.orders": "proj.raw.orders", "shop.items": "proj.raw.items"}


def _price(engine, observed, adapter=None, relations=RELATIONS, factory=None):
    report: dict = {
        "entries": [{"source": e.name, "trigger": "observation"} for e in observed]
    }

    def never():
        raise AssertionError("opened a connection")

    warnings = probe_cost.price(
        engine,
        report,
        observed,
        relations,
        adapter_factory=factory
        or ((lambda: adapter) if adapter is not None else never),
    )
    return report, warnings


def _costs(report) -> dict:
    return {row["source"]: row["cost"] for row in report["entries"] if "cost" in row}


def test_with_prod_unset_every_probe_is_unknown_and_the_day_is_not_complete():
    report, warnings = _price(
        _engine("bigquery", project="proj"), _observed(**{"shop.orders": "metadata"})
    )
    assert {r["reason"] for r in _costs(report).values()} == {"prod_unset"}
    assert report["probe_cost"]["per_day"]["complete"] is False
    assert any("set bigquery.prod" in w for w in warnings)


def test_with_prod_set_each_probe_is_estimated_and_the_day_is_complete():
    adapter = _Adapter({"proj.raw.items": (5 * 1024**2, "table")})
    report, warnings = _price(
        _engine("bigquery", project="proj", prod="analytics"),
        _observed(**{"shop.orders": "metadata", "shop.items": "scan"}),
        adapter,
    )
    costs = _costs(report)
    assert {c["status"] for c in costs.values()} == {"estimated"}
    per_day = report["probe_cost"]["per_day"]
    assert per_day["complete"] is True
    assert per_day["estimate"] == 96 * 5 * 1024**2
    assert warnings == []


def test_a_metadata_probe_on_a_connector_with_free_metadata_adds_zero():
    report, _ = _price(
        _engine("bigquery", project="proj", prod="analytics"),
        _observed(**{"shop.orders": "metadata"}),
    )
    assert _costs(report)["shop.orders"]["per_tick"] == 0.0
    assert report["probe_cost"]["per_day"]["estimate"] == 0.0


def test_on_redshift_serverless_the_same_probe_is_priced_without_a_connection():
    report, _ = _price(
        _engine("redshift", prod="analytics", workgroup="wg"),
        _observed(**{"shop.orders": "metadata"}),
    )
    cost = _costs(report)["shop.orders"]
    assert (cost["status"], cost["per_tick"], cost["unit"]) == (
        "estimated",
        60.0,
        "seconds",
    )
    assert report["probe_cost"]["per_day"]["estimate"] == 60.0 * 96


def test_on_a_provisioned_redshift_cluster_the_metadata_probe_is_free(monkeypatch):
    monkeypatch.delenv("REDSHIFT_HOST", raising=False)
    report, _ = _price(
        _engine(
            "redshift",
            prod="analytics",
            host="c.abc.us-east-1.redshift.amazonaws.com",
            dbname="d",
        ),
        _observed(**{"shop.orders": "metadata"}),
    )
    assert _costs(report)["shop.orders"]["per_tick"] == 0.0


def test_a_redshift_deployment_that_cannot_be_told_is_unknown_never_zero(
    monkeypatch,
):
    for name in ("REDSHIFT_HOST", "REDSHIFT_WORKGROUP", "PGHOST"):
        monkeypatch.delenv(name, raising=False)
    report, _ = _price(
        _engine("redshift", prod="analytics"),
        _observed(**{"shop.orders": "metadata"}),
        relations={"shop.orders": "d.raw.orders"},
    )
    cost = _costs(report)["shop.orders"]
    assert (cost["status"], cost["reason"]) == ("unknown", "rung_cost_unknown")
    assert report["probe_cost"]["per_day"]["complete"] is False


def test_a_redshift_connection_a_host_supplies_prices_no_probe():
    engine = _engine(
        "redshift",
        prod="analytics",
        host="c.abc.us-east-1.redshift.amazonaws.com",
        dbname="d",
    )
    engine.connection = object()
    report, warnings = _price(
        engine,
        _observed(**{"shop.orders": "metadata", "shop.items": "scan"}),
        relations={"shop.orders": "d.raw.orders", "shop.items": "d.raw.items"},
    )
    costs = _costs(report)
    assert (costs["shop.orders"]["status"], costs["shop.orders"]["reason"]) == (
        "unknown",
        "rung_cost_unknown",
    )
    assert "host supplies" in costs["shop.orders"]["detail"]
    assert costs["shop.items"]["reason"] == "metadata_read_billed"
    assert report["probe_cost"]["per_day"]["complete"] is False
    assert any("is partial" in w for w in warnings)


def test_a_connector_that_declares_no_metadata_cost_is_unknown_never_zero():
    report, _ = _price(
        _engine("snowflake", prod="DB.ANALYTICS"),
        _observed(**{"shop.orders": "metadata"}),
        relations={"shop.orders": "DB.RAW.ORDERS"},
    )
    cost = _costs(report)["shop.orders"]
    assert (cost["status"], cost["reason"]) == ("unknown", "rung_cost_unknown")
    assert "per_tick" not in cost


@pytest.mark.parametrize(
    "connector",
    ["duckdb", "bigquery", "redshift"],
)
def test_each_declaring_adapter_declares_its_metadata_cost_on_its_class(connector):
    declared = adapter_declarations(connector).metadata_probe_estimate
    assert callable(declared)
    assert declared(serverless=False) == 0.0


@pytest.mark.parametrize(
    "connector",
    ["snowflake", "postgres", "databricks", "clickhouse", "trino", "motherduck"],
)
def test_every_other_adapter_declares_nothing(connector):
    assert adapter_declarations(connector).metadata_probe_estimate is None


def _beside(reason_case):
    """An estimated ``shop.orders`` scan beside ``shop.items``, set up to reach
    one unknown reason."""

    sizes = {"proj.raw.orders": (1024, "table"), **reason_case.get("sizes", {})}
    adapter = _Adapter(sizes, billed=reason_case.get("billed", False))
    engine = _engine(
        "bigquery", project="proj", prod="analytics", **reason_case.get("target", {})
    )
    relations = {**RELATIONS, **reason_case.get("relations", {})}
    observed = _observed(
        **{"shop.orders": "scan", "shop.items": reason_case.get("rung", "scan")}
    )
    return _price(engine, observed, adapter, relations, reason_case.get("factory"))


@pytest.mark.parametrize(
    ("case", "reason"),
    [
        ({}, "relation_not_found"),
        ({"relations": {"shop.items": None}}, "relation_not_found"),
        ({"sizes": {"proj.raw.items": (None, "view")}}, "no_size_in_metadata"),
        ({"rung": "pruned"}, "rung_cost_unknown"),
    ],
)
def test_each_unknown_reason_beside_an_estimated_probe(case, reason):
    report, warnings = _beside(case)
    costs = _costs(report)
    assert costs["shop.orders"]["status"] == "estimated"
    assert (costs["shop.items"]["status"], costs["shop.items"]["reason"]) == (
        "unknown",
        reason,
    )
    per_day = report["probe_cost"]["per_day"]
    assert (per_day["complete"], per_day["estimated"], per_day["unknown"]) == (
        False,
        1,
        1,
    )
    assert per_day["estimate"] == 1024 * 96
    (partial,) = (w for w in warnings if "is partial" in w)
    assert "probe_cost.sources[].reason" in partial
    (items,) = (
        s for s in report["probe_cost"]["sources"] if s["source"] == "shop.items"
    )
    assert items["reason"] == reason


class _NoEstimate(_Adapter):
    size_estimate = None


class _FailingEstimate(_Adapter):
    def size_estimate(self, byte_sizes) -> float:
        raise ArithmeticError("a warehouse's own words")


@pytest.mark.parametrize(
    ("cls", "reason"),
    [(_NoEstimate, "no_size_estimator"), (_FailingEstimate, "estimate_failed")],
)
def test_a_size_the_connector_cannot_price_is_unknown_and_never_relays_its_words(
    cls, reason
):
    report, _ = _price(
        _engine("bigquery", project="proj", prod="analytics"),
        _observed(**{"shop.orders": "scan"}),
        cls({"proj.raw.orders": (10, "table")}),
    )
    cost = _costs(report)["shop.orders"]
    assert (cost["status"], cost["reason"]) == ("unknown", reason)
    assert "own words" not in cost["detail"]


def test_a_relation_whose_statement_does_not_build_is_unknown_beside_one_that_does(
    monkeypatch: pytest.MonkeyPatch,
):
    # Each part is quoted, so even a table named `from` builds; a statement that
    # does not build is stood in for by a builder that refuses that one.
    from exmergo_dex_core import orchestration_probe

    built = orchestration_probe.probe_read

    def refusing(rung: str, relation: str, *args: Any, **kwargs: Any) -> Any:
        if relation.endswith(".from"):
            raise ValueError("no statement for this relation")
        return built(rung, relation, *args, **kwargs)

    monkeypatch.setattr(orchestration_probe, "probe_read", refusing)
    adapter = _Adapter({"d.raw.orders": (10, "table")}, name="postgres")
    report, _ = _price(
        _engine("postgres", prod="analytics"),
        _observed(**{"shop.orders": "scan", "shop.items": "scan"}),
        adapter,
        {"shop.orders": "d.raw.orders", "shop.items": "d.raw.from"},
    )
    costs = _costs(report)
    assert costs["shop.orders"]["status"] == "estimated"
    assert (costs["shop.items"]["status"], costs["shop.items"]["reason"]) == (
        "unknown",
        "relation_unnamed",
    )


def test_with_no_source_observed_the_day_costs_nothing_and_is_complete():
    report: dict = {"entries": []}
    assert probe_cost.price(_engine("bigquery", project="proj"), report, [], {}) == []
    per_day = report["probe_cost"]["per_day"]
    assert (per_day["sources"], per_day["estimate"], per_day["complete"]) == (
        0,
        0.0,
        True,
    )


def test_the_basis_names_the_paradigm_of_the_configured_deployment():
    report, _ = _price(
        _engine("clickhouse", deployment="cloud"),
        _observed(**{"shop.orders": "metadata"}),
    )
    assert report["probe_cost"]["basis"]["paradigm"] == "compute_time"
    assert report["probe_cost"]["basis"]["unit"] == "seconds"


def test_a_source_outside_the_allowlist_is_never_read_and_one_inside_is():
    adapter = _Adapter(
        {"proj.raw.orders": (1, "table"), "proj.other.items": (1, "table")}
    )
    report, _ = _price(
        _engine("bigquery", project="proj", prod="analytics", datasets=["raw"]),
        _observed(**{"shop.orders": "scan", "shop.items": "scan"}),
        adapter,
        {"shop.orders": "proj.raw.orders", "shop.items": "proj.other.items"},
    )
    costs = _costs(report)
    assert costs["shop.items"]["reason"] == "outside_allowlist"
    assert costs["shop.orders"]["status"] == "estimated"
    assert adapter.asked == ["proj.raw.orders"]


def test_a_catalog_read_that_bills_is_not_made_and_one_that_does_not_is():
    billed = _Adapter({"proj.raw.orders": (1, "table")}, billed=True)
    report, _ = _price(
        _engine("bigquery", project="proj", prod="analytics"),
        _observed(**{"shop.orders": "scan"}),
        billed,
    )
    assert _costs(report)["shop.orders"]["reason"] == "metadata_read_billed"
    assert billed.asked == []
    free = _Adapter({"proj.raw.orders": (1, "table")})
    report, _ = _price(
        _engine("bigquery", project="proj", prod="analytics"),
        _observed(**{"shop.orders": "scan"}),
        free,
    )
    assert _costs(report)["shop.orders"]["status"] == "estimated"


def test_on_redshift_serverless_a_scan_is_unknown_and_no_connection_opens():
    report, _ = _price(
        _engine("redshift", prod="analytics", workgroup="wg"),
        _observed(**{"shop.orders": "scan"}),
        relations={"shop.orders": "d.raw.orders"},
    )
    assert _costs(report)["shop.orders"]["reason"] == "metadata_read_billed"


def test_with_no_connection_a_scan_is_unknown_and_a_metadata_probe_is_still_priced():
    def broken():
        raise ConnectionError("no route")

    report, _ = _price(
        _engine("bigquery", project="proj", prod="analytics"),
        _observed(**{"shop.orders": "scan", "shop.items": "metadata"}),
        factory=broken,
    )
    costs = _costs(report)
    assert costs["shop.orders"]["reason"] == "connection_unavailable"
    assert "no route" not in costs["shop.orders"]["detail"]
    assert costs["shop.items"]["status"] == "estimated"


@pytest.mark.parametrize(
    ("interval", "ticks"),
    [("15m", 96), ("1m", 1440), ("7m", 206), ("1d", 1), ("2d", 1)],
)
def test_the_day_counts_the_most_ticks_it_holds_at_the_interval(interval, ticks):
    adapter = _Adapter({"proj.raw.orders": (10, "table")})
    report, _ = _price(
        _engine("bigquery", interval=interval, project="proj", prod="analytics"),
        _observed(**{"shop.orders": "scan"}),
        adapter,
    )
    per_day = report["probe_cost"]["per_day"]
    assert (per_day["ticks"], per_day["estimate"]) == (ticks, 10.0 * ticks)
    assert (
        probe_cost.ticks_per_day(report["probe_cost"]["minimum_interval_seconds"])
        == ticks
    )


def test_probes_priced_in_two_units_are_not_summed_into_one_figure(monkeypatch):
    adapter = _Adapter(
        {"proj.raw.orders": (10, "table")}, paradigm=Paradigm.COMPUTE_TIME
    )
    report, warnings = _price(
        _engine("bigquery", project="proj", prod="analytics"),
        _observed(**{"shop.orders": "scan", "shop.items": "metadata"}),
        adapter,
    )
    per_day = report["probe_cost"]["per_day"]
    assert per_day["estimate"] is None
    assert per_day["by_unit"] == {"bytes": 0.0, "seconds": 960.0}
    assert any("more than one unit" in w for w in warnings)
    one = _Adapter({"proj.raw.orders": (10, "table")})
    report, _ = _price(
        _engine("bigquery", project="proj", prod="analytics"),
        _observed(**{"shop.orders": "scan", "shop.items": "metadata"}),
        one,
    )
    assert report["probe_cost"]["per_day"]["estimate"] == 960.0
    assert "by_unit" not in report["probe_cost"]["per_day"]


def test_the_basis_block_names_prod_the_paradigm_the_unit_and_when_it_was_read():
    adapter = _Adapter({"proj.raw.orders": (10, "table")})
    report, _ = _price(
        _engine("bigquery", project="proj", prod="analytics"),
        _observed(**{"shop.orders": "scan"}),
        adapter,
    )
    basis = report["probe_cost"]["basis"]
    assert (basis["prod"], basis["paradigm"], basis["unit"]) == (
        "analytics",
        "bytes_scanned",
        "bytes",
    )
    assert basis["read_at"] is not None
    assert "per tick at today's size" in basis["note"]


def test_the_priced_rung_is_the_one_the_file_names():
    adapter = _Adapter({"proj.raw.orders": (10, "table")})
    engine = _engine("bigquery", project="proj", prod="analytics")
    scan, _ = _price(engine, _observed(**{"shop.orders": "scan"}), adapter)
    metadata, _ = _price(engine, _observed(**{"shop.orders": "metadata"}), adapter)
    assert (
        _costs(scan)["shop.orders"]["rung"],
        _costs(scan)["shop.orders"]["per_tick"],
    ) == (
        "scan",
        10.0,
    )
    assert _costs(metadata)["shop.orders"]["per_tick"] == 0.0


# --- the read shape (ruling 3) --------------------------------------------------------


CONNECTORS = {
    "bigquery": ({"project": "proj", "prod": "analytics"}, "proj.raw.orders"),
    "snowflake": ({"prod": "DB.ANALYTICS"}, "DB.RAW.ORDERS"),
    "postgres": ({"prod": "analytics"}, "d.raw.orders"),
    "databricks": ({"prod": "cat.analytics"}, "cat.raw.orders"),
    "duckdb": ({"prod": "analytics", "path": "dev.duckdb"}, "dev.raw.orders"),
    "trino": ({"prod": "cat.analytics"}, "cat.raw.orders"),
}


@pytest.mark.parametrize("connector", sorted(CONNECTORS))
def test_the_priced_statement_is_the_statement_the_read_shape_module_builds(connector):
    target, relation = CONNECTORS[connector]
    adapter = _Adapter({relation: (10, "table")}, name=connector)
    report, _ = _price(
        _engine(connector, **target),
        _observed(**{"shop.orders": "scan"}),
        adapter,
        {"shop.orders": relation},
    )
    cost = _costs(report)["shop.orders"]
    built = probe_read("scan", relation, "loaded_at", dialect=get_dialect(connector))
    assert cost["statement"] == built.statement
    assert adapter.asked == list(built.reads) == [relation]


@pytest.mark.parametrize("connector", sorted(CONNECTORS))
def test_each_rung_reads_the_one_relation(connector):
    _, relation = CONNECTORS[connector]
    dialect = get_dialect(connector)
    metadata = probe_read("metadata", relation, "loaded_at", dialect=dialect)
    assert (metadata.statement, metadata.reads) == (None, (relation,))
    scan = probe_read("scan", relation, "loaded_at", dialect=dialect)
    bound = 1798761600  # 2027-01-01 00:00:00 UTC
    pruned = probe_read(
        "pruned", relation, "loaded_at", dialect=dialect, bounds=(bound, bound)
    )
    for read in (scan, pruned):
        assert read.statement is not None
        assert ROWS_CURRENT in read.statement
        assert statement_relations(read.statement, dialect=dialect) == (relation,)
    assert "2027-01-01" in pruned.statement
    assert "WHERE" not in scan.statement.upper()


def test_a_rung_the_file_does_not_know_or_a_read_with_no_column_is_refused():
    with pytest.raises(ValueError, match="not a probe rung"):
        probe_read("sample", "a.b.c", "x", dialect="duckdb")
    with pytest.raises(ValueError, match="reads a column"):
        probe_read("scan", "a.b.c", None, dialect="duckdb")
    with pytest.raises(ValueError, match="lower bound"):
        probe_read("pruned", "a.b.c", "x", dialect="duckdb")


# --- on the plan -------------------------------------------------------------------


SOURCES = """\
version: 2
sources:
  - name: shop
    database: dev
    schema: raw
    tables:
      - name: orders
        loaded_at_field: loaded_at
"""


def _probe_plan(tmp_path, monkeypatch, *, prod: str | None):
    pin_clock(monkeypatch)
    root = repo(
        tmp_path,
        {"stg_a": "select * from {{ source('shop', 'orders') }}\n"},
        sources=SOURCES,
    )
    if prod is not None:
        config = root / ".dex" / "config.yml"
        document = yaml.safe_load(config.read_text(encoding="utf-8"))
        document["duckdb"]["prod"] = prod
        config.write_text(yaml.safe_dump(document), encoding="utf-8")
    return plan(
        root, sql("stg_a", "select * from {{ source('shop', 'orders') }} -- 1\n")
    )


def test_on_the_plan_with_prod_unset_the_probe_row_is_unknown_prod_unset(
    tmp_path, monkeypatch
):
    result = _probe_plan(tmp_path, monkeypatch, prod=None)
    report = result.data()["orchestration"]
    (row,) = (r for r in report["entries"] if r.get("source") == "shop.orders")
    assert (row["cost"]["status"], row["cost"]["reason"]) == ("unknown", "prod_unset")
    assert report["probe_cost"]["per_day"]["complete"] is False
    assert any("set duckdb.prod" in w for w in result.warnings)


def test_on_the_plan_with_prod_set_the_probe_row_is_estimated_and_complete(
    tmp_path, monkeypatch
):
    result = _probe_plan(tmp_path, monkeypatch, prod="analytics")
    report = result.data()["orchestration"]
    (row,) = (r for r in report["entries"] if r.get("source") == "shop.orders")
    assert (row["cost"]["status"], row["cost"]["per_tick"]) == ("estimated", 0.0)
    assert report["probe_cost"]["per_day"]["complete"] is True
    assert report["probe_cost"]["basis"]["prod"] == "analytics"


def test_an_engine_pinned_values_free_refuses_the_plan_before_any_price(
    tmp_path, monkeypatch
):
    from exmergo_dex_core.values_free import ValuesFreeError

    calls: list = []
    monkeypatch.setattr(probe_cost, "price", lambda *a, **k: calls.append(a) or [])
    pin_clock(monkeypatch)
    root = repo(tmp_path, {"stg_a": "select * from {{ source('shop', 'orders') }}\n"})
    with (
        DexEngine.from_repo(str(root), result_mode="values_free") as engine,
        pytest.raises(ValuesFreeError),
    ):
        engine.plan("schedule", edits=[sql("stg_a", "select 2 as id\n")], no_parse=True)
    assert calls == []
    plan(root, sql("stg_a", "select 3 as id\n"))
    assert len(calls) == 1


# --- a payload that writes the schedule file itself ---------------------------------


def _payload_repo(tmp_path, monkeypatch):
    pin_clock(monkeypatch)
    root = repo(
        tmp_path,
        {
            "stg_a": "select * from {{ source('shop', 'orders') }}\n",
            "mart": "select * from {{ ref('stg_a') }}\n",
        },
        sources=SOURCES,
    )
    apply(
        root, plan(root, sql("mart", "select * from {{ ref('stg_a') }} -- 1\n")).plan_id
    )
    return root


def _schedule_edit(text: str):
    from exmergo_dex_core.transform.plans import EditKind, PlanEdit

    return PlanEdit(path=SCHEDULE, new_content=text, kind=EditKind.ORCHESTRATION_YML)


@pytest.mark.parametrize("with_dbt", [False, True])
def test_a_payload_that_writes_the_schedule_shows_its_orphans_and_its_price(
    tmp_path, monkeypatch, with_dbt
):
    root = _payload_repo(tmp_path, monkeypatch)
    text = _rewrite(
        schedule_text(root), "model", "mart", ["- model: mart", "  trigger: downstream"]
    )
    edits = [_schedule_edit(text)]
    if with_dbt:
        edits.append(
            sql("stg_a", "select * from {{ source('shop', 'orders') }} -- 2\n")
        )
    report = plan(root, *edits).data()["orchestration"]
    assert report["derived"] is False
    assert "mart" in [o["model"] for o in report["orphans"]]
    assert report["probe_cost"]["per_day"]["sources"] == 1


def test_plan_estimates_credits_for_fifty_daily_models(tmp_path, monkeypatch):
    pin_clock(monkeypatch)
    models = {f"model_{i}": "select 1 as id\n" for i in range(50)}
    root = repo(tmp_path, models, orchestration={"dagster_credit_price_usd": 0.05})
    report = plan(root, sql("model_0", "select 2 as id\n")).data()["orchestration"]
    assert report["credits"] == {
        "materializations_per_month": 1500,
        "estimated_cost": 75.0,
    }
    (note,) = (n for n in report["notes"] if "estimated_cost" in n)
    assert "each op executed" in note
    assert "not included" in note


def test_only_a_dagster_plan_prices_source_probes(tmp_path, monkeypatch):
    pin_clock(monkeypatch)
    root = repo(tmp_path, {"orders": "select * from {{ source('shop', 'orders') }}\n"})
    schedule = """version: 1
entries:
  - source: shop.orders
    trigger: observation
    probe: {rung: metadata}
  - model: orders
    trigger: on_cron
    cron: "0 5 * * *"
    tz: UTC
"""
    dagster = plan(root, _schedule_edit(schedule))
    assert "probe_cost" in dagster.data()["orchestration"]
    assert [w for w in dagster.warnings if "probed in production" in w]

    airflow(root)
    result = plan(root, _schedule_edit(schedule))
    assert "probe_cost" not in result.data()["orchestration"]
    assert not [w for w in result.warnings if "probe" in w]


def test_an_airflow_plan_estimates_no_dagster_credits(tmp_path, monkeypatch):
    pin_clock(monkeypatch)
    root = repo(
        tmp_path,
        {"orders": "select 1 as id\n"},
        orchestration={"dagster_credit_price_usd": 0.5},
    )
    schedule = """version: 1
entries:
  - model: orders
    trigger: on_cron
    cron: "0 5 * * *"
    tz: UTC
"""
    assert "credits" in plan(root, _schedule_edit(schedule)).data()["orchestration"]
    airflow(root)
    result = plan(root, _schedule_edit(schedule))
    report = result.data()["orchestration"]
    assert "credits" not in report
    said = [*report.get("notes", []), *result.warnings]
    assert not [line for line in said if "Dagster" in line]


@pytest.mark.parametrize("with_schedule", [False, True])
def test_a_plan_without_a_credit_price_has_no_note_on_ops(
    tmp_path, monkeypatch, with_schedule
):
    pin_clock(monkeypatch)
    root = repo(tmp_path, {"orders": "select 1 as id\n"})
    edit = sql("orders", "select 2 as id\n")
    if with_schedule:
        edit = _schedule_edit(
            """version: 1
entries:
  - model: orders
    trigger: on_cron
    cron: "0 5 * * *"
    tz: UTC
"""
        )
    report = plan(root, edit).data()["orchestration"]
    assert report["credits"] == {"materializations_per_month": 30}
    assert not [n for n in report.get("notes", []) if "estimated_cost" in n]


_TWO_MARTS = {
    "stg": "select 1 as id\n",
    "a": "select * from {{ ref('stg') }}\n",
    "b": "select * from {{ ref('stg') }}\n",
}


@pytest.mark.parametrize(
    ("second", "total"),
    [
        # Meets the other mart's schedule every 12 hours: 180 + 60 + 180.
        ("0 */4 * * *", 420),
        # Never meets it: 30 + 60 + 90.
        ("30 5 * * *", 180),
    ],
)
def test_a_downstream_model_under_two_schedules_counts_each_moment_once(
    tmp_path, monkeypatch, second, total
):
    pin_clock(monkeypatch)
    root = repo(tmp_path, _TWO_MARTS)
    schedule = f"""version: 1
entries:
  - model: stg
    trigger: downstream
  - model: a
    trigger: on_cron
    cron: "0 */12 * * *"
    tz: UTC
  - model: b
    trigger: on_cron
    cron: "{second}"
    tz: UTC
"""
    report = plan(root, _schedule_edit(schedule)).data()["orchestration"]
    assert report["credits"] == {"materializations_per_month": total}


_SNAPSHOT = (
    "{{% snapshot {name} %}}\nselect * from {{{{ ref('{parent}') }}}}\n"
    "{{% endsnapshot %}}\n"
)


@pytest.mark.parametrize(
    ("second", "total", "written"),
    [
        # Meets the other mart's schedule every 12 hours: the staging model and
        # the snapshot 180 times each, and the marts 60 and 180.
        ("0 */4 * * *", 600, "sql"),
        # Never meets it: 90 each, and the marts 60 and 30.
        ("30 5 * * *", 270, "yaml"),
    ],
)
def test_a_snapshot_counts_once_at_each_moment_a_model_below_it_runs(
    tmp_path, monkeypatch, second, total, written
):
    pin_clock(monkeypatch)
    models = {
        "stg": "select 1 as id\n",
        "a": "select * from {{ ref('snap') }}\n",
        "b": "select * from {{ ref('snap') }}\n",
    }
    root = repo(tmp_path, models)
    snapshots = root / "analytics/snapshots"
    snapshots.mkdir()
    # No model reads `unread`, so Dagster never runs it.
    for name in ("snap", "unread"):
        text = _SNAPSHOT.format(name=name, parent="stg")
        if written == "yaml":
            text = f"snapshots:\n  - name: {name}\n    relation: ref('stg')\n"
        suffix = "yml" if written == "yaml" else "sql"
        (snapshots / f"{name}.{suffix}").write_text(text, encoding="utf-8")
    schedule = f"""version: 1
entries:
  - model: stg
    trigger: downstream
  - model: a
    trigger: on_cron
    cron: "0 */12 * * *"
    tz: UTC
  - model: b
    trigger: on_cron
    cron: "{second}"
    tz: UTC
"""
    report = plan(root, _schedule_edit(schedule)).data()["orchestration"]
    assert report["credits"] == {"materializations_per_month": total}
    # The plan that derives the schedule counts it too.
    (root / SCHEDULE).write_text(schedule, encoding="utf-8")
    report = plan(root, sql("stg", "select 2 as id\n")).data()["orchestration"]
    assert report["derived"] is True
    assert report["credits"] == {"materializations_per_month": total}


def test_a_packages_snapshot_behind_another_one_counts_too(tmp_path, monkeypatch):
    """The project reads only the second; Dagster runs both with the mart."""

    pin_clock(monkeypatch)
    root = repo(tmp_path, {"mart": "select * from {{ ref('second') }}\n"})
    package = root / "analytics/dbt_packages/inbox"
    (package / "snapshots").mkdir(parents=True)
    (package / "dbt_project.yml").write_text(
        "name: inbox\nversion: '1.0'\nsnapshot-paths: [snapshots]\n", encoding="utf-8"
    )
    (package / "snapshots/first.sql").write_text(
        "{% snapshot first %}\nselect 1 as id\n{% endsnapshot %}\n", encoding="utf-8"
    )
    (package / "snapshots/second.sql").write_text(
        _SNAPSHOT.format(name="second", parent="first"), encoding="utf-8"
    )
    schedule = """version: 1
entries:
  - model: mart
    trigger: on_cron
    cron: "0 5 * * *"
    tz: UTC
"""
    report = plan(root, _schedule_edit(schedule)).data()["orchestration"]
    assert report["credits"] == {"materializations_per_month": 90}


def test_a_derived_plan_counts_a_shared_model_once_where_two_lags_meet(
    tmp_path, monkeypatch
):
    pin_clock(monkeypatch)
    root = repo(tmp_path, _TWO_MARTS)
    declared = {
        name: {"loaded_at": {"max_lag": lag, "basis": "capture"}}
        for name, lag in (("a", "1d"), ("b", "6h"))
    }
    report = plan(root, yml(schema(declared))).data()["orchestration"]
    rows = {r["model"]: (r["trigger"], r.get("cron")) for r in report["entries"]}
    assert rows == {
        "a": ("on_cron", "0 */12 * * *"),
        "b": ("on_cron", "0 */4 * * *"),
        "stg": ("downstream", None),
    }
    assert report["credits"] == {"materializations_per_month": 60 + 180 + 180}


def test_plan_keeps_valid_json_when_the_credit_cost_overflows(tmp_path, monkeypatch):
    pin_clock(monkeypatch)
    root = repo(
        tmp_path,
        {"orders": "select 1 as id\n"},
        orchestration={"dagster_credit_price_usd": 1e308},
    )
    result = plan(root, sql("orders", "select 2 as id\n"))
    json.dumps(to_envelope(result).model_dump(mode="json"), allow_nan=False)
    assert result.data()["orchestration"]["credits"] == {
        "materializations_per_month": 30
    }


@pytest.mark.parametrize("explicit", [False, True])
def test_plan_counts_only_the_version_bound_by_a_bare_name(
    tmp_path, monkeypatch, explicit
):
    pin_clock(monkeypatch)
    root = repo(tmp_path, {"orders_v1": "select 1", "orders_v2": "select 2"})
    (root / "analytics/models/schema.yml").write_text(
        """version: 2
models:
  - name: orders
    latest_version: 1
    versions:
      - v: 1
      - v: 2
""",
        encoding="utf-8",
    )
    schedule = """version: 1
entries:
  - model: orders
    trigger: on_cron
    cron: "0 5 * * *"
    tz: UTC
"""
    if explicit:
        schedule += """  - model: orders.v2
    trigger: on_cron
    cron: "0 * * * *"
    tz: UTC
"""
    report = plan(root, _schedule_edit(schedule)).data()["orchestration"]
    assert report["credits"] == {
        "materializations_per_month": 30 + (720 if explicit else 0)
    }
    assert report["orphans"] == []


@pytest.mark.parametrize("trigger", ["on_cron", "none", None])
def test_credit_estimate_warns_only_for_scheduled_package_models(
    tmp_path, monkeypatch, trigger
):
    pin_clock(monkeypatch)
    root = repo(
        tmp_path,
        {"orders": "select * from {{ ref('inbox', 'messages') }}\n"},
        orchestration={"dagster_credit_price_usd": 0.5},
    )
    package = root / "analytics/dbt_packages/inbox"
    (package / "models").mkdir(parents=True)
    (package / "dbt_project.yml").write_text(
        "name: inbox\nversion: '1.0'\nmodel-paths: [models]\n", encoding="utf-8"
    )
    (package / "models/messages.sql").write_text("select 1 as id", encoding="utf-8")
    schedule = """version: 1
entries:
  - model: orders
    trigger: on_cron
    cron: "0 5 * * *"
    tz: UTC
"""
    if trigger:
        schedule += f"  - model: messages\n    trigger: {trigger}\n"
    if trigger == "on_cron":
        schedule += '    cron: "0 5 * * *"\n    tz: UTC\n'
    result = plan(root, _schedule_edit(schedule))
    assert result.data()["orchestration"]["credits"] == {
        "materializations_per_month": 30,
        "estimated_cost": 15.0,
    }
    warnings = [w for w in result.warnings if "credit estimate is partial" in w]
    if trigger == "on_cron":
        (warning,) = warnings
        assert "messages" in warning
        assert "installed package" in warning
    else:
        assert not warnings


def test_a_downstream_model_is_reached_through_an_installed_package_model(
    tmp_path, monkeypatch
):
    pin_clock(monkeypatch)
    root = repo(
        tmp_path,
        {
            "stg": "select 1 as id\n",
            "mart": "select * from {{ ref('inbox', 'bridge') }}\n",
            "alone": "select 1 as id\n",
        },
    )
    package = root / "analytics/dbt_packages/inbox"
    (package / "models").mkdir(parents=True)
    (package / "dbt_project.yml").write_text(
        "name: inbox\nversion: '1.0'\nmodel-paths: [models]\n", encoding="utf-8"
    )
    (package / "models/bridge.sql").write_text(
        "select * from {{ ref('stg') }}", encoding="utf-8"
    )
    schedule = """version: 1
entries:
  - model: stg
    trigger: downstream
  - model: alone
    trigger: downstream
  - model: mart
    trigger: on_cron
    cron: "0 5 * * *"
    tz: UTC
"""
    report = plan(root, _schedule_edit(schedule)).data()["orchestration"]
    assert report["credits"] == {"materializations_per_month": 60}
    assert [o["model"] for o in report["orphans"]] == ["alone"]


@pytest.mark.parametrize("packaged", [False, True])
@pytest.mark.parametrize("file", ["snap", "history"])
def test_a_downstream_model_is_reached_through_a_snapshot_by_its_block_name(
    tmp_path, monkeypatch, file, packaged
):
    pin_clock(monkeypatch)
    root = repo(
        tmp_path,
        {
            "stg": "select 1 as id\n",
            "mart": "select * from {{ ref('bridge') }}\n"
            if packaged
            else "select * from {{ ref('snap') }}\n",
        },
    )
    snapshots = root / "analytics/snapshots"
    snapshots.mkdir()
    (snapshots / f"{file}.sql").write_text(
        "{% snapshot snap %}\nselect * from {{ ref('stg') }}\n{% endsnapshot %}\n",
        encoding="utf-8",
    )
    if packaged:
        package = root / "analytics/dbt_packages/inbox"
        (package / "models").mkdir(parents=True)
        (package / "dbt_project.yml").write_text(
            "name: inbox\nversion: '1.0'\nmodel-paths: [models]\n", encoding="utf-8"
        )
        (package / "models/bridge.sql").write_text(
            "select * from {{ ref('snap') }}", encoding="utf-8"
        )
    schedule = """version: 1
entries:
  - model: stg
    trigger: downstream
  - model: mart
    trigger: on_cron
    cron: "0 5 * * *"
    tz: UTC
"""
    report = plan(root, _schedule_edit(schedule)).data()["orchestration"]
    # The snapshot runs with the mart too (#2257).
    assert report["credits"] == {"materializations_per_month": 90}
    assert report["orphans"] == []


@pytest.mark.parametrize("reached", [True, False])
def test_credit_estimate_warns_for_a_downstream_package_model_a_schedule_reaches(
    tmp_path, monkeypatch, reached
):
    pin_clock(monkeypatch)
    root = repo(
        tmp_path,
        {"mart": "select * from {{ ref('bridge') }}\n" if reached else "select 1\n"},
    )
    package = root / "analytics/dbt_packages/inbox"
    (package / "models").mkdir(parents=True)
    (package / "dbt_project.yml").write_text(
        "name: inbox\nversion: '1.0'\nmodel-paths: [models]\n", encoding="utf-8"
    )
    (package / "models/bridge.sql").write_text("select 1 as id", encoding="utf-8")
    schedule = """version: 1
entries:
  - model: bridge
    trigger: downstream
  - model: mart
    trigger: on_cron
    cron: "0 5 * * *"
    tz: UTC
"""
    result = plan(root, _schedule_edit(schedule))
    assert result.data()["orchestration"]["credits"] == {
        "materializations_per_month": 30
    }
    warnings = [w for w in result.warnings if "credit estimate is partial" in w]
    assert len(warnings) == reached
    assert all("bridge" in w for w in warnings)


@pytest.mark.parametrize("trigger", ["on_cron", "downstream"])
def test_a_downstream_model_follows_an_installed_package_models_schedule(
    tmp_path, monkeypatch, trigger
):
    pin_clock(monkeypatch)
    root = repo(tmp_path, {"stg": "select 1 as id\n"})
    package = root / "analytics/dbt_packages/inbox"
    (package / "models").mkdir(parents=True)
    (package / "dbt_project.yml").write_text(
        "name: inbox\nversion: '1.0'\nmodel-paths: [models]\n", encoding="utf-8"
    )
    (package / "models/bridge.sql").write_text(
        "select * from {{ ref('stg') }}", encoding="utf-8"
    )
    schedule = f"""version: 1
entries:
  - model: stg
    trigger: downstream
  - model: bridge
    trigger: {trigger}
"""
    if trigger == "on_cron":
        schedule += '    cron: "0 5 * * *"\n    tz: UTC\n'
    result = plan(root, _schedule_edit(schedule))
    report = result.data()["orchestration"]
    scheduled = trigger == "on_cron"
    assert report["credits"] == {"materializations_per_month": 30 if scheduled else 0}
    assert [o["model"] for o in report["orphans"]] == ([] if scheduled else ["stg"])
    partial = [w for w in result.warnings if "credit estimate is partial" in w]
    assert len(partial) == scheduled


def test_a_sql_edit_keeps_a_package_models_schedule_already_in_the_file(
    tmp_path, monkeypatch
):
    pin_clock(monkeypatch)
    root = repo(tmp_path, {"stg": "select 1 as id\n"})
    package = root / "analytics/dbt_packages/inbox"
    (package / "models").mkdir(parents=True)
    (package / "dbt_project.yml").write_text(
        "name: inbox\nversion: '1.0'\nmodel-paths: [models]\n", encoding="utf-8"
    )
    (package / "models/bridge.sql").write_text(
        "select * from {{ ref('stg') }}", encoding="utf-8"
    )
    (root / SCHEDULE).write_text(
        """version: 1
entries:
  - model: stg
    trigger: downstream
  - model: bridge
    trigger: on_cron
    cron: "0 */12 * * *"
    tz: UTC
""",
        encoding="utf-8",
    )
    result = plan(root, sql("stg", "select 2 as id\n"))
    report = result.data()["orchestration"]
    assert report["derived"] is True
    assert report["credits"] == {"materializations_per_month": 60}
    assert report["orphans"] == []
    (warning,) = (w for w in result.warnings if "credit estimate is partial" in w)
    assert "bridge" in warning


def test_plan_counts_a_shared_downstream_model_once_and_ignores_checks(
    tmp_path, monkeypatch
):
    pin_clock(monkeypatch)
    root = repo(
        tmp_path,
        {
            "stg": "select 1 as id\n",
            "a": "select * from {{ ref('stg') }}\n",
            "b": "select * from {{ ref('stg') }}\n",
        },
    )
    schedule = """version: 1
entries:
  - model: stg
    trigger: downstream
  - model: a
    trigger: on_cron
    cron: "0 5 * * *"
    tz: UTC
  - model: b
    trigger: on_cron
    cron: "0 5 * * *"
    tz: UTC
"""
    checks = """jobs:
  - name: dex_scheduled_checks
    cron: "0 * * * *"
    tz: UTC
    select: "tag:dex_scheduled"
"""
    for text in (schedule, schedule + checks):
        report = plan(root, _schedule_edit(text)).data()["orchestration"]
        assert report["credits"] == {"materializations_per_month": 90}


@pytest.mark.parametrize("price", [-1, float("inf"), float("nan")])
def test_plan_config_rejects_invalid_credit_prices(price):
    with pytest.raises(ValueError, match="dagster_credit_price_usd"):
        DexConfig(
            connector="duckdb",
            duckdb={"path": "dev.duckdb"},
            orchestration={"vendor": "dagster", "dagster_credit_price_usd": price},
        )


def test_the_same_payload_writing_the_schedule_as_derived_lists_no_orphan(
    tmp_path, monkeypatch
):
    root = _payload_repo(tmp_path, monkeypatch)
    text = schedule_text(root) + "# kept by hand\n"
    report = plan(root, _schedule_edit(text)).data()["orchestration"]
    assert report["orphans"] == []
    assert report["divergences"] == []


def test_a_payload_moving_a_trigger_past_its_window_is_a_divergence(
    tmp_path, monkeypatch
):
    pin_clock(monkeypatch)
    root = repo(tmp_path, {"stg_a": "select 1 as id\n"})
    declared = schema({"stg_a": {"loaded_at": WEEKDAY_DEADLINE}})
    apply(root, plan(root, yml(declared)).plan_id)
    late = schedule_text(root).replace('cron: "0 5 * * 1-5"', 'cron: "30 7 * * 1-5"')
    report = plan(root, _schedule_edit(late)).data()["orchestration"]
    (divergence,) = report["divergences"]
    assert (divergence["name"], divergence["reason"]) == ("stg_a", "outside_window")
    inside = schedule_text(root).replace('cron: "0 5 * * 1-5"', 'cron: "15 5 * * 1-5"')
    assert (
        plan(root, _schedule_edit(inside)).data()["orchestration"]["divergences"] == []
    )


def test_a_payload_written_schedules_unknown_probe_is_pointed_at_where_its_reason_is(
    tmp_path, monkeypatch
):
    root = _payload_repo(tmp_path, monkeypatch)
    config = root / ".dex" / "config.yml"
    document = yaml.safe_load(config.read_text(encoding="utf-8"))
    document["duckdb"]["prod"] = "analytics"
    config.write_text(yaml.safe_dump(document), encoding="utf-8")
    text = schedule_text(root).replace("rung: metadata", "rung: pruned")
    result = plan(root, _schedule_edit(text))
    report = result.data()["orchestration"]
    assert report["entries"] == []
    (source,) = report["probe_cost"]["sources"]
    assert source["reason"] == "rung_cost_unknown"
    assert any("probe_cost.sources[].reason" in w for w in result.warnings)


@pytest.mark.parametrize(
    "change,expected",
    [
        ("# docs", "proj.raw.old"),
        ("identifier: new", "proj.raw.new"),
        ("schema: staging", "proj.staging.old"),
        ("database: other", "other.raw.old"),
        ("identifier: '{{ var(\"table\") }}'", None),
        ("remove", "proj.raw.orders"),
    ],
)
def test_probe_prices_the_planned_source(change, expected):
    from exmergo_dex_core.edits import EditOp
    from exmergo_dex_core.transform.orchestration_schedule_plan import _sources
    from exmergo_dex_core.transform.plans import EditKind, PlanEdit

    path = "models/sources.yml"
    before = (
        SOURCES.replace("database: dev", "database: proj") + "        identifier: old\n"
    )
    if change == "remove":
        after = before.replace("        identifier: old\n", "")
    elif change.startswith("#"):
        after = before + change
    else:
        key = change.split(":")[0]
        old = {"schema": "raw", "database": "proj", "identifier": "old"}[key]
        after = before.replace(f"{key}: {old}", change)
    edit = PlanEdit(
        path=path, kind=EditKind.SCHEMA_YML, op=EditOp.UPSERT, new_content=after
    )
    project = SimpleNamespace(files={path: SimpleNamespace(content=before)})
    manifest = {
        "sources": {
            "source.p.shop.orders": {
                "name": "orders",
                "source_name": "shop",
                "relation_name": "proj.raw.old",
            }
        }
    }
    sources = _sources({path: after}, manifest, project, [edit])
    g = od.ProjectGraph(
        models={"m": od.ModelNode(name="m", declared=(deadline(),))},
        sources=sources,
        children={"shop.orders": frozenset({"m"})},
    )

    def catalog(source):
        assert source.relation == expected
        if source.relation == "proj.raw.old":
            return od.PartitionReading(
                status="read", partition_kind="column", partitioned_on="loaded_at"
            )
        return od.PartitionReading(status="missing")

    derivation = od.derive(g, settings(partition_metadata=True), catalog)
    assert ("rung: pruned" in derivation.text()) == (expected == "proj.raw.old")
    engine = _engine(
        prod="analytics",
        project="proj",
        datasets=["proj.raw", "proj.staging", "other.raw"],
    )
    adapter = _Adapter(
        {
            "proj.raw.old": (100, "table"),
            "proj.raw.new": (500, "table"),
            "proj.raw.orders": (200, "table"),
            "other.raw.old": (300, "table"),
            "proj.staging.old": (400, "table"),
        }
    )
    engine._adapter = lambda _: adapter
    report = {"entries": [{"source": "shop.orders"}]}
    # A hand-kept scan is priced even where the derivation would prune.
    text = derivation.text().replace("rung: pruned", "rung: scan")
    view.complete(engine, report, g, derivation, text, path=SCHEDULE, now=NOW)
    cost = report["entries"][0]["cost"]
    assert adapter.asked == ([expected] if expected else [])
    day = report["probe_cost"]["per_day"]
    if expected:
        assert cost["relation"] == expected
        assert expected in cost["statement"].replace("`", "")
        assert day["estimate"] == adapter.sizes[expected][0] * day["ticks"]
    else:
        assert cost["reason"] == "placement_changed"
        assert not day["complete"] and day["estimate"] is None
