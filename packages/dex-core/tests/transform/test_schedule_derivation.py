"""``dex_schedule.yml`` derived from the declarations (#1723): the acceptance.

Each acceptance criterion of the issue is a pair: a case built to break the
guarantee, which must fail (or be refused), and a case built to hold it, which
must pass. The derivation's own cases run on
:func:`exmergo_dex_core.orchestration_derivation.derive`; the file's are planned
and applied through ``transform plan`` on a repository with orchestration on.
Every derived file is loaded through the schedule file's reader unchanged.
"""

from __future__ import annotations

from exmergo_dex_core import orchestration_derivation as od
from exmergo_dex_core.orchestration_schedule import load_schedule

from .schedule_helpers import (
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


def _derive(models, edges=(), sources=None, **overrides):
    derivation = od.derive(graph(models, edges, sources), settings(**overrides))
    load_schedule(derivation.text())  # every derivation loads unchanged
    return derivation


# --- a 07:00 Europe/Rome weekday deadline ------------------------------------------


def test_a_rome_weekday_deadline_derives_its_trigger_policy_and_zone():
    derived = entry(_derive({"stg_shipments": [deadline("07:00")]}), "stg_shipments")
    assert derived.trigger == "on_cron"
    assert derived.cron == "0 5 * * 1-5"
    assert derived.tz == ROME
    assert dict(derived.freshness or ()) == {
        "kind": "materialized_by",
        "deadline_cron": "0 7 * * 1-5",
        "lower_bound_delta": "2h",
    }


def _rome_repo(tmp_path, monkeypatch):
    pin_clock(monkeypatch)
    return repo(
        tmp_path,
        {
            "stg_shipments": "select * from {{ source('shop', 'orders') }}\n",
        },
    )


def _deadline_schema(at: str) -> str:
    return schema(
        {
            "stg_shipments": {
                "loaded_at": {
                    "deadline": at,
                    "timezone": ROME,
                    "days": ["mon", "tue", "wed", "thu", "fri"],
                    "basis": "capture",
                }
            }
        }
    )


def test_changing_the_deadline_in_the_same_plan_changes_the_entry(
    tmp_path, monkeypatch
):
    root = _rome_repo(tmp_path, monkeypatch)
    first = plan(root, yml(_deadline_schema("07:00")))
    apply(root, first.plan_id)
    assert 'cron: "0 5 * * 1-5"' in schedule_text(root)
    changed = plan(root, yml(_deadline_schema("08:30")))
    assert SCHEDULE in changed.paths
    apply(root, changed.plan_id)
    text = schedule_text(root)
    assert 'cron: "30 6 * * 1-5"' in text
    assert 'deadline_cron: "30 8 * * 1-5"' in text
    assert 'cron: "0 5 * * 1-5"' not in text


def test_leaving_the_declaration_alone_leaves_the_file_byte_identical(
    tmp_path, monkeypatch
):
    root = _rome_repo(tmp_path, monkeypatch)
    apply(root, plan(root, yml(_deadline_schema("07:00"))).plan_id)
    before = (root / SCHEDULE).read_bytes()
    # A plan that edits the model but no declaration: the schedule is derived
    # again, equals the file, and is left out of the plan.
    other = plan(
        root,
        sql(
            "stg_shipments",
            "select *, 1 as one from {{ source('shop', 'orders') }}\n",
        ),
    )
    assert other.paths == ["models/stg_shipments.sql"]
    assert other.data()["orchestration"]["written"] is False
    apply(root, other.plan_id)
    assert (root / SCHEDULE).read_bytes() == before


# --- a deadline whose lead crosses midnight ---------------------------------------


def test_a_lead_crossing_midnight_shifts_the_triggers_days_not_the_policys():
    derived = entry(_derive({"m": [deadline("01:00")]}), "m")
    assert derived.cron == "0 23 * * 0-4"
    assert dict(derived.freshness or ())["deadline_cron"] == "0 1 * * 1-5"


def test_a_lead_within_the_day_keeps_the_declared_days():
    derived = entry(_derive({"m": [deadline("03:00", tz="UTC")]}), "m")
    assert derived.cron == "0 1 * * 1-5"
    assert dict(derived.freshness or ())["deadline_cron"] == "0 3 * * 1-5"


# --- a deadline whose window holds a change of the clocks ------------------------


def test_a_0330_rome_deadline_takes_the_lead_plus_romes_shift_and_a_note():
    derivation = _derive({"m": [deadline("03:30", days=None)]})
    assert dict(entry(derivation, "m").freshness or ())["lower_bound_delta"] == "3h"
    (note,) = [n for n in row(derivation, "m")["notes"] if "clocks change" in n]
    assert "2027-03-28" in note
    assert "largest shift (1h)" in note


def test_a_0700_rome_deadline_takes_the_lead_alone_and_no_note():
    derivation = _derive({"m": [deadline("07:00", days=None)]})
    assert dict(entry(derivation, "m").freshness or ())["lower_bound_delta"] == "2h"
    assert row(derivation, "m")["notes"] == []


# --- the basis of a deadline -----------------------------------------------------


def test_a_business_deadline_derives_the_same_policy_with_its_basis_and_a_warning():
    business = _derive({"m": [deadline(basis="business")]})
    capture = _derive({"m": [deadline(basis="capture")]})
    assert entry(business, "m").freshness == entry(capture, "m").freshness
    assert entry(business, "m").cron == entry(capture, "m").cron
    assert dict(entry(business, "m").evidence)["basis"] == "business"
    (warning,) = row(business, "m")["warnings"]
    assert "business-basis column" in warning
    assert "capture column" in warning


def test_a_capture_deadline_derives_no_warning():
    capture = _derive({"m": [deadline(basis="capture")]})
    assert dict(entry(capture, "m").evidence)["basis"] == "capture"
    assert row(capture, "m")["warnings"] == []
    assert capture.warnings == []


# --- one policy per asset ----------------------------------------------------------


def test_a_deadline_beside_a_6h_capture_lag_carries_the_deadline_and_warns():
    derivation = _derive(
        {"m": [deadline(column="loaded_at"), lag(6 * 3600, column="seen_at")]}
    )
    carried = entry(derivation, "m")
    assert dict(carried.freshness or ())["kind"] == "materialized_by"
    assert carried.not_carried == ("columns.seen_at.freshness.max_lag",)
    assert row(derivation, "m")["not_carried"] == [
        {
            "column": "seen_at",
            "field": "freshness.max_lag",
            "basis": "capture",
            "reason": "one_policy_per_asset",
        }
    ]
    (warning,) = row(derivation, "m")["warnings"]
    assert "cannot meet its capture lag of 6h" in warning


def test_the_same_model_with_only_the_deadline_lists_nothing():
    derivation = _derive({"m": [deadline(column="loaded_at")]})
    assert entry(derivation, "m").not_carried == ()
    assert "not_carried" not in row(derivation, "m")
    assert derivation.warnings == []


# --- lags ---------------------------------------------------------------------------


def test_a_business_lag_derives_no_trigger_of_its_own():
    # Read with the issue's amendment (2026-12-05, point 2): no trigger of its
    # own, so it runs downstream of a triggered consumer, else on the default
    # schedule, with `evidence: default`, never on a cron the lag derived.
    below = _derive(
        {"m": [lag(6 * 3600, basis="business")], "mart": [deadline()]},
        [("m", "mart")],
    )
    assert entry(below, "m").trigger == "downstream"
    alone = entry(_derive({"m": [lag(6 * 3600, basis="business")]}), "m")
    assert (alone.trigger, alone.cron) == ("on_cron", "0 5 * * *")
    assert dict(alone.evidence) == {"kind": "default"}


def test_a_6h_capture_lag_derives_a_trigger_under_6h():
    derived = entry(_derive({"m": [lag(6 * 3600)]}), "m")
    assert derived.trigger == "on_cron"
    assert derived.cron == "0 */4 * * *"
    assert dict(derived.freshness or ()) == {
        "kind": "materialized_within",
        "fail_window": "6h",
        "margin": "2h",
    }


# --- the probe rung on BigQuery ----------------------------------------------------


def _rung(reading: od.PartitionReading | None, *, capture: bool = True) -> str:
    declared = [deadline()] if capture else [lag(6 * 3600, basis="business")]
    derivation = od.derive(
        graph(
            {"stg": declared},
            [("shop.orders", "stg")],
            {"shop.orders": "loaded_at"},
            {"shop.orders": "p.shop.orders"},
        ),
        settings(partition_metadata=True),
        (lambda _source: reading) if reading is not None else None,
    )
    load_schedule(derivation.text())
    return dict(entry(derivation, "shop.orders").probe or ())["rung"]


def test_partitioned_on_its_loaded_at_field_a_capture_consumer_gives_pruned():
    reading = od.PartitionReading(
        status="read", partition_kind="column", partitioned_on="loaded_at"
    )
    assert _rung(reading) == "pruned"


def test_unpartitioned_a_capture_consumer_gives_scan():
    assert _rung(od.PartitionReading(status="read")) == "scan"


def test_with_no_capture_consumer_the_rung_is_metadata():
    reading = od.PartitionReading(
        status="read", partition_kind="column", partitioned_on="loaded_at"
    )
    assert _rung(reading, capture=False) == "metadata"


# --- an undeclared mart and its parent ---------------------------------------------


def test_an_undeclared_mart_derives_the_default_schedule_and_its_parent_downstream():
    derivation = _derive(
        {"stg_orders": [], "fct_orders": []},
        [("stg_orders", "fct_orders")],
        default_cron="15 4 * * *",
        default_tz="America/Chicago",
    )
    mart = entry(derivation, "fct_orders")
    assert (mart.trigger, mart.cron, mart.tz) == (
        "on_cron",
        "15 4 * * *",
        "America/Chicago",
    )
    assert dict(mart.evidence) == {"kind": "default"}
    parent = entry(derivation, "stg_orders")
    assert (parent.trigger, parent.cron, parent.tz) == ("downstream", None, None)
    assert dict(parent.evidence) == {"kind": "consumer"}
    assert row(derivation, "stg_orders")["consumers"] == ["fct_orders"]


def test_an_undeclared_model_nothing_reads_is_never_downstream():
    derivation = _derive({"stg_orders": []})
    assert entry(derivation, "stg_orders").trigger == "on_cron"
    assert dict(entry(derivation, "stg_orders").evidence) == {"kind": "default"}


# --- a hand edit -------------------------------------------------------------------


def test_a_hand_edited_cron_survives_a_later_plan_and_is_a_divergence(
    tmp_path, monkeypatch
):
    pin_clock(monkeypatch)
    root = repo(
        tmp_path,
        {
            "stg_a": "select * from {{ source('shop', 'orders') }}\n",
            "stg_b": "select 1 as id\n",
        },
    )
    apply(root, plan(root, yml(_both("07:00"))).plan_id)
    text = schedule_text(root)
    edited = text.replace('cron: "0 5 * * 1-5"', 'cron: "45 4 * * 1-5"', 1)
    assert edited != text
    (root / SCHEDULE).write_text(edited, encoding="utf-8", newline="\n")
    later = plan(root, yml(_both("08:00")))
    report = later.data()["orchestration"]
    assert report["reference"]["kind"] == "last_plan"
    # 04:45 is also outside the 2h before its 07:00 deadline, a divergence of
    # its own (#1724), held in test_plan_schedule_view.py.
    (divergence,) = [
        d for d in report["divergences"] if d["reason"] != "outside_window"
    ]
    assert (divergence["kind"], divergence["name"], divergence["reason"]) == (
        "model",
        "stg_a",
        "edited",
    )
    assert divergence["derived"]["cron"] == "0 6 * * 1-5"
    apply(root, later.plan_id)
    after = schedule_text(root)
    assert 'cron: "45 4 * * 1-5"' in after
    assert 'deadline_cron: "0 7 * * 1-5"' in after  # the hand-kept entry's own
    assert 'deadline_cron: "0 8 * * 1-5"' in after  # stg_b, re-derived


def test_an_unedited_entry_is_re_derived(tmp_path, monkeypatch):
    pin_clock(monkeypatch)
    root = repo(
        tmp_path,
        {
            "stg_a": "select * from {{ source('shop', 'orders') }}\n",
            "stg_b": "select 1 as id\n",
        },
    )
    apply(root, plan(root, yml(_both("07:00"))).plan_id)
    later = plan(root, yml(_both("08:00")))
    assert later.data()["orchestration"]["divergences"] == []
    apply(root, later.plan_id)
    after = schedule_text(root)
    assert after.count('cron: "0 6 * * 1-5"') == 2
    assert "0 5 * * 1-5" not in after


def _both(at: str) -> str:
    freshness = {
        "deadline": at,
        "timezone": ROME,
        "days": ["mon", "tue", "wed", "thu", "fri"],
        "basis": "capture",
    }
    return schema(
        {
            "stg_a": {"loaded_at": dict(freshness)},
            "stg_b": {"loaded_at": dict(freshness)},
        }
    )


# --- the lag margin (the issue's comment of 2026-12-05, point 1) -------------------


def test_a_daily_cadence_that_leaves_a_25h_lag_less_than_the_margin_is_not_taken():
    derived = entry(_derive({"m": [lag(25 * 3600)]}), "m")
    # A day would leave 1h, under the 2h margin: 12h leaves 13h.
    assert derived.cron == "0 */12 * * *"
    assert dict(derived.freshness or ())["margin"] == "13h"


def test_a_lag_no_cadence_meets_with_the_margin_warns_naming_the_model():
    derivation = _derive({"m": [lag(2 * 3600)]})
    (warning,) = derivation.warnings
    assert warning.startswith("model m: no cadence")
    assert "orchestration.lag_margin" in warning
    roomy = _derive({"m": [lag(6 * 3600)]})
    assert roomy.warnings == []


def test_the_margin_is_read_from_the_setting():
    tight = entry(_derive({"m": [lag(6 * 3600)]}, lag_margin_seconds=1800), "m")
    assert (tight.cron, dict(tight.freshness or ())["margin"]) == ("0 */4 * * *", "2h")
    wide = entry(_derive({"m": [lag(6 * 3600)]}, lag_margin_seconds=4 * 3600), "m")
    assert (wide.cron, dict(wide.freshness or ())["margin"]) == ("0 */2 * * *", "4h")


# --- the DST refusal ---------------------------------------------------------------


def test_a_lead_of_23h30m_on_a_daily_rome_deadline_is_refused_naming_the_model():
    derivation = od.derive(
        graph({"fct_daily": [deadline("07:00", days=None)]}),
        settings(lead_seconds=23 * 3600 + 1800),
    )
    assert [e.name for e in derivation.entries] == []
    message = derivation.refused["fct_daily"]
    assert message.startswith("model fct_daily:")
    assert "24h30m" not in message  # normalized: 1470m
    assert "1470m" in message
    assert "longer than the 1d between its deadline's ticks" in message


def test_the_same_lead_on_a_daily_utc_deadline_derives():
    derivation = od.derive(
        graph({"fct_daily": [deadline("07:00", tz="UTC", days=None)]}),
        settings(lead_seconds=23 * 3600 + 1800),
    )
    load_schedule(derivation.text())
    assert derivation.refused == {}
    derived = entry(derivation, "fct_daily")
    assert derived.cron == "30 7 * * *"
    assert dict(derived.freshness or ())["lower_bound_delta"] == "1410m"


def test_the_refusal_refuses_the_plan_naming_the_model(tmp_path, monkeypatch):
    import pytest

    from exmergo_dex_core.transform.plans import PlanError

    pin_clock(monkeypatch)
    root = repo(
        tmp_path,
        {"fct_daily": "select 1 as id\n"},
        orchestration={"deadline_lead": "1410m"},
    )
    daily = {"loaded_at": {"deadline": "07:00", "timezone": ROME, "basis": "capture"}}
    with pytest.raises(PlanError, match=r"model fct_daily: lower_bound_delta 1470m"):
        plan(root, yml(schema({"fct_daily": daily})))
    utc = {"loaded_at": {"deadline": "07:00", "timezone": "UTC", "basis": "capture"}}
    stored = plan(root, yml(schema({"fct_daily": utc})))
    assert SCHEDULE in stored.paths
