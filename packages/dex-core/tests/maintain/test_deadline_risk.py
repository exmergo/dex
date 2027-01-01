"""``deadline_at_risk`` from observed run durations (#1734).

Each acceptance criterion is a pair where it has one: the runs that raise the
finding and the runs that do not. The unit tests hold a schedule file to runs
directly; the last ones run ``maintain check`` and ``maintain reconcile`` on the
repository the schedule derivation's own tests plan on, with Dagster's read
replaced by the runs it returns.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
from transform.schedule_helpers import (
    ROME,
    airflow,
    apply,
    pin_clock,
    plan,
    repo,
    schedule_text,
    schema,
    yml,
)

from exmergo_dex_core import DexEngine
from exmergo_dex_core.maintain import dagster_runs
from exmergo_dex_core.maintain.dagster_runs import DagsterRead, DagsterRun
from exmergo_dex_core.maintain.deadline_risk import deadline_risks
from exmergo_dex_core.orchestration_schedule import load_schedule
from exmergo_dex_core.readings import Count, Percentile
from exmergo_dex_core.semantic_declarations import Freshness

NOW = datetime(2027, 1, 20, 12, 0, tzinfo=UTC)


def _schedule(cron: str = "0 5 * * *", deadline: str = "0 7 * * *") -> Any:
    return load_schedule(
        "version: 1\n"
        "entries:\n"
        "  - model: stg_orders\n"
        "    trigger: on_cron\n"
        f'    cron: "{cron}"\n'
        "    tz: UTC\n"
        "    freshness:\n"
        "      kind: materialized_by\n"
        f'      deadline_cron: "{deadline}"\n'
        "      lower_bound_delta: 2h\n"
    )


def _runs(
    transit: timedelta,
    count: int = 6,
    *,
    hour: int = 5,
    status: str = "SUCCESS",
    key: str = "stg_orders",
) -> list[DagsterRun]:
    """``count`` daily runs, each starting a minute after its 05:00 trigger and
    ending ``transit`` after the trigger."""

    out = []
    for day in range(count):
        trigger = datetime(2027, 1, 10 + day, hour, 0, tzinfo=UTC)
        out.append(
            DagsterRun(
                run_id=f"r{day}",
                status=status,
                started_at=trigger + timedelta(minutes=1),
                ended_at=trigger + transit,
                asset_keys=(key,),
                checks=(),
            )
        )
    return out


def _one(runs: Any, schedule: Any = None, **kw: Any):
    [risk] = deadline_risks(runs, schedule or _schedule(), now=NOW, **kw)
    return risk


# --- the reading --------------------------------------------------------------------


def test_a_percentile_is_nearest_rank_and_carries_its_sample():
    reading = Percentile.of([600, 60, 300, 120, 9000], 95)
    assert reading.to_json() == {"value": 9000, "percentile": 95, "sample_size": 5}
    assert Percentile.of(list(range(1, 101)), 95).value == 95
    assert Percentile.unchecked("too_few_runs").to_json() == {
        "status": "unchecked",
        "reason_code": "too_few_runs",
    }
    with pytest.raises(ValueError, match="sample"):
        Percentile.of([], 95)


def test_a_deadline_declares_its_own_lead_under_a_day():
    fresh = Freshness.model_validate(
        {"deadline": "07:00", "timezone": ROME, "basis": "capture", "lead": "165m"}
    )
    assert (fresh.lead, fresh.lead_seconds) == ("165m", 9900)
    with pytest.raises(ValueError, match="under a day"):
        Freshness.model_validate(
            {"deadline": "07:00", "timezone": ROME, "basis": "capture", "lead": "1d"}
        )
    with pytest.raises(ValueError, match=r"only read with freshness\.deadline"):
        Freshness.model_validate({"max_lag": "6h", "basis": "capture", "lead": "3h"})


# --- the acceptance pairs ----------------------------------------------------------


def test_runs_of_2h30_against_a_2h_lead_are_at_risk_and_get_a_longer_lead():
    risk = _one(_runs(timedelta(hours=2, minutes=30)))
    assert risk.at_risk
    assert risk.transit == Percentile(9000, 95, 6)
    assert risk.lead_seconds == 7200
    assert risk.late == Count(6)  # every run ended after 07:00
    assert risk.severity == "high"
    assert risk.to_json()["proposed_lead"] == "165m"
    assert not risk.unreachable


def test_runs_of_40_minutes_are_not_at_risk():
    risk = _one(_runs(timedelta(minutes=40)))
    assert not risk.at_risk
    assert risk.late == Count(0)
    assert risk.proposed_lead_seconds is None


def test_fewer_than_five_runs_is_unchecked_never_clean():
    risk = _one(_runs(timedelta(hours=3), count=4))
    assert risk.transit.to_json() == {
        "status": "unchecked",
        "reason_code": "too_few_runs",
    }
    assert risk.runs == Count(4)
    # A failed run is not a materialization, so it does not make up the count.
    failed = _runs(timedelta(hours=3), count=2, status="FAILURE")
    assert not _one(_runs(timedelta(hours=3), count=4) + failed).transit.measured


def test_runs_of_25h_against_a_daily_deadline_get_no_lead():
    risk = _one(_runs(timedelta(hours=25)))
    assert risk.at_risk
    assert risk.unreachable
    assert risk.proposed_lead_seconds is None
    assert risk.interval_seconds == 86400


def test_runs_of_3h_get_a_proposal():
    risk = _one(_runs(timedelta(hours=3)))
    assert (risk.unreachable, risk.to_json()["proposed_lead"]) == (False, "195m")


def test_runs_the_earlier_cron_triggered_count_from_their_own_start():
    # The lead was moved to 2h45 (a 04:15 trigger); the runs read were still
    # triggered at 05:00. Measured from 04:15 they would ask for a longer lead
    # again; from their own start they fit the new one.
    risk = _one(
        _runs(timedelta(hours=2, minutes=30)),
        _schedule(cron="15 4 * * *"),
    )
    assert risk.lead_seconds == 9900
    assert risk.transit.value == 8940  # 2h29, from 05:01
    assert risk.proposed_lead_seconds is None
    assert risk.late == Count(6)  # they did end after 07:00


def test_several_assets_with_the_model_s_name_are_unchecked():
    runs = _runs(timedelta(hours=3), key="a/stg_orders") + _runs(
        timedelta(hours=3), key="b/stg_orders"
    )
    risk = _one(runs)
    assert risk.transit.reason_code == "asset_ambiguous"
    assert not risk.at_risk


def test_a_history_not_read_is_unchecked_with_its_reason():
    risk = _one(None, reason_code="unreachable")
    assert risk.transit.reason_code == "unreachable"
    assert risk.late.to_json()["reason_code"] == "unreachable"
    assert not risk.at_risk


def test_another_models_runs_are_not_held_to_this_deadline():
    risk = _one(_runs(timedelta(hours=3), key="dim_customers"))
    assert risk.transit.reason_code == "too_few_runs"


# --- maintain check and reconcile ---------------------------------------------------


def _weekday_runs(transit: timedelta) -> list[DagsterRun]:
    """A run each weekday from 4 to 8 January 2027 and on 1 January, each
    triggered at 05:00 Rome (04:00 UTC)."""

    days = [1, 4, 5, 6, 7, 8]
    return [
        DagsterRun(
            run_id=f"r{day}",
            status="SUCCESS",
            started_at=datetime(2027, 1, day, 4, 1, tzinfo=UTC),
            ended_at=datetime(2027, 1, day, 4, 0, tzinfo=UTC) + transit,
            asset_keys=("stg_shipments",),
            checks=(),
        )
        for day in days
    ]


def _serve(monkeypatch: pytest.MonkeyPatch, runs: list[DagsterRun]) -> None:
    def read(instance: Any, **_: Any) -> DagsterRead:
        return DagsterRead(
            reason_code=None,
            runs=tuple(runs),
            run_count=Count(len(runs)),
            requested=len(runs),
            bound=len(runs),
            cut=Count(0),
            checks_read=Count(0),
            checks_cut=Count(0),
            commits_read=Count(0),
        )

    monkeypatch.setattr(dagster_runs, "read_dagster_runs", read)


def _repo(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    from exmergo_dex_core.transform import orchestration_load_check

    duckdb = pytest.importorskip("duckdb")
    pin_clock(monkeypatch)
    # The lead plan is a full `transform plan`, which loads the code location
    # with `dg check defs`; that load is held in
    # tests/transform/test_plan_load_check.py (#1724), and these repositories
    # hold no Dagster project.
    monkeypatch.setattr(
        orchestration_load_check, "check_code_location", lambda *a, **k: None
    )
    root = repo(
        tmp_path,
        {"stg_shipments": "select * from {{ source('shop', 'orders') }}\n"},
    )
    duckdb.connect(str(root / "dev.duckdb")).close()
    declared = {
        "deadline": "07:00",
        "timezone": ROME,
        "days": ["mon", "tue", "wed", "thu", "fri"],
        "basis": "capture",
    }
    apply(
        root,
        plan(root, yml(schema({"stg_shipments": {"loaded_at": declared}}))).plan_id,
    )
    with DexEngine.from_repo(str(root)) as engine:
        engine.snapshot()
    return root


def _findings(root: Path) -> list[dict[str, Any]]:
    with DexEngine.from_repo(str(root)) as engine:
        result = engine.check()
    return [f.model_dump(mode="json") for f in result.by_axis["orchestration"].findings]


def test_check_reports_the_risk_and_reconcile_plans_the_lead(tmp_path, monkeypatch):
    root = _repo(tmp_path, monkeypatch)
    _serve(monkeypatch, _weekday_runs(timedelta(hours=2, minutes=30)))

    [risk] = _findings(root)
    assert (risk["code"], risk["identifier"], risk["severity"]) == (
        "deadline_at_risk",
        "stg_shipments",
        "high",
    )
    assert risk["data"]["transit_seconds"] == {
        "value": 9000,
        "percentile": 95,
        "sample_size": 6,
    }
    assert risk["data"]["proposed_lead"] == "165m"

    with DexEngine.from_repo(str(root)) as engine:
        result = engine.reconcile("orchestration")
    assert result.deadline_plan_id is not None
    [proposal] = result.proposals
    assert (proposal.kind, proposal.plan_id) == ("mechanical", result.deadline_plan_id)
    # Reconcile never applies.
    assert 'cron: "0 5 * * 1-5"' in schedule_text(root)

    apply(root, result.deadline_plan_id)
    schema_yml = (root / "analytics" / "models" / "schema.yml").read_text("utf-8")
    assert "lead: 165m" in schema_yml
    assert 'cron: "15 4 * * 1-5"' in schedule_text(root)
    assert "lower_bound_delta: 165m" in schedule_text(root)
    # The entry is what the declaration now derives: not stale.
    codes = {f["code"] for f in _findings(root)}
    assert "orchestration_stale" not in codes


def test_dagster_runs_never_judge_an_airflow_deadline(tmp_path, monkeypatch):
    root = _repo(tmp_path, monkeypatch)
    # Runs that put the deadline at risk while Dagster owned the schedule.
    _serve(monkeypatch, _weekday_runs(timedelta(hours=2, minutes=30)))
    airflow(root)

    with DexEngine.from_repo(str(root)) as engine:
        result = engine.check()
    assert result.by_axis["orchestration"].findings == []
    assert any(
        "Airflow" in w and "deadline_at_risk is not checked" in w
        for w in result.warnings
    )
    with DexEngine.from_repo(str(root)) as engine:
        reconciled = engine.reconcile("orchestration")
    assert reconciled.deadline_plan_id is None
    assert reconciled.proposals == []


def test_runs_well_within_the_lead_raise_nothing(tmp_path, monkeypatch):
    root = _repo(tmp_path, monkeypatch)
    _serve(monkeypatch, _weekday_runs(timedelta(minutes=40)))
    assert _findings(root) == []


def test_too_few_runs_is_a_low_finding_never_clean(tmp_path, monkeypatch):
    root = _repo(tmp_path, monkeypatch)
    _serve(monkeypatch, _weekday_runs(timedelta(minutes=40))[:3])
    [unchecked] = _findings(root)
    assert (unchecked["code"], unchecked["severity"]) == ("deadline_unchecked", "low")
    assert unchecked["data"]["transit_seconds"]["reason_code"] == "too_few_runs"


def test_a_daily_deadline_runs_cannot_meet_names_the_declaration(tmp_path, monkeypatch):
    root = _repo(tmp_path, monkeypatch)
    _serve(monkeypatch, _weekday_runs(timedelta(hours=25)))
    [risk] = _findings(root)
    assert risk["data"]["proposed_lead"] is None
    assert risk["data"]["declaration"] == (
        "model stg_shipments's columns.loaded_at.freshness.deadline"
    )
    assert "cannot be met by moving the trigger" in risk["detail"]
    with DexEngine.from_repo(str(root)) as engine:
        result = engine.reconcile("orchestration")
    assert result.deadline_plan_id is None
    assert [p.kind for p in result.proposals] == ["advisory"]


def test_no_instance_is_a_warning_not_a_finding(tmp_path, monkeypatch):
    root = _repo(tmp_path, monkeypatch)
    with DexEngine.from_repo(str(root)) as engine:
        result = engine.check()
    assert result.by_axis["orchestration"].findings == []
    assert any("deadline_at_risk is not checked" in w for w in result.warnings)


def test_a_late_started_run_misses_its_ticks_deadline_and_a_rerun_is_not_counted():
    runs = _runs(timedelta(minutes=30))
    # Day 0's run started at 07:05, after its 05:00 tick's 07:00 deadline: it
    # answers that deadline, never the next day's.
    tick = datetime(2027, 1, 10, 5, 0, tzinfo=UTC)
    runs[0] = DagsterRun(
        run_id="late",
        status="SUCCESS",
        started_at=tick + timedelta(hours=2, minutes=5),
        ended_at=tick + timedelta(hours=2, minutes=35),
        asset_keys=("stg_orders",),
        checks=(),
    )
    # A rerun later on day 1 follows the tick day 1's run already delivered.
    rerun_tick = datetime(2027, 1, 11, 5, 0, tzinfo=UTC)
    runs.append(
        DagsterRun(
            run_id="rerun",
            status="SUCCESS",
            started_at=rerun_tick + timedelta(hours=9),
            ended_at=rerun_tick + timedelta(hours=9, minutes=30),
            asset_keys=("stg_orders",),
            checks=(),
        )
    )
    risk = _one(runs)
    assert risk.late == Count(1)
    assert risk.transit.sample_size == 6


def _reconcile(root: Path):
    with DexEngine.from_repo(str(root)) as engine:
        return engine.reconcile("orchestration")


def test_a_deadline_declared_again_since_the_check_gets_no_lead(tmp_path, monkeypatch):
    root = _repo(tmp_path, monkeypatch)
    _serve(monkeypatch, _weekday_runs(timedelta(hours=2, minutes=30)))
    assert {f["code"] for f in _findings(root)} == {"deadline_at_risk"}
    # The schedule still holds 07:00; the one declaring column now says 08:00.
    declared = {
        "deadline": "08:00",
        "timezone": ROME,
        "days": ["mon", "tue", "wed", "thu", "fri"],
        "basis": "capture",
    }
    (root / "analytics" / "models" / "schema.yml").write_text(
        schema({"stg_shipments": {"loaded_at": declared}}), encoding="utf-8"
    )
    result = _reconcile(root)
    assert result.deadline_plan_id is None
    assert any("declared again" in w for w in result.warnings)


def test_a_hand_edited_trigger_keeps_the_lead_advisory(tmp_path, monkeypatch):
    root = _repo(tmp_path, monkeypatch)
    path = root / "orchestration" / "dex_schedule.yml"
    text = path.read_text("utf-8")
    path.write_text(
        text.replace('cron: "0 5 * * 1-5"', 'cron: "0 4 * * 1-5"'), encoding="utf-8"
    )
    # Runs triggered at 04:00 that take 3h30 against the 3h the hand edit leaves.
    runs = [
        DagsterRun(
            run_id=r.run_id,
            status=r.status,
            started_at=r.started_at - timedelta(hours=1),
            ended_at=r.started_at + timedelta(hours=2, minutes=29),
            asset_keys=r.asset_keys,
            checks=(),
        )
        for r in _weekday_runs(timedelta(minutes=1))
    ]
    _serve(monkeypatch, runs)
    assert "deadline_at_risk" in {f["code"] for f in _findings(root)}
    result = _reconcile(root)
    [lead] = [p for p in result.proposals if p.finding_code == "deadline_at_risk"]
    assert lead.kind == "advisory"
    assert "edited by hand" in lead.action
    # The plan still declares the lead, so it still answers the finding (#2048).
    [answer] = [a for a in result.answers if a.plan_id == result.deadline_plan_id]
    assert answer.finding_ids == lead.finding_ids
    assert any(path.endswith("schema.yml") for path in answer.paths)
