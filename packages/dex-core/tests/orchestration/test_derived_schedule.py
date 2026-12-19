"""The derived ``dex_schedule.yml``, where Dagster receives it (#1723).

Each setting the derivation reads or writes is held at its receiver: the
fixture's dbt project is given declarations, ``transform plan`` derives the
schedule from them, ``transform apply`` writes it, and the Dex component loads
it under the fixture's harness. Every setting is given a value other than its
default, so a setting the component never received would read as its default
and fail. Opt-in, as every test in this folder is, with
``DEX_TEST_ORCHESTRATION=1``.

Two loads share the work: one with a deadline, the default schedule, a
consumer and a business lag; one with a capture lag.
"""

from __future__ import annotations

import json
import os
import shutil
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
import yaml

from exmergo_dex_core import DexEngine
from exmergo_dex_core.orchestration_schedule import load_schedule
from exmergo_dex_core.transform import orchestration_schedule_plan as osp
from exmergo_dex_core.transform.plans import EditKind, PlanEdit

from .fixture import CHILD_MODEL, GRAPH, SHIPMENTS_YML, OrchestrationFixture
from .fixture import requires_orchestration as _requires
from .harness import load_definitions, on_cron_reading

pytestmark = _requires

ROME = "Europe/Rome"
CHICAGO = "America/Chicago"
#: The sources nothing observes: neither has a ``loaded_at_field``.
UNOBSERVED = ("shop/order_items", "shop/orders")
#: Settings off their defaults (``2h``, ``"0 5 * * *"`` in UTC).
LEAD = "90m"
DEFAULT_CRON = "15 4 * * *"
#: Off its default (``2h``). The lag is chosen so that each reading gives its
#: own cadence in Chicago: with this margin and the clocks' 1h stretch, every
#: 4 hours; with the default margin, every 3; with the stretch left out, every 6.
LAG = "400m"
MARGIN = "30m"
#: A model whose only freshness is a business lag, reading stg_shipments.
LAGGED = "shipment_days"
NOW = datetime(2027, 1, 10, 12, 0, tzinfo=UTC)


def _copy(fixture: OrchestrationFixture, into: Path) -> OrchestrationFixture:
    root = into / "copy"
    shutil.copytree(fixture.root, root)
    return replace(fixture, root=root)


def _shipments(fixture: OrchestrationFixture, loaded_at: dict) -> str:
    """``stg_shipments``' YAML with ``loaded_at`` declaring ``loaded_at``'s
    freshness, and ``shipped_at`` keeping the demo's business lag."""

    path = fixture.dbt_dir / SHIPMENTS_YML
    document = yaml.safe_load(path.read_text(encoding="utf-8"))
    (model,) = document["models"]
    (column,) = (c for c in model["columns"] if c["name"] == "loaded_at")
    column["config"]["meta"]["dex"]["freshness"] = loaded_at
    return "version: 2\n\n" + yaml.safe_dump(document, sort_keys=False)


def _lagged() -> list[PlanEdit]:
    return [
        PlanEdit(
            path=f"models/marts/{LAGGED}.sql",
            new_content="select shipped_at from {{ ref('stg_shipments') }}\n",
            kind=EditKind.MODEL_SQL,
        ),
        PlanEdit(
            path=f"models/marts/{LAGGED}.yml",
            new_content="version: 2\n\n"
            + yaml.safe_dump(
                {
                    "models": [
                        {
                            "name": LAGGED,
                            "columns": [
                                {
                                    "name": "shipped_at",
                                    "config": {
                                        "meta": {
                                            "dex": {
                                                "role": "time",
                                                "freshness": {
                                                    "max_lag": "1d",
                                                    "basis": "business",
                                                },
                                            }
                                        }
                                    },
                                }
                            ],
                        }
                    ]
                },
                sort_keys=False,
            ),
            kind=EditKind.SCHEMA_YML,
        ),
    ]


def _derive(
    fixture: OrchestrationFixture, monkeypatch, edits: list[PlanEdit]
) -> tuple[str, dict]:
    """Derive the schedule from ``edits`` on a fixture with no schedule file and
    the settings off their defaults, apply it, and return its text and the plan's
    ``data.orchestration``."""

    monkeypatch.setattr(osp, "now", lambda: NOW)
    fixture.schedule.unlink()
    config = fixture.root / ".dex" / "config.yml"
    document = yaml.safe_load(config.read_text(encoding="utf-8"))
    document["orchestration"].update(
        {
            "deadline_lead": LEAD,
            "lag_margin": MARGIN,
            "default_schedule": {"cron": DEFAULT_CRON, "tz": CHICAGO},
        }
    )
    config.write_text(yaml.safe_dump(document, sort_keys=False), encoding="utf-8")
    with DexEngine.from_repo(str(fixture.root)) as engine:
        planned = engine.plan("derive the schedule", edits=edits, no_parse=True)
        engine.apply(planned.plan_id)
    text = fixture.schedule.read_text(encoding="utf-8")
    load_schedule(text)
    return text, planned.data()["orchestration"]


@pytest.fixture(scope="module")
def deadline_load(built, tmp_path_factory):
    """The first load: a capture deadline on ``stg_shipments``, the default
    schedule, a consumer, and a business lag."""

    monkeypatch = pytest.MonkeyPatch()
    try:
        fixture = _copy(built("scheduled"), tmp_path_factory.mktemp("deadline"))
        edits = [
            PlanEdit(
                path=SHIPMENTS_YML,
                new_content=_shipments(
                    fixture,
                    {
                        "deadline": "07:00",
                        "timezone": ROME,
                        "days": ["mon", "tue", "wed", "thu", "fri"],
                        "basis": "capture",
                    },
                ),
                kind=EditKind.SCHEMA_YML,
            ),
            *_lagged(),
        ]
        text, report = _derive(fixture, monkeypatch, edits)
        yield fixture, text, report, load_definitions(fixture)
    finally:
        monkeypatch.undo()


@pytest.fixture(scope="module")
def lag_load(built, tmp_path_factory):
    """The second load: a capture lag of 400m (6h40m) on ``stg_shipments``."""

    monkeypatch = pytest.MonkeyPatch()
    try:
        fixture = _copy(built("scheduled"), tmp_path_factory.mktemp("lag"))
        edits = [
            PlanEdit(
                path=SHIPMENTS_YML,
                new_content=_shipments(fixture, {"max_lag": LAG, "basis": "capture"}),
                kind=EditKind.SCHEMA_YML,
            )
        ]
        text, report = _derive(fixture, monkeypatch, edits)
        yield fixture, text, report, load_definitions(fixture)
    finally:
        monkeypatch.undo()


#: What a ``deployment`` load pins in ``os.environ`` for its process (#1720).
_PINNED = ("DEX_RESULT_MODE", "DEX_SESSION_CEILING_CAP")


@pytest.fixture(scope="module", autouse=True)
def _unpin_after_the_module():
    """Put back what a deployment load pinned, once this module is done.

    The two loads are module-scoped fixtures, so the conftest's per-test
    restore runs inside them and reads the pinned values as the "before".
    Without this, values-free mode leaks into every module that runs after
    this one in the session, and a later CLI call is refused with
    command_not_values_free. Autouse, so it is set up before the loads and
    torn down after them.
    """

    before = {name: os.environ.get(name) for name in _PINNED}
    yield
    for name, value in before.items():
        if value is None:
            os.environ.pop(name, None)
        else:
            os.environ[name] = value


def _specs(definitions) -> dict:
    return {
        spec.key.to_user_string(): spec
        for assets_def in definitions.assets
        for spec in assets_def.specs
    }


def _on_cron(
    cron: str,
    tz: str,
    reads_shipments: str | None = None,
    deadline: str | None = None,
):
    """An ``on_cron`` entry's condition; ``reads_shipments`` names the model
    where it reads ``shop.shipments``, the one source the schedule observes."""

    import dagster as dg

    unobserved = dg.AssetSelection.assets(
        *(dg.AssetKey.from_user_string(key) for key in UNOBSERVED)
    )
    if reads_shipments is not None:
        return on_cron_reading(
            cron, tz, reads_shipments, source="shop/shipments", deadline=deadline
        ).ignore(unobserved)
    return (
        dg.AutomationCondition.on_cron(cron, cron_timezone=tz)
        & dg.AutomationCondition.all_deps_blocking_checks_passed()
    ).ignore(unobserved)


def _graph(fixture: OrchestrationFixture) -> dict:
    return json.loads((fixture.orchestration_dir / GRAPH).read_text(encoding="utf-8"))


def _entry_text(fixture: OrchestrationFixture, key: str) -> str:
    graph = _graph(fixture)
    for item in [*graph["assets"], *graph["sources"]]:
        if item["key"] == key:
            # As the file reads, newline-normalized: the edit kind writes the
            # platform's line endings, and the graph keeps the file's bytes.
            return (item["entry"] or "").replace("\r\n", "\n")
    raise AssertionError(f"no {key} in the graph file")


# --- what it reads: deadline_lead, freshness.deadline, timezone, days ---------------


def test_the_deadline_lead_and_the_deadlines_zone_and_days_reach_the_trigger(
    deadline_load,
):
    _, _, _, definitions = deadline_load
    spec = _specs(definitions)["stg_shipments"]
    # 07:00 less the 90m lead, on the declared weekdays, in Rome.
    assert spec.automation_condition == _on_cron(
        "30 5 * * 1-5", ROME, "stg_shipments", deadline="0 7 * * 1-5"
    )


def test_the_deadline_reaches_the_policy_with_its_lower_bound_and_zone(deadline_load):
    import dagster as dg

    _, _, _, definitions = deadline_load
    assert _specs(definitions)["stg_shipments"].freshness_policy == (
        dg.FreshnessPolicy.cron(
            deadline_cron="0 7 * * 1-5",
            lower_bound_delta=timedelta(minutes=90),
            timezone=ROME,
        )
    )


# --- default_schedule, its cron and its zone ----------------------------------------


def test_the_default_schedule_reaches_a_model_nothing_declares(deadline_load):
    _, _, _, definitions = deadline_load
    specs = _specs(definitions)
    assert specs["stg_orders"].automation_condition == _on_cron(DEFAULT_CRON, CHICAGO)
    assert specs[CHILD_MODEL].automation_condition == _on_cron(DEFAULT_CRON, CHICAGO)


# --- trigger: downstream, and a business lag ----------------------------------------


def test_an_undeclared_parent_of_a_triggered_model_runs_downstream(deadline_load):
    import dagster as dg

    _, _, _, definitions = deadline_load
    assert _specs(definitions)["stg_order_items"].automation_condition == (
        dg.AutomationCondition.any_downstream_conditions()
    )


def test_a_business_lag_reaches_a_warning_window_and_the_default_schedule(
    deadline_load,
):
    import dagster as dg

    _, _, report, definitions = deadline_load
    spec = _specs(definitions)[LAGGED]
    # Nothing below it has a trigger: the default schedule (#1723's amendment).
    # Its parent runs on the deadline's own cron, so it is read against this
    # model's last build (#1957).
    unobserved = dg.AssetSelection.assets(
        *(dg.AssetKey.from_user_string(key) for key in UNOBSERVED)
    )
    assert spec.automation_condition == on_cron_reading(
        DEFAULT_CRON,
        CHICAGO,
        LAGGED,
        parent=("stg_shipments", "30 5 * * 1-5", ROME),
    ).ignore(unobserved)
    assert spec.freshness_policy == dg.FreshnessPolicy.time_window(
        fail_window=timedelta(days=2), warn_window=timedelta(days=1)
    )
    (row,) = [r for r in report["entries"] if r.get("model") == LAGGED]
    assert row["evidence"] == {"kind": "default"}


# --- loaded_at_field: an observed source is waited for, the others ignored ----------


def test_a_source_with_a_loaded_at_field_is_observed_and_stays_in_the_condition(
    deadline_load,
):
    fixture, _, _, _ = deadline_load
    graph = _graph(fixture)
    assert graph["ignored_sources"] == list(UNOBSERVED)
    (shipments,) = (a for a in graph["assets"] if a["key"] == "stg_shipments")
    assert shipments["ignored_deps"] == []


# --- what it writes, applied to nothing yet: probe, evidence, not_carried ----------


def test_the_probe_rung_the_connector_and_catalog_give_reaches_the_graph_file(
    deadline_load,
):
    fixture, _, report, _ = deadline_load
    entry = _entry_text(fixture, "shop/shipments")
    # DuckDB keeps no partition metadata, and stg_shipments' deadline is on a
    # capture column: the rung is a scan.
    assert "probe: {rung: scan, column: loaded_at}" in entry
    (row,) = [r for r in report["entries"] if r.get("source") == "shop.shipments"]
    assert row["probe_reason"] == "no_partition_metadata"


def test_evidence_and_not_carried_reach_the_graph_file_as_written(deadline_load):
    fixture, text, _, _ = deadline_load
    entry = _entry_text(fixture, "stg_shipments")
    assert entry in text
    assert (
        "evidence: {kind: declaration, field: freshness.deadline, basis: capture}"
        in (entry)
    )
    assert "not_carried: [columns.shipped_at.freshness.max_lag]" in entry
    assert "evidence: {kind: default}" in _entry_text(fixture, "stg_orders")
    assert "evidence: {kind: consumer}" in _entry_text(fixture, "stg_order_items")


# --- max_lag, capture basis: a cadence in the default zone, a failing window --------


def test_a_capture_lag_reaches_its_cadence_in_the_default_zone_and_margin(lag_load):
    _, _, _, definitions = lag_load
    # Chicago changes its clocks, so a several-hour step stretches by an hour:
    # 4h + 1h + the 30m margin is within 400m and 6h + 1h + 30m is not. The
    # default 2h margin would give every 3 hours, and no stretch every 6.
    assert _specs(definitions)["stg_shipments"].automation_condition == _on_cron(
        "0 */4 * * *", CHICAGO, "stg_shipments"
    )


def test_a_capture_lag_reaches_a_failing_window_and_its_margin_the_graph(lag_load):
    import dagster as dg

    fixture, _, _, definitions = lag_load
    assert _specs(definitions)["stg_shipments"].freshness_policy == (
        dg.FreshnessPolicy.time_window(fail_window=timedelta(minutes=400))
    )
    # 400m less the largest gap, 4h plus the 1h stretch.
    assert "margin: 100m" in _entry_text(fixture, "stg_shipments")
