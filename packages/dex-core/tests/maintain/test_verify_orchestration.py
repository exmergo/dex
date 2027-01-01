"""``maintain verify`` holds the project to its orchestration contract (#1737).

Each finding has a fixture that raises it and the corrected fixture that does
not: the schedule as ``transform plan`` derives it is the corrected one, and a
hand edit of it, or a declaration it cannot carry, is the one that raises.
The repositories are :mod:`tests.transform.schedule_helpers`'s: a dbt project
of plain models with freshness declared in YAML, and orchestration on. The
clock is pinned.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

from exmergo_dex_core import DexEngine
from exmergo_dex_core.maintain import orchestration_contract as oc
from exmergo_dex_core.orchestration_schedule import load_schedule
from exmergo_dex_core.transform import orchestration_load_check as olc

from ..transform.schedule_helpers import (
    ROME,
    SCHEDULE,
    airflow,
    apply,
    pin_clock,
    plan,
    repo,
    schema,
    yml,
)

pytest.importorskip("duckdb")

MODELS = {
    "stg_orders": "select * from {{ source('shop', 'orders') }}",
    "fct_orders": "select * from {{ ref('stg_orders') }}",
}

SEVEN = {"deadline": "07:00", "timezone": ROME, "basis": "capture"}


def _derived(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, declared: str) -> Path:
    """The repository with ``declared`` as its properties file and the schedule
    ``transform plan`` derives from it applied."""

    pin_clock(monkeypatch)
    root = repo(tmp_path, MODELS)
    result = plan(root, yml(declared))
    assert result.plan_id, result
    apply(root, result.plan_id)
    assert (root / SCHEDULE).is_file()
    return root


def _contract(root: Path, *, load: bool = False) -> oc.Contract:
    with DexEngine.from_repo(str(root)) as engine:
        return oc.check(engine, load=load)


def _codes(contract: oc.Contract) -> list[str]:
    return [f.code for f in contract.findings]


def _edit(root: Path, old: str, new: str) -> str:
    path = root / SCHEDULE
    text = path.read_text(encoding="utf-8")
    assert old in text, text
    edited = text.replace(old, new)
    path.write_text(edited, encoding="utf-8")
    load_schedule(edited)  # the hand edit loads: only verify catches it
    return edited


# --- deadline_unreachable -----------------------------------------------------------


def test_the_derived_trigger_meets_its_deadline(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    root = _derived(tmp_path, monkeypatch, schema({"fct_orders": {"loaded_at": SEVEN}}))
    contract = _contract(root)

    assert contract.findings == []
    assert "orchestration" not in contract.suppressed


def test_a_trigger_moved_after_its_deadline_cannot_meet_it(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    root = _derived(tmp_path, monkeypatch, schema({"fct_orders": {"loaded_at": SEVEN}}))
    # The derived trigger fires two hours ahead of 07:00; moved to 08:00.
    _edit(root, 'cron: "0 5 * * *"', 'cron: "0 8 * * *"')
    contract = _contract(root)

    [finding] = [f for f in contract.findings if f.code == "deadline_unreachable"]
    assert finding.identifier == "fct_orders"
    assert finding.severity == "high"
    assert finding.data["deadline"] == "07:00"
    assert "columns.loaded_at.freshness.deadline" in finding.detail


def test_a_deadline_not_carried_is_judged_against_the_carried_trigger(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    # A capture deadline at 09:00 is carried (its trigger at 07:00); a
    # business one at 06:00 is listed under not_carried, and 07:00 is after it.
    declared = schema(
        {
            "fct_orders": {
                "loaded_at": {
                    "deadline": "09:00",
                    "timezone": ROME,
                    "basis": "capture",
                },
                "ordered_at": {
                    "deadline": "06:00",
                    "timezone": ROME,
                    "basis": "business",
                },
            }
        }
    )
    root = _derived(tmp_path, monkeypatch, declared)
    contract = _contract(root)

    [finding] = [f for f in contract.findings if f.code == "deadline_unreachable"]
    assert finding.column == "ordered_at"
    assert finding.data["deadline"] == "06:00"
    assert finding.data["not_carried"] is True
    assert "columns.ordered_at.freshness.deadline" in finding.detail
    assert "not_carried" in finding.detail


def test_an_entry_whose_ticks_miss_its_own_window_is_reported(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    root = _derived(tmp_path, monkeypatch, schema({"fct_orders": {"loaded_at": SEVEN}}))
    # A window on the staging model, written by hand, that its daily cron
    # cannot keep.
    _edit(
        root,
        "  - model: stg_orders\n    trigger: downstream\n",
        "  - model: stg_orders\n    trigger: on_cron\n"
        '    cron: "0 3 * * *"\n    tz: UTC\n'
        "    freshness: {kind: materialized_within, fail_window: 6h}\n",
    )
    contract = _contract(root)

    [finding] = [f for f in contract.findings if f.identifier == "stg_orders"]
    assert finding.code == "deadline_unreachable"
    assert finding.data["policy"] == "materialized_within"


# --- root_untriggered ---------------------------------------------------------------


def test_a_root_nothing_triggers_holds_up_its_consumer(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    root = _derived(tmp_path, monkeypatch, schema({"fct_orders": {"loaded_at": SEVEN}}))
    _edit(
        root,
        "  - model: stg_orders\n    trigger: downstream\n",
        "  - model: stg_orders\n    trigger: none\n",
    )
    contract = _contract(root)

    [finding] = [f for f in contract.findings if f.code == "root_untriggered"]
    assert finding.identifier == "stg_orders"
    assert finding.data["consumers"] == ["fct_orders"]
    assert finding.data["reason"] == "trigger_none"


def test_the_derived_root_is_triggered(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    root = _derived(tmp_path, monkeypatch, schema({"fct_orders": {"loaded_at": SEVEN}}))

    assert "root_untriggered" not in _codes(_contract(root))


# --- schedule_entry_dangling --------------------------------------------------------


def test_an_entry_naming_a_model_that_is_gone_dangles(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    root = _derived(tmp_path, monkeypatch, schema({"fct_orders": {"loaded_at": SEVEN}}))
    path = root / SCHEDULE
    path.write_text(
        path.read_text(encoding="utf-8")
        .replace("jobs:", "  - model: dim_gone\n    trigger: none\njobs:")
        .replace("entries:\n", "entries:\n", 1),
        encoding="utf-8",
    )
    load_schedule(path.read_text(encoding="utf-8"))
    contract = _contract(root)

    [finding] = [f for f in contract.findings if f.code == "schedule_entry_dangling"]
    assert finding.identifier == "dim_gone"
    assert finding.severity == "medium"


def test_an_entry_naming_a_model_the_project_defines_does_not_dangle(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    root = _derived(tmp_path, monkeypatch, schema({"fct_orders": {"loaded_at": SEVEN}}))

    assert "schedule_entry_dangling" not in _codes(_contract(root))


# --- orchestration_unloadable -------------------------------------------------------


def _load_raises(monkeypatch: pytest.MonkeyPatch, error: Exception | None) -> None:
    def check(*_a: Any, **_k: Any) -> None:
        if error is not None:
            raise error

    monkeypatch.setattr(olc, "check_code_location", check)


def test_a_code_location_that_does_not_load_is_reported(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    root = _derived(tmp_path, monkeypatch, schema({"fct_orders": {"loaded_at": SEVEN}}))
    _load_raises(monkeypatch, olc.CodeLocationLoadError("the component refused it"))
    contract = _contract(root, load=True)

    [finding] = [f for f in contract.findings if f.code == "orchestration_unloadable"]
    assert finding.severity == "high"
    assert "the component refused it" in finding.detail


def test_a_code_location_that_loads_is_not_reported(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    root = _derived(tmp_path, monkeypatch, schema({"fct_orders": {"loaded_at": SEVEN}}))
    _load_raises(monkeypatch, None)
    contract = _contract(root, load=True)

    assert contract.findings == []
    assert "orchestration_load" not in contract.suppressed


def test_a_load_without_the_dagster_extra_is_suppressed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    from exmergo_dex_core.dagster_dependency import DagsterDependencyError

    root = _derived(tmp_path, monkeypatch, schema({"fct_orders": {"loaded_at": SEVEN}}))
    _load_raises(monkeypatch, DagsterDependencyError("install [dagster]"))
    contract = _contract(root, load=True)

    assert "orchestration_unloadable" not in _codes(contract)
    assert "install [dagster]" in contract.suppressed["orchestration_load"]


def test_an_airflow_project_never_loads_dagster_and_says_so(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    root = _derived(tmp_path, monkeypatch, schema({"fct_orders": {"loaded_at": SEVEN}}))
    airflow(root)
    _load_raises(monkeypatch, AssertionError("the Dagster loader ran"))
    contract = _contract(root, load=True)

    assert contract.findings == []
    # The schedule itself is still held to the project.
    assert "orchestration" not in contract.suppressed
    assert "Airflow" in contract.suppressed["orchestration_load"]


# --- through maintain verify --------------------------------------------------------


def test_verify_reports_the_contract(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    root = _derived(tmp_path, monkeypatch, schema({"fct_orders": {"loaded_at": SEVEN}}))
    _edit(root, 'cron: "0 5 * * *"', 'cron: "0 8 * * *"')
    _load_raises(monkeypatch, None)
    with DexEngine.from_repo(str(root)) as engine:
        result = engine.verify()

    assert "deadline_unreachable" in [f.code for f in result.findings]
    assert "orchestration" not in result.suppressed


def test_verify_with_no_orchestration_block_says_the_class_was_not_checked(
    tmp_path: Path,
):
    root = repo(tmp_path, MODELS)
    config = root / ".dex" / "config.yml"
    text = config.read_text(encoding="utf-8")
    config.write_text(text.split("orchestration:")[0], encoding="utf-8")
    with DexEngine.from_repo(str(root)) as engine:
        result = engine.verify()

    assert "orchestration" in result.suppressed
    assert "orchestration.vendor is unset" in result.suppressed["orchestration"]
    assert not [f for f in result.findings if f.axis == "orchestration"]


def test_verify_of_chosen_classes_does_not_select_the_contract(tmp_path: Path):
    from exmergo_dex_core.maintain.commands import verify

    root = repo(tmp_path, MODELS)
    with DexEngine.from_repo(str(root)) as engine:
        result = verify(engine, classes=frozenset({"grain"}))

    assert result.suppressed["orchestration"] == "not_selected"


# --- airflow_dependency_refused -----------------------------------------------------

#: What a capture lag on the staging model derives: a cron of its own.
LAGGED = schema({"stg_orders": {"loaded_at": {"max_lag": "6h", "basis": "capture"}}})


def _refused(contract: oc.Contract) -> list[Any]:
    return [f for f in contract.findings if f.code == "airflow_dependency_refused"]


def _schedule(root: Path, text: str) -> None:
    (root / SCHEDULE).write_text("version: 1\nentries:\n" + text, encoding="utf-8")


def _on(model: str, cron: str = "0 5 * * *", tz: str = "UTC") -> str:
    return (
        f'  - model: {model}\n    trigger: on_cron\n    cron: "{cron}"\n    tz: {tz}\n'
    )


def _below(model: str) -> str:
    return f"  - model: {model}\n    trigger: downstream\n"


def _package(root: Path, models: dict[str, str]) -> None:
    package = root / "analytics/dbt_packages/inbox"
    (package / "models").mkdir(parents=True)
    (package / "dbt_project.yml").write_text(
        "name: inbox\nversion: '1.0'\nmodel-paths: [models]\n", encoding="utf-8"
    )
    for name, text in models.items():
        (package / "models" / f"{name}.sql").write_text(text, encoding="utf-8")


def _manifest(root: Path, *ephemeral: str) -> None:
    """A manifest in the target path, naming the package's ephemeral models."""

    target = root / "analytics/target"
    target.mkdir()
    nodes = {
        f"model.inbox.{name}": {
            "name": name,
            "resource_type": "model",
            "package_name": "inbox",
            "config": {"materialized": "ephemeral"},
            "depends_on": {"nodes": []},
        }
        for name in ephemeral
    }
    (target / "manifest.json").write_text(
        json.dumps({"metadata": {}, "nodes": nodes, "sources": {}}), encoding="utf-8"
    )


def test_a_dependency_across_two_crons_names_both_models_on_airflow_alone(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    root = _derived(tmp_path, monkeypatch, LAGGED)
    entries = {
        e.name: e
        for e in load_schedule((root / SCHEDULE).read_text(encoding="utf-8")).models()
    }
    staging, fact = entries["stg_orders"], entries["fct_orders"]
    assert staging.cron != fact.cron
    assert not _refused(_contract(root))  # Dagster runs the two apart

    airflow(root)
    [finding] = _refused(_contract(root))
    assert (finding.identifier, finding.severity) == ("fct_orders", "high")
    assert finding.data["upstream"] == "stg_orders"
    assert finding.data["reason"] == "other_schedule"
    assert finding.data["clocks"] == [{"cron": fact.cron, "tz": fact.tz}]
    assert finding.data["upstream_cron"] == staging.cron
    for said in ("fct_orders", "stg_orders", fact.cron, staging.cron):
        assert str(said) in finding.detail


def test_every_refused_dependency_is_named_at_once(tmp_path: Path):
    shape = "{{ config(materialized='ephemeral') }}\nselect * from {{ ref('base') }}"
    root = repo(
        tmp_path,
        {
            "base": "select 1 as id",
            "shape": shape,
            "mart": "select * from {{ ref('shape') }}",
            "idle": "select 1 as id",
            "reader": "select * from {{ ref('idle') }}",
            "report": "select * from {{ ref('reader') }}",
            "fine": "select 1 as id",
        },
    )
    airflow(root)
    # The same hour in another zone is another DAG, through an ephemeral model too.
    _schedule(
        root,
        _on("base", tz=ROME)
        + _on("mart")
        + "  - model: idle\n    trigger: none\n"
        + _below("reader")
        + _on("report")
        + _on("fine"),
    )
    found = {
        (f.identifier, f.data["upstream"]): f.data["reason"]
        for f in _refused(_contract(root))
    }
    assert found == {
        ("mart", "base"): "other_schedule",
        ("reader", "idle"): "unscheduled",
    }


def test_a_versioned_models_bare_name_is_its_latest_version(tmp_path: Path):
    root = repo(
        tmp_path,
        {
            "orders_v1": "select 1 as id",
            "orders_v2": "select 1 as id",
            "mart": "select * from {{ ref('orders') }}",
        },
    )
    (root / "analytics/models/orders.yml").write_text(
        "version: 2\nmodels:\n  - name: orders\n    latest_version: 2\n"
        "    versions: [{v: 1}, {v: 2}]\n",
        encoding="utf-8",
    )
    airflow(root)
    # The entry schedules the version mart reads, and no other.
    _schedule(root, _below("orders") + _on("mart"))
    assert not _refused(_contract(root))

    _schedule(root, _on("orders", "0 4 * * *") + _on("mart"))
    [finding] = _refused(_contract(root))
    assert finding.data["upstream"] == "orders.v2"
    assert finding.data["upstream_cron"] == "0 4 * * *"

    _schedule(root, _below("orders.v1") + _on("mart"))
    [finding] = _refused(_contract(root))
    assert finding.data["upstream"] == "orders.v2"
    assert finding.data["reason"] == "unscheduled"


def _partitioned(contract: oc.Contract) -> list[Any]:
    return [f for f in contract.findings if f.code == "airflow_partitions_refused"]


@pytest.mark.parametrize("trigger", ["on_cron", "downstream", "none"])
def test_a_partitioned_model_is_named_on_airflow_whatever_its_trigger(
    tmp_path: Path, trigger: str
):
    root = repo(tmp_path, {"events": "select 1 as id", "fine": "select 1 as id"})
    entry = f"  - model: events\n    trigger: {trigger}\n"
    if trigger == "on_cron":
        entry = _on("events")
    entry += "    partitions: {grain: day, start: '2026-01-01'}\n"
    _schedule(root, entry + _on("fine"))
    assert not _partitioned(_contract(root))  # Dagster builds the partitions

    airflow(root)
    [finding] = _partitioned(_contract(root))
    assert (finding.identifier, finding.severity) == ("events", "high")
    assert "no DAG loads" in finding.detail


def test_the_partitions_a_plan_derives_are_named_on_airflow(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    pin_clock(monkeypatch)
    incremental = (
        "{{ config(materialized='incremental') }}\n"
        "select * from {{ source('shop', 'orders') }}"
    )
    root = repo(tmp_path, {"events": incremental})
    airflow(root)
    declared = (
        "version: 2\nmodels:\n  - name: events\n    config:\n      meta:\n"
        "        dex:\n          partitions: {grain: day, start: '2026-01-01'}\n"
    )
    result = plan(root, yml(declared))
    assert result.plan_id, result
    apply(root, result.plan_id)
    assert "partitions:" in (root / SCHEDULE).read_text(encoding="utf-8")
    [finding] = _partitioned(_contract(root))
    assert finding.identifier == "events"


def test_a_package_model_needs_an_entry_and_one_by_hand_is_enough(tmp_path: Path):
    root = repo(tmp_path, {"orders": "select * from {{ ref('inbox', 'messages') }}"})
    _package(
        root,
        {
            "messages": "select * from {{ ref('shape') }}",
            "shape": "select * from {{ ref('raw_messages') }}",
            "raw_messages": "select 1 as id",
        },
    )
    _manifest(root, "shape")
    airflow(root)
    _schedule(root, _on("orders"))
    contract = _contract(root)
    assert {(f.identifier, f.data["upstream"]) for f in _refused(contract)} == {
        ("orders", "messages"),
        ("messages", "raw_messages"),
    }
    assert all("installed package" in f.detail for f in _refused(contract))

    _schedule(root, _on("orders") + _below("messages") + _below("raw_messages"))
    assert _contract(root).findings == []


def test_a_package_model_is_not_judged_without_a_manifest(tmp_path: Path):
    root = repo(tmp_path, {"orders": "select * from {{ ref('inbox', 'messages') }}"})
    _package(root, {"messages": "select 1 as id"})
    airflow(root)
    _schedule(root, _on("orders"))
    contract = _contract(root)
    assert not _refused(contract)
    [warning] = [w for w in contract.warnings if "manifest" in w]
    assert "messages" in warning
