"""The orchestration layer's drift (#1736): ``maintain snapshot`` fingerprints it,
``maintain check`` reports a stale or hand-edited schedule, and ``maintain
reconcile`` re-derives the stale entries and keeps the hand edits.

Each acceptance criterion is a pair: the case that raises the finding and the
case that does not. The repository is the one the schedule derivation's own
tests plan on (``tests/transform/schedule_helpers.py``), with the clock pinned.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest
from transform.schedule_helpers import (
    ORCH,
    ROME,
    SCHEDULE,
    apply,
    pin_clock,
    plan,
    repo,
    schedule_text,
    schema,
    yml,
)

from exmergo_dex_core import DexEngine
from exmergo_dex_core import orchestration_derivation as od
from exmergo_dex_core.transform import orchestration_schedule_plan as osp

duckdb = pytest.importorskip("duckdb")


def _schema(at: str) -> str:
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


def _repo(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    pin_clock(monkeypatch)
    root = repo(
        tmp_path,
        {"stg_shipments": "select * from {{ source('shop', 'orders') }}\n"},
    )
    duckdb.connect(str(root / "dev.duckdb")).close()
    apply(root, plan(root, yml(_schema("07:00"))).plan_id)
    return root


def _snapshot(root: Path) -> dict[str, Any]:
    with DexEngine.from_repo(str(root)) as engine:
        return engine.snapshot().data()


def _check(root: Path) -> list[dict[str, Any]]:
    with DexEngine.from_repo(str(root)) as engine:
        result = engine.check()
    return [f.model_dump(mode="json") for f in result.by_axis["orchestration"].findings]


def _reconcile(root: Path):
    with DexEngine.from_repo(str(root)) as engine:
        return engine.reconcile("orchestration")


def _write_schema(root: Path, at: str) -> None:
    (root / "analytics" / "models" / "schema.yml").write_text(
        _schema(at), encoding="utf-8"
    )


# --- the snapshot ------------------------------------------------------------------


def test_the_snapshot_fingerprints_the_schedule_and_each_defs_yaml(
    tmp_path, monkeypatch
):
    root = _repo(tmp_path, monkeypatch)
    defs = root / ORCH / "src" / "shop" / "defs" / "dbt"
    defs.mkdir(parents=True)
    (defs / "defs.yaml").write_text("type: x\n", encoding="utf-8")

    layer = _snapshot(root)["orchestration_layer"]
    assert layer == {
        "schedule": SCHEDULE,
        "entry_count": 2,  # the model and its source
        "definition_count": 1,
        "definitions_unread": [],
        "definitions_complete": True,
        "unread": None,
    }

    (defs / "defs.yaml").write_text("type: y\n", encoding="utf-8")
    [changed] = _check(root)
    assert changed["code"] == "orchestration_definition_changed"
    assert changed["data"] == {
        "path": f"{ORCH}/src/shop/defs/dbt/defs.yaml",
        "change": "changed",
    }


# --- a deadline changed without re-planning ----------------------------------------


def test_a_deadline_changed_without_re_planning_is_stale_and_re_planning_clears_it(
    tmp_path, monkeypatch
):
    root = _repo(tmp_path, monkeypatch)
    _snapshot(root)
    assert _check(root) == []

    _write_schema(root, "08:30")
    [stale] = _check(root)
    assert (stale["code"], stale["identifier"]) == (
        "orchestration_stale",
        "stg_shipments",
    )
    assert stale["data"]["reason"] == "changed"
    assert "cron" in stale["data"]["fields"]
    assert "freshness.deadline_cron" in stale["data"]["fields"]

    # Re-planning the declaration writes the entry it gives.
    apply(root, plan(root, yml(_schema("08:30"))).plan_id)
    assert 'deadline_cron: "30 8 * * 1-5"' in schedule_text(root)
    assert _check(root) == []


def test_reconcile_re_derives_the_stale_entry_as_a_plan(tmp_path, monkeypatch):
    root = _repo(tmp_path, monkeypatch)
    _snapshot(root)
    _write_schema(root, "08:30")
    _check(root)

    result = _reconcile(root)
    data = result.data()
    assert data["orchestration_plan_id"] is not None
    [proposal] = [
        p for p in data["proposals"] if p["finding_code"] == "orchestration_stale"
    ]
    assert proposal["kind"] == "mechanical"
    assert proposal["paths"] == [SCHEDULE]

    apply(root, data["orchestration_plan_id"])
    assert 'deadline_cron: "30 8 * * 1-5"' in schedule_text(root)
    assert _check(root) == []


def test_one_stale_entry_selected_names_the_others_its_plan_re_derives(
    tmp_path, monkeypatch
):
    """The schedule is derived as a whole, so the plan for one entry says it
    answers the rest (#2048)."""

    pin_clock(monkeypatch)

    def declared(at: str) -> str:
        fresh = {"deadline": at, "timezone": ROME, "basis": "capture"}
        return schema({m: {"loaded_at": dict(fresh)} for m in ("stg_a", "stg_b")})

    root = repo(tmp_path, {"stg_a": "select 1 as id\n", "stg_b": "select 1 as id\n"})
    duckdb.connect(str(root / "dev.duckdb")).close()
    apply(root, plan(root, yml(declared("07:00"))).plan_id)
    _snapshot(root)
    (root / "analytics" / "models" / "schema.yml").write_text(
        declared("08:30"), encoding="utf-8"
    )
    ids = {f["identifier"]: f["finding_id"] for f in _check(root)}
    assert set(ids) == {"stg_a", "stg_b"}

    # The plan is stored before what it leaves is worked out, so a cache that does
    # not read is a warning by then.
    (root / ".dex" / "cache.json").write_text("{not json", encoding="utf-8")
    with DexEngine.from_repo(str(root)) as engine:
        result = engine.reconcile(findings=[ids["stg_a"]])
    data = result.data()
    assert any("exploration cache, which does not read" in w for w in result.warnings)

    assert data["selection"]["also_answered"] == [ids["stg_b"]]
    assert data["answers"] == [
        {
            "plan_id": data["orchestration_plan_id"],
            "paths": [SCHEDULE],
            "finding_ids": [ids["stg_a"], ids["stg_b"]],
        }
    ]


# --- a hand-edited cron ------------------------------------------------------------


def test_a_hand_edited_cron_is_reported_and_never_re_derived(tmp_path, monkeypatch):
    root = _repo(tmp_path, monkeypatch)
    text = schedule_text(root)
    edited = text.replace('cron: "0 5 * * 1-5"', 'cron: "45 4 * * 1-5"', 1)
    assert edited != text
    (root / SCHEDULE).write_text(edited, encoding="utf-8", newline="\n")
    _snapshot(root)

    [hand] = _check(root)
    assert (hand["code"], hand["identifier"], hand["severity"]) == (
        "schedule_hand_edited",
        "stg_shipments",
        "low",
    )
    assert hand["data"]["reason"] == "edited"
    assert hand["data"]["fields"] == ["cron"]

    result = _reconcile(root)
    data = result.data()
    assert data.get("orchestration_plan_id") is None
    [proposal] = data["proposals"]
    assert proposal["kind"] == "advisory"
    assert 'cron: "45 4 * * 1-5"' in schedule_text(root)


def test_a_hand_edit_beside_a_stale_entry_is_kept_by_the_re_derivation(
    tmp_path, monkeypatch
):
    pin_clock(monkeypatch)
    freshness = {
        "deadline": "07:00",
        "timezone": ROME,
        "days": ["mon", "tue", "wed", "thu", "fri"],
        "basis": "capture",
    }
    root = repo(
        tmp_path,
        {
            "stg_a": "select * from {{ source('shop', 'orders') }}\n",
            "stg_b": "select 1 as id\n",
        },
    )
    duckdb.connect(str(root / "dev.duckdb")).close()
    both = schema(
        {
            "stg_a": {"loaded_at": dict(freshness)},
            "stg_b": {"loaded_at": dict(freshness)},
        }
    )
    apply(root, plan(root, yml(both)).plan_id)
    text = schedule_text(root)
    (root / SCHEDULE).write_text(
        text.replace('cron: "0 5 * * 1-5"', 'cron: "45 4 * * 1-5"', 1),
        encoding="utf-8",
        newline="\n",
    )
    later = {**freshness, "deadline": "08:00"}
    (root / "analytics" / "models" / "schema.yml").write_text(
        schema(
            {"stg_a": {"loaded_at": dict(later)}, "stg_b": {"loaded_at": dict(later)}}
        ),
        encoding="utf-8",
    )
    _snapshot(root)
    codes = {(f["code"], f["identifier"]) for f in _check(root)}
    assert codes == {
        ("schedule_hand_edited", "stg_a"),
        ("orchestration_stale", "stg_b"),
    }
    result = _reconcile(root)
    apply(root, result.data()["orchestration_plan_id"])
    after = schedule_text(root)
    assert 'cron: "45 4 * * 1-5"' in after  # stg_a, as edited
    assert 'deadline_cron: "0 8 * * 1-5"' in after  # stg_b, re-derived


# --- a source repartitioned on its loaded_at_field ---------------------------------


def _catalog(monkeypatch: pytest.MonkeyPatch, reading: od.PartitionReading) -> None:
    monkeypatch.setattr(osp, "PARTITION_METADATA", frozenset({"duckdb"}))
    monkeypatch.setattr(osp, "_catalog", lambda _engine, _view: lambda _s: reading)


def test_a_source_repartitioned_on_its_loaded_at_field_names_the_probe_and_pruned(
    tmp_path, monkeypatch
):
    _catalog(monkeypatch, od.PartitionReading(status="read"))
    root = _repo(tmp_path, monkeypatch)
    assert "rung: scan" in schedule_text(root)
    _snapshot(root)
    assert _check(root) == []  # an unchanged source raises nothing

    _catalog(
        monkeypatch,
        od.PartitionReading(
            status="read", partition_kind="column", partitioned_on="loaded_at"
        ),
    )
    [stale] = _check(root)
    assert (stale["code"], stale["identifier"]) == (
        "orchestration_stale",
        "shop.orders",
    )
    assert stale["data"]["fields"] == ["probe.rung"]
    assert stale["data"]["rung"] == "pruned"
    assert "probe_reason" in stale["data"]
    assert "rung pruned" in stale["detail"]


# --- what a baseline cannot tell ---------------------------------------------------


def test_with_orchestration_off_there_is_no_axis(tmp_path, monkeypatch):
    root = _repo(tmp_path, monkeypatch)
    config = root / ".dex" / "config.yml"
    config.write_text(
        config.read_text(encoding="utf-8").replace("vendor: dagster", "vendor: null"),
        encoding="utf-8",
    )
    assert _snapshot(root)["orchestration_layer"] is None
    with DexEngine.from_repo(str(root)) as engine:
        assert "orchestration" not in engine.check().by_axis


def test_the_reconcile_hint_names_the_orchestration_plan(tmp_path, monkeypatch):
    from exmergo_dex_core.maintain.commands import cmd_reconcile

    root = _repo(tmp_path, monkeypatch)
    _snapshot(root)
    _write_schema(root, "08:30")
    _check(root)
    with DexEngine.from_repo(str(root)) as engine:
        envelope = cmd_reconcile(
            type("Args", (), {"drift_class": "orchestration"})(), engine
        )
    data = envelope.data
    assert data["orchestration_plan_id"] in data["hint"]


# --- review fixes -------------------------------------------------------------------


def _warnings(root: Path) -> list[str]:
    with DexEngine.from_repo(str(root)) as engine:
        return engine.check().warnings


def test_a_declaration_the_derivation_refuses_keeps_its_entry(tmp_path, monkeypatch):
    root = _repo(tmp_path, monkeypatch)
    _snapshot(root)
    (root / "analytics" / "models" / "schema.yml").write_text(
        schema(
            {"stg_shipments": {"loaded_at": {"max_lag": "30s", "basis": "capture"}}}
        ),
        encoding="utf-8",
    )
    found = {(f["code"], f["identifier"]) for f in _check(root)}
    # Never read as an entry the declarations drop.
    assert ("orchestration_stale", "stg_shipments") not in found
    assert any("kept as written" in w for w in _warnings(root))
    result = _reconcile(root)
    plan_id = result.data().get("orchestration_plan_id")
    if plan_id is not None:  # the source's probe is re-derived
        apply(root, plan_id)
    assert 'cron: "0 5 * * 1-5"' in schedule_text(root)
    assert plan_id is not None  # a plan recorded the derivation while refused

    # Valid again: the entry Dex wrote is still Dex's, so it is stale.
    _write_schema(root, "08:00")
    found = {(f["code"], f["identifier"], f["data"]["reason"]) for f in _check(root)}
    assert ("orchestration_stale", "stg_shipments", "changed") in found
    assert not any(code == "schedule_hand_edited" for code, _i, _r in found)


def test_a_missing_schedule_is_recreated_without_the_entries_removed_by_hand(
    tmp_path, monkeypatch
):
    root = _repo(tmp_path, monkeypatch)
    _snapshot(root)
    (root / SCHEDULE).unlink()
    declared = {
        "deadline": "07:00",
        "timezone": ROME,
        "days": ["mon", "tue", "wed", "thu", "fri"],
        "basis": "capture",
    }
    (root / "analytics" / "models" / "stg_other.sql").write_text(
        "select 1 as id\n", encoding="utf-8"
    )
    (root / "analytics" / "models" / "schema.yml").write_text(
        schema(
            {
                "stg_shipments": {"loaded_at": dict(declared)},
                "stg_other": {"loaded_at": dict(declared)},
            }
        ),
        encoding="utf-8",
    )
    found = {(f["code"], f["identifier"], f["data"]["reason"]) for f in _check(root)}
    assert ("schedule_hand_edited", "stg_shipments", "removed") in found
    assert ("orchestration_stale", "stg_other", "not_written") in found
    apply(root, _reconcile(root).data()["orchestration_plan_id"])
    after = schedule_text(root)
    assert "model: stg_other" in after
    assert "model: stg_shipments" not in after  # removed by hand, kept removed


def test_definitions_left_out_or_unread_are_said_never_read_as_removed(
    tmp_path, monkeypatch
):
    from exmergo_dex_core.maintain import snapshot as snapshot_mod

    root = _repo(tmp_path, monkeypatch)
    for name in ("a", "b"):
        defs = root / ORCH / "src" / "shop" / "defs" / name
        defs.mkdir(parents=True)
        (defs / "defs.yaml").write_text("type: x\n", encoding="utf-8")
    _snapshot(root)

    unreadable = f"{ORCH}/src/shop/defs/a/defs.yaml"
    real = Path.read_bytes

    def read_bytes(self: Path) -> bytes:
        if self.as_posix().endswith(unreadable):
            raise PermissionError(unreadable)
        return real(self)

    monkeypatch.setattr(Path, "read_bytes", read_bytes)
    assert _check(root) == []  # not a removal
    assert any(unreadable in w and "not compared" in w for w in _warnings(root))

    monkeypatch.setattr(Path, "read_bytes", real)
    monkeypatch.setattr(snapshot_mod, "_MAX_DEFINITIONS", 1)
    layer = _snapshot(root)["orchestration_layer"]
    assert layer["definitions_complete"] is False
    assert any("not all fingerprinted" in w for w in _warnings(root))

    # A walk cut short never reads a path it did not reach as added or removed.
    assert _check(root) == []
    monkeypatch.setattr(snapshot_mod, "_MAX_DEFINITIONS", 50)
    assert _check(root) == []  # the second file is not "added"
    _snapshot(root)
    monkeypatch.setattr(snapshot_mod, "_MAX_DEFINITIONS", 1)
    assert _check(root) == []  # nor "removed" when the walk is cut now


def test_with_no_reference_a_missing_entry_is_not_dex_s_to_add(tmp_path, monkeypatch):
    from exmergo_dex_core.dbt_project import load as load_project

    root = _repo(tmp_path, monkeypatch)
    monkeypatch.setattr(osp, "_reference", lambda *_a: ("tree_before_plan", None, None))
    path = root / ORCH / "dex_schedule.yml"
    from exmergo_dex_core.orchestration_schedule import load_schedule

    entries = load_schedule(path.read_text("utf-8")).entries
    kept = [e.text.rstrip("\n") + "\n" for e in entries if e.kind != "model"]
    assert kept and len(kept) < len(entries)
    path.write_text("version: 1\nentries:\n" + "".join(kept), encoding="utf-8")

    def compare():
        with DexEngine.from_repo(str(root)) as engine:
            return osp.compare_schedule(
                engine, load_project(engine.project_dir()), fallback=None
            )

    comparison = compare()
    assert comparison.reference == "none"
    assert comparison.stale == []  # may have been removed by hand
    path.unlink()
    comparison = compare()
    # No file at all: the whole derivation is written.
    assert {r["name"] for r in comparison.stale} >= {"stg_shipments"}


def test_a_plan_is_pinned_to_the_schedule_as_compared():
    from types import SimpleNamespace

    from exmergo_dex_core.maintain.commands import _pin_compared
    from exmergo_dex_core.maintain.results import ReconcileResult
    from exmergo_dex_core.transform.plans import EditKind, PlanEdit

    edit = PlanEdit(
        path="orchestration/dex_schedule.yml",
        kind=EditKind.ORCHESTRATION_YML,
        new_content="version: 1\n",
        old_content_hash="read-at-plan",
    )
    plan = SimpleNamespace(edits=[edit])
    saved: list[Any] = []
    store = SimpleNamespace(load_plan=lambda _id: plan, save_plan=saved.append)
    engine = SimpleNamespace(require_full_store=lambda _why: store)
    comparison = SimpleNamespace(path=edit.path, sha256="read-at-compare")
    result = ReconcileResult()
    _pin_compared(engine, "p1", comparison, result)  # type: ignore[arg-type]
    assert saved and saved[0].edits[0].old_content_hash == "read-at-compare"
    assert any("changed while the reconcile read it" in w for w in result.warnings)


def test_a_stale_entry_is_linked_to_the_lead_plan_only_where_it_repairs_it():
    from types import SimpleNamespace

    from exmergo_dex_core.maintain.commands import _repaired_by

    def entry(model: str, cron: str) -> str:
        return (
            f"  - model: {model}\n    trigger: on_cron\n"
            f'    cron: "{cron}"\n    tz: UTC\n'
        )

    wanted = (
        "version: 1\nentries:\n" + entry("a", "0 5 * * *") + entry("b", "0 6 * * *")
    )
    written = (
        "version: 1\nentries:\n" + entry("a", "0 5 * * *") + entry("b", "0 9 * * *")
    )
    path = "orchestration/dex_schedule.yml"
    plan = SimpleNamespace(edits=[SimpleNamespace(path=path, new_content=written)])
    store = SimpleNamespace(load_plan=lambda _id: plan)
    engine = SimpleNamespace(require_full_store=lambda _why: store)
    comparison = SimpleNamespace(
        path=path,
        text=wanted,
        stale=[{"kind": "model", "name": "a"}, {"kind": "model", "name": "b"}],
    )
    assert _repaired_by(engine, "p1", comparison) == {"a"}  # type: ignore[arg-type]
