"""The schedule derivation keeps a reliable reference across plans (#1825).

One case per way the record of what Dex last wrote could be wrong or missing:
a save between the derivation and the plan's storage, a record written apart
from the plan, a plan applied from its portable document, and an entry removed
by hand that stops deriving for a plan and then derives again.
"""

from __future__ import annotations

import pytest

from exmergo_dex_core import DexEngine
from exmergo_dex_core.orchestration_schedule import load_schedule
from exmergo_dex_core.storage.filesystem import FilesystemStore
from exmergo_dex_core.transform import commands
from exmergo_dex_core.transform.plans import PlanError

from .schedule_helpers import (
    ROME,
    SCHEDULE,
    apply,
    pin_clock,
    plan,
    repo,
    schedule_text,
    schema,
    sql,
    yml,
)

READS_SOURCE = "select * from {{ source('shop', 'orders') }}\n"


def _repo(tmp_path, monkeypatch):
    pin_clock(monkeypatch)
    return repo(tmp_path, {"stg_shipments": READS_SOURCE})


def _deadline(at: str) -> str:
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


def _save_during_planning(monkeypatch, root, text: str) -> None:
    """An editor's save after the derivation read the file and before the plan
    is stored."""

    original = commands._check_code_location

    def saving(*args, **kwargs):
        (root / SCHEDULE).write_text(text, encoding="utf-8", newline="\n")
        return original(*args, **kwargs)

    monkeypatch.setattr(commands, "_check_code_location", saving)


# --- 1. the preimage the derivation read is the one pinned ------------------------


def test_a_save_between_derivation_and_storage_refuses_the_plan(tmp_path, monkeypatch):
    root = _repo(tmp_path, monkeypatch)
    apply(root, plan(root, yml(_deadline("07:00"))).plan_id)
    saved = schedule_text(root).replace('cron: "0 5 * * 1-5"', 'cron: "50 4 * * 1-5"')
    _save_during_planning(monkeypatch, root, saved)

    with pytest.raises(PlanError, match="changed since"):
        plan(root, yml(_deadline("08:00")))
    assert schedule_text(root) == saved  # never overwritten


def test_a_file_created_between_derivation_and_storage_refuses_the_plan(
    tmp_path, monkeypatch
):
    root = _repo(tmp_path, monkeypatch)
    hand_written = "version: 1\nentries: []\n"
    _save_during_planning(monkeypatch, root, hand_written)

    with pytest.raises(PlanError, match="changed since"):
        plan(root, yml(_deadline("07:00")))
    assert schedule_text(root) == hand_written


def test_with_no_save_the_plan_is_pinned_to_the_file_it_read(tmp_path, monkeypatch):
    root = _repo(tmp_path, monkeypatch)
    apply(root, plan(root, yml(_deadline("07:00"))).plan_id)

    later = plan(root, yml(_deadline("08:00")))
    assert apply(root, later.plan_id).conflicts == []
    assert 'cron: "0 6 * * 1-5"' in schedule_text(root)


# --- 2. the record is stored with the plan ----------------------------------------


def test_a_record_the_store_cannot_write_fails_the_plan(tmp_path, monkeypatch):
    root = _repo(tmp_path, monkeypatch)
    original = FilesystemStore.save_plan

    def refusing(self, stored):
        if stored.orchestration is not None:
            raise OSError("the store cannot write the record")
        return original(self, stored)

    monkeypatch.setattr(FilesystemStore, "save_plan", refusing)

    with pytest.raises(OSError, match="cannot write the record"):
        plan(root, yml(_deadline("07:00")))
    with DexEngine.from_repo(str(root)) as engine:
        assert engine.require_full_store("listing").list_plans() == []


def test_the_stored_plan_holds_the_record(tmp_path, monkeypatch):
    root = _repo(tmp_path, monkeypatch)
    planned = plan(root, yml(_deadline("07:00")))

    with DexEngine.from_repo(str(root)) as engine:
        stored = engine.require_full_store("reading").load_plan(planned.plan_id)
    assert stored.orchestration is not None
    assert stored.orchestration["schedule"] == SCHEDULE
    assert 'cron: "0 5 * * 1-5"' in stored.orchestration["derived"]


# --- 3. a plan applied from its document leaves the reference ---------------------


@pytest.mark.parametrize("held_by_store", [True, False])
def test_a_plan_applied_from_its_document_is_the_next_reference(
    tmp_path, monkeypatch, held_by_store
):
    root = _repo(tmp_path, monkeypatch)
    apply(root, plan(root, yml(_deadline("07:00"))).plan_id)
    second = plan(root, yml(_deadline("08:00")))
    with DexEngine.from_repo(str(root)) as engine:
        document = engine.export_plan(second.plan_id).plan
        assert document.orchestration is not None  # inside the digest
        if not held_by_store:
            # Planned in another checkout: this store never held it.
            (root / ".dex" / "plans" / f"{second.plan_id}.json").unlink()
        assert engine.apply_plan_document(document).conflicts == []
    assert 'cron: "0 6 * * 1-5"' in schedule_text(root)

    third = plan(root, yml(_deadline("09:00")))
    report = third.data()["orchestration"]
    assert report["reference"] == {"kind": "last_plan", "plan_id": second.plan_id}
    assert report["divergences"] == []
    apply(root, third.plan_id)
    text = schedule_text(root)
    assert 'cron: "0 7 * * 1-5"' in text
    assert 'cron: "0 6 * * 1-5"' not in text


def test_the_record_is_inside_the_digest(tmp_path, monkeypatch):
    from exmergo_dex_core.transform.portable import (
        PlanDocumentError,
        verify_plan_document,
    )

    root = _repo(tmp_path, monkeypatch)
    planned = plan(root, yml(_deadline("07:00")))
    with DexEngine.from_repo(str(root)) as engine:
        document = engine.export_plan(planned.plan_id).plan.data()
    document["orchestration"]["derived"] = "version: 1\nentries: []\n"

    with pytest.raises(PlanDocumentError):
        verify_plan_document(document)


# --- 4. a hand removal outlives a plan where the entry stops deriving -------------


def _remove_source_entry(root) -> None:
    text = schedule_text(root)
    (found,) = [
        e
        for e in load_schedule(text).entries
        if (e.kind, e.name) == ("source", "shop.orders")
    ]
    lines = text.split("\n")
    first = found.line - 1
    count = len(found.text.rstrip("\n").split("\n"))
    del lines[first : first + count]
    (root / SCHEDULE).write_text("\n".join(lines), encoding="utf-8", newline="\n")


def _sources(root) -> set[str]:
    return {
        e.name for e in load_schedule(schedule_text(root)).entries if e.kind == "source"
    }


def test_a_hand_removed_entry_stays_removed_across_a_plan_where_it_stops_deriving(
    tmp_path, monkeypatch
):
    root = _repo(tmp_path, monkeypatch)
    apply(root, plan(root, yml(_deadline("07:00"))).plan_id)
    assert _sources(root) == {"shop.orders"}
    _remove_source_entry(root)

    # Its last consumer stops reading the source: nothing derives the entry.
    apply(root, plan(root, sql("stg_shipments", "select 1 as loaded_at\n")).plan_id)
    assert _sources(root) == set()

    # It derives again, and the hand removal stands, reported.
    again = plan(root, sql("stg_shipments", READS_SOURCE))
    report = again.data()["orchestration"]
    removed = [d for d in report["divergences"] if d["reason"] == "removed"]
    assert [(d["kind"], d["name"]) for d in removed] == [("source", "shop.orders")]
    apply(root, again.plan_id)
    assert _sources(root) == set()


# --- review follow-ups ------------------------------------------------------------


def test_the_preimage_and_the_content_come_from_one_read(tmp_path, monkeypatch):
    import hashlib

    from exmergo_dex_core.transform import orchestration_schedule_plan as osp
    from exmergo_dex_core.transform.orchestration_edits import orchestration_surface
    from exmergo_dex_core.transform.plans import ABSENT_BASE

    root = _repo(tmp_path, monkeypatch)
    with DexEngine.from_repo(str(root)) as engine:
        surface = orchestration_surface(engine.config, root)
    assert osp._read_pinned(surface, SCHEDULE) == (None, ABSENT_BASE)

    raw = b"version: 1\r\nentries: []\r\n"
    (root / SCHEDULE).write_bytes(raw)
    found, preimage = osp._read_pinned(surface, SCHEDULE)
    assert found.content == "version: 1\nentries: []\n"
    assert preimage == hashlib.sha256(raw).hexdigest()


def test_a_record_the_store_cannot_write_on_apply_is_a_warning(tmp_path, monkeypatch):
    root = _repo(tmp_path, monkeypatch)
    planned = plan(root, yml(_deadline("07:00")))
    with DexEngine.from_repo(str(root)) as engine:
        document = engine.export_plan(planned.plan_id).plan

    def refusing(self, stored):
        raise OSError("the store cannot write")

    monkeypatch.setattr(FilesystemStore, "save_plan", refusing)
    with DexEngine.from_repo(str(root)) as engine:
        result = engine.apply_plan_document(document)

    assert result.written  # the files are written
    assert any("apply the document again" in w for w in result.warnings)


def test_a_document_stored_here_keeps_its_contracts(tmp_path, monkeypatch):
    root = _repo(tmp_path, monkeypatch)
    planned = plan(root, yml(_deadline("07:00")))
    with DexEngine.from_repo(str(root)) as engine:
        document = engine.export_plan(planned.plan_id).plan
        (root / ".dex" / "plans" / f"{planned.plan_id}.json").unlink()
        contract = {"variable": "flag", "on_value": True, "off_value": False}
        document = document.model_copy(update={"toggle": contract})
        assert commands._record_document(engine, document, wrote=True) is None
        stored = engine.require_full_store("reading").load_plan(planned.plan_id)
    assert stored.toggle == contract
    assert stored.applied_at is not None


def test_a_document_that_writes_files_is_the_newest_applied_again(
    tmp_path, monkeypatch
):
    root = _repo(tmp_path, monkeypatch)
    planned = plan(root, yml(_deadline("07:00")))
    apply(root, planned.plan_id)
    with DexEngine.from_repo(str(root)) as engine:
        store = engine.require_full_store("reading")
        first = store.load_plan(planned.plan_id).applied_at
        document = engine.export_plan(planned.plan_id).plan

        commands._record_document(engine, document, wrote=False)
        assert store.load_plan(planned.plan_id).applied_at == first
        commands._record_document(engine, document, wrote=True)
        assert store.load_plan(planned.plan_id).applied_at > first


# --- 5. a recorded derivation a newer reader refuses is still the reference -----


def test_a_recorded_cron_now_refused_still_names_what_dex_wrote():
    """A derivation recorded before equal-ended ranges were refused (#1960)
    holds a cron the live reader now refuses. Read as the reference, it must
    still name the entries and the job Dex wrote, and keep the removals
    recorded beside it, or a hand-removed entry or job reads as never
    written and is added back. The job's cron also names February 31st, a
    day the live reader refuses, so the recorded read must not run that
    refusal either. The same text as a live file stays refused."""

    from datetime import UTC, datetime
    from types import SimpleNamespace

    from exmergo_dex_core.orchestration_schedule import ScheduleFileError
    from exmergo_dex_core.transform import orchestration_jobs_plan as jobs_plan
    from exmergo_dex_core.transform.orchestration_schedule_plan import _reference

    derived = (
        "version: 1\n"
        "entries:\n"
        "  - model: stg_shipments\n"
        "    trigger: on_cron\n"
        '    cron: "0 5-5 * * *"\n'
        f"    tz: {ROME}\n"
        "jobs:\n"
        "  - name: dex_scheduled_checks\n"
        '    cron: "0 3-3 31 2 *"\n'
        "    tz: UTC\n"
        '    select: "tag:dex_scheduled"\n'
    )
    with pytest.raises(ScheduleFileError, match="two ends are equal"):
        load_schedule(derived)

    recorded = SimpleNamespace(
        plan_id="plan-recorded",
        applied_at=datetime(2026, 12, 1, tzinfo=UTC),
        created_at=datetime(2026, 12, 1, tzinfo=UTC),
        orchestration={
            "schedule": SCHEDULE,
            "derived": derived,
            "removed": [
                {
                    "kind": "model",
                    "name": "stg_orders",
                    "text": "- model: stg_orders\n  trigger: downstream",
                }
            ],
        },
    )
    store = SimpleNamespace(list_plans=lambda: [recorded])
    engine = SimpleNamespace(require_full_store=lambda _why: store)

    kind, reference, plan_id = _reference(engine, SCHEDULE)
    assert (kind, plan_id) == ("last_plan", "plan-recorded")
    assert reference is not None
    assert ("model", "stg_shipments") in reference
    assert ("model", "stg_orders") in reference
    assert set(jobs_plan.reference_jobs(engine, SCHEDULE) or {}) == {
        "dex_scheduled_checks"
    }
