"""``dex maintain diagnose`` hands a schedule repair to transform (#1735).

Where the project has an orchestration project and a ``dex_schedule.yml``, a
confirmed ``built_before_parent`` or ``source_arrived_late`` names under
``next_steps`` the ``transform plan`` that repairs the schedule, with the
``--edits-file`` payload beside it: one ``orchestration_yml`` edit rewriting the
one entry the repair moves, every other byte of the file kept. Diagnose still
writes nothing. Without a schedule file the existing wording stands.

The fixtures are the shops of :mod:`.test_diagnose_kinds` (the dimension built
after its fact) and :mod:`.test_diagnose_arrival` (the window's rows landing
after the failing run started), each given an orchestration block and a
schedule file.
"""

from __future__ import annotations

import io
import json
import shlex
import sys
from pathlib import Path
from typing import Any

import pytest

from exmergo_dex_core import DexEngine
from exmergo_dex_core.cli import main
from exmergo_dex_core.maintain.results import DiagnoseResult
from exmergo_dex_core.orchestration_schedule import load_schedule
from exmergo_dex_core.results import to_envelope

from .test_diagnose_arrival import _arrive
from .test_diagnose_kinds import Shop, _build, _one, _split

pytest.importorskip("duckdb")

ORCH = "orchestration"
SCHEDULE = f"{ORCH}/dex_schedule.yml"

#: The fact on a cron, its staging model and dimension following it. The
#: dimension is triggered on a cron of its own by default, which is how a
#: separate job can build it after the fact.
SPLIT_SCHEDULE = """\
# Kept by hand: the dimension's job runs on its own.
version: 1
entries:
  - model: fct_orders
    trigger: on_cron
    cron: "0 * * * *"
    tz: UTC
    evidence: {kind: default}
  - model: stg_orders
    trigger: downstream
    evidence: {kind: consumer}
  - model: dim_status
    trigger: on_cron
    cron: "50 * * * *"
    tz: UTC
    evidence: {kind: default}
"""

ARRIVAL_SCHEDULE = """\
# Kept by hand.
version: 1
entries:
  - model: fct_orders
    trigger: on_cron
    cron: "0 * * * *"
    tz: UTC
    evidence: {kind: default}
  - model: stg_orders
    trigger: downstream
    evidence: {kind: consumer}
"""

OBSERVED = """\
  - source: raw.orders
    trigger: observation
    probe: {rung: metadata}
    evidence: {kind: default}
"""


def _orchestrate(root: Path, warehouse: Path, schedule: str | None) -> None:
    """Orchestration on, with ``schedule`` as the file (none where ``None``)."""

    (root / ".dex").mkdir(exist_ok=True)
    (root / ".dex" / "config.yml").write_text(
        "connector: duckdb\n"
        f"duckdb:\n  path: {warehouse.as_posix()}\n"
        f"orchestration:\n  vendor: dagster\n  path: {ORCH}\n",
        encoding="utf-8",
    )
    (root / ORCH).mkdir(exist_ok=True)
    if schedule is not None:
        (root / SCHEDULE).write_text(schedule, encoding="utf-8")


def _diagnose(root: Path, warehouse: Path) -> dict[str, Any]:
    """Diagnose as the CLI does, from the repository's ``.dex/config.yml``
    (which names the warehouse and the orchestration project), else from the
    warehouse alone."""

    if (root / ".dex" / "config.yml").is_file():
        engine = DexEngine.from_repo(str(root))
    else:
        engine = DexEngine(connector="duckdb", path=str(warehouse), repo_root=str(root))
    with engine:
        result = engine.diagnose()
    assert isinstance(result, DiagnoseResult)
    return to_envelope(result).data


def _steps(diagnosis: dict[str, Any], code: str) -> list[dict[str, Any]]:
    return [s for s in diagnosis["next_steps"] if s["code"] == code]


def _edited(step: dict[str, Any]) -> str:
    [edit] = step["edits"]["edits"]
    assert edit["path"] == SCHEDULE
    assert edit["kind"] == "orchestration_yml"
    load_schedule(edit["content"])
    return str(edit["content"])


def _planned(
    root: Path,
    step: dict[str, Any],
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> dict[str, Any]:
    """Run the step's command as written, its ``edits`` piped to stdin. The
    code-location load is held in tests/transform/test_plan_load_check.py
    (#1724), and these repositories hold no Dagster project."""

    from exmergo_dex_core.transform import orchestration_load_check

    monkeypatch.setattr(
        orchestration_load_check, "check_code_location", lambda *a, **k: None
    )
    monkeypatch.setattr(sys, "stdin", io.StringIO(json.dumps(step["edits"])))
    argv = shlex.split(step["command"])
    assert argv[0] == "dex"
    capsys.readouterr()
    main(["--repo-root", str(root), *argv[1:], "--no-parse"])
    envelope: dict[str, Any] = json.loads(capsys.readouterr().out)
    return envelope


# --- the late source ------------------------------------------------------------------


def test_a_late_source_with_a_schedule_names_the_observation_edit(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
):
    root, warehouse = _arrive(tmp_path, "late")
    _orchestrate(root, warehouse, ARRIVAL_SCHEDULE)
    diagnosis = _one(_diagnose(root, warehouse))
    [step] = _steps(diagnosis, "observe_late_source")

    assert step["source"] == "raw.orders"
    assert step["model"] == "fct_orders"
    assert step["entry"] == SCHEDULE
    assert step["command"].startswith('dex transform plan "observe raw.orders')
    assert step["command"].endswith("--edits-file -")
    content = _edited(step)
    [entry] = load_schedule(content).sources()
    assert (entry.name, entry.trigger) == ("raw.orders", "observation")
    assert entry.probe is not None
    assert (entry.probe.rung, entry.probe.column) == ("scan", "loaded_at")
    assert dict(entry.evidence or {}) == {
        "kind": "declaration",
        "field": "loaded_at_field",
    }
    # Every other byte of the file is kept, the hand comment included.
    assert content.startswith(ARRIVAL_SCHEDULE)
    assert not _steps(diagnosis, "reread_after_late_rows")
    # Diagnose wrote nothing.
    assert (root / SCHEDULE).read_text(encoding="utf-8") == ARRIVAL_SCHEDULE

    plan = _planned(root, step, monkeypatch, capsys)
    assert plan["status"] == "ok", plan["errors"]
    assert plan["data"]["plan_id"]
    [diff] = [d for d in plan["diffs"] if d["path"] == SCHEDULE]
    assert "+  - source: raw.orders" in diff["unified"]


def test_a_late_source_with_no_orchestration_keeps_the_existing_wording(
    tmp_path: Path,
):
    root, warehouse = _arrive(tmp_path, "late")
    diagnosis = _one(_diagnose(root, warehouse))
    [step] = _steps(diagnosis, "reread_after_late_rows")

    assert "edits" not in step
    assert "not a project file" in step["purpose"]
    assert step["command"] == "dex maintain incidents fct_orders"


def test_orchestration_with_no_schedule_file_keeps_the_existing_wording(
    tmp_path: Path,
):
    root, warehouse = _arrive(tmp_path, "late")
    _orchestrate(root, warehouse, None)
    [step] = _steps(_one(_diagnose(root, warehouse)), "reread_after_late_rows")

    assert "not a project file" in step["purpose"]


def test_an_already_observed_source_names_a_later_cron_or_a_deadline(
    tmp_path: Path,
):
    root, warehouse = _arrive(tmp_path, "late")
    _orchestrate(root, warehouse, ARRIVAL_SCHEDULE + OBSERVED)
    [step] = _steps(_one(_diagnose(root, warehouse)), "schedule_after_arrival")

    assert "edits" not in step
    assert step["entry"] == f"{SCHEDULE}:4"
    assert "later cron" in step["purpose"]
    assert "freshness.deadline on shipped_at" in step["purpose"]
    assert "on_cron 0 * * * * (UTC)" in step["purpose"]
    assert step["command"].startswith("dex transform plan")


def test_a_schedule_that_does_not_load_names_no_edit(tmp_path: Path):
    root, warehouse = _arrive(tmp_path, "late")
    _orchestrate(root, warehouse, "version: 2\nentries: []\n")
    [step] = _steps(_one(_diagnose(root, warehouse)), "reread_after_late_rows")

    assert "edits" not in step
    assert f"{SCHEDULE} does not load" in step["purpose"]


# --- the parent built after its child -------------------------------------------------


def test_a_parent_on_a_default_cron_is_moved_behind_its_child(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
):
    root, warehouse = _build(tmp_path, Shop(builds=_split(parent_last=True)))
    _orchestrate(root, warehouse, SPLIT_SCHEDULE)
    diagnosis = _one(_diagnose(root, warehouse))
    [step] = _steps(diagnosis, "schedule_parent_downstream")

    assert (step["model"], step["parent"]) == ("fct_orders", "dim_status")
    assert step["entry"] == f"{SCHEDULE}:12"
    content = _edited(step)
    entries = {e.name: e for e in load_schedule(content).models()}
    assert entries["dim_status"].trigger == "downstream"
    assert entries["dim_status"].cron is None
    # Only the parent's entry moved.
    assert entries["fct_orders"].text == load_schedule(SPLIT_SCHEDULE).models()[0].text
    assert content.startswith("# Kept by hand: the dimension's job runs on its own.")
    assert not _steps(diagnosis, "order_parent_before_child")

    plan = _planned(root, step, monkeypatch, capsys)
    assert plan["status"] == "ok", plan["errors"]
    assert plan["data"]["plan_id"]
    [diff] = [d for d in plan["diffs"] if d["path"] == SCHEDULE]
    assert '-    cron: "50 * * * *"' in diff["unified"]


def test_a_parent_whose_cron_is_declared_keeps_its_trigger(tmp_path: Path):
    root, warehouse = _build(tmp_path, Shop(builds=_split(parent_last=True)))
    declared = SPLIT_SCHEDULE.replace(
        '"50 * * * *"\n    tz: UTC\n    evidence: {kind: default}',
        '"50 * * * *"\n    tz: UTC\n'
        "    evidence: {kind: declaration, field: freshness.max_lag}",
    )
    assert declared != SPLIT_SCHEDULE
    _orchestrate(root, warehouse, declared)
    diagnosis = _one(_diagnose(root, warehouse))
    [step] = _steps(diagnosis, "order_parent_before_child")

    assert "edits" not in step
    assert f"{SCHEDULE} names no edit" in step["purpose"]
    assert "dim_status is triggered on_cron 50 * * * * (UTC)" in step["purpose"]
    assert step["command"] == "dex maintain incidents fct_orders"


def test_a_parent_built_after_its_child_with_no_orchestration_keeps_the_wording(
    tmp_path: Path,
):
    root, warehouse = _build(tmp_path, Shop(builds=_split(parent_last=True)))
    [step] = _steps(_one(_diagnose(root, warehouse)), "order_parent_before_child")

    assert "edits" not in step
    assert "not a project file" in step["purpose"]


def test_the_named_edit_carries_no_value_from_the_data(tmp_path: Path):
    root, warehouse = _arrive(tmp_path, "late")
    _orchestrate(root, warehouse, ARRIVAL_SCHEDULE)
    data = _diagnose(root, warehouse)
    [step] = _steps(_one(data), "observe_late_source")
    text = json.dumps(step)

    # Names, crons and counts only: no order id, amount or timestamp.
    for value in ("order_id", "amount", "2026-"):
        assert value not in text


# --- the review's cases ---------------------------------------------------------------


def test_a_parent_made_downstream_keeps_its_partitions_and_freshness_window(
    tmp_path: Path,
):
    root, warehouse = _build(tmp_path, Shop(builds=_split(parent_last=True)))
    kept = SPLIT_SCHEDULE.replace(
        '    cron: "50 * * * *"\n    tz: UTC\n    evidence: {kind: default}\n',
        '    cron: "50 * * * *"\n    tz: UTC\n'
        "    freshness:\n      kind: materialized_within\n      fail_window: 6h\n"
        '    partitions: {grain: day, start: "2026-01-01", column: updated_at}\n'
        "    evidence: {kind: default}\n",
    )
    assert kept != SPLIT_SCHEDULE
    _orchestrate(root, warehouse, kept)
    [step] = _steps(_one(_diagnose(root, warehouse)), "schedule_parent_downstream")
    parent = {e.name: e for e in load_schedule(_edited(step)).models()}["dim_status"]

    assert parent.trigger == "downstream"
    assert (parent.cron, parent.tz) == (None, None)
    assert parent.freshness is not None
    assert parent.freshness.kind == "materialized_within"
    assert parent.freshness.fail_window == 6 * 3600
    assert parent.partitions is not None
    assert (parent.partitions.grain, parent.partitions.column) == ("day", "updated_at")


def test_a_parent_with_a_deadline_policy_is_not_made_downstream(tmp_path: Path):
    root, warehouse = _build(tmp_path, Shop(builds=_split(parent_last=True)))
    deadline = SPLIT_SCHEDULE.replace(
        '    cron: "50 * * * *"\n    tz: UTC\n    evidence: {kind: default}\n',
        '    cron: "50 * * * *"\n    tz: UTC\n'
        "    freshness:\n      kind: materialized_by\n"
        '      deadline_cron: "0 7 * * *"\n      lower_bound_delta: 2h\n'
        "    evidence: {kind: default}\n",
    )
    _orchestrate(root, warehouse, deadline)
    diagnosis = _one(_diagnose(root, warehouse))
    [step] = _steps(diagnosis, "order_parent_before_child")

    assert "edits" not in step
    assert "materialized_by deadline" in step["purpose"]
    assert not _steps(diagnosis, "schedule_parent_downstream")


def test_a_flow_style_parent_entry_says_the_edit_could_not_be_written(
    tmp_path: Path,
):
    root, warehouse = _build(tmp_path, Shop(builds=_split(parent_last=True)))
    flow = SPLIT_SCHEDULE.replace(
        '  - model: dim_status\n    trigger: on_cron\n    cron: "50 * * * *"\n'
        "    tz: UTC\n    evidence: {kind: default}\n",
        "  - {model: dim_status, trigger: none}\n",
    )
    assert flow != SPLIT_SCHEDULE
    _orchestrate(root, warehouse, flow)
    [step] = _steps(_one(_diagnose(root, warehouse)), "order_parent_before_child")

    assert "edits" not in step
    assert "could not be written" in step["purpose"]
    assert "flow mapping" in step["purpose"]
    assert "not one this schedule orders" not in step["purpose"]


def test_with_observation_off_no_observation_edit_is_named(tmp_path: Path):
    root, warehouse = _arrive(tmp_path, "late")
    _orchestrate(root, warehouse, ARRIVAL_SCHEDULE)
    config = root / ".dex" / "config.yml"
    config.write_text(
        config.read_text(encoding="utf-8") + "  observation:\n    enabled: false\n",
        encoding="utf-8",
    )
    diagnosis = _one(_diagnose(root, warehouse))
    [step] = _steps(diagnosis, "schedule_after_arrival")

    assert "edits" not in step
    assert "orchestration.observation.enabled is false" in step["purpose"]
    assert "later cron" in step["purpose"]
    assert not _steps(diagnosis, "observe_late_source")


def test_an_observation_edit_that_cannot_be_spliced_keeps_the_reread_step(
    tmp_path: Path,
):
    root, warehouse = _arrive(tmp_path, "late")
    flow = (
        "version: 1\n"
        'entries: [{model: fct_orders, trigger: on_cron, cron: "0 * * * *", '
        "tz: UTC}]\n"
    )
    _orchestrate(root, warehouse, flow)
    diagnosis = _one(_diagnose(root, warehouse))
    [step] = _steps(diagnosis, "reread_after_late_rows")

    assert "edits" not in step
    assert "could not be written as an edit" in step["purpose"]
    assert not _steps(diagnosis, "schedule_after_arrival")


def test_a_schedule_reached_through_a_link_is_not_read(tmp_path: Path):
    root, warehouse = _arrive(tmp_path, "late")
    _orchestrate(root, warehouse, None)
    outside = tmp_path / "elsewhere.yml"
    outside.write_text(ARRIVAL_SCHEDULE, encoding="utf-8")
    try:
        (root / SCHEDULE).symlink_to(outside)
    except OSError:
        pytest.skip("this platform does not let the test create a symbolic link")
    [step] = _steps(_one(_diagnose(root, warehouse)), "reread_after_late_rows")

    assert "edits" not in step
    assert "is not a file an orchestration_yml edit writes" in step["purpose"]


def test_a_schedule_whose_comment_holds_a_credential_is_not_repeated(
    tmp_path: Path,
):
    root, warehouse = _arrive(tmp_path, "late")
    secret = "# api_token: abcd1234efgh5678ijkl9012mnop3456qrst\n"  # noqa: S105 - a fake token the check must withhold
    _orchestrate(root, warehouse, secret + ARRIVAL_SCHEDULE)
    data = _diagnose(root, warehouse)
    [step] = _steps(_one(data), "reread_after_late_rows")

    assert "edits" not in step
    assert "reads as holding a credential" in step["purpose"]
    assert "abcd1234" not in json.dumps(data)
