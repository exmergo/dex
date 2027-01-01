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

from ..transform.schedule_helpers import airflow
from .test_diagnose_arrival import _arrive
from .test_diagnose_kinds import Shop, _build, _one, _split

pytest.importorskip("duckdb")

ORCH = "orchestration"
SCHEDULE = f"{ORCH}/dex_schedule.yml"

#: The fact on a cron, its staging model and dimension following it. The
#: dimension is triggered on a cron of its own by default, which is how a
#: separate job can build it after the fact.
#: The comment Dex writes at the top of the file: the only kind a repair step
#: repeats, since any other comment is free text.
HEADER = """\
# Derived by `dex transform plan` from the models' declarations.
# An entry edited by hand stands: the next plan reports it and derives
# around it.
"""

SPLIT_SCHEDULE = (
    HEADER
    + """\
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
)

ARRIVAL_SCHEDULE = (
    HEADER
    + """\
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
)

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

    return _diagnose_printed(root, warehouse)[0]


def _diagnose_printed(root: Path, warehouse: Path) -> tuple[dict[str, Any], str]:
    """The envelope's data and the whole envelope as the CLI prints it, so a
    secret test covers warnings, notes and errors as well as ``data``."""

    if (root / ".dex" / "config.yml").is_file():
        engine = DexEngine.from_repo(str(root))
    else:
        engine = DexEngine(connector="duckdb", path=str(warehouse), repo_root=str(root))
    with engine:
        result = engine.diagnose()
    assert isinstance(result, DiagnoseResult)
    envelope = to_envelope(result)
    return envelope.data, json.dumps(envelope.model_dump(mode="json"))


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
    # Every other byte of the file is kept, Dex's header included, and the edit
    # names the file it was written against.
    assert content.startswith(ARRIVAL_SCHEDULE)
    assert step["edits"]["edits"][0]["base_sha256"]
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
    assert step["entry"] == f"{SCHEDULE}:6"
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
    assert step["entry"] == f"{SCHEDULE}:14"
    content = _edited(step)
    entries = {e.name: e for e in load_schedule(content).models()}
    assert entries["dim_status"].trigger == "downstream"
    assert entries["dim_status"].cron is None
    # Only the parent's entry moved.
    assert entries["fct_orders"].text == load_schedule(SPLIT_SCHEDULE).models()[0].text
    assert content.startswith(HEADER)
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


def test_an_airflow_project_names_no_observation(tmp_path: Path):
    # The DAGs ignore source entries: observing one would hold no run back.
    root, warehouse = _arrive(tmp_path, "late")
    _orchestrate(root, warehouse, ARRIVAL_SCHEDULE)
    airflow(root)
    diagnosis = _one(_diagnose(root, warehouse))
    [step] = _steps(diagnosis, "schedule_after_arrival")

    assert "edits" not in step
    assert "DAGs ignore source entries" in step["purpose"]
    assert "later cron" in step["purpose"]
    assert "freshness.deadline on shipped_at" in step["purpose"]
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


def test_a_schedule_refused_between_its_two_reads_is_not_read(
    tmp_path: Path, monkeypatch
):
    """The file is read through the surface twice: once to see it is there,
    once for the bytes. A path the surface refuses only by the second read (a
    link put in its place, the root renamed to another spelling) is reported
    as the first read reports it, and no PlanError escapes the diagnosis."""

    from exmergo_dex_core.maintain.diagnose_kinds import _schedule_of
    from exmergo_dex_core.transform.orchestration_edits import OrchestrationSurface
    from exmergo_dex_core.transform.plans import PlanError

    _orchestrate(tmp_path, tmp_path / "warehouse.duckdb", ARRIVAL_SCHEDULE)
    contained = OrchestrationSurface.contained
    calls: list[str] = []

    def refused_the_second_time(self, rel_path):
        calls.append(rel_path)
        if len(calls) > 1:
            raise PlanError(f"'{rel_path}' changed between the reads")
        return contained(self, rel_path)

    monkeypatch.setattr(OrchestrationSurface, "contained", refused_the_second_time)
    with DexEngine.from_repo(str(tmp_path)) as engine:
        read = _schedule_of(engine)

    assert calls == [SCHEDULE, SCHEDULE]
    assert read is not None
    assert read.file is None
    assert read.text == ""
    assert read.problem is not None
    assert "is not a file an orchestration_yml edit writes" in read.problem


def test_a_schedule_with_a_hand_written_comment_is_not_repeated(tmp_path: Path):
    root, warehouse = _arrive(tmp_path, "late")
    # A short credential in a free-form comment reads like any other note.
    secret = "# password hunter2\n"  # noqa: S105 - a fake secret the step must withhold
    _orchestrate(root, warehouse, secret + ARRIVAL_SCHEDULE)
    data, printed = _diagnose_printed(root, warehouse)
    [step] = _steps(_one(data), "reread_after_late_rows")

    assert "edits" not in step
    assert "holds a comment Dex did not write" in step["purpose"]
    assert "hunter2" not in printed


def test_a_hash_inside_a_quoted_value_is_not_a_comment():
    from exmergo_dex_core.maintain.diagnose_kinds import _foreign_comment

    assert not _foreign_comment(HEADER + 'jobs:\n  - name: "nightly #2"\n')
    assert not _foreign_comment("jobs:\n  - name: 'it''s #2'\n")
    assert _foreign_comment('jobs:\n  - name: "nightly"  # note\n')
    assert _foreign_comment("  # indented note\n")


def test_a_schedule_with_the_other_line_endings_is_not_repeated(tmp_path: Path):
    import os

    # Apply writes the platform's line endings: a file with the other ones
    # would change on every line.
    other = "\n" if os.linesep == "\r\n" else "\r\n"
    root, warehouse = _arrive(tmp_path, "late")
    _orchestrate(root, warehouse, None)
    (root / SCHEDULE).write_bytes(ARRIVAL_SCHEDULE.replace("\n", other).encode())
    [step] = _steps(_one(_diagnose(root, warehouse)), "reread_after_late_rows")

    assert "edits" not in step
    name = "LF" if other == "\n" else "CRLF"
    assert f"written with {name} line endings" in step["purpose"]


def test_a_schedule_changed_after_diagnosis_is_refused_by_the_plan(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
):
    root, warehouse = _arrive(tmp_path, "late")
    _orchestrate(root, warehouse, ARRIVAL_SCHEDULE)
    [step] = _steps(_one(_diagnose(root, warehouse)), "observe_late_source")
    # A teammate moves another entry's cron after diagnosis read the file.
    (root / SCHEDULE).write_text(
        ARRIVAL_SCHEDULE.replace('"0 * * * *"', '"30 * * * *"'), encoding="utf-8"
    )

    plan = _planned(root, step, monkeypatch, capsys)
    assert plan["status"] == "error"
    assert "has changed since this edit was written" in json.dumps(plan["errors"])
    assert '"30 * * * *"' in (root / SCHEDULE).read_text(encoding="utf-8")


def test_base_sha256_is_refused_on_any_other_edit_kind(tmp_path: Path):
    from exmergo_dex_core.transform.native_semantic import edits_from_payload

    payload = tmp_path / "edits.json"
    payload.write_text(
        json.dumps(
            {
                "edits": [
                    {
                        "path": "models/a.sql",
                        "kind": "model_sql",
                        "content": "select 1",
                        "base_sha256": "0" * 64,
                    }
                ]
            }
        ),
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match="only an orchestration_yml edit takes"):
        edits_from_payload(str(payload))


def test_a_downstream_child_does_not_lose_the_only_cron(tmp_path: Path):
    root, warehouse = _build(tmp_path, Shop(builds=_split(parent_last=True)))
    # The dimension holds the schedule's only cron; the fact follows it.
    only = SPLIT_SCHEDULE.replace(
        '  - model: fct_orders\n    trigger: on_cron\n    cron: "0 * * * *"\n'
        "    tz: UTC\n    evidence: {kind: default}\n",
        "  - model: fct_orders\n    trigger: downstream\n"
        "    evidence: {kind: consumer}\n",
    )
    assert only != SPLIT_SCHEDULE
    _orchestrate(root, warehouse, only)
    diagnosis = _one(_diagnose(root, warehouse))

    assert not _steps(diagnosis, "schedule_parent_downstream")
    [step] = _steps(diagnosis, "order_parent_before_child")
    assert "no edit is proposed" in step["purpose"]
    assert "find what started it" not in step["purpose"]


def test_a_parent_written_by_its_bare_name_is_not_added_twice(tmp_path: Path):
    from types import SimpleNamespace

    from exmergo_dex_core.maintain import diagnose_kinds as dk

    # The component reads `dim_status` as its latest version, dim_status.v2.
    text = SPLIT_SCHEDULE
    schedule = dk.ScheduleRead(SCHEDULE, text, load_schedule(text), sha256="x")
    candidate = SimpleNamespace(
        evidence={"parent": "dim_status.v2", "child": "fct_orders"}
    )
    step = dk._schedule_step(candidate, schedule)  # type: ignore[arg-type]

    assert step["code"] == "order_parent_before_child"
    assert "edits" not in step
    assert "by its bare name" in step["purpose"]


def test_a_consumer_with_no_trigger_gets_no_observation_edit(tmp_path: Path):
    root, warehouse = _arrive(tmp_path, "late")
    none = ARRIVAL_SCHEDULE.replace(
        '    trigger: on_cron\n    cron: "0 * * * *"\n    tz: UTC\n',
        "    trigger: none\n",
    )
    assert none != ARRIVAL_SCHEDULE
    _orchestrate(root, warehouse, none)
    diagnosis = _one(_diagnose(root, warehouse))
    [step] = _steps(diagnosis, "reread_after_late_rows")

    assert "edits" not in step
    assert "fct_orders is triggered `none`" in step["purpose"]
    assert not _steps(diagnosis, "observe_late_source")


def test_an_observed_source_with_observation_off_says_so(tmp_path: Path):
    root, warehouse = _arrive(tmp_path, "late")
    _orchestrate(root, warehouse, ARRIVAL_SCHEDULE + OBSERVED)
    config = root / ".dex" / "config.yml"
    config.write_text(
        config.read_text(encoding="utf-8") + "  observation:\n    enabled: false\n",
        encoding="utf-8",
    )
    [step] = _steps(_one(_diagnose(root, warehouse)), "schedule_after_arrival")

    assert "orchestration.observation.enabled is false" in step["purpose"]
    assert "saw an update" not in step["purpose"]


def test_a_parent_policy_written_through_an_alias_is_kept(tmp_path: Path):
    root, warehouse = _build(tmp_path, Shop(builds=_split(parent_last=True)))
    aliased = SPLIT_SCHEDULE.replace(
        "  - model: stg_orders\n    trigger: downstream\n",
        "  - model: stg_orders\n    trigger: downstream\n"
        '    partitions: &days {grain: day, start: "2026-01-01"}\n',
    ).replace(
        '    cron: "50 * * * *"\n    tz: UTC\n    evidence: {kind: default}\n',
        '    cron: "50 * * * *"\n    tz: UTC\n    partitions: *days\n'
        "    evidence: {kind: default}\n",
    )
    assert aliased.count("days") == 2
    _orchestrate(root, warehouse, aliased)
    [step] = _steps(_one(_diagnose(root, warehouse)), "schedule_parent_downstream")
    parent = {e.name: e for e in load_schedule(_edited(step)).models()}["dim_status"]

    assert parent.partitions is not None
    assert parent.partitions.grain == "day"


def test_a_date_yaml_cannot_construct_keeps_the_diagnosis(tmp_path: Path):
    root, warehouse = _arrive(tmp_path, "late")
    bad = ARRIVAL_SCHEDULE.replace(
        "    evidence: {kind: consumer}\n",
        "    partitions: {grain: day, start: 2026-02-30}\n"
        "    evidence: {kind: consumer}\n",
    )
    assert bad != ARRIVAL_SCHEDULE
    _orchestrate(root, warehouse, bad)
    [step] = _steps(_one(_diagnose(root, warehouse)), "reread_after_late_rows")

    assert f"{SCHEDULE} does not load" in step["purpose"]


# --- the third review's cases ---------------------------------------------------------


@pytest.mark.parametrize(
    "line",
    [
        # A quote that opens no scalar hides nothing after it.
        "  - name: event's # password hunter2'\n",
        "  - name: producer' # password hunter2'\n",
    ],
)
def test_a_comment_after_a_stray_quote_is_still_a_comment(line: str):
    from exmergo_dex_core.maintain.diagnose_kinds import _foreign_comment

    assert _foreign_comment("jobs:\n" + line)


def test_a_comment_after_a_stray_quote_never_reaches_the_envelope(tmp_path: Path):
    root, warehouse = _arrive(tmp_path, "late")
    hidden = ARRIVAL_SCHEDULE.replace(
        "    evidence: {kind: consumer}\n",
        "    evidence: {kind: consumer}  # it's the loader's # password hunter2'\n",
    )
    assert hidden != ARRIVAL_SCHEDULE
    _orchestrate(root, warehouse, hidden)
    data, printed = _diagnose_printed(root, warehouse)

    assert not _steps(_one(data), "observe_late_source")
    assert "hunter2" not in printed


def test_a_credential_in_a_value_is_not_repeated(tmp_path: Path):
    root, warehouse = _arrive(tmp_path, "late")
    valued = ARRIVAL_SCHEDULE.replace(
        "    evidence: {kind: consumer}\n",
        '    evidence: {kind: declaration, field: "password=hunter2"}\n',
    )
    assert valued != ARRIVAL_SCHEDULE
    load_schedule(valued)
    _orchestrate(root, warehouse, valued)
    data, printed = _diagnose_printed(root, warehouse)
    [step] = _steps(_one(data), "reread_after_late_rows")

    assert "holds a value Dex does not write" in step["purpose"]
    assert "hunter2" not in printed


@pytest.mark.parametrize(
    ("before", "after"),
    [
        # A short secret that reads like a name passes every character rule;
        # only the slot's own vocabulary tells it apart.
        (
            "    evidence: {kind: consumer}\n",
            "    evidence: {kind: declaration, field: hunter2}\n",
        ),
        (
            "    evidence: {kind: consumer}\n",
            "    evidence: {kind: consumer}\n    not_carried: [hunter2]\n",
        ),
    ],
    ids=["evidence_field", "not_carried"],
)
def test_a_value_dex_does_not_write_is_not_repeated(
    tmp_path: Path, before: str, after: str
):
    root, warehouse = _arrive(tmp_path, "late")
    valued = ARRIVAL_SCHEDULE.replace(before, after)
    assert valued != ARRIVAL_SCHEDULE
    load_schedule(valued)
    _orchestrate(root, warehouse, valued)
    data, printed = _diagnose_printed(root, warehouse)
    [step] = _steps(_one(data), "reread_after_late_rows")

    assert "edits" not in step
    assert "holds a value Dex does not write" in step["purpose"]
    assert "hunter2" not in printed


def test_a_job_selecting_anything_but_dex_tests_is_not_repeated():
    from exmergo_dex_core.maintain.diagnose_kinds import _unsafe_value

    text = (
        "version: 1\nentries: []\njobs:\n  - name: hunter2\n    cron: '0 6 * * *'\n"
        "    tz: UTC\n    select: tag:hunter2\n"
    )
    load_schedule(text)
    assert _unsafe_value(text)
    assert not _unsafe_value(text.replace("tag:hunter2", "tag:dex_scheduled"))


def test_a_downstream_consumer_gets_no_observation_edit(tmp_path: Path):
    root, warehouse = _arrive(tmp_path, "late")
    orphan = ARRIVAL_SCHEDULE.replace(
        '    trigger: on_cron\n    cron: "0 * * * *"\n    tz: UTC\n'
        "    evidence: {kind: default}\n",
        "    trigger: downstream\n    evidence: {kind: consumer}\n",
    )
    assert orphan != ARRIVAL_SCHEDULE
    _orchestrate(root, warehouse, orphan)
    diagnosis = _one(_diagnose(root, warehouse))

    assert not _steps(diagnosis, "observe_late_source")
    [step] = _steps(diagnosis, "reread_after_late_rows")
    assert "fct_orders is triggered `downstream`" in step["purpose"]


def test_a_consumer_written_by_its_bare_name_is_not_guessed(tmp_path: Path):
    from types import SimpleNamespace

    from exmergo_dex_core.maintain import diagnose_kinds as dk

    text = ARRIVAL_SCHEDULE
    schedule = dk.ScheduleRead(SCHEDULE, text, load_schedule(text), sha256="x")
    candidate = SimpleNamespace(
        evidence={"late_rows": 4, "capture_column": "loaded_at"},
        relation="dev.raw.orders",
    )
    work = SimpleNamespace(
        found=SimpleNamespace(
            model="fct_orders.v1", models={"fct_orders.v1": "fct_orders.v1"}
        )
    )
    step = dk._arrival_step(candidate, work, schedule, "raw.orders")  # type: ignore[arg-type]

    assert step["code"] == "reread_after_late_rows"
    assert "by its bare name" in step["purpose"]


def test_a_child_written_by_its_bare_name_is_not_guessed():
    from types import SimpleNamespace

    from exmergo_dex_core.maintain import diagnose_kinds as dk

    text = SPLIT_SCHEDULE
    schedule = dk.ScheduleRead(SCHEDULE, text, load_schedule(text), sha256="x")
    candidate = SimpleNamespace(
        evidence={"parent": "dim_status", "child": "fct_orders.v1"}
    )
    step = dk._schedule_step(candidate, schedule)  # type: ignore[arg-type]

    assert step["code"] == "order_parent_before_child"
    assert "bare name" in step["purpose"]


def test_line_endings_changed_after_diagnosis_are_refused_by_the_plan(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
):
    import os

    root, warehouse = _arrive(tmp_path, "late")
    _orchestrate(root, warehouse, ARRIVAL_SCHEDULE)
    [step] = _steps(_one(_diagnose(root, warehouse)), "observe_late_source")
    # Same text, the other line endings: text-mode hashes cannot tell.
    native = "\r\n" if os.linesep == "\r\n" else "\n"
    other = "\n" if native == "\r\n" else "\r\n"
    (root / SCHEDULE).write_bytes(ARRIVAL_SCHEDULE.replace("\n", other).encode())

    plan = _planned(root, step, monkeypatch, capsys)
    assert plan["status"] == "error"
    assert "has changed since this edit was written" in json.dumps(plan["errors"])
