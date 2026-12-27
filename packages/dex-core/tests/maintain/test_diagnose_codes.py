"""``DexEngine.diagnose_codes`` (#1730): a diagnosis reduced to codes, on an
engine pinned to values-free mode.

The projects are :mod:`.test_diagnose`'s: a manifest naming a source, the staging
model reading it and a ``unique`` test, Elementary's tables holding the test's
runs, and the loader's relation, with the batch loaded twice or not. The
incident source here is the caller's own (the Dagster sensor's check history),
folded alone, so Elementary's tables are never read.
"""

from __future__ import annotations

import ast
import json
import threading
import typing
from datetime import UTC, datetime, timedelta
from enum import Enum
from pathlib import Path
from typing import Any

import pytest
from pydantic import Field, ValidationError

from exmergo_dex_core import DexEngine
from exmergo_dex_core.config import Budget, DexConfig
from exmergo_dex_core.maintain import diagnose as diagnose_mod
from exmergo_dex_core.maintain import diagnosis_codes as dc
from exmergo_dex_core.maintain import incident_sources
from exmergo_dex_core.maintain.incident_sources import ExtraSource
from exmergo_dex_core.maintain.incidents import SourceHistory
from exmergo_dex_core.maintain.observations import Observation, RunRef, Subject
from exmergo_dex_core.storage import FilesystemStore
from exmergo_dex_core.values_free import (
    INTERNAL_COMMANDS,
    ResultMode,
    ValuesFreeError,
    in_reduced_scope,
    reduced_scope,
    require_allowed,
)

from .test_diagnose import TEST, _project

duckdb = pytest.importorskip("duckdb")

SRC = Path(diagnose_mod.__file__).parent


def _source(*outcomes: str) -> ExtraSource:
    """The caller's own source: one evaluation per run, oldest first."""

    now = datetime.now(UTC).replace(microsecond=0)
    runs = tuple(
        RunRef(run=f"run-{n}", sequence=n, at=now - timedelta(hours=len(outcomes) - n))
        for n in range(1, len(outcomes) + 1)
    )
    observations = tuple(
        Observation(
            subject=Subject.of(TEST),
            test=TEST,
            outcome=outcome,  # type: ignore[arg-type]
            source="dagster",
            run=run.run,
            sequence=run.sequence,
            at=run.at,
            severity="ERROR",
        )
        for run, outcome in zip(runs, outcomes, strict=True)
    )
    return ExtraSource(
        "dagster", observations, SourceHistory(name="dagster", runs=runs)
    )


def _engine(root: Path, warehouse: Path, **kwargs: Any) -> DexEngine:
    return DexEngine(
        connector="duckdb",
        path=str(warehouse),
        repo_root=str(root),
        result_mode=ResultMode.VALUES_FREE,
        **kwargs,
    )


# --- acceptance: the loader's batch loaded twice, and the same with none ---------


def test_a_values_free_engine_names_the_batch_loaded_twice(tmp_path: Path):
    root, warehouse, _ = _project(tmp_path, duplicated=True)
    engine = _engine(root, warehouse, store=FilesystemStore(root / ".dex"))

    result = engine.diagnose_codes(
        extra=[_source("good", "bad", "bad")], exclusive=True
    )

    [diagnosis] = result.diagnoses
    assert diagnosis.status is dc.Status.DIAGNOSED
    assert diagnosis.verdict is dc.Verdict.CAUSE
    [cause] = diagnosis.causes
    assert (cause.kind, cause.check, cause.finding) == (
        "duplicate_load",
        dc.CheckCode.GRAIN_AXIS,
        "declared_grain_not_unique",
    )
    assert cause.relation == "dev.raw.order_items"
    assert cause.columns == ("order_item_id",)
    assert diagnosis.after_run == "run-1"
    assert diagnosis.through_run == "run-2"
    assert diagnosis.incident.first_run == "run-2"
    assert diagnosis.incident.id == dc.incident_id("unique_id", TEST, "run-2")
    [step] = diagnosis.next_steps
    assert step.code == "keep_one_row_per_key"
    assert step.relation == "dev.raw.order_items"
    assert step.model == "stg_order_items"
    assert diagnosis.spend.paradigm is not None
    assert diagnosis.spend.paradigm.value == "free_local"
    assert diagnosis.spend.lock_scope == "host"


def test_a_clean_batch_rules_the_loader_out(tmp_path: Path):
    root, warehouse, _ = _project(tmp_path, duplicated=False)

    [diagnosis] = (
        _engine(root, warehouse)
        .diagnose_codes(extra=[_source("good", "bad")], exclusive=True)
        .diagnoses
    )

    assert diagnosis.verdict is dc.Verdict.NO_CAUSE
    assert diagnosis.causes == ()
    [loader] = [c for c in diagnosis.ruled_out if c.kind == "duplicate_load"]
    assert loader.reason == "still_unique"


def test_a_failure_with_no_pass_before_it_reads_after_unknown(tmp_path: Path):
    root, warehouse, _ = _project(tmp_path, duplicated=True)

    [diagnosis] = (
        _engine(root, warehouse)
        .diagnose_codes(extra=[_source("bad")], exclusive=True)
        .diagnoses
    )

    assert diagnosis.after_run == "unknown"
    assert diagnosis.through_run == "run-1"
    assert [c.kind for c in diagnosis.causes] == ["duplicate_load"]


def test_an_exclusive_read_leaves_elementary_unread(tmp_path: Path):
    # Elementary's tables say the test failed at inv-3: read, they would open
    # an incident at inv-3, not at the caller's run-2.
    root, warehouse, _ = _project(tmp_path, duplicated=True)
    engine = DexEngine(connector="duckdb", path=str(warehouse), repo_root=str(root))

    got = incident_sources.read(engine, extra=[_source("good", "bad")], exclusive=True)

    sources = got.result.sources
    assert sources["elementary"]["status"] == "missing"
    assert sources["elementary"]["reason_code"] == incident_sources.SUPERSEDED
    assert sources["dbt_run_results"]["reason_code"] == incident_sources.SUPERSEDED
    assert sources["dagster"] == {"status": "read", "name": "dagster", "runs": 2}
    assert got.result.price == {"estimate": None, "settled": None}
    [incident] = got.result.incidents
    assert incident["first_observed"]["run"] == "run-2"
    assert incident["opening_source"] == "dagster"
    assert got.result.window["count"] == 2


def test_an_extra_source_is_keyed_by_the_tests_claim(tmp_path: Path):
    root, warehouse, _ = _project(tmp_path, duplicated=True)
    manifest = json.loads((root / "target" / "manifest.json").read_text())
    manifest["nodes"][TEST]["config"]["meta"] = {"dex": {"claim": "grain-claim-1"}}
    engine = DexEngine(connector="duckdb", path=str(warehouse), repo_root=str(root))

    got = incident_sources.read(
        engine, extra=[_source("good", "bad")], exclusive=True, manifest=manifest
    )

    [incident] = got.result.incidents
    assert incident["subject"] == {"kind": "claim", "key": "grain-claim-1"}


def test_an_extra_source_may_not_take_a_readers_name(tmp_path: Path):
    root, warehouse, _ = _project(tmp_path, duplicated=True)
    engine = DexEngine(connector="duckdb", path=str(warehouse), repo_root=str(root))
    taken = _source("bad")
    renamed = ExtraSource("elementary", taken.observations, taken.history)

    with pytest.raises(ValueError, match="elementary"):
        incident_sources.read(engine, extra=[renamed], exclusive=True)


# --- the mode: the entry is admitted, the command is not ----------------------------


def test_the_command_itself_stays_refused_in_values_free_mode(tmp_path: Path):
    root, warehouse, _ = _project(tmp_path, duplicated=True)
    engine = _engine(root, warehouse)

    with pytest.raises(ValuesFreeError):
        engine.diagnose()
    with pytest.raises(ValuesFreeError):
        engine.incidents()


def test_the_cli_command_stays_refused_in_values_free_mode(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
):
    from exmergo_dex_core.cli import main

    root, warehouse, _ = _project(tmp_path, duplicated=True)
    code = main(
        [
            "maintain",
            "diagnose",
            "--values-free",
            "--connector",
            "duckdb",
            "--path",
            str(warehouse),
            "--repo-root",
            str(root),
        ]
    )

    envelope = json.loads(capsys.readouterr().out)
    assert code != 0
    assert envelope["data"]["code"] == "command_not_values_free"


def test_the_reduced_scope_admits_only_the_internal_commands():
    mode = ResultMode.VALUES_FREE
    with pytest.raises(ValuesFreeError):
        require_allowed(mode, "maintain diagnose")
    with reduced_scope("diagnose_codes"):
        assert in_reduced_scope() == "diagnose_codes"
        for command in INTERNAL_COMMANDS:
            require_allowed(mode, command)
        with pytest.raises(ValuesFreeError):
            require_allowed(mode, "maintain check")
        with pytest.raises(ValuesFreeError):
            require_allowed(mode, "explore semantic values")
    assert in_reduced_scope() is None
    with pytest.raises(ValuesFreeError):
        require_allowed(mode, "maintain diagnose")
    # The Dex verify checks' internal command (#1728) is no CLI command.
    with pytest.raises(ValuesFreeError):
        require_allowed(mode, "maintain verify")


def test_a_thread_that_did_not_open_the_scope_is_not_inside_it():
    seen: list[BaseException | None] = []

    def other() -> None:
        try:
            require_allowed(ResultMode.VALUES_FREE, "maintain diagnose")
        except ValuesFreeError as error:
            seen.append(error)
        else:
            seen.append(None)

    with reduced_scope("diagnose_codes"):
        thread = threading.Thread(target=other)
        thread.start()
        thread.join()

    assert isinstance(seen[0], ValuesFreeError)


# --- spend --------------------------------------------------------------------------


def _billed(monkeypatch: pytest.MonkeyPatch) -> None:
    from exmergo_dex_core.envelope import Paradigm

    monkeypatch.setattr(
        DexEngine, "paradigm", property(lambda self: Paradigm.BYTES_SCANNED)
    )


def test_a_billed_connector_with_no_committed_ceiling_spends_nothing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    root, warehouse, _ = _project(tmp_path, duplicated=True)
    store = FilesystemStore(root / ".dex")
    engine = _engine(root, warehouse, store=store, confirmed=True)
    _billed(monkeypatch)
    opened: list[str] = []
    monkeypatch.setattr(engine, "_adapter", lambda *a, **k: opened.append("x"))

    with pytest.raises(dc.DiagnoseCodesError) as raised:
        engine.diagnose_codes(extra=[_source("good", "bad")], exclusive=True)

    assert raised.value.code == "no_committed_budget"
    assert opened == []
    assert not (root / ".dex" / "spend.jsonl").exists()


def test_a_billed_connector_with_a_committed_ceiling_runs_and_records_the_lock(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    from exmergo_dex_core.envelope import Paradigm
    from exmergo_dex_core.guards.cost_guard import CostGate
    from exmergo_dex_core.maintain import drift as drift_mod

    root, warehouse, _ = _project(tmp_path, duplicated=True)
    config = DexConfig(connector="duckdb", budget=Budget(ceiling=1_000.0))
    engine = _engine(
        root,
        warehouse,
        config=config,
        store=FilesystemStore(root / ".dex"),
        confirmed=True,
    )
    _billed(monkeypatch)
    opened = engine._adapter

    def gated(*args: Any, **kwargs: Any) -> Any:
        adapter = opened(*args, **kwargs)
        adapter.cost_gate = CostGate(
            paradigm=Paradigm.BYTES_SCANNED,
            ceiling=1_000.0,
            session_ceiling=100_000_000.0,
            session_spent=0.0,
            confirmed=True,
            connector="bigquery",
            command="maintain diagnose",
        )
        return adapter

    monkeypatch.setattr(engine, "_adapter", gated)
    monkeypatch.setattr(
        drift_mod, "grain_estimate", lambda adapter, plan, batched=None: (10.0, {})
    )

    [diagnosis] = engine.diagnose_codes(
        extra=[_source("good", "bad")], exclusive=True
    ).diagnoses

    assert [c.kind for c in diagnosis.causes] == ["duplicate_load"]
    assert diagnosis.spend.paradigm is Paradigm.BYTES_SCANNED
    assert diagnosis.spend.lock_scope == "host"
    assert diagnosis.spend.offered is False


def test_checks_that_do_not_fit_are_recorded_as_the_offer(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    from exmergo_dex_core.envelope import Paradigm
    from exmergo_dex_core.guards.cost_guard import CostGate
    from exmergo_dex_core.maintain import drift as drift_mod

    root, warehouse, _ = _project(tmp_path, duplicated=True)
    config = DexConfig(connector="duckdb", budget=Budget(ceiling=1_000.0))
    engine = _engine(root, warehouse, config=config, confirmed=True)
    _billed(monkeypatch)
    opened = engine._adapter

    def gated(*args: Any, **kwargs: Any) -> Any:
        adapter = opened(*args, **kwargs)
        adapter.cost_gate = CostGate(
            paradigm=Paradigm.BYTES_SCANNED,
            ceiling=1_000.0,
            session_ceiling=100_000_000.0,
            session_spent=0.0,
            confirmed=True,
            connector="bigquery",
            command="maintain diagnose",
        )
        return adapter

    probed: list[str] = []
    monkeypatch.setattr(engine, "_adapter", gated)
    monkeypatch.setattr(
        drift_mod, "grain_estimate", lambda adapter, plan, batched=None: (5_000.0, {})
    )
    monkeypatch.setattr(
        drift_mod,
        "run_batched_probes",
        lambda adapter, batched: probed.append("probe") or {},
    )

    [diagnosis] = engine.diagnose_codes(
        extra=[_source("good", "bad")], exclusive=True
    ).diagnoses

    assert probed == []
    assert diagnosis.spend.offered is True
    [loader] = [c for c in diagnosis.not_checked if c.kind == "duplicate_load"]
    assert loader.reason == "scan_offered"
    assert diagnosis.verdict is dc.Verdict.NO_CAUSE


def test_a_hosts_larger_budget_never_lifts_the_committed_ceiling(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    root, warehouse, _ = _project(tmp_path, duplicated=True)
    config = DexConfig(connector="duckdb", budget=Budget(ceiling=1_000.0))
    engine = _engine(root, warehouse, config=config, budget=10_000_000.0)
    _billed(monkeypatch)
    seen: list[float | None] = []

    def record(*args: Any, **kwargs: Any) -> Any:
        seen.append(engine.budget)
        raise RuntimeError("stop before any read")

    monkeypatch.setattr(diagnose_mod, "diagnose", record)
    with pytest.raises(dc.DiagnoseCodesError):
        engine.diagnose_codes(extra=[_source("bad")], exclusive=True)

    assert seen == [1_000.0]
    assert engine.budget == 10_000_000.0


def test_a_hosts_smaller_budget_still_binds(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    root, warehouse, _ = _project(tmp_path, duplicated=True)
    config = DexConfig(connector="duckdb", budget=Budget(ceiling=1_000.0))
    engine = _engine(root, warehouse, config=config, budget=10.0)
    _billed(monkeypatch)
    seen: list[float | None] = []

    def record(*args: Any, **kwargs: Any) -> Any:
        seen.append(engine.budget)
        raise RuntimeError("stop before any read")

    monkeypatch.setattr(diagnose_mod, "diagnose", record)
    with pytest.raises(dc.DiagnoseCodesError):
        engine.diagnose_codes(extra=[_source("bad")], exclusive=True)

    assert seen == [10.0]


def test_the_early_refusal_closes_a_connection_the_engine_held(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    root, warehouse, _ = _project(tmp_path, duplicated=True)
    engine = _engine(root, warehouse)
    engine.inventory()
    assert engine._adapter_instance is not None
    _billed(monkeypatch)

    with pytest.raises(dc.DiagnoseCodesError) as raised:
        engine.diagnose_codes(extra=[_source("bad")], exclusive=True)

    assert raised.value.code == "no_committed_budget"
    assert engine._adapter_instance is None


def test_a_claim_written_with_a_space_is_carried_as_a_digest(tmp_path: Path):
    root, warehouse, _ = _project(tmp_path, duplicated=True)
    manifest = json.loads((root / "target" / "manifest.json").read_text())
    claim = "orders uniqueness"
    manifest["nodes"][TEST]["config"]["meta"] = {"dex": {"claim": claim}}

    [diagnosis] = (
        _engine(root, warehouse)
        .diagnose_codes(
            extra=[_source("good", "bad")], exclusive=True, manifest=manifest
        )
        .diagnoses
    )

    assert diagnosis.incident.subject_kind == "claim"
    assert diagnosis.incident.subject == dc.subject_ref(claim)
    assert diagnosis.incident.subject.startswith("sha256:")
    assert diagnosis.incident.id == dc.incident_id("claim", claim, "run-2")
    assert [c.kind for c in diagnosis.causes] == ["duplicate_load"]


def test_an_undiagnosed_entry_carries_a_claim_with_a_space():
    entry = dc.undiagnosed(
        subject_kind="claim",
        subject="orders uniqueness",
        test=TEST,
        first_run="run-1",
        status=dc.Status.UNCHECKED,
        reason="no_committed_budget",
        spend=_spend(),
    )

    assert entry.incident.subject == dc.subject_ref("orders uniqueness")
    assert entry.incident.id == dc.incident_id("claim", "orders uniqueness", "run-1")


def test_an_incident_whose_run_no_identifier_carries_is_listed(tmp_path: Path):
    root, warehouse, _ = _project(tmp_path, duplicated=True)
    taken = _source("good", "bad")
    runs = tuple(
        r.model_copy(update={"run": r.run.replace("-", " ")})
        for r in taken.history.runs
    )
    observations = tuple(
        o.model_copy(update={"run": o.run.replace("-", " ")})
        for o in taken.observations
    )
    spaced = ExtraSource(
        "dagster", observations, SourceHistory(name="dagster", runs=runs)
    )

    result = _engine(root, warehouse).diagnose_codes(extra=[spaced], exclusive=True)

    assert result.diagnoses == ()
    [listed] = result.not_diagnosed
    assert listed.reason == "unrepresentable"
    assert listed.subject == TEST


def test_the_full_diagnosis_rebuilds_from_the_same_history(tmp_path: Path):
    root, warehouse, _ = _project(tmp_path, duplicated=True)
    engine = DexEngine(connector="duckdb", path=str(warehouse), repo_root=str(root))

    result = engine.diagnose(extra=[_source("good", "bad")], exclusive=True)

    [diagnosis] = result.diagnoses
    assert diagnosis["range"]["through"]["run"] == "run-2"
    [cause] = diagnosis["causes"]
    assert cause["kind"] == "duplicate_load"
    assert cause["detail"]


@pytest.mark.parametrize(
    ("raised", "code"),
    [
        ("LedgerUnreadableError", "ledger_unreachable"),
        ("SpendLockTimeoutError", "spend_lock_timeout"),
        ("OverCeilingError", "over_ceiling"),
        ("CeilingRequiredError", "no_committed_budget"),
    ],
)
def test_a_refusal_is_a_code_and_carries_no_context(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, raised: str, code: str
):
    from exmergo_dex_core.guards import cost_guard

    root, warehouse, _ = _project(tmp_path, duplicated=True)
    engine = _engine(root, warehouse)
    error = getattr(cost_guard, raised)("SENTINEL-the-warehouse-said 'x'")

    def refuse(*args: Any, **kwargs: Any) -> Any:
        raise error

    monkeypatch.setattr(diagnose_mod, "diagnose", refuse)
    with pytest.raises(dc.DiagnoseCodesError) as caught:
        engine.diagnose_codes(extra=[_source("bad")], exclusive=True)

    assert caught.value.code == code
    assert caught.value.__context__ is None
    assert caught.value.__cause__ is None
    assert "SENTINEL" not in str(caught.value)


def test_an_unexpected_error_is_a_code_and_carries_no_context(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    root, warehouse, _ = _project(tmp_path, duplicated=True)
    engine = _engine(root, warehouse)

    def refuse(*args: Any, **kwargs: Any) -> Any:
        raise RuntimeError("Conversion Error: could not convert 'SENTINEL' to INT32")

    monkeypatch.setattr(diagnose_mod, "diagnose", refuse)
    with pytest.raises(dc.DiagnoseCodesError) as caught:
        engine.diagnose_codes(extra=[_source("bad")], exclusive=True)

    assert caught.value.code == "unexpected_error"
    assert caught.value.__context__ is None
    assert "SENTINEL" not in repr(caught.value)


# --- the reduction: codes and identifiers, by structure ---------------------------


_ALLOWED_PATTERNS = {dc.CODE_PATTERN, dc.IDENTIFIER_PATTERN, r"^[0-9a-f]{64}$"}


def _free_text_fields(model: type, path: str = "") -> list[str]:
    """Every field of ``model``, recursively, typed as a bare string that is not
    an enum, a literal, a code or an identifier."""

    found: list[str] = []
    for name, field in model.model_fields.items():
        found.extend(_free_text(field.annotation, field.metadata, f"{path}{name}"))
    return found


def _free_text(annotation: Any, metadata: list[Any], where: str) -> list[str]:
    from pydantic import BaseModel

    origin = typing.get_origin(annotation)
    if origin is typing.Annotated:
        inner, *extra = typing.get_args(annotation)
        return _free_text(inner, [*metadata, *extra], where)
    if origin is typing.Literal:
        return []
    if origin in (typing.Union, getattr(__import__("types"), "UnionType", None)):
        return [
            f
            for arg in typing.get_args(annotation)
            for f in _free_text(arg, metadata, where)
        ]
    if origin in (tuple, list):
        return [
            f
            for arg in typing.get_args(annotation)
            if arg is not Ellipsis
            for f in _free_text(arg, metadata, f"{where}[]")
        ]
    if annotation is type(None) or annotation in (int, bool, float):
        return []
    if isinstance(annotation, type) and issubclass(annotation, Enum):
        return []
    if isinstance(annotation, type) and issubclass(annotation, BaseModel):
        return _free_text_fields(annotation, f"{where}.")
    if annotation is str:
        if _patterns(metadata) & _ALLOWED_PATTERNS:
            return []
        return [where]
    return [f"{where} ({annotation!r})"]


def _patterns(metadata: list[Any]) -> set[str]:
    found: set[str] = set()
    for item in metadata:
        pattern = getattr(item, "pattern", None)
        if isinstance(pattern, str):
            found.add(pattern)
        found |= _patterns(list(getattr(item, "metadata", None) or ()))
    return found


def test_every_field_written_into_dagster_is_a_code_or_an_identifier():
    assert _free_text_fields(dc.DiagnosisCodes) == []


def test_a_free_text_field_turns_the_structural_walk_red():
    class Leaky(dc.DiagnosisCodes):
        detail: str | None = None

    assert _free_text_fields(Leaky) == ["detail"]


def test_a_free_text_field_inside_a_nested_type_is_found():
    class LeakyCandidate(dc.CandidateCodes):
        evidence: dict[str, Any] = Field(default_factory=dict)

    assert _free_text_fields(LeakyCandidate) == [f"evidence ({dict[str, Any]!r})"]


def test_the_published_schema_is_the_model():
    assert dc.schema() == dc.json_schema()


def _raw(**overrides: Any) -> dict[str, Any]:
    raw: dict[str, Any] = {
        "subject": TEST,
        "tests": [TEST],
        "verdict": "cause",
        "causes": [
            {
                "owner": "loader",
                "kind": "duplicate_load",
                "status": "confirmed",
                "check": diagnose_mod.GRAIN_CHECK,
                "finding": "declared_grain_not_unique",
                "relation": "dev.raw.order_items",
                "columns": ["order_item_id"],
                "detail": "the loader delivered (SENTINEL-1) twice",
                "evidence": {"rows": 250, "sample": "SENTINEL-2"},
            }
        ],
        "ruled_out": [],
        "not_checked": [],
        "range": {
            "after": {"run": "run-1"},
            "through": {"run": "run-2"},
            "unobserved_runs": 1,
            "missed_runs": 0,
        },
        "next_steps": [
            {
                "code": "keep_one_row_per_key",
                "relation": "dev.raw.order_items",
                "model": "stg_order_items",
                "command": 'dex transform plan "SENTINEL-3"',
                "purpose": "SENTINEL-4",
            }
        ],
        "semantic_readers": {"status": "read", "readers": ["SENTINEL-5"]},
    }
    raw.update(overrides)
    return raw


def _spend() -> dc.SpendCodes:
    return dc.SpendCodes(paradigm=None)


def test_the_reduction_drops_every_word_of_the_answer():
    reduced = dc.reduce(_raw(), subject_kind="unique_id", spend=_spend())

    text = json.dumps(reduced.metadata())
    assert "SENTINEL" not in text
    assert reduced.unobserved_runs == 1
    assert reduced.causes[0].check is dc.CheckCode.GRAIN_AXIS


def test_a_check_or_a_finding_that_is_not_a_code_reads_unmapped():
    cause = dict(_raw()["causes"][0])
    cause["check"] = "a check spelled as SENTINEL prose"
    cause["finding"] = "Not A Code"
    reduced = dc.reduce(_raw(causes=[cause]), subject_kind="unique_id", spend=_spend())

    [kept] = reduced.causes
    assert kept.check is None
    assert kept.finding is None
    assert kept.reason == dc.UNMAPPED
    assert "SENTINEL" not in json.dumps(reduced.metadata())


def test_a_quoted_relation_is_left_out_and_counted():
    cause = dict(_raw()["causes"][0])
    cause["relation"] = '"my db"."raw"."order items"'
    cause["columns"] = ["order item id", "order_item_id"]
    reduced = dc.reduce(_raw(causes=[cause]), subject_kind="unique_id", spend=_spend())

    [kept] = reduced.causes
    assert kept.relation is None
    assert kept.columns == ("order_item_id",)
    assert reduced.elided == 2


def test_an_entry_refuses_a_free_text_reason():
    with pytest.raises(ValidationError):
        dc.DiagnosisCodes(
            incident=dc.IncidentRef(
                id="0" * 64, subject_kind="unique_id", subject=TEST, first_run="r"
            ),
            status=dc.Status.UNCHECKED,
            reason="the warehouse said SENTINEL",
            spend=_spend(),
        )


def _called(node: ast.Call) -> str:
    func = node.func
    return func.attr if isinstance(func, ast.Attribute) else getattr(func, "id", "")


def _literal_kwargs(path: Path, keyword: str) -> set[str]:
    """Each string literal passed as ``keyword`` to a ``Candidate`` (the fields
    a reduction reads), or keyed ``keyword`` in a dict literal (a repair step)."""

    tree = ast.parse(path.read_text(encoding="utf-8"))
    found: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Call) and _called(node).endswith("Candidate"):
            for kw in node.keywords:
                if (
                    kw.arg == keyword
                    and isinstance(kw.value, ast.Constant)
                    and isinstance(kw.value.value, str)
                ):
                    found.add(kw.value.value)
        if isinstance(node, ast.Dict):
            for key, value in zip(node.keys, node.values, strict=True):
                if (
                    isinstance(key, ast.Constant)
                    and key.value == keyword
                    and isinstance(value, ast.Constant)
                    and isinstance(value.value, str)
                ):
                    found.add(value.value)
    return found


_DIAGNOSE_MODULES = (
    "diagnose.py",
    "diagnose_kinds.py",
    "cause_kinds.py",
    "diagnosis.py",
    "arrival.py",
)


@pytest.mark.parametrize("keyword", ["kind", "reason", "finding", "code"])
def test_every_code_diagnose_writes_is_a_code(keyword: str):
    for module in _DIAGNOSE_MODULES:
        for value in _literal_kwargs(SRC / module, keyword):
            assert dc.as_code(value) == value, f"{module}: {keyword}={value!r}"


def test_every_check_diagnose_names_maps_to_a_code():
    from exmergo_dex_core.maintain import cause_kinds as ck

    named = {
        diagnose_mod.GRAIN_CHECK,
        ck.SCHEMA_CHECK,
        ck.VERIFY_CHECK,
        ck.PACKAGE_CHECK,
        ck.SEED_CHECK,
        ck.SCHEDULE_CHECK,
        ck.ARRIVAL_CHECK,
    } | _literal_kwargs(SRC / "cause_kinds.py", "check")
    assert named <= set(dc.CHECKS)


def test_every_repair_step_carries_a_code():
    from exmergo_dex_core.maintain import diagnose_kinds as dk

    tree = ast.parse((SRC / "diagnose_kinds.py").read_text(encoding="utf-8"))
    steps = [
        node.name
        for node in ast.walk(tree)
        if isinstance(node, ast.FunctionDef) and node.name.endswith("_step")
    ]
    assert steps
    for name in steps:
        source = ast.get_source_segment(
            (SRC / "diagnose_kinds.py").read_text(encoding="utf-8"),
            next(
                n
                for n in ast.walk(tree)
                if isinstance(n, ast.FunctionDef) and n.name == name
            ),
        )
        assert source is not None and '"code":' in source, name
    assert hasattr(dk, "_retype_step")
