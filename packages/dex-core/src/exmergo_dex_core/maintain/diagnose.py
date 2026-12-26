"""``dex maintain diagnose``: from each open incident to a cause (#1475).

The incidents are the ones ``maintain incidents`` returns, read the same way
(:func:`~.incident_sources.read`, one bounded, priced read), with the
repository's history handed to the fold so each onset carries the commits it
spans (#1467). Each open incident is then diagnosed (:mod:`.diagnosis`):

1. **Bisect.** The range is the onset: after the last observed-good run, up to
   and including the first observed-bad one. An unobserved run widens it.
2. **Bound.** The committed ``maintain snapshot`` series
   (:mod:`.snapshot_series`) is placed against the range: the newest snapshot at
   or before the last observed pass is the before, the oldest at or after the
   failure the after. With no series, the whole break is a window no recorded
   state of the warehouse covers, and the answer says so.
3. **Confirm.** Each candidate cause is confirmed by a check Dex already has,
   named in the answer. The loader's duplicate delivery (#1477), which
   ``dex demo`` seeds, is a uniqueness test failing because the loader
   delivered a key twice. Its check is the grain axis of ``maintain check``, run
   on each source relation the tested model reads that carries the tested
   columns:

   - with a before snapshot that measured the key unique,
     ``key_lost_uniqueness`` against that snapshot, exactly as ``maintain
     check`` reads it, plus the volume axis's row counts as evidence;
   - otherwise the grain axis's declared-claim check, which needs no baseline:
     the failing test's own claim held to the source relation today
     (``declared_grain_not_unique``).

   The other owners are checked from evidence Dex already has, read at the
   runs that bound the break (:mod:`.cause_kinds`, :mod:`.diagnose_kinds`,
   #1476): a source column the loader retyped (the schema axis), a model the
   project changed in the range (``maintain verify`` on it), a package version
   ``package-lock.yml`` moved, a seed whose file hash changed, a parent
   model built after its child (both models' build times from Elementary's
   ``dbt_run_results``), and a source whose rows arrived after the run read
   them (each row's capture time against the bounding runs' starts,
   :mod:`.arrival`, #1623), which ``dex demo`` seeds too.
4. **Answer.** One confirmed cause, several, or none. With none, the answer is
   what was ruled out and the window that could not be seen; the most likely
   candidate is never named. A confirmed cause's repair is handed to
   ``transform`` as a step; nothing here writes it.
5. **Who reads it.** Beside the cause, ``semantic_readers`` names the
   semantic-layer objects that read the failing test's columns, and the metrics
   built on them, read from dbt's semantic layer as ``maintain snapshot``
   fingerprints it (:mod:`.semantic_readers`, #1478). Repo-only and free.

Every scan goes through the grain axis's own probes and is priced first, in one
handshake for every check this call runs, after the incident read's own.
Read-only: nothing here writes to the warehouse, the project or ``.dex/``.
"""

from __future__ import annotations

import re
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal

from .. import command_args
from ..cache import Dataset
from ..guards.cost_guard import ConfirmationRequiredError
from ..values_free import require_allowed
from . import cause_kinds as ck
from . import diagnose_kinds as dk
from . import diagnosis as diag
from . import incident_sources
from . import semantic_readers as sr
from .results import DiagnoseResult

if TYPE_CHECKING:
    from ..adapters.base import Adapter
    from ..engine import DexEngine
    from ..envelope import Cost
    from .drift import GrainPlan
    from .incidents import Incident
    from .snapshot import SemanticLayerSnapshot, Snapshot
    from .snapshot_series import SeriesRead

COMMAND = "maintain diagnose"

#: The check that confirms a loader's duplicate delivery, as the answer names it.
GRAIN_CHECK = "maintain check: grain axis"

#: The uniqueness tests a duplicate delivery fails, by their ``test_metadata``
#: name, and the keyword that names their columns.
_UNIQUENESS_TESTS: dict[str, str] = {
    "unique": "column_name",
    "unique_combination_of_columns": "combination_of_columns",
    "dex_unique_combination": "columns",
}

#: The most source relations one incident's candidates are read from.
_MAX_UPSTREAM = 25


def diagnose(
    engine: DexEngine,
    objects: list[str] | None = None,
    *,
    invocations: int | None = None,
    extra: Sequence[incident_sources.ExtraSource] = (),
    exclusive: bool = False,
    manifest: Mapping[str, Any] | None = None,
) -> DiagnoseResult:
    """Each open incident on the selected models' tests, diagnosed to a cause.

    ``objects`` and ``invocations`` select and bound the incident read exactly
    as ``maintain incidents`` takes them. ``extra``, ``exclusive`` and
    ``manifest`` are a library caller's own source and manifest, handed to the
    incident read (:func:`~.incident_sources.read`).
    """

    require_allowed(engine.result_mode, COMMAND)
    history = _history(engine)
    try:
        got = incident_sources.read(
            engine,
            objects,
            invocations=invocations,
            history=history,
            command=COMMAND,
            extra=extra,
            exclusive=exclusive,
            manifest=manifest,
        )
    except ConfirmationRequiredError as exc:
        if exc.request is not None:
            exc.request.data.setdefault("notes", []).append(
                "This estimate covers the incident read. Diagnostic checks are "
                "excluded because they depend on which incidents are open."
            )
        raise
    read = got.result
    warnings = list(read.warnings)
    notes = list(read.notes)
    if history is None:
        notes.append(
            "the dbt project is not in a git checkout, so no break carries the "
            "commits it spans and the project is not ruled out"
        )
    series_read = _series(engine)
    if series_read.skipped:
        warnings.append(
            f"{series_read.skipped} committed version(s) of .dex/snapshot.json do "
            "not parse as a snapshot and are left out of the series"
        )
    if series_read.elided:
        notes.append(
            f"the series holds {series_read.elided} older snapshot(s) past the "
            f"newest {len(series_read.series.points)}, which are not read"
        )

    fold = got.fold
    incidents = list(fold.incidents) if fold is not None else []
    open_incidents = [i for i in incidents if i.state == "open" and i.onset]
    skipped = [
        {
            "subject": i.subject.key,
            "state": i.state,
            "reason": "not_open" if i.state != "open" else "no_onset",
        }
        for i in incidents
        if i not in open_incidents
    ]

    diagnoses: list[dict[str, Any]] = []
    checks_price: dict[str, Any] | None = None
    checks_quote: Cost | None = None
    adapter: Adapter | None = None
    if open_incidents:
        manifest = got.manifest or {}
        work = [
            _Work(incident, _specs(manifest, incident)) for incident in open_incidents
        ]
        opened: list[Adapter] = []

        def adapter_for() -> Adapter:
            # One acquisition for every check: the engine rebuilds the cost
            # gate on each call, which would settle the reservation.
            if not opened:
                opened.append(engine._adapter(COMMAND))
            return opened[0]

        kinds = [
            dk.KindWork(
                item.incident,
                dk.merged_lineage(
                    manifest,
                    item.incident,
                    [
                        c
                        for t in _tested_columns(manifest, item.incident)
                        for c in t.columns
                    ],
                ),
                diag.bisect(item.incident.onset),  # type: ignore[arg-type]
                others=tuple(incidents),
                manifest_run=(manifest.get("metadata") or {}).get("invocation_id"),
            )
            for item in work
        ]
        verified: dict[tuple[str, ...], Any] = {}
        for kind in kinds:
            dk.git_kinds(engine, history, kind, verified)
            dk.retype(kind, manifest, series_read, adapter_for)
        arrival = dk.plan_arrival(engine, kinds, manifest, adapter_for)
        schedule = dk.plan_schedule(
            engine, kinds, read.sources.get(incident_sources.ELEMENTARY), adapter_for
        )
        if any(w.specs for w in work) or schedule is not None or arrival is not None:
            adapter = adapter_for()
            checks_price, checks_quote = _confirm_all(
                engine,
                adapter,
                work,
                series_read,
                spent_before=_billed(read.spend),
                warnings=warnings,
                schedule=schedule,
                arrival=arrival,
            )
        elif opened:
            adapter = opened[0]
        for item, kind in zip(work, kinds, strict=True):
            item.candidates.extend(kind.candidates)
            item.next_steps.extend(kind.next_steps)
            item.candidates.extend(
                _parent_failed(finding)
                for test in item.incident.tests
                if (finding := got.left_by_failed_parent.get(test)) is not None
            )
        layer = _Layer.read(engine)
        if layer.unread_files:
            warnings.append(
                f"{len(layer.unread_files)} semantic-layer file(s) do not parse "
                "(" + ", ".join(layer.unread_files) + "), so semantic_readers may "
                "miss objects they hold"
            )
        diagnoses.extend(
            diag.diagnosis(
                subject=item.incident.subject.key,
                tests=item.incident.tests,
                onset=item.incident.onset,  # type: ignore[arg-type]
                series=series_read.series,
                candidates=item.candidates,
                next_steps=item.next_steps,
                semantic_readers=layer.readers(
                    _tested_columns(manifest, item.incident)
                ),
            ).model_dump(mode="json")
            for item in work
        )

    cost = checks_quote or read.cost
    if checks_quote is not None and read.price and read.price["estimate"] is not None:
        # Keep the ceiling on the initial quote. The checks can see a smaller
        # remaining budget after the incident read has settled.
        cost = read.cost.model_copy(
            update={"estimate": read.price["estimate"] + checks_quote.estimate}
        )

    result = DiagnoseResult(
        cost=cost,
        diagnoses=diagnoses,
        not_diagnosed=skipped,
        series={
            "status": series_read.series.status,
            "count": len(series_read.series.points),
            "reason": series_read.series.reason,
            "skipped": series_read.skipped,
            "removed": series_read.removed,
        },
        sources=read.sources,
        window=read.window,
        price={"incidents": read.price, "checks": checks_price},
        scope=read.scope,
        next_steps=list(read.next_steps),
        notes=notes,
        warnings=warnings,
    )
    if adapter is not None:
        command_args.stamp_spend(result, adapter)
        if checks_price is not None:
            checks_price["settled"] = (
                dict(result.spend) if result.spend is not None else None
            )
        result.spend = _combined(read.spend, result.spend)
    else:
        result.spend = read.spend
    return result


#: Each cost refusal, as the code a reduced diagnosis carries. Ordered: a
#: subclass before the class it refines.
_REFUSALS: tuple[tuple[str, str], ...] = (
    ("SessionCeilingDecisionRequiredError", "session_ceiling_undecided"),
    ("ConfirmationRequiredError", "not_confirmed"),
    ("CeilingRequiredError", "no_committed_budget"),
    ("OverCeilingError", "over_ceiling"),
    ("SpendLockTimeoutError", "spend_lock_timeout"),
    ("LedgerUnreadableError", "ledger_unreachable"),
)


def diagnose_codes(
    engine: DexEngine,
    objects: list[str] | None = None,
    *,
    extra: Sequence[incident_sources.ExtraSource] = (),
    exclusive: bool = False,
    manifest: Mapping[str, Any] | None = None,
) -> Any:
    """:func:`diagnose`, reduced to codes, counts and manifest identifiers
    (:mod:`.diagnosis_codes`, #1730).

    Admitted in values-free mode, where :func:`diagnose` is refused: the
    command runs inside :func:`~exmergo_dex_core.values_free.reduced_scope`,
    and only its reduction leaves this function. Every other rule of the mode
    (what a profile writes to the cache, what the ledger records, what an error
    says) still holds, keyed off the engine's pinned mode.

    On a billed connector it runs only with a committed ``budget.ceiling``, the
    per-command ceiling the warehouse enforces; without one it raises
    ``no_committed_budget`` before anything is read. Any refusal or error is a
    :class:`~.diagnosis_codes.DiagnoseCodesError` carrying a code alone.

    The engine's held connection is closed when it returns, its spend settled.
    """

    from ..envelope import Paradigm
    from ..storage import lock_scope_of
    from ..values_free import reduced_scope
    from . import diagnosis_codes as dc

    paradigm = engine.paradigm
    scope = lock_scope_of(engine.store)
    billed = paradigm is not None and paradigm is not Paradigm.FREE_LOCAL
    committed = engine.config.budget.ceiling
    code: str | None = None
    result: DiagnoseResult | None = None
    held_budget = engine.budget
    try:
        try:
            # The committed ceiling admits spend, never a per-call budget alone:
            # nobody is present to choose one. A host's own budget still binds
            # where it is the lower of the two.
            if billed and committed is None:
                code = "no_committed_budget"
            else:
                if billed and committed is not None:
                    engine.budget = (
                        committed
                        if held_budget is None
                        else min(held_budget, committed)
                    )
                with reduced_scope("diagnose_codes"):
                    result = diagnose(
                        engine,
                        objects,
                        extra=extra,
                        exclusive=exclusive,
                        manifest=manifest,
                    )
        finally:
            engine.budget = held_budget
            # One call, one connection: settle the gate and let the warehouse
            # go, so a long-lived caller (a Dagster process) holds no spend
            # reservation and no file lock between diagnoses. A DuckDB file
            # held open here is one the next dbt build cannot write.
            engine.close()
    except Exception as exc:
        code = _refusal_code(exc)
    if code is not None or result is None:
        raise dc.DiagnoseCodesError(code or "unexpected_error")
    checks = (result.price or {}).get("checks") or {}
    spend = dc.SpendCodes(
        paradigm=paradigm,
        offered=bool(
            checks.get("offered")
            or checks.get("schedule_offered")
            or checks.get("arrival_offered")
        ),
        lock_scope=scope.value if scope is not None else "unknown",
    )
    reduced: list[dc.DiagnosisCodes] = []
    unrepresentable: list[dc.Undiagnosed] = []
    for raw in result.diagnoses:
        tests = raw.get("tests") or ()
        kind: Literal["claim", "unique_id"] = (
            "unique_id" if raw.get("subject") in tests else "claim"
        )
        try:
            reduced.append(dc.reduce(raw, subject_kind=kind, spend=spend))
        except ValueError:
            # A run id no identifier carries (a caller's own source may spell
            # one with a space): listed, never dropped.
            subject = raw.get("subject")
            if isinstance(subject, str) and subject:
                unrepresentable.append(
                    dc.Undiagnosed(
                        subject=dc.subject_ref(subject), reason="unrepresentable"
                    )
                )
    skipped = [
        dc.Undiagnosed(subject=dc.subject_ref(subject), reason=reason)
        for entry in result.not_diagnosed
        if isinstance(subject := entry.get("subject"), str)
        and subject
        and (reason := dc.as_code(entry.get("reason"))) is not None
    ]
    return dc.DiagnoseCodesResult(
        diagnoses=tuple(reduced), not_diagnosed=(*skipped, *unrepresentable)
    )


def _refusal_code(exc: BaseException) -> str:
    """The code a refusal or error is carried as, by its class alone."""

    from ..errors import DexError
    from ..values_free import ValuesFreeError

    names = {cls.__name__ for cls in type(exc).__mro__}
    for name, code in _REFUSALS:
        if name in names:
            return code
    if isinstance(exc, ValuesFreeError):
        return "values_free_refused"
    if isinstance(exc, DexError):
        return "refused"
    return "unexpected_error"


def _parent_failed(finding: Any) -> diag.Candidate:
    """A test the latest build skipped because a parent failed (#1659): the
    failed node and its run, as ``maintain verify``'s ``node_skipped`` names
    them. Not checked: the run did not reach the test, so it cannot say whether
    the test still fails, and the parent's failure is no test's."""

    return diag.Candidate(
        owner="project",
        kind="parent_build_failed",
        status="not_checked",
        check=ck.VERIFY_CHECK,
        finding="node_skipped",
        reason="skipped_by_failed_parent",
        detail=f"{finding.detail}, so the run did not check the test and cannot "
        "show whether it still fails",
        evidence={
            "caused_by": finding.data["caused_by"],
            "run": finding.data["run"],
        },
    )


def _billed(spend: dict[str, Any] | None) -> float:
    """What one phase billed, in its connector's unit (its one numeric field
    besides the day's total)."""

    if not spend:
        return 0.0
    for key, value in spend.items():
        if key != "session_spent_today" and isinstance(value, int | float):
            return float(value)
    return 0.0


def _combined(
    first: dict[str, Any] | None, second: dict[str, Any] | None
) -> dict[str, Any] | None:
    """The command's spend: both phases' billed amounts summed; the day's
    total is the later settlement's, which already includes the first."""

    if first is None or second is None:
        return second if first is None else first
    combined = dict(second)
    for key, value in first.items():
        if key == "session_spent_today" or not isinstance(value, int | float):
            continue
        held = combined.get(key)
        combined[key] = (held if isinstance(held, int | float) else 0) + value
    return combined


# --- the inputs -------------------------------------------------------------------


def _history(engine: DexEngine) -> Any:
    """The project's git history, or ``None`` outside a checkout."""

    from ..errors import DexError
    from .commit_history import GitHistory, HistoryUnreadableError

    try:
        root = Path(engine.project_dir())
    except (DexError, ValueError):
        return None
    history = GitHistory(root)
    try:
        # Reads whether the root is a repository at all; `resolve` takes only
        # a commit's object name, never a ref such as HEAD.
        _ = history.shallow
    except HistoryUnreadableError:
        return None
    return history


def _series(engine: DexEngine) -> SeriesRead:
    """The committed series: the versions of ``.dex/snapshot.json`` in the
    repository's history, wherever this engine keeps its own state (a host's
    in-memory store still sits on a repository someone committed baselines
    to)."""

    from .snapshot_series import SeriesRead, read_series

    dex_dir = getattr(engine.store, "dex_dir", None)
    if dex_dir is None and engine.repo_root is not None:
        dex_dir = Path(engine.repo_root) / ".dex"
    if dex_dir is None:
        return SeriesRead(
            diag.Series(
                "unreadable",
                reason="no repository root is set, so no committed snapshot "
                "series can be read",
            )
        )
    return read_series(dex_dir)


# --- the candidates ---------------------------------------------------------------


@dataclass(frozen=True)
class _Spec:
    """One candidate to check: a source relation the tested model reads, and
    the columns the failing uniqueness test claims unique."""

    test: str
    model: str
    source: str
    database: str | None
    schema: str
    name: str
    columns: tuple[str, ...]


@dataclass
class _Work:
    """One open incident, the candidates to check, and what they answered."""

    incident: Incident
    specs: list[_Spec]
    candidates: list[diag.Candidate] = field(default_factory=list)
    next_steps: list[dict[str, Any]] = field(default_factory=list)


def _uniqueness_columns(node: Mapping[str, Any]) -> tuple[str, ...] | None:
    """The columns a uniqueness test claims unique, or ``None`` for any other
    test."""

    meta = node.get("test_metadata") or {}
    name = str(meta.get("name") or "")
    keyword = _UNIQUENESS_TESTS.get(name)
    if keyword is None:
        return None
    kwargs = meta.get("kwargs") or {}
    value = kwargs.get(keyword)
    if value is None and keyword == "column_name":
        value = node.get("column_name")
    if isinstance(value, str):
        columns = [value]
    elif isinstance(value, list):
        columns = [str(v) for v in value]
    else:
        return None
    cleaned = tuple(c.strip().strip('"`[]') for c in columns if str(c).strip())
    return cleaned or None


def _tested_model(node: Mapping[str, Any]) -> str | None:
    attached = node.get("attached_node")
    if attached:
        return str(attached)
    for uid in (node.get("depends_on") or {}).get("nodes") or ():
        if str(uid).startswith("model."):
            return str(uid)
    return None


def _upstream_sources(manifest: Mapping[str, Any], model: str) -> list[str]:
    """The sources the model reads, through the models between, nearest first."""

    nodes = manifest.get("nodes") or {}
    sources = manifest.get("sources") or {}
    found: list[str] = []
    seen: set[str] = set()
    queue = [model]
    while queue and len(found) < _MAX_UPSTREAM:
        uid = queue.pop(0)
        if uid in seen:
            continue
        seen.add(uid)
        if uid.startswith("source."):
            if uid in sources:
                found.append(uid)
            continue
        node = nodes.get(uid)
        if not isinstance(node, Mapping) or node.get("resource_type") != "model":
            continue
        queue.extend(str(d) for d in (node.get("depends_on") or {}).get("nodes") or ())
    return found


def _specs(manifest: Mapping[str, Any], incident: Incident) -> list[_Spec]:
    """A spec per uniqueness test of the incident and source it reads."""

    nodes = manifest.get("nodes") or {}
    sources = manifest.get("sources") or {}
    specs: list[_Spec] = []
    for test in incident.tests:
        node = nodes.get(test)
        if not isinstance(node, Mapping):
            continue
        columns = _uniqueness_columns(node)
        model = _tested_model(node)
        if columns is None or model is None:
            continue
        for uid in _upstream_sources(manifest, model):
            source = sources[uid]
            name = str(source.get("identifier") or source.get("name") or "")
            schema = str(source.get("schema") or "")
            if not name or not schema:
                continue
            database = source.get("database")
            specs.append(
                _Spec(
                    test=test,
                    model=model,
                    source=uid,
                    database=str(database) if database else None,
                    schema=schema,
                    name=name,
                    columns=columns,
                )
            )
    return specs


# --- who reads it -----------------------------------------------------------------

#: A key that makes a YAML file part of dbt's semantic layer, bare or quoted
#: (``'semantic_models':``), and indented or not, since YAML lets a document's
#: top-level mapping be indented. Only a file that fails to parse is checked,
#: and a broken file cannot say which of its keys is top-level, so an indented
#: key counts wherever it sits: such a file reads as an unread semantic file,
#: never as no semantic layer.
_SEMANTIC_KEY = re.compile(
    r"""^[ \t]*(["']?)(semantic_models|metrics)\1\s*:""", re.MULTILINE
)


def _tested_columns(
    manifest: Mapping[str, Any], incident: Incident
) -> list[sr.TestedColumn]:
    """The model and columns each of the incident's tests checks, from the
    test's node in the manifest.

    A uniqueness test's columns are its claim; any other test's is the column
    it is attached to, or the column its source recorded the failure on (an
    Elementary column anomaly test). A test on a source, or on no column,
    names nothing a semantic model sits on.
    """

    nodes = manifest.get("nodes") or {}
    tested: list[sr.TestedColumn] = []
    for test in incident.tests:
        node = nodes.get(test)
        if not isinstance(node, Mapping):
            continue
        uid = _tested_model(node)
        model = nodes.get(uid) if uid else None
        if not isinstance(model, Mapping) or model.get("resource_type") != "model":
            continue
        name = str(model.get("name") or "")
        columns = _uniqueness_columns(node)
        if columns is None:
            named = node.get("column_name") or incident.signal.column
            spelled = str(named).strip().strip('"`[]') if named else ""
            columns = (spelled,) if spelled else None
        if not name or not columns:
            continue
        version = model.get("version")
        tested.append(
            sr.TestedColumn(
                test=test,
                model=name,
                columns=columns,
                version=str(version) if version is not None else None,
            )
        )
    return tested


@dataclass(frozen=True)
class _Layer:
    """The semantic layer as read once for the whole command, or why it was
    not: every incident is looked up in the same read."""

    vendor: str
    layer: SemanticLayerSnapshot | None = None
    status: str | None = None
    reason: str | None = None
    detail: str | None = None
    unread_files: tuple[str, ...] = ()

    @classmethod
    def read(cls, engine: DexEngine) -> _Layer:
        """dbt's semantic layer, as ``maintain snapshot`` fingerprints it.

        Repo-only: the project's YAML files, never the warehouse. A native
        layer (``semantic.vendor: ossie`` and the rest) is not read here: its
        semantic models name a relation rather than the dbt model a test is
        attached to. Never raises: the diagnosis stands without this field.
        """

        from pydantic import ValidationError

        from ..config import SEMANTIC_SOURCE_FACTORIES
        from ..errors import DexError

        vendor = (getattr(engine.config.semantic, "vendor", None) or "dbt").lower()
        if vendor in SEMANTIC_SOURCE_FACTORIES:
            return cls(
                vendor=vendor,
                status="not_read",
                reason="vendor_not_covered",
                detail=f"semantic.vendor is {vendor}; this release reads dbt's "
                "semantic layer only, so the objects that read the column are "
                "not listed",
            )
        try:
            project = engine.maintain_project()
            if project is None:
                return cls(
                    vendor=vendor,
                    status="unreadable",
                    reason="no_project",
                    detail=engine.project_tier_note(),
                )
            layer = project.semantic_layer()
        except (DexError, ValidationError, OSError, ValueError) as exc:
            return cls(
                vendor=vendor,
                status="unreadable",
                reason="project_unreadable",
                detail=str(exc),
            )
        return cls(vendor=vendor, layer=layer, unread_files=_unparsed(project))

    def readers(self, tested: Sequence[sr.TestedColumn]) -> sr.SemanticReaders:
        if not tested:
            return sr.not_read(
                "no_tested_column",
                "the incident's tests name no column of a model, so no semantic "
                "model can be matched to it",
                vendor=self.vendor,
            )
        if self.layer is None:
            build = sr.unreadable if self.status == "unreadable" else sr.not_read
            return build(
                self.reason or "not_read",
                self.detail or "",
                vendor=self.vendor,
                tested=tested,
            )
        return sr.readers(self.layer, tested, unread_files=self.unread_files)


def _unparsed(project: Any) -> tuple[str, ...]:
    """The project's semantic-layer YAML files that do not parse.

    The fingerprint skips such a file, as every reader of declared definitions
    does, so without this a broken layer would read as an absent one.
    """

    import yaml
    from pydantic import ValidationError

    from ..dbt_project import DbtProjectView
    from ..errors import DexError

    load = getattr(project, "load", None)
    if not callable(load):
        return ()
    try:
        # Already loaded by the fingerprint, which read the same view.
        view = load()
    except (DexError, ValidationError, OSError, ValueError):
        return ()
    if not isinstance(view, DbtProjectView):
        return ()
    found: list[str] = []
    for source in view.files.values():
        if not source.path.endswith((".yml", ".yaml")):
            continue
        if not _SEMANTIC_KEY.search(source.content):
            continue
        try:
            yaml.safe_load(source.content)
        except yaml.YAMLError:
            found.append(source.path)
    return tuple(sorted(found))


# --- the checks -------------------------------------------------------------------


@dataclass
class _Planned:
    spec: _Spec
    identifier: str
    plan: GrainPlan
    measured: bool
    before: Snapshot | None


def _loader(status: str, reason: str, detail: str, **fields: Any) -> diag.Candidate:
    """A loader candidate the grain axis did not answer, or answered from the
    bounding snapshot alone."""

    return diag.Candidate(
        owner="loader",
        kind="duplicate_load",
        status=status,  # type: ignore[arg-type]
        reason=reason,
        detail=detail,
        **fields,
    )


def _refuted_before(
    before: Snapshot | None, identifier: str, columns: Sequence[str]
) -> bool:
    """Whether the bounding snapshot measured the tested column not unique on
    the relation: the duplicates were there while the test still passed."""

    if before is None or len(columns) != 1:
        return False
    for dataset in before.warehouse.datasets:
        if dataset.identifier != identifier:
            continue
        for column in dataset.columns:
            if column.name.casefold() == columns[0].casefold():
                return column.is_unique is False
    return False


def _confirm_all(
    engine: DexEngine,
    adapter: Adapter,
    work: Sequence[_Work],
    series_read: SeriesRead,
    *,
    spent_before: float = 0.0,
    warnings: list[str] | None = None,
    schedule: dk.SchedulePlan | None = None,
    arrival: dk.ArrivalPlan | None = None,
) -> tuple[dict[str, Any], Cost | None]:
    """Plan every candidate's check, price them as one handshake, run them,
    and record each candidate's answer on its work item.

    ``spent_before`` is what the incident read billed under the same
    confirmation: the checks are admitted only within what the per-command
    ceiling has left after it, and offered (``scan_offered``) otherwise.
    """

    from . import drift as drift_mod

    identifiers = {meta.identifier: meta for meta in adapter.list_objects()}
    planned: list[tuple[_Work, _Planned]] = []
    for item in work:
        span = diag.bisect(item.incident.onset)  # type: ignore[arg-type]
        carriers: dict[str, list[tuple[_Spec, str, tuple[str, ...]]]] = {}
        unlisted: list[_Spec] = []
        for spec in item.specs:
            identifier = _resolve(identifiers, spec)
            if identifier is None:
                unlisted.append(spec)
                continue
            _, columns = adapter.table_metadata(identifier)
            names = {c.name.casefold(): c.name for c in columns}
            if not all(c.casefold() in names for c in spec.columns):
                continue
            spelled = tuple(names[c.casefold()] for c in spec.columns)
            carriers.setdefault(spec.test, []).append((spec, identifier, spelled))
        for test in dict.fromkeys(spec.test for spec in item.specs):
            held = carriers.get(test, [])
            if not held:
                missing = [s for s in unlisted if s.test == test]
                first = next(s for s in item.specs if s.test == test)
                item.candidates.append(
                    _loader(
                        "not_checked",
                        "source_not_listed" if missing else "columns_not_upstream",
                        "the connection does not list "
                        + ", ".join(sorted({f"{s.schema}.{s.name}" for s in missing}))
                        + " (outside the source allowlist, or not built), so the "
                        "loader's delivery was not held to the test's claim"
                        if missing
                        else "no source relation the tested model reads carries "
                        "the tested columns under the same names, so the loader's "
                        "delivery could not be held to the test's claim",
                        columns=first.columns,
                    )
                )
                continue
            for spec, identifier, spelled in held:
                # The baseline of this relation: part of a snapshot can be newer
                # than the rest of it (#2049).
                bounds = diag.bound(series_read.series, span, identifier)
                before = (
                    series_read.snapshots.get(bounds.before.commit)
                    if bounds.before is not None
                    else None
                )
                plan = _plan(adapter, identifier, spelled, spec, before)
                if plan.measured:
                    planned.append((item, plan))
                elif _refuted_before(before, identifier, spelled):
                    item.candidates.append(
                        _loader(
                            "ruled_out",
                            "not_unique_at_before_snapshot",
                            f"the snapshot that bounds the break measured "
                            f"({', '.join(spelled)}) not unique on {identifier} "
                            "while the test still passed, so a duplicate delivery "
                            "since is not what broke it",
                            relation=identifier,
                            columns=spelled,
                            check=GRAIN_CHECK,
                            evidence={
                                "measured_against": {
                                    "snapshot_created_at": before.created_at
                                    if before is not None
                                    else None
                                }
                            },
                        )
                    )
                elif len(held) > 1:
                    # With no measured before, the claim held to today's data
                    # cannot tell a delivery the loader duplicated from a source
                    # at another grain the model reads beside it.
                    item.candidates.append(
                        _loader(
                            "not_checked",
                            "several_sources",
                            f"{len(held)} sources the tested model reads carry "
                            f"({', '.join(spelled)}), and no committed snapshot "
                            "measured which of them held the key unique, so the "
                            "test's claim cannot be held to any one of them",
                            relation=identifier,
                            columns=spelled,
                        )
                    )
                else:
                    planned.append((item, plan))

    estimate = 0.0
    per_table: dict[str, float] = {}
    for _item, held_plan in planned:
        batched = drift_mod.batched_probes(adapter, held_plan.plan)
        total, per = drift_mod.grain_estimate(adapter, held_plan.plan, batched)
        estimate += total
        for key, value in per.items():
            per_table[key] = per_table.get(key, 0.0) + value
    gate = command_args.cost_gate(adapter)
    left = (
        None
        if gate is None or gate.ceiling is None
        else max(gate.ceiling - spent_before, 0.0)
    )
    arrival_alone: dict[str, Any] | None = None
    if arrival is not None:
        if left is not None and planned and estimate + arrival.estimate > left:
            # As for the schedule below: the grain checks keep the room, and the
            # count by capture time is offered rather than taking both down.
            dk.offer_arrival(arrival)
            arrival_alone = {
                "estimate": arrival.estimate,
                "per_table": arrival.per_table,
            }
            arrival = None
        else:
            estimate += arrival.estimate
            for key, value in arrival.per_table.items():
                per_table[key] = per_table.get(key, 0.0) + value
    offered_alone: dict[str, Any] | None = None
    if schedule is not None:
        ahead = planned or arrival is not None
        if left is not None and ahead and estimate + schedule.estimate > left:
            # Together they do not fit: the grain checks, which can confirm a
            # cause on their own, keep the room, and the build-times read is
            # offered rather than taking both down with it.
            dk.offer_schedule(schedule)
            offered_alone = {
                "estimate": schedule.estimate,
                "per_table": schedule.per_table,
            }
            schedule = None
        else:
            estimate += schedule.estimate
            for key, value in schedule.per_table.items():
                per_table[key] = per_table.get(key, 0.0) + value
    price: dict[str, Any] = {"estimate": estimate, "per_table": per_table}
    if offered_alone is not None:
        price["schedule_offered"] = offered_alone
    if arrival_alone is not None:
        price["arrival_offered"] = arrival_alone
    if not planned and schedule is None and arrival is None:
        return price, None
    if left is not None and estimate > left:
        # One confirmation covers the whole command: what the incident read
        # spent comes out of the same per-command ceiling, and checks that no
        # longer fit are offered rather than asked for a second time.
        price["offered"] = True
        if schedule is not None:
            dk.offer_schedule(schedule)
        if arrival is not None:
            dk.offer_arrival(arrival)
        for item, held_plan in planned:
            item.candidates.append(
                _loader(
                    "not_checked",
                    "scan_offered",
                    f"the check on {held_plan.identifier} was priced at what the "
                    "per-command ceiling has left after the incident read, and did "
                    "not fit; it is offered under price.checks",
                    relation=held_plan.identifier,
                    columns=held_plan.spec.columns,
                    check=GRAIN_CHECK,
                )
            )
        return price, None
    quote = command_args.billed_handshake(
        COMMAND,
        adapter,
        estimate,
        per_table=per_table,
        notes=[
            *(
                [
                    f"{len(planned)} uniqueness check(s) of the grain axis, one "
                    "per source relation a failing uniqueness test's model reads"
                ]
                if planned
                else []
            ),
            *(
                [
                    f"{len(arrival.probes)} count(s) of a source's rows by capture "
                    "time, one per source relation a failing completeness or "
                    "freshness test reads, over its capture and event columns"
                ]
                if arrival is not None
                else []
            ),
            *(
                [
                    "one read of Elementary's dbt_run_results for the build "
                    "times of the failing tests' models and their parents"
                ]
                if schedule is not None
                else []
            ),
        ],
        axes=["grain"] if planned else [],
    )
    if quote is not None:
        price["estimate"] = quote.estimate
    if arrival is not None:
        dk.run_arrival(engine, adapter, arrival, COMMAND)
    if schedule is not None:
        dk.run_schedule(engine, adapter, schedule, COMMAND)

    config = engine.config
    for item, held_plan in planned:
        batched = drift_mod.batched_probes(adapter, held_plan.plan)
        probes = drift_mod.run_batched_probes(adapter, batched)
        noted = len(held_plan.plan.notes)
        findings = drift_mod.grain_drift(
            adapter,
            held_plan.plan,
            timeout_seconds=config.query.timeout_seconds,
            min_rows=config.maintain.grain_min_rows,
            probes=probes,
        )
        if warnings is not None:
            warnings.extend(held_plan.plan.notes[noted:])
        candidate = _answer(held_plan, findings, adapter)
        item.candidates.append(candidate)
        if candidate.status == "confirmed":
            item.next_steps.append(_repair_step(held_plan))
    return price, quote


def _resolve(identifiers: Mapping[str, Any], spec: _Spec) -> str | None:
    """The source as the adapter spells it, where the connection lists it."""

    want_schema = spec.schema.casefold()
    want_name = spec.name.casefold()
    want_db = (spec.database or "").casefold()
    for identifier in sorted(identifiers):
        parts = identifier.split(".")
        if len(parts) < 2:
            continue
        if parts[-1].casefold() != want_name or parts[-2].casefold() != want_schema:
            continue
        if len(parts) >= 3 and want_db and parts[-3].casefold() != want_db:
            continue
        return identifier
    return None


def _plan(
    adapter: Adapter,
    identifier: str,
    columns: tuple[str, ...],
    spec: _Spec,
    before: Snapshot | None,
) -> _Planned:
    """The grain axis's plan for one source relation.

    With a before snapshot whose measurement proved the key unique, the plan
    ``maintain check`` itself builds from that snapshot, narrowed to this
    relation: a lost key is ``key_lost_uniqueness``. Otherwise the declared
    check, which needs no baseline: the test's claim held to the relation.
    """

    from . import drift as drift_mod

    if before is not None:
        plan = drift_mod.grain_plan(adapter, before, scope={identifier})
        wanted = [c.casefold() for c in columns]
        if len(columns) == 1:
            measured = any(
                wanted[0] in {k.casefold() for k in keys}
                for _ds, keys, _rows in plan.key_checks
            )
        else:
            measured = any(
                any(
                    sorted(k.casefold() for k in combo) == sorted(wanted)
                    for combo in combos
                )
                for _ds, combos, _rows in plan.composite_checks
            )
        if measured:
            # Only the tested key is scanned: the other keys the snapshot
            # proved on the relation are not this incident's.
            single = wanted[0] if len(columns) == 1 else None
            narrowed = plan._replace(
                key_checks=[
                    (ds, [k for k in keys if k.casefold() == single], rows)
                    for ds, keys, rows in plan.key_checks
                    if single is not None and single in {k.casefold() for k in keys}
                ],
                composite_checks=[
                    (
                        ds,
                        [
                            c
                            for c in combos
                            if sorted(k.casefold() for k in c) == sorted(wanted)
                        ],
                        rows,
                    )
                    for ds, combos, rows in plan.composite_checks
                    if single is None
                ],
                widening_checks=[
                    (ds, [c for c in combos if c[-1].casefold() == single], rows)
                    for ds, combos, rows in plan.widening_checks or []
                    if single is not None
                ],
                fanout_pairs=[],
                declared_composite_checks=[],
                declared_join_checks=[],
                join_cardinality_checks=[],
                null_checks=[],
            )
            return _Planned(spec, identifier, narrowed, True, before)
    meta, _ = adapter.table_metadata(identifier)
    plan = drift_mod.GrainPlan(
        key_checks=[],
        fanout_pairs=[],
        composite_checks=[],
        declared_composite_checks=[
            (Dataset(identifier=identifier), [list(columns)], meta.row_count)
        ],
        notes=[],
    )
    return _Planned(spec, identifier, plan, False, before)


def _answer(
    held: _Planned, findings: Iterable[Any], adapter: Adapter
) -> diag.Candidate:
    """The candidate as the grain axis answered it."""

    wanted = sorted(c.casefold() for c in held.spec.columns)
    code = "key_lost_uniqueness" if held.measured else "declared_grain_not_unique"
    hit = None
    for finding in findings:
        if finding.code != code or finding.identifier != held.identifier:
            continue
        named = finding.data.get("columns") or [finding.column]
        if sorted(str(c).casefold() for c in named) == wanted:
            hit = finding
            break
    columns = tuple(held.spec.columns)
    base: dict[str, Any] = {
        "owner": "loader",
        "kind": "duplicate_load",
        "relation": held.identifier,
        "columns": columns,
        "check": GRAIN_CHECK,
        "finding": code,
    }
    members = ", ".join(columns)
    against = (
        "the snapshot that bounds the break, whose measurement proved it unique"
        if held.measured
        else "the failing test's own claim, with no baseline needed"
    )
    if hit is None:
        meta, _ = adapter.table_metadata(held.identifier)
        if meta.row_count is None:
            # Nothing counted the relation (a view, an external table), so the
            # grain axis judged nothing: not checked, never read as unique.
            return diag.Candidate(
                **base,
                status="not_checked",
                reason="uncounted",
                detail=f"nothing counted {held.identifier}'s rows, so the grain "
                f"axis could not judge whether ({members}) is unique on it",
                evidence={"measured_against": _against(held)},
            )
        return diag.Candidate(
            **base,
            status="ruled_out",
            reason="still_unique" if meta.row_count else "no_rows",
            detail=f"({members}) is unique on {held.identifier}, held to {against}: "
            "the loader delivered each key once",
            evidence={"row_count": meta.row_count, "measured_against": _against(held)},
        )
    distinct = hit.data.get("distinct_count")
    rows = hit.data.get("row_count")
    evidence: dict[str, Any] = {
        "distinct_count": distinct,
        "row_count": rows,
        "duplicate_rows": (rows - distinct)
        if isinstance(rows, int) and isinstance(distinct, int)
        else None,
        "measured_against": _against(held),
    }
    if held.measured and held.before is not None:
        evidence["volume"] = _volume(adapter, held)
    return diag.Candidate(
        **base,
        status="confirmed",
        detail=f"({members}) is not unique on {held.identifier}, the source "
        f"{held.spec.model} reads: {distinct} distinct over {rows} rows, held to "
        f"{against}. The loader delivered keys more than once",
        evidence=evidence,
    )


def _against(held: _Planned) -> dict[str, Any]:
    if held.measured and held.before is not None:
        return {"snapshot_created_at": held.before.created_at}
    return {"claim": held.spec.test}


def _volume(adapter: Adapter, held: _Planned) -> dict[str, Any] | None:
    """The volume axis's row counts on the relation since the before snapshot:
    evidence beside the confirmation, never the confirmation itself."""

    from ..cache import ColumnProfile
    from . import drift as drift_mod

    if held.before is None:
        return None
    meta, columns = adapter.table_metadata(held.identifier)
    current = [
        Dataset(
            identifier=meta.identifier,
            object_type=meta.object_type,
            row_count=meta.row_count,
            byte_size=meta.byte_size,
            columns=[
                ColumnProfile(name=c.name, data_type=c.data_type, nullable=c.nullable)
                for c in columns
            ],
        )
    ]
    for finding in drift_mod.volume_drift(current, held.before, {held.identifier}):
        if finding.identifier == held.identifier:
            return {
                "finding": finding.code,
                "row_count_before": finding.data.get("row_count_before"),
                "row_count_after": finding.data.get("row_count_after"),
            }
    return None


def _repair_step(held: _Planned) -> dict[str, str]:
    """The ``transform`` step a confirmed duplicate delivery hands on."""

    model = held.spec.model.split(".")[-1]
    members = ", ".join(held.spec.columns)
    return {
        "code": "keep_one_row_per_key",
        "relation": held.identifier,
        "model": model,
        "command": (
            f'dex transform plan "keep one row per ({members}) from '
            f'{held.identifier} in {model}" --edits-file <edits.json>'
        ),
        "purpose": (
            "hand the repair to transform as a reviewable plan: the loader "
            f"delivered ({members}) more than once, so either the load is "
            "repaired at the loader or the model keeps one row per key; "
            "diagnosis writes neither"
        ),
    }


__all__ = ["COMMAND", "GRAIN_CHECK", "diagnose", "diagnose_codes"]
