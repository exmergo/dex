"""What the maintain commands return.

Detection results share one shape, :class:`DriftResult`, because every detector
answers the same question at a different cost: what has moved since the baseline
someone vouched for. Which axes ran is part of the answer, not an implementation
detail, so it is on the record: "no findings" from a run that skipped the grain
axis means something quite different from "no findings" from a full sweep.
"""

from __future__ import annotations

from typing import Any, ClassVar, Literal

from pydantic import BaseModel, Field

from ..explore.summary import ExcludedObjects
from ..results import Result
from .acknowledgements import Acknowledged, NotApplied
from .advance import Advance
from .drift import AxisResult, DriftFinding
from .provenance import configuration_data, revision_data
from .reconcile import Proposal
from .selection import PlanAnswer, Selection
from .snapshot import Snapshot


class LayerFingerprint(BaseModel):
    """Counts from a fingerprinted dbt layer, or nothing when there was none.

    ``model_count`` and ``file_count`` are also what the ``schema`` axis's
    ``model_added``/``model_removed``/``model_changed`` findings diff against
    the next time ``maintain check``/``maintain schema`` runs (see
    :func:`~.drift.transform_drift`); these counters are the pinned side of
    that comparison, legible on their own so a reviewer glancing at the
    snapshot's shape is not left guessing what a ``file_count`` of zero
    beside a dozen models means.
    """

    file_count: int | None = None
    model_count: int | None = None
    source_count: int | None = None
    semantic_model_count: int | None = None
    metric_count: int | None = None
    #: Models whose declaration was fingerprinted (#497), or on a native
    #: semantic layer the definitions whose declaration was (#995). ``None``
    #: when the format does not read declarations, so the next run reports the
    #: declaration axis as unchecked; ``0`` when it does and none are declared.
    declared_model_count: int | None = None

    def transform_data(self) -> dict[str, Any]:
        return {
            "file_count": self.file_count,
            "model_count": self.model_count,
            "source_count": self.source_count,
            "declared_model_count": self.declared_model_count,
        }

    def semantic_data(self) -> dict[str, Any]:
        return {
            "semantic_model_count": self.semantic_model_count,
            "metric_count": self.metric_count,
            "declared_model_count": self.declared_model_count,
        }


class SnapshotResult(Result):
    """The captured baseline. ``snapshot`` is the object itself, for a caller
    that wants to diff or archive it without reading it back from the store."""

    snapshot: Snapshot | None = None
    snapshot_path: str = ""
    warehouse_from: str = ""
    dataset_count: int = 0
    relationship_count: int = 0
    grain_baseline_count: int = 0
    #: How many pinned objects carry column detail. Below ``dataset_count`` means
    #: the rest were pinned as metadata alone, so the schema axis has no columns
    #: to compare for them. Structural rather than prose-only because a host
    #: automating the accept needs to gate on it.
    column_detail_count: int = 0
    cache_updated_at: str | None = None
    #: ``True`` only when `--project-only` retained the previously measured
    #: warehouse side instead of opening a warehouse connection.
    warehouse_carried_forward: bool = False
    #: What a cache-pinned snapshot checked about the profiles it pinned, and
    #: which no longer described their relation (#1518): see
    #: :class:`~.stale_profiles.ProfileCheck`. ``None`` where the baseline was
    #: not pinned from the cache (metadata, or carried forward).
    profile_check: dict[str, Any] | None = None
    transform_layer: LayerFingerprint | None = None
    semantic_layer: LayerFingerprint | None = None
    #: ``none`` on a baseline pinned in values-free mode (#2047): it holds no
    #: value read from a table. ``None`` outside the mode, where nothing is
    #: claimed and the key is left out.
    baseline_values: Literal["none"] | None = None
    #: What moved and what was carried forward, on a snapshot of selected findings or
    #: relations (#2049). ``None`` on a whole one, which leaves the key out. Its
    #: ``carried_forward`` is complete here and capped in the payload.
    advance: Advance | None = None
    #: One record per watched JSON column (#2111): ``pinned``, ``carried_forward`` or
    #: ``not_pinned``, with why. ``None`` where none is declared, which leaves the key
    #: out.
    shape_coverage: list[dict[str, Any]] | None = None

    def _orchestration_data(self) -> dict[str, Any] | None:
        """The orchestration layer pinned (#1736), as counts: ``None`` where
        orchestration is off."""

        layer = self.snapshot.orchestration_layer if self.snapshot else None
        if layer is None:
            return None
        return {
            "schedule": layer.schedule,
            "entry_count": len(layer.entries),
            "definition_count": len(layer.definitions),
            "definitions_unread": list(layer.definitions_unread),
            "definitions_complete": layer.definitions_complete,
            "unread": layer.unread,
        }

    def data(self) -> dict[str, Any]:
        return {
            "snapshot_path": self.snapshot_path,
            "baseline": {
                "from": self.warehouse_from,
                "dataset_count": self.dataset_count,
                "relationship_count": self.relationship_count,
                "grain_baseline_count": self.grain_baseline_count,
                "column_detail_count": self.column_detail_count,
                "cache_updated_at": self.cache_updated_at,
                "carried_forward": self.warehouse_carried_forward,
                "profile_check": self.profile_check,
                "revision": revision_data(
                    self.snapshot.revision if self.snapshot else None
                ),
                "configuration": configuration_data(
                    self.snapshot.configuration if self.snapshot else None
                ),
                **(
                    {"values": self.baseline_values}
                    if self.baseline_values is not None
                    else {}
                ),
            },
            "transform_layer": (
                self.transform_layer.transform_data()
                if self.transform_layer is not None
                else None
            ),
            "semantic_layer": (
                self.semantic_layer.semantic_data()
                if self.semantic_layer is not None
                else None
            ),
            "orchestration_layer": self._orchestration_data(),
            **({"advance": self.advance.data()} if self.advance is not None else {}),
            **(
                {"shape_coverage": self.shape_coverage}
                if self.shape_coverage is not None
                else {}
            ),
        }


def acknowledgement_data(
    acknowledged: list[Acknowledged], not_applied: list[NotApplied]
) -> dict[str, Any]:
    """The payload keys every report of maintain findings carries (#646).
    ``acknowledged`` is always there; the other only where an entry named a
    finding it did not cover."""

    payload: dict[str, Any] = {"acknowledged": [a.data() for a in acknowledged]}
    if not_applied:
        payload["acknowledgements_not_applied"] = [
            n.model_dump(mode="json") for n in not_applied
        ]
    return payload


class DriftResult(Result):
    """Findings from one or more drift axes, ranked most-severe first.

    ``by_axis`` is the per-axis split and ``findings`` the merged ranking. Both
    are reported because they answer different questions: the ranking says what
    to look at, the split says what was looked at. The split carries the actual
    findings too: an empty per-axis list must mean that axis found nothing, not
    that its findings live only in the merged ranking.
    """

    findings: list[DriftFinding] = Field(default_factory=list)
    by_axis: dict[str, AxisResult] = Field(default_factory=dict)
    snapshot_created_at: str | None = None
    warehouse_from: str = ""
    drift_path: str = ""
    #: Whether the semantic axis's declaration focus compared the two sides
    #: (#497), and why not when it did not. ``None`` on a command that does not
    #: run that focus, which leaves the key out of the payload rather than
    #: reporting a check that was never attempted.
    declaration_drift: dict[str, Any] | None = None
    #: The Elementary package's relations the warehouse axes left out (#1613),
    #: in the block ``explore`` returns. ``None`` on a command that reads no
    #: warehouse axis (``maintain semantic``), which leaves the key out; every
    #: other drift command carries it, ``count: 0`` when nothing was left out.
    excluded: ExcludedObjects | None = None
    #: In values-free mode (#2047), whether the stored baseline holds values:
    #: ``none``, or ``withheld`` where it does and this run left them out of what
    #: it read. ``None`` outside the mode, which leaves the key out.
    baseline_values: Literal["none", "withheld"] | None = None
    #: The commit and the configuration the baseline was taken at, each held to the
    #: current one (#2050): see :mod:`.provenance`.
    revision: dict[str, Any] = Field(default_factory=dict)
    configuration: dict[str, Any] = Field(default_factory=dict)
    #: Findings taken out of ``findings`` because
    #: ``maintain.acknowledged_findings`` accounts for them, and the entries that
    #: name a finding here and do not (#646).
    acknowledged: list[Acknowledged] = Field(default_factory=list)
    acknowledgements_not_applied: list[NotApplied] = Field(default_factory=list)
    #: One record per watched JSON column (#2111): ``compared``, ``not_pinned`` or
    #: ``unchecked`` with a ``reason_code``. ``None`` on a command that does not look,
    #: and on ``maintain check`` where none is declared, which leaves the key out.
    shape_coverage: list[dict[str, Any]] | None = None

    def data(self) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "findings": [f.model_dump(mode="json") for f in self.findings],
            "finding_count": len(self.findings),
            **acknowledgement_data(
                self.acknowledged, self.acknowledgements_not_applied
            ),
            "axes_run": sorted(self.by_axis),
            "axes": {
                axis: {
                    **result.model_dump(mode="json"),
                    "finding_count": len(result.findings),
                }
                for axis, result in self.by_axis.items()
            },
            "baseline": {
                "snapshot_created_at": self.snapshot_created_at,
                "from": self.warehouse_from,
                "revision": self.revision,
                "configuration": self.configuration,
            },
            "drift_path": self.drift_path,
        }
        if self.baseline_values is not None:
            payload["baseline"]["values"] = self.baseline_values
        if self.declaration_drift is not None:
            payload["declaration_drift"] = self.declaration_drift
        if self.excluded is not None:
            payload["excluded"] = self.excluded.model_dump(mode="json")
        if self.shape_coverage is not None:
            payload["shape_coverage"] = self.shape_coverage
        return payload


class VerifyResult(Result):
    """A baseline-free sweep's findings: is the project correct right now,
    not what changed since a snapshot (#224).

    ``suppressed`` names finding classes that did not run and why -- a
    project that fails to compile suppresses every manifest-derived class,
    and a class needing dbt artifacts that are not on disk yet (no
    ``run_results.json``, an unreachable warehouse for the relation check)
    says so here rather than reporting a silent, indistinguishable "clean"
    (#172's inertness requirement). Reported even when empty, the same
    reasoning ``axes_run`` on :class:`DriftResult` already carries: a caller
    deciding whether to trust an empty ``findings`` needs to know what ran.
    """

    always_reports_notes: ClassVar[bool] = True

    model_relations: dict[str, str | None] = Field(default_factory=dict)
    findings: list[DriftFinding] = Field(default_factory=list)
    suppressed: dict[str, str] = Field(default_factory=dict)
    target: str | None = None
    judged_namespace: str | None = None
    manifest_target: str | None = None
    #: One record per join the project writes (#857): declared, measured,
    #: contradicted or unchecked. ``None`` when the axis did not run at all.
    join_coverage: list[dict] | None = None
    #: One record per declared ``population.parent`` (#857).
    parent_population: list[dict] | None = None
    #: One record per declared ``history`` temporal contract (#1027).
    temporal_contracts: list[dict] | None = None
    #: One record per declared ``freshness`` on a time column (#1460).
    freshness: list[dict] | None = None
    #: One record per declared ``not_future`` on a time column (#2053).
    not_future: list[dict] | None = None
    #: Each key under ``meta.dex`` no reader knows at that placement
    #: (#2206), by file, resource, column and key, never its value. A
    #: warning each, never a finding: nothing is refused, and the findings
    #: and exit code are what they were. ``None`` where the manifest could
    #: not be read, which leaves the key out.
    unread_declaration_keys: list[dict] | None = None
    #: One record per limit declared on a metric (#2055): ``satisfied``,
    #: ``contradicted``, or ``unchecked`` with a ``reason_code``.
    metric_limits: list[dict] | None = None
    #: One record per source table declared as a raw log (#2112), judged or not:
    #: ``raw_log`` for the declaration against the relations, ``load_freshness``
    #: for the age of its latest complete load where it declares a limit.
    #: Not ``raw_logs``: the envelope refuses a list of records under a key that
    #: reads as raw rows, and that guard is not this field's to loosen.
    declared_logs: list[dict] | None = None
    #: One record per declared grain key (#1223): ``proven``, ``broken``,
    #: ``not_applicable``, ``unchecked`` or ``not_planned``, each with a
    #: ``reason`` code where it was not judged. ``None`` when the grain class
    #: did not run at all, which ``suppressed["grain"]`` then says.
    grain_coverage: list[dict] | None = None
    #: One record per declared foreign key a project format with no dbt
    #: artifacts supplies (#1197): satisfied, contradicted, not applicable or
    #: unchecked. ``None`` when the axis did not run (always, on dbt).
    foreign_key_coverage: list[dict] | None = None
    #: The dbt runs build status was read from (#1524): each with its
    #: ``invocation_id``, ``generated_at``, ``command``, ``artifact``,
    #: ``cold``, ``invoked_by``, ``latest`` and the count of ``nodes`` judged
    #: by it, plus the runs ``ignored`` and why. ``None`` when no run was read.
    build_status_runs: dict | None = None
    #: Findings taken out of ``findings`` because
    #: ``maintain.acknowledged_findings`` accounts for them, and the entries that
    #: name a finding here and do not (#646).
    acknowledged: list[Acknowledged] = Field(default_factory=list)
    acknowledgements_not_applied: list[NotApplied] = Field(default_factory=list)

    def data(self) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "findings": [f.model_dump(mode="json") for f in self.findings],
            "model_relations": self.model_relations,
            "finding_count": len(self.findings),
            **acknowledgement_data(
                self.acknowledged, self.acknowledgements_not_applied
            ),
            "suppressed": self.suppressed,
        }
        if self.build_status_runs is not None:
            payload["build_status_runs"] = self.build_status_runs
        if self.grain_coverage is not None:
            payload["grain_coverage"] = self.grain_coverage
        if self.join_coverage is not None:
            payload["join_coverage"] = self.join_coverage
        if self.foreign_key_coverage is not None:
            payload["foreign_key_coverage"] = self.foreign_key_coverage
        if self.parent_population:
            payload["parent_population"] = self.parent_population
        if self.temporal_contracts:
            payload["temporal_contracts"] = self.temporal_contracts
        if self.freshness:
            payload["freshness"] = self.freshness
        if self.not_future:
            payload["not_future"] = self.not_future
        if self.unread_declaration_keys:
            payload["unread_declaration_keys"] = self.unread_declaration_keys
        if self.metric_limits:
            payload["metric_limits"] = self.metric_limits
        if self.declared_logs:
            payload["declared_logs"] = self.declared_logs
        if self.target is not None:
            payload["target"] = self.target
        if self.judged_namespace is not None:
            payload["judged_namespace"] = self.judged_namespace
        if self.manifest_target is not None:
            payload["manifest_target"] = self.manifest_target
        return payload


class CoverageResult(Result):
    """Which project resources the dbt tests reach (#1280).

    Read from a parsed manifest alone. ``summary`` leads the payload, so a read
    cut off after a few kilobytes still gets every total, and each of its
    ratios carries its own numerator, denominator and what the denominator is:
    presence, unit tests, downstream-only protection, incremental branches and
    asserted columns are separate questions and never blended into one number.
    ``suppressed`` names the inventory when it could not run (a project that
    does not compile, no manifest to read), so an empty inventory is never read
    as a project with no tests.
    """

    always_reports_notes: ClassVar[bool] = True

    summary: dict[str, Any] | None = None
    scope: dict[str, Any] | None = None
    sections: dict[str, list[dict[str, Any]]] = Field(default_factory=dict)
    excluded: dict[str, Any] | None = None
    elided: dict[str, int] | None = None
    findings: list[DriftFinding] = Field(default_factory=list)
    suppressed: dict[str, str] = Field(default_factory=dict)
    #: Where the manifest came from: ``parsed`` (a fresh ``dbt parse`` of the
    #: tree as it stands) or ``artifact`` (the newest one on disk, which a
    #: warning dates), with ``generated_at`` where dbt recorded it.
    manifest: dict[str, Any] | None = None
    #: The latest run results each test status was read from (#1285): its
    #: invocation, when dbt wrote it and how old it is. ``None`` where no run
    #: was found, which a note says; every test then reads ``not_run``.
    last_run: dict[str, Any] | None = None
    #: What checks each declared fact (#1283): a summary and one record per
    #: fact, ``checked_by`` a dbt test, ``maintain verify``, both or nothing,
    #: and the tests whose claim names no declared fact (#1498).
    declarations: dict[str, Any] | None = None
    #: Which models the schedule reaches (#1755): per model its trigger and
    #: evidence and the ``on_cron`` entries that build it, orphans first; or,
    #: where ``dex_schedule.yml`` was not read, ``status: not_read`` and why.
    schedule: dict[str, Any] | None = None
    #: What ``--mutate`` refreshed (#1284): the models attempted, refreshed,
    #: refused, skipped, not run and left for the next run. ``None`` without
    #: ``--mutate``, so the key is absent rather than empty.
    refresh: dict[str, Any] | None = None
    #: What singular tests read (#1282): how many were read, from where, and
    #: each one that could not be, with a reason code.
    singular_tests: dict[str, Any] | None = None

    def data(self) -> dict[str, Any]:
        payload: dict[str, Any] = {}
        if self.summary is not None:
            payload["summary"] = self.summary
        if self.refresh is not None:
            payload["refresh"] = self.refresh
        payload["suppressed"] = self.suppressed
        if self.findings:
            payload["findings"] = [f.model_dump(mode="json") for f in self.findings]
        if self.scope is not None:
            payload["scope"] = self.scope
        if self.manifest is not None:
            payload["manifest"] = self.manifest
        if self.summary is not None:
            payload["last_run"] = self.last_run
        payload.update(self.sections)
        if self.declarations is not None:
            payload["declarations"] = self.declarations
        if self.singular_tests is not None:
            payload["singular_tests"] = self.singular_tests
        if self.schedule is not None:
            payload["schedule"] = self.schedule
        if self.excluded is not None:
            payload["excluded"] = self.excluded
        if self.elided is not None:
            payload["elided"] = self.elided
        return payload


class IncidentsResult(Result):
    """The incidents the sources hold for the selected tests (#1472).

    ``sources`` names every source, ``read``, ``missing`` or ``refused`` with a
    reason code for the last two, so an empty ``incidents`` list is never read
    as a clean history: it means no failure only where a source reads
    ``read``.
    ``window`` is the invocations the read covered, ``price`` what the read was
    priced at and settled at, and each incident carries its coverage and
    retention bound (#1465).
    """

    sources: dict[str, dict[str, Any]] = Field(default_factory=dict)
    window: dict[str, Any] = Field(default_factory=dict)
    price: dict[str, Any] | None = None
    incidents: list[dict[str, Any]] = Field(default_factory=list)
    schedules: dict[str, dict[str, Any]] = Field(default_factory=dict)
    #: The selection, where one was given: the names and how many tests they
    #: select. ``None`` with no names, which selects every test.
    scope: dict[str, Any] | None = None
    next_steps: list[dict[str, str]] = Field(default_factory=list)

    def data(self) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "sources": self.sources,
            "window": self.window,
            "price": self.price,
            "incidents": self.incidents,
            "schedules": self.schedules,
        }
        if self.scope is not None:
            payload["scope"] = self.scope
        payload["next_steps"] = self.next_steps
        return payload


class DiagnoseResult(Result):
    """Each open incident diagnosed to a cause, or to none (#1475).

    ``diagnoses`` holds one :class:`~.diagnosis.Diagnosis` per open incident:
    its range, the snapshots that bound it, the window no recorded state
    covers, and every candidate with the check that answered it.
    ``not_diagnosed`` names the incidents that are not open. ``series`` is the
    committed snapshot series as read. ``sources``, ``window`` and ``scope``
    are the incident read's, as ``maintain incidents`` reports them; ``price``
    keeps that read's price apart from the checks'.
    """

    diagnoses: list[dict[str, Any]] = Field(default_factory=list)
    not_diagnosed: list[dict[str, Any]] = Field(default_factory=list)
    series: dict[str, Any] = Field(default_factory=dict)
    sources: dict[str, dict[str, Any]] = Field(default_factory=dict)
    window: dict[str, Any] = Field(default_factory=dict)
    price: dict[str, Any] | None = None
    scope: dict[str, Any] | None = None
    next_steps: list[dict[str, Any]] = Field(default_factory=list)

    def data(self) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "diagnoses": self.diagnoses,
            "not_diagnosed": self.not_diagnosed,
            "series": self.series,
            "sources": self.sources,
            "window": self.window,
            "price": self.price,
        }
        if self.scope is not None:
            payload["scope"] = self.scope
        payload["next_steps"] = self.next_steps
        return payload


class ReconcileResult(Result):
    """Proposed fixes for detected drift, as a stored plan of reviewable diffs.

    ``mechanical`` proposals have edits behind them and land in a plan;
    ``advisory`` ones are decisions only a human can make, so a result with
    proposals but no ``plan_id`` is the normal shape, not a failure.
    """

    proposals: list[Proposal] = Field(default_factory=list)
    plan_id: str | None = None
    #: The plan holding a native semantic layer's own edits, stored through
    #: that vendor's authoring route. Separate from ``plan_id`` because the two
    #: plans land in different trees and are validated by different rules.
    semantic_plan_id: str | None = None
    #: The plan re-deriving the schedule's stale entries (#1736), apart from
    #: the project's: it writes into the orchestration project.
    orchestration_plan_id: str | None = None
    #: The plan giving at-risk deadlines their own lead (#1734).
    deadline_plan_id: str | None = None
    #: Each stored plan and the findings whose edits it holds (#2048).
    answers: list[PlanAnswer] = Field(default_factory=list)
    #: What was selected and what it leaves, ``None`` where nothing was.
    selection: Selection | None = None

    def data(self) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "proposals": [p.model_dump(mode="json") for p in self.proposals],
            "proposal_count": len(self.proposals),
        }
        if self.proposals:
            # The mechanical/advisory split is how a reader decides what to
            # review and what to act on by hand. With nothing to split it is
            # two zeroes restating the count above, so it stays off.
            payload["mechanical_count"] = sum(
                1 for p in self.proposals if p.kind == "mechanical"
            )
            payload["advisory_count"] = sum(
                1 for p in self.proposals if p.kind == "advisory"
            )
        if self.plan_id is not None:
            payload["plan_id"] = self.plan_id
        if self.semantic_plan_id is not None:
            payload["semantic_plan_id"] = self.semantic_plan_id
        if self.orchestration_plan_id is not None:
            payload["orchestration_plan_id"] = self.orchestration_plan_id
        if self.deadline_plan_id is not None:
            payload["deadline_plan_id"] = self.deadline_plan_id
        if self.answers:
            payload["answers"] = [a.model_dump(mode="json") for a in self.answers]
        if self.selection is not None:
            payload["selection"] = self.selection.model_dump(mode="json")
        return payload
