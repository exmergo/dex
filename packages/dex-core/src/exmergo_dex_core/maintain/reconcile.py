"""Reconcile: from detected drift to proposed dbt edits.

Reconcile reads what detection recorded in `.dex/drift.json` and maps each
finding to the most honest response its axis allows. The action space differs
sharply by axis, and every proposal says which kind it is:

- ``mechanical``: schema drift on a dex-scaffolded staging model maps to a
  splice of each drifted column into the model's column list and into the YAML
  that already declares the model, and to nothing else. The model is never
  regenerated, so whatever a person wrote into it since it was scaffolded
  survives. High confidence, automatable, still a reviewable diff.
- ``advisory``: grain and semantic drift have no clean automatic fix (the
  warehouse is read-only and dex cannot know whether a new categorical value
  belongs in a metric), so the proposal is a decision surfaced, at most backed
  by a test edit that makes the break visible in builds.

Edits go through the same plan store ``transform apply`` writes from
(content-addressed plan id, hash-pinned edits), so reconcile itself never
writes to the project and human edits stay authoritative at apply time.
"""

from __future__ import annotations

import re
from collections.abc import Callable, Sequence
from pathlib import PurePosixPath
from typing import TYPE_CHECKING, Any

from pydantic import BaseModel, Field

from ..adapters.project import PlacingProject
from ..cache import ColumnProfile, DexCache
from ..config import PIIOverrideMatcher
from ..dbt_project import DbtProjectView, ProjectDefinitions, node_name
from ..explore.profile import detect_pii
from ..references import ReferenceIndex
from ..transform.plans import EditKind, PlanEdit
from ..transform.rewrite import (
    DecisionNeededError,
    RewriteError,
    column_tests,
    output_columns,
)
from .advisory_codes import AdvisoryCode, for_finding
from .covered import (
    CoveredFinding,
    Covering,
    PlanHistory,
    builds,
    model_reflects,
    reads_relation,
    reflects,
    sole_reader,
    splice,
)
from .declare import Covered, DeclarationEdits, Declined, Placed
from .drift import DriftFinding
from .shape_readers import advice as shape_advice
from .snapshot import Snapshot

if TYPE_CHECKING:
    from ..transform.plans import TransformPlan


class Proposal(BaseModel):
    """One reconcile proposal: what to do about one piece of drift.

    ``kind`` sets the expectation: a mechanical proposal is backed by edits in
    the plan; an advisory one is a surfaced decision, backed by an edit only
    when a test can make the break visible.

    ``covered`` is set where the project already reflects the drift: the model that
    does, and for each finding the applied plan shown to have made the change. No
    edit is behind it, so ``plan_id``, which names a plan to apply, stays ``None``.

    ``reason_code`` (:class:`.AdvisoryCode`) says why an advisory carries no edit
    and ``needs`` what it is waiting for. Both are ``None`` on a mechanical one. Build
    an advisory with :meth:`advisory`, and change ``kind`` with :meth:`planned` or
    :meth:`demote`, so the code always agrees with it.
    """

    axis: str
    kind: str
    finding_code: str
    identifier: str | None = None
    column: str | None = None
    action: str
    paths: list[str] = Field(default_factory=list)
    plan_id: str | None = None
    covered: Covering | None = None
    reason_code: str | None = None
    needs: str | None = None
    #: The findings this proposal is about (#2048): several where one edit folds
    #: a table's drifted columns.
    finding_ids: list[str] = Field(default_factory=list)
    finding: Any | None = Field(default=None, exclude=True)
    #: Per file, the findings with an edit there. ``paths`` says which files the
    #: proposal touches, not which of its findings touches each.
    edited: dict[str, list[str]] = Field(default_factory=dict, exclude=True)

    def model_post_init(self, _context: Any) -> None:
        if self.finding is not None and not self.finding_ids:
            self.finding_ids = [self.finding.finding_id]
        if self.kind == "mechanical" and not self.edited:
            self.edited = {path: list(self.finding_ids) for path in self.paths}
        if self.kind == "advisory":
            # A third-party provider's proposal may carry its own code, or none.
            self.reason_code = self.reason_code or AdvisoryCode.UNSPECIFIED.value
            self.needs = self.needs or _needs(self.reason_code)

    @classmethod
    def advisory(cls, *, code: AdvisoryCode | str, **fields: Any) -> Proposal:
        """A built-in advisory. An unlisted ``code`` raises."""

        listed = AdvisoryCode(code)
        return cls(
            kind="advisory",
            reason_code=listed.value,
            needs=listed.needs.value,
            **fields,
        )

    def recode(self, code: AdvisoryCode) -> None:
        self.reason_code, self.needs = code.value, code.needs.value

    def planned(self, plan_id: str, paths: list[str]) -> None:
        """An edit in ``plan_id`` now backs this proposal."""

        self.kind = "mechanical"
        self.plan_id, self.paths = plan_id, paths
        self.reason_code = self.needs = None

    def demote(self, code: AdvisoryCode) -> None:
        """The edit this proposal stood for did not come to be."""

        self.kind = "advisory"
        self.paths, self.edited = [], {}
        self.recode(code)


def _needs(code: str) -> str:
    try:
        return AdvisoryCode(code).needs.value
    except ValueError:
        return AdvisoryCode.UNSPECIFIED.needs.value


# Schema findings reconcile reads off the schema axis.
_PATCHABLE = {"column_added", "column_dropped", "column_retyped", "nullability_changed"}

#: The subset that has a written form. A retype has none: `data_type` carries the
#: connector's own spelling rather than a canonical one (Snowflake renders
#: NUMBER(38,0) and NUMBER(10,2) both as FIXED, BigQuery renders a repeated record
#: as ARRAY<STRUCT>), so a type dex wrote into a declaration would not be the
#: warehouse's. It is surfaced as a decision instead.
_MECHANICAL = {"column_added", "column_dropped", "nullability_changed"}


def _semantic_update_command(vendor: str | None) -> str | None:
    """Authoring command for the configured semantic vendor (#974).

    MetricFlow/dbt keeps ``semantic update``. Ossie, SLayer, Cube and Databricks
    Metric Views (#1258) each have their own ``semantic <vendor> update`` route;
    naming the dbt command under those vendors sends the operator to the wrong
    place. ``None`` for a vendor dex reads but does not author: there is no route
    to name.
    """

    from ..config import SEMANTIC_DOCUMENT_AUTHORING

    name = (vendor or "dbt").lower()
    if name == "dbt":
        return "semantic update"
    if name not in SEMANTIC_DOCUMENT_AUTHORING:
        return None
    return f"semantic {name} update"


def _semantic_update_hint(vendor: str | None) -> str:
    """How to update a semantic definition, for an advisory proposal."""

    command = _semantic_update_command(vendor)
    if command is None:
        return (
            "edit the semantic definition in its file (dex does not author the "
            f"{(vendor or '').lower()} layer yet)"
        )
    return f"update the semantic definition with `{command}`"


def _placed(placement: PlacingProject | None, kind: EditKind, table: str) -> str | None:
    """Where an edit of ``kind`` for ``table`` goes, asking the format first.

    ``None`` placement is the dbt scaffold convention, which keeps every caller
    that predates the seam on the paths it already had. A format that answers
    ``None`` for a kind is declining that kind, and the caller turns it into the
    same advisory a missing scaffold file produces.
    """

    if placement is None:
        # The same two kinds `DbtProject.edit_path` resolves, declined the same
        # way for the rest: this branch is that method's convention inlined for
        # callers holding no format, so answering a path where it answers `None`
        # would make the shim and the format disagree about the same input.
        suffix = {EditKind.MODEL_SQL: "sql", EditKind.SCHEMA_YML: "yml"}.get(kind)
        model = table if table.startswith("stg_") else f"stg_{table}"
        return None if suffix is None else f"models/staging/{model}.{suffix}"
    return placement.edit_path(kind, table)


def build(
    findings: list[DriftFinding],
    snap: Snapshot,
    cache: DexCache | None,
    view: Any | None,
    *,
    pii_overrides: PIIOverrideMatcher | None = None,
    placement: PlacingProject | None = None,
    definitions: ProjectDefinitions | None = None,
    applied_plans: Callable[[], Sequence[TransformPlan]] | None = None,
    reported: list[DriftFinding] | None = None,
) -> tuple[list[Proposal], list[PlanEdit], list[str]]:
    """Map findings to proposals and plan edits. Pure: writes nothing.

    ``view`` is ``None`` when the project format declines the write tier, or when
    it declares the tier but is not one dex can author edits for. Every proposal
    is advisory in that case and no edit is produced, which is the same outcome
    the scaffold-convention checks below already reach for a project that has no
    dex-scaffolded models, arrived at by declaration instead of by coincidence.

    ``pii_overrides`` carries the config's reviewed non-PII column paths, so a
    drift-added column a human already cleared is not re-flagged into the
    scaffolded meta.

    ``placement`` is the format answering where each edit lands. ``None`` keeps
    the dbt scaffold convention this module hard-coded before the seam existed,
    so a caller that does not pass one is unaffected.

    ``definitions`` is the format answering what the project *declares*, which is
    the question a file's bytes cannot answer. A model may declare a composite
    grain, and a column-level ``unique`` on one of its members then asserts
    something the project explicitly does not claim: dbt runs both tests and the
    new one fails every build forever, while a format that resolves the two the
    way dbt's semantics imply discards it. Neither is an edit worth proposing, so
    without this the module could only propose it and hope.

    ``applied_plans`` reads the plans applied to this project, so drift the project
    already reflects can name the one that absorbed it (#729). Called at most once,
    and only when something is covered; ``None`` names no plan.

    ``reported`` is the whole check where ``findings`` is a selection of it
    (#2048), so advice about accepting a new baseline still weighs what the
    selection left out."""

    proposals: list[Proposal] = []
    edits: list[PlanEdit] = []
    warnings: list[str] = []

    semantic_vendor = (
        snap.semantic_layer.vendor
        if snap.semantic_layer is not None and snap.semantic_layer.vendor
        else "dbt"
    )

    schema_patches: dict[str, list[DriftFinding]] = {}
    definition_churn = False
    orphan_identifiers: list[str] = []
    renames: list[tuple[DriftFinding, Proposal]] = []
    history = PlanHistory(applied_plans)
    for finding in findings:
        if (
            finding.axis == "schema"
            and finding.code in _PATCHABLE
            and finding.identifier is not None
        ):
            schema_patches.setdefault(finding.identifier, []).append(finding)
        elif finding.code.startswith("definition_") or finding.code.startswith(
            "model_"
        ):
            # A model added, removed, or content-changed is the project's own
            # edit, the same as a semantic definition changing: there is no
            # warehouse-side fix to propose.
            definition_churn = True
        else:
            if finding.code == "orphan_relation" and finding.identifier is not None:
                orphan_identifiers.append(finding.identifier)
            proposals.append(_advisory(finding, semantic_vendor=semantic_vendor))
            if finding.code == "possible_rename":
                renames.append((finding, proposals[-1]))

    declarations = DeclarationEdits(view, placement)
    for identifier, table_findings in sorted(schema_patches.items()):
        table = identifier.rsplit(".", 1)[-1]
        # A retype is always its own decision, and never a reason on its own to
        # rebuild anything: nothing dex writes carries a type, so a plan built for
        # one would propose the file it already has.
        proposals.extend(
            _retype_advisory(finding, semantic_vendor=semantic_vendor)
            for finding in table_findings
            if finding.code not in _MECHANICAL
        )
        written = [f for f in table_findings if f.code in _MECHANICAL]
        if not written:
            continue
        model_path = _placed(placement, EditKind.MODEL_SQL, table)
        if view is not None and model_path is None:
            # The format authors no staging model, and this drift was never about
            # one. The declaration it does place is a file the drift describes, and
            # patching it needs no profile to rebuild from: the finding carries
            # every fact a column entry states.
            placed = declarations.resolve(table)
            if isinstance(placed, Placed):
                _declare(
                    declarations,
                    placed,
                    identifier,
                    table,
                    written,
                    proposals,
                    pii_overrides,
                    history,
                )
            else:
                proposals.extend(
                    _schema_advisory(
                        identifier,
                        finding,
                        placed.reason,
                        AdvisoryCode.DECLARATION_NOT_PLACED,
                    )
                    for finding in written
                )
            continue
        if view is None or model_path is None or model_path not in view.files:
            reason = (
                "this project format cannot receive edits"
                if view is None
                else f"no dex-scaffolded staging model at {model_path}"
            )
            code = (
                AdvisoryCode.PROJECT_NOT_EDITABLE
                if view is None
                else AdvisoryCode.MODEL_NOT_FOUND
            )
            written = _covered_elsewhere(
                declarations,
                view,
                identifier,
                table,
                written,
                proposals,
                warnings,
                history,
                [dataset.identifier for dataset in snap.warehouse.datasets],
            )
            proposals.extend(
                _schema_advisory(identifier, finding, reason, code)
                for finding in written
            )
            continue
        if model_path != _placed(None, EditKind.MODEL_SQL, table):
            # The splice reads and writes dbt SQL, so a format placing its staging
            # model anywhere but dbt's scaffold path would have dbt edits written
            # into a file dex has no reason to think is dbt. Placement alone cannot
            # open that channel; refuse rather than write the mismatch.
            proposals.extend(
                Proposal.advisory(
                    code=AdvisoryCode.MODEL_NOT_PLACED,
                    axis="schema",
                    finding_code=finding.code,
                    identifier=identifier,
                    column=finding.column,
                    action=(
                        "this project format places a staging model somewhere "
                        "dex cannot author one for it; update "
                        f"stg_{table} wherever that model is defined"
                    ),
                    finding=finding,
                )
                for finding in written
            )
            continue
        reads = reads_relation(
            view,
            view.files[model_path].content,
            identifier,
            [dataset.identifier for dataset in snap.warehouse.datasets],
        )
        if reads is not True:
            # A same-named table in another source is not this one (#2213): a
            # source() counts only where its declaration resolves to the relation.
            reason = (
                f"stg_{table} does not read source(..., '{table}') declared as "
                f"{identifier}, so dex did not edit it"
                if reads is False
                else f"stg_{table} reads a source() whose declaration does not say "
                f"whether it is {identifier}, so dex did not edit it"
            )
            written = _covered_elsewhere(
                declarations,
                view,
                identifier,
                table,
                written,
                proposals,
                warnings,
                history,
                [dataset.identifier for dataset in snap.warehouse.datasets],
            )
            proposals.extend(
                _schema_advisory(
                    identifier, finding, reason, AdvisoryCode.MODEL_NOT_FOUND
                )
                for finding in written
            )
            continue
        log_columns = _log_recipe_columns(view.files[model_path].content, written)
        proposals.extend(
            _schema_advisory(
                identifier,
                finding,
                f"stg_{table} reads its log through a dex_log macro, whose `columns` "
                f"list and the final select both have to "
                f"{'gain' if finding.code == 'column_added' else 'lose'} "
                f"{finding.column}, and an incremental model then needs a "
                "--full-refresh",
                AdvisoryCode.COLUMN_READ_BY_LOGIC,
            )
            for finding in log_columns
        )
        written = [finding for finding in written if finding not in log_columns]
        if not written:
            continue
        _splice_model(
            declarations,
            view,
            model_path,
            identifier,
            table,
            written,
            proposals,
            warnings,
            pii_overrides,
            history,
        )

    _cover_renames(renames, proposals)
    if view is not None:
        # With no project to edit there is nowhere a `unique` test could go,
        # which the warning above already says once (#1293).
        warnings.extend(_grain_test_edits(proposals, declarations, definitions))
    edits.extend(declarations.edits())
    warnings.extend(declarations.warnings)
    _drop_empty_proposals(
        proposals, {edit.path for edit in edits}, declarations.refused
    )

    if definition_churn:
        warnings.append(_definition_churn_warning(reported or findings))
    if len(orphan_identifiers) > 1:
        warnings.append(
            f"{len(orphan_identifiers)} orphan relations found this run; once "
            "you've confirmed none are read, drop them together in one "
            "governed pass: dbt run-operation drop_orphan_relations --args "
            f"'{_run_operation_args(orphan_identifiers)}'"
        )
    return proposals, edits, warnings


# --- helpers -------------------------------------------------------------------


def _definition_churn_warning(findings: list[DriftFinding]) -> str:
    """Both ways forward for definition or model churn.

    A high-severity grain finding in the same check is a regression. The
    repair command comes first there, so a reader does not snapshot it.
    """

    recorded = (
        "definition or model changes since the baseline are recorded but not reconciled"
    )
    accept = (
        "run `explore map` then `maintain snapshot` to accept it as the new baseline"
    )
    repair = "repair the project through `transform plan`"
    if any(
        finding.axis == "grain" and finding.severity == "high" for finding in findings
    ):
        return (
            f"{recorded}: {repair} before accepting a baseline, because a "
            "high-severity grain finding is in this check; once the repair "
            f"holds and the project state is intended, {accept}"
        )
    return (
        f"{recorded}: if the current project state is intended, {accept}; "
        f"otherwise {repair}"
    )


def _run_operation_args(identifiers: list[str]) -> str:
    """The ``--args`` payload for ``dbt run-operation drop_orphan_relations``."""

    relations = ", ".join(f'"{identifier}"' for identifier in identifiers)
    return f"{{relations: [{relations}], dry_run: false}}"


def withheld_advisory(finding: DriftFinding) -> Proposal:
    """A finding recorded in values-free mode without the fields an edit is built
    from (#2047): how to get them, rather than an edit from what is left."""

    return Proposal.advisory(
        code=AdvisoryCode.FINDING_FIELDS_WITHHELD,
        axis=finding.axis,
        finding_code=finding.code,
        identifier=finding.identifier,
        column=finding.column,
        action=(
            "this finding was recorded in values-free mode, which left out "
            f"{', '.join(finding.data['withheld_fields'])}; re-run `maintain "
            f"{finding.axis}` outside the mode, then reconcile"
        ),
        finding=finding,
    )


def _advisory(
    finding: DriftFinding,
    *,
    semantic_vendor: str | None = None,
) -> Proposal:
    if finding.code == "orphan_relation":
        operation_args = _run_operation_args(
            [finding.identifier] if finding.identifier else []
        )
        return Proposal.advisory(
            code=AdvisoryCode.ORPHAN_UNCONFIRMED,
            axis=finding.axis,
            finding_code=finding.code,
            identifier=finding.identifier,
            column=finding.column,
            action=(
                "no dbt model or source declares this relation anymore; once "
                "you've confirmed nothing reads it, drop it through the "
                "governed macro (dex never executes this itself): scaffold "
                "it with `transform macro drop_orphan_relations` if the "
                "project does not have it yet, then run dbt run-operation "
                f"drop_orphan_relations --args '{operation_args}'"
            ),
            finding=finding,
        )
    if finding.code == "dimension_cardinality_changed":
        before = finding.data.get("distinct_before")
        after = finding.data.get("distinct_after")
        investigation = "check whether the dimension's population changed"
        if isinstance(before, (int, float)) and isinstance(after, (int, float)):
            if after < before:
                investigation = "check for missing categories or upstream filters"
            elif after > before:
                investigation = (
                    "check for additional categories or upstream population changes"
                )
        if not finding.exact:
            investigation += (
                "; the distinct counts are approximate, not proof of changed values"
            )
        return Proposal.advisory(
            code=AdvisoryCode.CARDINALITY_UNEXPLAINED,
            axis=finding.axis,
            finding_code=finding.code,
            identifier=finding.identifier,
            column=finding.column,
            action=investigation,
            finding=finding,
        )
    actions = {
        "table_added": (
            "a new table appeared; scaffold a staging model with "
            "`transform plan --scaffold` if it should enter the project"
        ),
        "table_dropped": (
            "the table is gone; remove its source declaration and decide the "
            "fate of the models built on it"
        ),
        "dangling_source": (
            "the declared source no longer matches the warehouse; remove or "
            "repoint the declaration and decide the downstream models' fate"
        ),
        "possible_rename": (
            "if this is a rename, confirm it by naming the new column "
            f"(`maintain reconcile --rename {_rename_example(finding)}`) and dex "
            "plans the staging model and the references; until then it is treated "
            "as a drop and an add"
        ),
        **dict.fromkeys(
            ("payload_path_dropped", "payload_path_retyped"),
            (
                shape_advice(finding)
                or "find the models that read this path and decide what they return "
                "now: a column cast from it is NULL or fails"
            )
            + ". Plan any change with `transform plan`, and accept the path with "
            f"`maintain snapshot --finding {finding.finding_id}`",
        ),
        "payload_path_added": (
            (shape_advice(finding) or "check whether a model reads this path")
            + "; add a column for it with `transform plan` if it is wanted, and accept "
            f"it with `maintain snapshot --finding {finding.finding_id}`"
        ),
        "payload_path_presence_fell": (
            (f"{said}. " if (said := shape_advice(finding)) else "")
            + "check whether the source changed when it sends this field; if the new "
            "share is expected, accept it with `maintain snapshot --finding "
            f"{finding.finding_id}`"
        ),
        "row_count_changed": (
            "check the load or pipeline; if the new volume is expected, accept "
            f"it with `maintain snapshot --finding {finding.finding_id}`"
        ),
        # No promise of a test here. `_grain_test_edits` runs after this and
        # declines on five separate paths, so a clause asserting an edit would be
        # false on most of them; it appends the clause itself where it does emit
        # one.
        "key_lost_uniqueness": (
            "decide: dedup upstream, change the declared grain, or accept the "
            "duplicates"
        ),
        "declared_grain_not_unique": (
            "the project asserts a grain the data does not have, so this is a "
            "declaration to fix rather than drift to absorb: widen the "
            "combination to the real grain, dedup upstream, or drop the claim. "
            "dex proposes no edit, because narrowing or widening a declared "
            "grain is choosing one"
        ),
        "join_orphans_increased": (
            "investigate the upstream load; a dbt `relationships` test would "
            "make the orphaned keys visible in builds"
        ),
        "declared_join_orphans": (
            "the project declares a join the data does not meet, and no "
            "baseline measurement shows it ever held, so this is not drift: repoint "
            "the declaration at the parent that holds these keys, load the "
            "missing parents, or drop the claim. Once the join is right, re-pin "
            "with `explore map --verify --use-project` (the map reads no "
            "declared join without it) and `maintain snapshot` so later runs "
            "judge it against a before"
        ),
        "dangling_reference": (
            _semantic_update_hint(semantic_vendor)
            + ", or restore the model/column it references"
        ),
        "join_cardinality_exceeded": (
            "the semantic layer declares an arity this join does not have, so "
            "measures aggregated across it are inflated: dedup the side that "
            "should be unique, or declare the cardinality the data has. dex "
            "proposes no edit, because which of the two is right is a decision"
        ),
        # A declaration is the project's own record of a decision, so there is
        # nothing to rewrite here: the change is either the decision someone
        # meant to make or one to revert by hand, and only a human knows which.
        "declaration_changed": (
            "a declared rule changed since the baseline: confirm the model's SQL "
            "and the metrics on it agree with the new declaration, or revert the "
            "YAML; once it is intended, re-run `maintain snapshot --project-only` "
            "to accept it"
        ),
        "declaration_added": (
            "the model records new intent: confirm it describes what the SQL "
            "does, then re-run `maintain snapshot --project-only` to accept it"
        ),
        "declaration_removed": (
            "the record of these decisions is gone: restore the declaration, or "
            "if dropping it is intended, re-run `maintain snapshot "
            "--project-only` to accept it"
        ),
        "semantic_vendor_changed": (
            "the semantic layer moved to another vendor since the baseline; "
            "once the move is the state you vouch for, re-run `maintain "
            "snapshot` to baseline it"
        ),
        "semantic_format_changed": (
            "the semantic layer was read under another release or model format "
            "than the baseline, so its definitions could not be compared; "
            "re-run `maintain snapshot` to baseline the upgraded format"
        ),
        "compiled_only_changed": (
            "a definition only the vendor's compiler can read changed since the "
            "baseline, and dex cannot say how: review the change by hand, then "
            "re-run `maintain snapshot --project-only` to accept it"
        ),
    }
    if finding.code == "semantic_format_changed" and finding.data.get("path"):
        actions["semantic_format_changed"] = (
            f"{finding.data['path']} moved from format version "
            f"{finding.data.get('format_version_before')} to "
            f"{finding.data.get('format_version_after')}. If dex does not read "
            "the new version, restore the old one or upgrade dex before "
            "re-running `maintain snapshot`, since a baseline taken now accepts "
            "a definition nothing checks"
        )
    if finding.code == "declared_grain_not_unique" and (
        finding.data.get("claim") == "primary"
    ):
        source = finding.data.get("declared_by") or "semantic"
        command = _semantic_update_command(source)
        # A vendor dex reads but does not author yet has no route to name, so
        # the key is changed in its file (#1291).
        where = (
            f"with `{command}`"
            if command is not None and source != "semantic"
            else "in its file"
        )
        actions["declared_grain_not_unique"] = (
            f"the {source} semantic layer declares these columns its primary key "
            "and the data says otherwise: dedup the table, or change the primary "
            f"key {where}. dex proposes no edit, because which side is wrong is "
            "a decision"
        )
    if finding.code == "join_cardinality_exceeded":
        from .drift import ARITY_INFERRED_BY

        source = str(finding.data.get("declared_by") or "")
        inferred = ARITY_INFERRED_BY.get(source)
        if inferred is not None:
            # No cardinality is written to change: the arity follows from the
            # key the referenced table declares (#1293).
            command = _semantic_update_command(source)
            where = f" with `{command}`" if command is not None else " in its file"
            # The side that failed: a one-to-one relationship can fail on
            # its left table too, not only on the one it references.
            side = finding.data.get("side_model") or "the table"
            actions["join_cardinality_exceeded"] = (
                f"{inferred} reads this relationship as "
                f"{finding.data.get('claim')} from the keys its tables declare, "
                f"and ({finding.column}) on {side} is not unique, so measures "
                f"aggregated across it are inflated: dedup {side}, or change its "
                f"key or the relationship{where}. dex proposes no edit, because "
                "which of the two is right is a decision"
            )
    if finding.code == "key_lost_uniqueness" and finding.data.get("declared_by"):
        # The key lapsed, and a semantic layer still claims it (#1293): the
        # claim is what a query trusts, so the advice names where to change it.
        source = str(finding.data["declared_by"])
        command = _semantic_update_command(source)
        what = "its primary key" if finding.data.get("claim") == "primary" else "unique"
        where = f" with `{command}`" if command is not None else " in its file"
        actions["key_lost_uniqueness"] = (
            f"the {source} semantic layer declares these columns {what}, and they "
            "no longer are: dedup the table, or change the key"
            f"{where}. dex proposes no edit, because which side is wrong is a "
            "decision"
        )
    if finding.code == "declared_grain_not_unique" and (
        finding.data.get("claim") == "unique"
    ):
        # A semantic layer's uniqueness claim is not the grain (#1259): a Metric
        # View's `rely.at_most_one_match` asserts the join matches at most one
        # row, and Databricks trusts it.
        declared_by = finding.data.get("declared_by") or "semantic"
        command = (
            _semantic_update_command(declared_by) if declared_by != "semantic" else None
        )
        actions["declared_grain_not_unique"] = (
            f"the {declared_by} layer asserts "
            "these columns are unique and the data says otherwise: dedup the "
            "table, or drop the claim"
            + (
                " (`rely.at_most_one_match` on the join, with `semantic "
                "databricks update`), since Databricks trusts the flag and can "
                "count a row more than once while it is false"
                if declared_by == "databricks"
                else f" with `{command}`"
                if command is not None
                else ""
            )
            + ". dex proposes no edit, because which side is wrong is a decision"
        )
    return Proposal.advisory(
        code=for_finding(finding.code),
        axis=finding.axis,
        finding_code=finding.code,
        identifier=finding.identifier,
        column=finding.column,
        action=actions.get(
            finding.code, "review the finding; no automatic fix applies"
        ),
        finding=finding,
    )


def _rename_example(finding: DriftFinding) -> str:
    """The ``--rename`` value that confirms ``finding``. The new column is a
    placeholder where there are several, since the choice is the person's."""

    several = len(finding.data.get("candidates") or []) > 1
    new = "<new column>" if several else finding.data.get("renamed_to")
    return f"{finding.identifier}.{finding.data.get('renamed_from')}={new}"


#: A staging recipe's call (#2113), which names the log's columns a second time.
_LOG_RECIPE = re.compile(
    r"\bdex_log_(?:newest|latest_load|still_present|latest_slices)\s*\("
)
_LOG_COLUMNS = re.compile(r"\bcolumns\s*=\s*\[(.*?)\]", re.DOTALL)


def _log_recipe_columns(sql: str, written: list[DriftFinding]) -> list[DriftFinding]:
    """The drifted columns a staging recipe's SQL does not reflect yet. A line added
    to or taken from its final select alone would name a column the macro does not
    return, or leave it reading one that is gone."""

    if not _LOG_RECIPE.search(sql):
        return []
    listed = _LOG_COLUMNS.search(sql)
    if listed is None:  # rewritten by hand: nothing says what the macro returns
        return [f for f in written if f.code in ("column_added", "column_dropped")]
    named = {
        name.strip("\\\"`'").lower()
        for name in re.findall(r"'[^']*'|\"(?:[^\"\\]|\\.)*\"", listed.group(1))
    }
    return [
        finding
        for finding in written
        if finding.code in ("column_added", "column_dropped")
        and (str(finding.column).lower() in named) != (finding.code == "column_added")
    ]


def _schema_advisory(
    identifier: str, finding: DriftFinding, reason: str, code: AdvisoryCode
) -> Proposal:
    return Proposal.advisory(
        code=code,
        axis="schema",
        finding_code=finding.code,
        identifier=identifier,
        column=finding.column,
        action=(
            f"{reason}; adjust the referencing models by hand or with `transform plan`"
        ),
        finding=finding,
    )


def _retype_advisory(
    finding: DriftFinding,
    *,
    semantic_vendor: str | None = None,
) -> Proposal:
    """A type change, surfaced rather than written.

    Nothing dex authors carries a type, and there is no type it could carry: the
    snapshot records the connector's own spelling rather than a canonical one, so
    a written type would be one warehouse's word for the column rather than the
    column's. Naming both spellings is what lets a reader decide whether the
    change is a widening they can absorb or one that breaks a downstream cast.
    """

    if finding.code != "column_retyped":
        return _advisory(finding, semantic_vendor=semantic_vendor)
    before = finding.data.get("type_before", "?")
    after = finding.data.get("type_after", "?")
    return Proposal.advisory(
        code=AdvisoryCode.TYPE_NOT_CANONICAL,
        axis=finding.axis,
        finding_code=finding.code,
        identifier=finding.identifier,
        column=finding.column,
        action=(
            f"the column changed type ({before} -> {after}); dex proposes no edit, "
            "because nothing it writes declares a type and the type it holds is "
            "the connector's spelling rather than a canonical one. Update the "
            "declared type and the models reading this column by hand"
        ),
        finding=finding,
    )


def _stage_declaration(
    declarations: DeclarationEdits,
    placed: Placed,
    identifier: str,
    findings: list[DriftFinding],
    pii_overrides: PIIOverrideMatcher | None,
) -> tuple[list[DriftFinding], list[DriftFinding], list[tuple[DriftFinding, str]]]:
    """Stage each finding onto the declaration: staged, already covered, refused.

    Three outcomes rather than two, because a column the declaration already
    states is neither an edit nor a refusal. Reading it as a refusal would tell
    the reader dex could not do something the project already did.
    """

    staged: list[DriftFinding] = []
    covered: list[DriftFinding] = []
    refused: list[tuple[DriftFinding, str]] = []
    for finding in findings:
        if finding.code == "column_added":
            outcome = declarations.add_column(
                placed, _added_column(identifier, finding, pii_overrides)
            )
        elif finding.code == "column_dropped":
            outcome = declarations.drop_column(placed, finding.column or "")
        else:
            nullable = bool(finding.data.get("nullable_after", True))
            outcome = declarations.want_tests(
                placed,
                finding.column or "",
                add=() if nullable else ("not_null",),
                remove=("not_null",) if nullable else (),
            )
        if outcome is None:
            staged.append(finding)
        elif isinstance(outcome, Covered):
            covered.append(finding)
        else:
            refused.append((finding, outcome))
    return staged, covered, refused


def _declare(
    declarations: DeclarationEdits,
    placed: Placed,
    identifier: str,
    table: str,
    written: list[DriftFinding],
    proposals: list[Proposal],
    pii_overrides: PIIOverrideMatcher | None,
    history: PlanHistory,
) -> None:
    """Stage the schema drift onto the declaration the format placed.

    Every finding that could not be staged becomes its own advisory carrying the
    reason, so a reader never has to infer from a shorter list that dex declined
    something. The rest fold into one proposal, which says in words that the model
    itself was not authored: this format declined that kind, and a declined half
    a consumer cannot see is indistinguishable from one dex dropped.
    """

    staged, covered, refused = _stage_declaration(
        declarations, placed, identifier, written, pii_overrides
    )
    proposals.extend(
        _schema_advisory(
            identifier, finding, reason, AdvisoryCode.DECLARATION_NOT_PLACED
        )
        for finding, reason in refused
    )
    if covered:
        proposals.append(
            _covered_advisory(
                identifier,
                placed.model,
                [history.attribute(placed.path, placed.model, f) for f in covered],
                [f.finding_id for f in covered],
            )
        )
    if not staged:
        return
    changes = _changes(staged)
    proposals.append(
        Proposal(
            axis="schema",
            kind="mechanical",
            finding_code="schema_drift",
            identifier=identifier,
            action=(
                f"update '{placed.model}' in {placed.path} to match the drifted "
                f"source ({changes}); this project format places no staging model "
                f"for {table}, so dex authored nothing for the model itself: make "
                "the matching change wherever that model is defined"
            ),
            paths=[placed.path],
            finding_ids=[f.finding_id for f in staged],
        )
    )


def _splice_model(
    declarations: DeclarationEdits,
    view: DbtProjectView,
    model_path: str,
    identifier: str,
    table: str,
    written: list[DriftFinding],
    proposals: list[Proposal],
    warnings: list[str],
    pii_overrides: PIIOverrideMatcher | None,
    history: PlanHistory,
) -> None:
    """Edit the drifted columns into a staging model and its declaration, and
    nothing else.

    The model is never regenerated. A file someone has edited since it was
    scaffolded (a cast a warehouse needs, a key derived by hand, a filter) holds
    work the scaffold cannot know about, and a regenerated file deletes it under a
    `mechanical` label that invites applying it unread. So each drifted column is
    one splice: its projection added to, or removed from, the list the model
    names its columns in, and its entry in whichever YAML file already declares
    the model. That file is found rather than assumed, because a model documented
    in a shared `schema.yml` would otherwise get a second, parallel declaration
    that dbt refuses at parse. No test is ever invented: `unique` from one
    profile's distinct count is a guess about the grain, not a fact.

    A finding the model's own logic still reads (``checksum as row_checksum``, a
    ``where`` on it) becomes an advisory naming the use, and neither of its halves
    is staged, since dropping only the declaration would leave the two disagreeing.
    A finding the project already reflects stages nothing and is reported as
    covered, beside the edit for the findings it does not reflect yet.
    """

    model = PurePosixPath(model_path).stem
    settled: list[DriftFinding] = []
    in_sql: list[DriftFinding] = []
    already_reflected: list[DriftFinding] = []
    for finding in written:
        if finding.code == "nullability_changed":
            settled.append(finding)
            continue
        column = finding.column or ""
        content = declarations.content_for(model_path) or ""
        try:
            result = splice(content, model_path, finding)
        except RewriteError as exc:
            proposals.append(
                Proposal.advisory(
                    code=(
                        AdvisoryCode.COLUMN_READ_BY_LOGIC
                        if isinstance(exc, DecisionNeededError)
                        else AdvisoryCode.REWRITE_REFUSED
                    ),
                    axis="schema",
                    finding_code=finding.code,
                    identifier=identifier,
                    column=finding.column,
                    action=str(exc),
                    finding=finding,
                )
            )
            continue
        if result.changed:
            declarations.stage_sql(model_path, result.content)
            in_sql.append(finding)
            # Stage YAML only when the model's output actually changes (#983).
            settled.append(finding)
        else:
            # SQL splice was a no-op. For a drop, only treat it as covered when
            # the model still *outputs* that column (alias absorption, #983).
            # A star over a dropped source column, or SQL already edited by
            # hand, leaves the column absent from the declared output and still
            # needs the YAML half cleaned up (CodeRabbit on #1117). Added
            # columns keep the prior covered path: a no-op add is either a star
            # that already carries the column or a rename the model already
            # reads under another alias.
            if finding.code == "column_dropped":
                outs = output_columns(content, model_path, through_ctes=True)
                if outs is not None and column.lower() in outs:
                    already_reflected.append(finding)
                else:
                    settled.append(finding)
            else:
                already_reflected.append(finding)

    placed = declarations.resolve(table)
    in_yaml: list[DriftFinding] = []
    in_declaration: list[DriftFinding] = []
    unstaged: list[tuple[DriftFinding, str]] = []
    if isinstance(placed, Placed):
        in_yaml, in_declaration, unstaged = _stage_declaration(
            declarations, placed, identifier, settled, pii_overrides
        )
    else:
        # With no declaration anywhere, a column the SQL already lost has no other
        # half to clean up.
        undeclared = not declarations.declared_in(model)
        for finding in settled:
            if (
                undeclared
                and finding.code == "column_dropped"
                and finding not in in_sql
            ):
                in_declaration.append(finding)
            else:
                unstaged.append((finding, placed.reason))

    changed = [f for f in settled if f in in_sql or f in in_yaml]
    for finding, reason in unstaged:
        if finding in in_sql:
            # The model's half landed; say plainly which half did not, so a
            # reader does not take the plan for the whole of the change.
            warnings.append(
                f"{reason}, so the {finding.code.replace('_', ' ')} "
                f"({finding.column}) was edited into {model_path} and into no "
                f"declaration; update the YAML that documents '{model}' by hand"
            )
        else:
            proposals.append(
                _schema_advisory(
                    identifier, finding, reason, AdvisoryCode.DECLARATION_NOT_PLACED
                )
            )
    covered = already_reflected + [f for f in in_declaration if f not in changed]
    # Warn only for drops that change staging output, now or already. An absorbed
    # alias (#983) keeps the contract name, so downstream readers still work.
    warnings.extend(
        _downstream_readers(view, model, [f for f in settled if f not in covered])
    )
    warnings.extend(
        _downstream_readers(
            view, model, [f for f in settled if f in covered], applied=True
        )
    )

    if covered:
        proposals.append(
            _covered_advisory(
                identifier,
                model,
                [
                    history.attribute(
                        placed.path
                        if finding.code == "nullability_changed"
                        and isinstance(placed, Placed)
                        else model_path,
                        model,
                        finding,
                    )
                    for finding in covered
                ],
                [f.finding_id for f in covered],
            )
        )
    if not changed:
        return
    paths = ([model_path] if in_sql else []) + (
        [placed.path] if isinstance(placed, Placed) and in_yaml else []
    )
    proposals.append(
        Proposal(
            axis="schema",
            kind="mechanical",
            finding_code="schema_drift",
            identifier=identifier,
            action=(
                f"update {model} for the drifted source ({_changes(changed)}): "
                "only the drifted columns' lines change, and every other line of "
                "the model and its declaration is left as it is"
            ),
            paths=paths,
            finding_ids=[f.finding_id for f in changed],
            edited={
                path: [f.finding_id for f in landed]
                for path, landed in (
                    (model_path, in_sql),
                    (placed.path if isinstance(placed, Placed) else "", in_yaml),
                )
                if landed
            },
        )
    )


def _changes(findings: list[DriftFinding]) -> str:
    return ", ".join(f"{f.code.replace('_', ' ')} ({f.column})" for f in findings)


def _covered_advisory(
    identifier: str,
    model: str,
    findings: list[CoveredFinding],
    finding_ids: list[str],
) -> Proposal:
    """The drift is real and the project already reflects it."""

    proposal = Proposal.advisory(
        code=AdvisoryCode.ALREADY_REFLECTED,
        axis="schema",
        finding_code="schema_drift",
        identifier=identifier,
        action="",
        covered=Covering(model=model, findings=findings),
        finding_ids=finding_ids,
    )
    _state_covering(proposal)
    return proposal


def _state_covering(proposal: Proposal) -> None:
    """Say in ``action`` what ``covered`` holds, so the two cannot disagree."""

    covered = proposal.covered
    if covered is None:
        return
    by_plan: dict[tuple[str, str], list[CoveredFinding]] = {}
    unattributed: list[CoveredFinding] = []
    for entry in covered.findings:
        if entry.plan_id is None:
            unattributed.append(entry)
        else:
            by_plan.setdefault((entry.plan_id, entry.path), []).append(entry)
    # Which plan did what is only a question where there is more than one answer.
    several = len(by_plan) + bool(unattributed) > 1
    causes = [
        f"applied plan {plan_id} made the change in {path}"
        + (f" ({_named(entries)})" if several else "")
        for (plan_id, path), entries in by_plan.items()
    ]
    if unattributed:
        causes.append(
            "no applied plan on record is shown to have made the change"
            + (f" for {_named(unattributed)}" if several else "")
        )
    proposal.action = (
        f"the project already reflects this drift in '{covered.model}' "
        f"({_named(covered.findings)}), so dex proposes no edit; "
        f"{'; '.join(causes)}. Re-run `maintain snapshot` to baseline it"
    )


def _named(entries: list[CoveredFinding]) -> str:
    return ", ".join(
        f"{e.finding_code.replace('_', ' ')} ({e.column})" for e in entries
    )


def _covered_elsewhere(
    declarations: DeclarationEdits,
    view: Any | None,
    identifier: str,
    table: str,
    findings: list[DriftFinding],
    proposals: list[Proposal],
    warnings: list[str],
    history: PlanHistory,
    known: Sequence[str],
) -> list[DriftFinding]:
    """Report what a model reconcile does not edit already reflects, and return the
    findings it does not.

    Two models qualify: the one the project builds the drifted relation from, and
    the only model reading the drifted source, whatever it is called
    (``stg_github__observations``). Neither is ever edited here.
    """

    if not isinstance(view, DbtProjectView):
        return findings
    path = declarations.built_path(table)
    built = path is not None and builds(view, node_name(path), identifier)
    if not built:
        path = sole_reader(view, identifier, known)
    if path is None:
        return findings
    model = node_name(path)
    entries: list[CoveredFinding] = []
    entry_ids: list[str] = []
    left: list[DriftFinding] = []
    lost: list[DriftFinding] = []
    for finding in findings:
        where = model_reflects(view, path, finding, built=built)
        if where is None:
            left.append(finding)
        else:
            entries.append(history.attribute(where, model, finding, built=built))
            entry_ids.append(finding.finding_id)
            # An alias that keeps the column's name keeps its readers working.
            if finding.code == "column_dropped" and reflects(
                view.files[path].content, path, model, finding, built=True
            ):
                lost.append(finding)
    warnings.extend(_downstream_readers(view, model, lost, applied=True))
    if entries:
        proposals.append(_covered_advisory(identifier, model, entries, entry_ids))
    return left


def _cover_renames(
    renames: list[tuple[DriftFinding, Proposal]], proposals: list[Proposal]
) -> None:
    """Fold a possible rename into the proposal covering both of its columns.

    Its advice is to update the staging model, which contradicts a proposal saying
    that model already reflects the drop and the add. With either column still
    uncovered the decision is open and the advice stands.
    """

    for finding, advice in renames:
        candidates = finding.data.get("candidates") or [finding.data.get("renamed_to")]
        for proposal in proposals:
            covered = proposal.covered
            if covered is None or proposal.identifier != finding.identifier:
                continue
            held = {(e.finding_code, e.column): e for e in covered.findings}
            dropped = held.get(("column_dropped", finding.data.get("renamed_from")))
            added = next(
                (
                    held[("column_added", name)]
                    for name in candidates
                    if ("column_added", name) in held
                ),
                None,
            )
            if added is None or dropped is None:
                continue
            # One plan made the rename only where it made both halves.
            entry = added.model_copy(update={"finding_code": finding.code})
            if dropped.plan_id != added.plan_id:
                entry.plan_id = entry.applied_at = None
            covered.findings.append(entry)
            proposal.finding_ids.append(finding.finding_id)
            _state_covering(proposal)
            proposals[:] = [p for p in proposals if p is not advice]
            break


def _downstream_readers(
    view: DbtProjectView,
    model: str,
    findings: list[DriftFinding],
    *,
    applied: bool = False,
) -> list[str]:
    """A warning per dropped column that a model built on ``model`` still reads.

    The staging edit is what the drift requires, and it is still proposed: the
    column is gone upstream, so the staging model fails without it. What breaks
    next is every model reading it below, and none of those edits is dex's to
    make, because what a mart should do without a column is a decision about the
    mart. ``applied`` is a column the staging model has already lost.
    """

    dropped = [f.column for f in findings if f.code == "column_dropped" and f.column]
    if not dropped:
        return []
    index = ReferenceIndex(view, scan_packages=False)
    warnings: list[str] = []
    for column in dropped:
        hits, limits = index.references_to(f"{model}.{column}", "column")
        readers = sorted(
            {
                f"{hit.path}:{hit.line}"
                for hit in hits
                if hit.note == "lineage_resolved"
                and (hit.owner or node_name(hit.path)) != model
            }
        )
        if not readers:
            continue
        shown = ", ".join(readers[:_MAX_READERS])
        more = len(readers) - _MAX_READERS
        warnings.append(
            f"'{column}' is gone from the source of {model}, and models built on "
            f"{model} still read it ({shown}{f', and {more} more' if more > 0 else ''})"
            + (
                f"; {model} no longer carries it, so update them by hand"
                if applied
                else "; they break once the staging edit is applied, so update them "
                "by hand"
            )
            + (" (the reference search was incomplete)" if limits else "")
        )
    return warnings


#: How many downstream readers a warning names before counting the rest.
_MAX_READERS = 10


def _added_column(
    identifier: str,
    finding: DriftFinding,
    pii_overrides: PIIOverrideMatcher | None,
) -> ColumnProfile:
    """The profile behind one added column, flagged the way the scaffold flags it.

    Name-based only, at base confidence: no aggregates exist for a column that
    appeared since the last profile, so there is no shape evidence to refine it
    with and the flag blocks until the next one. A column a human already cleared
    is cleared here too, with the audit kept.
    """

    data_type = str(finding.data.get("data_type", ""))
    column = finding.column or ""
    # A type recorded as a digest (#2047) no longer says whether text sits beside
    # the values it spelled out, so it is judged as text: the flag stands until a
    # profile outside the mode, or a person, settles it.
    flag = detect_pii(column, "VARCHAR" if "(sha256:" in data_type else data_type)
    overridden = f"{identifier}.{column}".lower() in (pii_overrides or set())
    return ColumnProfile(
        name=column,
        data_type=data_type,
        pii=None if overridden else flag,
        pii_overridden=flag.category if overridden and flag else None,
    )


def _drop_empty_proposals(
    proposals: list[Proposal], written: set[str], refused: set[str]
) -> None:
    """Demote a mechanical proposal whose paths produced no edit.

    The fold drops an edit that reproduced the file it already had, and a splice
    that did not verify is dropped too. Either leaves a proposal claiming a plan
    behind it that is not there, which tells a reader an edit landed when none
    did: the same failure the unique test's clause exists to prevent, one axis
    over.
    """

    for index, proposal in enumerate(proposals):
        if proposal.kind != "mechanical":
            continue
        stopped = sorted(set(proposal.paths) & refused)
        if set(proposal.paths) & written:
            if stopped:
                proposal.action += (
                    f". dex could not write that into {', '.join(stopped)} "
                    "predictably, so this plan does not answer the finding in full: "
                    "make that change by hand or with `transform plan`"
                )
            continue
        if stopped:
            proposal.action += (
                f". dex could not write that into {', '.join(stopped)} predictably, so "
                "no edit is proposed: make it by hand or with `transform plan`"
            )
            proposal.demote(AdvisoryCode.REWRITE_REFUSED)
            continue
        proposals[index] = proposal.model_copy(
            update={
                "kind": "advisory",
                "reason_code": AdvisoryCode.ALREADY_REFLECTED.value,
                "needs": AdvisoryCode.ALREADY_REFLECTED.needs.value,
                "action": (
                    f"{proposal.action}. dex proposed no edit in the end: what it "
                    "would have written is what the project already holds, so the "
                    "drift is real and does not show up in anything dex authors. "
                    "If the project already reflects it, re-run `maintain "
                    "snapshot` to baseline it"
                ),
                "paths": [],
                "edited": {},
            }
        )


#: Appended to a key_lost_uniqueness action only where a test edit is actually
#: in the plan. Kept here rather than in `_advisory`'s table because the two run
#: in that order and only this side knows the answer.
_TEST_EDIT_CLAUSE = "; the unique test keeps the break visible in builds"

#: Appended where the declaration already tests the key, so the reader learns why
#: there is no test edit. Which test should be failing is named only where the finding
#: is on the model's own relation and the test is a plain `unique`; even then the
#: finding counts NULL keys and dbt's `unique` does not, so the clause says so. A
#: source's drift, or a configured test (a `where` filter), only says the test exists.
_FAILING_TEST_CLAUSE = (
    "; the existing unique test on {column} in {path} fails on these duplicates "
    "unless they are NULL keys, which dbt's unique test ignores"
)
_EXISTING_TEST_CLAUSE = "; {path} already declares a unique test on {column}"


def _grain_test_edits(
    proposals: list[Proposal],
    declarations: DeclarationEdits,
    definitions: ProjectDefinitions | None = None,
) -> list[str]:
    """Back key_lost_uniqueness proposals with a `unique` test where one belongs.

    The duplicates themselves stay a human decision; the test only makes the break
    visible in builds. It goes through the same accumulator the schema axis uses,
    so a table that drifted both ways arrives as one edit for its declaration
    rather than two edits pinned to the same content, the second of which would
    silently replace the first.

    Every path out of this that produces no edit says so in the returned warnings,
    and the action string gains its "the unique test keeps the break visible"
    clause only where an edit was produced. The proposal itself survives either
    way, so a silent skip would leave a reader looking at a `key_lost_uniqueness`
    proposal with no test edit and no way to tell whether dex declined or failed,
    and an unconditional promise would tell them an edit landed when none did.
    """

    warnings: list[str] = []
    for proposal in proposals:
        if proposal.finding_code != "key_lost_uniqueness" or proposal.column is None:
            continue
        table = (proposal.identifier or "").rsplit(".", 1)[-1]
        placed = declarations.resolve(table)
        if isinstance(placed, Declined):
            warnings.append(
                f"{placed.reason}, so the lost unique key on {proposal.identifier} "
                "has no test edit; add a `unique` test wherever that model is "
                "defined"
            )
            continue
        content = declarations.content_for(placed.path)
        current = (
            column_tests(content, placed.model, proposal.column)
            if content is not None
            else None
        )
        if current is None:
            warnings.append(
                f"{placed.path} declares no column '{proposal.column}' under a "
                f"model named '{placed.model}', so the lost unique key on "
                f"{proposal.identifier} has no test edit; add a `unique` test "
                "there by hand"
            )
            continue
        if "unique" in current.values:
            failing = placed.built and "unique" in current.spans
            proposal.action += (
                _FAILING_TEST_CLAUSE if failing else _EXISTING_TEST_CLAUSE
            ).format(column=proposal.column, path=placed.path)
            continue
        composite, unresolved = _declared_grain(
            definitions, placed.model, proposal.column
        )
        if unresolved:
            # Not a decline: nothing established that a composite covers this
            # column, so the edit stands. What is missing is the confidence, and
            # a reader deciding whether to apply the diff should know the check
            # could not run rather than read silence as a clean answer.
            warnings.append(
                f"the project's declarations for '{placed.model}' could not be "
                f"read ({unresolved}), so the `unique` test proposed on "
                f"{proposal.identifier}.{proposal.column} was not checked against "
                "a declared composite grain; confirm the model's grain before "
                "applying"
            )
        elif composite is not None:
            # The edit would assert a grain the project does not claim. dbt runs
            # a column-level `unique` and a `unique_combination_of_columns`
            # independently, so it would fail every build from here on and could
            # only go green by changing the declared grain; a format resolving the
            # two as dbt's semantics imply discards it instead. Proposing it and
            # letting the format sort it out is how a plan comes back
            # `conflicts=0` having changed nothing.
            warnings.append(
                f"'{placed.model}' declares a composite grain "
                f"({', '.join(composite)}), so no column-level `unique` is "
                f"proposed on {proposal.column}: the project never claimed that "
                "column is unique on its own. Either the composite is still the "
                "grain, in which case re-run `explore map` and `maintain "
                f"snapshot` to re-baseline, or something downstream relied on "
                f"{proposal.column} alone and that assumption is now false"
            )
            continue
        refusal = declarations.want_tests(placed, proposal.column, add=("unique",))
        # Another finding on this key may have staged the same test: the edit is
        # behind both.
        if isinstance(refusal, str):
            warnings.append(
                f"{refusal}, so the lost unique key on {proposal.identifier} has "
                "no test edit; act on the drift that removed the column instead"
            )
            continue
        proposal.paths.append(placed.path)
        proposal.edited[placed.path] = list(proposal.finding_ids)
        proposal.action += _TEST_EDIT_CLAUSE
    return warnings


def _declared_grain(
    definitions: ProjectDefinitions | None, model: str, column: str
) -> tuple[list[str] | None, str | None]:
    """The declared composite grain of ``model`` covering ``column``, or why the
    question could not be answered.

    Matching is by model name against the name the placed file gave, the same
    answer the caller already took the file's own word for, so the two halves of
    the check cannot disagree about which model this is. Returning the columns
    rather than a boolean is deliberate: the warning has to name the combination,
    because that is the fact that tells an operator whether to re-baseline or to
    go looking for what relied on the column alone.
    """

    # `None` is a caller that did not ask for the check, and is silent for the
    # same reason `placement=None` is: an optional argument left out must not
    # change what an existing caller sees. An *absent* project is different. The
    # caller only reaches here holding a loaded view, so a format that answers
    # "nothing readable" on the declarations channel while handing over that view
    # is contradicting itself, and the operator is about to apply an edit decided
    # on the half that came back empty.
    if definitions is None:
        return None, None
    if not definitions.present:
        return None, "the project format reported no readable project"
    target = column.lower()
    for composite in definitions.declared_composite_keys:
        if composite.model != model:
            continue
        if target in {c.lower() for c in composite.columns}:
            return list(composite.columns), None
    return None, None
