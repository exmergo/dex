"""Drift detection: compare current reality against the snapshot baseline.

Detectors are pure comparisons over the snapshot and a freshly captured current
state, so they are testable without a warehouse; the command layer owns the
adapter and the handshake. Findings carry names, types, and aggregate numbers
only, never a data value: the structured facts live in ``data`` and the
analyst-readable sentence in ``detail``.

The per-axis cost model is deliberate and connector-honest. Schema and volume
read metadata, free on every connector. Grain re-runs the exact-distinct and
join-overlap aggregates, billed on metered connectors. The semantic axis splits:
definition changes, dangling references, and impact analysis are computed from
the snapshot and the project (free), while categorical-cardinality drift is a
distinct-count scan (billed where scans bill).

Detection results persist in ``.dex/drift.json`` per axis, so the stateless
``reconcile`` reads what detection found rather than re-scanning (and
re-spending) on its own.
"""

from __future__ import annotations

import difflib
from collections.abc import Callable, Iterable
from typing import Any, NamedTuple

from pydantic import BaseModel, Field

from ..adapters.base import Adapter, ColumnMeta, TableProbe, distinct_combination_sql
from ..cache import Dataset, Relationship, RelationshipKind, match_identifier
from ..dbt_project import ProjectDefinitions
from ..errors import RequestError
from ..explore import relationships as rel_mod
from ..values_free import withheld_type
from . import finding_identity
from .drift_codes import DriftCode
from .shape_drift import PayloadShape
from .snapshot import (
    DeclarationFingerprint,
    SemanticLayer,
    SemanticModelDef,
    Snapshot,
    TransformLayer,
)

#: Deliberately without the supported-set gate `SUPPORTED_SNAPSHOT_SCHEMA_VERSIONS`
#: gives the baseline, and this is where that decision is recorded rather than
#: left for the next reader to re-derive.
#:
#: The two documents are not the same kind of thing. The baseline is *vouched
#: for*: someone ran `maintain snapshot` against a state they accepted, nothing
#: else can reproduce it, and drift measured against a version the engine
#: misreads is a wrong answer that looks like a right one. The drift report is
#: *derived*: it is the output of the command that reads it, `maintain check`
#: regenerates it from the baseline on demand, `_record_axes` already discards
#: one measured against a different baseline wholesale, and `reconcile` already
#: has an absent-report path that names the command producing one. A version it
#: does not recognize therefore has a cheap correct answer (rebuild) that the
#: baseline does not have.
#:
#: Corruption is handled separately from versioning, and the remedy the paragraph
#: above predicted is the one that shipped. A drift report that fails to parse
#: used to raise out of `load_drift` uncaught and be classified as a request
#: error, telling an operator they typed something wrong; `_stored_drift` now
#: catches that and treats it as absent, so both callers take the rebuild path
#: they already had for a missing report. Deliberately NOT the baseline's
#: refusal: the argument above is exactly why the same input deserves opposite
#: answers on the two documents.
DRIFT_SCHEMA_VERSION = 1

FREE_AXES = ("schema", "volume")
BILLED_AXES = ("grain", "semantic")
AXES = FREE_AXES + BILLED_AXES

# Relative row-count changes below this are load chatter, not drift; a shrink
# beyond _VOLUME_HIGH_DROP (or a table emptying) is the classic half-failed load.
_VOLUME_REPORT_FRACTION = 0.10
_VOLUME_HIGH_DROP = 0.50

_SEVERITY_ORDER = {"high": 0, "medium": 1, "low": 2}

# A dimension-cardinality baseline is often an approximate (HyperLogLog) count:
# explore escalates only near-unique columns to an exact COUNT(DISTINCT), so a
# low-cardinality categorical dimension keeps its sketch estimate in the
# snapshot. A delta within the sketch's error band is noise, not drift, and must
# not fire a finding against an exact current count. Retroactively re-measuring
# the historical baseline is impossible, so deltas inside this band are gated.
_APPROX_CARDINALITY_TOLERANCE = 0.02

# A declared join the baseline holds no measurement of has no before to have
# risen from, so it is held to a bound instead (#1095): at or above this orphan
# fraction it is reported, and at or above the high mark it reads `high`. The
# floor is `maintain verify`'s `join_orphans` floor and the fraction at which
# `join_orphans_increased` turns high, so a legitimately sparse join is not
# reported; the high mark is explore's `_ORPHAN_FINDING_THRESHOLD`, where a
# declared join's probe is already reported as the project and the warehouse
# disagreeing.
_DECLARED_JOIN_ORPHANS_THRESHOLD = 0.2
_DECLARED_JOIN_ORPHANS_HIGH = 0.5


class DriftFinding(BaseModel):
    """One detected drift.

    ``exact`` is the honesty flag: False when the verdict rests on an
    approximate baseline (an unescalated distinct count, an estimated row
    count), so a wobble is never presented as a proof.

    ``finding_id`` says which finding this is, the same on every run while the
    divergence lasts (#2046). It is computed here unless the producer set it,
    and a copy keeps it.
    """

    @classmethod
    def builtin(cls, *, code: str, **fields: Any) -> DriftFinding:
        """Check producers while keeping stored and third-party codes readable."""
        return cls(code=DriftCode(code).value, **fields)

    axis: str
    code: str
    finding_id: str = ""
    identifier: str | None = None
    column: str | None = None
    severity: str = "medium"
    detail: str
    exact: bool = True
    data: dict = Field(default_factory=dict)
    impacted_models: list[str] = Field(default_factory=list)
    impacted_metrics: list[str] = Field(default_factory=list)

    def model_post_init(self, _context: Any) -> None:
        if not self.finding_id:
            self.finding_id = finding_identity.finding_id(
                axis=self.axis,
                code=self.code,
                identifier=self.identifier,
                column=self.column,
                data=self.data,
            )


class AxisResult(BaseModel):
    run_at: str
    scope: list[str] | None = None
    findings: list[DriftFinding] = Field(default_factory=list)


class DriftReport(BaseModel):
    """What `.dex/drift.json` holds: the last detection result per axis.

    Axes merge across runs (a focused ``maintain grain`` refreshes only its
    axis), but never across baselines: findings measured against an older
    snapshot are dropped wholesale when the baseline changes.
    """

    schema_version: int = DRIFT_SCHEMA_VERSION
    connector: str | None = None
    snapshot_created_at: str | None = None
    axes: dict[str, AxisResult] = Field(default_factory=dict)
    #: The last reading of each JSON column the shape axis compared (#2111), which is
    #: what accepting one of its findings pins, with no second scan.
    shapes: list[PayloadShape] = Field(default_factory=list)


def resolve_scope(names: list[str], identifiers: Iterable[str]) -> set[str]:
    """Expand user-supplied object names into snapshot/warehouse identifiers.

    Ambiguity is fine here (scoping is a filter, not a probe), but a name that
    matches nothing is an error rather than a silently empty report.
    """

    known = list(identifiers)
    resolved: set[str] = set()
    for raw in names:
        for name in (part.strip() for part in raw.split(",")):
            if not name:
                continue
            matches = match_identifier(name, known)
            if not matches:
                raise RequestError(
                    f"no object named '{name}' in the snapshot or the warehouse"
                )
            resolved.update(matches)
    return resolved


def _rename_similarity(old: str, new: str) -> float:
    """Score name similarity for candidate renames, prioritizing shared word tokens."""
    score = difflib.SequenceMatcher(None, old, new).ratio()
    old_parts = set(old.split("_"))
    new_parts = set(new.split("_"))
    if old_parts & new_parts:
        score += 1.0
    elif old in new or new in old:
        score += 0.5
    return score


def _same_type(old: str, new: str) -> bool:
    """Whether two column types are one, where either may have been pinned with
    the values it spells out replaced by a digest (#2047): a baseline taken in
    values-free mode is then comparable from outside it."""

    return old == new or withheld_type(old) == withheld_type(new)


def schema_drift(
    current: list[Dataset],
    snap: Snapshot,
    scope: set[str] | None = None,
    current_transform: TransformLayer | None = None,
) -> list[DriftFinding]:
    """Structural drift: metadata only, free on every connector.

    ``current_transform`` (the live project's fingerprint, not the baseline's)
    enables ``orphan_relation`` and filters ``dangling_source``: a table present
    at the baseline and now that the project no longer builds or sources is an
    orphan, and a baseline source the live project no longer declares is skipped
    rather than reported dangling against the warehouse. Without it (no project
    available), those checks are skipped or fall back to the baseline.

    ``transform_drift`` is the same transform layer compared a second way (a
    model added, removed, or content-changed since the baseline) and is its
    own function; every caller here runs both and reports them as one axis.
    """

    baseline = {d.identifier: d for d in snap.warehouse.datasets}
    now = {d.identifier: d for d in current}
    findings: list[DriftFinding] = []
    built = _built_tables(current_transform)

    def scoped(identifier: str) -> bool:
        return scope is None or identifier in scope

    findings.extend(
        DriftFinding.builtin(
            axis="schema",
            code=DriftCode.TABLE_ADDED,
            identifier=identifier,
            severity="low",
            detail=f"{identifier} is new since the snapshot",
        )
        for identifier in sorted(now.keys() - baseline.keys())
        if scoped(identifier) and not _built_by_project(identifier, built)
    )
    findings.extend(
        DriftFinding.builtin(
            axis="schema",
            code=DriftCode.TABLE_DROPPED,
            identifier=identifier,
            severity="high",
            detail=f"{identifier} is in the snapshot but gone from the warehouse",
        )
        for identifier in sorted(baseline.keys() - now.keys())
        if scoped(identifier)
    )

    baseline_backed = _backed_tables(snap.transform_layer)
    current_backed = _backed_tables(current_transform)

    for identifier in sorted(baseline.keys() & now.keys()):
        if not scoped(identifier):
            continue
        if snap.transform_layer is not None and current_transform is not None:
            table = identifier.rsplit(".", 1)[-1].lower()
            if table in baseline_backed and table not in current_backed:
                findings.append(
                    DriftFinding.builtin(
                        axis="schema",
                        code=DriftCode.ORPHAN_RELATION,
                        identifier=identifier,
                        severity="medium",
                        detail=(
                            f"{identifier} was built by the dbt project at the "
                            "last snapshot but no model or source currently "
                            "backs it; the warehouse still holds it as residue "
                            "of a rename or removal"
                        ),
                        data={"drop_statement": f"DROP TABLE {identifier};"},
                    )
                )
        if not baseline[identifier].columns:
            # The baseline never captured this object's columns (past `explore
            # map`'s rank cutoff, so it entered the cache as metadata only), and
            # unknown is not empty: diffing against an empty set would report
            # every live column as newly added. Measured on one warehouse, that
            # was 1,548 false `column_added` from 158 unprofiled objects, which
            # made a fresh baseline noisier than the week-stale one it replaced.
            # Table-level findings above still stand, because identity does not
            # need a profile; the command layer names the gap so the silence
            # here is reported rather than merely quiet.
            continue
        old_cols = {c.name: c for c in baseline[identifier].columns}
        new_cols = {c.name: c for c in now[identifier].columns}
        added = sorted(new_cols.keys() - old_cols.keys())
        dropped = sorted(old_cols.keys() - new_cols.keys())
        findings.extend(
            DriftFinding.builtin(
                axis="schema",
                code=DriftCode.COLUMN_ADDED,
                identifier=identifier,
                column=name,
                severity="low",
                detail=f"{name} was added to {identifier} ({new_cols[name].data_type})",
                data={"data_type": new_cols[name].data_type},
            )
            for name in added
        )
        findings.extend(
            DriftFinding.builtin(
                axis="schema",
                code=DriftCode.COLUMN_DROPPED,
                identifier=identifier,
                column=name,
                severity="high",
                detail=(
                    f"{name} was dropped from {identifier} "
                    f"(was {old_cols[name].data_type})"
                ),
                data={"data_type": old_cols[name].data_type},
            )
            for name in dropped
        )
        # A drop and an add of the same type is what a rename looks like from
        # metadata; surfaced as a hint so reconcile and the human can decide.
        # When multiple candidates match, emit one finding ranked by similarity.
        for gone in dropped:
            same_type = [
                came
                for came in added
                if _same_type(old_cols[gone].data_type, new_cols[came].data_type)
            ]
            if not same_type:
                continue
            ranked = sorted(
                same_type,
                key=lambda c: (_rename_similarity(gone, c), c),
                reverse=True,
            )
            best = ranked[0]
            if len(ranked) > 1:
                candidates_str = ", ".join(ranked)
                detail = (
                    f"{gone} -> {candidates_str} on {identifier} may be a "
                    f"rename (same type {old_cols[gone].data_type})"
                )
                data = {
                    "renamed_from": gone,
                    "renamed_to": best,
                    "candidates": ranked,
                }
            else:
                detail = (
                    f"{gone} -> {best} on {identifier} may be a "
                    f"rename (same type {old_cols[gone].data_type})"
                )
                data = {"renamed_from": gone, "renamed_to": best}
            findings.append(
                DriftFinding.builtin(
                    axis="schema",
                    code=DriftCode.POSSIBLE_RENAME,
                    identifier=identifier,
                    column=best,
                    severity="low",
                    detail=detail,
                    data=data,
                )
            )
        for name in sorted(old_cols.keys() & new_cols.keys()):
            old, new = old_cols[name], new_cols[name]
            if not _same_type(old.data_type, new.data_type):
                findings.append(
                    DriftFinding.builtin(
                        axis="schema",
                        code=DriftCode.COLUMN_RETYPED,
                        identifier=identifier,
                        column=name,
                        severity="high",
                        detail=(
                            f"{name} on {identifier} changed type: "
                            f"{old.data_type} -> {new.data_type}"
                        ),
                        data={
                            "type_before": old.data_type,
                            "type_after": new.data_type,
                        },
                    )
                )
            elif old.nullable != new.nullable:
                findings.append(
                    DriftFinding.builtin(
                        axis="schema",
                        code=DriftCode.NULLABILITY_CHANGED,
                        identifier=identifier,
                        column=name,
                        severity="medium",
                        detail=(
                            f"{name} on {identifier} is now "
                            f"{'nullable' if new.nullable else 'NOT NULL'} "
                            f"(was {'nullable' if old.nullable else 'NOT NULL'})"
                        ),
                        data={
                            "nullable_before": old.nullable,
                            "nullable_after": new.nullable,
                        },
                    )
                )

    if snap.transform_layer is not None:
        current_identifiers = list(now.keys())
        scoped_tables = (
            {identifier.rsplit(".", 1)[-1].lower() for identifier in scope}
            if scope is not None
            else None
        )
        current_sources = (
            {
                (s.source_name.lower(), s.table.lower())
                for s in current_transform.sources
            }
            if current_transform is not None
            else None
        )
        for source in snap.transform_layer.sources:
            if scoped_tables is not None and source.table.lower() not in scoped_tables:
                continue
            if (
                current_sources is not None
                and (source.source_name.lower(), source.table.lower())
                not in current_sources
            ):
                continue
            if not match_identifier(source.table, current_identifiers):
                findings.append(
                    DriftFinding.builtin(
                        axis="schema",
                        code=DriftCode.DANGLING_SOURCE,
                        identifier=f"{source.source_name}.{source.table}",
                        severity="high",
                        detail=(
                            f"declared source {source.source_name}.{source.table} "
                            "has no matching warehouse object"
                        ),
                        # The key is omitted rather than null when the format has
                        # no file to name: a null provenance forces every reader
                        # to branch, and both branches fall back to the
                        # identifier above. An absent key lets `.get(default)`
                        # do that on its own.
                        data=({"declared_in": source.path} if source.path else {}),
                    )
                )
    return findings


def transform_drift(
    current_transform: TransformLayer | None,
    snap: Snapshot,
) -> list[DriftFinding]:
    """A model added, removed, or content-changed since the baseline.

    Symmetric with ``semantic_free_drift``'s ``definition_added``/``_removed``/
    ``_changed``, over ``TransformLayer.models``/``.files`` instead of
    semantic model/metric definitions. Folded into the ``schema`` axis rather
    than a new one of its own: ``schema_drift`` already loads the project's
    transform layer for ``orphan_relation``, and this is the same fingerprint
    compared a second way.

    ``model_changed`` diffs content hashes through ``model_paths``, so it also
    catches a rewired ``ref()``/``source()`` call: rewiring one changes the
    file's text, and so its hash, with no second comparison over
    ``model_refs``/``model_sources`` needed. A model missing from either
    side's ``model_paths`` (a baseline pinned before that field existed) is
    skipped for the content comparison rather than reported changed: an
    unknown is not a diff.
    """

    findings: list[DriftFinding] = []
    baseline = snap.transform_layer
    if baseline is None or current_transform is None:
        return findings

    base_models = set(baseline.models)
    cur_models = set(current_transform.models)

    findings.extend(
        DriftFinding.builtin(
            axis="schema",
            code=DriftCode.MODEL_ADDED,
            identifier=name,
            severity="low",
            detail=f"model '{name}' is new since the baseline",
        )
        for name in sorted(cur_models - base_models)
    )
    findings.extend(
        DriftFinding.builtin(
            axis="schema",
            code=DriftCode.MODEL_REMOVED,
            identifier=name,
            severity="low",
            detail=f"model '{name}' was removed since the baseline",
        )
        for name in sorted(base_models - cur_models)
    )
    for name in sorted(base_models & cur_models):
        base_path = baseline.model_paths.get(name)
        cur_path = current_transform.model_paths.get(name)
        if base_path is None or cur_path is None:
            continue
        base_hash = baseline.files.get(base_path)
        cur_hash = current_transform.files.get(cur_path)
        if base_hash is not None and cur_hash is not None and base_hash != cur_hash:
            findings.append(
                DriftFinding.builtin(
                    axis="schema",
                    code=DriftCode.MODEL_CHANGED,
                    identifier=name,
                    severity="low",
                    detail=f"model '{name}' changed since the baseline",
                    data={"path": cur_path},
                )
            )
    return findings


#: How much a change to one declared field can move what a model's numbers
#: mean (#497). Which rows count, what one row is, and how a measure adds up
#: change every number read off the model; a column's role, its references or
#: its NULL rule change how it may be used; a description changes only the
#: words. A field dex does not define is ranked in the middle, because dex
#: cannot tell how much it matters.
_DECLARATION_WEIGHT = {
    "population": "high",
    "history": "high",
    "grain": "high",
    "additivity": "high",
    "unit": "high",
    "aggregation": "high",
    # A wider range can silence a previously failing check (#2211).
    "range": "high",
    # A raised metric limit can silence a failing check the same way (#2216).
    "limit": "high",
    # Which text counts as a date: DD/MM and MM/DD read one value two ways (#2052).
    "date_format": "high",
    # How old the newest row may be: a looser lag silences an alert (#1460).
    "freshness": "high",
    # Whether a gap is a failure, and at which grain and key (#1461).
    "continuity": "high",
    # Whether a value ahead of the clock is a failure, and by how much (#2053).
    "not_future": "high",
    # Which window one run builds, and from which day (#1738).
    "partitions": "high",
    # Which rows of a log are the current ones, and which are gone (#2112).
    "raw_log": "high",
    "description": "low",
}


def _declaration_weight(field: str) -> str:
    return _DECLARATION_WEIGHT.get(field.split(".")[0], "medium")


def declaration_drift_status(
    current_transform: TransformLayer | None, snap: Snapshot
) -> tuple[bool, str | None]:
    """Whether :func:`declaration_drift` can compare the two sides, and why not.

    A side that never recorded its declarations is *unchecked*, never clean: an
    absent fingerprint read as an empty one would report every declaration in
    the project as newly added, or a project with none as unchanged.
    """

    baseline = snap.transform_layer
    if baseline is None and current_transform is None:
        return False, "there is no transformation project to read declarations from"
    if baseline is None:
        return False, (
            "the baseline has no transformation-layer fingerprint; re-run "
            "`maintain snapshot` to baseline the project's declarations"
        )
    if current_transform is None:
        return False, "the current transformation project could not be read"
    if baseline.declarations is None:
        return False, (
            "the baseline was pinned before declarations were fingerprinted; "
            "re-run `maintain snapshot` (or `maintain snapshot --project-only`, "
            "which leaves the warehouse baseline as it is) to baseline them"
        )
    if current_transform.declarations is None:
        return False, "this project format does not read model declarations"
    return True, None


def source_declarations_comparable(
    current_transform: TransformLayer | None, snap: Snapshot
) -> bool:
    """Whether both sides recorded the sources' raw log declarations (#2112). A
    baseline pinned before they were read is unchecked, never newly declared."""

    return (
        snap.transform_layer is not None
        and current_transform is not None
        and snap.transform_layer.source_declarations is not None
        and current_transform.source_declarations is not None
    )


def native_declaration_drift_status(
    current_semantic: SemanticLayer | None, snap: Snapshot
) -> tuple[bool, str | None] | None:
    """Whether a native semantic layer's declarations can be compared (#995).

    ``None`` when neither side holds them: no native layer, or the dbt layer,
    whose declarations live on the transformation layer and are judged by
    :func:`declaration_drift_status`. Otherwise unchecked, never clean, for the
    same reasons a transformation project's are, and also across a change of
    vendor, whose definitions are named in another vocabulary.
    """

    baseline = snap.semantic_layer
    base = baseline.declarations if baseline is not None else None
    cur = current_semantic.declarations if current_semantic is not None else None
    if base is None and cur is None:
        return None
    before = baseline.vendor if baseline is not None else None
    after = current_semantic.vendor if current_semantic is not None else None
    if before and after and before != after:
        return False, (
            f"the baseline's semantic layer was read as {before} and the current "
            f"one as {after}, so their declarations are not compared"
        )
    if cur is None:
        return False, "the current semantic layer's declarations could not be read"
    if base is None:
        return False, (
            "the baseline was pinned before the semantic layer's declarations "
            "were fingerprinted; re-run `maintain snapshot` (or `maintain "
            "snapshot --project-only`, which leaves the warehouse baseline as it "
            "is) to baseline them"
        )
    return True, None


def rekeyed_versioned_declarations(
    current_transform: TransformLayer | None, snap: Snapshot
) -> list[str]:
    """Models whose declaration the baseline keyed by a bare name, and today keys
    per version (#895), so the two sides cannot be compared for them.

    Only a baseline that never recorded versions (``versions is None``) keys a
    versioned model that way; re-baselining with ``maintain snapshot
    --project-only`` makes them comparable again.
    """

    baseline = snap.transform_layer
    if (
        baseline is None
        or current_transform is None
        or baseline.versions is not None
        or baseline.declarations is None
        or current_transform.declarations is None
    ):
        return []
    labels = set(current_transform.versions or [])
    return sorted(
        model
        for model in baseline.declarations
        if model not in current_transform.declarations
        and any(label.startswith(f"{model}.v") for label in labels)
    )


def declaration_drift(
    current_transform: TransformLayer | None,
    snap: Snapshot,
    semantic: SemanticLayer | None = None,
) -> list[DriftFinding]:
    """A declaration added, removed, or changed since the baseline (#497).

    A declaration records what a model means, so changing one changes what its
    numbers mean even when the SQL file is untouched, which ``model_changed``
    cannot see. Compared per model and per column, and per field within each:

    - ``declaration_added`` / ``declaration_removed``: a model or a column that
      declares something now and declared nothing then, or the reverse. A model
      whose whole declaration is gone is one finding, naming its columns, rather
      than one per column.
    - ``declaration_changed``: one field of a declaration that exists on both
      sides, set, cleared or changed (``data.change``), so a reader is told it
      was the population and not the description.

    Severity follows :data:`_DECLARATION_WEIGHT` for a change. A cleared field
    ranks one step lower, capped at ``medium``: the record of the decision is
    gone, but the rule did not turn into a different one. A newly declared field
    is ``low``: it records intent the model already had.

    The transformation project's declarations are compared where
    :func:`declaration_drift_status` says they can be, and a native semantic
    layer's (Ossie, SLayer, Cube, #995) where
    :func:`native_declaration_drift_status` does, each keyed by its own names. A
    native finding names the definition and carries ``data.layer: semantic`` and
    the vendor, so it is never mistaken for the dbt model of the same name.

    ``semantic`` is the current semantic layer: the native side of the
    comparison, and what traces each dbt finding to the metrics built on the
    model, the way ``annotate_impacts`` does for warehouse findings.
    """

    findings: list[DriftFinding] = []
    comparable, _ = declaration_drift_status(current_transform, snap)
    if (
        comparable
        and snap.transform_layer is not None
        and current_transform is not None
    ):
        base = dict(snap.transform_layer.declarations or {})
        cur = dict(current_transform.declarations or {})
        present = set(current_transform.models) | set(current_transform.versions or [])
        # A baseline pinned before versions were read keyed a versioned model by
        # its bare name; comparing that with today's per-version keys would
        # report the whole declaration as removed and every version as newly
        # declared. Those models are left out here and named by
        # `rekeyed_versioned_declarations`.
        for model in rekeyed_versioned_declarations(current_transform, snap):
            base.pop(model, None)
            for label in [k for k in cur if k.startswith(f"{model}.v")]:
                cur.pop(label)
        findings.extend(
            _compare_declarations(
                base,
                cur,
                present,
                lambda model, column: _metrics_on_model(semantic, model, column),
            )
        )
    if source_declarations_comparable(current_transform, snap):
        assert snap.transform_layer is not None  # noqa: S101
        assert current_transform is not None  # noqa: S101
        changed = _compare_declarations(
            dict(snap.transform_layer.source_declarations or {}),
            dict(current_transform.source_declarations or {}),
            {f"{s.source_name}.{s.table}" for s in current_transform.sources},
            lambda source, column: [],
            {"layer": "source"},
            noun="source",
        )
        for found in changed:
            found.impacted_models = sorted(
                model
                for model, read in current_transform.model_sources.items()
                if found.identifier in read
            )
        findings.extend(changed)
    native = native_declaration_drift_status(semantic, snap)
    if (
        native is not None
        and native[0]
        and snap.semantic_layer is not None
        and semantic is not None
    ):
        findings.extend(
            _compare_declarations(
                dict(snap.semantic_layer.declarations or {}),
                dict(semantic.declarations or {}),
                {sm.name for sm in semantic.semantic_models}
                | set(semantic.declarations or {}),
                lambda model, column: [],
                {"layer": "semantic", "vendor": semantic.vendor},
                noun="definition",
            )
        )
    return findings


def _compare_declarations(
    base: dict[str, DeclarationFingerprint],
    cur: dict[str, DeclarationFingerprint],
    present: set[str],
    impacted: Callable[[str, str | None], list[str]],
    extra: dict[str, Any] | None = None,
    *,
    noun: str = "model",
) -> list[DriftFinding]:
    """The findings of :func:`declaration_drift` for one layer's declarations.

    ``present`` is every model the layer still holds, so a removed declaration
    says whether its model went with it; ``impacted`` names the metrics a
    finding on a model (or one of its columns) can move; ``extra`` is added to
    every finding's ``data``; ``noun`` is what the details call a model.
    """

    findings: list[DriftFinding] = []
    tags = {key: value for key, value in (extra or {}).items() if value is not None}

    def finding(
        code: str,
        model: str,
        column: str | None,
        severity: str,
        detail: str,
        data: dict,
    ) -> None:
        """Record one finding on ``model`` (or one of its columns), tagged."""

        findings.append(
            DriftFinding.builtin(
                axis="semantic",
                code=code,
                identifier=model,
                column=column,
                severity=severity,
                detail=detail,
                data={"model": model}
                | ({"column": column} if column is not None else {})
                | data
                | tags,
                impacted_metrics=impacted(model, column),
            )
        )

    def subject(model: str, column: str | None) -> str:
        """How a detail names the model, or one column of it."""

        if column is None:
            return f"{noun} '{model}'"
        return f"column '{column}' of {noun} '{model}'"

    def removed_severity(fields: Iterable[str]) -> str:
        weights = {_declaration_weight(f) for f in fields}
        return "medium" if weights & {"high", "medium"} else "low"

    for model in sorted(cur.keys() - base.keys()):
        declared = cur[model]
        finding(
            DriftCode.DECLARATION_ADDED.value,
            model,
            None,
            "low",
            f"{subject(model, None)} has a declaration for the first time since "
            "the baseline",
            {
                "fields": sorted(declared.fields),
                "columns": sorted(declared.columns),
                "path": declared.path,
            },
        )
    for model in sorted(base.keys() - cur.keys()):
        declared = base[model]
        column_fields = {f for fields in declared.columns.values() for f in fields}
        still_built = model in present
        finding(
            DriftCode.DECLARATION_REMOVED.value,
            model,
            None,
            removed_severity(set(declared.fields) | column_fields),
            f"{subject(model, None)} no longer declares what it means"
            + ("" if still_built else f", and the {noun} itself was removed"),
            {
                "fields": sorted(declared.fields),
                "columns": sorted(declared.columns),
                "model_present": still_built,
                "path": declared.path,
            },
        )

    for model in sorted(base.keys() & cur.keys()):
        before, after = base[model], cur[model]
        targets: list[tuple[str | None, dict[str, str] | None, dict[str, str] | None]]
        targets = [(None, before.fields or None, after.fields or None)]
        targets += [
            (column, before.columns.get(column), after.columns.get(column))
            for column in sorted(before.columns.keys() | after.columns.keys())
        ]
        for column, was, now in targets:
            if was is None and now is None:
                continue
            if was is None and now is not None:
                finding(
                    DriftCode.DECLARATION_ADDED.value,
                    model,
                    column,
                    "low",
                    f"{subject(model, column)} now declares "
                    f"{_field_list(now)}, where the baseline declared nothing",
                    {"fields": sorted(now), "path": after.path},
                )
                continue
            if now is None and was is not None:
                finding(
                    DriftCode.DECLARATION_REMOVED.value,
                    model,
                    column,
                    removed_severity(was),
                    f"{subject(model, column)} no longer declares {_field_list(was)}",
                    {"fields": sorted(was), "model_present": True, "path": before.path},
                )
                continue
            if was is None or now is None:
                continue
            for field in sorted(was.keys() | now.keys()):
                if was.get(field) == now.get(field):
                    continue
                if field not in was:
                    change, severity = "added", "low"
                    verb = "now declares"
                elif field not in now:
                    change, severity = "removed", removed_severity([field])
                    verb = "no longer declares"
                else:
                    change, severity = "changed", _declaration_weight(field)
                    verb = "changed its declared"
                finding(
                    DriftCode.DECLARATION_CHANGED.value,
                    model,
                    column,
                    severity,
                    f"{subject(model, column)} {verb} {_spoken(field)} "
                    "since the baseline",
                    {"field": field, "change": change, "path": after.path},
                )
    return findings


def _field_list(fields: Iterable[str]) -> str:
    return ", ".join(_spoken(field) for field in sorted(fields))


def _spoken(field: str) -> str:
    return field.replace("_", " ").replace(".", " ")


def _metrics_on_model(
    semantic: SemanticLayer | None, model: str, column: str | None
) -> list[str]:
    """The metrics a declaration change on ``model`` (or one column of it) can
    move: every metric over a semantic model built on it, or, for a column only
    some measures read, the metrics over those measures."""

    if semantic is None:
        return []
    measures: set[str] = set()
    for sm in semantic.semantic_models:
        if sm.model_ref != model:
            continue
        if column is None or column in sm.structural_columns():
            measures.update(sm.measures)
        else:
            measures.update(name for name, col in sm.measures.items() if col == column)
    return _metrics_from_measures(semantic, measures)


def uncomparable_volume(
    current: list[Dataset], snap: Snapshot, scope: set[str] | None = None
) -> list[str]:
    """Objects this axis had to skip because no live row count exists for them.

    The axis runs on free metadata, and for a view or an external table the
    warehouse maintains no count to read, so there is nothing to compare the
    baseline against. :func:`volume_drift` skipping those is correct; skipping
    them in silence is not, because an absent finding reads as "checked, and
    nothing moved". A baseline with a real count on one side and nothing on the
    other is the case worth naming: the object was profiled once, so a reader has
    every reason to expect the axis covers it.
    """

    baseline = {d.identifier: d for d in snap.warehouse.datasets}
    now = {d.identifier: d for d in current}
    skipped = sorted(
        identifier
        for identifier in baseline.keys() & now.keys()
        if (scope is None or identifier in scope)
        and baseline[identifier].row_count is not None
        and now[identifier].row_count is None
    )
    if not skipped:
        return []
    return [
        "no live row count for "
        + ", ".join(skipped)
        + ", so volume was not compared for "
        + ("it" if len(skipped) == 1 else "them")
        + " (the warehouse maintains no count for this kind of object; "
        "`explore profile` counts it, at a scan's cost)"
    ]


def _dataset_of(identifier: str) -> str:
    """The namespace an identifier sits in: everything before its last segment
    (BigQuery ``project.dataset``, DuckDB, Snowflake and Postgres
    ``database.schema``). An identifier with no dot is its own namespace."""

    head, sep, _ = identifier.rpartition(".")
    return head if sep else identifier


def scope_mismatch_warnings(
    current: list[Dataset], snap: Snapshot, scope: set[str] | None = None
) -> list[str]:
    """Datasets the live read and the baseline do not both cover (#543).

    :func:`schema_drift` reports every object in a dataset the baseline never
    covered as ``table_added``, and every object in a dataset the live read no
    longer lists as ``table_dropped``. Both are right as comparisons and wrong
    as diagnoses when the difference is one of scope: a baseline pinned from a
    map that covered one environment's datasets, then a read that lists
    another's, is a block of findings that says nothing about the warehouse
    moving, sitting in the same report as the drift that does. The findings
    stay, because the comparison did see those objects. This names the datasets
    behind them and how many findings they account for, so a reader can tell a
    scope artifact from drift and re-pin if the datasets belong in the baseline.

    ``scope`` narrows the count the way :func:`schema_drift` narrows the
    findings, so the number quoted is the number reported; a mismatch whose
    objects all fall outside the scope reports nothing, like the findings.
    """

    baseline_ids = {d.identifier for d in snap.warehouse.datasets}
    now_ids = {d.identifier for d in current}
    baseline_datasets = {_dataset_of(i) for i in baseline_ids}
    now_datasets = {_dataset_of(i) for i in now_ids}

    def counted(identifiers: set[str], datasets: list[str]) -> int:
        return sum(
            1
            for identifier in identifiers
            if _dataset_of(identifier) in datasets
            and (scope is None or identifier in scope)
        )

    warnings: list[str] = []
    outside = sorted(now_datasets - baseline_datasets)
    added = counted(now_ids - baseline_ids, outside)
    if outside and added:
        warnings.append(
            f"{len(outside)} dataset(s) are in the warehouse but outside the "
            f"baseline's scope ({', '.join(outside)}); the {added} object(s) in "
            f"{'it' if len(outside) == 1 else 'them'} are reported as table_added. "
            "Re-pin with `maintain snapshot` after `explore map --full` if they "
            "belong in the baseline"
        )
    gone = sorted(baseline_datasets - now_datasets)
    dropped = counted(baseline_ids - now_ids, gone)
    if gone and dropped:
        warnings.append(
            f"{len(gone)} dataset(s) are in the baseline but not in the warehouse "
            f"read ({', '.join(gone)}); the {dropped} object(s) in "
            f"{'it' if len(gone) == 1 else 'them'} are reported as table_dropped. "
            "If the dataset was removed, re-pin with `maintain snapshot`; if the "
            "connector's dataset list was narrowed, widen it or re-pin"
        )
    return warnings


def volume_drift(
    current: list[Dataset], snap: Snapshot, scope: set[str] | None = None
) -> list[DriftFinding]:
    """Freshness drift from free metadata: row counts (and byte sizes) that
    moved beyond load chatter. Structure unchanged, keys intact, but the data
    stopped flowing correctly: the axis the other three cannot see.

    An object with no count on either side is not drift and not a finding;
    :func:`uncomparable_volume` is what says so out loud.
    """

    baseline = {d.identifier: d for d in snap.warehouse.datasets}
    now = {d.identifier: d for d in current}
    findings: list[DriftFinding] = []

    for identifier in sorted(baseline.keys() & now.keys()):
        if scope is not None and identifier not in scope:
            continue
        old_ds, new_ds = baseline[identifier], now[identifier]
        old, new = old_ds.row_count, new_ds.row_count
        if old is None or new is None or old == new:
            continue
        if old == 0:
            fraction = None
            severity = "low"
            detail = f"{identifier}: rows 0 -> {new} (was empty at the snapshot)"
        else:
            fraction = (new - old) / old
            if abs(fraction) < _VOLUME_REPORT_FRACTION:
                continue
            if new == 0:
                severity = "high"
                detail = f"{identifier}: emptied since snapshot ({old} rows -> 0)"
            elif fraction <= -_VOLUME_HIGH_DROP:
                severity = "high"
                detail = (
                    f"{identifier}: rows collapsed {old} to {new} ({fraction:+.0%})"
                )
            elif fraction < 0:
                severity = "medium"
                detail = f"{identifier}: rows {old} -> {new} ({fraction:+.1%})"
            else:
                severity = "low"
                detail = f"{identifier}: rows {old} -> {new} ({fraction:+.1%})"
        data: dict = {"row_count_before": old, "row_count_after": new}
        if fraction is not None:
            data["change_fraction"] = round(fraction, 4)
        if old_ds.byte_size is not None and new_ds.byte_size is not None:
            data["byte_size_before"] = old_ds.byte_size
            data["byte_size_after"] = new_ds.byte_size
        findings.append(
            DriftFinding.builtin(
                axis="volume",
                code=DriftCode.ROW_COUNT_CHANGED,
                identifier=identifier,
                severity=severity,
                detail=detail,
                # An unprofiled baseline row count is an inventory-time estimate.
                # A profiled count stays exact unless a snapshot replaced it
                # with a catalog estimate and recorded that.
                exact=(
                    old_ds.row_count_exact
                    if old_ds.row_count_exact is not None
                    else old_ds.profiled_at is not None
                ),
                data=data,
            )
        )
    return findings


class GrainPlan(NamedTuple):
    """What the grain axis would scan, surveyed from free metadata: uniqueness
    re-checks per keyed baseline dataset, and re-runs of the verified overlap
    probes. Built once so the cost estimate and the confirmed run price and
    execute exactly the same statements."""

    key_checks: list[tuple[Dataset, list[str], int | None]]
    fanout_pairs: list[tuple[Relationship, Relationship]]
    # Proven multi-column keys re-verified as combinations: their members are
    # not individually unique, so they never enter key_checks.
    composite_checks: list[tuple[Dataset, list[list[str]], int | None]]
    # Grains the *project* declares (model-level unique_combination_of_columns)
    # that measurement never proved. Kept apart from `composite_checks` because
    # a failure here is a different fact with a different finding code: nothing
    # lapsed, the declaration was never true. Priced identically.
    declared_composite_checks: list[tuple[Dataset, list[list[str]], int | None]]
    # What the plan could not survey, so an unchecked declaration never reads as
    # a clean bill.
    notes: list[str]
    # Every selected relation gets a null-fraction survey.  This does not need a
    # baseline measurement: a column that is wholly NULL in a non-empty result
    # is a defect in its present shape, not a before-and-after drift claim.
    # Last/defaulted to retain compatibility with focused detector test plans.
    # The count is ``None`` where the connector has no free row count (Trino,
    # Databricks before a sized scan): unknown, which is not the same as empty.
    null_checks: list[tuple[Dataset, list[ColumnMeta], int | None]] | None = None
    # Joins the semantic layer declares an arity for, each side that arity says
    # is a key re-measured as one. Defaulted for the same reason as above.
    join_cardinality_checks: list[JoinCardinalityCheck] | None = None
    # Every known join between live relations, verified or not, so a uniqueness
    # finding names the joins on its key rather than assuming there are some.
    # Free to collect and never scanned. Defaulted for the same reason as above.
    joins: list[Relationship] | None = None
    # `[column, key]` for each single-column key that is not the dataset's grain
    # and each column the baseline read as constant (#780): the combinations
    # that show a lost key still unique once its rows are split by a dimension
    # that only gained values. Planned with the rest so the estimate prices
    # them; read only for a key that lost uniqueness. Defaulted for the same
    # reason as above.
    widening_checks: list[tuple[Dataset, list[list[str]], int | None]] | None = None
    # Joins the project or the semantic layer declares *now* that the baseline
    # holds no measurement of (#1095): declared since the snapshot, re-declared
    # on other columns, or pinned from a map that never verified them. Kept
    # apart from `fanout_pairs` for the reason declared grains are kept apart
    # from measured ones: with no before, the finding is the declaration
    # against the data today, under its own code. Probed in the same batches
    # as the fanout pairs. Defaulted for the same reason as above.
    declared_join_checks: list[DeclaredJoinCheck] | None = None
    # Who declared each declared combination, keyed by identifier and the
    # combination's lower-cased columns: ``(source, claim)``, so a finding says
    # whether it is the project's grain or a semantic layer's uniqueness claim
    # (a Metric View's ``rely.at_most_one_match`` is the second, #1259).
    # Defaulted for the same reason as above.
    declared_origins: (
        dict[tuple[str, frozenset[str]], list[tuple[str, str, tuple[str, ...]]]] | None
    ) = None

    def scans(self) -> bool:
        """Whether the plan holds any statement that scans, and so is priced.

        The null survey is left out deliberately: it rides along with whatever
        else the plan scans and never on its own decides that a handshake is
        owed, which is how the axis has always priced it.
        """

        return bool(
            self.key_checks
            or self.fanout_pairs
            or self.composite_checks
            or self.declared_composite_checks
            or self.join_cardinality_checks
            or self.declared_join_checks
        )

    def probed_joins(self) -> list[Relationship]:
        """Every join the plan's overlap probes measure, in the order they run:
        the baseline's measured joins, then the declared ones it has no
        measurement of. The estimate and the run both read this, so they
        batch, price and execute the same statements."""

        return [live for _baseline, live in self.fanout_pairs] + [
            check.relationship
            for check in self.declared_join_checks or []
            if check.measured_by is None
        ]


class DeclaredJoinCheck(NamedTuple):
    """A join declared today, held to the absolute bound (#1095).

    ``baseline`` says what the baseline holds for it: ``absent``, no edge with
    these endpoints and column pairs (a join declared since the snapshot, or
    re-declared on other columns); ``unmeasured``, such an edge with no orphan
    fraction to compare with; or ``measured``, such an edge whose fraction was
    already at or above the bound when the baseline was pinned, so the
    relative comparison has accepted a declaration that never held as its
    before. ``before`` is that fraction where there is one.

    ``measured_by`` is the fanout pair's live copy where the plan already
    re-runs the baseline edge: the check reads that probe rather than issuing a
    second one for the same join.
    """

    relationship: Relationship
    baseline: str
    before: float | None = None
    measured_by: Relationship | None = None


class JoinCardinalityCheck(NamedTuple):
    """One side of a declared join whose declared arity makes it a key.

    ``many_to_one`` says the parent's join columns are unique, ``one_to_one``
    says both sides' are. When they are not, every row on the other side can
    match several here, and whatever is aggregated across the join is counted
    more than once: the fanout the declaration rules out.
    """

    relationship: str
    cardinality: str
    model: str
    to_model: str
    side_model: str
    identifier: str
    columns: list[str]
    #: None is unknown (no free row count on this connector), not zero: the
    #: scan that measures the join supplies the count, as for a key check.
    row_count: int | None
    #: The semantic vendor whose join this is, so the finding says whose
    #: claim the data contradicts (#1293).
    declared_by: str | None = None
    #: The relations at the join's two ends, where each resolves to one, so a
    #: stored finding names both and a later run that leaves one out (#1613)
    #: can drop it, as it drops the baseline's joins.
    from_dataset: str | None = None
    to_dataset: str | None = None
    #: The relations an end matches where it matches more than one, recorded
    #: instead of guessing one, so a stored finding is still dropped when any
    #: of them is left out, as the planner skips the join then.
    from_candidates: tuple[str, ...] = ()
    to_candidates: tuple[str, ...] = ()


def _raw_log_relations(
    definitions: ProjectDefinitions | None, live: list[str]
) -> frozenset[str]:
    """The relations a source declares append-only raw logs (#2112). One whose
    declaration cannot be read says nothing yet, and is checked as any table is."""

    from .raw_logs import resolve

    logs = definitions.raw_logs if definitions is not None else []
    found = (resolve(log.relation, live) for log in logs if log.raw_log is not None)
    return frozenset(identifier for identifier in found if identifier is not None)


def grain_plan(
    adapter: Adapter,
    snap: Snapshot,
    scope: set[str] | None = None,
    definitions: ProjectDefinitions | None = None,
    semantic: SemanticLayer | None = None,
    excluded: frozenset[str] = frozenset(),
) -> GrainPlan:
    """Survey the grain scans from free metadata, measured and declared.

    ``definitions`` is the project speaking for itself. Measurement and
    declaration disagree more often than they look like they should: explore
    lets a measurement-proven single column win the grain verdict over a
    declared composite, and ``candidate_keys`` stays measurement-only because an
    unmeasured declared key is a claim rather than a baseline. Both are the right
    calls for a cache, and together they mean the grain a project actually
    declares was never re-verified on exactly the tables where it matters most.
    Reading the declaration here, at plan time, closes that without putting a
    claim into the measurement store: the declared combinations are surveyed and
    priced with the measured ones, and the cache is untouched.

    ``semantic`` is the current semantic-layer fingerprint, read for what a
    layer that sits straight on warehouse relations declares about them: every
    key a semantic model declares, single-column ones included (nothing else
    re-verifies those for a layer that is not the transformation project), and
    every join whose declared arity makes one side a key. A layer that captured
    neither (dbt's, whose keys arrive through ``definitions``) adds nothing.

    ``excluded`` is the lowered identifiers a drift command left out (the
    Elementary package's relations, #1613). The measured passes never see them,
    since the caller takes them out of ``snap``; a declaration or a semantic
    join that resolves to one is planned for none of them either, so nothing is
    priced or scanned there. They still resolve against the full listing, so a
    declaration naming one is not reported as matching no warehouse object.
    """

    described: dict[str, tuple[set[str], int | None]] = {}
    current = {meta.identifier for meta in adapter.list_objects()}

    def describe(identifier: str) -> tuple[set[str], int | None]:
        if identifier not in described:
            meta, columns = adapter.table_metadata(identifier)
            described[identifier] = ({c.name for c in columns}, meta.row_count)
        return described[identifier]

    origins: dict[
        tuple[str, frozenset[str]], list[tuple[str, str, tuple[str, ...]]]
    ] = {}
    declared_by_identifier, notes = _declared_composites(
        definitions, sorted(current), scope, origins
    )
    _fold_semantic_keys(
        declared_by_identifier, notes, semantic, sorted(current), scope, origins
    )
    for identifier in [i for i in declared_by_identifier if i.lower() in excluded]:
        del declared_by_identifier[identifier]
    # A count of None is unknown (no free row count on this connector), not
    # zero: the check is planned, and the scan that runs it supplies the count.
    key_checks: list[tuple[Dataset, list[str], int | None]] = []
    composite_checks: list[tuple[Dataset, list[list[str]], int | None]] = []
    declared_checks: list[tuple[Dataset, list[list[str]], int | None]] = []
    widening_checks: list[tuple[Dataset, list[list[str]], int | None]] = []
    raw_logs = _raw_log_relations(definitions, sorted(current))
    for dataset in snap.warehouse.datasets:
        if scope is not None and dataset.identifier not in scope:
            continue
        if dataset.identifier not in current:
            continue  # disappearance is the schema axis's story
        if dataset.identifier in raw_logs:
            # Whatever identifies a record is unique one load deep and repeats after
            # the next, which is the log working (#2112). A key the project declares
            # on it is still surveyed below.
            continue
        # A composite grain contributes nothing to the single-column set: its
        # members are not individually unique, and checking them one at a time
        # would fabricate key_lost_uniqueness findings on every run.
        # The baseline's grain can be the project's claim rather than a
        # measurement (a declared primary key is reported as the grain whether
        # or not it held). One measurement already refuted never lost anything:
        # it is left to the declared survey below, as a declaration to fix.
        refuted = {c.name for c in dataset.columns if c.is_unique is False}
        keys = sorted(
            {key[0] for key in dataset.candidate_keys if len(key) == 1}
            | (
                set(dataset.grain) - refuted
                if dataset.grain and len(dataset.grain) == 1
                else set()
            )
        )
        composites: list[list[str]] = []
        for combo in [k for k in dataset.candidate_keys if len(k) > 1]:
            if list(combo) not in composites:
                composites.append(list(combo))
        if not keys and not composites:
            continue
        columns, row_count = describe(dataset.identifier)
        live_keys = [k for k in keys if k in columns]
        # A combination with a vanished member is the schema axis's story,
        # same as a vanished single key.
        live_composites = [c for c in composites if set(c) <= columns]
        if live_keys and row_count != 0:
            key_checks.append((dataset, live_keys, row_count))
            widening = _widening_combinations(dataset, live_keys, columns)
            if widening:
                widening_checks.append((dataset, widening, row_count))
        if live_composites and row_count != 0:
            composite_checks.append((dataset, live_composites, row_count))

    # Declared grains are surveyed against the *current* warehouse rather than
    # against the baseline, which is the one way they differ structurally from
    # everything above. A measured check needs a before to compare with, so it can
    # only speak about an object the baseline captured. A declaration needs
    # nothing of the kind: the project's claim is the standard, and the question
    # is whether the data meets it today. Driving these off the baseline too would
    # go quiet on a model built since the last snapshot, which is exactly when a
    # freshly declared grain is most likely to be wrong.
    measured_composites = {
        dataset.identifier: list(combos) for dataset, combos, _rows in composite_checks
    }
    # A declared single-column key measurement already proved is checked once
    # too, for the same reason: a semantic layer's primary key is usually the
    # very column explore found unique.
    for dataset, keys, _rows in key_checks:
        measured_composites.setdefault(dataset.identifier, []).extend(
            [key] for key in keys
        )
    baselined = {dataset.identifier: dataset for dataset in snap.warehouse.datasets}
    for identifier, declared in sorted(declared_by_identifier.items()):
        columns, row_count = describe(identifier)
        # A declared combination measurement also proved is checked once, as a
        # measured one: it has a baseline, so `key_lost_uniqueness` is the true
        # statement about it and the weaker declared code would be a downgrade.
        known = measured_composites.get(identifier, [])
        live_declared = [
            combo
            for combo in declared
            if set(combo) <= columns
            and not any(_same_combo(combo, seen) for seen in known)
        ]
        missing = [combo for combo in declared if not set(combo) <= columns]
        if missing:
            notes.append(
                f"the declared grain on {identifier} names columns it does not "
                "have ("
                + "; ".join(
                    ", ".join(sorted(set(combo) - columns)) for combo in missing
                )
                + "), so it was not verified"
            )
        if not live_declared:
            continue
        if row_count == 0:
            notes.append(
                f"{identifier} has no rows to compare against, so its declared "
                "grain was not verified"
            )
            continue
        # A `Dataset` carrying only the identifier where the baseline has none:
        # the declared pass reads nothing else off it, and inventing measurements
        # for an object nobody profiled would put a claim where a baseline goes.
        declared_checks.append(
            (
                baselined.get(identifier) or Dataset(identifier=identifier),
                live_declared,
                row_count,
            )
        )

    fanout_pairs: list[tuple[Relationship, Relationship]] = []
    for rel in snap.warehouse.relationships:
        if not rel.verified or rel.orphan_fraction is None:
            continue
        if scope is not None and not {rel.from_dataset, rel.to_dataset} & scope:
            continue
        if rel.from_dataset not in current or rel.to_dataset not in current:
            continue
        from_columns, _ = describe(rel.from_dataset)
        to_columns, _ = describe(rel.to_dataset)
        if rel.from_columns[0] in from_columns and rel.to_columns[0] in to_columns:
            fanout_pairs.append((rel, rel.model_copy(deep=True)))
    # The joins declared today, paired with the baseline's measurement where
    # there is one, for the reason declared grains are surveyed against the
    # current warehouse above: driven off the baseline alone, the check goes
    # quiet on a join declared since the snapshot, which is exactly when a
    # freshly declared join is most likely to be wrong (#1095). A paired join
    # is already in `fanout_pairs` and judged against its before as it always
    # was; only the unpaired ones are planned here.
    declared_join_checks = _declared_join_checks(
        definitions,
        semantic,
        snap,
        sorted(current),
        scope,
        describe,
        {_join_key(baseline): (baseline, live) for baseline, live in fanout_pairs},
        notes,
        excluded,
    )
    joins = [
        rel
        for rel in snap.warehouse.relationships
        if (scope is None or {rel.from_dataset, rel.to_dataset} & scope)
        and rel.from_dataset in current
        and rel.to_dataset in current
    ]
    unsurveyed = [
        dataset.identifier
        for dataset, _combos, _rows in declared_checks
        if getattr(adapter, "distinct_combination_counts", None) is None
    ]
    if unsurveyed:
        # Named rather than dropped: an adapter with no combination probe cannot
        # verify a declared grain, and a plan that quietly omitted the scan would
        # report the same empty result a holding grain does.
        notes = [
            *notes,
            "this connector cannot probe column combinations, so the declared "
            "grains on " + ", ".join(sorted(set(unsurveyed))) + " were not verified",
        ]
        declared_checks = []
    null_checks: list[tuple[Dataset, list[ColumnMeta], int | None]] = []
    if callable(getattr(adapter, "column_aggregates", None)):
        for dataset in snap.warehouse.datasets:
            if scope is not None and dataset.identifier not in scope:
                continue
            if dataset.identifier not in current:
                continue
            meta, col_metas = adapter.table_metadata(dataset.identifier)
            null_checks.append((dataset, col_metas, meta.row_count))

    cardinality_checks = _join_cardinality_checks(
        semantic, sorted(current), scope, describe, notes, excluded
    )
    if (
        cardinality_checks
        and getattr(adapter, "distinct_combination_counts", None) is None
    ):
        notes.append(
            "this connector cannot probe column combinations, so the declared "
            "cardinality of "
            + ", ".join(sorted({check.relationship for check in cardinality_checks}))
            + " was not verified"
        )
        cardinality_checks = []
    if getattr(adapter, "distinct_combination_counts", None) is None:
        # Nothing to note: without the widening a lost key reads exactly as it
        # did before it existed.
        widening_checks = []

    return GrainPlan(
        key_checks,
        fanout_pairs,
        composite_checks,
        declared_checks,
        notes,
        null_checks,
        cardinality_checks,
        joins,
        widening_checks,
        declared_join_checks,
        origins,
    )


def _widening_combinations(
    dataset: Dataset, keys: list[str], columns: set[str]
) -> list[list[str]]:
    """The combinations that would show a lost key still unique once its rows
    are split by a column the baseline read as constant (#780).

    Only a key that is not the dataset's recorded grain is widened: losing the
    grain is the finding that matters, and a dataset with no recorded grain
    gives no way to tell an incidental key from the real one. Only a column with
    one distinct value at the baseline may widen it. A looser bound lets measure
    columns in, and a measure can make a real duplicate unique by chance. A
    baseline of fewer than two rows reads every column as constant, so it
    widens nothing.
    """

    if not dataset.grain or dataset.row_count is None or dataset.row_count < 2:
        return []
    # A rebuilt table can retain old column profiles with a newer row count.
    if not any((column.distinct_count or 0) > 1 for column in dataset.columns):
        return []
    constant = [
        column.name
        for column in dataset.columns
        if column.distinct_count == 1 and column.name in columns
    ]
    return [
        [name, key]
        for key in keys
        if key not in dataset.grain
        for name in constant
        if name != key
    ]


def _joins_on(
    plan: GrainPlan, identifier: str, columns: list[str]
) -> list[dict[str, object]]:
    """The known joins that match on exactly ``columns`` of ``identifier``, from
    either side: the joins a lost key would fan out."""

    return [
        {
            "from_dataset": rel.from_dataset,
            "from_columns": rel.from_columns,
            "to_dataset": rel.to_dataset,
            "to_columns": rel.to_columns,
        }
        for rel in plan.joins or []
        if (rel.from_dataset == identifier and _same_combo(rel.from_columns, columns))
        or (rel.to_dataset == identifier and _same_combo(rel.to_columns, columns))
    ]


def _fanout_clause(joins: list[dict[str, object]]) -> str:
    """Fan-out is stated only where a known join would do it (#779)."""

    return "joins on it will fan out" if joins else "no known join uses it"


def _fold_semantic_keys(
    by_identifier: dict[str, list[list[str]]],
    notes: list[str],
    semantic: SemanticLayer | None,
    known: list[str],
    scope: set[str] | None,
    origins: (
        dict[tuple[str, frozenset[str]], list[tuple[str, str, tuple[str, ...]]]] | None
    ) = None,
) -> None:
    """Add the keys a semantic layer declares to the declared-grain survey.

    Every arity, because the survey measures a combination and a one-column
    combination is a key. A declaration already in the survey (a composite the
    declarations channel carried too) is not added twice. Only for a layer that
    captured its keys: one that did not leaves ``keys`` empty because it has
    nowhere to declare them, not because it declares none.
    """

    if semantic is None or not semantic.relationships_and_keys_captured:
        return
    for sm in semantic.semantic_models:
        if not sm.keys:
            continue
        matches = _matched_identifier(sm, known)
        if len(matches) != 1:
            notes.append(
                f"the keys declared on semantic model '{sm.name}' "
                + (
                    "match several warehouse objects"
                    if matches
                    else "match no warehouse object"
                )
                + ", so they were not verified"
            )
            continue
        identifier = matches[0]
        if scope is not None and identifier not in scope:
            continue
        bucket = by_identifier.setdefault(identifier, [])
        claims_by_key = (
            sm.key_claims
            if sm.key_claims is not None and len(sm.key_claims) == len(sm.keys)
            else None
        )
        for position, combo in enumerate(sm.keys):
            if not any(_same_combo(combo, seen) for seen in bucket):
                bucket.append(list(combo))
            if origins is None:
                continue
            # Each key says what it claims where the fingerprint recorded it
            # (#1293). A baseline from before then falls back: a Metric View
            # fingerprints only `rely` keys, and every other native layer's
            # keys were read as its primary keys. Every model declaring the
            # combination is kept, so each claim can be found. A project grain
            # on the same columns is a separate claim, kept beside this one
            # rather than standing in for it.
            if claims_by_key is not None:
                claim = claims_by_key[position]
            else:
                claim = "unique" if semantic.vendor == "databricks" else "primary"
            source = semantic.vendor or "semantic"
            claims = origins.setdefault(
                (identifier, frozenset(c.lower() for c in combo)), []
            )
            index = next(
                (i for i, c in enumerate(claims) if c[:2] == (source, claim)), None
            )
            if index is None:
                claims.append((source, claim, (sm.name,)))
            elif sm.name not in claims[index][2]:
                claims[index] = (source, claim, (*claims[index][2], sm.name))


def _join_cardinality_checks(
    semantic: SemanticLayer | None,
    known: list[str],
    scope: set[str] | None,
    describe,
    notes: list[str],
    excluded: frozenset[str] = frozenset(),
) -> list[JoinCardinalityCheck]:
    """The key each declared join's arity implies, as checks to run.

    A join the layer could have given an arity and did not is named as
    unchecked, because the silence a holding join produces is the same silence
    an unchecked one would. ``many_to_many`` declares no bound, so it has
    nothing to exceed and is not mentioned.
    """

    if semantic is None or not semantic.relationship_cardinality_captured:
        return []
    models = {sm.name: sm for sm in semantic.semantic_models}
    checks: list[JoinCardinalityCheck] = []
    unchecked: list[str] = []
    for rel in semantic.relationships:
        if rel.cardinality is None:
            unchecked.append(rel.name)
            continue
        # A join either end of which the caller left out (#1613) is skipped
        # whole, as the baseline's joins are, before either side is described.
        ends = [
            _matched_identifier(models[name], known) if name in models else []
            for name in (rel.model, rel.to_model)
        ]
        if excluded and any(
            identifier.lower() in excluded for matches in ends for identifier in matches
        ):
            continue
        from_dataset, to_dataset = (
            matches[0] if len(matches) == 1 else None for matches in ends
        )
        from_candidates, to_candidates = (
            tuple(sorted(matches)) if len(matches) > 1 else () for matches in ends
        )
        sides: list[tuple[str, list[str]]] = []
        if rel.cardinality in ("many_to_one", "one_to_one"):
            sides.append((rel.to_model, [to for _frm, to in rel.column_pairs]))
        if rel.cardinality == "one_to_one":
            sides.append((rel.model, [frm for frm, _to in rel.column_pairs]))
        for side_model, columns in sides:
            sm = models.get(side_model)
            matches = _matched_identifier(sm, known) if sm is not None else []
            if len(matches) != 1:
                notes.append(
                    f"join '{rel.name}' is declared {rel.cardinality}, and "
                    f"'{side_model}' "
                    + (
                        "matches several warehouse objects"
                        if matches
                        else "matches no warehouse object"
                    )
                    + ", so its fanout was not verified"
                )
                continue
            identifier = matches[0]
            if scope is not None and identifier not in scope:
                continue
            if identifier.lower() in excluded:
                continue  # left out by the caller (#1613): not even described
            live_columns, row_count = describe(identifier)
            missing = [c for c in columns if c not in live_columns]
            if missing:
                # A vanished join column is the schema and semantic axes' story.
                notes.append(
                    f"join '{rel.name}' keys on {', '.join(missing)}, which "
                    f"{identifier} no longer has, so its fanout was not verified"
                )
                continue
            if row_count == 0:
                continue
            checks.append(
                JoinCardinalityCheck(
                    relationship=rel.name,
                    cardinality=rel.cardinality,
                    model=rel.model,
                    to_model=rel.to_model,
                    side_model=side_model,
                    identifier=identifier,
                    columns=columns,
                    row_count=row_count,
                    declared_by=semantic.vendor,
                    from_dataset=from_dataset,
                    to_dataset=to_dataset,
                    from_candidates=from_candidates,
                    to_candidates=to_candidates,
                )
            )
    if unchecked:
        notes.append(
            "no cardinality is declared on join(s) "
            + ", ".join(sorted(unchecked))
            + ", so their fanout was not checked; declare one (many_to_one, "
            "one_to_one, one_to_many or many_to_many) to have it verified"
        )
    return checks


def _join_key(rel: Relationship) -> tuple[str, str, frozenset[tuple[str, str]]]:
    """A join's identity for pairing a declaration with the baseline: both
    endpoints in direction, and the column pairs as a set, since the order the
    pairs are written in is the project's spelling rather than part of the
    join. Direction is kept because the orphan probe is directional: the same
    two columns read the other way round are a different measurement."""

    return (
        rel.from_dataset.lower(),
        rel.to_dataset.lower(),
        frozenset(
            (frm.lower(), to.lower())
            for frm, to in zip(rel.from_columns, rel.to_columns, strict=False)
        ),
    )


def _join_text(rel: Relationship) -> str:
    """A join as a reader names it, every column pair included."""

    if len(rel.from_columns) == 1:
        return (
            f"{rel.from_dataset}.{rel.from_columns[0]} -> "
            f"{rel.to_dataset}.{rel.to_columns[0]}"
        )
    return (
        f"{rel.from_dataset}({', '.join(rel.from_columns)}) -> "
        f"{rel.to_dataset}({', '.join(rel.to_columns)})"
    )


def _current_declared_joins(
    definitions: ProjectDefinitions | None,
    semantic: SemanticLayer | None,
    known: list[str],
) -> tuple[list[Relationship], list[str]]:
    """The joins declared today, resolved to warehouse identifiers, and the
    declarations that did not resolve.

    Read from the same two places the declared grains are: the project's
    definitions (``relationships`` tests, native declared relationships, and
    ``references:`` declarations, through the resolvers explore uses, so a join
    that maps for ``explore map --use-project`` maps here), and a semantic
    layer that captured its relationships. A ``many_to_many`` join states no
    containment, so it gives an absolute bound nothing to hold it to and is
    left out. One join reached through two channels is planned once.
    """

    joins: list[Relationship] = []
    unresolved: list[str] = []
    if definitions is not None:
        for resolve in (
            rel_mod.declared_relationships,
            rel_mod.declaration_relationships,
        ):
            edges, edge_notes = resolve(definitions, known)
            joins.extend(edges)
            unresolved.extend(edge_notes)
    if semantic is not None and semantic.relationships_and_keys_captured:
        models = {sm.name: sm for sm in semantic.semantic_models}
        for rel in semantic.relationships:
            if not rel.column_pairs:
                continue
            if (
                semantic.relationship_cardinality_captured
                and rel.cardinality == "many_to_many"
            ):
                continue
            ends = [
                _matched_identifier(models[name], known) if name in models else []
                for name in (rel.model, rel.to_model)
            ]
            if any(len(matches) != 1 for matches in ends):
                unresolved.append(
                    f"semantic join '{rel.name}' "
                    + (
                        "matches more than one object here"
                        if any(len(matches) > 1 for matches in ends)
                        else "references a relation not in this connection's inventory"
                    )
                )
                continue
            joins.append(
                Relationship(
                    from_dataset=ends[0][0],
                    from_columns=[frm for frm, _to in rel.column_pairs],
                    to_dataset=ends[1][0],
                    to_columns=[to for _frm, to in rel.column_pairs],
                    kind=RelationshipKind.DECLARED,
                    confidence=1.0,
                    declared_by=f"semantic join '{rel.name}'",
                )
            )
    unique: dict[tuple, Relationship] = {}
    for join in joins:
        unique.setdefault(_join_key(join), join)
    return list(unique.values()), unresolved


def _declared_join_checks(
    definitions: ProjectDefinitions | None,
    semantic: SemanticLayer | None,
    snap: Snapshot,
    known: list[str],
    scope: set[str] | None,
    describe,
    paired: dict[tuple, tuple[Relationship, Relationship]],
    notes: list[str],
    excluded: frozenset[str] = frozenset(),
) -> list[DeclaredJoinCheck]:
    """The declared joins to hold to an absolute bound (#1095): those the
    baseline holds no measurement of, and those whose measurement already
    cleared the bound when it was pinned.

    ``paired`` maps each baseline join the plan already re-runs to its fanout
    pair. A declaration the baseline measured under the bound stays judged
    against its before alone. One measured at or above it is judged against
    the bound too, reading the fanout pair's probe rather than a second one:
    otherwise a join mis-declared before the snapshot is accepted as its own
    before and never reported (the issue's step 4). Everything this cannot
    survey is said in ``notes``, because an unchecked join is as silent as one
    that holds.
    """

    declared, unresolved = _current_declared_joins(definitions, semantic, known)
    if unresolved:
        notes.append(
            "declared join(s) that do not resolve to one warehouse object on "
            "each side were not checked for orphans: " + "; ".join(unresolved)
        )
    baseline = {_join_key(rel): rel for rel in snap.warehouse.relationships}
    checks: list[DeclaredJoinCheck] = []
    for rel in declared:
        key = _join_key(rel)
        if scope is not None and not {rel.from_dataset, rel.to_dataset} & scope:
            continue
        if {rel.from_dataset.lower(), rel.to_dataset.lower()} & excluded:
            continue  # left out by the caller (#1613): not even described
        if key in paired:
            before_rel, fanout_live = paired[key]
            before = before_rel.orphan_fraction
            if before is not None and before >= _DECLARED_JOIN_ORPHANS_THRESHOLD:
                # The warehouse's spelling, as an unmeasured join is given below,
                # so re-pinning the baseline does not rename the join.
                rel.from_columns = list(fanout_live.from_columns)
                rel.to_columns = list(fanout_live.to_columns)
                checks.append(DeclaredJoinCheck(rel, "measured", before, fanout_live))
            continue
        # Matched without regard to case and rewritten to the warehouse's own
        # spelling, as explore does before it probes (`adopt_profiled_spelling`):
        # the probe quotes what it is given.
        sides = []
        missing: list[str] = []
        for identifier, columns in (
            (rel.from_dataset, rel.from_columns),
            (rel.to_dataset, rel.to_columns),
        ):
            live = {name.lower(): name for name in describe(identifier)[0]}
            sides.append([live.get(column.lower(), column) for column in columns])
            missing += [
                f"{identifier}.{column}"
                for column in columns
                if column.lower() not in live
            ]
        if missing:
            notes.append(
                f"the declared join {_join_text(rel)} names "
                + ", ".join(missing)
                + ", which the warehouse does not have, so its orphans were not "
                "checked"
            )
            continue
        rel.from_columns, rel.to_columns = sides
        # A baseline edge the fanout pass did not re-run can still carry a
        # fraction (its first column is spelled differently there), and then
        # it was measured: the label says so rather than "unmeasured".
        counterpart = baseline.get(key)
        if counterpart is None:
            checks.append(DeclaredJoinCheck(rel, "absent"))
        elif counterpart.orphan_fraction is None:
            checks.append(DeclaredJoinCheck(rel, "unmeasured"))
        else:
            checks.append(
                DeclaredJoinCheck(rel, "measured", counterpart.orphan_fraction)
            )
    return checks


def _same_combo(left: list[str], right: list[str]) -> bool:
    """Two column combinations naming the same grain: order and case are the
    project's spelling choices, not part of what the combination asserts."""

    return {c.lower() for c in left} == {c.lower() for c in right}


def _declared_composites(
    definitions: ProjectDefinitions | None,
    known: list[str],
    scope: set[str] | None,
    origins: (
        dict[tuple[str, frozenset[str]], list[tuple[str, str, tuple[str, ...]]]] | None
    ) = None,
) -> tuple[dict[str, list[list[str]]], list[str]]:
    """Declared composite grains keyed by warehouse identifier, and what could
    not be resolved.

    A declaration names a *model*; the plan scans an *identifier*. Resolution
    goes through the same ``resolve_declared`` explore uses, so a declaration
    that maps cleanly for the diagram maps cleanly here. Both failure modes are
    noted rather than skipped, because "no finding" is what a holding grain also
    looks like.
    """

    if definitions is None or not definitions.declared_composite_keys:
        return {}, []

    by_identifier: dict[str, list[list[str]]] = {}
    notes: list[str] = []
    for composite in definitions.declared_composite_keys:
        identifier, ambiguous = rel_mod.resolve_declared(
            composite.relation, composite.model, known
        )
        if identifier is None:
            notes.append(
                f"the declared grain on '{composite.model}' "
                f"({', '.join(composite.columns)}) "
                + (
                    "matches several warehouse objects"
                    if ambiguous
                    else "matches no warehouse object"
                )
                + ", so it was not verified"
            )
            continue
        if scope is not None and identifier not in scope:
            continue
        bucket = by_identifier.setdefault(identifier, [])
        if not any(_same_combo(composite.columns, seen) for seen in bucket):
            bucket.append(list(composite.columns))
            if origins is not None:
                origins.setdefault(
                    (identifier, frozenset(c.lower() for c in composite.columns)),
                    [],
                ).append((composite.source, composite.claim, (composite.model,)))
    return by_identifier, notes


def _declared_claim(
    origin: tuple[str, ...] | None,
    members: str,
    identifier: str,
    declared_on: list[str] | None = None,
) -> str:
    """Who asserts the combination, and what they assert (#1259).

    The project's grain, a native layer's primary key, and a uniqueness claim
    that is not a grain at all (an Ossie ``unique_keys`` entry, a Metric View's
    ``rely.at_most_one_match`` on a join to the table) are different statements,
    and the finding says which one the data contradicts.
    """

    source, claim = origin or ("", "combination")
    where = f" ({', '.join(declared_on)})" if declared_on else ""
    if source == "databricks" and claim == "unique":
        return (
            f"a Metric View join to {identifier}{where} declares "
            f"`rely.at_most_one_match` on ({members}), asserting each row "
            "matches at most one of its rows"
        )
    if claim == "unique":
        return (
            f"the {source} semantic layer declares ({members}) unique on {identifier}"
        )
    if claim == "primary" and source:
        return (
            f"the {source} semantic layer declares ({members}) as the primary key "
            f"of {identifier}"
        )
    return f"the project declares ({members}) as the grain of {identifier}"


#: What a semantic layer does with a key it declares, by vendor and claim,
#: where it trusts the key rather than checking it: the risk a contradicted
#: claim carries is then the layer's own wrong numbers (#1259, #1293).
_SNOWFLAKE_TRUST = (
    "Snowflake trusts a declared key without checking it, so a query through a "
    "relationship to the table can count a row more than once wherever it "
    "matches a duplicated key"
)
_CLAIM_TRUST: dict[str, dict[str, str]] = {
    "databricks": {
        "unique": (
            "Databricks trusts the flag without checking it, so a query through "
            "the join can count a row more than once wherever it matches a "
            "duplicated key"
        )
    },
    "snowflake": {"primary": _SNOWFLAKE_TRUST, "unique": _SNOWFLAKE_TRUST},
}


def _declared_consequence(origin: tuple[str, ...] | None) -> str:
    """What a contradicted claim risks, by who made it. A risk, not a count:
    the probe measures the table, not which of its keys a query matches."""

    source, claim = origin or ("", "combination")
    trusted = _CLAIM_TRUST.get(source, {}).get(claim)
    if trusted is not None:
        return trusted
    if claim == "unique" or (claim == "primary" and source):
        return (
            "Queries relying on the claim can count a row more than once where "
            "they match a duplicated key"
        )
    return "Builds asserting this grain will fail"


def _lapsed_claim(
    plan: GrainPlan, identifier: str, combo: list[str]
) -> tuple[str, dict[str, Any]]:
    """The semantic layer's claim on a key that lost its uniqueness, as a clause
    and as data (#1293).

    A key measurement proved unique at the baseline lapses as
    ``key_lost_uniqueness`` even where a semantic layer also declares it, since
    the measurement is the before (#1259 F4). The layer's claim is still the one
    a query trusts, so it is named. Only a semantic claim: the project's own
    grain is a different finding's business.
    """

    claims = [
        c
        for c in (plan.declared_origins or {}).get(
            (identifier, frozenset(c.lower() for c in combo))
        )
        or []
        if c[1] != "combination"
    ]
    if not claims:
        return "", {}
    found = claims[0]
    members = ", ".join(combo)
    sentence = _declared_claim(found[:2], members, identifier, list(found[2]))
    trusted = _CLAIM_TRUST.get(found[0], {}).get(found[1])
    return (
        f"; {sentence}" + (f". {trusted}" if trusted else ""),
        {"declared_by": found[0], "claim": found[1], "declared_on": list(found[2])},
    )


#: A layer whose join arity is not written but inferred from the key the
#: referenced table declares, by vendor: a Semantic View relationship is
#: many-to-one because its right table declares the columns a key (#1293).
ARITY_INFERRED_BY = {"snowflake": "Snowflake"}


def _arity_claim(check: JoinCardinalityCheck) -> str:
    """Who says the join has this arity, for the finding's sentence."""

    inferred = ARITY_INFERRED_BY.get(check.declared_by or "")
    if inferred is not None:
        return (
            f"relationship '{check.relationship}' is {check.cardinality}, which "
            f"{inferred} infers from the key '{check.side_model}' declares"
        )
    return f"join '{check.relationship}' is declared {check.cardinality}"


def _arity_trust(check: JoinCardinalityCheck) -> str:
    """What the layer does with the arity, where it trusts it unchecked."""

    trusted = _CLAIM_TRUST.get(check.declared_by or "", {}).get("primary")
    return f". {trusted}" if trusted else ""


class ProbeNeeds(NamedTuple):
    """The probes one table owes a drift run, gathered into one statement."""

    distinct: list[str]
    combinations: list[list[str]]
    null_columns: list[ColumnMeta]


def batched_probes(
    adapter: Adapter,
    plan: GrainPlan,
    cardinality_checks: list[CardinalityCheck] | None = None,
) -> dict[str, ProbeNeeds]:
    """The tables whose drift probes run as one statement each (#275).

    A table can owe the run several separate statements: a distinct count over
    its proven keys, a combination probe per composite list and per declared
    join arity, a null survey, and, under ``maintain check``, a distinct count
    for the dimensions the semantic layer reads from it. A warehouse with a
    per-statement billing minimum (BigQuery's 10 MB, charged per statement and
    per table referenced) bills each of those its own minimum, so the cost of a
    sweep tracked how many probes it asked rather than what they read.

    Only an adapter offering ``table_probe_sql``/``table_probe`` is batched, and
    only a table that would otherwise issue two or more statements, so a table
    with one probe runs exactly what it ran before. A table the adapter cannot
    probe in one statement keeps its separate probes; one whose null survey
    cannot ride along (a block-sampled table) is batched without it. The
    estimate and the run both read this map, so they price and execute the
    same statements.
    """

    probe_sql = getattr(adapter, "table_probe_sql", None)
    if not callable(probe_sql) or not callable(getattr(adapter, "table_probe", None)):
        return {}
    distinct: dict[str, list[str]] = {}
    combinations: dict[str, list[list[str]]] = {}
    null_columns: dict[str, list[ColumnMeta]] = {}
    statements: dict[str, int] = {}

    def add_distinct(identifier: str, columns: list[str]) -> None:
        target = distinct.setdefault(identifier, [])
        target.extend(column for column in columns if column not in target)
        statements[identifier] = statements.get(identifier, 0) + 1

    def add_combinations(identifier: str, combos: list[list[str]]) -> None:
        target = combinations.setdefault(identifier, [])
        target.extend(list(combo) for combo in combos if list(combo) not in target)
        statements[identifier] = statements.get(identifier, 0) + 1

    # Mirrors what `grain_drift` and `cardinality_drift` would each issue, list
    # by list, including the statements they never issue.
    for dataset, keys, _rows in plan.key_checks:
        if keys:
            add_distinct(dataset.identifier, keys)
    if getattr(adapter, "distinct_combination_counts", None) is not None:
        for dataset, combos, _rows in (
            plan.composite_checks
            + plan.declared_composite_checks
            + (plan.widening_checks or [])
        ):
            if combos:
                add_combinations(dataset.identifier, combos)
        for check in plan.join_cardinality_checks or []:
            add_combinations(check.identifier, [check.columns])
    if callable(getattr(adapter, "column_aggregates", None)):
        for dataset, col_metas, row_count in plan.null_checks or []:
            if row_count == 0 or not col_metas:
                continue  # reported as no_rows without a scan
            null_columns[dataset.identifier] = list(col_metas)
            statements[dataset.identifier] = statements.get(dataset.identifier, 0) + 1
    for identifier, columns in _live_cardinality_columns(
        adapter, cardinality_checks or []
    ).items():
        if columns:
            add_distinct(identifier, columns)

    batched: dict[str, ProbeNeeds] = {}
    for identifier, count in statements.items():
        if count < 2:
            continue
        needs = ProbeNeeds(
            distinct.get(identifier, []),
            combinations.get(identifier, []),
            null_columns.get(identifier, []),
        )
        if probe_sql(identifier, **needs._asdict()) is None:
            if not needs.null_columns or count - 1 < 2:
                continue
            needs = needs._replace(null_columns=[])
            if probe_sql(identifier, **needs._asdict()) is None:
                continue
        batched[identifier] = needs
    return batched


def run_batched_probes(
    adapter: Adapter, batched: dict[str, ProbeNeeds]
) -> dict[str, TableProbe]:
    """Run each batched table's one statement. A table the adapter declined at
    run time (a statement it would not plan, a budget that could not cover it)
    is absent, so its probes run separately and degrade on their own terms."""

    results: dict[str, TableProbe] = {}
    table_probe = getattr(adapter, "table_probe", None)
    if callable(table_probe):
        for identifier, needs in batched.items():
            probe = table_probe(identifier, **needs._asdict())
            if probe is not None:
                results[identifier] = probe
    return results


def grain_estimate(
    adapter: Adapter,
    plan: GrainPlan,
    batched: dict[str, ProbeNeeds] | None = None,
) -> tuple[float, dict[str, float]]:
    """Free dry-run pricing of the plan's scans; zero on free adapters.

    Every list on the plan is priced, declared combinations included: the plan is
    the single survey both this and ``grain_drift`` read, so a scan that reaches
    execution without appearing here would be spend the operator never saw.

    ``batched`` is :func:`batched_probes` for the same plan (computed here when
    omitted): a batched table is priced as its one statement, and its separate
    probes are not priced again. It may carry cardinality columns as well, and
    :func:`cardinality_estimate` is handed the same map so neither prices them
    twice.
    """

    query_estimate = getattr(adapter, "query_estimate", None)
    if query_estimate is None:
        return 0.0, {}
    if batched is None:
        batched = batched_probes(adapter, plan)
    per_table: dict[str, float] = {}
    table_probe_sql = getattr(adapter, "table_probe_sql", None)
    for identifier, needs in batched.items():
        if callable(table_probe_sql):
            per_table[identifier] = query_estimate(
                table_probe_sql(identifier, **needs._asdict())
            )
    for dataset, keys, _row_count in plan.key_checks:
        if dataset.identifier in batched:
            continue
        per_table[dataset.identifier] = query_estimate(
            _distinct_count_sql(dataset.identifier, keys, adapter.dialect)
        )
    # The widening combinations are priced as if they run. Unbatched, they run
    # only for a table where a key lost uniqueness, so the settled spend can come
    # in under this, never over it.
    for dataset, combos, _row_count in (
        plan.composite_checks
        + plan.declared_composite_checks
        + (plan.widening_checks or [])
    ):
        if dataset.identifier in batched:
            continue
        per_table[dataset.identifier] = per_table.get(
            dataset.identifier, 0.0
        ) + query_estimate(
            _distinct_combination_stand_in(dataset.identifier, combos, adapter.dialect)
        )
    for check in plan.join_cardinality_checks or []:
        if check.identifier in batched:
            continue
        per_table[check.identifier] = per_table.get(
            check.identifier, 0.0
        ) + query_estimate(
            _distinct_combination_stand_in(
                check.identifier, [check.columns], adapter.dialect
            )
        )
    probes = rel_mod.probe_statements(plan.probed_joins(), adapter.dialect)
    if probes:
        per_table["(join overlap probes)"] = sum(query_estimate(sql) for sql in probes)
    profile_estimate = getattr(adapter, "profile_estimate", None)
    # A survey riding a batched statement is priced with it above.
    null_checks = [
        (dataset, columns, rows)
        for dataset, columns, rows in plan.null_checks or []
        if not (
            dataset.identifier in batched and batched[dataset.identifier].null_columns
        )
    ]
    if profile_estimate is not None and null_checks:
        identifiers = [dataset.identifier for dataset, _columns, _rows in null_checks]
        # A NULL fraction is meaningful for binary columns too, unlike an
        # explore value profile; opt blobs back into the survey so the estimate
        # and the aggregate execution cover exactly the same columns.
        include_blobs = {
            f"{dataset.identifier}.{column.name}"
            for dataset, columns, _rows in null_checks
            for column in columns
        }
        _total, null_per_table = profile_estimate(
            identifiers, include_blobs=include_blobs
        )
        for identifier, estimate in null_per_table.items():
            per_table[identifier] = per_table.get(identifier, 0.0) + estimate
    return sum(per_table.values()), per_table


def _combination_counts(
    probes: dict[str, TableProbe],
    combo_counts,
    identifier: str,
    combos: list[list[str]],
) -> dict[tuple[str, ...], int]:
    """``combos``' distinct counts from the table's batched statement when it
    ran, else from the adapter's own combination probe."""

    probe = probes.get(identifier)
    if probe is None:
        return combo_counts(identifier, combos)
    return {
        tuple(combo): probe.combinations[tuple(combo)]
        for combo in combos
        if tuple(combo) in probe.combinations
    }


def _uncounted(notes: list[str], identifier: str) -> None:
    """Name a table whose keys went unjudged for want of a row count, once."""

    note = (
        f"nothing counted {identifier}'s rows, so the uniqueness of its keys was "
        "not verified"
    )
    if note not in notes:
        notes.append(note)


def _grain_severity(row_count: int, min_rows: int) -> tuple[str, dict, str]:
    """A lost-uniqueness finding's severity, damped below ``min_rows`` (#280).

    A handful of rows is exactly the shape where losing uniqueness means the
    least: a 4-row table with a boolean column "loses" a uniqueness it never
    meaningfully had once a fifth row repeats a value. Damped to ``low``
    rather than dropped, so a real defect on a small table is still visible,
    just not the first thing a triager reads; the damping is named in the
    finding's own ``data`` and prose, so nothing about the run is silent.
    """

    if row_count < min_rows:
        return (
            "low",
            {"severity_floor_applied": True, "grain_min_rows": min_rows},
            f" (severity capped at low: fewer than {min_rows} rows)",
        )
    return "high", {}, ""


def grain_drift(
    adapter: Adapter,
    plan: GrainPlan,
    *,
    timeout_seconds: float = 30.0,
    min_rows: int = 100,
    probes: dict[str, TableProbe] | None = None,
) -> list[DriftFinding]:
    """Cardinality and identity drift, from aggregates only: exact distinct
    counts against the baseline's proven keys, the grains the project declares
    re-verified, and the overlap probes re-run against their baseline orphan
    fractions. Billed on metered connectors; the command layer holds the
    handshake.

    Two codes come out of the uniqueness checks and the difference is the
    baseline, not the SQL. ``key_lost_uniqueness`` needs a measured before: a key
    explore proved unique and no longer is. ``declared_grain_not_unique`` has no
    before at all, because the combination comes from the project rather than
    from a measurement, so the honest reading of a failure is that the
    declaration is false rather than that anything changed.

    The joins split the same way (#1095). ``join_orphans_increased`` compares a
    baseline join's orphan fraction now with its fraction then.
    ``declared_join_orphans`` is a join declared today that the baseline holds
    no measurement of, held to ``_DECLARED_JOIN_ORPHANS_THRESHOLD`` instead,
    since it has no before to have risen from.

    ``min_rows`` damps a uniqueness-regression finding to ``low`` below that row
    count (see :func:`_grain_severity`); it does not apply to
    ``join_orphans_increased``, which already grades its own severity from the
    measured orphan fraction rather than asserting ``high`` unconditionally.

    A lost single-column key that is not the grain is read against the plan's
    ``widening_checks`` (#780). When the key is still unique together with a
    column the baseline read as constant, the rows were added along that
    column: the finding reads ``medium`` and names the combination in
    ``data.still_unique_as``. A real duplicate repeats that combination too, so
    it stays ``high``.

    The same finding says whether the dataset's recorded grain still holds, in
    ``data.grain_holds`` and its detail. :func:`grain_plan` always surveys the
    grain, a single column among the keys and a composite among the composite
    checks, so the count is read from what this run measures anyway; the two
    surveys share a composite's count rather than taking it twice. It never
    lowers the severity, because on a surrogate grain a real duplicate leaves
    the grain unique too. Where the run cannot measure the grain (a composite
    grain on a connector without combination counts), the field is absent.

    ``probes`` holds what :func:`run_batched_probes` already measured, one
    statement per table; run here from the plan when omitted. A table it covers
    is read from it and every other table is probed separately, so the findings
    are the same either way and only the statement count differs.
    """

    if probes is None:
        probes = run_batched_probes(adapter, batched_probes(adapter, plan))
    combo_counts = getattr(adapter, "distinct_combination_counts", None)
    widening = {
        dataset.identifier: combos
        for dataset, combos, _rows in plan.widening_checks or []
    }
    measured: dict[tuple, dict[tuple[str, ...], int]] = {}

    def composite_counts(
        identifier: str, combos: list[list[str]]
    ) -> dict[tuple[str, ...], int]:
        # Measured once, whether a lost key's grain or the composite survey
        # below asks first, so reading the grain adds no statement.
        survey = (identifier, tuple(tuple(combo) for combo in combos))
        if survey not in measured:
            measured[survey] = _combination_counts(
                probes, combo_counts, identifier, combos
            )
        return measured[survey]

    def grain_count(dataset: Dataset, distinct: dict[str, int]) -> int | None:
        # The grain's distinct count from what this run measures anyway, else
        # None: the grain is reported for free or not at all.
        grain = list(dataset.grain or [])
        if len(grain) == 1:
            return distinct.get(grain[0])
        if not grain or combo_counts is None:
            return None
        for checked, combos, _rows in plan.composite_checks:
            if checked.identifier == dataset.identifier and grain in combos:
                return composite_counts(dataset.identifier, combos).get(tuple(grain))
        return None

    findings: list[DriftFinding] = []
    for dataset, keys, row_count in plan.key_checks:
        widened: dict[tuple[str, ...], int] | None = None
        grain_read = False
        grain_distinct: int | None = None
        probe = probes.get(dataset.identifier)
        distinct = (
            probe.distinct
            if probe is not None
            else adapter.exact_distinct_counts(dataset.identifier, keys)
        )
        # Re-read the metadata after the distinct scan: adapters whose
        # inventory row counts are planner estimates (Postgres reltuples)
        # upgrade to the exact COUNT(*) that scan carried, so an over-estimate
        # can never fabricate duplicates on a genuinely unique key. Free
        # everywhere (cached or trivially cheap on the other adapters).
        live_meta, _ = adapter.table_metadata(dataset.identifier)
        if live_meta.row_count is not None:
            row_count = live_meta.row_count
        if row_count is None:
            # Nothing counted the table, so uniqueness cannot be judged; said,
            # because a skipped check reads the same as one that held.
            _uncounted(plan.notes, dataset.identifier)
            continue
        for key in keys:
            count = distinct.get(key)
            if count is None or count >= row_count:
                continue
            duplicates = row_count - count
            severity, floor_data, floor_note = _grain_severity(row_count, min_rows)
            joins = _joins_on(plan, dataset.identifier, [key])
            was_grain = bool(dataset.grain and key in dataset.grain)
            # Losing the grain is the finding that matters, so it is never
            # widened, whatever a plan carries.
            candidates = (
                []
                if was_grain
                else [
                    combo
                    for combo in widening.get(dataset.identifier, [])
                    if combo[-1] == key
                ]
            )
            still_unique_as: list[str] | None = None
            if candidates and combo_counts is not None:
                # Counted once per table, and only once a key on it is lost; a
                # batched table already carries the counts in its statement.
                if widened is None:
                    widened = _combination_counts(
                        probes,
                        combo_counts,
                        dataset.identifier,
                        widening[dataset.identifier],
                    )
                still_unique_as = next(
                    (
                        combo
                        for combo in candidates
                        if widened.get(tuple(combo), 0) >= row_count
                    ),
                    None,
                )
            # A key that only narrowed is still worth reading, so it drops to
            # medium rather than out; the row floor's low is never raised.
            if still_unique_as is not None and severity == "high":
                severity = "medium"
            widened_clause = (
                f", but ({', '.join(still_unique_as)}) still is: the rows were "
                f"added along {still_unique_as[0]}, which held one value at the "
                "baseline"
                if still_unique_as is not None
                else ""
            )
            # Whether the grain held is read, never acted on: it does not
            # lower the severity, since a real duplicate leaves a surrogate
            # grain unique too.
            grain_holds: bool | None = None
            if not was_grain and dataset.grain:
                if not grain_read:
                    grain_distinct = grain_count(dataset, distinct)
                    grain_read = True
                if grain_distinct is not None:
                    grain_holds = grain_distinct >= row_count
            grain_clause = (
                ""
                if grain_holds is None
                else f"; the grain ({', '.join(dataset.grain or [])}) "
                + ("is still unique" if grain_holds else "is no longer unique either")
            )
            findings.append(
                DriftFinding.builtin(
                    axis="grain",
                    code=DriftCode.KEY_LOST_UNIQUENESS,
                    identifier=dataset.identifier,
                    column=key,
                    severity=severity,
                    detail=(
                        f"{key} on {dataset.identifier} is no longer unique: "
                        f"{count} distinct over {row_count} rows "
                        f"(~{duplicates} duplicate rows)"
                        + widened_clause
                        + grain_clause
                        + "; "
                        + _fanout_clause(joins)
                        + _lapsed_claim(plan, dataset.identifier, [key])[0]
                        + floor_note
                    ),
                    data={
                        **_lapsed_claim(plan, dataset.identifier, [key])[1],
                        "distinct_count": count,
                        "row_count": row_count,
                        "was_grain": was_grain,
                        **(
                            {"still_unique_as": list(still_unique_as)}
                            if still_unique_as is not None
                            else {}
                        ),
                        **(
                            {"grain_holds": grain_holds}
                            if grain_holds is not None
                            else {}
                        ),
                        **floor_data,
                        **({"joins": joins} if joins else {}),
                    },
                )
            )

    for dataset, combos, row_count in plan.composite_checks:
        if combo_counts is None:
            break  # an adapter without combination probes cannot re-verify
        counts = composite_counts(dataset.identifier, combos)
        live_meta, _ = adapter.table_metadata(dataset.identifier)
        if live_meta.row_count is not None:
            row_count = live_meta.row_count
        if row_count is None:
            # Nothing counted the table, so uniqueness cannot be judged; said,
            # because a skipped check reads the same as one that held.
            _uncounted(plan.notes, dataset.identifier)
            continue
        for combo in combos:
            count = counts.get(tuple(combo))
            if count is None or count >= row_count:
                continue
            duplicates = row_count - count
            members = ", ".join(combo)
            severity, floor_data, floor_note = _grain_severity(row_count, min_rows)
            joins = _joins_on(plan, dataset.identifier, combo)
            findings.append(
                DriftFinding.builtin(
                    axis="grain",
                    code=DriftCode.KEY_LOST_UNIQUENESS,
                    identifier=dataset.identifier,
                    column=members,
                    severity=severity,
                    detail=(
                        f"({members}) on {dataset.identifier} is no longer "
                        f"unique: {count} distinct combinations over "
                        f"{row_count} rows (~{duplicates} duplicate rows); "
                        + _fanout_clause(joins)
                        + _lapsed_claim(plan, dataset.identifier, combo)[0]
                        + floor_note
                    ),
                    data={
                        **_lapsed_claim(plan, dataset.identifier, combo)[1],
                        "columns": list(combo),
                        "distinct_count": count,
                        "row_count": row_count,
                        "was_grain": bool(
                            dataset.grain and list(combo) == list(dataset.grain)
                        ),
                        **floor_data,
                        **({"joins": joins} if joins else {}),
                    },
                )
            )

    # The declared grains, reported under their own code. Nothing lapsed here:
    # measurement never proved these unique, so there is no before-and-after and
    # "no longer unique" would be a false account of the same numbers. What the
    # numbers say is that the project asserts a grain the data does not have.
    for dataset, combos, row_count in plan.declared_composite_checks:
        if combo_counts is None:
            break
        counts = _combination_counts(probes, combo_counts, dataset.identifier, combos)
        live_meta, _ = adapter.table_metadata(dataset.identifier)
        if live_meta.row_count is not None:
            row_count = live_meta.row_count
        if row_count is None:
            # Nothing counted the table, so uniqueness cannot be judged; said,
            # because a skipped check reads the same as one that held.
            _uncounted(plan.notes, dataset.identifier)
            continue
        for combo in combos:
            count = counts.get(tuple(combo))
            if count is None or count >= row_count:
                continue
            duplicates = row_count - count
            members = ", ".join(combo)
            severity, floor_data, floor_note = _grain_severity(row_count, min_rows)
            joins = _joins_on(plan, dataset.identifier, combo)
            claims = (plan.declared_origins or {}).get(
                (dataset.identifier, frozenset(c.lower() for c in combo))
            ) or []
            # A semantic claim leads where there is one: it is the one a query
            # silently trusts; the project's grain is named beside it.
            claims = sorted(claims, key=lambda c: c[1] == "combination")
            found = claims[0] if claims else None
            origin = found[:2] if found else None
            declared_on = list(found[2]) if found else []
            also = [
                _declared_claim(c[:2], members, dataset.identifier, list(c[2]))
                for c in claims[1:]
            ]
            findings.append(
                DriftFinding.builtin(
                    axis="grain",
                    code=DriftCode.DECLARED_GRAIN_NOT_UNIQUE,
                    identifier=dataset.identifier,
                    column=members,
                    severity=severity,
                    detail=(
                        _declared_claim(
                            origin, members, dataset.identifier, declared_on
                        )
                        + "".join(f"; also, {a}" for a in also)
                        + f", and the combination is not "
                        f"unique: {count} distinct combinations over "
                        f"{row_count} rows (~{duplicates} duplicate rows). "
                        + _declared_consequence(origin)
                        + (" and " if joins else ", and ")
                        + (
                            # The probe measures the table, not which keys a
                            # join matches, so a semantic claim's fan-out is
                            # stated as a possibility (#1259).
                            "joins on it can fan out where they match a duplicated key"
                            if joins and origin and origin[1] != "combination"
                            else _fanout_clause(joins)
                        )
                        + floor_note
                    ),
                    data={
                        "columns": list(combo),
                        "distinct_count": count,
                        "row_count": row_count,
                        "declared": True,
                        **(
                            {
                                "declared_by": origin[0],
                                "claim": origin[1],
                                "declared_on": declared_on,
                                "claims": [
                                    {
                                        "declared_by": c[0],
                                        "claim": c[1],
                                        "declared_on": list(c[2]),
                                    }
                                    for c in claims
                                ],
                            }
                            if origin
                            else {}
                        ),
                        **floor_data,
                        **({"joins": joins} if joins else {}),
                    },
                )
            )

    for check in plan.join_cardinality_checks or []:
        if combo_counts is None:
            break
        count = _combination_counts(
            probes, combo_counts, check.identifier, [check.columns]
        ).get(tuple(check.columns))
        row_count = check.row_count
        live_meta, _ = adapter.table_metadata(check.identifier)
        if live_meta.row_count is not None:
            row_count = live_meta.row_count
        if row_count is None:
            plan.notes.append(
                f"join '{check.relationship}' is declared {check.cardinality}, "
                f"and nothing counted {check.identifier}'s rows, so its fanout "
                "was not verified"
            )
            continue
        if count is None or count >= row_count:
            continue
        members = ", ".join(check.columns)
        other = check.model if check.side_model == check.to_model else check.to_model
        severity, floor_data, floor_note = _grain_severity(row_count, min_rows)
        findings.append(
            DriftFinding.builtin(
                axis="grain",
                code=DriftCode.JOIN_CARDINALITY_EXCEEDED,
                identifier=check.identifier,
                column=members,
                severity=severity,
                detail=(
                    f"{_arity_claim(check)}, "
                    f"and ({members}) on {check.identifier} is not unique: "
                    f"{count} distinct over {row_count} rows "
                    f"(~{row_count - count} duplicate rows). Each '{other}' row can "
                    f"match several '{check.side_model}' rows, so anything "
                    f"aggregated across this join is counted more than once"
                    f"{_arity_trust(check)}{floor_note}"
                ),
                data={
                    **(
                        {"declared_by": check.declared_by, "claim": check.cardinality}
                        if check.declared_by
                        else {}
                    ),
                    "relationship": check.relationship,
                    "declared_cardinality": check.cardinality,
                    "model": check.model,
                    "to_model": check.to_model,
                    "side_model": check.side_model,
                    "columns": list(check.columns),
                    "distinct_count": count,
                    "row_count": row_count,
                    **{
                        key: value
                        for key, value in (
                            ("from_dataset", check.from_dataset),
                            ("to_dataset", check.to_dataset),
                            ("from_candidates", list(check.from_candidates)),
                            ("to_candidates", list(check.to_candidates)),
                        )
                        if value
                    },
                    **floor_data,
                },
            )
        )

    refused = rel_mod.verify_relationships(
        adapter, plan.probed_joins(), timeout_seconds=timeout_seconds
    )
    for baseline_rel, current_rel in plan.fanout_pairs:
        before = baseline_rel.orphan_fraction or 0.0
        after = current_rel.orphan_fraction
        if after is None or after <= before:
            continue
        findings.append(
            DriftFinding.builtin(
                axis="grain",
                code=DriftCode.JOIN_ORPHANS_INCREASED,
                identifier=current_rel.from_dataset,
                column=current_rel.from_columns[0],
                severity="high" if after >= 0.2 else "medium",
                detail=(
                    f"{current_rel.from_dataset}.{current_rel.from_columns[0]} -> "
                    f"{current_rel.to_dataset}.{current_rel.to_columns[0]}: "
                    f"orphaned foreign keys {before:.1%} -> {after:.1%}"
                ),
                data={
                    "orphan_fraction_before": before,
                    "orphan_fraction_after": after,
                    "from_columns": list(current_rel.from_columns),
                    "to_dataset": current_rel.to_dataset,
                    "to_columns": list(current_rel.to_columns),
                },
            )
        )
    findings.extend(_declared_join_findings(plan, refused))
    aggregate_columns = getattr(adapter, "column_aggregates", None)

    def no_rows(dataset: Dataset) -> DriftFinding:
        return DriftFinding.builtin(
            axis="grain",
            code=DriftCode.NO_ROWS,
            identifier=dataset.identifier,
            severity="low",
            detail=(
                f"{dataset.identifier} has no rows; null fractions were not reported"
            ),
            data={"row_count": 0},
        )

    for dataset, columns, row_count in plan.null_checks or []:
        if not callable(aggregate_columns):
            continue

        if row_count == 0:
            findings.append(no_rows(dataset))
            continue

        probe = probes.get(dataset.identifier)
        aggregates = list(
            probe.aggregates
            if probe is not None and probe.aggregates is not None
            else aggregate_columns(dataset.identifier, columns)
        )

        if row_count is None:
            # The scan's COUNT(*) provides the count and the adapter
            # retains it for the rest of the command.
            row_count = adapter.table_metadata(dataset.identifier)[0].row_count

        if row_count is None or row_count == 0:
            if row_count == 0:
                findings.append(no_rows(dataset))
            continue

        joins = [
            {
                "from_dataset": relation.from_dataset,
                "from_columns": relation.from_columns,
                "to_dataset": relation.to_dataset,
                "to_columns": relation.to_columns,
            }
            for _baseline, relation in plan.fanout_pairs
            if relation.from_dataset == dataset.identifier
        ]

        for aggregate in aggregates:
            fraction = aggregate.null_fraction

            if fraction is None or fraction < 0.95:
                continue

            fully_null = fraction == 1.0

            severity, floor_data, floor_note = _grain_severity(
                row_count,
                min_rows,
            )

            finding_data = {
                "null_fraction": fraction,
                "row_count": row_count,
            }

            if fully_null and joins:
                finding_data["joins"] = joins
            findings.append(
                DriftFinding.builtin(
                    axis="grain",
                    code=(
                        DriftCode.FULLY_NULL_COLUMN.value
                        if fully_null
                        else DriftCode.MOSTLY_NULL_COLUMN.value
                    ),
                    identifier=dataset.identifier,
                    column=aggregate.name,
                    severity=(
                        "high"
                        if fully_null and row_count >= min_rows
                        else severity
                        if fully_null
                        else "low"
                    ),
                    detail=(
                        f"{aggregate.name} on {dataset.identifier} is "
                        + ("100% NULL" if fully_null else f"{fraction:.1%} NULL")
                        + (
                            "; its joined relation may have matched nothing"
                            if fully_null and joins and row_count >= min_rows
                            else ""
                        )
                        + (
                            floor_note
                            if fully_null and not (joins and row_count >= min_rows)
                            else ""
                        )
                    ),
                    data={
                        **finding_data,
                        **(
                            floor_data
                            if fully_null and not (joins and row_count >= min_rows)
                            else {}
                        ),
                    },
                )
            )

    return findings


def _declared_join_findings(
    plan: GrainPlan, refused: list[tuple[Relationship, str]]
) -> list[DriftFinding]:
    """``declared_join_orphans`` for each declared join the baseline holds no
    measurement of and whose probe clears the bound (#1095).

    A different code from ``join_orphans_increased`` for the reason
    ``declared_grain_not_unique`` is a different code from
    ``key_lost_uniqueness``: with no before, nothing is shown to have changed,
    so the honest reading is that the declaration and the data disagree today.
    What went unmeasured is noted on the plan rather than passed as clean.
    """

    refusals = {id(rel): text for rel, text in refused}
    findings: list[DriftFinding] = []
    for check in plan.declared_join_checks or []:
        rel = check.relationship
        measured = check.measured_by or rel
        if id(measured) in refusals:
            plan.notes.append(
                "a declared join was not checked for orphans: " + refusals[id(measured)]
            )
            continue
        fraction = measured.orphan_fraction
        if fraction is None:
            if measured.verified:
                plan.notes.append(
                    f"the declared join {_join_text(rel)} has no non-null keys on "
                    f"{rel.from_dataset}, so it had no orphans to count"
                )
            continue
        if fraction < _DECLARED_JOIN_ORPHANS_THRESHOLD:
            continue
        if (
            check.measured_by is not None
            and check.before is not None
            and fraction > check.before
        ):
            continue  # `join_orphans_increased` already reports this join
        if check.baseline == "absent":
            before = "the baseline holds no such join"
        elif check.before is None:
            before = "the baseline holds this join with no orphan fraction to compare"
        else:
            before = (
                f"the baseline already measured {check.before:.1%}, so the "
                "declaration has not held since it was pinned"
            )
        findings.append(
            DriftFinding.builtin(
                axis="grain",
                code=DriftCode.DECLARED_JOIN_ORPHANS,
                identifier=rel.from_dataset,
                column=rel.from_columns[0],
                severity=(
                    "high" if fraction >= _DECLARED_JOIN_ORPHANS_HIGH else "medium"
                ),
                detail=(
                    f"{_join_text(rel)} is declared, but {fraction:.1%} of its "
                    "foreign keys have no match in the parent, at or above "
                    f"{_DECLARED_JOIN_ORPHANS_THRESHOLD:.0%}; {before}, so this "
                    "is the declaration against the data today rather than drift"
                ),
                data={
                    "orphan_fraction": fraction,
                    "threshold": _DECLARED_JOIN_ORPHANS_THRESHOLD,
                    "baseline": check.baseline,
                    **(
                        {"orphan_fraction_baseline": check.before}
                        if check.before is not None
                        else {}
                    ),
                    "from_columns": list(rel.from_columns),
                    "to_dataset": rel.to_dataset,
                    "to_columns": list(rel.to_columns),
                    **({"declared_by": rel.declared_by} if rel.declared_by else {}),
                    **(
                        {"declaration_sources": list(rel.declaration_sources)}
                        if rel.declaration_sources
                        else {}
                    ),
                },
            )
        )
    return findings


def _matched_identifier(sm: SemanticModelDef, dataset_ids: list[str]) -> list[str]:
    """The live warehouse identifier(s) this semantic model resolves to, by
    whichever of ``model_ref``/``relation`` it states (#409): the same
    fallback :func:`semantic_free_drift` applies inline for its own column
    check, shared here so the relationship check resolves each endpoint the
    same way rather than by a second rule."""

    target = sm.model_ref or sm.relation
    return match_identifier(target, dataset_ids) if target else []


#: A metric limit that could not be read, as against none declared: the two
#: must never compare as a removal (#2216).
_LIMIT_UNREADABLE = object()


def _metric_limit(metric: Any) -> Any:
    """The limit recorded beside a metric, ``None`` where it declares none, or
    :data:`_LIMIT_UNREADABLE` where its annotation could not be read."""

    annotations = metric.annotations or {}
    if "problem" in annotations:
        return _LIMIT_UNREADABLE
    return annotations.get("limit")


def semantic_free_drift(
    current_transform: TransformLayer | None,
    current_semantic: SemanticLayer | None,
    current_datasets: list[Dataset],
    snap: Snapshot,
) -> list[DriftFinding]:
    """The free half of the semantic axis: definition changes against the
    baseline, and references that no longer resolve. All of it is computed from
    the project and warehouse metadata; no scan, no spend."""

    findings: list[DriftFinding] = []
    baseline = snap.semantic_layer or SemanticLayer()
    current = current_semantic or SemanticLayer()

    # Which reader produced each side comes first, because it decides whether
    # the two sides can be compared definition by definition at all.
    provenance = _provenance_change(baseline, current)
    if provenance is not None:
        findings.append(provenance)
    findings.extend(_definition_version_changes(baseline, current))
    vendor_changed = provenance is not None and provenance.code == (
        "semantic_vendor_changed"
    )
    hashes_comparable = provenance is None

    base_defs: dict[tuple[str, str], Any] = {
        ("semantic_model", d.name): d for d in baseline.semantic_models
    }
    base_defs.update({("metric", m.name): m for m in baseline.metrics})
    cur_defs: dict[tuple[str, str], Any] = {
        ("semantic_model", d.name): d for d in current.semantic_models
    }
    cur_defs.update({("metric", m.name): m for m in current.metrics})
    if vendor_changed:
        # Another vendor's names are another vocabulary: every definition on
        # both sides would read as removed and added, and none of it is drift.
        base_defs, cur_defs = {}, {}
    # Relationships join the same generic added/removed/changed diff below,
    # but only when both sides actually captured them (#409): a baseline
    # pinned before this field existed has none, and comparing that against a
    # populated current layer would report every real relationship as
    # freshly added rather than as a baseline gap.
    relationships_comparable = (
        baseline.relationships_and_keys_captured
        and current.relationships_and_keys_captured
    )
    if relationships_comparable:
        base_defs.update({("relationship", r.name): r for r in baseline.relationships})
        cur_defs.update({("relationship", r.name): r for r in current.relationships})

    # Opaque definitions are compared by their bytes only, and only where both
    # sides recorded them (#912), for the reason relationships are above.
    if baseline.opaque_captured and current.opaque_captured and not vendor_changed:
        base_defs.update(
            {("compiled_only", o.name): o for o in baseline.opaque_definitions}
        )
        cur_defs.update(
            {("compiled_only", o.name): o for o in current.opaque_definitions}
        )

    for kind, name in sorted(cur_defs.keys() - base_defs.keys()):
        findings.append(
            DriftFinding.builtin(
                axis="semantic",
                code=DriftCode.DEFINITION_ADDED,
                severity="low",
                detail=f"{kind.replace('_', ' ')} '{name}' is new since the baseline",
                data={"kind": kind, "name": name},
            )
        )
    for kind, name in sorted(base_defs.keys() - cur_defs.keys()):
        findings.append(
            DriftFinding.builtin(
                axis="semantic",
                code=DriftCode.DEFINITION_REMOVED,
                severity="low",
                detail=f"{kind.replace('_', ' ')} '{name}' was removed since baseline",
                data={"kind": kind, "name": name},
            )
        )
    for key in sorted(base_defs.keys() & cur_defs.keys()):
        if not hashes_comparable:
            break
        kind, name = key
        hash_changed = base_defs[key].content_sha256 != cur_defs[key].content_sha256
        # A metric's declared limit is a declaration of its own (#2216): where
        # it moved, it is named as one, at the weight a changed rule carries,
        # rather than arriving as a low definition_changed that reads the same
        # as a new label. The definition hash recorded beside it (the entry
        # hashed with the limit left out) says whether anything else moved: a
        # limit alone gives the one finding, a limit and an expression give
        # both. A baseline pinned before that hash existed cannot separate
        # them, so the limit is taken to explain its moved content hash. A
        # limit that differs while the content hash stands still is no
        # finding at all: whichever version took the baseline, the state it
        # pinned is the state there is.
        limit_finding = None
        definition_moved = hash_changed
        if kind == "metric":
            limit_before = _metric_limit(base_defs[key])
            limit_after = _metric_limit(cur_defs[key])
            limit_changed = (
                limit_before is not _LIMIT_UNREADABLE
                and limit_after is not _LIMIT_UNREADABLE
                and limit_before != limit_after
            )
            before_def = base_defs[key].definition_sha256
            after_def = cur_defs[key].definition_sha256
            if before_def is not None and after_def is not None:
                definition_moved = before_def != after_def
            elif limit_changed:
                definition_moved = False
            if limit_changed and hash_changed:
                if limit_before is None:
                    change, severity = "added", "low"
                    detail = (
                        f"metric '{name}' now declares a limit, where the "
                        "baseline declared none"
                    )
                elif limit_after is None:
                    change, severity = "removed", "medium"
                    detail = f"metric '{name}' no longer declares a limit"
                else:
                    change, severity = "changed", "high"
                    detail = (
                        f"metric '{name}' changed its declared limit since the baseline"
                    )
                limit_finding = DriftFinding.builtin(
                    axis="semantic",
                    code=DriftCode.DECLARATION_CHANGED,
                    identifier=name,
                    severity=severity,
                    detail=detail,
                    data={
                        "kind": kind,
                        "name": name,
                        "field": "limit",
                        "change": change,
                        "limit_before": limit_before,
                        "limit_after": limit_after,
                    }
                    | ({"path": cur_defs[key].path} if cur_defs[key].path else {}),
                    impacted_metrics=_metrics_from_metric(current, name),
                )
        if limit_finding is not None:
            findings.append(limit_finding)
        if definition_moved:
            if kind == "compiled_only":
                findings.append(
                    DriftFinding.builtin(
                        axis="semantic",
                        code=DriftCode.COMPILED_ONLY_CHANGED,
                        severity="medium",
                        detail=(
                            f"compiled-only definition '{name}' changed since "
                            f"the baseline ({cur_defs[key].reason}), and dex "
                            "reads no structure out of it, so what changed is "
                            "not known"
                        ),
                        data={
                            "kind": kind,
                            "name": name,
                            "path": cur_defs[key].path,
                            "reason": cur_defs[key].reason,
                        },
                    )
                )
                continue
            path = cur_defs[key].path
            # annotate_impacts only fills warehouse findings with a physical
            # identifier; semantic definition_changed has none, so set the
            # impact here (#889). A changed metric always includes itself and
            # transitive dependents via input_metrics. A changed semantic model
            # impacts every metric that draws on its measures.
            identifier = None
            if kind == "metric":
                impacted_metrics = _metrics_from_metric(current, name)
            elif kind == "semantic_model":
                sm = next((m for m in current.semantic_models if m.name == name), None)
                impacted_metrics = (
                    _metrics_from_measures(current, set(sm.measures)) if sm else []
                )
                # A model that states its own relation names the table it sits
                # on, so the change can be traced to it (#912). One reached
                # through `model_ref` is the project's to trace, not this.
                if sm is not None and sm.relation and not sm.model_ref:
                    matched = _matched_identifier(
                        sm, [d.identifier for d in current_datasets]
                    )
                    identifier = matched[0] if len(matched) == 1 else None
            else:
                impacted_metrics = []
            findings.append(
                DriftFinding.builtin(
                    axis="semantic",
                    code=DriftCode.DEFINITION_CHANGED,
                    identifier=identifier,
                    severity="low",
                    detail=(
                        f"the definition of {kind.replace('_', ' ')} '{name}' "
                        "changed since the baseline"
                    ),
                    # `path` omitted rather than null where the definition has no
                    # file; `kind` and `name` already identify it.
                    data={"kind": kind, "name": name}
                    | ({"path": path} if path else {}),
                    impacted_metrics=impacted_metrics,
                )
            )

    model_names = set(current_transform.models) if current_transform else set()
    dataset_ids = [d.identifier for d in current_datasets]
    columns_by_id = {
        d.identifier: {c.name for c in d.columns} for d in current_datasets
    }
    all_measures = {name for sm in current.semantic_models for name in sm.measures}
    all_metrics = {m.name for m in current.metrics}

    for sm in current.semantic_models:
        if (
            sm.model_ref
            and current_transform is not None
            and sm.model_ref not in model_names
        ):
            findings.append(
                DriftFinding.builtin(
                    axis="semantic",
                    code=DriftCode.DANGLING_REFERENCE,
                    severity="high",
                    detail=(
                        f"semantic model '{sm.name}' references model "
                        f"'{sm.model_ref}', which is not in the project"
                    ),
                    data={"semantic_model": sm.name, "missing_model": sm.model_ref},
                    impacted_metrics=_metrics_from_measures(current, set(sm.measures)),
                )
            )
            continue
        # A model whose semantic layer states its own physical relation
        # directly (#409: `relation`, populated by a format with no build
        # step between a semantic model and a warehouse relation) is matched
        # against the warehouse the same way `model_ref` is, once a model_ref
        # is absent to try first: the two name the same kind of thing to this
        # comparison, a physical relation this semantic model sits on.
        match_target = sm.model_ref or sm.relation
        matches = match_identifier(match_target, dataset_ids) if match_target else []
        if len(matches) != 1:
            continue  # not built (or ambiguous): nothing to check columns against
        available = columns_by_id[matches[0]]
        for role, mapping in (
            ("entity", sm.entities),
            ("dimension", sm.dimensions),
            ("measure", sm.measures),
        ):
            for name, column in mapping.items():
                if column is None or column in available:
                    continue
                impacted = (
                    set(sm.measures)
                    if role != "measure"
                    else {m for m, c in sm.measures.items() if c == column}
                )
                findings.append(
                    DriftFinding.builtin(
                        axis="semantic",
                        code=DriftCode.DANGLING_REFERENCE,
                        identifier=matches[0],
                        column=column,
                        severity="high",
                        detail=(
                            f"{role} '{name}' on semantic model '{sm.name}' "
                            f"references column '{column}', which is gone from "
                            f"{matches[0]}"
                        ),
                        data={"semantic_model": sm.name, "role": role, "name": name},
                        impacted_models=[sm.model_ref] if sm.model_ref else [],
                        impacted_metrics=_metrics_from_measures(current, impacted),
                    )
                )
        if not current.relationships_and_keys_captured:
            continue
        for columns in sm.keys:
            missing = [c for c in columns if c not in available]
            if not missing:
                continue
            findings.append(
                DriftFinding.builtin(
                    axis="semantic",
                    code=DriftCode.DANGLING_REFERENCE,
                    identifier=matches[0],
                    severity="high",
                    detail=(
                        f"a declared key on semantic model '{sm.name}' names "
                        f"column(s) {', '.join(missing)}, which "
                        f"{'is' if len(missing) == 1 else 'are'} gone from "
                        f"{matches[0]}"
                    ),
                    data={"semantic_model": sm.name, "role": "key", "columns": columns},
                )
            )

    if current.relationships_and_keys_captured:
        models_by_name = {sm.name: sm for sm in current.semantic_models}
        for rel in current.relationships:
            left = models_by_name.get(rel.model)
            right = models_by_name.get(rel.to_model)
            if left is None or right is None:
                missing_side = rel.model if left is None else rel.to_model
                findings.append(
                    DriftFinding.builtin(
                        axis="semantic",
                        code=DriftCode.BROKEN_RELATIONSHIP,
                        severity="high",
                        detail=(
                            f"relationship '{rel.name}' names '{missing_side}', "
                            "which is no longer a semantic model"
                        ),
                        data={
                            "relationship": rel.name,
                            "missing_model": missing_side,
                            "semantic_model": rel.model,
                        },
                    )
                )
                continue
            left_matches = _matched_identifier(left, dataset_ids)
            right_matches = _matched_identifier(right, dataset_ids)
            if len(left_matches) != 1 or len(right_matches) != 1:
                continue  # not built (or ambiguous): nothing to check columns against
            left_available = columns_by_id[left_matches[0]]
            right_available = columns_by_id[right_matches[0]]
            broken = [
                [frm, to]
                for frm, to in rel.column_pairs
                if frm not in left_available or to not in right_available
            ]
            if broken:
                findings.append(
                    DriftFinding.builtin(
                        axis="semantic",
                        code=DriftCode.BROKEN_RELATIONSHIP,
                        identifier=left_matches[0],
                        severity="high",
                        detail=(
                            f"relationship '{rel.name}' from '{rel.model}' to "
                            f"'{rel.to_model}' names column pair(s) that no "
                            f"longer resolve: {broken}"
                        ),
                        data={
                            "relationship": rel.name,
                            "missing_pairs": broken,
                            "semantic_model": rel.model,
                            "to_model": rel.to_model,
                        },
                    )
                )

    for metric in current.metrics:
        findings.extend(
            DriftFinding.builtin(
                axis="semantic",
                code=DriftCode.DANGLING_REFERENCE,
                severity="high",
                detail=(
                    f"metric '{metric.name}' references measure "
                    f"'{measure}', which no longer exists"
                ),
                data={"metric": metric.name, "missing_measure": measure},
                impacted_metrics=[metric.name],
            )
            for measure in metric.input_measures
            if measure not in all_measures
        )
        # A create_metric measure is addressable as a metric, so measures count
        # as valid metric references here.
        findings.extend(
            DriftFinding.builtin(
                axis="semantic",
                code=DriftCode.DANGLING_REFERENCE,
                severity="high",
                detail=(
                    f"metric '{metric.name}' references metric "
                    f"'{input_metric}', which no longer exists"
                ),
                data={"metric": metric.name, "missing_metric": input_metric},
                impacted_metrics=[metric.name],
            )
            for input_metric in metric.input_metrics
            if input_metric not in all_metrics | all_measures
        )
    return findings


def _provenance_change(
    baseline: SemanticLayer, current: SemanticLayer
) -> DriftFinding | None:
    """A change in the reader behind the fingerprint, reported as itself.

    A content hash is a hash of what one reader produced from a file, so a
    different vendor, a different vendor release, or a different model format
    version changes hashes nobody's edit changed. Reported once, ahead of the
    definition diff, so an upgrade reads as an upgrade rather than as every
    model in the layer redefined. Only fields both sides recorded are compared:
    a baseline pinned before they existed records none, and an unrecorded side
    is not a change.
    """

    def differs(field: str) -> tuple[str, str] | None:
        before, after = getattr(baseline, field), getattr(current, field)
        if before is None or after is None or before == after:
            return None
        return before, after

    vendor = differs("vendor")
    if vendor is not None:
        return DriftFinding.builtin(
            axis="semantic",
            code=DriftCode.SEMANTIC_VENDOR_CHANGED,
            severity="medium",
            detail=(
                f"the baseline's semantic layer was read as {vendor[0]} and the "
                f"current one as {vendor[1]}, so no definition was compared: "
                "the two name their definitions in different vocabularies. "
                "Re-run `maintain snapshot` once the move is the state you vouch "
                "for"
            ),
            data={"vendor_before": vendor[0], "vendor_after": vendor[1]},
        )
    changes = {
        field: change
        for field in ("vendor_release", "format_version")
        if (change := differs(field)) is not None
    }
    if not changes:
        return None
    described = "; ".join(
        f"{field.replace('_', ' ')} {before} -> {after}"
        for field, (before, after) in changes.items()
    )
    data: dict = {"vendor": current.vendor}
    for field, (before, after) in changes.items():
        data[f"{field}_before"] = before
        data[f"{field}_after"] = after
    return DriftFinding.builtin(
        axis="semantic",
        code=DriftCode.SEMANTIC_FORMAT_CHANGED,
        severity="medium",
        detail=(
            f"the {current.vendor or 'semantic'} layer was fingerprinted under a "
            f"different release or model format than the baseline ({described}), "
            "so definitions were not compared by content: an upgrade changes "
            "every hash without changing a definition. Added and removed "
            "definitions are still reported. Re-run `maintain snapshot` to "
            "baseline the upgraded format"
        ),
        data=data,
    )


def _definition_version_changes(
    baseline: SemanticLayer, current: SemanticLayer
) -> list[DriftFinding]:
    """Each definition file whose declared format version moved (#1259).

    Per file, and apart from the reader's provenance: one file re-saved in
    another version says nothing about the others, which are still compared by
    content. Only files both sides recorded are compared.
    """

    before, after = baseline.definition_versions, current.definition_versions
    if not before or not after:
        return []
    return [
        DriftFinding.builtin(
            axis="semantic",
            code=DriftCode.SEMANTIC_FORMAT_CHANGED,
            severity="medium",
            detail=(
                f"{path} declares {current.vendor or 'semantic'} format version "
                f"{after[path]}, and declared {before[path]} at the baseline"
                + (
                    f"; dex reads {current.format_version} only, so its "
                    "definitions are not read and show as removed"
                    if current.format_version and after[path] != current.format_version
                    else ""
                )
                + (
                    f". Restore `version: {before[path]}`, or upgrade dex to a "
                    "reader of that version, before re-running `maintain "
                    "snapshot`: a baseline taken now would accept a definition "
                    "dex does not read"
                    if current.format_version and after[path] != current.format_version
                    else ". Re-run `maintain snapshot` once the move is the state "
                    "you vouch for"
                )
            ),
            data={
                "vendor": current.vendor,
                "path": path,
                "format_version_before": before[path],
                "format_version_after": after[path],
            },
        )
        for path in sorted(before.keys() & after.keys())
        if before[path] != after[path]
    ]


class CardinalityCheck(NamedTuple):
    identifier: str
    column: str
    dimension: str
    semantic_model: str
    baseline_distinct: int
    baseline_exact: bool


def cardinality_plan(
    current_semantic: SemanticLayer | None,
    snap: Snapshot,
    scope: set[str] | None = None,
) -> list[CardinalityCheck]:
    """Which categorical dimension columns have a cardinality baseline to diff:
    the current semantic definitions intersected with the snapshot's distinct
    counts. Only counts are ever compared; no dimension value is read. A
    semantic model is matched to its table by whichever of ``model_ref`` and
    ``relation`` it states, so a layer that sits straight on warehouse
    relations (SLayer, Cube) is checked as well as a dbt one.

    ``scope`` (lowered name tokens) filters *before* estimation/execution, so a
    narrowed scan is priced and billed for less, not just reported as less: a
    check matches when its identifier, bare table name, column, dimension, or
    semantic model name is in scope -- the same vocabulary ``_semantic_scope``
    already matches findings against, since a semantic finding hangs off a
    definition name as often as a physical object.
    """

    checks: list[CardinalityCheck] = []
    if current_semantic is None:
        return checks
    snap_by_id = {d.identifier: d for d in snap.warehouse.datasets}
    identifiers = list(snap_by_id)
    for sm in current_semantic.semantic_models:
        # A layer with no build step names its relation directly (#409), and
        # its dimensions widen underneath its metrics just the same (#912).
        matches = _matched_identifier(sm, identifiers)
        if len(matches) != 1:
            continue
        identifier = matches[0]
        columns = {c.name: c for c in snap_by_id[identifier].columns}
        for dimension, column in sm.categorical_dimensions.items():
            profile = columns.get(column)
            if profile is None or profile.distinct_count is None:
                continue
            if scope is not None and not _cardinality_in_scope(
                identifier, column, dimension, sm.name, scope
            ):
                continue
            checks.append(
                CardinalityCheck(
                    identifier=identifier,
                    column=column,
                    dimension=dimension,
                    semantic_model=sm.name,
                    baseline_distinct=profile.distinct_count,
                    baseline_exact=profile.distinct_count_exact,
                )
            )
    return checks


def _cardinality_in_scope(
    identifier: str, column: str, dimension: str, semantic_model: str, scope: set[str]
) -> bool:
    candidates = {
        identifier.lower(),
        identifier.rsplit(".", 1)[-1].lower(),
        column.lower(),
        dimension.lower(),
        semantic_model.lower(),
    }
    return bool(candidates & scope)


def cardinality_estimate(
    adapter: Adapter,
    checks: list[CardinalityCheck],
    batched: dict[str, ProbeNeeds] | None = None,
) -> tuple[float, dict[str, float]]:
    """Free dry-run pricing of the dimension-cardinality scan. A table in
    ``batched`` (see :func:`batched_probes`) is priced by
    :func:`grain_estimate` as part of its one statement, so it is left out."""

    query_estimate = getattr(adapter, "query_estimate", None)
    if query_estimate is None or not checks:
        return 0.0, {}
    per_table: dict[str, float] = {}
    for identifier, columns in _checks_by_table(checks).items():
        if batched and identifier in batched:
            continue
        per_table[identifier] = query_estimate(
            _distinct_count_sql(identifier, columns, adapter.dialect)
        )
    return sum(per_table.values()), per_table


def cardinality_drift(
    adapter: Adapter,
    checks: list[CardinalityCheck],
    current_semantic: SemanticLayer | None,
    probes: dict[str, TableProbe] | None = None,
) -> list[DriftFinding]:
    """The billed half of the semantic axis: exact distinct counts on the
    categorical dimension columns versus the baseline. A moved count means the
    dimension widened or narrowed underneath its metrics; naming the new value
    is deliberately left to a firewalled `explore query` if the user asks.

    ``probes`` is what ``maintain check`` already measured in each table's one
    batched statement (see :func:`batched_probes`), read in place of a
    separate distinct count where present."""

    findings: list[DriftFinding] = []
    if not checks:
        return findings
    semantic = current_semantic or SemanticLayer()
    models_by_name = {sm.name: sm for sm in semantic.semantic_models}

    for identifier, columns in _live_cardinality_columns(adapter, checks).items():
        live = [
            check
            for check in checks
            if check.identifier == identifier and check.column in columns
        ]
        probe = (probes or {}).get(identifier)
        counts = (
            probe.distinct
            if probe is not None
            else adapter.exact_distinct_counts(identifier, columns)
        )
        for check in live:
            after = counts.get(check.column)
            if after is None or after == check.baseline_distinct:
                continue
            # An approximate baseline wobbling within its sketch error is noise:
            # the current count is exact, but the historical one was not, so a
            # small delta is indistinguishable from HLL variance and would be a
            # phantom finding. A delta beyond the band still fires (its direction
            # and rough size are real), keeping the ~ marker and exact: false.
            if not check.baseline_exact:
                # The band scales with the baseline (the sketch's error is
                # relative), with no floor: at a handful of distinct values it is
                # zero, so a genuine new category still fires; at thousands it is
                # tens, absorbing HLL wobble.
                band = round(_APPROX_CARDINALITY_TOLERANCE * check.baseline_distinct)
                if abs(after - check.baseline_distinct) <= band:
                    continue
            marker = "" if check.baseline_exact else "~"
            direction = "widened" if after > check.baseline_distinct else "narrowed"
            sm = models_by_name.get(check.semantic_model)
            findings.append(
                DriftFinding.builtin(
                    axis="semantic",
                    code=DriftCode.DIMENSION_CARDINALITY_CHANGED,
                    identifier=identifier,
                    column=check.column,
                    severity="medium",
                    detail=(
                        f"dimension '{check.dimension}' on semantic model "
                        f"'{check.semantic_model}' {direction}: "
                        f"{marker}{check.baseline_distinct} -> {after} distinct "
                        f"values in {identifier}.{check.column}"
                    ),
                    exact=check.baseline_exact,
                    data={
                        "distinct_before": check.baseline_distinct,
                        "distinct_after": after,
                        "dimension": check.dimension,
                        "semantic_model": check.semantic_model,
                    },
                    impacted_models=[sm.model_ref] if sm and sm.model_ref else [],
                    impacted_metrics=_metrics_from_measures(
                        semantic, set(sm.measures) if sm else set()
                    ),
                )
            )
    return findings


def annotate_impacts(findings: list[DriftFinding], snap: Snapshot) -> None:
    """Trace warehouse-level findings to the models and metrics they land on.

    Impact flows source -> model (via recorded ``source()`` calls, closed over
    ``ref()`` dependents) and model -> semantic model -> metric (via the
    snapshot's semantic references). Column-level findings impact a semantic
    model only when it references that column; table-level findings impact
    every definition on the table.
    """

    transform = snap.transform_layer
    semantic = snap.semantic_layer
    if transform is None:
        return
    by_table = _models_by_table(transform)

    for finding in findings:
        if finding.identifier is None or finding.code == "dangling_source":
            continue
        table = finding.identifier.rsplit(".", 1)[-1].lower()
        models = sorted(by_table.get(table, set()))
        finding.impacted_models = models
        if semantic is None or not models:
            continue
        model_set = set(models)
        impacted_measures: set[str] = set()
        for sm in semantic.semantic_models:
            if sm.model_ref not in model_set:
                continue
            if finding.column is None or finding.column in sm.structural_columns():
                # A table-level change, or a hit on an entity/dimension column,
                # puts the whole semantic model (so all its measures) at risk.
                impacted_measures.update(sm.measures)
            else:
                impacted_measures.update(
                    name
                    for name, column in sm.measures.items()
                    if column == finding.column
                )
        finding.impacted_metrics = _metrics_from_measures(semantic, impacted_measures)


def rank_findings(findings: list[DriftFinding]) -> list[DriftFinding]:
    """Blast-radius order: severity first, then how much of the project a
    finding touches, then a stable name order so reports diff cleanly.

    Every report passes through here, so this is also where no two of its
    findings are left sharing a ``finding_id`` (#2046)."""

    return sorted(
        finding_identity.distinct(findings),
        key=lambda f: (
            _SEVERITY_ORDER.get(f.severity, len(_SEVERITY_ORDER)),
            -(len(f.impacted_models) + len(f.impacted_metrics)),
            f.axis,
            f.identifier or "",
            f.column or "",
        ),
    )


# --- helpers -----------------------------------------------------------------


def _live_cardinality_columns(
    adapter: Adapter, checks: list[CardinalityCheck]
) -> dict[str, list[str]]:
    """Per table that still exists, the checked columns it still has, sorted:
    exactly what :func:`cardinality_drift` counts. A vanished table or column
    is the schema axis's story."""

    if not checks:
        return {}
    current = {meta.identifier for meta in adapter.list_objects()}
    live: dict[str, list[str]] = {}
    for identifier in _checks_by_table(checks):
        if identifier not in current:
            continue
        _meta, live_columns = adapter.table_metadata(identifier)
        live_names = {c.name for c in live_columns}
        live[identifier] = sorted(
            {
                check.column
                for check in checks
                if check.identifier == identifier and check.column in live_names
            }
        )
    return live


def _checks_by_table(checks: list[CardinalityCheck]) -> dict[str, list[str]]:
    grouped: dict[str, list[str]] = {}
    for check in checks:
        columns = grouped.setdefault(check.identifier, [])
        if check.column not in columns:
            columns.append(check.column)
    return grouped


def _distinct_count_sql(identifier: str, columns: list[str], dialect: str) -> str:
    """The estimation stand-in for ``adapter.exact_distinct_counts``: the same
    columns over the same table, so a dry-run prices what the confirmed run
    scans. Never executed by dex; only dry-run."""

    def quote(name: str) -> str:
        return '"' + name.replace('"', '""') + '"'

    table = ".".join(quote(part) for part in identifier.split("."))
    selects = ", ".join(
        f"COUNT(DISTINCT {quote(column)}) AS d_{i}" for i, column in enumerate(columns)
    )
    sql = f"SELECT {selects} FROM {table}"  # noqa: S608
    if dialect == "duckdb":
        return sql
    import sqlglot

    return sqlglot.transpile(sql, read="duckdb", write=dialect)[0]


def _distinct_combination_stand_in(
    identifier: str, combinations: list[list[str]], dialect: str
) -> str:
    """The estimation stand-in for ``adapter.distinct_combination_counts``:
    the same combinations over the same table, so a dry-run prices what the
    confirmed run scans. Never executed by dex; only dry-run."""

    def quote(name: str) -> str:
        return '"' + name.replace('"', '""') + '"'

    table = ".".join(quote(part) for part in identifier.split("."))
    sql = distinct_combination_sql(table, combinations, quote)
    if dialect == "duckdb":
        return sql
    import sqlglot

    return sqlglot.transpile(sql, read="duckdb", write=dialect)[0]


def _built_tables(transform: TransformLayer | None) -> set[str]:
    """Table names (lowered) the live project builds: its models only.

    Unlike :func:`_backed_tables` this leaves out declared ``source()`` tables,
    so a new table a ``sources:`` block already names is still reported."""

    if transform is None:
        return set()
    return {model.lower() for model in transform.models}


def _built_by_project(identifier: str, built: set[str]) -> bool:
    return identifier.rsplit(".", 1)[-1].lower() in built


def built_relation_warnings(
    current: list[Dataset],
    snap: Snapshot,
    scope: set[str] | None = None,
    current_transform: TransformLayer | None = None,
) -> list[str]:
    """Name the new relations :func:`schema_drift` did not report as drift.

    On DuckDB the dev target is the source file, so ``transform build --target
    dev`` writes the project's own models into the warehouse dex reads. Those
    are not new source tables. Skipping them silently would read as a clean
    sweep, so the count is named."""

    built = _built_tables(current_transform)
    if not built:
        return []
    baseline_ids = {d.identifier for d in snap.warehouse.datasets}
    skipped = sum(
        1
        for d in current
        if d.identifier not in baseline_ids
        and (scope is None or d.identifier in scope)
        and _built_by_project(d.identifier, built)
    )
    if not skipped:
        return []
    return [
        f"{skipped} relation(s) built by this project were not reported as "
        "source drift (table_added)"
    ]


def _backed_tables(transform: TransformLayer | None) -> set[str]:
    """Table-name suffixes (lowered) this transform layer claims: a model's
    own name (it *is* the relation), or a declared ``source()`` table. Reads
    ``.sources`` directly rather than going through ``_models_by_table``'s
    regex-derived ``model_sources``, so a declared source with no model
    currently calling ``source()`` on it still counts as known to the
    project (the same data ``dangling_source`` already reads)."""

    if transform is None:
        return set()
    names = {model.lower() for model in transform.models}
    names.update(source.table.lower() for source in transform.sources)
    return names


def _models_by_table(transform: TransformLayer) -> dict[str, set[str]]:
    """Warehouse table name (lowered) -> every model built on it.

    A model is on a table when it sources it, when it *is* it (the built
    relation carries the model's name), or when it refs a model that is,
    transitively.
    """

    dependents: dict[str, set[str]] = {}
    for model, refs in transform.model_refs.items():
        for ref in refs:
            dependents.setdefault(ref, set()).add(model)

    def closure(seed: set[str]) -> set[str]:
        seen = set(seed)
        stack = list(seed)
        while stack:
            model = stack.pop()
            for dependent in dependents.get(model, ()):
                if dependent not in seen:
                    seen.add(dependent)
                    stack.append(dependent)
        return seen

    by_table: dict[str, set[str]] = {}
    for model, sources in transform.model_sources.items():
        for source in sources:
            table = source.split(".", 1)[1].lower()
            by_table.setdefault(table, set()).add(model)
    for model in transform.models:
        by_table.setdefault(model.lower(), set()).add(model)
    return {table: closure(models) for table, models in by_table.items()}


def _metrics_from_metric(semantic, seed: str) -> list[str]:
    """The changed metric plus metrics that transitively depend on it via
    ``input_metrics`` (ratio / derived). Always includes ``seed`` even when
    the layer no longer lists that metric by name as a separate object."""

    impacted = {seed}
    grew = True
    while grew:
        grew = False
        for metric in semantic.metrics:
            if metric.name not in impacted and set(metric.input_metrics) & impacted:
                impacted.add(metric.name)
                grew = True
    return sorted(impacted)


def _metrics_from_measures(semantic, measures: set[str]) -> list[str]:
    """Metrics drawing on the given measures, closed over metric-on-metric
    references (ratio and derived metrics)."""

    if not measures:
        return []
    impacted = {
        metric.name
        for metric in semantic.metrics
        if set(metric.input_measures) & measures
    }
    grew = True
    while grew:
        grew = False
        for metric in semantic.metrics:
            if metric.name not in impacted and set(metric.input_metrics) & impacted:
                impacted.add(metric.name)
                grew = True
    return sorted(impacted)
