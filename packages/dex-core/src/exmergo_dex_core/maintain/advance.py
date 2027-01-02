"""Advancing part of the baseline and carrying the rest forward (#2049).

A host that merges the repair of one finding needs the baseline to accept that
change and nothing else. The baseline is made of parts: a warehouse relation (its
columns, counts, keys, and the joins that start from it), a model with its
declaration, a semantic definition with its declaration, a ``defs.yaml`` file. A
part advances whole, so each has one time it was pinned at, and every other part is
the earlier baseline's, untouched.

Which findings an advance accepts is measured rather than assumed: the detectors run
against the earlier baseline and the new one, and a finding only the earlier one
reports was accepted (:func:`accepted_free`). What only a scan can detect is read off
the two baselines' own measurements (:func:`accepted_scanned`).
"""

from __future__ import annotations

from collections.abc import Collection, Iterable, Sequence
from dataclasses import dataclass, field
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any, Literal

from pydantic import BaseModel, Field

from ..cache import Dataset, Relationship
from ..errors import RequestError
from . import drift as drift_mod
from . import shape_drift as shape_mod
from . import stale_profiles as stale_mod
from .drift import DriftFinding
from .drift_codes import DriftCode
from .snapshot import (
    OrchestrationLayer,
    SemanticLayer,
    Snapshot,
    TransformLayer,
    WarehouseBaseline,
    without_values,
)

if TYPE_CHECKING:
    from ..cache import DexCache

#: How many carried-forward relations a payload names before counting the rest.
CARRIED_LIST_CAP = 25
#: How many findings a refusal names before counting the rest.
_MAX_NAMED = 10

PartKind = Literal[
    "relation",
    "model",
    "definition",
    "metric_limit",
    "orchestration_definition",
    "source",
    "payload_path",
]
StillReason = Literal[
    "not_measured_against_baseline", "whole_layer", "evidence_not_refreshed"
]

#: Findings that compare a warehouse relation with its baseline entry.
_RELATION_CODES = frozenset(
    {
        DriftCode.TABLE_ADDED,
        DriftCode.TABLE_DROPPED,
        DriftCode.ORPHAN_RELATION,
        DriftCode.COLUMN_ADDED,
        DriftCode.COLUMN_DROPPED,
        DriftCode.POSSIBLE_RENAME,
        DriftCode.COLUMN_RETYPED,
        DriftCode.NULLABILITY_CHANGED,
        DriftCode.ROW_COUNT_CHANGED,
        DriftCode.DECLARED_DEPENDENCY_DROPPED,
        DriftCode.KEY_LOST_UNIQUENESS,
        DriftCode.JOIN_ORPHANS_INCREASED,
        DriftCode.DIMENSION_CARDINALITY_CHANGED,
    }
)
#: Those of them only a scan detects, judged from what the baselines measured.
_SCANNED_CODES = frozenset(
    {
        DriftCode.KEY_LOST_UNIQUENESS,
        DriftCode.JOIN_ORPHANS_INCREASED,
        DriftCode.DIMENSION_CARDINALITY_CHANGED,
    }
)
_MODEL_CODES = frozenset(
    {DriftCode.MODEL_ADDED, DriftCode.MODEL_REMOVED, DriftCode.MODEL_CHANGED}
)
_DECLARATION_CODES = frozenset(
    {
        DriftCode.DECLARATION_ADDED,
        DriftCode.DECLARATION_REMOVED,
        DriftCode.DECLARATION_CHANGED,
    }
)
_DEFINITION_CODES = frozenset(
    {
        DriftCode.DEFINITION_ADDED,
        DriftCode.DEFINITION_REMOVED,
        DriftCode.DEFINITION_CHANGED,
        DriftCode.COMPILED_ONLY_CHANGED,
    }
)
_WHOLE_LAYER_CODES = frozenset(
    {DriftCode.SEMANTIC_VENDOR_CHANGED, DriftCode.SEMANTIC_FORMAT_CHANGED}
)

#: Where each kind of semantic definition is held in the layer.
_DEFINITION_LISTS = {
    "semantic_model": "semantic_models",
    "metric": "metrics",
    "relationship": "relationships",
    "compiled_only": "opaque_definitions",
}


class AdvancedPart(BaseModel):
    """One part of the baseline this snapshot moved forward."""

    kind: PartKind
    name: str
    #: ``removed`` where the part is gone and the baseline now holds none.
    state: Literal["pinned", "removed"]
    #: When the state pinned was measured (:meth:`.Snapshot.pinned_at`).
    pinned_at: str


class CarriedRelation(BaseModel):
    """One relation whose baseline entry was left as it was."""

    relation: str
    pinned_at: str
    #: Findings on it the drift report still holds.
    open_findings: int = 0


class StillReported(BaseModel):
    """A finding on an advanced part that the next check reports again."""

    finding_id: str
    code: str
    reason: StillReason


class Advance(BaseModel):
    """What a partial snapshot moved forward, and what it left.

    ``findings_kept`` counts the findings still in the drift report, or is ``None``
    where there was no report measured against the earlier baseline to keep.
    """

    advanced: list[AdvancedPart] = Field(default_factory=list)
    carried_forward: list[CarriedRelation] = Field(default_factory=list)
    accepted_findings: list[str] = Field(default_factory=list)
    still_reported: list[StillReported] = Field(default_factory=list)
    findings_kept: int | None = None

    def data(self) -> dict[str, Any]:
        """The payload, its relation list capped; those with open findings come
        first, so what is cut is what nothing is outstanding on."""

        shown = self.carried_forward[:CARRIED_LIST_CAP]
        return {
            "advanced": [part.model_dump(mode="json") for part in self.advanced],
            "carried_forward": {
                "relation_count": len(self.carried_forward),
                "relations": [entry.model_dump(mode="json") for entry in shown],
                "elided": len(self.carried_forward) - len(shown),
            },
            "accepted_findings": self.accepted_findings,
            "still_reported": [f.model_dump(mode="json") for f in self.still_reported],
            "findings_kept": self.findings_kept,
        }


@dataclass
class Parts:
    """The parts of the baseline a selection names."""

    relations: set[str] = field(default_factory=set)
    models: set[str] = field(default_factory=set)
    definitions: set[tuple[str, str]] = field(default_factory=set)
    #: Metrics whose declared limit alone advances (#2216), by metric name.
    metric_limits: set[str] = field(default_factory=set)
    files: set[str] = field(default_factory=set)
    #: Sources whose raw log declaration advances (#2112), by ``source.table``.
    sources: set[str] = field(default_factory=set)
    #: Paths of a watched JSON column (#2111), as (relation, column, path).
    paths: set[tuple[str, str, str]] = field(default_factory=set)
    #: The relations were named rather than reached through a finding, so the paths of
    #: their watched columns are held with them.
    whole: bool = False

    def holds(self, finding: DriftFinding) -> bool:
        part = part_of(finding)
        if part is None:
            return False
        kind, name = part
        held: dict[PartKind, set[Any]] = {
            "relation": self.relations,
            "model": self.models,
            "definition": self.definitions,
            "metric_limit": self.metric_limits,
            "orchestration_definition": self.files,
            "source": self.sources,
            "payload_path": self.paths,
        }
        if kind == "payload_path" and self.whole:
            return name[0] in self.relations
        return name in held[kind]

    def add(self, finding: DriftFinding) -> None:
        part = part_of(finding)
        if part is None:
            return
        kind, name = part
        if kind == "definition":
            self.definitions.add(name)
        elif kind == "metric_limit":
            self.metric_limits.add(name)
        elif kind == "relation":
            self.relations.add(name)
        elif kind == "model":
            self.models.add(name)
        elif kind == "source":
            self.sources.add(name)
        elif kind == "payload_path":
            self.paths.add(name)
        else:
            self.files.add(name)


def part_of(finding: DriftFinding) -> tuple[PartKind, Any] | None:
    """The part of the baseline ``finding`` is measured against, or ``None`` where
    it compares the project or the data with something else, or is about a whole
    layer."""

    code = finding.code
    if code in _RELATION_CODES and finding.identifier:
        return "relation", finding.identifier
    if code in _MODEL_CODES and finding.identifier:
        return "model", finding.identifier
    if code in _DECLARATION_CODES and finding.identifier:
        if (
            finding.data.get("kind") == "metric"
            and finding.data.get("field") == "limit"
        ):
            return "metric_limit", finding.identifier
        if finding.data.get("layer") == "semantic":
            return "definition", ("semantic_model", finding.identifier)
        if finding.data.get("layer") == "source":
            return "source", finding.identifier
        return "model", finding.identifier
    if code in _DEFINITION_CODES:
        kind, name = finding.data.get("kind"), finding.data.get("name")
        if kind in _DEFINITION_LISTS and isinstance(name, str):
            return "definition", (kind, name)
    if code == DriftCode.ORCHESTRATION_DEFINITION_CHANGED and finding.identifier:
        return "orchestration_definition", finding.identifier
    if code in shape_mod.CODES and finding.identifier and finding.column:
        return "payload_path", (
            finding.identifier,
            finding.column,
            str(finding.data.get("path")),
        )
    return None


def still_reason(finding: DriftFinding, layer_comparable: bool) -> StillReason:
    """Why ``finding`` outlives an advance of the part it is on."""

    part = part_of(finding)
    if finding.code in _WHOLE_LAYER_CODES or (
        part is not None and part[0] == "definition" and not layer_comparable
    ):
        return "whole_layer"
    if part is None:
        return "not_measured_against_baseline"
    return "evidence_not_refreshed"


# --- the state to pin ---------------------------------------------------------------


def current_entry(
    identifier: str,
    live: Dataset | None,
    cached: Dataset | None,
    held: Dataset | None,
    *,
    builds: dict[str, str] | None,
    connector: str | None,
    check: stale_mod.ProfileCheck,
    lost: Collection[frozenset[str]] = (),
) -> Dataset | None:
    """``identifier`` as the baseline should now hold it, or ``None`` when it is gone.

    The newest profile of it, from the cache or the earlier baseline, held to the
    relation's metadata as a whole snapshot holds one (:func:`~.stale_profiles.
    check_pinned`): columns that moved leave the metadata alone. Row and byte counts
    are always the metadata's, since a changed count is itself what may be accepted.

    What the profile does not settle about a key or a distinct count stays as the
    earlier baseline had it, so the next scan still holds the relation to it. ``lost``
    are the keys the drift report holds as lost, which a newer profile without them
    confirms.
    """

    if live is None:
        return None
    profiles = [d for d in (cached, held) if d is not None and d.columns]
    if not profiles:
        return live.model_copy(deep=True)
    # On a tie the cache's: it is what a whole snapshot would pin.
    profile = max(
        profiles, key=lambda d: (d.profiled_at is not None, _time(d.profiled_at))
    )
    shown = without_values(live) if profile.values_withheld else live
    adapter = SimpleNamespace(table_metadata=lambda _identifier: (shown, shown.columns))
    [entry] = stale_mod.check_pinned(
        [profile], adapter=adapter, builds=builds, connector=connector, check=check
    )
    counts = {
        name: value
        for name in ("row_count", "byte_size")
        if (value := getattr(live, name)) is not None
    }
    entry = entry.model_copy(update=counts, deep=True)
    if held is None or (profile is held and entry.columns == held.columns):
        return entry
    return _keep_unsettled(entry, held, lost if entry.profiled_at else ())


def _keep_unsettled(
    entry: Dataset, held: Dataset, lost: Collection[frozenset[str]]
) -> Dataset:
    """``entry`` with the expectations of ``held`` nothing newer has settled."""

    before = {c.name: c for c in held.columns}
    if entry.profiled_at is None:
        # Pinned from metadata, which measured no column.
        for column in entry.columns:
            was = before.get(column.name)
            if was is not None and drift_mod._same_type(
                was.data_type, column.data_type
            ):
                column.distinct_count = was.distinct_count
                column.distinct_count_exact = was.distinct_count_exact
                column.is_unique = was.is_unique
    unique = {c.name: c.is_unique for c in entry.columns}
    known = {frozenset(key) for key in entry.candidate_keys}

    def stands(key: Sequence[str]) -> bool:
        return (
            set(key) <= unique.keys()
            and frozenset(key) not in lost
            and not (len(key) == 1 and unique[key[0]] is False)
        )

    entry.candidate_keys += [
        list(key)
        for key in held.candidate_keys
        if frozenset(key) not in known and stands(key)
    ]
    if entry.grain is None and held.grain and stands(held.grain):
        entry.grain = list(held.grain)
    return entry


def _time(text: str | None) -> float:
    parsed = stale_mod._parse_time(text)
    return parsed.timestamp() if parsed is not None else 0.0


def advance_warehouse(
    before: WarehouseBaseline,
    relations: Collection[str],
    entries: dict[str, Dataset | None],
    cache: DexCache | None,
) -> WarehouseBaseline:
    """``before`` with each of ``relations`` as ``entries`` has it."""

    datasets = [
        entries[d.identifier] if d.identifier in relations else d
        for d in before.datasets
    ]
    known = {d.identifier for d in before.datasets}
    datasets += [entries[i] for i in sorted(relations) if i not in known]
    kept = [d for d in datasets if d is not None]
    return before.model_copy(
        update={
            "datasets": kept,
            "relationships": _joins(before.relationships, relations, kept, cache),
            "values_withheld": before.values_withheld
            and all(d.values_withheld for d in kept),
        }
    )


def _joins(
    before: Sequence[Relationship],
    relations: Collection[str],
    datasets: list[Dataset],
    cache: DexCache | None,
) -> list[Relationship]:
    """The baseline's joins once ``relations`` advanced.

    A join belongs to the relation it starts from, where its orphans are reported,
    so one that only ends at an advanced relation keeps its measurement. An
    unmeasured cached join never replaces a measured one. A join whose advanced end
    is gone, or lost the column it reads, goes with it.
    """

    cached = {
        drift_mod._join_key(rel): rel
        for rel in (cache.relationships if cache is not None else [])
        if rel.from_dataset in relations
    }
    joins: list[Relationship] = []
    for rel in before:
        fresh = cached.pop(drift_mod._join_key(rel), None)
        if fresh is not None and fresh.orphan_fraction is not None:
            joins.append(fresh.model_copy(deep=True))
        else:
            joins.append(rel)
    present = {d.identifier for d in datasets}
    joins += [
        rel.model_copy(deep=True)
        for rel in cached.values()
        if {rel.from_dataset, rel.to_dataset} <= present
    ]
    columns = {
        d.identifier: {c.name for c in d.columns}
        for d in datasets
        if d.identifier in relations
    }

    def stands(rel: Relationship) -> bool:
        return all(
            end not in relations or set(names) <= columns.get(end, set())
            for end, names in (
                (rel.from_dataset, rel.from_columns),
                (rel.to_dataset, rel.to_columns),
            )
        )

    return [rel for rel in joins if stands(rel)]


# --- the project's layers -------------------------------------------------------------


def _with_key(held: dict[str, Any], fresh: dict[str, Any], key: str) -> dict[str, Any]:
    """``held`` with ``key`` as ``fresh`` has it, or without it."""

    out = dict(held)
    out.pop(key, None)
    if key in fresh:
        out[key] = fresh[key]
    return out


def advance_models(
    before: TransformLayer | None,
    current: TransformLayer | None,
    names: Collection[str],
    sources: Collection[str] = (),
) -> TransformLayer | None:
    """``before`` with each named model, and its declaration, as ``current`` has it,
    and each named source's raw log declaration.

    Only the file that builds the model moves with it. A YAML file's own hash is left
    as it was: no axis reads one, and the file can declare models that did not advance.
    """

    if before is None or current is None or not (names or sources):
        return before
    layer = before.model_copy(deep=True)
    if (
        layer.source_declarations is not None
        and current.source_declarations is not None
    ):
        for label in sorted(sources):
            layer.source_declarations = _with_key(
                layer.source_declarations, current.source_declarations, label
            )
    for name in sorted(names):
        layer.models = [m for m in layer.models if m != name]
        if name in current.models:
            layer.models = sorted([*layer.models, name])
        old_path = layer.model_paths.get(name)
        if old_path is not None:
            layer.files.pop(old_path, None)
        path = current.model_paths.get(name)
        if path is not None and path in current.files:
            layer.files[path] = current.files[path]
        for attribute in ("model_paths", "model_sources", "model_refs"):
            setattr(
                layer,
                attribute,
                _with_key(getattr(layer, attribute), getattr(current, attribute), name),
            )
        if layer.declarations is not None and current.declarations is not None:
            layer.declarations = _with_key(
                layer.declarations, current.declarations, name
            )
        if layer.versions is not None and current.versions is not None:
            kept = {v for v in layer.versions if v != name}
            layer.versions = sorted(kept | ({name} & set(current.versions)))
    return layer


def release_orphans(
    before: TransformLayer | None,
    current: TransformLayer | None,
    relations: Iterable[str],
) -> TransformLayer | None:
    """``before`` without the models and sources that backed ``relations`` and that
    the project no longer has: what an ``orphan_relation`` is measured against."""

    if before is None or current is None:
        return before
    backed = drift_mod._backed_tables(current)
    tables = {i.rsplit(".", 1)[-1].lower() for i in relations} - backed
    gone = {m for m in before.models if m.lower() in tables}
    layer = advance_models(before, current, gone) or before
    if not any(s.table.lower() in tables for s in layer.sources):
        return layer
    return layer.model_copy(
        update={"sources": [s for s in layer.sources if s.table.lower() not in tables]}
    )


def layers_comparable(
    before: SemanticLayer | None, current: SemanticLayer | None
) -> bool:
    """Whether one definition of the two layers can stand beside the other's: a
    change of vendor or format moves every hash, so only a whole layer can move."""

    return (
        before is None
        or current is None
        or drift_mod._provenance_change(before, current) is None
    )


def advance_definitions(
    before: SemanticLayer | None,
    current: SemanticLayer | None,
    names: Collection[tuple[str, str]],
    metric_limits: Collection[str] = (),
) -> SemanticLayer | None:
    """``before`` with each named definition, and its declaration, as ``current``
    has it.

    A metric named in ``metric_limits`` advances its declared limit alone
    (#2216): the baseline takes the current annotations and the content hash
    they move, and keeps its own definition hash, so a definition that moved
    with the limit is still reported and every other finding on the metric
    stands."""

    if (
        current is None
        or not (names or metric_limits)
        or not layers_comparable(before, current)
    ):
        return before
    empty: dict[str, Any] = {name: [] for name in _DEFINITION_LISTS.values()}
    if current.declarations is not None:
        empty["declarations"] = {}
    layer = (before or current.model_copy(update=empty)).model_copy(deep=True)
    for kind, name in sorted(names):
        attribute = _DEFINITION_LISTS[kind]
        fresh = [d for d in getattr(current, attribute) if d.name == name]
        held = getattr(layer, attribute)
        at = next((i for i, d in enumerate(held) if d.name == name), len(held))
        rest = [d for d in held if d.name != name]
        setattr(layer, attribute, [*rest[:at], *fresh, *rest[at:]])
        if (
            kind == "semantic_model"
            and layer.declarations is not None
            and current.declarations is not None
        ):
            layer.declarations = _with_key(
                layer.declarations, current.declarations, name
            )
    for name in sorted(metric_limits):
        fresh = next((m for m in current.metrics if m.name == name), None)
        held = next((m for m in layer.metrics if m.name == name), None)
        if fresh is None or held is None:
            continue
        held.annotations = fresh.model_copy(deep=True).annotations
        held.content_sha256 = fresh.content_sha256
    return layer


def advance_files(
    before: OrchestrationLayer | None,
    current: OrchestrationLayer | None,
    paths: Collection[str],
) -> OrchestrationLayer | None:
    """``before`` with each named ``defs.yaml`` as ``current`` has it."""

    if before is None or current is None or not paths:
        return before
    layer = before.model_copy(deep=True)
    for path in paths:
        layer.definitions = _with_key(layer.definitions, current.definitions, path)
    layer.definitions = dict(sorted(layer.definitions.items()))
    return layer


# --- what the advance accepted --------------------------------------------------------


def accepted_free(
    before: Iterable[DriftFinding], after: Iterable[DriftFinding]
) -> dict[str, DriftFinding]:
    """The findings the free detectors make against the earlier baseline and no
    longer make against the new one."""

    left = {f.finding_id for f in after}
    return {f.finding_id: f for f in before if f.finding_id not in left}


def _measured_keys(dataset: Dataset) -> list[list[str]]:
    """The keys the grain axis holds ``dataset`` to, as :func:`~.drift.grain_plan`
    reads them."""

    refuted = {c.name for c in dataset.columns if c.is_unique is False}
    keys = [list(k) for k in dataset.candidate_keys]
    grain = list(dataset.grain or [])
    if len(grain) == 1 and grain[0] not in refuted and grain not in keys:
        keys.append(grain)
    return keys


def accepted_scanned(
    before: Snapshot,
    after: Snapshot,
    relations: Collection[str],
    semantic: SemanticLayer | None,
    reported: Iterable[DriftFinding],
) -> dict[str, DriftFinding]:
    """The findings only a scan makes that the new baseline no longer supports.

    Two sources. A reported finding whose key, join or count the new entry no longer
    holds to the old value. And a loss the newer profile measured itself, which no
    report holds yet: built as the detector builds it, so it carries the same id.
    """

    old = {d.identifier: d for d in before.warehouse.datasets}
    new = {d.identifier: d for d in after.warehouse.datasets}
    old_joins = {drift_mod._join_key(r): r for r in before.warehouse.relationships}
    new_joins = {drift_mod._join_key(r): r for r in after.warehouse.relationships}
    old_counts = {
        (c.semantic_model, c.dimension): c
        for c in drift_mod.cardinality_plan(semantic, before)
    }
    new_counts = {
        (c.semantic_model, c.dimension): c
        for c in drift_mod.cardinality_plan(semantic, after)
    }
    accepted: dict[str, DriftFinding] = {}

    def lost(finding: DriftFinding) -> bool:
        entry = new.get(finding.identifier or "")
        data = finding.data
        if finding.code == DriftCode.KEY_LOST_UNIQUENESS:
            key = data.get("columns") or [finding.column]
            return entry is None or not any(
                sorted(k) == sorted(key) for k in _measured_keys(entry)
            )
        if finding.code == DriftCode.JOIN_ORPHANS_INCREASED:
            probe = Relationship(
                from_dataset=finding.identifier or "",
                from_columns=data.get("from_columns") or [],
                to_dataset=data.get("to_dataset") or "",
                to_columns=data.get("to_columns") or [],
            )
            join = new_joins.get(drift_mod._join_key(probe))
            if join is None or join.orphan_fraction is None:
                return True
            return join.orphan_fraction >= (data.get("orphan_fraction_after") or 0.0)
        check = new_counts.get(
            (str(data.get("semantic_model")), str(data.get("dimension")))
        )
        return check is None or not _count_moved(
            check, data.get("distinct_after", check.baseline_distinct)
        )

    for finding in reported:
        if (
            finding.code in _SCANNED_CODES
            and finding.identifier in relations
            and lost(finding)
        ):
            accepted[finding.finding_id] = finding

    def measured(code: DriftCode, axis: str, **fields: Any) -> None:
        finding = DriftFinding.builtin(axis=axis, code=code, severity="high", **fields)
        accepted.setdefault(finding.finding_id, finding)

    for identifier in sorted(relations):
        was, now = old.get(identifier), new.get(identifier)
        if was is None or now is None:
            continue
        duplicated = {c.name for c in now.columns if c.is_unique is False}
        for key in _measured_keys(was):
            if len(key) == 1 and key[0] in duplicated:
                measured(
                    DriftCode.KEY_LOST_UNIQUENESS,
                    "grain",
                    identifier=identifier,
                    column=key[0],
                    detail=f"{key[0]} on {identifier} is no longer unique",
                )
    for pair, rel in old_joins.items():
        fresh = new_joins.get(pair)
        if (
            rel.from_dataset in relations
            and rel.orphan_fraction is not None
            and fresh is not None
            and (fresh.orphan_fraction or 0.0) > rel.orphan_fraction
        ):
            measured(
                DriftCode.JOIN_ORPHANS_INCREASED,
                "grain",
                identifier=rel.from_dataset,
                column=rel.from_columns[0],
                detail=(
                    f"more of {rel.from_dataset}.{rel.from_columns[0]} has no match "
                    f"in {rel.to_dataset}"
                ),
                data={
                    "from_columns": list(rel.from_columns),
                    "to_dataset": rel.to_dataset,
                    "to_columns": list(rel.to_columns),
                },
            )
    for name, count in old_counts.items():
        moved = new_counts.get(name)
        if (
            count.identifier in relations
            and moved is not None
            and _count_moved(count, moved.baseline_distinct, moved.baseline_exact)
        ):
            measured(
                DriftCode.DIMENSION_CARDINALITY_CHANGED,
                "semantic",
                identifier=count.identifier,
                column=count.column,
                detail=(
                    f"dimension '{count.dimension}' on semantic model "
                    f"'{count.semantic_model}' has another number of values"
                ),
                data={
                    "dimension": count.dimension,
                    "semantic_model": count.semantic_model,
                },
            )
    return accepted


def _count_moved(
    check: drift_mod.CardinalityCheck, after: int, exact: bool = True
) -> bool:
    """Whether the axis would report ``after`` against ``check``'s baseline: an
    approximate count moves only past its own error."""

    band = (
        0
        if check.baseline_exact and exact
        else round(drift_mod._APPROX_CARDINALITY_TOLERANCE * check.baseline_distinct)
    )
    return abs(after - check.baseline_distinct) > band


def refuse_unselected(
    unselected: Sequence[DriftFinding], known: Collection[str]
) -> None:
    """Refuse an advance that would accept findings nobody named.

    ``known`` are the ids the drift report holds. One outside it moved since the
    check, so naming it takes another check first.
    """

    if not unselected:
        return
    ranked = drift_mod.rank_findings(list(unselected))
    named = "; ".join(
        f"{f.finding_id} ({f.code}: {f.detail})" for f in ranked[:_MAX_NAMED]
    )
    more = len(ranked) - _MAX_NAMED
    unseen = any(f.finding_id not in known for f in ranked)
    raise RequestError(
        "a part of the baseline advances whole, and advancing the selected findings' "
        f"would also accept {len(ranked)} finding(s) not selected: {named}"
        f"{f'; and {more} more' if more > 0 else ''}. Nothing was written. Settle them "
        "first, add each with `--finding`, or accept everything on a warehouse "
        "relation with `--relation <name>`"
        + (
            ". Some are not in the drift report yet: re-run `maintain check` before "
            "naming them"
            if unseen
            else ""
        )
    )
