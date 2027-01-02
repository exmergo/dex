"""The known-good baseline that drift is measured against: `.dex/snapshot.json`.

The snapshot is a frozen fingerprint of two worlds at a moment the user vouched
for. The warehouse side pins the explore cache wholesale (datasets with column
profiles, grain verdicts, and verified relationships), so the grain baseline is
the exact-distinct verdicts explore already computed and snapshotting from a
cache spends nothing. It does read the free table metadata of each pinned
relation and the dbt runs on disk, so a profile a later build left behind is
pinned from the metadata rather than as it was (#1518, :mod:`.stale_profiles`).
Without a cache, a metadata-only
baseline is captured directly (free on every connector); that covers the schema
and volume axes but leaves no grain or cardinality baseline until `explore map`
runs.

The project side is fingerprinted per layer rather than via the compiled
manifest: the transformation layer as file hashes, model names, and declared
sources; the semantic layer as named definitions, each with a content hash and
the physical columns it references. Fingerprinting the definitions themselves
(not dbt's serialization of them) keeps the baseline stable across dbt versions
and independent of whether the project was last compiled.

Like the cache, the snapshot is never truth: the dbt project stays canonical,
and deleting the snapshot loses only the baseline. A baseline pinned from the
cache holds what the cached profiles hold, which outside values-free mode includes
each column's minimum, maximum and value domain. Pinned in the mode it holds names,
types, nullability, counts and hashes only
(:meth:`WarehouseBaseline.without_values`, #2047).
"""

from __future__ import annotations

import json
from collections.abc import Callable, Iterable
from contextlib import suppress
from datetime import datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any

from pydantic import BaseModel, Field

from ..adapters.base import Adapter
from ..cache import ColumnProfile, Dataset, DexCache, Relationship, tool_version
from ..dbt_project import (
    PROFILES_FILE,
    PROJECT_FILE,
    REF_PATTERN,
    SOURCE_PATTERN,
    DbtProjectError,
    DbtProjectView,
    content_hash,
    manifest_freshness,
    metric_inputs,
    node_files,
    node_name,
    path_family,
    physical_column,
    profiles_dir,
    semantic_yaml_entries,
    yaml_documents,
)
from ..guards.pii_meta import entry_meta
from ..metric_annotations import AnnotatedMetric, AnnotationKind, native_annotations
from ..model_versions import entry_variants, version_map
from ..raw_log import FIELD as RAW_LOG_FIELD
from ..raw_log import document_raw_logs
from ..values_free import COLUMN_VALUE_FIELDS, withheld_type
from .provenance import ConfigurationStamp, Revision
from .shape_drift import PayloadShape

if TYPE_CHECKING:
    from ..project_graph import ProjectGraph

#: The ``config.meta`` namespace a declaration lives under. The same string as
#: ``transform.declarations.DEX_META_KEY``, restated rather than imported so
#: reading a baseline does not load the declaration writer.
DEX_META_KEY = "dex"

SNAPSHOT_SCHEMA_VERSION = 1

#: Snapshot schema versions this engine can read.
#:
#: The field was stamped on every write from the beginning and read by nothing,
#: so it could not have told anyone anything. This is the set that gives it a
#: meaning, and the policy is REFUSE rather than migrate: a baseline is cheap to
#: regenerate (`maintain snapshot`), the alternative needs a migration function
#: per version that must itself be right about a document nobody has looked at
#: in a while, and a wrongly-migrated baseline is worse than an absent one
#: because drift measured against it looks like a result.
#:
#: There is only one version today, so nothing is refused yet. When a second
#: arrives, add it here if and only if this engine can genuinely read it; adding
#: it to keep an old baseline working is how the field stops meaning anything
#: again.
#:
#: A set rather than the ``<`` comparison the query firewall uses on
#: ``CACHE_SCHEMA_VERSION``, deliberately. That one degrades: an old cache is
#: still usable, so the firewall adds a hint and carries on. A baseline is not
#: usable-but-thin in the same way. It is the thing every axis measures against,
#: so a version this engine does not understand has no degraded reading, only a
#: wrong one, and membership says exactly that where ``<`` would also have to
#: pick a side on newer-than-this-engine.
#:
#: The check that reads this runs on a *parsed* ``Snapshot``, so it names a
#: version only for a document the current model still validates. A future
#: version that also changed shape arrives as a parse failure and is refused
#: with the same remedy and no version named. Widening that would take a
#: contract change on ``Store``, which owns the raw document.
SUPPORTED_SNAPSHOT_SCHEMA_VERSIONS = frozenset({SNAPSHOT_SCHEMA_VERSION})


#: What a baseline pinned in values-free mode keeps of each dataset, column and
#: join: names, types, nullability, counts, shares and times. An allowlist, so a
#: field a later profile adds is left out until someone has reviewed it. No drift
#: axis reads the fields left out.
_KEPT_DATASET = frozenset(
    {
        "identifier",
        "object_type",
        "row_count",
        "byte_size",
        "row_count_exact",
        "candidate_keys",
        "grain",
        "composite_keys",
        "profiled_at",
        "semantic_models",
    }
)
_KEPT_COLUMN = frozenset(
    {
        "name",
        "nullable",
        "null_fraction",
        "distinct_count",
        "distinct_count_exact",
        "is_unique",
        "temporal_granularity",
        "temporal_span",
        "temporal_distinct_periods",
        "temporal_missing_periods",
        "temporal_largest_gap",
    }
)
_KEPT_RELATIONSHIP = frozenset(
    {
        "from_dataset",
        "from_columns",
        "to_dataset",
        "to_columns",
        "kind",
        "confidence",
        "verified",
        "orphan_fraction",
        "declared_by",
        "declaration_sources",
    }
)


def _kept(model: BaseModel, fields: frozenset[str]) -> dict[str, Any]:
    return {name: getattr(model, name) for name in fields}


def without_values(dataset: Dataset) -> Dataset:
    """``dataset`` as a value-free baseline holds it; the original is kept."""

    return Dataset(
        **_kept(dataset, _KEPT_DATASET),
        columns=[
            ColumnProfile(
                **_kept(column, _KEPT_COLUMN),
                data_type=withheld_type(column.data_type),
            )
            for column in dataset.columns
        ],
        values_withheld=True,
    )


class WarehouseBaseline(BaseModel):
    """The warehouse as last mapped: what schema/volume/grain drift diffs against."""

    datasets: list[Dataset] = Field(default_factory=list)
    relationships: list[Relationship] = Field(default_factory=list)
    #: Pinned in values-free mode (#2047), so it holds no value read from a
    #: table. ``False`` on every baseline pinned before the field existed.
    values_withheld: bool = False
    #: The shape of each watched JSON column (#2111): paths, types and counts, never a
    #: value, so values-free mode keeps it. A declared column with none here was never
    #: pinned, which every check says.
    shapes: list[PayloadShape] = Field(default_factory=list)

    def holds_values(self) -> bool:
        """Whether any column holds a value: a minimum, a maximum, a value
        domain, or a type that spells values out."""

        return any(
            withheld_type(column.data_type) != column.data_type
            or any(getattr(column, name) is not None for name in COLUMN_VALUE_FIELDS)
            for dataset in self.datasets
            for column in dataset.columns
        )

    def without_values(self) -> WarehouseBaseline:
        """This baseline with every value left out; the original is kept."""

        return WarehouseBaseline(
            datasets=[without_values(dataset) for dataset in self.datasets],
            relationships=[
                Relationship(**_kept(rel, _KEPT_RELATIONSHIP))
                for rel in self.relationships
            ],
            values_withheld=True,
            shapes=self.shapes,
        )

    def without_column_detail(self) -> list[str]:
        """Identifiers whose columns this baseline never captured.

        **An empty column list means *unknown*, not *empty*.** Every warehouse
        object has columns, so a baseline holding none for one of them recorded
        an absence of evidence, never evidence of absence. ``explore map``
        profiles the top-ranked objects and enters the rest as metadata alone,
        so on a warehouse past the rank cutoff most of a pinned baseline can
        land here.

        The distinction is load-bearing for the schema axis: diffing live
        columns against an unknown set would report every column of every
        unprofiled object as newly added. It also bounds what the grain and
        cardinality axes can see, since neither has keys to probe without a
        profile. One definition, because the pin-time warning and the detector
        have to agree on which objects are thin.
        """

        return sorted(d.identifier for d in self.datasets if not d.columns)


class SourceTable(BaseModel):
    """One declared source table: a contract the warehouse must keep honoring.

    ``path`` is provenance for the ``dangling_source`` finding: the file an
    analyst would open to fix the declaration. It is ``None`` for a project
    format that declares its sources somewhere other than a file of their own,
    and nothing ever opens it. Inventing a plausible path instead would attach a
    file that is not there to a high-severity finding, which is the trap
    :class:`SemanticModelDef` avoids one field over by mapping unresolvable
    columns to ``None``.
    """

    source_name: str
    schema_name: str | None = None
    table: str
    columns: list[str] = Field(default_factory=list)
    path: str | None = None


class DeclarationFingerprint(BaseModel):
    """What one model declares about its meaning, as one hash per field (#497).

    A declaration (#491) is the model's ``description`` and its
    ``config.meta.dex`` (grain, population, assumptions), and per column the
    column's ``description`` and its own ``config.meta.dex`` (role, additivity,
    unit, and the rest). ``fields`` and ``columns`` map each field that is set to
    a hash of its canonical form, so drift can name the field that changed
    without the baseline holding the declaration itself: a population filter's
    values are authored text, but they are still values, and the snapshot holds
    none (see the module docstring).

    Every key under ``meta.dex`` is a field, not only the ones #491 defines, so a
    declaration field added later is fingerprinted without a change here. A
    column with nothing declared is absent from ``columns`` rather than present
    and empty, and a model with nothing declared anywhere is absent from
    :attr:`TransformLayer.declarations`.

    ``path`` is the YAML file the entry was read from: provenance for the
    finding, never opened, and excluded from comparison so moving an entry to
    another file is not a change to what it says.
    """

    path: str | None = None
    fields: dict[str, str] = Field(default_factory=dict)
    columns: dict[str, dict[str, str]] = Field(default_factory=dict)


class TransformLayer(BaseModel):
    """The transformation layer's fingerprint: file hashes, model names, and the
    source declarations that bind the project to warehouse objects.

    ``model_sources`` and ``model_refs`` record each model's ``source()`` and
    ``ref()`` calls (source entries as ``source_name.table``), which is how a
    warehouse-level finding is traced to the models it lands on without
    re-reading the project at detection time.

    ``model_paths`` maps each name in ``models`` to the file that builds it, so
    :func:`~.drift.transform_drift` can look up that model's entry in ``files``
    without guessing: a model and its schema YAML routinely share a filename
    stem (``stg_orders.sql`` next to ``stg_orders.yml``), so recovering the path
    from the name by stem alone would risk hashing the wrong file. A baseline
    pinned before this field existed has an empty ``model_paths``, and a model
    missing from it is a model ``transform_drift`` cannot content-diff, not one
    it reports changed.

    ``notes`` is how a project format says what it could not supply, the way
    ``ProjectDefinitions.notes`` does on the declarations channel. A format whose
    layer is faithful but narrower than a dbt project's (no file hashes because it
    has no files, say) records that here, and the maintain commands fold it into
    their warnings. It is informational only: no detector reads it, and it is
    excluded from every comparison, so a changed note is never drift. Anything dex
    must *decide* from belongs in a project tier, which is checkable, rather than
    in prose the engine would have to trust.

    ``declarations`` is each declared model's :class:`DeclarationFingerprint`.
    ``None`` means *not captured*: every baseline pinned before #497, and any
    format that does not read declarations. ``{}`` means captured, and nothing
    is declared. The two are kept apart for the reason
    ``SemanticLayerSnapshot.relationships_and_keys_captured`` gives: read as
    empty, an old baseline would report every declaration in the project as
    newly added, or a project with none as clean, when the axis was never
    checked at all.
    """

    files: dict[str, str] = Field(default_factory=dict)
    models: list[str] = Field(default_factory=list)
    model_paths: dict[str, str] = Field(default_factory=dict)
    sources: list[SourceTable] = Field(default_factory=list)
    model_sources: dict[str, list[str]] = Field(default_factory=dict)
    model_refs: dict[str, list[str]] = Field(default_factory=dict)
    # Physical identities available at capture time, separate from the file
    # fingerprint. Older and uncompiled baselines have no compiled identities.
    model_relations: dict[str, str] = Field(default_factory=dict)
    source_relations: dict[str, str] = Field(default_factory=dict)
    declarations: dict[str, DeclarationFingerprint] | None = None
    #: Each source table's raw log declaration (#2112), by ``source.table``, one
    #: hash per field of it. Apart from ``declarations``, which models key. ``None``
    #: on a baseline pinned before it was read.
    source_declarations: dict[str, DeclarationFingerprint] | None = None
    #: Each native dbt model version the project declares, by label
    #: (``dim_teams.v2``), which is how ``declarations`` keys a versioned model
    #: (#895). ``None`` on a baseline pinned before versions were read, whose
    #: declarations keyed a versioned model by its bare name.
    versions: list[str] | None = None
    notes: list[str] = Field(default_factory=list)


class SemanticModelDef(BaseModel):
    """One semantic model, reduced to what drift detection needs: a content hash
    for definition changes, the dbt model it sits on, and each entity,
    dimension, and measure mapped to the physical column it references.

    A column is recorded only when the reference resolves to a single physical
    column (a bare-identifier ``expr``, or a name with no ``expr``, which dbt
    treats as the column itself); computed expressions map to ``None``.
    Guessing columns out of expressions would turn every refactor into a false
    dangling-ref finding. ``path`` is ``None`` on the same principle: it is
    provenance carried on the ``definition_changed`` finding, absent for a format
    whose definitions are objects rather than files, and never opened.

    ``relation`` and ``keys`` are additive, #409 fields (empty/``None`` for
    every baseline pinned before this field existed, and for dbt, which has no
    populated analogue for either): a format whose semantic model *is* a
    direct relation reference, rather than a name a transformation project
    later builds, records that relation here so drift can match it straight
    against the warehouse without a ``model_ref``. ``keys`` is every column
    combination the format declares independently unique, one list per
    declaration regardless of arity, so a single-column and a composite key
    are recorded the same way instead of one being disguised as several
    single ones.
    """

    name: str
    path: str | None = None
    content_sha256: str
    model_ref: str | None = None
    relation: str | None = None
    entities: dict[str, str | None] = Field(default_factory=dict)
    dimensions: dict[str, str | None] = Field(default_factory=dict)
    categorical_dimensions: dict[str, str] = Field(default_factory=dict)
    measures: dict[str, str | None] = Field(default_factory=dict)
    keys: list[list[str]] = Field(default_factory=list)
    #: What each entry of ``keys`` claims, by position: ``primary`` for a
    #: primary key, ``unique`` for a uniqueness claim that is not the grain (a
    #: Semantic View's ``unique_keys``, a Metric View's ``rely`` key), so a
    #: contradicted key is worded as the claim its layer made (#1293). ``None``
    #: on a baseline pinned before it was recorded, and for a format that does
    #: not say, where the grain axis falls back to the vendor's convention.
    key_claims: list[str] | None = None

    def referenced_columns(self) -> set[str]:
        return {
            column
            for mapping in (self.entities, self.dimensions, self.measures)
            for column in mapping.values()
            if column is not None
        } | {column for combo in self.keys for column in combo}

    def structural_columns(self) -> set[str]:
        """Columns whose loss breaks the model as a whole (entities,
        dimensions, and declared keys), as opposed to a measure column that
        breaks only the measures on it."""

        return {
            column
            for mapping in (self.entities, self.dimensions)
            for column in mapping.values()
            if column is not None
        } | {column for combo in self.keys for column in combo}


class MetricDef(BaseModel):
    """One metric: a content hash plus the measures and metrics it draws from,
    so warehouse drift can be traced through measures up to the metrics it
    ultimately biases.

    ``path`` follows :class:`SemanticModelDef`: provenance for
    ``definition_changed``, ``None`` where the definition has no file, never
    opened."""

    name: str
    path: str | None = None
    content_sha256: str
    input_measures: list[str] = Field(default_factory=list)
    input_metrics: list[str] = Field(default_factory=list)
    #: What Dex adds to the metric and where it was written (a declared limit,
    #: #2055), as :meth:`~..metric_annotations.AnnotatedMetric.data` spells it.
    annotations: dict[str, Any] | None = None

    def annotate(
        self, found: AnnotatedMetric | None, *, hashed: bool = True
    ) -> MetricDef:
        """Record ``found`` on this metric, and return it.

        An annotation in the metric's own metadata is already in its content
        hash, unless the layer leaves metadata out of it (``hashed=False``,
        Cube). That one, and one in a companion file, is folded in here, so a
        changed limit is ``definition_changed`` in every layer; a metric with none
        keeps the hash an existing baseline pinned."""

        if found is None:
            return self
        self.annotations = found.data()
        if not hashed or found.source.kind is AnnotationKind.COMPANION_FILE:
            stated = {k: v for k, v in self.annotations.items() if k != "source"}
            self.content_sha256 = _definition_hash(
                {"definition": self.content_sha256, "annotations": stated}
            )
        return self


class RelationshipDef(BaseModel):
    """One declared join between two semantic models, with its full ordered
    column pairs (#409).

    Composite and single-column joins are recorded the same way: dropping a
    pair's second column here would be the exact partial-edge risk #408
    refused at the read-catalog layer, one level down. It sits beside
    :class:`SemanticModelDef` rather than on it because a join names two
    models, not one.

    ``name`` is never ``None``: a format whose declarations are themselves
    unnamed (Ossie's relationships are optional to name) synthesizes a stable
    one from the endpoints and columns, because this is the identity
    ``semantic_free_drift`` diffs added/removed/changed by, and an identity
    that is absent for some rows would silently exclude them from that diff.
    """

    name: str
    path: str | None = None
    content_sha256: str
    model: str
    to_model: str
    column_pairs: list[tuple[str, str]] = Field(default_factory=list)
    #: The declared arity read in this row's own direction, ``model`` to
    #: ``to_model``: ``many_to_one``, ``one_to_one`` or ``many_to_many``, or
    #: ``None`` where nothing was declared. A format that declares a join the
    #: other way round (``one_to_many``) is recorded oriented child to parent,
    #: so the grain axis has one rule to read rather than four. Meaningful only
    #: where the layer sets ``relationship_cardinality_captured``.
    cardinality: str | None = None


class OpaqueDef(BaseModel):
    """A definition only the vendor's compiler can read, fingerprinted by bytes.

    Some formats hold definitions dex reads no structure out of (a Cube JS
    model, a Jinja-templated file, an ``extends``). They are still part of the
    layer, so the fingerprint records them by their content: a change is then
    reported as a change, never read as nothing having moved, and never
    compared structurally either. ``name`` identifies the definition (a file,
    or ``file: element`` where only one element is opaque); ``reason`` says why
    dex does not read it.
    """

    name: str
    path: str
    reason: str
    content_sha256: str


class SemanticLayerSnapshot(BaseModel):
    """The semantic layer's fingerprint: every named definition the project holds.

    ``notes`` carries the same meaning as on :class:`TransformLayer`, and for the
    same reason: this is a return type a non-dbt project format fills in, and a
    layer that is narrower than a dbt one needs somewhere to say so that travels
    with the value rather than sitting beside it.

    ``relationships_and_keys_captured`` is #409's answer to the hazard its own
    fields create: ``relationships`` and every ``SemanticModelDef.keys`` entry
    are additive fields a baseline pinned before they existed carries empty,
    and empty there is indistinguishable from "this layer declares no
    relationships or keys" -- which would read as a clean bill rather than as
    "not checked". This flag is what ``semantic_free_drift`` reads instead of
    trusting the emptiness: ``False`` (the default, so an old baseline and a
    format that has never populated these -- dbt included, which has no
    composite-relationship or multi-column-key concept at the semantic-model
    level -- both land here) skips every relationship/key finding rather than
    reporting false drift or a false clean bill; only a layer that set it
    ``True`` on both sides of a comparison is one the two new checks run
    against.

    ``relationship_cardinality_captured`` is the same idea for
    ``RelationshipDef.cardinality``: a layer that sets it declares that a
    ``None`` there means the author declared no arity, which the grain axis
    reports as unchecked, rather than that the format has nowhere to declare
    one.

    ``vendor``, ``vendor_release`` and ``format_version`` say which reader
    produced the fingerprint and against which version of the vendor's own
    format. The content hashes are hashes of what that reader produced, so two
    fingerprints from different readers, or from one reader across a release
    that changed its model, are not comparable definition by definition, and
    ``semantic_free_drift`` reports the change itself instead of every model
    in the layer as changed. ``None`` is "not recorded" (every baseline pinned
    before these fields existed), and an unrecorded side is never read as a
    change. Excluded from every content hash.
    """

    semantic_models: list[SemanticModelDef] = Field(default_factory=list)
    metrics: list[MetricDef] = Field(default_factory=list)
    relationships: list[RelationshipDef] = Field(default_factory=list)
    relationships_and_keys_captured: bool = False
    relationship_cardinality_captured: bool = False
    vendor: str | None = None
    vendor_release: str | None = None
    format_version: str | None = None
    #: The format version each definition file declares, keyed by file, for a
    #: layer whose files each name one (a Metric View's ``version``). A file
    #: moving version is reported for that file alone, so the rest of the layer
    #: is still compared by content (#1259). ``None`` is not captured.
    definition_versions: dict[str, str] | None = None
    #: Definitions recorded by their bytes alone, and whether this layer records
    #: them: a baseline pinned before they were captured carries the list empty,
    #: which must not read as every one of them being new (#912).
    opaque_definitions: list[OpaqueDef] = Field(default_factory=list)
    opaque_captured: bool = False
    #: Each native definition's declaration, keyed by the definition's name, the
    #: way :attr:`TransformLayer.declarations` keys a dbt model's (#995): the
    #: ``dex`` block of its own metadata (Ossie's ``ai_context``, SLayer's and
    #: Cube's ``meta``) and of each member's, plus its primary key as the
    #: ``grain``. ``None`` is *not captured*: a baseline pinned before this field
    #: existed, a layer that could not be read, and the dbt layer, whose
    #: declarations live on the transformation layer.
    declarations: dict[str, DeclarationFingerprint] | None = None
    notes: list[str] = Field(default_factory=list)


class OrchestrationLayer(BaseModel):
    """The orchestration project's fingerprint (#1736), the third project layer.

    ``entries`` holds each entry of ``dex_schedule.yml`` by its identity
    (``model:<name>``, ``source:<name>``) and the sha256 of its text as compared,
    which is what Dex last wrote where no plan recorded a derivation since.
    ``definitions`` holds each ``defs.yaml`` under ``orchestration.path`` by its
    path from the repository root and its sha256. Read from the files alone:
    no derivation, no connection.
    """

    schedule: str
    schedule_sha256: str | None = None
    entries: dict[str, str] = Field(default_factory=dict)
    definitions: dict[str, str] = Field(default_factory=dict)
    #: Why the schedule file was not fingerprinted, where it was not.
    unread: str | None = None
    #: Each ``defs.yaml`` found that could not be read, so it is never
    #: compared as removed.
    definitions_unread: list[str] = Field(default_factory=list)
    #: ``False`` where the walk stopped short of the whole folder (the file
    #: cap, or the depth limit), so an absent change proves nothing.
    definitions_complete: bool = True


class Snapshot(BaseModel):
    """The whole baseline in `.dex/snapshot.json`.

    ``warehouse_from`` records how the warehouse side was captured ("cache" or
    "metadata"), because a metadata-only baseline cannot back the grain or
    cardinality axes and `check` must say so instead of reporting a clean bill.

    ``created_at`` is when this document was written, which is what a drift report
    names its baseline by. How old the state in it is, relation by relation, is
    :meth:`pinned_at`. On a partly advanced baseline ``warehouse_from``,
    ``cache_updated_at`` and ``tool_version`` describe the part carried forward.
    """

    schema_version: int = SNAPSHOT_SCHEMA_VERSION
    created_at: str
    connector: str | None = None
    tool_version: str | None = Field(default_factory=tool_version)
    warehouse: WarehouseBaseline = Field(default_factory=WarehouseBaseline)
    warehouse_from: str = "cache"
    cache_updated_at: str | None = None
    transform_layer: TransformLayer | None = None
    semantic_layer: SemanticLayerSnapshot | None = None
    #: ``None`` where orchestration is off, or the baseline predates #1736.
    orchestration_layer: OrchestrationLayer | None = None
    #: When the warehouse block was last pinned whole, on a baseline written after
    #: that: part of it advanced (#2049), or only the project's layers were
    #: re-pinned. ``None`` where it was pinned at ``created_at``.
    warehouse_pinned_at: str | None = None
    #: Each relation pinned on its own since then, and when its columns and counts
    #: were read. Its keys can rest on an earlier profile (``Dataset.profiled_at``).
    #: One accepted as gone keeps its entry here and has none in ``warehouse``.
    advanced: dict[str, str] = Field(default_factory=dict)
    #: The commit and the configuration this was taken at (#2050). ``None`` on a
    #: baseline that predates them, which reads as not recorded, never as matching.
    revision: Revision | None = None
    configuration: ConfigurationStamp | None = None

    def warehouse_time(self) -> str:
        """When the warehouse block as a whole was pinned."""

        return self.warehouse_pinned_at or self.created_at

    def pinned_at(self, relation: str) -> str:
        """How old ``relation``'s part of the baseline is."""

        return self.advanced.get(relation) or self.warehouse_time()

    def without_values(self) -> Snapshot:
        """This baseline as values-free mode stores and reads it (#2047).

        The project layers hold names, paths and hashes, so only their ``notes``
        go: a reader's own sentences, which can quote the file they describe and
        which no comparison reads.
        """

        layers: dict[str, Any] = {
            name: layer.model_copy(update={"notes": []})
            for name in ("transform_layer", "semantic_layer")
            if (layer := getattr(self, name)) is not None
        }
        return self.model_copy(
            update={"warehouse": self.warehouse.without_values(), **layers}
        )


#: Folders a ``defs.yaml`` is never looked for in, and how deep it is looked for.
_DEFS_SKIPPED = frozenset({"node_modules", "__pycache__", "build", "dist"})
_DEFS_DEPTH = 8
_MAX_DEFINITIONS = 500


def orchestration_layer(config: Any, repo_root: Any) -> OrchestrationLayer | None:
    """Fingerprint the orchestration project ``config`` names under
    ``repo_root``, or ``None`` where orchestration is off."""

    import hashlib
    import os
    from pathlib import Path

    from ..orchestration_schedule import SCHEDULE_FILE, ScheduleFileError, load_schedule
    from ..transform.orchestration_schedule_plan import entry_hash

    orchestration = getattr(config, "orchestration", None)
    if orchestration is None or not getattr(orchestration, "vendor", None):
        return None
    root = Path(repo_root)
    folder = root / orchestration.path
    layer = OrchestrationLayer(schedule=f"{orchestration.path}/{SCHEDULE_FILE}")
    schedule = folder / SCHEDULE_FILE
    if schedule.is_file():
        try:
            raw = schedule.read_bytes()
            text = raw.decode("utf-8")
            layer.schedule_sha256 = hashlib.sha256(raw).hexdigest()
            layer.entries = {
                f"{e.kind}:{e.name}": entry_hash(e.text)
                for e in load_schedule(text).entries
            }
        except (OSError, UnicodeDecodeError, ScheduleFileError):
            layer.unread = "unreadable"
    else:
        layer.unread = "absent"
    if folder.is_dir():
        found: dict[str, str] = {}
        unread: list[str] = []
        for current, dirs, files in os.walk(folder):
            depth = len(Path(current).relative_to(folder).parts)
            kept = sorted(
                d for d in dirs if not d.startswith(".") and d not in _DEFS_SKIPPED
            )
            if depth >= _DEFS_DEPTH and kept:
                layer.definitions_complete = False
                kept = []
            dirs[:] = kept
            if "defs.yaml" not in files:
                continue
            path = Path(current) / "defs.yaml"
            relative = path.relative_to(root).as_posix()
            if len(found) + len(unread) >= _MAX_DEFINITIONS:
                layer.definitions_complete = False
                continue
            try:
                found[relative] = hashlib.sha256(path.read_bytes()).hexdigest()
            except OSError:
                unread.append(relative)
        layer.definitions_unread = sorted(unread)
        layer.definitions = dict(sorted(found.items()))
    return layer


def warehouse_from_cache(cache: DexCache) -> WarehouseBaseline:
    """The explore cache as a warehouse baseline, verbatim.

    `maintain snapshot` then checks each profile against the relation as it is
    now (:mod:`.stale_profiles`) before pinning it.
    """

    return WarehouseBaseline(
        datasets=[d.model_copy(deep=True) for d in cache.datasets],
        relationships=[r.model_copy(deep=True) for r in cache.relationships],
    )


def warehouse_from_metadata(adapter: Adapter) -> WarehouseBaseline:
    """A metadata-only baseline captured directly: names, types, nullability,
    and row/byte counts, with no aggregate scans. Free on every connector, but
    it carries no uniqueness or cardinality verdicts, so the grain and
    cardinality axes have nothing to diff against."""

    datasets: list[Dataset] = []
    for listed in adapter.list_objects():
        meta, columns = adapter.table_metadata(listed.identifier)
        datasets.append(
            Dataset(
                identifier=meta.identifier,
                object_type=meta.object_type,
                row_count=meta.row_count,
                byte_size=meta.byte_size,
                columns=[
                    ColumnProfile(
                        name=col.name, data_type=col.data_type, nullable=col.nullable
                    )
                    for col in columns
                ],
            )
        )
    return WarehouseBaseline(datasets=datasets)


def model_refs_from_graph(
    graph: ProjectGraph,
    models: Iterable[str],
    name_of: Callable[[str], str] = lambda node: node,
) -> dict[str, list[str]]:
    """``TransformLayer.model_refs`` as a project graph states it (#1713).

    Each of ``models`` and the nodes it reads that are built (a model, seed or
    snapshot, or a node of no known kind), each spelled by ``name_of``, which
    turns a node id into the name ``models`` uses. A version pinned by an
    expression dex could not read is a read of every version it could be:
    drift traces a warehouse finding to the models it may reach, so a wider
    list is the safe answer where a narrower one would be a guess.

    A format implementing both :class:`~..adapters.project.GraphProject` and
    ``transform_layer()`` fills ``model_refs`` from here, and
    :class:`~..adapters.conformance.GraphProjectContract` checks the two agree.
    """

    from ..project_graph import BUILT_KINDS

    wanted = set(models)
    built = (*BUILT_KINDS, None)
    refs: dict[str, set[str]] = {}

    def add(child: str, parent: str) -> None:
        if graph.kind_of(parent) not in built:
            return
        name, read = name_of(child), name_of(parent)
        if name in wanted and read != name:
            refs.setdefault(name, set()).add(read)

    for edge in graph.edges:
        add(edge.child, edge.parent)
    for unread in graph.unread:
        for parent in sorted(unread.among or ()):
            add(unread.node, parent)
    return {model: sorted(reads) for model, reads in sorted(refs.items())}


def _model_refs(view: DbtProjectView, models: set[str]) -> dict[str, list[str]]:
    """What each of ``models`` reads that dbt builds, from the project graph
    rather than a second ``ref()`` pattern: a version is read by the file it
    builds from (``dim_customers_v2``), so a ``ref()`` to a versioned model's
    bare name lands on the version it resolves to, and a consumer in a
    version's file is keyed by that file, as ``models`` is."""

    from ..references import ReferenceIndex

    index = ReferenceIndex(view, scan_packages=False)
    return model_refs_from_graph(index.graph(), models, index.stem_of)


def _relation_capture_is_current(view: DbtProjectView) -> bool:
    """An extra freshness guard for pinned physical identities, not dbt evidence.

    A project/target setting or naming macro can move a relation without
    editing a model file. Snapshots and seeds can also move via their own
    declarations. Check the additional inputs here rather than changing the
    model-source freshness signal used by other readers. Retain the existing
    behavior when the manifest does not record its generation timestamp.
    """

    freshness = manifest_freshness(view)
    if freshness["stale"] is True:
        return False
    generated = freshness["generated_at"]
    if generated is None:
        return True
    generated_at = datetime.fromisoformat(generated).timestamp()
    root = Path(view.root)
    inputs = {root / PROJECT_FILE}
    with suppress(DbtProjectError):
        inputs.add(profiles_dir(root) / PROFILES_FILE)
    inputs.update(
        root / path
        for path in view.files
        if path_family(root, path, view) in ("macro", "snapshot", "seed")
    )
    for path in inputs:
        try:
            if path.stat().st_mtime > generated_at:
                return False
        except OSError:
            # A vanished or unreadable input cannot establish freshness.
            return False
    return True


def transform_layer(view: DbtProjectView) -> TransformLayer:
    """Fingerprint the transformation layer from the project view.

    ``models`` is every node the project builds and names after its file: a
    model, a snapshot, or a seed. It reads that from ``node_files`` rather than
    from every ``.sql`` in the view, which is what keeps a macro (jinja, builds
    nothing, ``ref()``-able by no one) from counting as a model and a snapshot
    or seed from being missed now that both are loaded.

    ``files`` stays the whole editable surface: it is a change fingerprint of
    what a human can edit, not a node list. ``model_paths`` is the narrower
    index from a node's name back to the one entry in ``files`` that builds
    it, which is what lets :func:`~.drift.transform_drift` diff a model's
    content hash across snapshots without guessing at a path from the name
    alone.
    """

    models: list[str] = []
    model_paths: dict[str, str] = {}
    model_sources: dict[str, list[str]] = {}
    for path, source in node_files(view).items():
        model = node_name(path)
        models.append(model)
        model_paths[model] = path
        source_calls = sorted(
            {
                f"{name}.{table}"
                for name, table in SOURCE_PATTERN.findall(source.content)
            }
        )
        if source_calls:
            model_sources[model] = source_calls
    models.sort()
    model_refs = _model_refs(view, set(models))
    sources: list[SourceTable] = []
    documents = yaml_documents(view)
    for parsed, path in documents:
        for src in parsed.get("sources") or []:
            if not isinstance(src, dict) or not src.get("name"):
                continue
            for table in src.get("tables") or []:
                if not isinstance(table, dict) or not table.get("name"):
                    continue
                sources.append(
                    SourceTable(
                        source_name=src["name"],
                        schema_name=src.get("schema"),
                        table=table["name"],
                        columns=[
                            col["name"]
                            for col in table.get("columns") or []
                            if isinstance(col, dict) and col.get("name")
                        ],
                        path=path,
                    )
                )
    from ..node_ids import NodeIds, strip_relation_quoting

    model_relations: dict[str, str] = {}
    source_relations: dict[str, str] = {}
    if view.manifest and _relation_capture_is_current(view):
        # Only the root project's editable nodes belong to this layer.
        # NodeIds resolves by logical name/stem, so package collisions could
        # otherwise pin the package's relation even for a root-project model.
        root_nodes = {
            uid: node
            for uid, node in (view.manifest.get("nodes") or {}).items()
            if isinstance(node, dict)
            and node.get("resource_type") in ("model", "snapshot", "seed")
            and (
                node.get("package_name") == view.project_name
                or (
                    not node.get("package_name")
                    and uid.startswith(f"{node['resource_type']}.{view.project_name}.")
                )
            )
        }
        identities = NodeIds.from_manifest({"nodes": root_nodes})
        root = Path(view.root)
        for model in models:
            if path_family(root, model_paths[model], view) != "model":
                continue
            label = identities.from_stem(model).label
            relation = identities.to_relation(label) if label else None
            if relation:
                model_relations[model] = relation
        # NodeIds deliberately resolves only models. For snapshots and seeds,
        # the compiled node's project-relative file is the same identity used
        # by this layer. Don't guess when a file builds several relations.
        non_model_relations: dict[str, set[str]] = {}
        for node in root_nodes.values():
            kind = node.get("resource_type")
            config = node.get("config")
            if kind not in ("snapshot", "seed") or (
                isinstance(config, dict) and config.get("enabled") is False
            ):
                continue
            node_path = node.get("original_file_path") or node.get("path")
            relation = node.get("relation_name")
            if (
                not isinstance(node_path, str)
                or not node_path
                or not isinstance(relation, str)
            ):
                continue
            node_path = node_path.replace("\\", "/")
            non_model_name = node_name(node_path)
            if (
                model_paths.get(non_model_name) != node_path
                or path_family(root, node_path, view) != kind
            ):
                continue
            plain = strip_relation_quoting(relation)
            if plain:
                non_model_relations.setdefault(non_model_name, set()).add(plain)
        model_relations.update(
            (name, next(iter(relations)))
            for name, relations in non_model_relations.items()
            if len(relations) == 1
        )
        for node in (view.manifest.get("sources") or {}).values():
            # The editable sources and source() calls above are root-project
            # identities. A package's same-named source must not replace one.
            if (
                not isinstance(node, dict)
                or node.get("package_name") != view.project_name
            ):
                continue
            name, table, relation = (
                node.get("source_name"),
                node.get("name"),
                node.get("relation_name"),
            )
            if (
                isinstance(name, str)
                and name
                and isinstance(table, str)
                and table
                and isinstance(relation, str)
                and relation
            ):
                source_relations[f"{name}.{table}"] = strip_relation_quoting(relation)
    return TransformLayer(
        files={path: source.sha256 for path, source in view.files.items()},
        models=models,
        model_paths=model_paths,
        sources=sources,
        model_sources=model_sources,
        model_refs=model_refs,
        model_relations=model_relations,
        source_relations=source_relations,
        declarations=declaration_fingerprints(documents),
        source_declarations=source_declaration_fingerprints(documents),
        versions=sorted(
            label
            for model in version_map(
                {path: source.content for path, source in view.files.items()},
                view.model_paths,
            ).values()
            for label in model.labels
        ),
    )


def declaration_fingerprints(
    documents: list[tuple[dict[str, Any], str]],
) -> dict[str, DeclarationFingerprint]:
    """Each declared model's per-field fingerprint, from the project's YAML.

    Read from every ``models:`` entry, where #491 renders a declaration, through
    the same ``meta`` precedence dbt applies (``config.meta`` over a top-level
    ``meta``), so a key a human moved is read where they put it. A model entry
    that appears in two files (which dbt refuses) is read from the first path in
    sorted order, so the fingerprint does not depend on file-system order. A
    versioned model is one fingerprint per version, under its label.
    """

    out: dict[str, DeclarationFingerprint] = {}
    for parsed, path in sorted(documents, key=lambda document: document[1]):
        # A versioned model is fingerprinted per version, from what dbt builds
        # each one from, under its label (#895).
        variants = [
            variant
            for raw in parsed.get("models") or []
            if isinstance(raw, dict)
            for variant in entry_variants(raw)
        ]
        for name, entry in variants:
            if name in out:
                continue
            fields = _declared_fields(entry)
            columns: dict[str, dict[str, str]] = {}
            for column in entry.get("columns") or []:
                if not isinstance(column, dict) or not isinstance(
                    column.get("name"), str
                ):
                    continue
                column_fields = _declared_fields(column)
                if column_fields:
                    columns[column["name"]] = column_fields
            if fields or columns:
                out[name] = DeclarationFingerprint(
                    path=path, fields=fields, columns=columns
                )
    return out


def source_declaration_fingerprints(
    documents: list[tuple[dict[str, Any], str]],
) -> dict[str, DeclarationFingerprint]:
    """Each source table's raw log declaration (#2112), one hash per field.

    Over the declaration as read, so two spellings of one statement (``26h`` and
    ``1560m``, a value and a list of one) are not a change. One that cannot be
    read is hashed as it stands, under the block's own name."""

    out: dict[str, DeclarationFingerprint] = {}
    for parsed, path in sorted(documents, key=lambda document: document[1]):
        for log, _source, table in document_raw_logs(parsed, path):
            if log.label in out:
                continue
            if log.raw_log is not None:
                fields = {
                    f"{RAW_LOG_FIELD}.{name}": _field_hash(value)
                    for name, value in log.raw_log.canonical().items()
                }
            else:
                stated = _dex_fields(entry_meta(table)).get(RAW_LOG_FIELD)
                fields = {RAW_LOG_FIELD: _field_hash(_canonical(RAW_LOG_FIELD, stated))}
            out[log.label] = DeclarationFingerprint(path=path, fields=fields)
    return out


def native_declaration_fingerprint(
    grain: list[str] | None,
    metadata: Any,
    members: Iterable[tuple[str, str | None, Any]],
    *,
    path: str | None = None,
) -> DeclarationFingerprint | None:
    """A native definition's declaration as one hash per field (#995).

    Takes what ``semantic_declarations.read_native_declaration`` reads, so the
    fingerprint covers the declaration ``explore --use-project`` reads back:
    ``grain`` is the definition's primary key as physical columns (#976),
    ``metadata`` the definition's own metadata (``ai_context`` or ``meta``), and
    ``members`` ``(member, physical column or None, member metadata)``.

    Every key under the ``dex`` block is a field, as on a dbt model, except
    ``grain``: a native definition's primary key states that, and the reader
    ignores a ``grain`` in the metadata, so a change to the key is the grain
    changing. The definition's ``description`` is not a field here: on a native
    layer it carries the generated population sentence, and an edit to it is
    already ``definition_changed``. A member's fields are keyed by the physical
    column it reads, the way the reader keys them, and a member that reads none
    is left out, as the reader leaves it out. Two members on one column (a
    dimension and a measure over ``amount``) share its fields; where they state
    one field differently, the field's hash covers every value stated, in no
    particular order.

    Hashes only, over the same canonical form a dbt declaration is hashed in,
    so reformatting a block or reordering its keys is not a change. ``None``
    when the definition declares nothing.
    """

    fields = {
        key: value for key, value in _dex_fields(metadata).items() if key != "grain"
    }
    if grain:
        fields["grain"] = list(grain)
    stated: dict[str, dict[str, list[Any]]] = {}
    for _member, column, member_metadata in members:
        member_fields = _dex_fields(member_metadata)
        if column is None or not member_fields:
            continue
        for key, value in member_fields.items():
            values = stated.setdefault(column, {}).setdefault(key, [])
            canonical = _canonical(key, value)
            if canonical not in values:
                values.append(canonical)
    columns = {
        column: {
            key: _field_hash(
                values[0]
                if len(values) == 1
                else sorted(
                    values,
                    key=lambda item: json.dumps(item, sort_keys=True, default=str),
                )
            )
            for key, values in by_key.items()
        }
        for column, by_key in stated.items()
    }
    hashed = {key: _field_hash(_canonical(key, value)) for key, value in fields.items()}
    if not (hashed or columns):
        return None
    return DeclarationFingerprint(path=path, fields=hashed, columns=columns)


def semantic_layer_snapshot(view: DbtProjectView) -> SemanticLayerSnapshot:
    """Fingerprint the semantic layer from the project's YAML files."""

    semantic_models: list[SemanticModelDef] = []
    metrics: list[MetricDef] = []
    for kind, entry, path in semantic_yaml_entries(view):
        if kind == "semantic_model":
            semantic_models.append(_semantic_model_def(entry, path))
        else:
            metrics.append(_metric_def(entry, path))
    return SemanticLayerSnapshot(
        semantic_models=semantic_models, metrics=metrics, vendor="dbt"
    )


# RETRO: Compatibility names: the JSON field is intentionally still `semantic_layer`.
SemanticLayer = SemanticLayerSnapshot
semantic_layer = semantic_layer_snapshot


# --- helpers -----------------------------------------------------------------


def _definition_hash(entry: dict[str, Any]) -> str:
    return content_hash(json.dumps(entry, sort_keys=True, default=str))


def _declared_fields(entry: dict[str, Any]) -> dict[str, str]:
    """One model or column entry's declared fields, each hashed canonically.

    The ``description`` plus every key under ``meta.dex``. A field written but
    empty (``description: ""``, ``grain: []``) declares nothing and is left out,
    which is how #493's ``declared`` reader treats it too.
    """

    stated: dict[str, Any] = {}
    description = entry.get("description")
    if isinstance(description, str) and description.strip():
        stated["description"] = description
    stated.update(_dex_fields(entry_meta(entry)))
    return {
        field: _field_hash(_canonical(field, value)) for field, value in stated.items()
    }


def _dex_fields(metadata: Any) -> dict[str, Any]:
    """Every field a ``dex`` metadata block states, an empty one left out."""

    dex = metadata.get(DEX_META_KEY) if isinstance(metadata, dict) else None
    if not isinstance(dex, dict):
        return {}
    return {
        str(key): value for key, value in dex.items() if value not in (None, "", [], {})
    }


def _field_hash(canonical: Any) -> str:
    return content_hash(json.dumps(canonical, sort_keys=True, default=str))


#: Lists whose order says nothing. A grain is a set of columns, and a population
#: is the conjunction of its filters, each over a set of values; reordering any
#: of them in the YAML restates the same declaration. Every other list keeps its
#: order, because dex cannot know an order is meaningless in a field it does not
#: define.
_UNORDERED = {("grain",), ("population", "filters"), ("assumptions",)}
_UNORDERED_VALUES = {"includes", "excludes"}


def _canonical(field: str, value: Any, path: tuple[str, ...] = ()) -> Any:
    """``value`` with formatting and ordering that carry no meaning removed.

    Whitespace inside a string is collapsed, so a description reflowed from a
    plain scalar into a folded block (``>``) is not a change. Mapping order is
    already discarded by the ``sort_keys`` dump that follows.
    """

    path = path or (field,)
    if isinstance(value, str):
        return " ".join(value.split())
    if isinstance(value, dict):
        return {
            str(key): _canonical(field, item, (*path, str(key)))
            for key, item in value.items()
        }
    if isinstance(value, list):
        items = [_canonical(field, item, path) for item in value]
        if path in _UNORDERED or path[-1] in _UNORDERED_VALUES:
            items.sort(key=lambda item: json.dumps(item, sort_keys=True, default=str))
        return items
    return value


def _semantic_model_def(entry: dict[str, Any], path: str) -> SemanticModelDef:
    model_match = REF_PATTERN.search(str(entry.get("model", "")))
    dimensions = [d for d in entry.get("dimensions") or [] if isinstance(d, dict)]
    measures = [m for m in entry.get("measures") or [] if isinstance(m, dict)]
    entities = [e for e in entry.get("entities") or [] if isinstance(e, dict)]

    def mapping_of(entries: list[dict[str, Any]]) -> dict[str, str | None]:
        return {
            e["name"]: physical_column(e)
            for e in entries
            if isinstance(e.get("name"), str)
        }

    return SemanticModelDef(
        name=entry["name"],
        path=path,
        content_sha256=_definition_hash(entry),
        model_ref=model_match.group(1) if model_match else None,
        entities=mapping_of(entities),
        dimensions=mapping_of(dimensions),
        categorical_dimensions={
            name: column
            for name, column in mapping_of(
                [
                    d
                    for d in dimensions
                    if str(d.get("type", "")).lower() == "categorical"
                ]
            ).items()
            if column is not None
        },
        measures=mapping_of(measures),
    )


def _metric_def(entry: dict[str, Any], path: str) -> MetricDef:
    measures, metrics = metric_inputs(entry)
    return MetricDef(
        name=entry["name"],
        path=path,
        content_sha256=_definition_hash(entry),
        input_measures=measures,
        input_metrics=metrics,
    ).annotate(native_annotations(entry_meta(entry)))
