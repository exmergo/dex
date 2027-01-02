"""The exploration cache: dex's own scratch state, which is NOT the source of truth.

The source of truth is the dbt project (see dbt_project.py). This cache holds only
what the dbt project has no home for: exploration artifacts (column profiles, PII
flags, inferred relationships, candidate keys, grain candidates, rankings, and
data-quality observations). It informs dex's proposals; it is never authoritative.
Discard it and nothing canonical is lost: dex re-derives the cache from the dbt
project and the warehouse.

This module is the cache's shape. Where it is persisted is a backend choice that
lives behind the storage contract (see storage/base.py). Secrets never live here.
"""

from __future__ import annotations

import math
import re
from enum import Enum
from typing import Annotated, Any, Literal

from pydantic import (
    BaseModel,
    Field,
    PlainSerializer,
    model_serializer,
    model_validator,
)

from .project_definitions import DeclaredHistory
from .recognized_log import RecognizedLog

# Bump when the stored cache shape changes in a way old readers cannot handle.
#
# 4 added `Dataset.key_evidence` and, with it, changed what `candidate_keys`
# means: it was every combination measured unique, and it is now every one that
# survived artifact suppression. An older reader handed a version-4 cache is
# fine, since an unknown key is ignored. The direction that breaks is a current
# reader handed a version-3 one, where a suppressed combination still reads as a
# ranked candidate and an empty `key_evidence` is indistinguishable from "this
# run suppressed nothing". So a pre-4 profile is treated as stale rather than
# reused (see `_split_fresh_stale`), and the cache heals on the next profile.
#
# 5 added `Dataset.findings` (#291): the null-fraction and nullable-grain
# verdicts `explore profile` now reports instead of leaving a caller to notice
# them among every column's own `null_fraction`. A pre-5 profile predates the
# check and would read as "nothing found" rather than "never computed", so it
# is treated as stale the same way a pre-4 one is.
CACHE_SCHEMA_VERSION = 5


class PIICategory(str, Enum):
    NAME = "name"
    EMAIL = "email"
    PHONE = "phone"
    ADDRESS = "address"
    GOVERNMENT_ID = "government_id"
    FINANCIAL = "financial"
    CREDENTIAL = "credential"
    LOCATION = "location"
    DOB = "date_of_birth"
    # Free-text fields (comments, notes, message bodies) reliably carry names and
    # contact details even though the column name itself is not a PII token.
    FREE_TEXT = "free_text"
    OTHER = "other"


class ShapeRefinement(str, Enum):
    """What the value-shape evidence said about a generic ``*_name`` flag (#647).

    Each names the rule that decided the flag's confidence, so a flag that held
    says why it held: ``no_evidence`` (no shape statistic came back),
    ``person_shape`` (raised: half the values look like "Given Surname"),
    ``partial_person_shape`` (some values look like people, so it stands),
    ``reference_vocabulary``, ``label_text``, ``enumeration`` and
    ``organization`` (each de-rated: a closed all-caps vocabulary, long labels, a
    small set of repeated values, values ending in an organization suffix), and
    ``unsettled`` (no rule decided, so it stands).
    """

    NO_EVIDENCE = "no_evidence"
    PERSON_SHAPE = "person_shape"
    PARTIAL_PERSON_SHAPE = "partial_person_shape"
    REFERENCE_VOCABULARY = "reference_vocabulary"
    LABEL_TEXT = "label_text"
    ENUMERATION = "enumeration"
    ORGANIZATION = "organization"
    UNSETTLED = "unsettled"


class PIIFlag(BaseModel):
    """PII recorded as (column, category, confidence). Never an example value.

    There is intentionally no field for a sample value, so PII can be flagged but
    never surfaced. The flag is what propagates into emitted dbt (model and column
    `meta`). ``refinement`` is set only on a generic ``*_name`` flag the
    profiling scan refined against value shape, and is left out of the serialized
    flag otherwise, so every other flag keeps its two fields.
    """

    category: PIICategory
    confidence: float = Field(ge=0.0, le=1.0)
    refinement: ShapeRefinement | None = None

    @model_serializer(mode="wrap")
    def _drop_unset_refinement(self, handler: Any) -> dict[str, Any]:
        data = handler(self)
        if isinstance(data, dict) and data.get("refinement") is None:
            data.pop("refinement", None)
        return data


def spell_non_finite(value: Any) -> Any:
    """Spell NaN and the infinities as text, at any depth of a collection.

    JSON has no number for them, and pydantic writes each as ``null``, which
    reads as a missing value.
    """

    if isinstance(value, float) and not math.isfinite(value):
        if math.isnan(value):
            return "NaN"
        return "Infinity" if value > 0 else "-Infinity"
    if isinstance(value, dict):
        return {key: spell_non_finite(item) for key, item in value.items()}
    if isinstance(value, list):
        return [spell_non_finite(item) for item in value]
    return value


#: A value read from the warehouse: a number in Python, spelled by
#: :func:`spell_non_finite` only where it is written as JSON.
WarehouseValue = Annotated[Any, PlainSerializer(spell_non_finite, when_used="json")]


class ValueCount(BaseModel):
    """One distinct value's frequency, part of a reported value domain."""

    value: WarehouseValue
    count: int


class ValueDomain(BaseModel):
    """A column's value domain: distinct values by frequency, capped.

    ``elided`` is the number of additional distinct values beyond the cap
    (0 when the column's full domain fit). Never populated for a PII-flagged
    column, at any confidence -- see `_probe_value_domains` in
    `explore/profile.py`.
    """

    values: list[ValueCount]
    elided: int = 0


class KeyEvidence(BaseModel):
    """Why one column combination is, or is not, reported as a key.

    ``candidate_keys`` is ranked but says nothing about why, and a caller who
    cannot tell a real key from filler is worse served by several candidates
    than by one named defect and none. This is where the reasoning lives.

    ``status`` is the only discriminator a consumer needs. ``reason`` is prose
    rather than a code, because the set of causes is open and a new one should
    not need a contract change and an exhaustive match in every consumer; the
    sentences are engine-authored templates over column names and counts, never
    a customer string and never a column value.

    The reported entries appear in the same order as ``candidate_keys``, which
    is what keeps the two fields from drifting; the suppressed ones follow.
    """

    columns: list[str]
    status: Literal["reported", "suppressed"]
    reason: str


class ProfileFinding(BaseModel):
    """One column worth a caller's attention, ordered by severity.

    Every column already carries its own `null_fraction`; on a wide table with
    many legitimately-nullable columns that field alone does not say which one
    matters (#291). This is the answer to "which one", not a new measurement:
    `code` is a short, matchable discriminator (`fully_null_column`,
    `mostly_null_column`, `nullable_grain_column`) and `detail` is the prose a
    caller reads. `severity` is `high`, `medium`, or `low`; the list a dataset
    carries is sorted by severity, high first, so a caller reading only the
    front of it still sees what matters most.
    """

    column: str
    code: str
    severity: Literal["high", "medium", "low"]
    detail: str


class ColumnProfile(BaseModel):
    """Aggregate-derived understanding of one column, built from SQL aggregates and
    never from raw rows in context."""

    name: str
    data_type: str
    nullable: bool = True
    null_fraction: float | None = None
    distinct_count: int | None = None
    distinct_count_exact: bool = False
    is_unique: bool | None = None
    min_value: WarehouseValue = None
    max_value: WarehouseValue = None
    pii: PIIFlag | None = None
    #: The category the name detector matched before a `pii_overrides` entry in
    #: `.dex/config.yml` suppressed it: the audit trail that a human, not the
    #: detector, cleared this column. None when no override applied or the
    #: detector matched nothing.
    pii_overridden: PIICategory | None = None
    value_domain: ValueDomain | None = None
    #: Temporal continuity (#206): the range between min and max at a
    #: detected granularity ("day" | "month" | "hour") against how many of
    #: those periods are actually present. ``None`` outside a date/timestamp
    #: column, or when there isn't enough evidence (e.g. min/max absent).
    #: The statistic is neutral -- a genuinely sparse event-timestamp column
    #: reports large numbers here without being flagged as broken.
    temporal_granularity: str | None = None
    temporal_span: int | None = None
    temporal_distinct_periods: int | None = None
    temporal_missing_periods: int | None = None
    temporal_largest_gap: int | None = None


class DeclaredColumn(BaseModel):
    """One column's meaning as its model's declaration states it (#498)."""

    name: str
    role: str | None = None
    unit: str | None = None
    additivity: str | None = None
    references: str | None = None


class DeclaredFilter(BaseModel):
    """One filter of a declared population. ``includes``/``excludes`` are None
    where the declaration states none or where they were withheld."""

    column: str
    includes: list[str | int | float | bool] | None = None
    excludes: list[str | int | float | bool] | None = None


class DeclaredParent(BaseModel):
    """The entity a model's rows are drawn from (#857). Names only, never a
    value, so nothing here is withheld. The key is two ordered lists rather than
    a mapping, so a payload path never carries a column name."""

    model: str
    columns: list[str]
    parent_columns: list[str]


class DeclaredRows(BaseModel):
    """Which rows a model keeps, as its declaration states it."""

    rule: str | None = None
    filters: list[DeclaredFilter] = Field(default_factory=list)
    parent: DeclaredParent | None = None

    @model_serializer(mode="wrap")
    def _omit_absent_parent(self, handler):
        # A population with no declared parent reads as it always has.
        data = handler(self)
        if isinstance(data, dict) and data.get("parent") is None:
            data.pop("parent", None)
        return data


class DatasetDeclaration(BaseModel):
    """The project's declaration of the model built on this relation (#498).

    Folded in by ``explore --use-project`` at output time and never cached: a
    declaration is the repository's current word, so it is read again on every
    run rather than served from a profile that may predate an edit to it.

    ``grain_status`` compares the declared grain with what measurement found:
    ``proven`` (a measured key is exactly the declared grain), ``contradicted``
    (a single declared column profiled with duplicates), ``unmeasured``
    (nothing measured either way, the usual case for a composite grain),
    ``missing_columns`` (the relation lacks a declared column, so the grain was
    not applied), or ``unprofiled``. None where no grain is declared.
    ``withheld_fields`` names declaration fields left out because they carry
    values (values-free mode, or a filter on a PII-flagged column).
    """

    model: str
    source: str
    grain: list[str] | None = None
    grain_status: (
        Literal["proven", "contradicted", "unmeasured", "missing_columns", "unprofiled"]
        | None
    ) = None
    population: DeclaredRows | None = None
    columns: list[DeclaredColumn] = Field(default_factory=list)
    elided_column_count: int = 0
    withheld_fields: list[str] = Field(default_factory=list)
    history: DeclaredHistory | None = None


class Dataset(BaseModel):
    """A physical object in the warehouse (table or view), fully namespaced.

    ``identifier`` is the connector-normalized fully-qualified name (BigQuery
    project.dataset.table, Snowflake/Postgres/DuckDB database.schema.table,
    Databricks Unity Catalog catalog.schema.table). Namespace normalization is an
    adapter responsibility.
    """

    identifier: str
    object_type: str = "table"
    row_count: int | None = None
    byte_size: int | None = None
    columns: list[ColumnProfile] = Field(default_factory=list)
    candidate_keys: list[list[str]] = Field(default_factory=list)
    grain: list[str] | None = None
    #: Column combinations proven unique by an exact profile-time probe, best
    #: candidate first. Kept separate from ``candidate_keys`` (which the
    #: annotation pass recomputes from column stats) so the proof survives
    #: re-annotation and its provenance stays distinct from derived signals.
    composite_keys: list[list[str]] = Field(default_factory=list)
    #: Why each combination is or is not a key, reported entries first and in
    #: ``candidate_keys`` order. Empty on a profile written before this existed;
    #: the cache schema version is what tells those apart from a run that
    #: suppressed nothing.
    key_evidence: list[KeyEvidence] = Field(default_factory=list)
    rank_score: float | None = None
    data_quality: list[str] = Field(default_factory=list)
    #: Structured, severity-ordered column findings (#291): a fully- or
    #: mostly-NULL column, or a nullable column in the reported grain. Additive
    #: to `data_quality`'s free-text notes and to each column's own
    #: `null_fraction`, never a replacement for either.
    findings: list[ProfileFinding] = Field(default_factory=list)
    profiled_at: str | None = None
    #: Whether ``row_count`` is an exact count. ``None`` means the count was not
    #: reclassified: a profiled dataset's count is the exact count the profile
    #: stored, and an unprofiled one is whatever the catalog held. ``False``
    #: where a snapshot replaced that count with a catalog estimate and left
    #: ``profiled_at`` in place for the column statistics.
    row_count_exact: bool | None = None
    #: The semantic models that sit on this relation, from the project's own
    #: semantic layer. This is the physical catalog's half of a link the semantic
    #: catalog carries in the other direction, and it is what makes "is this table
    #: load-bearing" answerable from the map: a relation several metrics are built
    #: on is a different object from one nothing reads, and the two are
    #: indistinguishable by row count and PII flags alone. Empty means the layer
    #: exposes it through no model **or** that no project was read, which is why
    #: it is folded in only under `--use-project` and stated in the payload rather
    #: than inferred from its absence.
    semantic_models: list[str] = Field(default_factory=list)
    #: Written by a profile in values-free mode (#591), which keeps no column
    #: value: ``min_value``, ``max_value`` and ``value_domain`` are absent on every
    #: column. A profile outside that mode treats such an entry as stale and scans
    #: again, so it is never served as though it were complete. Defaults to
    #: False, so a cache written before it reads as complete, which it is.
    values_withheld: bool = False
    #: The project's declaration of this relation's model (#498), set only on the
    #: copies ``explore --use-project`` returns and excluded from every dump, so
    #: the cache document never carries it.
    declaration: DatasetDeclaration | None = Field(default=None, exclude=True)
    #: The raw log a source declares this relation to be (#2112), under the same
    #: rule: only on a returned copy, never in the cache. Names and counts alone.
    raw_log: dict[str, Any] | None = Field(default=None, exclude=True)

    @model_validator(mode="after")
    def _withhold_elementary_values(self) -> Dataset:
        """Drop any value a column of Elementary's schema holds (#1310).

        On every dataset built or loaded, so a profile cached before the
        profiler withheld them, or carried untouched through a merge, never
        serves a minimum, maximum or value domain for them. The cache's version
        does not decide it, since a merge restamps the profiles it carries.
        """

        from .guards.elementary_values import withheld_columns

        held = withheld_columns(self.identifier, (c.name for c in self.columns))
        for col in self.columns:
            if col.name in held:
                col.min_value = None
                col.max_value = None
                col.value_domain = None
        return self

    def notable_columns(
        self,
        join_columns: set[str] | None = None,
        *,
        everything: bool = False,
    ) -> tuple[list[tuple[ColumnProfile, str | None]], int]:
        """The columns worth reporting about this dataset, with the role each plays.

        A dataset knows which of its own columns carry meaning: the ones that
        establish its grain, the ones that key it, the ones a join lands on, and
        the ones flagged as personal data. Everything else is schema, and
        reporting it is the enumeration dex exists not to do.

        Returns each kept column paired with its role (``"grain"``, ``"key"``,
        ``"join"``, or ``None`` for a column kept only because it is flagged or
        because it almost keys the table) and the number dropped, so a caller
        can always say how much it did not show. ``everything`` keeps every
        column and still assigns the roles.

        A column named by a **suppressed** ``key_evidence`` entry is kept, with
        no role, because it is the subject of the grain verdict on exactly the
        tables that have no grain: a map reporting "order_item_id is not unique"
        while omitting ``order_item_id`` from the columns would be answering
        past the question. It gets no role because it is not a key; claiming one
        is the thing the suppression exists to stop. Only suppressed entries are
        read, and each names a single anchor column rather than the partners it
        was paired with, so this cannot pull filler columns in.

        ``join_columns`` is supplied rather than derived, because which joins are
        in view is the caller's question: a diagram marks FK against the edges it
        actually drew, and a map marks it against every edge in the cache.

        Warehouse column order is preserved rather than sorted: it is how the
        table reads in every other tool, and it is already stable in the cache.
        """

        keyed = {c.lower() for group in self.candidate_keys for c in group}
        keyed |= {c.lower() for group in self.composite_keys for c in group}
        grain = {c.lower() for c in (self.grain or [])}
        joins = {c.lower() for c in (join_columns or ())}
        near_keys = {
            c.lower()
            for entry in self.key_evidence
            if entry.status == "suppressed"
            for c in entry.columns
        }

        kept: list[tuple[ColumnProfile, str | None]] = []
        dropped = 0
        for column in self.columns:
            lowered = column.name.lower()
            if lowered in grain:
                role: str | None = "grain"
            elif lowered in joins:
                role = "join"
            elif lowered in keyed or column.is_unique is True:
                role = "key"
            else:
                role = None
            if (
                role is None
                and column.pii is None
                and lowered not in near_keys
                and not everything
            ):
                dropped += 1
                continue
            kept.append((column, role))
        return kept, dropped

    def columns_with_findings(
        self, *, everything: bool = False
    ) -> tuple[list[ColumnProfile], int]:
        """The columns of this dataset worth showing by default in `explore
        profile`'s payload: the ones its own checks already flagged, so the
        verdict a caller asked for -- grain, keys, data quality -- is not the
        part 107 columns of schema push past a truncating harness's cutoff.

        Deliberately not `notable_columns`: that method is shared with `map`
        and `diagram`, where "notable" means a grain/key/join/PII role, and
        widening it to include null fraction and data-quality mentions would
        change what those two commands consider notable too. This predicate
        is `profile`'s own.

        A column carries a finding if it is PII-flagged, has a non-zero null
        fraction, is a member of a candidate or composite key (or is itself
        proven unique), carries a reported value domain (a low-cardinality
        enumeration the profiler specifically computed, so its presence is
        already the profiler saying this column is worth a look), or is
        named in one of this dataset's own `data_quality` sentences. The
        last check is a word-boundary match against the joined notes, not a
        raw substring (a column named `am` must not match `amount`), and it
        can still over-include a column merely mentioned in a note about a
        different one. That is the safe direction to be wrong in: the
        predicate exists so a real finding is never the reason it gets
        truncated away, not to be a precise finding-to-column index.
        ``everything`` keeps every column.

        Needs no ``key_evidence`` check of its own: a suppressed entry's
        anchor is a column with duplicates, so it is already named in one of
        this dataset's ``data_quality`` sentences and kept by the last rule
        below. That is also why the suppression prose names only the anchor and
        never the partners it was paired with; naming those would pull four
        columns back in through the same rule, which is exactly the payload
        bloat the finding summary removed.
        """

        keyed = {c.lower() for group in self.candidate_keys for c in group}
        keyed |= {c.lower() for group in self.composite_keys for c in group}
        note_text = " ".join(self.data_quality)

        kept: list[ColumnProfile] = []
        dropped = 0
        for column in self.columns:
            has_finding = (
                column.pii is not None
                or bool(column.null_fraction)
                or column.name.lower() in keyed
                or column.is_unique is True
                or column.value_domain is not None
                or re.search(rf"\b{re.escape(column.name)}\b", note_text, re.IGNORECASE)
                is not None
            )
            if everything or has_finding:
                kept.append(column)
            else:
                dropped += 1
        return kept, dropped


class RelationshipKind(str, Enum):
    DECLARED = "declared"
    INFERRED = "inferred"
    #: Proposed by the opt-in ``--infer-by-overlap`` sweep (issue #220): no
    #: column name matched on either side, so the edge exists only because a
    #: probe measured real value containment between two key-shaped columns.
    #: Kept distinct from INFERRED, which always carries a name-based signal,
    #: so an edge with no naming evidence at all is never presented as
    #: equivalent to one that has some.
    OVERLAP_INFERRED = "overlap_inferred"


class Relationship(BaseModel):
    """A join between two datasets: declared (a project's own statement), inferred
    (a name-based heuristic), or overlap-inferred (a name-blind value-containment
    probe).

    A declared edge has two possible sources and they are equally authoritative: a
    ``relationships`` test, which is the project's claim that a foreign key holds,
    and a semantic layer's shared entity, which is a join the layer will actually
    perform with a key it names per model. ``declared_by`` names the second, whose
    name (the entity) is something a reader can look up and the edge does not
    otherwise carry. It stays unset for a ``relationships`` test, which declares
    exactly the two columns the edge already names, so repeating them there would
    be noise rather than provenance.

    ``verified`` and ``orphan_fraction`` are set by the opt-in ``--verify``
    overlap probe on a DECLARED or INFERRED edge: a name-based join stays a
    guess until measured, and a declared one is a claim the project makes
    about the data, which is measurable for the same reason. An
    OVERLAP_INFERRED edge carries both from the moment it is proposed, since
    the measurement that found it *is* the evidence for its existence; there
    is no unmeasured, name-based prior state for it to start from.

    ``confidence`` means "how sure is dex that this join exists", so a later
    ``--verify`` measurement moves it only on an INFERRED edge. A declared one
    sits at 1.0 and stays there; when its probe disagrees, that is a finding
    about the warehouse or the declaration, not weaker evidence for the edge
    (issue #163). An OVERLAP_INFERRED edge's confidence is set once, from the
    containment the discovery probe measured, and a later ``--verify`` pass
    leaves it alone the same way it leaves a declared edge's 1.0 alone.
    """

    from_dataset: str
    from_columns: list[str]
    to_dataset: str
    to_columns: list[str]
    kind: RelationshipKind = RelationshipKind.INFERRED
    confidence: float | None = None
    verified: bool = False
    orphan_fraction: float | None = None
    declared_by: str | None = None
    #: Every channel that made the declared claim. ``declared_by`` remains the
    #: legacy single semantic handle; this field preserves agreement provenance.
    declaration_sources: list[str] = Field(default_factory=list)


def match_identifier(name: str, known: list[str]) -> list[str]:
    """All fully-qualified identifiers that ``name`` could mean, case-insensitive.

    Accepts an exact identifier, a dotted suffix (``schema.table``), or a bare
    object name. Shared by everything that maps user- or agent-supplied names to
    warehouse identifiers, so profile arguments and query table references
    resolve identically.
    """

    q = name.lower()
    matches = [
        ident
        for ident in known
        if ident.lower() == q
        or ident.lower().endswith(f".{q}")
        or ident.rsplit(".", 1)[-1].lower() == q
    ]
    return sorted(set(matches))


def relation_verdict(name: str, live: list[str]) -> str | None:
    """Why a relation absent from ``live`` is absent: ``"foreign"``, ``"missing"``,
    or None when the listing cannot settle it.

    The two answers are different problems with different fixes, and the top-level
    namespace is what separates them. dex's dataset allowlist scopes which schemas
    *within* a connection are inventoried, so a relation in an unlisted schema of a
    connected database is out of the listing's scope, not out of reach: refusing it
    would answer a question dex never asked. A relation in a database the
    connection does not carry at all is the real mismatch, because no allowlist
    could bring it into scope.

    An unqualified name is never adjudicated: it resolves against the session's
    default schema, which the listing does not describe. Callers that cannot settle
    a name must fall back to whatever refusal they would have raised anyway; None
    here means "no opinion", never "fine".
    """

    parts = name.lower().split(".")
    if len(parts) < 2:
        return None
    catalogs: set[str] = set()
    schemas: set[str] = set()
    namespaces: set[str] = set()
    for ident in live:
        listed = ident.lower().split(".")
        if len(listed) < 2:
            continue
        schemas.add(listed[-2])
        namespaces.add(".".join(listed[-3:-1]) if len(listed) >= 3 else listed[-2])
        if len(listed) >= 3:
            catalogs.add(listed[-3])

    if len(parts) >= 3:
        catalog, schema = parts[-3], parts[-2]
        if catalogs and catalog not in catalogs:
            return "foreign"
        return "missing" if f"{catalog}.{schema}" in namespaces else None
    return "missing" if parts[-2] in schemas else None


def tool_version() -> str | None:
    """The running engine's version, for stamping into cache provenance.

    None when it is unknown, never the `0.0.0` a source build without `.git` once
    reported: a stamp is read back to compare engines (#731), and a placeholder
    would compare as a release. See `engine_version.running_version`.
    """

    from .engine_version import running_version

    return running_version()


class CacheProvenance(BaseModel):
    connector: str | None = None
    created_at: str | None = None
    updated_at: str | None = None
    #: The engine that last wrote this cache, re-stamped on every save (see
    #: `ExploreStore.save_cache`), so it is never the engine that first made it.
    tool_version: str | None = Field(default_factory=tool_version)
    #: Namespaces whose complete object inventory contributed to this cache.
    #: A named relation absent from one of these namespaces is known missing;
    #: absence elsewhere is only unknown because ``explore profile`` may write
    #: a deliberately partial cache.  Kept as provenance rather than inferred
    #: from ``datasets`` so a partial profile can never masquerade as inventory.
    inventory_namespaces: list[str] = Field(default_factory=list)


class DexCache(BaseModel):
    """The whole exploration cache for one project: what dex has learned about the
    warehouse, used to inform proposals against the dbt project. Not canonical."""

    schema_version: int = CACHE_SCHEMA_VERSION
    datasets: list[Dataset] = Field(default_factory=list)
    relationships: list[Relationship] = Field(default_factory=list)
    provenance: CacheProvenance = Field(default_factory=CacheProvenance)
    #: The raw logs recognized by their column names (#2114), with the contract the
    #: warehouse's own ledger gives each. A measurement, unlike a declaration, so it
    #: is kept: the staging scaffold reads the cache and no warehouse.
    recognized_logs: list[RecognizedLog] = Field(default_factory=list)

    def ranked_datasets(
        self,
        *,
        profiled_only: bool = True,
        connected_only: bool = False,
        relationships: list[Relationship] | None = None,
    ) -> list[Dataset]:
        """The datasets worth reporting, best first.

        An empty ``columns`` list is the codebase's own test for "inventoried but
        never profiled" (see ``_compose_datasets``), so ``profiled_only`` is the
        difference between an object that can say something about itself and one
        that cannot.

        ``connected_only`` is a separate question, and callers genuinely differ on
        it. A diagram wants it: an isolated box with no edge is a box that says
        nothing about the model. A findings payload does not: an isolated object
        that carries four PII flags and an empty-table warning is exactly a
        finding, and dropping it would leave the envelope's own
        ``pii_column_count`` contradicting the objects beside it. ``relationships``
        names the edges connectivity is read over, for a caller that draws only
        some of the cache's (a diagram leaving endpoints out, #1494); the cache's
        own by default.

        Order is rank first and identifier second, never cache order, so the same
        cache reports byte-identically however its datasets happen to be stored.
        """

        edges = self.relationships if relationships is None else relationships
        connected = {r.from_dataset.lower() for r in edges}
        connected |= {r.to_dataset.lower() for r in edges}
        candidates = [
            d
            for d in self.datasets
            if (d.columns or not profiled_only)
            and (not connected_only or d.identifier.lower() in connected)
        ]
        return sorted(candidates, key=lambda d: (-(d.rank_score or 0.0), d.identifier))


def mask_overridden(cache: DexCache, override_paths: set[str]) -> DexCache:
    """Apply config overrides to a loaded cache in memory, so an override takes
    effect at query time immediately instead of demanding a re-profile (a billed
    scan on metered connectors). The persisted cache is untouched; the next
    profile writes the override through durably."""

    if not override_paths:
        return cache
    for dataset in cache.datasets:
        for column in dataset.columns:
            if (
                column.pii is not None
                and f"{dataset.identifier}.{column.name}".lower() in override_paths
            ):
                column.pii_overridden = column.pii.category
                column.pii = None
    return cache


def join_columns_by_dataset(
    relationships: list[Relationship],
) -> dict[str, set[str]]:
    """Columns that carry a join, per lowered dataset identifier, for the FK role.

    Takes the relationships in view rather than reading a whole cache, so a
    caller that narrowed its edges marks FK against what it kept rather than
    against edges it dropped.
    """

    columns: dict[str, set[str]] = {}
    for rel in relationships:
        columns.setdefault(rel.from_dataset.lower(), set()).update(
            c.lower() for c in rel.from_columns
        )
        columns.setdefault(rel.to_dataset.lower(), set()).update(
            c.lower() for c in rel.to_columns
        )
    return columns
