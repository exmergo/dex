"""Explore: candidate keys, grain, and declared/inferred joins.

Inference is metadata-only: it reads the profiles already gathered (names, types,
uniqueness signals) and never scans data, which keeps it free at the cost of
confidence, so every inferred join carries a confidence the agent can weigh. The
one deliberate exception is the opt-in ``--verify`` pass
(:func:`verify_relationships`), which measures the actual key overlap with
bounded, engine-authored aggregate probes, batched by child relation so a table
is read once per statement rather than once per join (:func:`probe_batches`).
Declared joins come from the project, from two channels that are equally
authoritative and that this module keeps apart: a ``relationships`` test
(:func:`declared_relationships`) and a semantic layer's shared entity
(:func:`semantic_relationships`). Absent a project
they are simply empty, since explore is designed to work without one. They are
probed too: a declaration is a claim about the data, so it is measurable, and only
what the measurement may *change* differs by kind (see
:func:`verify_relationships`).
"""

from __future__ import annotations

import re
from typing import NamedTuple

from ..adapters.base import Adapter, is_temporal_type
from ..cache import (
    ColumnProfile,
    Dataset,
    KeyEvidence,
    ProfileFinding,
    Relationship,
    RelationshipKind,
    match_identifier,
)
from ..config import EntityAffixes
from ..dbt_project import ProjectDefinitions
from ..envelope import failure_text
from ..errors import WarehouseQueryError
from ..model_versions import split_label
from ..progress import ProgressReporter
from ..semantic_catalog import EntityJoin
from .profile import (
    KEY_MEMBER_ANCHOR,
    NEAR_UNIQUE_RATIO,
    format_uniqueness_fraction,
    key_member_verdict,
    uniqueness_shortfall,
)

# Warehouse-layer prefixes stripped from a table name before entity matching, so
# RAW_HOSTS, stg_races, and dim_customers all match FKs named after the bare entity.
_LAYER_PREFIX = re.compile(r"^(raw|stg|src|dim|fct|fact|mart|int)_", re.IGNORECASE)

# Suffixes that make a column id-shaped. `id` is the common convention; `key` is
# just as common in dimensional models (`customer_key` surrogate keys) and is the
# *only* FK convention in some warehouses (TPC-H: `o_custkey`, `l_orderkey`, ...).
# A new convention (e.g. a shop that suffixes `_pk`/`_fk`) is a one-line addition
# here, not a rewrite of the three shapes below.
_ID_SUFFIXES = ("id", "key")

# A short table-alias prefix on a key column, stripped before comparing FK and
# parent-key names so an alias convention (TPC-H: `o_custkey` vs `c_custkey`)
# doesn't hide a shared suffix. Bounded to 3 chars so a genuine entity name
# (`customer_id`) is never mistaken for an alias.
_COLUMN_ALIAS_PREFIX = re.compile(r"^[a-z]{1,3}_", re.IGNORECASE)

# A single-column key name held, verbatim, by this many or more datasets is a
# naming convention rather than a specific entity's identifier: CDC exports
# from Firestore/Mongo/DynamoDB-style sources routinely name every
# collection's own id column identically (`document_id` in all ~90 of them),
# and two tables merely sharing that name is not evidence they're related.
# Below this, a shared name is still a useful same-named-FK signal; at or
# above it, matching on the bare name alone degenerates into a near-complete
# cross product on this class of source (issue #77). Only the same-named-FK
# tier of `_match_parent` needs this guard: the entity-name tier already ties
# a match to one specific parent by name, and the dealiased tier already
# refuses a match that collapses to a bare suffix, so neither is vulnerable to
# a name that's merely popular.
_GENERIC_NAME_MIN_HOSTS = 3

# A trailing table-version marker (`_v2`, `_v3`, ...), stripped unconditionally
# when the configured `EntityAffixes` don't resolve a match on their own. This
# is a structural convention (like the `_ID_SUFFIXES` shapes), not a
# house-specific word, so it isn't part of the configurable affix lists.
_VERSION_SUFFIX = re.compile(r"_v\d+$", re.IGNORECASE)


class SuppressedMatch(NamedTuple):
    """A same-named-FK match withheld because the shared name is too generic
    to trust (see `_GENERIC_NAME_MIN_HOSTS`). Recorded so a caller can report
    what inference declined to verify, and why, instead of silently doing
    less."""

    shared_name: str
    host_count: int


class AffixMatch(NamedTuple):
    """A join matched only after stripping a configured entity affix (see
    `EntityAffixes`) from the parent's table name, because the exact-name tier
    missed. Recorded so a caller can report when a match relied on
    affix-stripping rather than an exact entity name; scored lower than an
    exact match to the same key (issue #208)."""

    child_column: str
    parent: str
    stripped_to: str


def _strip_configured_affixes(name: str, affixes: EntityAffixes) -> str:
    """Lowercased ``name`` with configured prefixes/suffixes, and a trailing
    version marker, stripped repeatedly until none remain.

    Repetition (rather than one pass) is what lets a name layered with more
    than one convention reduce fully: `conversation_history_data` sheds
    `_data` and then `_history` in two passes of the same suffix loop, in
    whatever order the config lists them.
    """

    stripped = name.lower()
    changed = True
    while changed:
        changed = False
        version = _VERSION_SUFFIX.search(stripped)
        if version is not None and version.start() > 0:
            stripped = stripped[: version.start()]
            changed = True
            continue
        for suffix in affixes.suffixes:
            tail = f"_{suffix.lower()}"
            if stripped.endswith(tail) and len(stripped) > len(tail):
                stripped = stripped[: -len(tail)]
                changed = True
                break
        if changed:
            continue
        for prefix in affixes.prefixes:
            head = f"{prefix.lower()}_"
            if stripped.startswith(head) and len(stripped) > len(head):
                stripped = stripped[len(head) :]
                changed = True
                break
    return stripped


def fk_stem(column_name: str) -> str | None:
    """The entity stem of an id-shaped column, or None if not id-shaped.

    Recognizes each suffix in :data:`_ID_SUFFIXES` in the three naming shapes
    seen in real warehouses: underscore-separated, any case (`customer_id`,
    `HOST_ID`, `nation_key`), camelCase (`raceId`, `customerKey`), and a
    trailing suffix with no separator at all. The no-separator shape is only
    accepted for `key`: TPC-H's own FK convention is exactly that (`CUSTKEY`,
    `NATIONKEY`), and unlike `id` it isn't the tail of ordinary English words
    (`PAID`, `VALID`, `GRID`), so `HOSTID` stays ambiguous and skipped while
    `CUSTKEY` doesn't. A bare `id` or `key` is a key, not a foreign key, so it
    has no stem.
    """

    if column_name.lower() in _ID_SUFFIXES:
        return None
    for suffix in _ID_SUFFIXES:
        if re.search(rf"(?<=.)_{suffix}$", column_name, re.IGNORECASE):
            return column_name[: -(len(suffix) + 1)]
        camel_suffix = suffix[0].upper() + suffix[1:]
        if re.search(rf"(?<=[a-z0-9]){camel_suffix}$", column_name):
            return column_name[: -len(suffix)]
    if re.search(r"(?<=[A-Za-z0-9])KEY$", column_name, re.IGNORECASE):
        return column_name[:-3]
    return None


def _dealias(column_name: str) -> str:
    """Lowercased column name with a short table-alias prefix stripped."""

    return _COLUMN_ALIAS_PREFIX.sub("", column_name.lower())


def entity_of(table_name: str) -> str:
    """The entity a table represents: layer prefix stripped, singularized, lowered."""

    return _singularize(_LAYER_PREFIX.sub("", table_name)).lower()


def is_id_shaped(column_name: str) -> bool:
    return column_name.lower() in _ID_SUFFIXES or fk_stem(column_name) is not None


def candidate_keys(dataset: Dataset) -> list[list[str]]:
    """Candidate keys: single columns first, proven composites after.

    Single-column keys are unique and non-null columns; uniqueness on
    near-unique columns is escalated to an exact COUNT(DISTINCT) at profile
    time (``distinct_count_exact``), so these are proven where it matters,
    while a column whose uniqueness still rests on the approximate count is a
    signal, not a proof. Composite keys come from ``dataset.composite_keys``,
    each one proven by an exact distinct-combination probe at profile time.
    """

    singles = [
        [col.name]
        for col in dataset.columns
        if col.is_unique and (col.null_fraction in (0.0, None))
    ]
    return singles + [list(key) for key in dataset.composite_keys]


def detect_grain(dataset: Dataset) -> list[str] | None:
    """The most likely grain: prefer an ``id`` / ``<entity>_id`` single-column
    candidate key, else the unique column with the smallest cardinality. A
    composite key is the grain only when no single column is one (the fact
    table shape); composites arrive best-ranked first from the profile probe.
    None if no key at all."""

    keys = candidate_keys(dataset)
    singles = [key for key in keys if len(key) == 1]
    if not singles:
        composites = [key for key in keys if len(key) > 1]
        return composites[0] if composites else None
    entity = entity_of(dataset.identifier.rsplit(".", 1)[-1])
    for key in singles:
        name = key[0].lower()
        if name in ("id", f"{entity}_id", f"{entity}id") or is_id_shaped(key[0]):
            return key
    # Fall back to the lowest-cardinality unique column.
    by_card = sorted(
        singles,
        key=lambda k: _distinct_of(dataset, k[0]) or float("inf"),
    )
    return by_card[0]


def _key_host_counts(keyed: dict[str, list[list[str]]]) -> dict[str, int]:
    """How many distinct datasets hold each single-column key name (lowercased).

    A name held as a key by only one or two datasets is a specific entity's own
    identifier; held by many, it is a naming convention rather than a reference
    (see `_GENERIC_NAME_MIN_HOSTS`). Metadata-only: derived entirely from the
    candidate keys already computed at profile time, no extra queries.
    """

    counts: dict[str, int] = {}
    for keys in keyed.values():
        names = {k[0].lower() for k in keys if len(k) == 1}
        for name in names:
            counts[name] = counts.get(name, 0) + 1
    return counts


def _namespace_parts(identifier: str) -> tuple[str | None, str | None, str]:
    """Split an identifier into (catalog, schema, table), lowercased."""

    parts = identifier.rsplit(".", 2)
    if len(parts) == 3:
        return parts[0].casefold(), parts[1].casefold(), parts[2].casefold()
    if len(parts) == 2:
        return None, parts[0].casefold(), parts[1].casefold()
    return None, None, parts[0].casefold()


def _namespace_affinity(child_id: str, parent_id: str) -> int:
    """Namespace proximity rank between child and parent (0 is closest, 2 is furthest).

    0: same catalog and schema (or same schema when catalog is absent)
    1: same catalog, different schema
    2: different catalog or cross-namespace
    """

    child_cat, child_sch, _ = _namespace_parts(child_id)
    parent_cat, parent_sch, _ = _namespace_parts(parent_id)

    if child_cat is not None and parent_cat is not None:
        if child_cat == parent_cat and child_sch == parent_sch:
            return 0
        if child_cat == parent_cat:
            return 1
        return 2

    if child_sch is not None and parent_sch is not None:
        if child_sch == parent_sch:
            return 0
        return 2

    return 2


def infer_relationships(
    datasets: list[Dataset],
    *,
    suppressed: list[SuppressedMatch] | None = None,
    affixes: EntityAffixes | None = None,
    affix_matches: list[AffixMatch] | None = None,
) -> list[Relationship]:
    """Infer many-to-one joins from column names, type compatibility, and the
    aggregate signals already profiled (uniqueness, distinct counts, min/max).

    A parent whose key is not unique still yields a join, at reduced confidence:
    suppressing it entirely would hide a real join behind a data-quality problem
    that :func:`data_quality_notes` reports separately.

    A same-named-FK match withheld as a generic-name collision (see
    `_GENERIC_NAME_MIN_HOSTS`) is recorded to ``suppressed`` when a caller
    passes a list, so the withheld count and the names involved can be
    reported; the default ``None`` costs nothing extra.

    ``affixes`` (a project's configured :class:`EntityAffixes`, or ``None`` to
    skip the tier entirely) lets a parent whose name carries a house-convention
    suffix or prefix the exact entity-name tier can't see (a CDC history table,
    a landing-zone `_data`/`_raw` suffix, ...) still match, at a base confidence
    kept below the exact tier's; matches made this way are recorded to
    ``affix_matches`` the same way suppressions are.
    """

    keyed = {d.identifier: candidate_keys(d) for d in datasets}
    host_counts = _key_host_counts(keyed)
    relationships: list[Relationship] = []

    for child in datasets:
        for col in child.columns:
            stem = fk_stem(col.name)
            if stem is None:
                continue
            col_matches: list[tuple[Dataset, list[str], float]] = []
            for parent in datasets:
                if parent.identifier == child.identifier:
                    continue
                match = _match_parent(
                    col,
                    stem,
                    parent,
                    keyed[parent.identifier],
                    host_counts,
                    suppressed,
                    affixes,
                    affix_matches,
                )
                if match is not None:
                    to_columns, confidence = match
                    col_matches.append((parent, to_columns, confidence))

            by_entity: dict[str, list[tuple[Dataset, list[str], float]]] = {}
            for parent, to_columns, confidence in col_matches:
                ent = entity_of(parent.identifier.rsplit(".", 1)[-1])
                by_entity.setdefault(ent, []).append((parent, to_columns, confidence))

            for ent_matches in by_entity.values():
                if len(ent_matches) > 1:
                    best_affinity = min(
                        _namespace_affinity(child.identifier, p.identifier)
                        for p, _, _ in ent_matches
                    )
                    for parent, to_columns, conf in ent_matches:
                        affinity = _namespace_affinity(
                            child.identifier, parent.identifier
                        )
                        if affinity > best_affinity:
                            penalty = 0.25 if affinity == 2 else 0.15
                            conf = round(max(0.05, conf - penalty), 4)
                        relationships.append(
                            Relationship(
                                from_dataset=child.identifier,
                                from_columns=[col.name],
                                to_dataset=parent.identifier,
                                to_columns=to_columns,
                                kind=RelationshipKind.INFERRED,
                                confidence=conf,
                            )
                        )
                else:
                    for parent, to_columns, conf in ent_matches:
                        relationships.append(
                            Relationship(
                                from_dataset=child.identifier,
                                from_columns=[col.name],
                                to_dataset=parent.identifier,
                                to_columns=to_columns,
                                kind=RelationshipKind.INFERRED,
                                confidence=conf,
                            )
                        )
    return relationships


def fold_replica_relationships(
    datasets: list[Dataset],
    relationships: list[Relationship],
    dev_schemas: frozenset[str] = frozenset(),
) -> tuple[list[Relationship], int, int]:
    """Fold same-lineage duplicate joins that appear when a dev/replica dataset is
    mapped alongside its source.

    A replica's models mirror source entities and keys, so one real foreign key
    inflates into the source edge, the replica edge, and cross-dataset lookalike
    edges. Returns ``(kept, folded_count, mirrored_object_count)``.

    A replica schema is one whose short name is in ``dev_schemas`` or one that
    structurally mirrors another (the same layer-stripped entity and column set
    living in a second schema). With no replica in scope nothing is folded, so a
    single-dataset map is untouched. Within each lineage signature that a replica
    edge participates in, each child keeps the edges to the parents nearest it
    (:func:`_namespace_affinity`) and the cross-schema lookalikes are dropped,
    including every edge between two tables of one entity in different schemas,
    which are copies of each other rather than a child and its parent.

    Per child rather than one edge per signature (#892): a built model's join to
    the built parent beside it is the one a project can declare, since a
    ``references`` renders ``ref()`` and no ``ref()`` reaches a raw table.
    Collapsing the signature to its source-schema edge dropped every join inside
    the dev schema, so on a warehouse a built foreign key only ever pointed at
    the raw table. Parents tied on affinity are all kept (``stg_customers`` and
    ``dim_customers`` beside a mart), as they are where nothing is folded.
    """

    def schema_of(identifier: str) -> str:
        return identifier.rsplit(".", 1)[0]

    def bare(identifier: str) -> str:
        return identifier.rsplit(".", 1)[-1]

    # Compare case-insensitive short names on both sides: a BigQuery dev_dataset
    # may be configured qualified (`project.dataset`), and Snowflake/Redshift
    # schema identifiers are often cased differently from the configured value.
    dev_short = {s.rsplit(".", 1)[-1].casefold() for s in dev_schemas}

    def is_dev(schema: str) -> bool:
        return schema.rsplit(".", 1)[-1].casefold() in dev_short

    # An entity+columns fingerprint held by more than one schema is a mirrored
    # entity; a dev schema is a replica by declaration even without a structural
    # twin in scope.
    schemas_by_fingerprint: dict[tuple[str, frozenset[str]], set[str]] = {}
    tables_per_schema: dict[str, int] = {}
    present_schemas: set[str] = set()
    for dataset in datasets:
        schema = schema_of(dataset.identifier)
        present_schemas.add(schema)
        key = (
            entity_of(bare(dataset.identifier)),
            frozenset(c.name.lower() for c in dataset.columns),
        )
        schemas_by_fingerprint.setdefault(key, set()).add(schema)
        if dataset.object_type == "table":
            tables_per_schema[schema] = tables_per_schema.get(schema, 0) + 1

    mirrored_schemas: set[str] = {s for s in present_schemas if is_dev(s)}
    for schemas in schemas_by_fingerprint.values():
        if len(schemas) > 1:
            mirrored_schemas |= schemas
    if not mirrored_schemas:
        return relationships, 0, 0

    # Canonical schema: prefer a non-dev schema, then the one with the most base
    # tables (a source has tables where a replica has staging views), then name.
    canonical = min(
        mirrored_schemas,
        key=lambda s: (is_dev(s), -tables_per_schema.get(s, 0), s),
    )
    replica_schemas = mirrored_schemas - {canonical}
    mirrored_object_count = sum(
        1 for d in datasets if schema_of(d.identifier) in replica_schemas
    )

    def replica_endpoints(rel: Relationship) -> int:
        return sum(
            schema_of(endpoint) in replica_schemas
            for endpoint in (rel.from_dataset, rel.to_dataset)
        )

    def signature(rel: Relationship) -> tuple:
        return (
            entity_of(bare(rel.from_dataset)),
            tuple(c.lower() for c in rel.from_columns),
            entity_of(bare(rel.to_dataset)),
            tuple(c.lower() for c in rel.to_columns),
        )

    groups: dict[tuple, list[Relationship]] = {}
    for rel in relationships:
        groups.setdefault(signature(rel), []).append(rel)

    kept: list[Relationship] = []
    folded = 0
    for sig, members in groups.items():
        if len(members) == 1 or not any(replica_endpoints(r) for r in members):
            kept.extend(members)
            continue
        by_child: dict[str, list[Relationship]] = {}
        for rel in members:
            by_child.setdefault(rel.from_dataset, []).append(rel)
        for child, edges in by_child.items():
            if sig[0] == sig[2]:
                # A table of the same entity in another schema is a copy of
                # this one (raw `customers` and `stg_customers`), not a parent.
                local = [
                    r for r in edges if schema_of(r.to_dataset) == schema_of(child)
                ]
                folded += len(edges) - len(local)
                edges = local
                if not edges:
                    continue
            best = min(_namespace_affinity(child, r.to_dataset) for r in edges)
            for rel in edges:
                if _namespace_affinity(child, rel.to_dataset) == best:
                    kept.append(rel)
                else:
                    folded += 1
    return kept, folded, mirrored_object_count


def fk_candidate_count(datasets: list[Dataset]) -> int:
    """How many profiled columns look like foreign keys. Reported alongside the
    inference result so an empty relationships array is distinguishable from
    'nothing id-shaped to try'."""

    return sum(1 for d in datasets for c in d.columns if fk_stem(c.name) is not None)


#: How the note on a relation with no key begins.
NO_KEY_NOTE = "no candidate key detected; grain unknown"
#: What the note on a table's own key that repeats says after its name.
NOT_UNIQUE_NOTE = " is not unique: "


def data_quality_notes(dataset: Dataset) -> list[str]:
    """The interpretation an analyst would write from the aggregates already
    gathered: broken grain on the table's own key, and an unknown grain.

    Only the table's own key columns (bare ``id`` or ``<own entity>_id``) are
    checked for uniqueness; a repeated foreign key is the expected shape of a
    child table, not a defect.
    """

    notes: list[str] = []
    if not dataset.row_count:
        return notes
    counted: set[str] = set()

    entity = entity_of(dataset.identifier.rsplit(".", 1)[-1])
    for col in dataset.columns:
        stem = fk_stem(col.name)
        own_key = col.name.lower() == "id" or (
            stem is not None and _singularize(stem).lower() == entity
        )
        if not own_key or col.distinct_count is None:
            continue
        if (
            not col.distinct_count_exact
            and col.distinct_count >= NEAR_UNIQUE_RATIO * dataset.row_count
        ):
            # Within approximation noise of unique: unproven either way, so no
            # verdict. Exact counts always speak; a shortfall too large for
            # noise (an approx 500 distinct over 1,125 rows) still warns.
            continue
        if col.distinct_count < dataset.row_count:
            notes.append(_not_unique_note(col, dataset.row_count))
            counted.add(col.name)

    if not candidate_keys(dataset):
        notes.append(_grain_unknown_note(dataset, counted))
    return notes


def _not_unique_note(col: ColumnProfile, row_count: int) -> str:
    """How far a column is from keying its table, in the terms a caller acts on.

    Three numbers: the distinct count, the row count, and how many rows would
    have to be removed for the column to be unique. The last is what a caller
    needs in order to decide, and deriving it from an approximate distinct
    count was the thing they previously had to do by hand.

    The `~` marker follows the arithmetic rather than the distinct count alone.
    A surplus derived from two exact numbers is itself exact, so the marker
    comes off there; with nulls the non-null count is derived from a fraction,
    so it goes back on even though the distinct count is proven.
    """

    shortfall = uniqueness_shortfall(col.distinct_count, col.null_fraction, row_count)
    distinct_marker = "" if col.distinct_count_exact else "~"
    if shortfall is None:
        return (
            f"{col.name}{NOT_UNIQUE_NOTE}{distinct_marker}{col.distinct_count} "
            f"distinct over {row_count} rows; joins on it will fan out"
        )
    surplus, fraction, exact = shortfall
    marker = "" if (exact and col.distinct_count_exact) else "~"
    return (
        f"{col.name}{NOT_UNIQUE_NOTE}{distinct_marker}{col.distinct_count} distinct "
        f"over {row_count} rows ({marker}{surplus} rows would have to be removed "
        f"for it to be unique, so it is unique for "
        f"{marker}{format_uniqueness_fraction(fraction)} of rows); joins on it "
        "will fan out"
    )


def _grain_unknown_note(dataset: Dataset, counted: set[str]) -> str:
    """ "Grain unknown", and where the reader should look instead.

    A bare "no candidate key detected" leaves the most useful fact unsaid: on
    the shape this exists for, one column very nearly keys the table and the
    real defect is the duplicates in it. Naming that column turns the note from
    an absence into an instruction.

    Bounded to one column, the highest-cardinality anchor, so a wide table does
    not get five of these. Temporal anchors are skipped as uninteresting to
    report even though they still prune pairs: a per-row timestamp being
    near-unique is not news, and it is never the key anyone meant.

    ``counted`` is the columns that already have a non-uniqueness note above,
    carrying the distinct count, the row count and the surplus. For one of
    those this note points at them rather than restating them: several notes
    repeating one column's arithmetic reads as padding and spends a budget
    ``explore map`` caps per object.

    Where the profile-time probe suppressed combinations, this sentence says so
    too rather than leaving that to a note of its own. The two always co-occur
    (a suppressed-everything probe is exactly a probe that proved no composite,
    and the probe only runs when no single column is a key), so they are one
    finding and belong in one sentence.
    """

    bare = NO_KEY_NOTE
    suppressed = [e for e in dataset.key_evidence if e.status == "suppressed"]
    probe = (
        "; the composite-key probe found combinations that were unique and "
        "suppressed every one of them as an artifact of that, and key_evidence "
        "carries each with its reason"
        if suppressed
        else ""
    )
    if not dataset.row_count:
        return bare
    anchors = [
        col
        for col in dataset.columns
        if col.pii is None
        and col.null_fraction in (0.0, None)
        and not is_temporal_type(col.data_type)
        and key_member_verdict(
            col.name,
            col.data_type,
            col.distinct_count,
            distinct_count_exact=col.distinct_count_exact,
            row_count=dataset.row_count,
        )
        == KEY_MEMBER_ANCHOR
    ]
    if not anchors:
        return bare + probe
    best = max(anchors, key=lambda c: c.distinct_count or 0)
    shortfall = uniqueness_shortfall(
        best.distinct_count, best.null_fraction, dataset.row_count
    )
    if shortfall is None:
        return bare + probe
    surplus, fraction, _exact = shortfall
    if best.name in counted:
        return (
            f"{bare}: {best.name} is the closest thing to one, and the "
            f"duplicates in it noted above are the reason{probe}"
        )
    return (
        f"{bare}: {best.name} is the closest thing to one at "
        f"{format_uniqueness_fraction(fraction)} unique ({best.distinct_count} "
        f"distinct over {dataset.row_count} rows, {surplus} rows would have to "
        "be removed), and a combination pairing it with any wider column would "
        f"prove unique without describing the grain{probe}"
    )


_FINDING_SEVERITY_RANK = {"high": 0, "medium": 1, "low": 2}


def profile_findings(
    dataset: Dataset, *, high_null_fraction: float
) -> list[ProfileFinding]:
    """The columns worth a caller's attention, out of every one profiled (#291).

    On a wide table most columns carry *some* null fraction, so restating it
    per column never tells a caller which one actually matters; on a reference
    107-column table, 89 did, and the one that mattered -- a required output
    column NULL 100% of the time -- was indistinguishable from the other 88.
    Three checks, in the order the issue asks for them:

    A column that is **entirely** NULL in a table that has rows is reported
    individually and at high severity: it is the visible symptom of a join
    that matched nothing or a rename that missed, worth acting on rather than
    noticing by accident. A column **mostly** but not entirely NULL crosses
    ``high_null_fraction`` (``profile_high_null_fraction`` in
    ``.dex/config.yml``, default 0.95) and is reported too, at low severity: a
    quieter band, since a near-miss is frequently legitimate (sparse optional
    data) rather than broken. And a column the detected or declared **grain**
    depends on that the warehouse still allows to be NULL is a structural risk
    to that grain regardless of whether any row is null today, reported at
    medium severity.

    Returned sorted by severity, high first, so a caller reading only the
    front of the list still sees what matters most; ties keep the column order
    the checks ran in (null-fraction checks, in column order, then the grain
    check). Deliberately additive: every column's own ``null_fraction`` is
    unchanged, and this never replaces a ``data_quality`` note.
    """

    findings: list[ProfileFinding] = []
    if dataset.row_count:
        for col in dataset.columns:
            if col.null_fraction is None:
                continue
            if col.null_fraction == 1.0:
                findings.append(
                    ProfileFinding(
                        column=col.name,
                        code="fully_null_column",
                        severity="high",
                        detail=f"{col.name} is 100% NULL",
                    )
                )
            elif col.null_fraction >= high_null_fraction:
                findings.append(
                    ProfileFinding(
                        column=col.name,
                        code="mostly_null_column",
                        severity="low",
                        detail=(
                            f"{col.name} is "
                            f"{format_uniqueness_fraction(col.null_fraction)} NULL"
                        ),
                    )
                )

    if dataset.grain:
        by_name = {col.name: col for col in dataset.columns}
        for name in dataset.grain:
            col = by_name.get(name)
            if col is not None and col.nullable:
                findings.append(
                    ProfileFinding(
                        column=col.name,
                        code="nullable_grain_column",
                        severity="medium",
                        detail=(
                            f"{col.name} participates in the detected grain "
                            "but the warehouse still allows it to be NULL"
                        ),
                    )
                )

    # A key that mixes value shapes (#861) is already said in prose; it is
    # restated here under a code a diagnostic can match, so `transform plan`
    # can cite it beside a conversion of that column without parsing prose
    # anywhere but here, next to the sentence's only author.
    names = {col.name for col in dataset.columns}
    for note in dataset.data_quality:
        match = _MIXED_SHAPES.match(note)
        if match is not None and match.group(1) in names:
            findings.append(
                ProfileFinding(
                    column=match.group(1),
                    code="mixed_identifier_shapes",
                    severity="low",
                    detail=note,
                )
            )

    return sorted(findings, key=lambda f: _FINDING_SEVERITY_RANK[f.severity])


#: The sentences `explore.profile._heterogeneous_key_note` writes
# (proven candidate key, or id-shaped but unproven — #1072).
_MIXED_SHAPES = re.compile(
    r"^(.+?) (?:is a candidate key|looks like a key) but mixes value shapes: "
)


def key_evidence(dataset: Dataset) -> list[KeyEvidence]:
    """Why each of this dataset's keys is or is not reported, ranked.

    The reported entries are in exactly ``candidate_keys`` order, which is the
    invariant that keeps the two fields from drifting; the suppressed entries
    the profile-time probe recorded follow. Composite reasons come from the
    probe (only it measured the combination); single-column reasons are derived
    here from the same column statistics ``candidate_keys`` reads.
    """

    from_probe = {
        tuple(entry.columns): entry
        for entry in dataset.key_evidence
        if entry.status == "reported"
    }
    suppressed = [e for e in dataset.key_evidence if e.status == "suppressed"]
    by_name = {col.name: col for col in dataset.columns}

    reported: list[KeyEvidence] = []
    for key in candidate_keys(dataset):
        existing = from_probe.get(tuple(key))
        if existing is not None:
            reported.append(existing)
            continue
        col = by_name.get(key[0])
        if col is None or len(key) != 1:
            continue
        rows = dataset.row_count
        proof = (
            "proven by an exact distinct count"
            if col.distinct_count_exact
            else "but its distinct count is still approximate, so this is a "
            "signal rather than a proof"
        )
        reported.append(
            KeyEvidence(
                columns=list(key),
                status="reported",
                reason=f"{col.name} is unique and non-null on all {rows} rows, {proof}",
            )
        )
    return reported + suppressed


# Below this, a high orphan rate is still just weaker evidence for the
# inferred join (verify_relationships already demotes confidence starting at
# 0.2). At or above it, the two columns are effectively disjoint: a shared
# name with this little shared data is not a shared key, and joining on it
# returns all-NULL parent attributes while looking like it worked (issue
# #207, #719). Set at 0.5 so any join with at least 50% orphans reports
# why its confidence was demoted.
_ORPHAN_FINDING_THRESHOLD = 0.5


def orphan_findings(
    relationships: list[Relationship],
) -> list[tuple[Relationship, str]]:
    """A verified join whose orphan fraction clears `_ORPHAN_FINDING_THRESHOLD`,
    paired with the finding text a caller (or a future drift-sweep detector)
    needs: both sides, named, plus the measured fraction. Anything not verified
    (nothing was measured) never qualifies; confidence arithmetic is unchanged,
    this only reports what `verify_relationships` already measured.

    Each kind gets its own text because each is a different finding. For an
    inferred join the claim under suspicion is dex's own: a shared column name
    turned out not to be a shared key. For a declared one the name is not the
    evidence at all, so there is nothing to disclaim; the project states this
    foreign key and the warehouse disagrees, which is a defect in the data or
    in the declaration rather than a weak guess (issue #163). For an
    overlap-inferred edge the name never mattered in the first place, so a
    later catastrophic orphan rate reads as the data drifting away from the
    containment a probe once measured, not as a naming coincidence failing.
    """

    findings = []
    for rel in relationships:
        if not rel.verified:
            continue
        if rel.orphan_fraction is None:
            continue  # verified but zero non-null FK values: nothing measured
        if rel.orphan_fraction < _ORPHAN_FINDING_THRESHOLD:
            continue
        edge = (
            f"{rel.from_dataset}.{rel.from_columns[0]} -> "
            f"{rel.to_dataset}.{rel.to_columns[0]}"
        )
        if rel.kind is RelationshipKind.DECLARED:
            text = (
                f"{edge} is declared as a foreign key but "
                f"{rel.orphan_fraction:.0%} of values have no match in the "
                "parent; the project and the warehouse disagree"
            )
        elif rel.kind is RelationshipKind.OVERLAP_INFERRED:
            text = (
                f"{edge} was proposed from measured value overlap but "
                f"{rel.orphan_fraction:.0%} of values now have no match; the "
                "containment that proposed this edge no longer holds"
            )
        else:
            text = (
                f"{edge} shares a column name but "
                f"{rel.orphan_fraction:.0%} of values have no match; the shared "
                "name is not evidence of a shared key"
            )
        findings.append((rel, text))
    return findings


def adopt_profiled_spelling(
    relationships: list[Relationship], datasets: list[Dataset]
) -> None:
    """Spell each join's columns the way its dataset's profile does, in place.

    A declared join carries its columns as the project wrote them, and a dbt
    project writes ``customer_id`` where Snowflake stores ``CUSTOMER_ID``. The
    probe quotes every identifier, so a column spelled in the other case binds
    to nothing on a warehouse that folds unquoted names, and the statement
    fails. Where exactly one profiled column matches without regard to case,
    the edge takes that column's own spelling; a column with no match, or with
    more than one, is left as written for :func:`missing_column_findings` and
    the warehouse to judge.
    """

    by_identifier = {d.identifier.lower(): d for d in datasets}

    def spelled(dataset_id: str, columns: list[str]) -> list[str]:
        dataset = by_identifier.get(dataset_id.lower())
        if dataset is None:
            return columns
        names: dict[str, list[str]] = {}
        for column in dataset.columns:
            names.setdefault(column.name.lower(), []).append(column.name)
        out: list[str] = []
        for column in columns:
            found = names.get(column.lower(), [])
            out.append(found[0] if len(found) == 1 else column)
        return out

    for rel in relationships:
        rel.from_columns = spelled(rel.from_dataset, rel.from_columns)
        rel.to_columns = spelled(rel.to_dataset, rel.to_columns)


def missing_column_findings(
    relationships: list[Relationship],
    datasets: list[Dataset],
) -> list[tuple[Relationship, str]]:
    """A join that names a column its dataset's profile does not have, paired
    with the finding text a caller needs: the relation, named, plus the column
    that is missing and the relation it is missing from.

    A probe measures a join with real SQL, so a column that no longer exists
    cannot be referenced: the statement fails to bind and takes the whole
    ``--verify`` command down with it (issue #924). Checking the columns
    against the profiled datasets up front keeps that failure off the wire --
    the broken edge is reported as a finding instead, it is never marked
    verified, and everything sound is still measured. Only the joins
    :func:`probe_candidates` would select are considered, so a finding here
    always means "this edge would have failed the probe", never "this edge
    was not probed for another reason".

    A dataset absent from ``datasets`` is skipped, not reported: an unprofiled
    parent (out of scope this run) may still exist in the warehouse, and only
    a profiled column set is evidence that a column is really gone.

    Kind-specific wording mirrors :func:`orphan_findings`: a declared join is
    the project asserting a foreign key the warehouse no longer has, while an
    inferred one is dex's own name match pointing at a ghost column.
    """

    by_identifier = {d.identifier.lower(): d for d in datasets}
    findings: list[tuple[Relationship, str]] = []
    for rel in relationships:
        if not rel.from_columns or len(rel.from_columns) != len(rel.to_columns):
            continue  # never probed, so it cannot fail a probe (issue #924)
        parts: list[str] = []
        for dataset_id, columns in (
            (rel.from_dataset, rel.from_columns),
            (rel.to_dataset, rel.to_columns),
        ):
            dataset = by_identifier.get(dataset_id.lower())
            if dataset is None:
                continue
            known = {c.name.lower() for c in dataset.columns}
            missing = [c for c in columns if c.lower() not in known]
            if missing:
                quoted = ", ".join(f'"{c}"' for c in missing)
                if len(missing) == 1:
                    parts.append(f"column {quoted} does not exist on {dataset_id}")
                else:
                    parts.append(f"columns {quoted} do not exist on {dataset_id}")
        if not parts:
            continue
        edge = (
            f"{rel.from_dataset}.{rel.from_columns[0]} -> "
            f"{rel.to_dataset}.{rel.to_columns[0]}"
        )
        description = " and ".join(parts)
        if rel.kind is RelationshipKind.DECLARED:
            text = (
                f"{edge} is declared as a foreign key but {description}; "
                "the project and the warehouse disagree"
            )
        elif rel.kind is RelationshipKind.OVERLAP_INFERRED:
            text = (
                f"{edge} was proposed from measured value overlap but "
                f"{description}; the containment that proposed this edge no "
                "longer holds"
            )
        else:
            text = (
                f"{edge} shares a column name but {description}; the shared "
                "name is not evidence of a shared key"
            )
        findings.append((rel, text))
    return findings


def probe_candidates(relationships: list[Relationship]) -> list[Relationship]:
    """The joins an overlap probe would measure, declared and inferred alike.

    The single definition of "what verify runs on". :func:`verify_relationships`
    and :func:`probe_statements` both select through here so the set that gets
    priced and the set that gets run cannot drift apart: pricing N probes and
    then issuing N+M under-reports spend before it happens, which is the one
    thing the cost guardrail exists to prevent.

    A declared join is included because the overlap SQL does not care how the
    relationship was learned. Declaring a foreign key is a claim about the data,
    and a claim is exactly the kind of thing worth measuring (issue #163). What
    the measurement is *allowed to change* still depends on the kind: see
    :func:`verify_relationships` on confidence.

    Composite joins are included only when they carry equal, non-empty column
    lists. :func:`_batched_probe_sql` joins every ordered pair as one tuple;
    probing only the first pair would measure a different relationship and is
    never an allowed fallback.
    """

    return [
        rel
        for rel in relationships
        if rel.from_columns and len(rel.from_columns) == len(rel.to_columns)
    ]


# Edges that share one statement. The bound exists so a warehouse with hundreds
# of joins does not compose one enormous statement; the common graph fits well
# inside it and verifies in a single round trip.
_PROBE_BATCH = 25


def probe_batches(candidates: list[Relationship]) -> list[list[Relationship]]:
    """Group already-selected probe candidates into the statements that will
    measure them, so a table is referenced once per statement instead of once
    per edge.

    Cost here is a function of edge count rather than of data size, and the
    grouping is what inverts that back. A warehouse whose probe scans fall under
    a connector's per-statement or per-table minimum pays that minimum for every
    table each statement names: unbatched, a shared dimension pays it once per
    edge that joins it. Grouped, it pays once (issue #398).

    Grouping is by child relation, which is the axis that pays twice over. Every
    edge sharing a child is measured against one read of that child, and each of
    its parents is named once in that read. Batches then pack whole child groups
    up to ``_PROBE_BATCH`` edges; a child with more edges than the cap becomes
    its own batch rather than being split, because splitting it would put the
    same child in two statements and read it twice, which is the thing this
    exists to stop.

    Order is preserved end to end (children in first-seen order, edges in their
    order within a child), so the flattened batches are exactly ``candidates``.
    :func:`probe_statements` and :func:`verify_relationships` both go through
    here, which is what keeps the priced statements and the run statements the
    same statements.

    Takes candidates rather than raw relationships: ``--verify`` selects with
    :func:`probe_candidates` and the overlap sweep has already restricted its
    pool by construction, so the filter belongs to the caller.
    """

    by_child: dict[str, list[Relationship]] = {}
    for rel in candidates:
        by_child.setdefault(rel.from_dataset, []).append(rel)

    batched: list[list[Relationship]] = []
    current: list[Relationship] = []
    for group in by_child.values():
        if current and len(current) + len(group) > _PROBE_BATCH:
            batched.append(current)
            current = []
        current.extend(group)
        if len(current) >= _PROBE_BATCH:
            batched.append(current)
            current = []
    if current:
        batched.append(current)
    return batched


def verify_relationships(
    adapter: Adapter,
    relationships: list[Relationship],
    *,
    timeout_seconds: float = 30.0,
    progress: ProgressReporter | None = None,
    withhold: bool = False,
) -> list[tuple[Relationship, str]]:
    """Measure each join with one overlap probe and adjust in place.

    The probe counts non-null foreign-key values and how many have no match in
    the parent (orphans). Aggregate counts only; no key value ever leaves the
    engine.

    **Measurement applies to every candidate; confidence arithmetic does not.**
    For an inferred join, full containment raises confidence and a high orphan
    rate demotes it well below the emission threshold rather than deleting it,
    so the agent still sees what was tried. A declared join is not a name-based
    guess whose confidence is up for revision: the dbt project asserts it at
    1.0, and a measurement that disagrees is a finding about the *data*, not
    weaker evidence for the join. So ``verified`` and ``orphan_fraction`` are
    set for both kinds and ``confidence`` moves only for inferred ones (issue
    #163); a declared join that fails its probe surfaces through
    :func:`orphan_findings`, where the disagreement can be stated plainly.

    ``timeout_seconds`` is the budget for one edge. A batch is issued with the
    sum of the budgets of the edges it carries, so the command's total time
    bound is what it was when every edge had a statement to itself.

    An optional ``progress`` reporter emits a throttled stderr line per probed
    join, so its counts match a ``total`` taken from :func:`probe_candidates`;
    ``None`` (the default) keeps existing callers silent and unchanged.

    Returns the edges that could not be probed at all, paired with the finding
    text a caller needs: a batch the warehouse refuses is retried edge by edge
    (issue #933), so one unprobeable edge no longer takes the whole command
    down, and an edge that still refuses after its retries is reported here
    instead of raising. Only a warehouse refusal
    (:class:`~exmergo_dex_core.errors.WarehouseQueryError`) is retried this
    way; a budget, timeout, or connection failure still raises, exactly as
    before, so the cost gate keeps its veto over the extra retry statements.

    A refused edge's text keeps the warehouse's words with any value they
    quote masked; ``withhold`` (values-free mode) drops the words and keeps the
    exception type (#1070).
    """

    refused: list[tuple[Relationship, str]] = []
    for batch in probe_batches(probe_candidates(relationships)):
        try:
            results = _run_probe_batch(adapter, batch, timeout_seconds=timeout_seconds)
        except WarehouseQueryError:
            results, batch_refused = _probe_batch_with_fallback(
                adapter, batch, timeout_seconds=timeout_seconds, withhold=withhold
            )
            refused.extend(batch_refused)
            if progress is not None:
                for _rel, _text in batch_refused:
                    progress.advance()
        for rel, nonnull, orphans in results:
            rel.verified = True
            if nonnull == 0:
                rel.orphan_fraction = None
                if progress is not None:
                    progress.advance()  # this edge was probed; count it
                continue
            fraction = orphans / nonnull
            rel.orphan_fraction = round(fraction, 4)

            if rel.kind is RelationshipKind.INFERRED:
                confidence = rel.confidence or 0.5
                if fraction == 0.0:
                    confidence += 0.1
                elif fraction <= 0.02:
                    confidence += 0.05
                elif fraction >= 0.5:
                    confidence = min(0.49, confidence * (1.0 - fraction))
                elif fraction >= 0.2:
                    confidence -= 0.25
                else:
                    confidence -= 0.1
                rel.confidence = round(min(0.95, max(0.05, confidence)), 4)

            if progress is not None:
                progress.advance()

    return refused


def probe_statements(relationships: list[Relationship], dialect: str) -> list[str]:
    """The exact SQL :func:`verify_relationships` will run, one statement per
    batch of probed joins, in the adapter's dialect. Exists so a billed caller
    can dry-run the probes for a cost estimate before confirming the spend.

    These are the planned statements: a batch the warehouse refuses is retried
    edge by edge inside :func:`verify_relationships` (issue #933), so a refusal
    can add retry statements this list did not price, bounded by the same cost
    gate that priced these."""

    return [
        _transpile_probe(_batched_probe_sql(batch), dialect)
        for batch in probe_batches(probe_candidates(relationships))
    ]


def _batched_probe_sql(
    batch: list[Relationship], *, key_cast: str | None = None
) -> str:
    """One statement measuring every edge in ``batch``, returning a single row.

    Aggregate-only by construction: two counts per edge, no value in the
    projection. A LEFT JOIN against the DISTINCT parent keys keeps the orphan
    count correct even when the parent key is not unique (a bare join would fan
    out and inflate it), and because each such join matches at most one row per
    child row, chaining several of them across one child leaves that child's
    cardinality exactly as it was. That is what makes a batched count identical
    to the count the edge would have got on its own rather than merely close.

    The edges of one child are measured against one read of that child; the
    children of one batch are cross-joined, which is well defined because each
    contributing subquery is an ungrouped aggregate over exactly one row.

    Aliases carry the edge's index within the batch (``nonnull_fk_3``,
    ``orphans_3``, parent ``d3``), the way the profiling and cumulative probes
    index theirs, so they stay unique across cross-joined subqueries and the
    caller unpacks by name rather than by position.

    Deliberately portable SQL: CASE inside COUNT rather than FILTER (which
    BigQuery lacks and sqlglot does not rewrite), and a join rather than a
    projected NOT EXISTS, which Redshift refuses outright (XX000: correlated
    subquery pattern not supported).

    ``key_cast`` compares both sides of every join predicate in one type
    instead of the raw columns: the fallback for a warehouse that refuses the
    plain join for lack of a common key type (issue #933). The null check
    stays on the raw child column, since a cast preserves nullness and the
    count is about values present, not values convertible.
    """

    def _cast_key(expr: str) -> str:
        if key_cast is None:
            return expr
        return f"CAST({expr} AS {key_cast})"

    by_child: dict[str, list[tuple[int, Relationship]]] = {}
    for index, rel in enumerate(batch):
        by_child.setdefault(rel.from_dataset, []).append((index, rel))

    aggregates = []
    for child, edges in by_child.items():
        counts, joins = [], []
        for index, rel in edges:
            fks = [_quote_part(column) for column in rel.from_columns]
            keys = [_quote_part(column) for column in rel.to_columns]
            parent = _quote_identifier(rel.to_dataset)
            nonnull = " AND ".join(f"c.{fk} IS NOT NULL" for fk in fks)
            parent_keys = ", ".join(
                f"{_cast_key(key)} AS pk{pair_index}"
                for pair_index, key in enumerate(keys)
            )
            predicate = " AND ".join(
                f"d{index}.pk{pair_index} = {_cast_key(f'c.{fk}')}"
                for pair_index, fk in enumerate(fks)
            )
            counts.append(
                f"COUNT(CASE WHEN {nonnull} THEN 1 END) AS nonnull_fk_{index}, "
                f"COUNT(CASE WHEN {nonnull} AND d{index}.pk0 IS NULL "
                f"THEN 1 END) AS orphans_{index}"
            )
            joins.append(
                f"LEFT JOIN (SELECT DISTINCT {parent_keys} FROM {parent}) "  # noqa: S608
                f"d{index} ON {predicate}"
            )
        aggregates.append(
            f"SELECT {', '.join(counts)} "  # noqa: S608
            f"FROM {_quote_identifier(child)} c {' '.join(joins)}"
        )

    if len(aggregates) == 1:
        return aggregates[0]
    joined = " CROSS JOIN ".join(f"({sql}) a{i}" for i, sql in enumerate(aggregates))
    return f"SELECT * FROM {joined}"  # noqa: S608


def _run_probe_batch(
    adapter: Adapter,
    batch: list[Relationship],
    *,
    timeout_seconds: float,
    key_cast: str | None = None,
) -> list[tuple[Relationship, int, int]]:
    """Issue one batched probe and return ``(edge, nonnull_fk, orphans)`` per
    edge, in the batch's own order.

    ``timeout_seconds`` is the per-edge budget; the statement gets the sum of
    the budgets of the edges it replaces, so batching does not loosen the
    command's overall time bound. Reads the row by alias, never by position.
    """

    sql = _transpile_probe(
        _batched_probe_sql(batch, key_cast=key_cast), adapter.dialect
    )
    result = adapter.run_query(
        sql, max_rows=1, timeout_seconds=timeout_seconds * len(batch)
    )
    values = dict(zip(result.columns, result.cells[0], strict=True))
    return [
        (
            rel,
            int(values[f"nonnull_fk_{index}"] or 0),
            int(values[f"orphans_{index}"] or 0),
        )
        for index, rel in enumerate(batch)
    ]


# ClickHouse refuses a join whose keys have no common supertype (code 386):
# a signed key against an unsigned one, for example Int32 against UInt64.
# Int128 holds every UInt64 and Int64 value, so comparing in that type
# measures the join without changing what counts as a match (issue #933).
_CLICKHOUSE_INT128 = "Int128"


def _is_clickhouse_supertype_refusal(adapter: Adapter, exc: Exception) -> bool:
    """Whether this refusal is the signed/unsigned key-type refusal a cast
    retry can fix: ClickHouse only, and only the no-supertype message. Any
    other refusal (a missing column, a missing table) would fail the cast
    retry identically, so it is reported rather than retried."""

    return adapter.dialect == "clickhouse" and "no supertype" in str(exc).lower()


def _refusal_text(rel: Relationship, exc: Exception, *, withhold: bool = False) -> str:
    """Why an edge went unmeasured. ``withhold`` drops the warehouse's words,
    for a probe that converts a key, where a failed cast quotes the value
    (#861), and in values-free mode. Otherwise the words are kept with any value
    they quote masked (#1070)."""

    edge = (
        f"{rel.from_dataset}.{rel.from_columns[0]} -> "
        f"{rel.to_dataset}.{rel.to_columns[0]}"
    )
    said = (
        f"{type(exc).__name__}; the warehouse's message is withheld because it "
        "can quote a value"
        if withhold
        else failure_text(exc, detail_only=True)
    )
    return (
        f"{edge} could not be probed: the warehouse refused the probe "
        f"statement ({said}); the edge stays unverified"
    )


def _probe_batch_with_fallback(
    adapter: Adapter,
    batch: list[Relationship],
    *,
    timeout_seconds: float,
    withhold: bool = False,
) -> tuple[list[tuple[Relationship, int, int]], list[tuple[Relationship, str]]]:
    """Retry a refused batch edge by edge, keeping what measures.

    A batch is one statement, so one edge the warehouse refuses refuses the
    whole statement and, before this fallback, the whole command (issue #933:
    a single signed/unsigned join pair took down ``--verify`` with no edge
    measured). Each edge is therefore re-probed on its own: edges the
    warehouse accepts are measured exactly as the batch would have measured
    them, and an edge that still refuses is reported rather than raised. A
    ClickHouse no-supertype refusal gets one more retry with both key sides
    cast to Int128 before it is reported, since that refusal names a key-type
    mismatch the cast removes rather than a broken edge.

    Only warehouse refusals enter this path: the caller lets budget, timeout,
    and connection failures raise, so a retry never spends past the confirmed
    budget or masks an outage as an unprobeable edge.
    """

    results: list[tuple[Relationship, int, int]] = []
    refused: list[tuple[Relationship, str]] = []
    for rel in batch:
        try:
            results.extend(
                _run_probe_batch(adapter, [rel], timeout_seconds=timeout_seconds)
            )
            continue
        except WarehouseQueryError as exc:
            if not _is_clickhouse_supertype_refusal(adapter, exc):
                refused.append((rel, _refusal_text(rel, exc, withhold=withhold)))
                continue
            try:
                results.extend(
                    _run_probe_batch(
                        adapter,
                        [rel],
                        timeout_seconds=timeout_seconds,
                        key_cast=_CLICKHOUSE_INT128,
                    )
                )
            except WarehouseQueryError as cast_exc:
                refused.append((rel, _refusal_text(rel, cast_exc, withhold=withhold)))
    return results, refused


def _transpile_probe(sql: str, dialect: str) -> str:
    """Render the DuckDB-flavored probe in the active connector's dialect.

    The probe is authored once in DuckDB SQL (double-quoted identifiers);
    sqlglot rewrites it per connector, so BigQuery gets backticks. Identity on
    DuckDB itself.
    """

    if dialect == "duckdb":
        return sql
    import sqlglot

    from .. import sql_shape

    if "TRY_CAST" in sql.upper():
        # A join's own key conversion (#861): made safe per dialect, since
        # sqlglot renders a safe cast as a failing CAST on some of them.
        tree = sqlglot.parse_one(sql, read="duckdb")
        return sql_shape.with_safe_casts(tree, dialect).sql(dialect=dialect)
    return sqlglot.transpile(sql, read="duckdb", write=dialect)[0]


def _quote_identifier(identifier: str) -> str:
    return ".".join(_quote_part(p) for p in identifier.split("."))


def _quote_part(name: str) -> str:
    escaped = name.replace('"', '""')
    return f'"{escaped}"'


# --- issue #857: join coverage, rows and distinct keys -------------------------
#
# The overlap probe above answers one question with two numbers: how many of a
# child's non-null keys have no parent. That is enough to rank an inferred join,
# and it is what `explore relationships --verify` and drift keep using. A model's
# own join needs more to be judged: whether anything was eligible at all (an
# empty or all-NULL input has no coverage, which is not the same as full
# coverage), how many rows the NULL keys took out, and whether a low match rate
# is a few distinct keys repeated over many rows or the other way round. So the
# coverage probe is a sibling rather than a change to the shared one, and it is
# batched the same way, through `probe_batches`, so a child is read once per
# statement for its row counts.


class JoinCoverageCounts(NamedTuple):
    """One join's coverage, as aggregate counts and nothing else.

    Rows and distinct keys are counted separately because they answer different
    questions: rows say how much of the model a join reaches, keys say how many
    entities. ``eligible_*`` excludes rows whose key has a NULL component; the
    caller decides whether its contract counts those as unmatched instead.
    """

    rows: int
    null_key_rows: int
    eligible_rows: int
    matched_rows: int
    eligible_keys: int
    matched_keys: int
    #: Non-NULL child keys the join's own conversion turns into NULL (#861):
    #: eligible, never matched, and counted apart. None where the join
    #: converts no child key.
    conversion_failed_rows: int | None = None
    conversion_failed_keys: int | None = None
    #: The number of groups in a side read through a grouped scope (#1324):
    #: the grouped input's denominator, never the ungrouped relation's rows.
    #: None where the join has no grouped side.
    to_group_rows: int | None = None


#: Per relationship (by ``id``), the conversion each side applies to each key
#: column before comparing: a DuckDB template with ``{}`` for the column, or
#: None for the bare column (#861).
KeyExprs = dict[int, tuple[tuple[str | None, ...], tuple[str | None, ...]]]

#: Per relationship (by ``id``), the row filter each side's relation is read
#: through before the join, a DuckDB predicate over the relation's own columns,
#: or None for the whole relation (#1085).
ScopeFilters = dict[int, tuple[str | None, str | None]]

#: Per relationship (by ``id``), whether each side is read through a scope
#: grouped by exactly the join's key columns (#1324). A grouped side is probed
#: over its groups, never over the ungrouped relation underneath.
GroupedSides = dict[int, tuple[bool, bool]]


def coverage_probe_sql(
    batch: list[Relationship],
    *,
    key_cast: str | None = None,
    key_exprs: KeyExprs | None = None,
    scope_filters: ScopeFilters | None = None,
    grouped_sides: GroupedSides | None = None,
) -> str:
    """One aggregate statement measuring every edge of ``batch``'s coverage.

    Per child, one read for the row counts, with a LEFT JOIN per edge against
    that edge's DISTINCT parent keys (a hit flag rather than a parent column, so
    a NULL key on the parent side cannot read as a miss, and a connector that
    fills unmatched columns with a default rather than NULL still counts a miss:
    every test is ``= 1``). Each edge then has its own distinct-key subquery:
    ``SELECT DISTINCT`` over the key tuple and its hit flag, counted. A key's hit
    flag depends only on the key, so the distinct set holds each key once and
    ``COUNT(*)`` is the distinct eligible keys whatever the arity, which is what
    keeps a composite key portable where ``COUNT(DISTINCT (a, b))`` is not.

    Every subquery is an ungrouped aggregate over exactly one row, so they are
    cross-joined into one row. No value is projected anywhere.

    ``key_exprs`` applies a join's own key conversion (``TRY_CAST(k AS INT)``)
    on the side that writes it (#861). The NULL test stays on the raw key, so
    a key the conversion fails on is eligible and unmatched, and is counted
    apart as a failed conversion.

    ``scope_filters`` reads a side through the filter the model applies before
    joining it (#1085): the child as ``(SELECT * FROM child WHERE f) c``, so its
    row and key counts are the filtered population's, and the parent's distinct
    keys from its filtered rows, so a key present only in rows the filter drops
    is not a match. Children are grouped by relation *and* filter, since the
    same table read through two filters is two populations.
    """

    def _cast_key(expr: str) -> str:
        return expr if key_cast is None else f"CAST({expr} AS {key_cast})"

    def _apply(template: str | None, expr: str) -> str:
        """``expr`` wrapped in the key conversion ``template``, or unchanged where there
        is none.
        """
        return expr if template is None else template.format(expr)

    def _filters(rel: Relationship) -> tuple[str | None, str | None]:
        return (scope_filters or {}).get(id(rel), (None, None))

    def _grouped(rel: Relationship) -> tuple[bool, bool]:
        return (grouped_sides or {}).get(id(rel), (False, False))

    by_child: dict[
        tuple[str, str | None, tuple[str, ...]], list[tuple[int, Relationship]]
    ] = {}
    for index, rel in enumerate(batch):
        from_grouped, _to_grouped = _grouped(rel)
        key = (
            rel.from_dataset,
            _filters(rel)[0],
            tuple(rel.from_columns) if from_grouped else (),
        )
        by_child.setdefault(key, []).append((index, rel))

    aggregates: list[str] = []
    group_counts: list[str] = []
    for (child, child_filter, group_by), edges in by_child.items():
        child_sql = _quote_identifier(child)
        if child_filter is not None:
            child_sql = f"(SELECT * FROM {child_sql} WHERE {child_filter})"  # noqa: S608
        if group_by:
            keys_sql = ", ".join(_quote_part(column) for column in group_by)
            child_sql = f"(SELECT {keys_sql} FROM {child_sql} GROUP BY {keys_sql})"  # noqa: S608
        counts: list[str] = []
        joins: list[str] = []
        for index, rel in edges:
            fks = [_quote_part(column) for column in rel.from_columns]
            keys = [_quote_part(column) for column in rel.to_columns]
            from_exprs, to_exprs = (key_exprs or {}).get(id(rel), ((), ()))
            from_exprs = tuple(from_exprs) or (None,) * len(fks)
            to_exprs = tuple(to_exprs) or (None,) * len(keys)
            parent = _quote_identifier(rel.to_dataset)
            parent_filter = _filters(rel)[1]
            parent_where = f" WHERE {parent_filter}" if parent_filter else ""
            to_grouped = _grouped(rel)[1]
            if to_grouped:
                parent_keys_sql = ", ".join(_quote_part(c) for c in rel.to_columns)
                grouped_parent = (
                    f"(SELECT {parent_keys_sql} FROM {parent}{parent_where} "  # noqa: S608
                    f"GROUP BY {parent_keys_sql})"
                )
                group_counts.append(
                    f"SELECT COUNT(*) AS dex_cov_to_groups_{index} "  # noqa: S608
                    f"FROM {grouped_parent} AS dex_g_{index}"
                )
                parent = grouped_parent
                parent_where = ""
            nonnull = " AND ".join(f"c.{fk} IS NOT NULL" for fk in fks)
            parent_keys = ", ".join(
                f"{_cast_key(_apply(to_exprs[pair], key))} AS pk{pair}"
                for pair, key in enumerate(keys)
            )
            predicate = " AND ".join(
                f"d{index}.pk{pair} = {_cast_key(_apply(from_exprs[pair], f'c.{fk}'))}"
                for pair, fk in enumerate(fks)
            )
            failed = " OR ".join(
                f"{_apply(template, f'c.{fk}')} IS NULL"
                for fk, template in zip(fks, from_exprs, strict=False)
                if template is not None
            )
            distinct_parent = (
                f"(SELECT DISTINCT {parent_keys}, 1 AS dex_hit "  # noqa: S608
                f"FROM {parent}{parent_where})"
            )
            counts.append(
                f"COUNT(*) AS dex_cov_rows_{index}, "
                f"COUNT(CASE WHEN {nonnull} THEN 1 END) AS dex_cov_eligible_{index}, "
                f"COUNT(CASE WHEN {nonnull} AND d{index}.dex_hit = 1 THEN 1 END) "
                f"AS dex_cov_matched_{index}"
                + (
                    f", COUNT(CASE WHEN {nonnull} AND ({failed}) THEN 1 END) "
                    f"AS dex_cov_failed_{index}"
                    if failed
                    else ""
                )
            )
            joins.append(f"LEFT JOIN {distinct_parent} d{index} ON {predicate}")
            key_columns = ", ".join(f"c.{fk} AS k{pair}" for pair, fk in enumerate(fks))
            failed_flag = (
                f", CASE WHEN {failed} THEN 1 ELSE 0 END AS dex_failed"
                if failed
                else ""
            )
            aggregates.append(
                f"SELECT COUNT(*) AS dex_cov_keys_{index}, "  # noqa: S608
                "COUNT(CASE WHEN h.dex_hit = 1 THEN 1 END) "
                f"AS dex_cov_matched_keys_{index}"
                + (
                    ", COUNT(CASE WHEN h.dex_failed = 1 THEN 1 END) "
                    f"AS dex_cov_failed_keys_{index}"
                    if failed
                    else ""
                )
                + f" FROM (SELECT DISTINCT {key_columns}, d{index}.dex_hit AS dex_hit"  # noqa: S608
                f"{failed_flag} "
                f"FROM {child_sql} c LEFT JOIN {distinct_parent} d{index} "
                f"ON {predicate} WHERE {nonnull}) h"
            )
        aggregates.append(
            f"SELECT {', '.join(counts)} "  # noqa: S608
            f"FROM {child_sql} c {' '.join(joins)}"
        )

    aggregates.extend(group_counts)
    joined = " CROSS JOIN ".join(f"({sql}) a{i}" for i, sql in enumerate(aggregates))
    return f"SELECT * FROM {joined}"  # noqa: S608


def coverage_statements(
    relationships: list[Relationship],
    dialect: str,
    *,
    key_exprs: KeyExprs | None = None,
    scope_filters: ScopeFilters | None = None,
    grouped_sides: GroupedSides | None = None,
) -> list[str]:
    """The exact statements :func:`measure_coverage` runs, for pricing first."""

    return [
        _transpile_probe(
            coverage_probe_sql(
                batch,
                key_exprs=key_exprs,
                scope_filters=scope_filters,
                grouped_sides=grouped_sides,
            ),
            dialect,
        )
        for batch in probe_batches(probe_candidates(relationships))
    ]


def _run_coverage_batch(
    adapter: Adapter,
    batch: list[Relationship],
    *,
    timeout_seconds: float,
    key_cast: str | None = None,
    key_exprs: KeyExprs | None = None,
    scope_filters: ScopeFilters | None = None,
    grouped_sides: GroupedSides | None = None,
) -> list[tuple[Relationship, JoinCoverageCounts]]:
    """Run one batched coverage probe and read each relationship's counts back from its
    single aggregate row.
    """
    sql = _transpile_probe(
        coverage_probe_sql(
            batch,
            key_cast=key_cast,
            key_exprs=key_exprs,
            scope_filters=scope_filters,
            grouped_sides=grouped_sides,
        ),
        adapter.dialect,
    )
    result = adapter.run_query(
        sql, max_rows=1, timeout_seconds=timeout_seconds * len(batch)
    )
    values = {
        str(column).lower(): value
        for column, value in zip(result.columns, result.cells[0], strict=True)
    }

    def read(name: str) -> int:
        return int(values.get(name) or 0)

    def maybe(name: str) -> int | None:
        """The count named ``name``, or None where the probe did not select it."""
        return int(values.get(name) or 0) if name in values else None

    measured = []
    for index, rel in enumerate(batch):
        rows = read(f"dex_cov_rows_{index}")
        eligible = read(f"dex_cov_eligible_{index}")
        measured.append(
            (
                rel,
                JoinCoverageCounts(
                    rows=rows,
                    null_key_rows=rows - eligible,
                    eligible_rows=eligible,
                    matched_rows=read(f"dex_cov_matched_{index}"),
                    eligible_keys=read(f"dex_cov_keys_{index}"),
                    matched_keys=read(f"dex_cov_matched_keys_{index}"),
                    conversion_failed_rows=maybe(f"dex_cov_failed_{index}"),
                    conversion_failed_keys=maybe(f"dex_cov_failed_keys_{index}"),
                    to_group_rows=maybe(f"dex_cov_to_groups_{index}"),
                ),
            )
        )
    return measured


def measure_coverage(
    adapter: Adapter,
    relationships: list[Relationship],
    *,
    timeout_seconds: float = 30.0,
    key_exprs: KeyExprs | None = None,
    scope_filters: ScopeFilters | None = None,
    grouped_sides: GroupedSides | None = None,
) -> tuple[
    list[tuple[Relationship, JoinCoverageCounts]], list[tuple[Relationship, str]]
]:
    """Measure every relationship's coverage; return ``(measured, refused)``.

    Refusals follow :func:`verify_relationships`: a refused batch is retried
    edge by edge, a ClickHouse no-supertype refusal once more with both keys
    cast, and an edge that still refuses is returned with its reason rather
    than raised. Budget, timeout and connection failures still raise.
    """

    def _withheld(rel: Relationship) -> bool:
        # A converted key or a carried filter can make the warehouse quote a
        # value in its refusal, so its words are withheld (#861, #1085).
        return id(rel) in (key_exprs or {}) or id(rel) in (scope_filters or {})

    measured: list[tuple[Relationship, JoinCoverageCounts]] = []
    refused: list[tuple[Relationship, str]] = []
    for batch in probe_batches(probe_candidates(relationships)):
        try:
            measured.extend(
                _run_coverage_batch(
                    adapter,
                    batch,
                    timeout_seconds=timeout_seconds,
                    key_exprs=key_exprs,
                    scope_filters=scope_filters,
                    grouped_sides=grouped_sides,
                )
            )
            continue
        except WarehouseQueryError:
            pass
        for rel in batch:
            try:
                measured.extend(
                    _run_coverage_batch(
                        adapter,
                        [rel],
                        timeout_seconds=timeout_seconds,
                        key_exprs=key_exprs,
                        scope_filters=scope_filters,
                        grouped_sides=grouped_sides,
                    )
                )
                continue
            except WarehouseQueryError as exc:
                if not _is_clickhouse_supertype_refusal(adapter, exc):
                    refused.append(
                        (
                            rel,
                            _refusal_text(rel, exc, withhold=_withheld(rel)),
                        )
                    )
                    continue
            try:
                measured.extend(
                    _run_coverage_batch(
                        adapter,
                        [rel],
                        timeout_seconds=timeout_seconds,
                        key_cast=_CLICKHOUSE_INT128,
                        key_exprs=key_exprs,
                        scope_filters=scope_filters,
                        grouped_sides=grouped_sides,
                    )
                )
            except WarehouseQueryError as cast_exc:
                refused.append(
                    (
                        rel,
                        _refusal_text(rel, cast_exc, withhold=_withheld(rel)),
                    )
                )
    return measured, refused


# --- issue #220: propose joins from measured value overlap -------------------
#
# Name-based inference above exhausts every naming convention it knows before
# anything below here ever runs. What's left is exactly the case naming
# cannot help with (`acct_id_fk` to `ws_id`, or a source that names every key
# `id`). Value overlap is strictly stronger evidence than a name, since it is
# the thing a name is a proxy for, so an opt-in, bounded sweep proposes an
# edge here purely from measured containment, never from a name.
#
# The bound is the whole design: the candidate pool is a cross product over
# every unmatched key-shaped column, so it is opt-in, capped, and priced as a
# batch through the normal handshake before anything runs, the same as
# `--verify`. An edge this sweep proposes is always
# `RelationshipKind.OVERLAP_INFERRED`, distinguishable from a name-derived or
# declared edge in both the cache and the envelope.
#
# A composite key never enters the candidate pool, for the same reason
# `probe_candidates` excludes a composite join from `--verify`: probing one
# column of a composite key measures a different relationship than the whole
# key would, so a column that is only a composite-key member (never unique or
# near-unique on its own) is not "key-shaped" for this sweep's purposes.

# A hard ceiling on how many probes one sweep run issues. The candidate pool
# grows quadratically in the number of unmatched key-shaped columns, so an
# unbounded sweep on a wide warehouse would price, and eventually run, an
# enormous batch. Elided candidates are reported, never silently dropped.
_OVERLAP_SWEEP_CAP = 50

# A candidate's measured orphan fraction must clear this ceiling to be
# proposed as an edge. Much stricter than `_ORPHAN_FINDING_THRESHOLD` (which
# flags an *existing* edge gone bad): here there is no name-based prior at
# all backing the guess, only the measurement itself, so the bar for "this is
# real" is correspondingly higher. Matches this codebase's other "almost
# entirely" ceilings (e.g. `cumulative._DECREASE_FRACTION_CEILING`).
_OVERLAP_ORPHAN_CEILING = 0.05

# Below this many non-null values, a candidate's containment is not enough
# evidence either way; it is dropped rather than proposed on a handful of
# rows that happened to line up. Mirrors this codebase's other "not enough
# evidence, fail closed" floors (e.g. `cumulative._MIN_OBSERVATIONS`).
_OVERLAP_MIN_OBSERVATIONS = 20


def _is_key_or_near_key(col: ColumnProfile, row_count: int | None) -> bool:
    """A single column already established, at profile time, as a proven key
    or a near-key: the pool the issue restricts overlap-sweep candidates to.

    A proven key is exactly :func:`candidate_keys`'s single-column half:
    unique and non-null. A near-key widens that to a column whose distinct
    count alone (an escalation cap, or an adapter without
    ``exact_distinct_counts``, left it short of proof) already clears
    ``NEAR_UNIQUE_RATIO``, the same ratio ``profile.py``'s composite-key probe
    uses to decide a column is worth testing at all.

    PII-excluded: every other candidacy check in this codebase excludes a
    PII-flagged column from a probe pool, and this sweep is no exception even
    though its probe never projects a value.
    """

    if col.pii is not None:
        return False
    if col.null_fraction not in (0.0, None):
        return False
    if col.is_unique:
        return True
    if row_count and col.distinct_count is not None:
        return col.distinct_count >= NEAR_UNIQUE_RATIO * row_count
    return False


def _key_strength(col: ColumnProfile) -> int:
    """0 for a proven single-column key, 1 for a near-key. Lower is
    stronger, and decides which side of a sweep candidate plays parent."""

    return 0 if (col.is_unique and col.null_fraction in (0.0, None)) else 1


def _order_by_strength(
    a: tuple[Dataset, ColumnProfile], b: tuple[Dataset, ColumnProfile]
) -> tuple[tuple[Dataset, ColumnProfile], tuple[Dataset, ColumnProfile]]:
    """Which of two key-shaped columns plays parent in a sweep candidate.

    Neither side of an unmatched pair comes with a declared direction, since
    that is exactly what "no name matched" means, so this picks one
    deterministically: the proven key over the near-key, and between two
    equally strong, the smaller table, since a many-to-one join's "one" side
    is usually the smaller one. Ties break on identifier so the same
    warehouse always proposes the same direction.

    Returns ``(child, parent)``.
    """

    def rank(pair: tuple[Dataset, ColumnProfile]) -> tuple:
        dataset, col = pair
        return (_key_strength(col), dataset.row_count or 0, dataset.identifier.lower())

    if rank(a) <= rank(b):
        parent, child = a, b
    else:
        parent, child = b, a
    return child, parent


def _sweep_sort_key(rel: Relationship) -> tuple:
    return (
        rel.from_dataset.lower(),
        rel.from_columns[0].lower(),
        rel.to_dataset.lower(),
        rel.to_columns[0].lower(),
    )


def overlap_sweep_candidates(
    datasets: list[Dataset],
    matched: set[tuple[str, str]],
    *,
    cap: int = _OVERLAP_SWEEP_CAP,
) -> tuple[list[Relationship], int, int]:
    """Every key-or-near-key column pair, across different datasets, that no
    existing edge already covers on either endpoint, restricted to
    type-compatible pairs, sorted deterministically and capped at ``cap``.

    ``matched`` is the set of ``(dataset identifier, column name)``, both
    lowercased, that a cheaper rule (declared or name-inferred) already has
    an edge on; a key-shaped column already covered never re-enters here,
    which is the entire reason this sweep runs after inference rather than
    instead of it.

    Returns ``(kept, elided, cap)``: ``cap`` is echoed back (rather than left
    for the caller to import as a private constant) so a checkpoint payload
    can always report the bound that applied, even when the caller passes no
    explicit ``cap`` and gets the default. ``elided`` is how many candidates
    the cap dropped, per the issue's bounding requirement. Every returned
    candidate is a real ``Relationship`` (``kind=OVERLAP_INFERRED``,
    unmeasured: ``verified`` and ``orphan_fraction`` stay unset until a probe
    actually runs), so pricing (:func:`overlap_sweep_statements`) and running
    (:func:`probe_overlap_candidates`) both select from exactly this list, the
    same one-source-of-truth pattern :func:`probe_candidates` uses for
    ``--verify``.
    """

    pool: list[tuple[Dataset, ColumnProfile]] = []
    for dataset in datasets:
        for col in dataset.columns:
            if (dataset.identifier.lower(), col.name.lower()) in matched:
                continue
            if _is_key_or_near_key(col, dataset.row_count):
                pool.append((dataset, col))

    # Each unordered pair of pool entries is visited exactly once (`pool` has
    # no duplicate (dataset, column), and enumerate/pool[i+1:] never revisits
    # a pair), so no dedup is needed here the way `matched` needed one above.
    candidates: list[Relationship] = []
    for i, a in enumerate(pool):
        for b in pool[i + 1 :]:
            if a[0].identifier == b[0].identifier:
                continue
            if not _type_compatible(a[1].data_type, b[1].data_type):
                continue
            child, parent = _order_by_strength(a, b)
            candidates.append(
                Relationship(
                    from_dataset=child[0].identifier,
                    from_columns=[child[1].name],
                    to_dataset=parent[0].identifier,
                    to_columns=[parent[1].name],
                    kind=RelationshipKind.OVERLAP_INFERRED,
                )
            )

    candidates.sort(key=_sweep_sort_key)
    elided = max(0, len(candidates) - cap)
    return candidates[:cap], elided, cap


def overlap_sweep_statements(candidates: list[Relationship], dialect: str) -> list[str]:
    """The exact SQL :func:`probe_overlap_candidates` will run, one statement
    per batch of candidates, in the adapter's dialect. Exists so a billed caller
    can dry-run the sweep for a cost estimate before confirming the spend.

    Every candidate :func:`overlap_sweep_candidates` returns is already
    single-column by construction, so this skips the `probe_candidates`
    composite-key filter ``--verify`` needs; there is nothing to filter. The
    batching in :func:`probe_batches` is the same, and matters more here: the
    sweep runs up to ``_OVERLAP_SWEEP_CAP`` probes, so an unbatched sweep on a
    connector with a per-table minimum pays that minimum a hundred times over
    for a pool whose answers are two counts apiece."""

    return [
        _transpile_probe(_batched_probe_sql(batch), dialect)
        for batch in probe_batches(candidates)
    ]


def probe_overlap_candidates(
    adapter: Adapter,
    candidates: list[Relationship],
    *,
    timeout_seconds: float = 30.0,
    progress: ProgressReporter | None = None,
) -> int:
    """Probe each sweep candidate for real containment, in place.

    A candidate whose containment clears both ``_OVERLAP_MIN_OBSERVATIONS``
    and ``_OVERLAP_ORPHAN_CEILING`` is proposed: mutated to ``verified=True``,
    its measured ``orphan_fraction``, and a ``confidence`` derived from it.
    Anything short of that is left exactly as :func:`overlap_sweep_candidates`
    built it (``verified=False``), which doubles as how a caller tells
    proposed from rejected afterward: filter ``candidates`` on ``verified``
    rather than trust this function's return value for that split.

    In-place mutation rather than a returned list of survivors is
    deliberate: it is what keeps a mid-loop ``OverCeilingError`` (this raises,
    it does not catch) non-destructive. Whatever this already decided about a
    candidate before the ceiling hit stays decided on the very object the
    caller is still holding, the same way :func:`verify_relationships`
    survives its own mid-loop ceiling by mutating in place rather than
    building a return value that a raise would discard.

    Only the two aggregate counts the probe itself computes are ever read;
    reuses :func:`_batched_probe_sql` verbatim, so this is exactly as
    value-blind as :func:`verify_relationships`.

    Returns the count rejected by measurement (a candidate the ceiling cut
    off before it was probed at all is neither proposed nor counted here).
    """

    rejected = 0
    for batch in probe_batches(candidates):
        for rel, nonnull, orphans in _run_probe_batch(
            adapter, batch, timeout_seconds=timeout_seconds
        ):
            if progress is not None:
                progress.advance()
            if nonnull < _OVERLAP_MIN_OBSERVATIONS:
                rejected += 1
                continue
            fraction = orphans / nonnull
            if fraction > _OVERLAP_ORPHAN_CEILING:
                rejected += 1
                continue
            rel.verified = True
            rel.orphan_fraction = round(fraction, 4)
            rel.confidence = round(min(0.95, max(0.05, 1.0 - fraction)), 4)
    return rejected


def declared_relationships(
    defs: ProjectDefinitions, known_identifiers: list[str]
) -> tuple[list[Relationship], list[str]]:
    """Declared joins from the dbt project, resolved against this connection's
    identifiers.

    A ``relationships`` test is the project's own statement of a foreign key, so
    every resolvable one is emitted at confidence 1.0. Resolution never guesses:
    an endpoint matching nothing or matching more than one object yields a note
    instead of an edge (a declared relation missing from the connection is a
    drift signal worth surfacing, not an error). Empty definitions (the common
    explore-without-dbt case) yield nothing.
    """

    relationships: list[Relationship] = []
    notes: list[str] = []
    seen: set[tuple[str, str, str, str]] = set()
    for fk in defs.foreign_keys:
        child, child_ambiguous = resolve_declared(
            fk.relation, fk.model, known_identifiers
        )
        parent, parent_ambiguous = resolve_declared(
            fk.to_relation, fk.to_model, known_identifiers
        )
        label = f"declared join {fk.model}.{fk.column} -> {fk.to_model}.{fk.to_column}"
        if child is None or parent is None:
            if child_ambiguous or parent_ambiguous:
                notes.append(
                    f"{label} matches more than one object here; skipped rather "
                    "than guessed"
                )
            else:
                notes.append(
                    f"{label} references a relation not in this connection's inventory"
                )
            continue
        key = (
            child.lower(),
            (fk.column.lower(),),
            parent.lower(),
            (fk.to_column.lower(),),
        )
        if key in seen:
            continue
        seen.add(key)
        relationships.append(
            Relationship(
                from_dataset=child,
                from_columns=[fk.column],
                to_dataset=parent,
                to_columns=[fk.to_column],
                kind=RelationshipKind.DECLARED,
                confidence=1.0,
                declaration_sources=[fk.source],
            )
        )
    for declaration in defs.declared_relationships:
        child, child_ambiguous = resolve_declared(
            declaration.relation, declaration.model, known_identifiers
        )
        parent, parent_ambiguous = resolve_declared(
            declaration.to_relation, declaration.to_model, known_identifiers
        )
        label = declaration.name or (
            f"declared relationship {declaration.model} -> {declaration.to_model}"
        )
        if child is None or parent is None:
            reason = (
                "matches more than one object here"
                if (child_ambiguous or parent_ambiguous)
                else "references a relation not in this connection's inventory"
            )
            notes.append(f"{label} {reason}; skipped rather than guessed")
            continue
        from_columns = [pair[0] for pair in declaration.column_pairs]
        to_columns = [pair[1] for pair in declaration.column_pairs]
        key = (
            child.lower(),
            tuple(c.lower() for c in from_columns),
            parent.lower(),
            tuple(c.lower() for c in to_columns),
        )
        if key in seen:
            continue
        seen.add(key)
        source = declaration.source + (
            f" relationship '{declaration.name}'" if declaration.name else ""
        )
        relationships.append(
            Relationship(
                from_dataset=child,
                from_columns=from_columns,
                to_dataset=parent,
                to_columns=to_columns,
                kind=RelationshipKind.DECLARED,
                confidence=1.0,
                declared_by=source,
                declaration_sources=[source],
            )
        )
    return relationships, notes


def declaration_relationships(
    defs: ProjectDefinitions, known_identifiers: list[str]
) -> tuple[list[Relationship], list[str]]:
    """Joins a model's own declaration states (#498), resolved like the rest.

    A column declared with ``references: <model>.<column>`` (#491) is the
    project saying which parent that column points at, so it arrives at the
    declared tier beside a ``relationships`` test and a semantic entity.
    ``declared_by`` names the declaring column, because the declaration is
    something a reader can open and the edge does not otherwise say where it
    came from. The parent is resolved through the relation the project
    compiled it to where there is one, and by name otherwise, with the same
    never-guess rule :func:`declared_relationships` applies: an endpoint
    matching nothing or several objects yields a note instead of an edge.
    """

    relationships: list[Relationship] = []
    notes: list[str] = []
    seen: set[tuple] = set()
    for model, declaration in sorted(defs.model_declarations.items()):
        for column, meaning in sorted(declaration.columns.items()):
            if not meaning.references:
                continue
            parent_model, _, parent_column = meaning.references.rpartition(".")
            label = f"declared reference {model}.{column} -> {meaning.references}"
            if not parent_model or not parent_column:
                notes.append(
                    f"{label} does not name <model>.<column>; skipped rather than "
                    "guessed"
                )
                continue
            child, child_ambiguous = resolve_declared(
                declaration.relation, model, known_identifiers
            )
            # A parent is named the way `ref()` names it (#895): a version
            # label is that version, a versioned model's bare name its default.
            # Only a known versioned model's label is split: `raw.vendors` is a
            # source, and its `.vendors` is not a version.
            parent_label = defs.version_defaults.get(parent_model, parent_model)
            base, version = split_label(parent_label)
            if version is not None and not (
                parent_label in defs.model_relations or base in defs.version_defaults
            ):
                version = None
            parent, parent_ambiguous = resolve_declared(
                defs.model_relations.get(parent_label)
                or defs.source_relations.get(parent_model),
                f"{base}_v{version}" if version is not None else parent_model,
                known_identifiers,
            )
            if child is None or parent is None:
                reason = (
                    "matches more than one object here"
                    if (child_ambiguous or parent_ambiguous)
                    else "references a relation not in this connection's inventory"
                )
                notes.append(f"{label} {reason}; skipped rather than guessed")
                continue
            key = (child.lower(), column.lower(), parent.lower(), parent_column.lower())
            if key in seen:
                continue
            seen.add(key)
            relationships.append(
                Relationship(
                    from_dataset=child,
                    from_columns=[column],
                    to_dataset=parent,
                    to_columns=[parent_column],
                    kind=RelationshipKind.DECLARED,
                    confidence=1.0,
                    declared_by=f"declaration {model}.{column}",
                    declaration_sources=["declaration"],
                )
            )
    return relationships, notes


def semantic_relationships(
    joins: list[EntityJoin], known_identifiers: list[str]
) -> tuple[list[Relationship], list[str]]:
    """The semantic layer's declared entity graph, resolved against this
    connection's identifiers.

    A shared entity is a join the layer states outright, with the physical key
    named per model, so these arrive at the **declared** tier beside the project's
    ``relationships`` tests rather than at the inferred one. That is not a
    generosity: a name-based inference is a guess about whether a join exists,
    while this is the layer telling dex which join it performs, and the key
    routinely differs between the two sides in a way no name-matching rule would
    ever find.

    Resolution is :func:`resolve_declared`, the same function and the same
    never-guess rule the ``relationships`` tests go through, so an endpoint
    matching nothing or matching several objects yields a note instead of an edge.
    A semantic model pointing at a relation this connection does not hold is a real
    signal (the project was compiled against a different target), which is why it
    is said rather than dropped.

    ``declared_by`` names the entity, because that is the part a reader can look up
    with ``explore semantic list`` and the only part the edge does not already
    carry.
    """

    relationships: list[Relationship] = []
    notes: list[str] = []
    seen: set[tuple[str, str, str, str]] = set()
    for join in joins:
        child, child_ambiguous = resolve_declared(
            join.child_relation, join.child_model, known_identifiers
        )
        parent, parent_ambiguous = resolve_declared(
            join.parent_relation, join.parent_model, known_identifiers
        )
        label = (
            f"semantic entity '{join.entity}' joins {join.child_model}."
            f"{join.child_column} -> {join.parent_model}.{join.parent_column}"
        )
        if child is None or parent is None:
            if child_ambiguous or parent_ambiguous:
                notes.append(
                    f"{label}, and at least one side matches more than one object "
                    "here; skipped rather than guessed"
                )
            else:
                notes.append(
                    f"{label}, and at least one side is not in this connection's "
                    "inventory"
                )
            continue
        key = (
            child.lower(),
            join.child_column.lower(),
            parent.lower(),
            join.parent_column.lower(),
        )
        if key in seen:
            continue
        seen.add(key)
        relationships.append(
            Relationship(
                from_dataset=child,
                from_columns=[join.child_column],
                to_dataset=parent,
                to_columns=[join.parent_column],
                kind=RelationshipKind.DECLARED,
                confidence=1.0,
                declared_by=f"semantic entity '{join.entity}'",
            )
        )
    return relationships, notes


def resolve_declared(
    relation: str | None, name: str, known: list[str]
) -> tuple[str | None, bool]:
    """One declared endpoint as a unique known identifier, or why not.

    Tries the most specific form first (the manifest's quote-stripped
    ``db.schema.table``, or the model / ``source.table`` name from YAML), then
    progressively shorter dotted suffixes: the manifest's database component
    routinely disagrees with the adapter-normalized identifier (a DuckDB file
    stem, a profile database alias), while the suffix still pins the object.
    Returns ``(identifier, False)`` on a unique match, ``(None, True)`` when a
    suffix matched several objects (shorter suffixes only widen, so stop), and
    ``(None, False)`` when nothing matched at all.
    """

    parts = (relation or name).split(".")
    for start in range(len(parts)):
        matches = match_identifier(".".join(parts[start:]), known)
        if len(matches) == 1:
            return matches[0], False
        if len(matches) > 1:
            return None, True
    return None, False


def _match_parent(
    col: ColumnProfile,
    stem: str,
    parent: Dataset,
    parent_keys: list[list[str]],
    host_counts: dict[str, int],
    suppressed: list[SuppressedMatch] | None,
    affixes: EntityAffixes | None = None,
    affix_matches: list[AffixMatch] | None = None,
) -> tuple[list[str], float] | None:
    parent_table = parent.identifier.rsplit(".", 1)[-1]
    stripped = _LAYER_PREFIX.sub("", parent_table)
    # Match the raw stripped name too, not just its singular: an already-singular
    # table like `status` would otherwise be mangled by the heuristic inflector.
    parent_entities = {stripped.lower(), _singularize(stripped).lower()}

    parent_cols = {c.name.lower(): c for c in parent.columns}
    # Single-column keys only: a composite member alone is not unique, so
    # treating it as the parent's key would inflate join confidence and invent
    # many-to-one edges toward fact tables.
    parent_key_names = {k[0].lower() for k in parent_keys if len(k) == 1}
    fk = col.name.lower()
    stem_l = stem.lower()

    # Strongest: <entity>_id / <entity>Id (or the _key equivalents) pointing at
    # the parent named <entity>, joining to the parent's id-shaped key (bare
    # `id`/`key`, `<entity>_id`, or `<entity>id`, for each suffix in
    # `_ID_SUFFIXES`).
    if stem_l in parent_entities or _singularize(stem).lower() in parent_entities:
        targets = list(_ID_SUFFIXES)
        targets += [f"{stem_l}_{suffix}" for suffix in _ID_SUFFIXES]
        targets += [f"{stem_l}{suffix}" for suffix in _ID_SUFFIXES]
        for target in targets:
            pcol = parent_cols.get(target)
            if pcol is not None and _type_compatible(col.data_type, pcol.data_type):
                base = 0.85 if target in parent_key_names else 0.5
                return [pcol.name], _score(base, col, pcol)

    # Weaker: the exact-name tier above missed because the parent's name
    # carries a house-convention affix a bare layer prefix doesn't cover (a
    # CDC history table, a landing-zone `_data`/`_raw` suffix, a versioned
    # `_v2` table, ...). Stripping the configured affixes and retrying the
    # same comparison catches these (issue #208), at a base confidence kept
    # below every tier above so an unambiguous match is never re-ranked
    # behind a guess that needed help. Tried only when `affixes` is passed,
    # so a caller that doesn't configure it pays nothing extra.
    if affixes is not None:
        affix_stripped = _strip_configured_affixes(stripped, affixes)
        if affix_stripped and affix_stripped != stripped.lower():
            affix_entities = {affix_stripped, _singularize(affix_stripped).lower()}
            if stem_l in affix_entities or _singularize(stem).lower() in affix_entities:
                targets = list(_ID_SUFFIXES)
                targets += [f"{stem_l}_{suffix}" for suffix in _ID_SUFFIXES]
                targets += [f"{stem_l}{suffix}" for suffix in _ID_SUFFIXES]
                for target in targets:
                    pcol = parent_cols.get(target)
                    if pcol is not None and _type_compatible(
                        col.data_type, pcol.data_type
                    ):
                        base = 0.5 if target in parent_key_names else 0.25
                        if affix_matches is not None:
                            affix_matches.append(
                                AffixMatch(col.name, parent.identifier, affix_stripped)
                            )
                        return [pcol.name], _score(base, col, pcol)

    # Same-named foreign key shared by both tables (e.g. customer_id in both),
    # joining to the parent's key of that name. Trusted only when the name
    # isn't itself a generic convention shared by many unrelated datasets'
    # own keys (_GENERIC_NAME_MIN_HOSTS) — otherwise every table sharing the
    # convention would cross-match every other, as CDC exports do.
    if fk in parent_cols and fk in parent_key_names:
        pcol = parent_cols[fk]
        if _type_compatible(col.data_type, pcol.data_type):
            host_count = host_counts.get(fk, 0)
            if host_count >= _GENERIC_NAME_MIN_HOSTS:
                if suppressed is not None:
                    suppressed.append(SuppressedMatch(fk, host_count))
            else:
                return [pcol.name], _score(0.6, col, pcol)

    # Same key suffix once each side's table-alias prefix is stripped: TPC-H
    # names a foreign key after the *child's* alias, not the parent's entity
    # (LINEITEM.l_orderkey -> ORDERS.o_orderkey), which the entity-name branch
    # above can't see since "l" and "o" aren't ORDERS's entity name. Skipped
    # when stripping collapses the name to a bare suffix (e.g. "x_key" -> "key"),
    # which is too generic to trust as a match.
    fk_bare = _dealias(fk)
    if fk_bare != fk and fk_bare not in _ID_SUFFIXES:
        for pname, pcol in parent_cols.items():
            if (
                pname in parent_key_names
                and _dealias(pname) == fk_bare
                and _type_compatible(col.data_type, pcol.data_type)
            ):
                return [pcol.name], _score(0.55, col, pcol)

    return None


def _score(base: float, child: ColumnProfile, parent: ColumnProfile) -> float:
    """Refine a name-derived confidence with the aggregates already profiled.

    Containment is the cheap value-overlap check: a true FK's distinct count
    cannot exceed its parent key's, and (for numerics) its range sits inside the
    parent's. Both signals come from the profile pass, so this stays free and
    metadata-only, with no extra queries.
    """

    confidence = base
    if child.distinct_count is not None and parent.distinct_count is not None:
        if child.distinct_count <= parent.distinct_count:
            confidence += 0.05
        else:
            confidence -= 0.15

    bounds = (child.min_value, child.max_value, parent.min_value, parent.max_value)
    if all(_is_number(v) for v in bounds):
        contained = (
            parent.min_value <= child.min_value and child.max_value <= parent.max_value
        )
        confidence += 0.05 if contained else -0.1

    return round(min(0.95, max(0.05, confidence)), 4)


def _is_number(value: object | None) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool)


def _type_compatible(a: str, b: str) -> bool:
    return _type_family(a) == _type_family(b)


def _type_family(data_type: str) -> str:
    upper = data_type.upper()
    if any(h in upper for h in ("INT", "HUGEINT", "DECIMAL", "NUMERIC")):
        return "integer"
    if any(h in upper for h in ("CHAR", "TEXT", "STRING", "VARCHAR", "UUID")):
        return "text"
    if any(h in upper for h in ("DOUBLE", "FLOAT", "REAL")):
        return "float"
    return upper


def _singularize(name: str) -> str:
    """Best-effort singular of a table name for entity matching (orders -> order).

    A heuristic, not a real inflector: it covers the common -s/-es/-ies plurals and
    deliberately leaves -ss words (address, class) untouched, since those are
    singular nouns that a naive trailing-s strip would corrupt. Irregular plurals
    (people, data) are not inverted; matching simply falls through for those.
    """

    lower = name.lower()
    if lower.endswith("ies") and len(name) > 3:
        return name[:-3] + "y"
    if lower.endswith(("ses", "xes", "zes", "ches", "shes")):
        return name[:-2]
    if lower.endswith("s") and not lower.endswith("ss"):
        return name[:-1]
    return name


def _distinct_of(dataset: Dataset, column: str) -> int | None:
    for col in dataset.columns:
        if col.name == column:
            return col.distinct_count
    return None
