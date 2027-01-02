"""What the explore commands return.

Each record carries the domain objects the command produced plus the counts and
notes that explain them. The notes are the part worth guarding: they say why an
object was skipped, which profiles were reused, which relationships were folded
as replica lineage, which name matches were suppressed as too generic. A caller
that only sees the numbers cannot tell a complete answer from a truncated one, so
the notes travel with the result rather than being printed and dropped.

Counts that a caller can compute from a list it already has (``object_count`` from
``objects``) are derived when the payload is built, not stored twice.
"""

from __future__ import annotations

from typing import Any, ClassVar, Literal

from pydantic import BaseModel, Field

from ..adapters.base import VALUE_DOMAIN_CAP
from ..cache import (
    Dataset,
    DexCache,
    Relationship,
    WarehouseValue,
    spell_non_finite,
)
from ..errors import StatementStage
from ..results import Result
from ..values_free import COLUMN_VALUE_FIELDS
from .semantic import SemanticCatalog
from .summary import (
    MAX_DECLARED_COLUMNS,
    ExcludedObjects,
    MapObject,
    SkippedObjects,
    capped_declaration,
)


class InventoryEntry(BaseModel):
    """One object as inventory sees it: metadata only, never a scan.

    ``row_estimate`` is what the connector's catalog reports, which on several
    warehouses is an estimate maintained by the optimizer rather than an exact
    count, hence the name. ``rank_score`` is present only when ranking ran.
    """

    identifier: str
    object_type: str | None = None
    row_estimate: int | None = None
    column_count: int | None = None
    rank_score: float | None = None
    #: What reads the table as an append-only raw log (#2114): its declaration, or
    #: its column names. The payload leaves the key out on every other object.
    raw_log: dict[str, Any] | None = None


class InventoryResult(Result):
    """A ranked call caps what comes back (#289): a full catalog dump sorted by
    score is not a shortlist, and at thousands of objects the rank is the one
    part a caller never reads. ``elided_object_count`` says how many eligible
    objects the cap left out; ``--limit`` widens the cap and ``--all`` lifts it
    entirely, both no-ops on an unranked call, which carries no order to cut
    from and stays uncapped.

    ``notes`` is always reported, the same convention ``map``/``diagram``/
    ``query`` use: an empty list on an unranked call means there was nothing to
    say, and on a ranked one it never is, since a ranked call always states its
    basis (see ``inventory()``).
    """

    always_reports_notes: ClassVar[bool] = True

    objects: list[InventoryEntry] = Field(default_factory=list)
    ranked: bool = False
    elided_object_count: int = 0
    # What a ranked call left out by default (#1311). Reported on a ranked call
    # only, where `count: 0` says nothing was left out; an unranked call leaves
    # nothing out and carries no such block.
    excluded: ExcludedObjects | None = None

    def data(self) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "object_count": len(self.objects),
            "objects": [
                o.model_dump(
                    mode="json", exclude={"raw_log"} if o.raw_log is None else None
                )
                for o in self.objects
            ],
            "ranked": self.ranked,
            "elided_object_count": self.elided_object_count,
        }
        if self.excluded is not None:
            payload["excluded"] = self.excluded.model_dump(mode="json")
        return payload


def _profile_dataset_payload(
    dataset: Dataset,
    *,
    show_all_columns: bool,
    value_domain_cap: int = VALUE_DOMAIN_CAP,
) -> dict[str, Any]:
    """One profiled dataset, verdict first (#288): the fields a caller asked
    `explore profile` for -- grain, keys, data quality, row count -- lead the
    serialized dict, and ``columns``, the field that grows without bound and
    is the first thing a truncating agent harness cuts off, comes last. Key
    order means nothing to a parser and everything to an agent reading a
    truncated result.

    Column detail is summarized the same way: by default only the columns
    carrying a finding (see :meth:`~..cache.Dataset.columns_with_findings`),
    with the rest counted rather than silently dropped. ``show_all_columns``
    (``--columns all``) restores every column.

    Two more reductions (#290), both to the serialized shape and never to the
    cached profile. A per-column field that is null on every column being
    serialized is dropped from each of them and named once in
    ``suppressed_fields``, so a caller reading a 107-column table pays for no
    copy of ``"pii_overridden": null`` and can still tell a field that was
    omitted from one that was never part of the contract; the judgment is over
    the columns the payload carries, so it is consistent with itself in both
    column modes, and ``suppressed_fields`` sits ahead of ``columns`` so a
    truncated read still explains the absence. And each ``value_domain`` is cut
    to its ``value_domain_cap`` most frequent values with the remainder folded
    into the domain's ``elided`` count (``values`` plus ``elided`` stays the
    exact distinct total), so a wide enumeration reads as a summary rather than
    a column dump.

    A dataset profiled or served in values-free mode (#591) carries no column
    value at all: ``min_value``, ``max_value`` and ``value_domain`` are absent
    from every column rather than null, named once in ``withheld_fields``, and
    kept out of ``suppressed_fields``, whose meaning ("null on every column
    shown") they do not share.
    """

    withheld = list(COLUMN_VALUE_FIELDS) if dataset.values_withheld else []
    kept, elided = dataset.columns_with_findings(everything=show_all_columns)
    columns = [c.model_dump(mode="json", exclude=set(withheld)) for c in kept]
    cap = max(0, value_domain_cap)
    for column in columns:
        domain = column.get("value_domain")
        if domain is not None and len(domain["values"]) > cap:
            domain["elided"] += len(domain["values"]) - cap
            domain["values"] = domain["values"][:cap]
    suppressed = _fields_null_everywhere(columns)
    for column in columns:
        for name in suppressed:
            del column[name]
    payload: dict[str, Any] = {
        "identifier": dataset.identifier,
        "object_type": dataset.object_type,
        "row_count": dataset.row_count,
        "byte_size": dataset.byte_size,
        "candidate_keys": dataset.candidate_keys,
        "grain": dataset.grain,
        # Beside the two fields it explains, because a reason separated from
        # them is meaningless and has to survive the same truncation.
        "key_evidence": [e.model_dump(mode="json") for e in dataset.key_evidence],
        "composite_keys": dataset.composite_keys,
        "rank_score": dataset.rank_score,
        "data_quality": dataset.data_quality,
        # Severity-ordered, structured: which of `data_quality`'s free-text
        # notes and which columns' own `null_fraction` are worth acting on
        # (#291), not a replacement for either.
        "findings": [f.model_dump(mode="json") for f in dataset.findings],
        "profiled_at": dataset.profiled_at,
        "semantic_models": dataset.semantic_models,
    }
    if dataset.declaration is not None:
        # Only under --use-project and only where a declaration resolved (#498):
        # absent otherwise, so a run without the flag reads exactly as before.
        payload["declaration"] = capped_declaration(
            dataset.declaration,
            None if show_all_columns else MAX_DECLARED_COLUMNS,
        ).model_dump(mode="json")
    if dataset.raw_log is not None:
        payload["raw_log"] = dataset.raw_log
    payload["suppressed_fields"] = suppressed
    if withheld:
        # Ahead of `columns`, for the reason `suppressed_fields` is: a truncated
        # read still says why the fields are not there.
        payload["withheld_fields"] = withheld
    payload["columns"] = columns
    payload["elided_column_count"] = elided
    return payload


def _fields_null_everywhere(columns: list[dict[str, Any]]) -> list[str]:
    """The keys whose value is ``None`` on every one of ``columns``, in the
    order the column shape declares them. Empty when there are no columns:
    nothing can be null everywhere on nothing, and an empty list is the
    positive statement that the columns shown carry their full shape."""

    if not columns:
        return []
    return [key for key in columns[0] if all(c.get(key) is None for c in columns)]


class ProfileResult(Result):
    """Profiles for the requested objects, freshly scanned or served from cache.

    ``datasets`` is the full requested set either way, so a caller reads one list
    and does not have to reassemble it; ``profiled_count`` and
    ``cache_hit_count`` say which half each came from. ``datasets`` itself always
    holds every column, unreduced: ``show_all_columns`` and ``value_domain_cap``
    only control what ``data()`` serializes, so a library caller reading
    ``ProfileResult.datasets`` directly is never affected by the CLI's
    ``--columns`` default or by a repo's ``profile_value_domain_cap``.
    """

    datasets: list[Dataset] = Field(default_factory=list)
    profiled_count: int = 0
    cache_hit_count: int = 0
    cache_path: str = ""
    updated_at: str = ""
    show_all_columns: bool = False
    value_domain_cap: int = VALUE_DOMAIN_CAP

    def data(self) -> dict[str, Any]:
        return {
            "datasets": [
                _profile_dataset_payload(
                    d,
                    show_all_columns=self.show_all_columns,
                    value_domain_cap=self.value_domain_cap,
                )
                for d in self.datasets
            ],
            "profiled_count": self.profiled_count,
            "cache_hit_count": self.cache_hit_count,
            "cache_path": self.cache_path,
            "updated_at": self.updated_at,
        }


class ConflictingRelationshipDeclaration(BaseModel):
    """One of two or more declarations that disagree about the same join.

    ``column_pairs`` is ordered ``[from_column, to_column]`` entries, exactly
    the shape a composite join needs; ``source`` names where this particular
    declaration came from (a ``relationships`` test, a semantic layer's shared
    entity, or a native declaration), the same provenance a non-conflicting
    edge already carries in ``declaration_sources``.
    """

    column_pairs: list[list[str]] = Field(default_factory=list)
    source: str = ""


class DeclaredRelationshipConflict(BaseModel):
    """Two or more declarations state a join between the same two datasets
    with different column pairs (#408).

    Both edges still appear in ``relationships``/``edges``; this is the one
    place that says they disagree, since which columns actually join is a
    fact about the warehouse only one declaration can be right about, and dex
    never guesses which by silently picking a winner or merging one column
    set into the other.
    """

    from_dataset: str
    to_dataset: str
    declarations: list[ConflictingRelationshipDeclaration] = Field(default_factory=list)


class RelationshipsResult(Result):
    """Joins across the objects in scope, with what earned each one.

    ``declared_count`` is every join the project states, from either channel: a
    ``relationships`` test or a semantic layer's shared entity.
    ``semantic_join_count`` is how many of those the second channel contributed,
    which is worth its own number because it is the one that appears only under
    ``--use-project`` on a project with a semantic layer, and a reader comparing
    two runs otherwise sees `declared_count` move with no field explaining it.

    ``conflicts`` names every pair of datasets more than one declaration joins
    with different columns; see :class:`DeclaredRelationshipConflict`. Empty is
    the positive statement that every declaration touching the same two
    datasets agreed.

    ``excluded`` names the Elementary package's own tables inference left out,
    neither profiled nor joined (#1494), in the shape ``map`` reports them;
    always present, so ``count: 0`` says nothing was left out.
    """

    relationships: list[Relationship] = Field(default_factory=list)
    declared_count: int = 0
    semantic_join_count: int = 0
    profiled_count: int = 0
    cache_hit_count: int = 0
    carried_relationship_count: int = 0
    conflicts: list[DeclaredRelationshipConflict] = Field(default_factory=list)
    excluded: ExcludedObjects = Field(default_factory=ExcludedObjects)
    cache_path: str = ""
    updated_at: str = ""

    def data(self) -> dict[str, Any]:
        return {
            "relationships": [r.model_dump(mode="json") for r in self.relationships],
            "declared_count": self.declared_count,
            "semantic_join_count": self.semantic_join_count,
            "inferred_count": len(self.relationships) - self.declared_count,
            "profiled_count": self.profiled_count,
            "cache_hit_count": self.cache_hit_count,
            "carried_relationship_count": self.carried_relationship_count,
            "conflicts": [c.model_dump(mode="json") for c in self.conflicts],
            "excluded": self.excluded.model_dump(mode="json"),
            "cache_path": self.cache_path,
            "updated_at": self.updated_at,
        }


class RankedObject(BaseModel):
    identifier: str
    rank_score: float | None = None


class MapResult(Result):
    """The whole landscape in one pass: inventory, profiles, and relationships.

    The payload is the map itself, budgeted: what each top-ranked object is, what
    identifies it, what is wrong with it, and how it joins. The counts stay
    alongside it unchanged, so a caller reading them today reads the same numbers
    tomorrow. What the payload never carries is the whole cache, which on a real
    warehouse is megabytes of stdout, and never a column value; see
    :mod:`.summary` for the budget and what it deliberately omits.

    ``notes`` is always reported, like ``diagram`` and ``query``: an empty list is
    the positive statement "nothing was elided", and without it a caller cannot
    tell a complete map from a capped one.

    ``cache`` is the composed cache this run wrote, handed back so a library
    caller has the datasets and relationships without a second read. It stays out
    of the payload for the same reason it always did.
    """

    always_reports_notes: ClassVar[bool] = True

    cache: DexCache | None = None
    cache_path: str = ""
    object_count: int = 0
    profiled_count: int = 0
    cache_hit_count: int = 0
    skipped_count: int = 0
    # Which objects the rank cutoff did not profile, not only how many (#540).
    # Always reported: `count: 0` is the positive statement that nothing was
    # skipped, the same way an empty `notes` is.
    skipped: SkippedObjects = Field(default_factory=SkippedObjects)
    # What ranking left out by default (#1311): Elementary's own tables. Always
    # reported, `count: 0` when nothing was left out.
    excluded: ExcludedObjects = Field(default_factory=ExcludedObjects)
    carried_forward_count: int = 0
    out_of_scope_carried_count: int = 0
    dropped_count: int = 0
    carried_relationship_count: int = 0
    relationship_count: int = 0
    pii_column_count: int = 0
    data_quality_note_count: int = 0
    top_objects: list[RankedObject] = Field(default_factory=list)
    objects: list[MapObject] = Field(default_factory=list)
    edges: list[Relationship] = Field(default_factory=list)
    conflicts: list[DeclaredRelationshipConflict] = Field(default_factory=list)
    elided_object_count: int = 0
    elided_column_count: int = 0
    elided_edge_count: int = 0
    updated_at: str = ""

    def data(self) -> dict[str, Any]:
        # `objects` and `edges` are lists of records rather than objects keyed by
        # identifier, for the reason spelled out on `DiagramResult.data`: a
        # warehouse object name must never become a JSON key, because the
        # envelope sanitizer matches key names against secret-like substrings and
        # a table legitimately called `access_tokens` would take the whole
        # command down on the way out.
        return {
            "cache_path": self.cache_path,
            "object_count": self.object_count,
            "profiled_count": self.profiled_count,
            "cache_hit_count": self.cache_hit_count,
            "skipped_count": self.skipped_count,
            "skipped": self.skipped.model_dump(mode="json"),
            "excluded": self.excluded.model_dump(mode="json"),
            "carried_forward_count": self.carried_forward_count,
            "out_of_scope_carried_count": self.out_of_scope_carried_count,
            "dropped_count": self.dropped_count,
            "carried_relationship_count": self.carried_relationship_count,
            "relationship_count": self.relationship_count,
            "pii_column_count": self.pii_column_count,
            "data_quality_note_count": self.data_quality_note_count,
            "top_objects": [o.model_dump(mode="json") for o in self.top_objects],
            # `declaration` only where one resolved (#498), so a map without
            # --use-project reads exactly as it did before the field existed.
            "objects": [
                o.model_dump(
                    mode="json",
                    exclude={
                        name
                        for name in ("declaration", "raw_log", "schedule")
                        if getattr(o, name) is None
                    },
                )
                for o in self.objects
            ],
            "edges": [e.model_dump(mode="json") for e in self.edges],
            "conflicts": [c.model_dump(mode="json") for c in self.conflicts],
            "elided_object_count": self.elided_object_count,
            "elided_column_count": self.elided_column_count,
            "elided_edge_count": self.elided_edge_count,
            "updated_at": self.updated_at,
        }


class DiagramResult(Result):
    """The cached map serialized as a Mermaid ER diagram.

    ``notes`` is always reported, like ``query`` and ``cluster``: an empty list
    is the positive statement "every eligible object and column is drawn", and
    without it a caller cannot tell a complete diagram from a capped one.

    ``entities`` maps each Mermaid entity name back to its fully-qualified
    warehouse identifier, because Mermaid names cannot carry dots and a caller
    resolving a box back to a real object has no other way to do it. It is a
    dict here and a list of records in the payload, deliberately: see
    :meth:`data`.
    """

    always_reports_notes: ClassVar[bool] = True

    mermaid: str = ""
    entities: dict[str, str] = Field(default_factory=dict)
    entity_count: int = 0
    edge_count: int = 0
    elided_entity_count: int = 0
    elided_column_count: int = 0
    elided_edge_count: int = 0
    #: The Elementary package's tables the diagram left out (#1494), in the
    #: shape ``map`` reports them; always present, so ``count: 0`` is the
    #: positive statement that nothing was left out.
    excluded: ExcludedObjects = Field(default_factory=ExcludedObjects)
    full: bool = False
    updated_at: str = ""

    def data(self) -> dict[str, Any]:
        # `entities` becomes a list of records rather than an object keyed by
        # entity name, because a warehouse object name must never become a JSON
        # key: the envelope sanitizer matches key names against secret-like
        # substrings, so a table legitimately called `access_tokens` or
        # `user_credentials` would raise on the way out and take the whole
        # command down with it. Nothing keyed by user data crosses this
        # boundary.
        return {
            "mermaid": self.mermaid,
            "entities": [
                {"entity": name, "identifier": identifier}
                for name, identifier in sorted(self.entities.items())
            ],
            "entity_count": self.entity_count,
            "edge_count": self.edge_count,
            "elided_entity_count": self.elided_entity_count,
            "elided_column_count": self.elided_column_count,
            "elided_edge_count": self.elided_edge_count,
            "excluded": self.excluded.model_dump(mode="json"),
            "full": self.full,
            "updated_at": self.updated_at,
        }


class LineageResult(Result):
    """The project graph from the manifest, with a plan's reach (#1765).

    Versioned: ``schema`` and ``schema_version`` name the JSON schema the
    payload validates against (:func:`~.lineage.schema`). Nodes and edges are
    lists of records, never objects keyed by a node id, for the reason
    :class:`DiagramResult` gives. Every field is an identifier, a code or a
    count, so the payload is the same in values-free mode.

    ``notes`` is always reported: an empty list would be the positive
    statement that nothing was capped or left out, and lineage always leaves
    tests out as nodes, which a note says.
    """

    always_reports_notes: ClassVar[bool] = True

    warning_codes: list[dict[str, Any]] = Field(default_factory=list)
    schema_name: str = ""
    schema_version: int = 0
    manifest: dict[str, Any] = Field(default_factory=dict)
    selection: dict[str, Any] = Field(default_factory=dict)
    nodes: list[dict[str, Any]] = Field(default_factory=list)
    edges: list[dict[str, Any]] = Field(default_factory=list)
    node_count: int = 0
    edge_count: int = 0
    elided_node_count: int = 0
    elided_edge_count: int = 0
    elided_column_count: int = 0
    elided_test_count: int = 0
    elided_entity_count: int = 0
    elided_dimension_count: int = 0
    elided_measure_count: int = 0
    elided_pii_count: int = 0
    schedule: dict[str, Any] = Field(default_factory=dict)
    #: The plan's summary; ``None`` (and absent from the payload) with no plan.
    plan: dict[str, Any] | None = None
    #: What ``--compare`` found; ``None`` (and absent from the payload) without it.
    comparison: dict[str, Any] | None = None
    #: Whether every column was traced; ``None`` (and, with the three below, absent
    #: from the payload) without ``--columns`` or ``--column``.
    completeness: str | None = None
    indeterminate: list[dict[str, Any]] = Field(default_factory=list)
    elided_column_edge_count: int = 0
    elided_indeterminate_count: int = 0
    #: What reads each path of the column followed; ``None`` (and absent from the
    #: payload) without ``--json-paths``.
    json_paths: dict[str, Any] | None = None
    elided_json_path_count: int = 0
    full: bool = False

    def data(self) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "warning_codes": [dict(entry) for entry in self.warning_codes],
            "schema": self.schema_name,
            "schema_version": self.schema_version,
            "manifest": dict(self.manifest),
            "selection": dict(self.selection),
            "nodes": [dict(node) for node in self.nodes],
            "edges": [dict(edge) for edge in self.edges],
            "node_count": self.node_count,
            "edge_count": self.edge_count,
            "elided_node_count": self.elided_node_count,
            "elided_edge_count": self.elided_edge_count,
            "elided_column_count": self.elided_column_count,
            "elided_test_count": self.elided_test_count,
            "elided_entity_count": self.elided_entity_count,
            "elided_dimension_count": self.elided_dimension_count,
            "elided_measure_count": self.elided_measure_count,
            "elided_pii_count": self.elided_pii_count,
            "schedule": dict(self.schedule),
            "full": self.full,
        }
        if self.plan is not None:
            payload["plan"] = dict(self.plan)
        if self.comparison is not None:
            payload["comparison"] = dict(self.comparison)
        if self.completeness is not None:
            payload["completeness"] = self.completeness
            payload["indeterminate"] = [dict(entry) for entry in self.indeterminate]
            payload["elided_column_edge_count"] = self.elided_column_edge_count
            payload["elided_indeterminate_count"] = self.elided_indeterminate_count
        if self.json_paths is not None:
            payload["json_paths"] = dict(self.json_paths)
            payload["elided_json_path_count"] = self.elided_json_path_count
        return payload


class ShapeResult(Result):
    """The structure of one JSON column (#2109).

    Versioned: ``schema`` and ``schema_version`` name the JSON schema the payload
    validates against (:func:`~.json_shape.schema`). Paths are a list of records,
    never an object keyed by path, for the reason :class:`DiagramResult` gives. No
    field carries a value, so the payload is the same in values-free mode.

    With a ``pending_confirmation`` the read is unfinished, and ``shape`` is
    ``None``: the paths a first read found are not the column's shape.
    """

    always_reports_notes: ClassVar[bool] = True

    schema_name: str = ""
    schema_version: int = 0
    object: str
    column: str
    column_type: str
    pii: dict[str, Any] | None = None
    limits: dict[str, int] = Field(default_factory=dict)
    scan: dict[str, Any] = Field(default_factory=dict)
    #: ``content``, ``counts``, ``paths`` and ``elided``.
    shape: dict[str, Any] | None = None
    withheld_fields: list[str] = Field(default_factory=list)

    def data(self) -> dict[str, Any]:
        head: dict[str, Any] = {
            "object": self.object,
            "column": self.column,
            "column_type": self.column_type,
            "pii": self.pii,
            "limits": dict(self.limits),
        }
        if self.shape is None:
            return head
        return {
            "schema": self.schema_name,
            "schema_version": self.schema_version,
            **head,
            "content": self.shape["content"],
            "counts": self.shape["counts"],
            "scan": dict(self.scan),
            "elided": self.shape["elided"],
            "withheld_fields": list(self.withheld_fields),
            "paths": self.shape["paths"],
        }


class QueryResult(Result):
    """One firewalled SELECT, capped and returned columnar.

    Columnar rather than row dicts on purpose: the envelope sanitizer refuses
    anything shaped like raw rows, and a caller wanting rows can zip the columns
    itself. ``tables`` is what the firewall resolved the query to touch, which is
    also what the audit ledger recorded.
    """

    always_reports_notes: ClassVar[bool] = True

    shape: Literal["columnar"] = "columnar"
    columns: list[str] = Field(default_factory=list)
    types: list[str] = Field(default_factory=list)
    cells: list[list[WarehouseValue]] = Field(default_factory=list)
    row_count: int = 0
    truncated: bool = False
    tables: list[str] = Field(default_factory=list)
    profiled_on_demand: list[str] = Field(default_factory=list)
    column_notes: dict[str, Any] | None = None
    query_notes: dict[str, Any] | None = None

    def data(self) -> dict[str, Any]:
        payload = {
            "shape": self.shape,
            "columns": self.columns,
            "types": self.types,
            "cells": spell_non_finite(self.cells),
            "row_count": self.row_count,
            "truncated": self.truncated,
            "tables": self.tables,
            "profiled_on_demand": self.profiled_on_demand,
        }
        if self.column_notes:
            payload["column_notes"] = self.column_notes
        if self.query_notes:
            payload["query_notes"] = self.query_notes
        return payload


class QueryStatementResult(BaseModel):
    """One statement's own outcome inside a call that carried several.

    Carries a verdict beside the payload because a batch is not all-or-nothing:
    the firewall adjudicates each statement on its own, so the third can be
    refused while the first two answered, and discarding those two would throw
    away work the caller has already been billed for. ``status`` is ``ok``,
    ``refused`` (the guard said no), ``failed`` (the warehouse did), or
    ``skipped`` (the budget ran out before this statement ran).

    ``line`` is the line the statement started on when it came from a file, and
    None when it came from argv, where the position is the whole address.

    ``stage`` sits beside ``reason`` for the same reason ``reason`` does: a
    failed statement's verdict is reported here and not through the envelope's
    own error, so which door the warehouse refused it at has to be here too. It
    is None on every statement the warehouse did not refuse, and on one refused
    by an adapter that cannot tell its doors apart.
    """

    index: int
    status: str
    line: int | None = None
    shape: Literal["columnar"] = "columnar"
    columns: list[str] = Field(default_factory=list)
    types: list[str] = Field(default_factory=list)
    cells: list[list[WarehouseValue]] = Field(default_factory=list)
    row_count: int = 0
    truncated: bool = False
    tables: list[str] = Field(default_factory=list)
    column_notes: dict[str, Any] | None = None
    query_notes: dict[str, Any] | None = None
    notes: list[str] = Field(default_factory=list)
    warnings: list[str] = Field(default_factory=list)
    error: str | None = None
    reason: str | None = None
    stage: StatementStage | None = None
    # The stable code a statement's error carries in values-free mode (#591),
    # the part of it guaranteed to quote no value. Absent outside the mode.
    code: str | None = None
    # Set only on a call run `--across` mirrored datasets (#545): which target
    # this variant ran against, and which of the caller's templates it was
    # expanded from (0-based), so variants of one probe line up across targets.
    target: str | None = None
    template: int | None = None


class QueryBatchResult(Result):
    """Several firewalled SELECTs from one call, each with its own verdict.

    ``profiled_on_demand`` sits here rather than on the statements because the
    scan is shared: the objects the whole batch needs are resolved as one set and
    profiled once, so two statements over the same unprofiled table pay for it
    once. The same is true of ``spend`` and ``cost``, which are the call's, not
    any one statement's.
    """

    always_reports_notes: ClassVar[bool] = True

    results: list[QueryStatementResult] = Field(default_factory=list)
    profiled_on_demand: list[str] = Field(default_factory=list)
    # The targets a `--across` call fanned out over, in the order given; absent
    # on an ordinary batch, whose payload stays exactly what it was.
    across: list[str] | None = None

    def data(self) -> dict[str, Any]:
        results = []
        for result in self.results:
            payload = result.model_dump(mode="json")
            for optional in (
                "column_notes",
                "query_notes",
                "target",
                "template",
                "code",
            ):
                if payload[optional] is None:
                    payload.pop(optional)
            results.append(payload)
        data: dict[str, Any] = {
            "shape": "columnar",
            "results": results,
            "statement_count": len(self.results),
            "ok_count": sum(1 for r in self.results if r.status == "ok"),
            "failed_count": sum(1 for r in self.results if r.status != "ok"),
            "profiled_on_demand": self.profiled_on_demand,
        }
        if self.across is not None:
            data["across"] = self.across
        return data


class ClusterResult(Result):
    """k-means over a bounded sample, reported as aggregates only.

    ``clusters`` holds sizes and centroids; no sampled row ever reaches here.
    ``sample_repeatable`` is load-bearing for interpretation: where the connector
    cannot seed its sampling, two runs draw different rows and can settle on a
    different k, so comparing them is meaningless. ``dropped_null_rows`` is
    measured by the SQL layer's own null filter (a companion count query, same
    table, same sample scope), not inferred from cells that never arrived; the
    clustering engine's own ``dropped_non_numeric_rows`` (rows that arrived but
    failed float coercion) lives nested in ``clustering``.
    """

    always_reports_notes: ClassVar[bool] = True

    object: str = ""
    total_rows: int | None = None
    dropped_null_rows: int | None = None
    sample_method: str = ""
    sample_repeatable: bool = False
    clustering: dict[str, Any] = Field(default_factory=dict)
    profiled_on_demand: list[str] = Field(default_factory=list)

    def data(self) -> dict[str, Any]:
        return {
            "object": self.object,
            "total_rows": self.total_rows,
            "dropped_null_rows": self.dropped_null_rows,
            "sample_method": self.sample_method,
            "sample_repeatable": self.sample_repeatable,
            "profiled_on_demand": self.profiled_on_demand,
            **self.clustering,
        }


class SemanticListResult(Result):
    """The metrics, dimensions, and entities the semantic layer exposes."""

    catalog: SemanticCatalog

    def data(self) -> dict[str, Any]:
        payload = self.catalog.to_data()
        # The catalog carries its own notes (a read-view caveat, a hosted
        # coverage note); the base class owns the notes key, so fold them in
        # rather than letting two sources fight over it.
        payload.pop("notes", None)
        return payload


class SemanticQueryResult(Result):
    """One metric query, from whichever backend answered it.

    ``backend`` matters to a caller because the two differ in who governs spend:
    the local backend renders the SQL and executes it under dex's cost guard,
    while dbt Cloud executes server-side where that guard is structurally
    unavailable, which is why a hosted result carries a ``hosted`` paradigm and
    says so in a warning rather than reporting a number it cannot know.

    ``execution`` is that distinction stated directly rather than left to be
    inferred from the backend's name: ``dex`` means dex ran the statement and the
    cost guard applied, ``vendor`` means the semantic layer ran it and no guard
    could. ``vendor`` and ``deployment`` are the other two axes ``backend``
    collapses; ``backend`` itself stays, unchanged, as the released spelling.
    """

    backend: str = ""
    vendor: str = ""
    deployment: str = ""
    execution: str = ""
    columns: list[str] = Field(default_factory=list)
    types: list[str] = Field(default_factory=list)
    cells: list[list[WarehouseValue]] = Field(default_factory=list)
    row_count: int = 0
    truncated: bool = False
    # dbt Cloud's handle for the executed query, for correlating with its own
    # run history. Local queries have no such handle.
    query_id: str | None = None
    # Where the definitions the statement was rendered from came from, for a
    # layer that says (`account` under Snowflake's `snowflake_account`, #1357:
    # read from the account, not checked against a reviewed file). Absent
    # otherwise.
    definition_source: str | None = None

    @classmethod
    def from_capped(
        cls, payload: dict[str, Any], *, backend: Any, **fields: Any
    ) -> SemanticQueryResult:
        """Build from :func:`~.semantic.cap_columnar` output, whose ``notes``
        record every cut it made and therefore belong on the result's notes.

        ``backend`` is the answering backend itself, not its name: it declares its
        own provenance as class attributes, so a new one is described correctly
        without every construction site being taught about it."""

        from .semantic import backend_axes

        payload = dict(payload)
        notes = payload.pop("notes", [])
        return cls(**backend_axes(backend), notes=notes, **payload, **fields)

    def data(self) -> dict[str, Any]:
        payload = {
            "columns": self.columns,
            "types": self.types,
            "cells": spell_non_finite(self.cells),
            "row_count": self.row_count,
            "truncated": self.truncated,
            "backend": self.backend,
            "vendor": self.vendor,
            "deployment": self.deployment,
            "execution": self.execution,
        }
        if self.query_id is not None:
            payload["query_id"] = self.query_id
        if self.definition_source is not None:
            payload["definition_source"] = self.definition_source
        return payload


class SemanticValuesResult(SemanticQueryResult):
    """One semantic dimension's value domain, from whichever backend answered.

    A subclass rather than a sibling. The envelope shape, the four provenance
    axes, and the capped-columnar construction are the same object; what differs is
    what the result is about, and inheriting is what keeps a new provenance field
    from having to be added twice.

    ``dimension`` is the token that was asked for, grain suffix included, so a
    caller reading a stored result knows which question it answers.

    ``scoped_to`` is the metrics the values were reached through, and it changes
    what the answer *means* rather than only how it was obtained: unscoped, these
    are the values of the column behind the dimension; scoped, they are the values
    present for those metrics, which on a filtered or sparsely joined metric is a
    subset. Empty means the first. That is why it is a payload field and not a
    note, and why the notes name the metric when dex chose one itself.

    ``notes`` is always reported, like ``query`` and ``diagram``: an empty list is
    the positive statement that nothing was capped and nothing was narrowed.
    """

    always_reports_notes: ClassVar[bool] = True

    dimension: str = ""
    scoped_to: list[str] = Field(default_factory=list)

    def data(self) -> dict[str, Any]:
        # The two fields that say what was asked lead, for the reason the catalog
        # leads with its provenance: key order means nothing to a parser and
        # everything to an agent reading a truncated result.
        return {
            "dimension": self.dimension,
            "scoped_to": self.scoped_to,
            **super().data(),
        }
