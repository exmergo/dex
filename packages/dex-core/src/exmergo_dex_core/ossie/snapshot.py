"""Ossie's own drift fingerprint: the maintain snapshot channel.

Builds the same neutral shape `maintain.snapshot` defines for dbt
(`SemanticLayerSnapshot`) from Ossie's own validated documents. This module
never imports `dbt_project` or anything MetricFlow shaped, and
`maintain.snapshot` never imports this one: the two read their own sources into
one shared shape rather than one depending on the other's reader.

There is no `transform_layer` counterpart here, and its absence is deliberate.
Ossie declares no build step, so a transform baseline would be a baseline of
nothing: a dataset's source is already the physical relation its semantic model
records, not a name a transformation project resolves later the way a dbt
`ref()`/`source()` does. A repository with dbt beside Ossie gets its transform
layer from dbt; one without gets none, which is the honest answer rather than a
set of empty collections that read as "this source has none of these to
declare".

Reuses `catalog.py`'s column-resolution and relationship-resolution helpers
rather than re-deriving them, so a field's link to a physical column, and a
relationship's ordered pairs, are decided by exactly one piece of logic
whether a caller reads the catalog or fingerprints it.
"""

from __future__ import annotations

import hashlib
import json
from typing import Any

from ..maintain.snapshot import (
    DeclarationFingerprint,
    MetricDef,
    RelationshipDef,
    SemanticLayerSnapshot,
    SemanticModelDef,
    native_declaration_fingerprint,
)
from ..metric_annotations import native_annotations
from ..project_definitions import DeclaredRelationship
from . import catalog as catalog_mod
from .loader import SCHEMA_SHA256, LoadResult


def _content_hash(text: str) -> str:
    """A definition's fingerprint. Deliberately not `dbt_project.content_hash`:
    importing a one-line sha256 wrapper across the boundary would still be a
    dependency on the dbt module, which the independence constraint refuses."""

    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def _definition_hash(entry: Any) -> str:
    return _content_hash(json.dumps(entry, sort_keys=True, default=str))


def semantic_layer(
    loaded: LoadResult, *, connector: str | None
) -> SemanticLayerSnapshot:
    """Fingerprint the semantic layer from the validated documents."""

    if not loaded.documents:
        return SemanticLayerSnapshot(
            vendor="ossie",
            format_version=SCHEMA_SHA256,
            declarations={},
            notes=loaded.notes(),
        )

    semantic_models: list[SemanticModelDef] = []
    metrics: list[MetricDef] = []
    relationships: list[RelationshipDef] = []
    declarations: dict[str, DeclarationFingerprint] = {}
    notes: list[str] = list(loaded.notes())

    for document in loaded.documents:
        # One document is one semantic model, flat at its root.
        model = document.data
        model_name = model.get("name")
        by_name: dict[str, str] = {}
        datasets: dict[str, dict[str, Any]] = {}
        relations: dict[str, str] = {}
        for dataset in model.get("datasets") or []:
            dataset_name = dataset.get("name")
            qualified = f"{model_name}.{dataset_name}"
            by_name[str(dataset_name)] = qualified
            datasets[str(dataset_name)] = dataset
            sm_def, sm_notes = _semantic_model_def(
                dataset, qualified, document.file, connector
            )
            # A dataset with no fields and no keys has nothing semantic
            # declared about it yet: a bare relation reference is a
            # schema-axis fact, not a semantic-model definition, and
            # recording one here would make an unadorned dataset
            # indistinguishable from a real, populated one for the
            # generic added/removed/changed diff.
            if sm_def.dimensions or sm_def.keys:
                semantic_models.append(sm_def)
                notes.extend(sm_notes)
            if sm_def.relation:
                relations[qualified] = sm_def.relation
            grain, metadata, members = catalog_mod.declaration_inputs(
                dataset, connector
            )
            declared = native_declaration_fingerprint(
                grain, metadata, members, path=document.file
            )
            if declared is not None:
                declarations[qualified] = declared

        for rel in model.get("relationships") or []:
            pairs, note = catalog_mod._resolved_pairs(rel, datasets, connector)
            if note:
                notes.append(note)
            if pairs is None:
                continue
            declared = catalog_mod._declared_relationship(
                rel, by_name, relations, pairs
            )
            if declared is not None:
                relationships.append(_relationship_def(declared, rel, document.file))

        metrics.extend(
            _metric_def(metric, document.file)
            for metric in model.get("metrics") or []
            if isinstance(metric, dict) and isinstance(metric.get("name"), str)
        )

    return SemanticLayerSnapshot(
        semantic_models=semantic_models,
        metrics=metrics,
        relationships=relationships,
        relationships_and_keys_captured=True,
        vendor="ossie",
        format_version=SCHEMA_SHA256,
        declarations=declarations,
        notes=notes,
    )


def _semantic_model_def(
    dataset: dict[str, Any], qualified: str, path: str, connector: str | None
) -> tuple[SemanticModelDef, list[str]]:
    """One dataset as a semantic model, plus any linkage notes its fields raised."""

    dataset_name = dataset.get("name")
    relation = catalog_mod._relation(dataset.get("source"), connector)
    dimensions: dict[str, str | None] = {}
    notes: list[str] = []
    for field_ in dataset.get("fields") or []:
        if not isinstance(field_, dict) or not isinstance(field_.get("name"), str):
            continue
        dimension, note = catalog_mod._dimension(
            field_, dataset_name, qualified, connector, relation
        )
        dimensions[str(field_["name"])] = dimension.column
        if note:
            notes.append(note)

    # A key names fields; what drift compares against the warehouse is the
    # physical column each one resolves to. A key with a member that links no
    # column is left out (the catalog's note says so); a rename of a key field
    # still moves the dataset's content hash, which covers the raw dataset.
    keys: list[list[str]] = []
    claims: list[str] = []
    declared_keys = [("primary", dataset.get("primary_key"))] + [
        ("unique", key) for key in dataset.get("unique_keys") or []
    ]
    for claim, declared in declared_keys:
        resolved = catalog_mod.field_columns(dataset, declared or [], connector)
        columns = [column for _, column in resolved]
        if columns and all(columns):
            keys.append([str(c) for c in columns])
            claims.append(claim)

    return (
        SemanticModelDef(
            name=qualified,
            path=path,
            content_sha256=_definition_hash(dataset),
            relation=relation,
            dimensions=dimensions,
            keys=keys,
            key_claims=claims,
        ),
        notes,
    )


def _relationship_def(
    declared: DeclaredRelationship, rel: dict[str, Any], path: str
) -> RelationshipDef:
    name = declared.name or (
        f"{declared.model}->{declared.to_model}:"
        + ",".join(f"{frm}={to}" for frm, to in declared.column_pairs)
    )
    # The hash covers the fields the relationship names as well as the columns
    # they resolve to, so renaming either one is drift.
    entry = {
        "model": declared.model,
        "to_model": declared.to_model,
        "column_pairs": [list(pair) for pair in declared.column_pairs],
        "field_pairs": [
            [str(a), str(b)]
            for a, b in zip(
                rel.get("from_columns") or [], rel.get("to_columns") or [], strict=False
            )
        ],
    }
    return RelationshipDef(
        name=name,
        path=path,
        content_sha256=_definition_hash(entry),
        model=declared.model,
        to_model=declared.to_model,
        column_pairs=declared.column_pairs,
    )


def _metric_def(metric: dict[str, Any], path: str) -> MetricDef:
    # `input_measures`/`input_metrics` stay empty: Ossie metrics carry lineage
    # (which datasets an expression touches), not measure/metric composition,
    # and inventing either here would be a MetricFlow-shaped fact this format
    # never states.
    return MetricDef(
        name=str(metric["name"]),
        path=path,
        content_sha256=_definition_hash(metric),
    ).annotate(native_annotations(metric.get("ai_context")), definition=metric)
