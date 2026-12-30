"""The claims ``maintain verify`` checks on each model, read from a manifest (#1728).

The Dex Dagster component gives each dbt model's asset one check per claim
Dex can verify on it. Dagster needs every check defined when the code location
loads, so the claims are read here from the manifest alone: no warehouse, no
compiled SQL, no Dagster import.

A claim is either a declared fact (``config.meta.dex`` on the model or one of
its columns) or a contract the project states without a declaration: that the
model is built as a relation, that the relation has the columns its
``schema.yml`` documents, and that it holds the rows its driving parent does.

Each claim's id is :func:`~.transform.claims.claim_id` over the model's label,
the claim's field, its columns, and its content as declared, with ``check:
dex_verify``. So the id is the same in any process, follows a declaration
rather than a file (moving a model's SQL keeps it, as does a key prefix on the
asset), changes when the fact it checks changes, and never equals the id of a
dbt test Dex rendered for the same fact (that one names its own check).

What each cadence holds:

- ``materialization``, the free classes, read from metadata after each
  materialization: ``relation``, ``columns``, ``row_population``.
- ``scheduled``, the paid classes, run in the scheduled-checks job: ``joins``
  (a model reading at least two relations), ``grain`` (a declared grain),
  ``unit`` (``fraction`` or ``percent``), ``additivity`` (``additive``),
  ``population_filter`` (one per ``includes`` or ``excludes`` list),
  ``population_parent``, ``history``, ``freshness`` (a ``max_lag``),
  ``deadline`` (a ``freshness.deadline``) and ``not_future``.

A filter's values and a history block are hashed into the id and never carried
anywhere else.
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping
from dataclasses import dataclass
from enum import Enum
from typing import Any

from .date_formats import read_format
from .guards.pii_meta import entry_meta
from .semantic_declarations import read_not_future
from .transform.claims import claim_id

__all__ = [
    "CHECK",
    "Cadence",
    "ClaimKind",
    "VerifyClaim",
    "raw_log_claims",
    "verify_claims",
]

#: The check every Dex verify claim names in its identity, so no claim id here
#: equals the id of a dbt test Dex rendered for the same fact.
CHECK = "dex_verify"


class Cadence(str, Enum):
    """When a claim's check runs: after each materialization (free), or in the
    scheduled-checks job (paid)."""

    MATERIALIZATION = "materialization"
    SCHEDULED = "scheduled"


class ClaimKind(str, Enum):
    RELATION = "relation"
    COLUMNS = "columns"
    ROW_POPULATION = "row_population"
    JOINS = "joins"
    GRAIN = "grain"
    RANGE = "range"
    UNIT = "unit"
    DATE_FORMAT = "date_format"
    ADDITIVITY = "additivity"
    POPULATION_FILTER = "population_filter"
    POPULATION_PARENT = "population_parent"
    HISTORY = "history"
    FRESHNESS = "freshness"
    DEADLINE = "deadline"
    NOT_FUTURE = "not_future"
    #: On a source table and not a model (:func:`raw_log_claims`).
    RAW_LOG = "raw_log"
    LOAD_FRESHNESS = "load_freshness"


#: The cadence each kind runs at.
CADENCES: Mapping[ClaimKind, Cadence] = {
    ClaimKind.RELATION: Cadence.MATERIALIZATION,
    ClaimKind.COLUMNS: Cadence.MATERIALIZATION,
    ClaimKind.ROW_POPULATION: Cadence.MATERIALIZATION,
    **{
        kind: Cadence.SCHEDULED
        for kind in ClaimKind
        if kind not in (ClaimKind.RELATION, ClaimKind.COLUMNS, ClaimKind.ROW_POPULATION)
    },
}

#: The ``maintain verify`` class that measures each kind.
VERIFY_CLASS: Mapping[ClaimKind, str] = {
    ClaimKind.RELATION: "no_relation",
    ClaimKind.COLUMNS: "column_contract",
    ClaimKind.ROW_POPULATION: "row_population",
    ClaimKind.JOINS: "join_contract",
    ClaimKind.GRAIN: "grain",
    ClaimKind.RANGE: "range",
    ClaimKind.UNIT: "unit",
    ClaimKind.DATE_FORMAT: "date_format",
    ClaimKind.ADDITIVITY: "additivity",
    ClaimKind.POPULATION_FILTER: "population",
    ClaimKind.POPULATION_PARENT: "parent_population",
    ClaimKind.HISTORY: "temporal",
    ClaimKind.FRESHNESS: "freshness",
    ClaimKind.DEADLINE: "freshness",
    ClaimKind.NOT_FUTURE: "not_future",
    ClaimKind.RAW_LOG: "raw_log",
    ClaimKind.LOAD_FRESHNESS: "load_freshness",
}

_CHECKED_UNITS = frozenset({"fraction", "percent"})
_UNCOMPARABLE = frozenset({"incremental"})


@dataclass(frozen=True)
class VerifyClaim:
    """One claim on one model: what its check verifies, and its id.

    ``model`` is the model's label (``dim_customers.v2`` for a version),
    ``unique_id`` its manifest id, ``column`` the column a column-level claim
    is about (as declared), and ``claim`` the 16-hex id.
    """

    model: str
    unique_id: str
    kind: ClaimKind
    claim: str
    column: str | None = None
    #: ``includes`` or ``excludes`` on a ``population_filter`` claim.
    side: str | None = None
    #: A ``population_filter`` claim's list, as a digest (:func:`values_digest`):
    #: what tells two lists on one column and side apart, never the values.
    values: str | None = None

    @property
    def cadence(self) -> Cadence:
        return CADENCES[self.kind]


def verify_claims(manifest: Mapping[str, Any]) -> list[VerifyClaim]:
    """Every claim on every enabled model of the manifest's own project, in
    model and then claim order. A package's models carry none: their
    declarations are the package's."""

    from .dbt_project import manifest_node_label

    project = (manifest.get("metadata") or {}).get("project_name")
    nodes = manifest.get("nodes") or {}
    sources = manifest.get("sources") or {}
    out: list[VerifyClaim] = []
    for unique_id, node in sorted(nodes.items()):
        if not isinstance(node, Mapping) or node.get("resource_type") != "model":
            continue
        if project and node.get("package_name") not in (None, project):
            continue
        config = node.get("config") if isinstance(node.get("config"), Mapping) else {}
        if config.get("enabled") is False:
            continue
        materialized = str(config.get("materialized") or "").lower()
        if materialized == "ephemeral":
            # Inlined into whatever reads it: no relation, so nothing to check.
            continue
        label = manifest_node_label(unique_id, dict(node))
        out.extend(_model_claims(unique_id, label, node, materialized, nodes, sources))
    return out


def raw_log_claims(manifest: Mapping[str, Any]) -> list[VerifyClaim]:
    """The claims on each source table the manifest's own project declares as a
    raw log (#2112), for a host to pass to ``DexEngine.verify_codes``.

    Apart from :func:`verify_claims`, whose claims sit on models: here ``model``
    is the source's label (``shop_raw.orders``) and ``unique_id`` its source id.
    ``raw_log`` holds the declaration to its relations, and may scan the log for a
    missing key. ``load_freshness``, where a limit is declared, reads the loads
    relation alone, so a host may run it on its own and more often. A declaration
    that cannot be read keeps its ``raw_log`` claim, which is then ``unchecked``
    with the reason."""

    from .raw_log import FIELD, declare

    project = (manifest.get("metadata") or {}).get("project_name")
    out: list[VerifyClaim] = []
    for unique_id, node in sorted((manifest.get("sources") or {}).items()):
        if not isinstance(node, Mapping):
            continue
        if project and node.get("package_name") not in (None, project):
            continue
        source_name, table = node.get("source_name"), node.get("name")
        if not (isinstance(source_name, str) and isinstance(table, str)):
            continue
        log = declare(dict(node), source_name, table, source="manifest")
        if log is None:
            continue
        stated: Mapping[str, Any]
        if log.raw_log is None:
            stated = {"unreadable": entry_meta(dict(node))["dex"][FIELD]}
        else:
            stated = log.raw_log.canonical()
        parts = {
            ClaimKind.RAW_LOG: {k: v for k, v in stated.items() if k != "freshness"}
        }
        if "freshness" in stated:
            parts[ClaimKind.LOAD_FRESHNESS] = {
                name: stated[name] for name in ("loads", "freshness")
            }
        for kind, content in parts.items():
            out.append(
                VerifyClaim(
                    model=log.label,
                    unique_id=unique_id,
                    kind=kind,
                    claim=claim_id(
                        log.label,
                        kind.value,
                        [],
                        # A digest, so a literal keeps its case: `OK` and `ok`
                        # compare differently.
                        {"check": CHECK, "declared": _exact_digest(content)},
                    ),
                )
            )
    return out


def _exact_digest(content: Mapping[str, Any]) -> str:
    text = json.dumps(content, sort_keys=True, default=str)
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def _model_claims(
    unique_id: str,
    label: str,
    node: Mapping[str, Any],
    materialized: str,
    nodes: Mapping[str, Any],
    sources: Mapping[str, Any],
) -> list[VerifyClaim]:
    claims: list[VerifyClaim] = []

    def add(
        kind: ClaimKind,
        columns: list[str],
        content: Mapping[str, Any] | None = None,
        column: str | None = None,
        side: str | None = None,
        values: str | None = None,
    ) -> None:
        params = {"check": CHECK, **_canonical(content or {})}
        claims.append(
            VerifyClaim(
                model=label,
                unique_id=unique_id,
                kind=kind,
                claim=claim_id(label, kind.value, columns, params),
                column=column,
                side=side,
                values=values,
            )
        )

    add(ClaimKind.RELATION, [])

    declared = _declared_columns(node)
    if declared:
        add(
            ClaimKind.COLUMNS,
            sorted(name.lower() for name, _ in declared),
            {
                "types": {
                    name.lower(): str(data_type).strip().lower()
                    for name, data_type in declared
                    if data_type
                }
            },
        )

    parents = _parent_relations(node, nodes, sources)
    if parents and materialized not in _UNCOMPARABLE:
        add(ClaimKind.ROW_POPULATION, [])
    if len(parents) >= 2:
        add(ClaimKind.JOINS, [])

    model_dex = entry_meta(dict(node)).get("dex")
    model_dex = model_dex if isinstance(model_dex, Mapping) else {}

    grain = model_dex.get("grain")
    if (
        isinstance(grain, list)
        and grain
        and all(isinstance(g, str) and g for g in grain)
    ):
        add(ClaimKind.GRAIN, list(grain))

    population = model_dex.get("population")
    population = population if isinstance(population, Mapping) else {}
    filters = population.get("filters")
    for entry in filters if isinstance(filters, list) else []:
        if not isinstance(entry, Mapping) or not isinstance(entry.get("column"), str):
            continue
        for side in ("includes", "excludes"):
            values = entry.get(side)
            if isinstance(values, list) and values:
                add(
                    ClaimKind.POPULATION_FILTER,
                    [entry["column"]],
                    {side: values},
                    column=entry["column"],
                    side=side,
                    values=values_digest(values),
                )
    parent = population.get("parent")
    if isinstance(parent, Mapping) and isinstance(parent.get("model"), str):
        add(ClaimKind.POPULATION_PARENT, [], {"parent": dict(parent)})

    history = model_dex.get("history")
    if isinstance(history, Mapping) and history:
        add(ClaimKind.HISTORY, [], {"history": dict(history)})

    for name, dex in _column_declarations(node):
        from .ranges import read_bounds

        bounds = read_bounds(dex.get("range"))
        if bounds:
            add(
                ClaimKind.RANGE,
                [name],
                {"check": "dex_range", **bounds.arguments()},
                column=name,
            )
        unit = dex.get("unit")
        if isinstance(unit, str) and unit.strip().lower() in _CHECKED_UNITS:
            add(
                ClaimKind.UNIT,
                [name],
                {"unit": unit.strip().lower()},
                column=name,
            )
        date_format = read_format(dex.get("date_format"))
        if date_format is not None:
            add(
                ClaimKind.DATE_FORMAT,
                [name],
                {"format": [date_format]},
                column=name,
            )
        if dex.get("additivity") == "additive":
            add(ClaimKind.ADDITIVITY, [name], {"additivity": "additive"}, column=name)
        freshness = dex.get("freshness")
        if isinstance(freshness, Mapping):
            basis = freshness.get("basis")
            if freshness.get("max_lag") is not None:
                add(
                    ClaimKind.FRESHNESS,
                    [name],
                    {"max_lag": freshness.get("max_lag"), "basis": basis},
                    column=name,
                )
            if freshness.get("deadline") is not None:
                add(
                    ClaimKind.DEADLINE,
                    [name],
                    {
                        "deadline": freshness.get("deadline"),
                        "timezone": freshness.get("timezone"),
                        "days": freshness.get("days"),
                        "basis": basis,
                    },
                    column=name,
                )
        not_future = read_not_future(dex.get("not_future"))
        if not_future is not None:
            add(
                ClaimKind.NOT_FUTURE,
                [name],
                {
                    "timezone": not_future.timezone,
                    "tolerance_seconds": not_future.tolerance_seconds,
                },
                column=name,
            )
    return claims


def _canonical(content: Mapping[str, Any]) -> dict[str, Any]:
    """``content`` as one digest per key, of its canonical JSON, so a nested
    declaration (a filter's list, a parent's key, a history block) is hashed in
    one form, never compared by Python's own ordering. A name is folded, as
    ``claim_id`` folds one, since dbt resolves it whatever its case; a filter's
    literal is not (``excludes: ["Paid"]`` is not ``["paid"]``), and its
    hexadecimal digest has no case left to fold."""

    return {
        str(key): _digest(value if key in _LITERALS else _folded(value))
        for key, value in content.items()
    }


#: The content keys that hold literals a comparison reads as written; every
#: other string in a claim's content is a name dbt resolves case-insensitively
#: (a parent model, a key column, a snapshot) or a setting, and is folded.
_LITERALS = frozenset({"includes", "excludes"})


def _folded(value: Any) -> Any:
    if isinstance(value, str):
        return value.strip().lower()
    if isinstance(value, Mapping):
        return {_folded(k): _folded(v) for k, v in value.items()}
    if isinstance(value, list | tuple):
        return [_folded(v) for v in value]
    return value


def _digest(value: Any) -> str:
    text = json.dumps(value, sort_keys=True, separators=(",", ":"), default=str)
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def values_digest(values: Any) -> str | None:
    """A filter list's digest, as its claim and its finding both read it: the
    values a declaration states, in order, the ones ``maintain verify`` checks
    (text, numbers and booleans). ``None`` for no list."""

    if not isinstance(values, list | tuple):
        return None
    kept = [v for v in values if isinstance(v, str | int | float | bool)]
    return _digest(kept) if kept else None


def _declared_columns(node: Mapping[str, Any]) -> list[tuple[str, str | None]]:
    """The columns ``schema.yml`` documents, with any declared ``data_type``."""

    out: list[tuple[str, str | None]] = []
    columns = node.get("columns")
    for key, column in columns.items() if isinstance(columns, Mapping) else []:
        if not isinstance(column, Mapping):
            continue
        name = column.get("name") if isinstance(column.get("name"), str) else key
        if not isinstance(name, str) or not name:
            continue
        data_type = column.get("data_type")
        out.append((name, data_type if isinstance(data_type, str) else None))
    return out


def _column_declarations(node: Mapping[str, Any]) -> list[tuple[str, Mapping]]:
    out: list[tuple[str, Mapping]] = []
    columns = node.get("columns")
    for key, column in columns.items() if isinstance(columns, Mapping) else []:
        if not isinstance(column, Mapping):
            continue
        name = column.get("name") if isinstance(column.get("name"), str) else key
        if not isinstance(name, str) or not name:
            continue
        dex = entry_meta(dict(column)).get("dex")
        if isinstance(dex, Mapping):
            out.append((name, dex))
    return out


def _parent_relations(
    node: Mapping[str, Any], nodes: Mapping[str, Any], sources: Mapping[str, Any]
) -> set[str]:
    """The distinct relations a model reads: each model, seed, snapshot or
    source it depends on that has one (an ephemeral parent is inlined, so its
    own parents count instead)."""

    seen: set[str] = set()
    found: set[str] = set()
    pending = list((node.get("depends_on") or {}).get("nodes") or [])
    while pending:
        parent_id = pending.pop()
        if parent_id in seen:
            continue
        seen.add(parent_id)
        parent = nodes.get(parent_id) or sources.get(parent_id)
        if not isinstance(parent, Mapping):
            continue
        if parent.get("resource_type") not in ("model", "seed", "snapshot", "source"):
            continue
        config = (
            parent.get("config") if isinstance(parent.get("config"), Mapping) else {}
        )
        if str(config.get("materialized") or "").lower() == "ephemeral":
            pending.extend((parent.get("depends_on") or {}).get("nodes") or [])
            continue
        found.add(parent_id)
    return found
