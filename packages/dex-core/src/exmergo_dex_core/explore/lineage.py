"""``explore lineage``: the project graph, and what a plan reached in it (#1765).

The graph is read from the dbt manifest on disk and nowhere else: the nodes it
holds (sources, models, seeds, snapshots, semantic models, metrics) and the
edges each node's ``depends_on.nodes`` states. Dex never rebuilds the graph from
SQL and never draws an edge the manifest does not hold. Reading it opens no
connection and starts no dbt, so the command is free on every connector.

``--columns`` and ``--column`` add columns to those edges, read from the SQL dbt
compiled into the same manifest (:mod:`.lineage_columns`). They extend an edge the
manifest holds and never draw one, and what cannot be traced is listed with a
reason code. They need the dialect engine; the rest of the command does not.

Each node carries what Dex knows about it, as identifiers, codes and counts:
its declared grain and the shape of its declared population (never the rule's
words or a filter's values), its PII flags (column, category, confidence), and
the tests dbt attaches to it (the test and the column, never its arguments,
which can carry values). A metric also carries its type code and what it reads
in which role (a ratio's numerator and denominator, a simple metric's measure
and the semantic model holding it), by name and node id only: never its
expression, a filter, an alias, its label or its description, each of which can
hold a literal.

With a plan, each node is ``edited``, ``reached`` or ``outside``, and each
edited and reached node carries one evidence entry per check that applies to
it: the comparison ``transform compare`` recorded on the plan, and the build
the run artifacts show after the plan was applied. A check nothing ran reads
``unchecked`` with a reason code; it is never left out and never read as
checked.

The graph read sits in :func:`read_graph` alone, so the project index (#1709)
can take it over without changing the envelope. Node ids are manifest unique
ids, with the readable label beside each (#1710 has not ruled yet).

The envelope is versioned (``schema``, ``schema_version``) and validated by the
JSON schema shipped beside the package, :func:`schema`.
"""

from __future__ import annotations

import json
import re
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from importlib import resources
from pathlib import Path
from typing import TYPE_CHECKING, Any

from ..cache import match_identifier
from ..dbt_project import manifest_node_label, strip_relation_quoting
from ..errors import PrerequisiteError
from ..manifest_paths import patch_file, posix
from . import lineage_select as select_mod

if TYPE_CHECKING:
    from ..cache import DexCache
    from ..engine import DexEngine
    from ..values_free import ResultMode
    from .lineage_columns import ColumnView
    from .results import LineageResult

#: The envelope's name and version. Version 2 grows only by addition: a new
#: optional field at any level, or a new value of any code, so its schema
#: accepts keys and codes it does not list and a consumer ignores them. A
#: removal, a rename or a change of meaning moves the version. Version 1 was
#: closed, so an added field broke a consumer holding its schema; its file stays
#: shipped, as released, for payloads from before version 2.
SCHEMA = "dex.explore.lineage"
SCHEMA_VERSION = 2
SCHEMA_RESOURCE = "explore-lineage.v{version}.json"

#: The node kinds lineage draws, in the order they are listed.
KINDS = ("source", "seed", "snapshot", "model", "semantic_model", "metric")
#: The kinds dbt builds into a relation; only these carry build evidence.
BUILT_KINDS = frozenset({"seed", "snapshot", "model"})

#: Budgets, every one binding unless ``full``. Each cut is counted.
NODE_CAP = 200
EDGE_CAP = 400
TEST_CAP = 12
COLUMN_CAP = 12
PII_CAP = 12
MEMBER_CAP = 12
#: Names per list on one edge, and per node's ``no_input``, with ``--columns``.
COLUMN_EDGE_CAP = 12
INDETERMINATE_CAP = 200
#: Paths of one JSON column, with ``--json-paths``.
JSON_PATH_CAP = 200
MEMBERS = (("entities", "type"), ("dimensions", "type"), ("measures", "agg"))

#: dbt statuses that mean a node was built, and those that mean it was not run.
BUILT_STATUSES = frozenset({"success", "pass", "warn"})
SKIPPED_STATUSES = frozenset({"skipped", "skip"})

#: Comparison statuses that are a verdict, and those that say nothing ran.
VERDICTS = frozenset({"equivalent", "as_expected", "different", "unexpected"})

#: The reason codes an ``unchecked`` evidence entry can carry.
REASON_CODES = (
    "not_compared",
    "plan_unapplied",
    "build_not_bound",
    "no_build_after_apply",
    "never_built",
    "execution_time_unknown",
    "skipped",
    "build_failed",
    "ephemeral",
    "not_built_by_dbt",
    "evidence_not_in_document",
)

#: Which side of a comparison reads (or feeds) a node.
COMPARE_SIDES = ("both", "first", "second")

SCHEDULE_NOT_READ = {"read": False, "reason_code": "orchestration_not_configured"}


@dataclass
class LineageNode:
    """One manifest node, as lineage reads it."""

    id: str
    kind: str
    name: str
    label: str
    package: str
    path: str | None
    tags: list[str]
    fqn: list[str]
    source_name: str | None
    materialization: str | None
    raw: dict[str, Any] = field(repr=False, default_factory=dict)
    #: The YAML file documenting the node, where one does.
    patch_path: str | None = None


@dataclass
class LineageGraph:
    """Nodes, typed edges and adjacency, built once from one manifest."""

    nodes: dict[str, LineageNode] = field(default_factory=dict)
    edges: list[tuple[str, str, str]] = field(default_factory=list)
    parents: dict[str, list[str]] = field(default_factory=dict)
    children: dict[str, list[str]] = field(default_factory=dict)
    tests: dict[str, list[dict[str, Any]]] = field(default_factory=dict)
    #: ``depends_on`` entries naming a node the manifest does not hold
    #: (a disabled model, a node of a kind lineage leaves out), counted.
    dangling: int = 0


def schema(version: int = SCHEMA_VERSION) -> dict[str, Any]:
    """The published JSON schema of the ``explore lineage`` payload (``data``).

    ``version`` 1 is the closed schema releases before version 2 validated
    against, kept as released.
    """

    if version not in (1, SCHEMA_VERSION):
        raise ValueError(f"no explore lineage schema version {version!r}")
    resource = SCHEMA_RESOURCE.format(version=version)
    text = resources.files("exmergo_dex_core.schemas").joinpath(resource)
    return json.loads(text.read_text(encoding="utf-8"))


def strict_schema() -> dict[str, Any]:
    """The current schema closed at every level, for Dex's own tests.

    The published schema accepts keys and codes it does not list, so it cannot
    catch a misspelt field or an unlisted code in Dex's own output. This one
    can. Not published, and never a consumer's contract.
    """

    return close_schema(schema())


def close_schema(node: Any) -> Any:
    """A published schema with every object that lists its properties accepting no
    other, and every code taking only its known values."""

    if isinstance(node, list):
        return [close_schema(item) for item in node]
    if not isinstance(node, dict):
        return node
    closed = {key: close_schema(value) for key, value in node.items()}
    kinds = closed.get("type")
    is_object = kinds == "object" or (isinstance(kinds, list) and "object" in kinds)
    if is_object and "properties" in closed:
        closed.setdefault("additionalProperties", False)
    known = closed.get("anyOf")
    if (
        isinstance(known, list)
        and len(known) == 2
        and isinstance(known[0], dict)
        and set(known[0]) == {"enum"}
        and known[1] == {"type": "string"}
    ):
        del closed["anyOf"]
        closed["enum"] = known[0]["enum"]
    return closed


def _kind(resource_type: Any) -> str | None:
    kind = str(resource_type or "")
    return kind if kind in KINDS else None


def _enabled(node: Mapping[str, Any]) -> bool:
    config = node.get("config")
    return not (isinstance(config, Mapping) and config.get("enabled") is False)


def _edge_kind(parent: LineageNode, child: LineageNode) -> str:
    if child.kind == "metric":
        return "metric_input"
    if child.kind == "semantic_model":
        return "semantic_model"
    if parent.kind == "source":
        return "source"
    return "ref"


def _strings(value: Any) -> list[str]:
    return [str(item) for item in value] if isinstance(value, list) else []


def read_graph(manifest: Mapping[str, Any]) -> LineageGraph:
    """The lineage graph a parsed ``manifest.json`` states.

    Every node of a drawn kind that dbt left enabled, and every edge its
    ``depends_on.nodes`` names between two of them. Tests are not nodes: each
    is attached to the node it tests, by its test name and column.
    """

    graph = LineageGraph()
    entries: list[tuple[str, Mapping[str, Any]]] = []
    for section in ("nodes", "sources", "semantic_models", "metrics"):
        block = manifest.get(section)
        if isinstance(block, Mapping):
            entries.extend(
                (str(uid), node)
                for uid, node in block.items()
                if isinstance(node, Mapping)
            )
    for unique_id, node in entries:
        kind = _kind(node.get("resource_type"))
        if kind is None or not _enabled(node):
            continue
        config = node.get("config") if isinstance(node.get("config"), Mapping) else {}
        path = node.get("original_file_path")
        graph.nodes[unique_id] = LineageNode(
            id=unique_id,
            kind=kind,
            name=str(node.get("name") or unique_id.rsplit(".", 1)[-1]),
            label=manifest_node_label(unique_id, dict(node)),
            package=str(node.get("package_name") or ""),
            path=posix(path) if isinstance(path, str) and path else None,
            tags=sorted(set(_strings(node.get("tags")) + _strings(config.get("tags")))),
            fqn=_strings(node.get("fqn")),
            source_name=str(node.get("source_name")) if kind == "source" else None,
            materialization=(
                str(config.get("materialized"))
                if kind in BUILT_KINDS and config.get("materialized")
                else None
            ),
            raw=dict(node),
            patch_path=(
                patch_file(node["patch_path"])
                if isinstance(node.get("patch_path"), str)
                else None
            ),
        )
    seen: set[tuple[str, str]] = set()
    for unique_id, node in graph.nodes.items():
        depends = node.raw.get("depends_on")
        parents = depends.get("nodes") if isinstance(depends, Mapping) else None
        for parent_id in parents or ():
            parent_id = str(parent_id)
            parent = graph.nodes.get(parent_id)
            if parent is None:
                if not parent_id.startswith(("macro.", "test.", "operation.")):
                    graph.dangling += 1
                continue
            if (parent_id, unique_id) in seen or parent_id == unique_id:
                continue
            seen.add((parent_id, unique_id))
            graph.edges.append((parent_id, unique_id, _edge_kind(parent, node)))
            graph.parents.setdefault(unique_id, []).append(parent_id)
            graph.children.setdefault(parent_id, []).append(unique_id)
    graph.tests = _attached_tests(manifest, graph)
    return graph


def _test_thresholds(test: Mapping[str, Any], severity: str) -> list[str]:
    """Report only setting names. dbt skips error_if for warning tests."""
    config = test.get("config") or {}
    settings = ("warn_if",) if severity == "warn" else ("warn_if", "error_if")
    thresholds = []
    for setting in settings:
        expression = config.get(setting)
        # dbt manifests spell the default both "!= 0" and "!=0".
        if isinstance(expression, str) and "".join(expression.split()) != "!=0":
            thresholds.append(setting)
    return thresholds


def _attached_tests(
    manifest: Mapping[str, Any], graph: LineageGraph
) -> dict[str, list[dict[str, Any]]]:
    """Attach tests with their names, columns and configured severities."""

    from ..dbt_tests import (
        data_test_kind,
        freshness_policy,
        generic_test_name,
        generic_test_targets,
        test_enabled,
        test_reads,
        test_severity,
    )

    attached: dict[str, list[dict[str, Any]]] = {}
    nodes = manifest.get("nodes") if isinstance(manifest.get("nodes"), Mapping) else {}
    for test in nodes.values():
        if not isinstance(test, Mapping) or test.get("resource_type") != "test":
            continue
        if not test_enabled(dict(test)):
            continue
        kind = data_test_kind(dict(test))
        if kind == "generic":
            targets = generic_test_targets(dict(test))
            # The structured attachment column only: a model-level test keeps
            # its arguments in `test_metadata.kwargs`, where a `column_name`
            # can be an authored expression carrying literals.
            column = test.get("column_name")
            item = {
                "kind": "generic",
                "test": generic_test_name(dict(test)),
                "column": str(column) if isinstance(column, str) and column else None,
            }
        else:
            targets = test_reads(dict(test))
            item = {
                "kind": "singular",
                "test": str(test.get("name") or ""),
                "column": None,
            }
        severity = test_severity(dict(test))
        item["severity"] = severity
        item["thresholds"] = _test_thresholds(test, severity)
        for target in targets:
            if target in graph.nodes:
                attached.setdefault(target, []).append(item)
    units = manifest.get("unit_tests")
    for unit in units.values() if isinstance(units, Mapping) else ():
        if not isinstance(unit, Mapping):
            continue
        depends = (
            unit.get("depends_on")
            if isinstance(unit.get("depends_on"), Mapping)
            else {}
        )
        item = {
            "kind": "unit",
            "test": str(unit.get("name") or ""),
            "column": None,
            "severity": None,
            "thresholds": None,
        }
        # A unit test names the model it tests in `model`. `depends_on` also
        # lists the models its given inputs read, and those can sort first, so
        # the first model there is not always the tested one.
        targets = [
            str(target)
            for target in depends.get("nodes") or ()
            if target in graph.nodes and graph.nodes[target].kind == "model"
        ]
        tested = unit.get("model")
        chosen = next(
            (
                target
                for target in targets
                if isinstance(tested, str) and graph.nodes[target].name == tested
            ),
            None,
        )
        if chosen is None and targets:
            chosen = targets[0]
        if chosen is not None:
            attached.setdefault(chosen, []).append(item)
    for unique_id, node in graph.nodes.items():
        if node.kind == "source" and (policy := freshness_policy(node.raw)):
            attached.setdefault(unique_id, []).append(
                {
                    "kind": "freshness",
                    "test": "freshness",
                    "column": None,
                    "severity": policy,
                    "thresholds": None,
                }
            )
    for items in attached.values():
        items.sort(key=lambda item: (item["kind"], item["test"], item["column"] or ""))
    return attached


# --- annotations -----------------------------------------------------------


def _population(node: LineageNode) -> dict[str, Any] | None:
    """The declared population's shape: never its rule text, never a value."""

    from ..dbt_project import declared_meaning

    declaration = declared_meaning(node.raw, node.label, relation=None, source="dbt")
    population = declaration.population if declaration is not None else None
    if population is None:
        return None
    executable = bool(population.filters or population.parent)
    return {
        "declared": True,
        "form": "executable" if executable else "prose",
        "filter_columns": sorted({f.column for f in population.filters}),
        "parent": population.parent.model if population.parent else None,
    }


def _grain(node: LineageNode) -> list[str] | None:
    from ..dbt_project import declared_grain

    return declared_grain(node.raw) if node.kind in BUILT_KINDS else None


def _project_pii(node: LineageNode) -> dict[str, dict[str, Any]]:
    from ..guards.pii_meta import PII_CATEGORY, entry_meta, says_pii

    columns = node.raw.get("columns")
    found: dict[str, dict[str, Any]] = {}
    for key, column in columns.items() if isinstance(columns, Mapping) else ():
        if not isinstance(column, Mapping):
            continue
        meta = entry_meta(dict(column))
        if not says_pii(meta):
            continue
        name = column.get("name")
        if not isinstance(name, str) or not name.strip():
            # Keep the mark under the manifest key without echoing malformed metadata.
            name = key
        if not isinstance(name, str) or not name.strip():
            continue
        category = meta.get(PII_CATEGORY)
        found[name.lower()] = {
            "column": name,
            "category": str(category)
            if isinstance(category, str) and category
            else None,
            "confidence": None,
            "sources": ["project"],
        }
    return found


def _profile_pii(
    node: LineageNode, cache: DexCache | None
) -> dict[str, dict[str, Any]]:
    if cache is None:
        return {}
    relation = node.raw.get("relation_name")
    if not isinstance(relation, str) or not relation:
        return {}
    identifiers = [dataset.identifier for dataset in cache.datasets]
    matched = match_identifier(strip_relation_quoting(relation), identifiers)
    if len(matched) != 1:
        return {}
    dataset = next(d for d in cache.datasets if d.identifier == matched[0])
    found: dict[str, dict[str, Any]] = {}
    for column in dataset.columns:
        if column.pii is None:
            continue
        found[column.name.lower()] = {
            "column": column.name,
            "category": str(getattr(column.pii.category, "value", column.pii.category)),
            "confidence": round(float(column.pii.confidence), 2),
            "sources": ["profile"],
        }
    return found


def _pii(node: LineageNode, cache: DexCache | None) -> list[dict[str, Any]]:
    merged = _project_pii(node)
    for key, flag in _profile_pii(node, cache).items():
        if key in merged:
            merged[key]["sources"] = ["profile", "project"]
            merged[key]["category"] = merged[key]["category"] or flag["category"]
            merged[key]["confidence"] = flag["confidence"]
        else:
            merged[key] = flag
    return [merged[key] for key in sorted(merged)]


# --- metric composition ----------------------------------------------------

#: The metric types whose inputs lineage reads, as dbt spells them.
METRIC_TYPES = ("simple", "ratio", "derived", "cumulative", "conversion")
#: What an input is to its metric.
METRIC_INPUT_ROLES = (
    "measure",
    "numerator",
    "denominator",
    "input",
    "base",
    "conversion",
    "aggregation",
)
#: What an input names: a measure (held by a semantic model), a metric, or the
#: semantic model a measure-less (dbt 1.12 YAML) simple metric aggregates over.
METRIC_INPUT_KINDS = ("measure", "metric", "semantic_model")
#: Why an input's ``node`` is ``null``.
METRIC_INPUT_REASON_CODES = (
    "not_in_manifest",
    "not_a_parent",
    "ambiguous",
    "unreadable",
)


#: A type code as dbt writes one: anything else in the field is not echoed,
#: since a malformed artifact could put any text there.
_TYPE_CODE = re.compile(r"[a-z][a-z0-9_]{0,39}")


def _type_code(value: Any) -> str | None:
    """The metric's type code, or ``None`` when the field holds none."""

    if not isinstance(value, str):
        return None
    code = value.strip().lower()
    return code if _TYPE_CODE.fullmatch(code) else None


def _named(value: Any) -> str | None:
    """An input's name, from a bare string or a ``{name: ...}`` reference."""

    if isinstance(value, str):
        return value or None
    if isinstance(value, Mapping) and isinstance(value.get("name"), str):
        return value["name"] or None
    return None


def _metric_slots(
    node: LineageNode,
) -> tuple[str | None, list[tuple[str, str, Any]]] | None:
    """The metric's type code and its ``(role, kind, reference)`` input slots.

    Only the slot's name is ever read from a reference: its filter, alias and
    offset can carry literals and stay out. ``None`` for a type lineage does
    not read.
    """

    metric_type = _type_code(node.raw.get("type"))
    params = node.raw.get("type_params")
    params = params if isinstance(params, Mapping) else {}

    def present(value: Any) -> bool:
        return value is not None and value != ""

    slots: list[tuple[str, str, Any]] = []
    if metric_type in ("simple", "cumulative"):
        aggregation = params.get("metric_aggregation_params")
        cumulative = params.get("cumulative_type_params")
        if present(params.get("measure")):
            slots.append(("measure", "measure", params.get("measure")))
        elif (
            metric_type == "cumulative"
            and isinstance(cumulative, Mapping)
            and (present(cumulative.get("metric")))
        ):
            slots.append(("input", "metric", cumulative.get("metric")))
        elif isinstance(aggregation, Mapping) and present(
            aggregation.get("semantic_model")
        ):
            slots.append(
                ("aggregation", "semantic_model", aggregation.get("semantic_model"))
            )
    elif metric_type == "ratio":
        slots.extend(
            (role, "metric", params.get(role))
            for role in ("numerator", "denominator")
            if present(params.get(role))
        )
    elif metric_type == "derived":
        # A collection that is not a list is one unreadable input, never
        # iterated: a string would read as one input per character.
        items = params.get("metrics")
        # Absent is no input; anything supplied that is not a list, falsy or
        # not, is one unreadable input.
        items = items if isinstance(items, list) else ([] if items is None else [None])
        slots.extend(("input", "metric", item) for item in items)
    elif metric_type == "conversion":
        conversion = params.get("conversion_type_params")
        conversion = conversion if isinstance(conversion, Mapping) else {}
        for role in ("base", "conversion"):
            if present(conversion.get(f"{role}_measure")):
                slots.append((role, "measure", conversion.get(f"{role}_measure")))
            elif present(conversion.get(f"{role}_metric")):
                slots.append((role, "metric", conversion.get(f"{role}_metric")))
    else:
        return None
    return metric_type, slots


def _measure_names(node: LineageNode) -> set[str]:
    measures = node.raw.get("measures")
    if not isinstance(measures, list):
        return set()
    return {
        str(measure["name"])
        for measure in measures
        if isinstance(measure, Mapping) and isinstance(measure.get("name"), str)
    }


@dataclass
class MetricIndex:
    """What resolving a metric's inputs reads, built once per graph."""

    #: Names of the drawn nodes of each kind, and the measures each semantic
    #: model holds, so an input absent from the parents can be told apart from
    #: one absent from the manifest.
    names: dict[str, set[str]]
    measures: dict[str, set[str]]

    @classmethod
    def of(cls, graph: LineageGraph) -> MetricIndex:
        names: dict[str, set[str]] = {"metric": set(), "semantic_model": set()}
        measures: dict[str, set[str]] = {}
        for uid, node in graph.nodes.items():
            if node.kind in names:
                names[node.kind].add(node.name)
            if node.kind == "semantic_model":
                measures[uid] = _measure_names(node)
        return cls(names=names, measures=measures)

    def anywhere(self, kind: str, name: str) -> bool:
        if kind == "measure":
            return any(name in held for held in self.measures.values())
        return name in self.names.get(kind, set())


def _metric(
    node: LineageNode, graph: LineageGraph, index: MetricIndex
) -> dict[str, Any] | None:
    """A metric's type code and what it reads in which role; ``None`` elsewhere.

    Each input resolves only among the metric's own manifest parents, so a
    resolved ``node`` is always the source of a ``metric_input`` edge in the
    manifest's graph. The payload draws that edge only when the selection and
    the edge cap keep both ends: the id still names the parent when they do not.
    One that does not resolve is listed with ``node: null`` and a reason code,
    never left out and never matched by a guess.
    """

    if node.kind != "metric":
        return None
    read = _metric_slots(node)
    if read is None:
        return {"type": _type_code(node.raw.get("type")), "inputs": []}
    metric_type, slots = read
    parents = [graph.nodes[uid] for uid in graph.parents.get(node.id, ())]
    inputs: list[dict[str, Any]] = []
    for role, kind, reference in slots:
        name = _named(reference)
        entry: dict[str, Any] = {"role": role, "kind": kind, "name": name, "node": None}
        if name is None:
            entry["reason_code"] = "unreadable"
            inputs.append(entry)
            continue
        if kind == "measure":
            found = [
                p.id
                for p in parents
                if p.kind == "semantic_model" and name in index.measures.get(p.id, ())
            ]
        else:
            found = [p.id for p in parents if p.kind == kind and p.name == name]
        if len(found) == 1:
            entry["node"] = found[0]
        elif found:
            # Two parents answer to the name: neither is picked.
            entry["reason_code"] = "ambiguous"
        else:
            entry["reason_code"] = (
                "not_a_parent" if index.anywhere(kind, name) else "not_in_manifest"
            )
        inputs.append(entry)
    return {"type": metric_type, "inputs": inputs}


# --- the plan overlay ------------------------------------------------------


@dataclass
class PlanOverlay:
    """Each node's role and evidence under one plan, and the plan's summary."""

    plan_id: str
    origin: str
    applied: bool
    bounded: bool
    reason_codes: list[str]
    roles: dict[str, str]
    evidence: dict[str, list[dict[str, Any]]]
    unplaced: list[str]
    not_drawn: list[str] = field(default_factory=list)
    notes: list[str] = field(default_factory=list)

    def summary(self) -> dict[str, Any]:
        roles = {"edited": 0, "reached": 0, "outside": 0}
        for role in self.roles.values():
            roles[role] += 1
        states = {"compared": 0, "refused": 0, "built": 0, "unchecked": 0}
        for entries in self.evidence.values():
            for entry in entries:
                states[entry["state"]] += 1
        return {
            "plan_id": self.plan_id,
            "source": self.origin,
            "applied": self.applied,
            "reach": {"bounded": self.bounded, "reason_codes": self.reason_codes},
            "unplaced": self.unplaced,
            "not_drawn": self.not_drawn,
            "counts": {"roles": roles, "evidence": states},
        }


def _edit_kind(edit: Any) -> str:
    kind = getattr(edit, "kind", None)
    return str(getattr(kind, "value", kind) or "")


def _edit_op(edit: Any) -> str:
    op = getattr(edit, "op", None)
    return str(getattr(op, "value", op) or "upsert")


def _unbounded_reasons(edits: Sequence[Any], placed: set[str]) -> list[str]:
    reasons: set[str] = set()
    for edit in edits:
        kind, path = _edit_kind(edit), posix(str(getattr(edit, "path", "")))
        if kind == "orchestration_yml":
            # A file of the orchestration project (#1721): it reaches no node.
            continue
        if _edit_op(edit) == "delete":
            reasons.add("delete")
        elif kind == "macro_sql":
            reasons.add("macro_edit")
        elif kind in ("project_yml", "packages_yml", "profiles_yml"):
            reasons.add("project_edit")
        elif kind == "semantic_yml":
            reasons.add("semantic_yaml_edit")
        elif kind in ("model_sql", "snapshot_sql", "seed_csv", "schema_yml") and (
            path not in placed
        ):
            reasons.add("unplaced_edit")
    return sorted(reasons)


def _parse_time(value: Any) -> datetime | None:
    if not isinstance(value, str) or not value:
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=UTC)


def _verified_invocations(
    runs: Iterable[Any], plan_id: str, document_digest: str | None = None
) -> dict[str, set[str]]:
    """Per invocation, the models a ``--verify --for-plan`` sweep of the plan judged."""

    from ..transform.finding_attribution import _read

    found: dict[str, set[str]] = {}
    directories = {getattr(run, "directory", None) for run in runs}
    for directory in directories:
        if directory is None:
            continue
        if document_digest and directory.name == "cold":
            directory = directory.parent
        for sweep in _read(Path(directory)):
            matches = (
                sweep.get("document_digest") == document_digest
                if document_digest
                else sweep.get("plan_id") == plan_id
            )
            if matches and sweep.get("invocation_id"):
                found.setdefault(str(sweep["invocation_id"]), set()).update(
                    str(model) for model in sweep.get("scope") or ()
                )
    return found


def plan_overlay(
    graph: LineageGraph,
    manifest: Mapping[str, Any],
    *,
    plan_id: str,
    edits: Sequence[Any],
    stored: Any | None,
    project_dir: Path | None,
    document_digest: str | None = None,
) -> PlanOverlay:
    """Mark each node edited, reached or outside, with its evidence.

    ``stored`` is the stored plan, or ``None`` for a plan document, which
    carries edits and no evidence.
    """

    from ..transform.finding_attribution import plan_reach

    reach = plan_reach(edits, manifest)
    meta = manifest.get("metadata")
    project = str(meta.get("project_name") or "") if isinstance(meta, Mapping) else ""

    def owned(uid: str) -> bool:
        # A plan edits its own project's files: an installed package can hold
        # a file at the same relative path, which is not the one edited.
        node = graph.nodes.get(uid)
        return node is not None and (not project or node.package == project)

    roots = {uid for uid in reach.roots if owned(uid)}
    # A delete leaves the reach unbounded, but the node it removes is still
    # in the manifest until the next parse, and it is the one edited.
    deleted = {
        posix(str(getattr(edit, "path", "")))
        for edit in edits
        if _edit_op(edit) == "delete" and _edit_kind(edit) != "orchestration_yml"
    }
    roots |= {
        uid for uid, node in graph.nodes.items() if owned(uid) and node.path in deleted
    }
    placed = {graph.nodes[uid].path for uid in roots}
    placed |= {graph.nodes[uid].patch_path for uid in roots}
    # A test or an analysis is no graph node: its edit is listed, not drawn.
    not_drawn = sorted(
        {
            posix(str(getattr(edit, "path", "")))
            for edit in edits
            if _edit_kind(edit) in ("test_sql", "analysis_sql")
        }
    )
    bounded = reach.reached is not None
    # An edit matched only by a package's file at the same path places nothing
    # in this project: the reach is unbounded, as for any unplaced edit.
    owned_paths = {graph.nodes[uid].path for uid in roots} | {
        graph.nodes[uid].patch_path for uid in roots
    }
    for edit in edits:
        path = posix(str(getattr(edit, "path", "")))
        if (
            _edit_op(edit) != "delete"
            and _edit_kind(edit)
            in ("model_sql", "snapshot_sql", "seed_csv", "schema_yml")
            and path not in owned_paths
        ):
            bounded = False
    reasons = [] if bounded else _unbounded_reasons(edits, {p for p in placed if p})
    if bounded:
        reached = select_mod.walk(roots, graph.children, -1) - roots
    else:
        reached = set(graph.nodes) - roots
    roles = {
        uid: "edited" if uid in roots else "reached" if uid in reached else "outside"
        for uid in graph.nodes
    }
    unplaced = sorted(
        {
            posix(str(getattr(edit, "path", "")))
            for edit in edits
            if _edit_kind(edit) in ("model_sql", "snapshot_sql", "seed_csv")
            and _edit_op(edit) != "delete"
            and posix(str(getattr(edit, "path", ""))) not in placed
        }
    )

    applied_at = _parse_time(getattr(stored, "applied_at", None)) if stored else None
    comparisons = _comparisons(stored)
    builds: dict[str, tuple[dict, Any]] = {}
    verified: dict[str, set[str]] = {}
    notes: list[str] = []
    attempts: dict[Path, dict[str, dict[str, Any]]] = {}
    if (document_digest or applied_at is not None) and project_dir is not None:
        from ..maintain.verify import node_results

        results = node_results(project_dir, manifest=dict(manifest))
        builds = results.nodes
        verified = _verified_invocations(results.runs, plan_id, document_digest)
        if document_digest:
            from ..transform.node_record import document_attempts

            attempts = {
                directory: document_attempts(directory, document_digest)
                for directory in {run.directory for run in results.runs}
            }

    label_count: dict[str, int] = {}
    for node in graph.nodes.values():
        label_count[node.label] = label_count.get(node.label, 0) + 1
    unique_labels = {label for label, count in label_count.items() if count == 1}
    stems: dict[str, list[str]] = {}
    for uid, node in graph.nodes.items():
        if node.kind == "model" and node.path:
            stems.setdefault(Path(node.path).stem, []).append(uid)
    evidence: dict[str, list[dict[str, Any]]] = {}
    for uid, role in roles.items():
        if role == "outside":
            continue
        node = graph.nodes[uid]
        entries: list[dict[str, Any]] = []
        stem = Path(node.path).stem if node.path else None
        comparison = _comparison_entry(
            node,
            comparisons,
            stored,
            edited=role == "edited",
            # A version's unsuffixed file (`dim_teams.sql`) has the bare name
            # as its stem, which never lends a verdict to a version.
            stem=(
                stem
                if stem
                and stems.get(stem) == [uid]
                and not (
                    node.raw.get("version") not in (None, "") and stem == node.name
                )
                else None
            ),
        )
        if comparison is not None:
            entries.append(comparison)
        entries.append(
            _build_entry(
                node,
                stored,
                applied_at,
                builds,
                verified,
                label_unique=node.label in unique_labels,
                attempts=attempts if document_digest else None,
            )
        )
        evidence[uid] = entries
    if stored is None:
        notes.append(
            "the document carries no apply timestamp or comparisons. "
            "Build evidence requires a matching document digest and dbt invocation."
        )
    return PlanOverlay(
        plan_id=plan_id,
        origin="store" if stored is not None else "document",
        applied=applied_at is not None,
        bounded=bounded,
        reason_codes=reasons,
        roles=roles,
        evidence=evidence,
        unplaced=unplaced,
        not_drawn=not_drawn,
        notes=notes,
    )


def _comparisons(stored: Any | None) -> dict[str, dict[str, Any]]:
    if stored is None:
        return {}
    # The states `transform apply` reports (`refactor_comparison_states`),
    # read here without importing the transform command module.
    models = getattr(stored, "refactor_models", None) or {}
    recorded = getattr(stored, "comparisons", None) or {}
    states: dict[str, dict[str, Any]] = {}
    for model in set(models) | set(recorded):
        verdict = recorded.get(model)
        states[model] = (
            {
                "status": verdict.get("status"),
                "reason_code": verdict.get("reason_code"),
                "compared_at": verdict.get("compared_at"),
            }
            if verdict
            else {"status": "not_compared"}
        )
    return states


def _comparison_entry(
    node: LineageNode,
    comparisons: Mapping[str, dict[str, Any]],
    stored: Any | None,
    *,
    edited: bool,
    stem: str | None = None,
) -> dict[str, Any] | None:
    """The comparison check, where one applies to this node.

    It applies to a model the plan rewrote (the plan records each one) and to
    a reached model someone compared for the plan. A model the plan created, a
    seed, a snapshot or a source has no prior results to keep, so no
    comparison applies to it; a reached model nobody compared carries its
    build check alone.
    """

    if node.kind != "model":
        return None
    base = {"check": "comparison"}
    if stored is None:
        if not edited:
            return None
        return {**base, "state": "unchecked", "reason_code": "evidence_not_in_document"}
    # Keyed by the model as the compare named it: its label, its file stem
    # (`orders_v2`, where only this node has it), or for an unversioned
    # model its name. A bare name never lends a verdict to a version.
    versioned = node.raw.get("version") not in (None, "")
    state = (
        comparisons.get(node.label)
        or (comparisons.get(stem) if stem else None)
        or (None if versioned else comparisons.get(node.name))
    )
    if state is None or (not edited and state.get("status") == "not_compared"):
        return None
    status = state.get("status")
    if status in VERDICTS:
        entry = {**base, "state": "compared", "verdict": status}
        if state.get("compared_at"):
            entry["compared_at"] = state["compared_at"]
        return entry
    if status == "not_checked":
        return {
            **base,
            "state": "refused",
            "reason_code": state.get("reason_code") or "not_checked",
        }
    return {**base, "state": "unchecked", "reason_code": "not_compared"}


def _build_entry(
    node: LineageNode,
    stored: Any | None,
    applied_at: datetime | None,
    builds: Mapping[str, tuple[dict, Any]],
    verified: Mapping[str, set[str]],
    *,
    label_unique: bool = True,
    attempts: Mapping[Path, dict[str, dict[str, Any]]] | None = None,
) -> dict[str, Any]:
    base = {"check": "build"}
    if node.kind not in BUILT_KINDS:
        return {**base, "state": "unchecked", "reason_code": "not_built_by_dbt"}
    if node.materialization == "ephemeral":
        return {**base, "state": "unchecked", "reason_code": "ephemeral"}
    if stored is None and attempts is None:
        return {**base, "state": "unchecked", "reason_code": "evidence_not_in_document"}
    if applied_at is None and attempts is None:
        return {**base, "state": "unchecked", "reason_code": "plan_unapplied"}
    found = builds.get(node.id)
    if found is None:
        return {**base, "state": "unchecked", "reason_code": "never_built"}
    row, run = found
    # The node's own execution, not the run's artifact stamp, which dbt writes
    # when the whole invocation ends: a node run before the apply, in an
    # invocation that finished after it, built the prior state.
    # With no node timing, nothing shows the
    # node ran after the apply, so it is not read as built.
    finished = _execution_end(row)
    status = str(row.get("status") or "unknown").lower()
    if attempts is not None:
        record = attempts.get(run.directory, {}).get(node.id, {})
        applied_at = _parse_time(record.get("checked_at"))
        if (
            not run.invocation_id
            or record.get("invocation_id") != run.invocation_id
            or record.get("generated_at") != (run.generated_at or None)
            or record.get("status") != status
            or applied_at is None
        ):
            return {**base, "state": "unchecked", "reason_code": "build_not_bound"}
        if run.source == "dex_record":
            finished = record.get("completed_at")
        # A skipped child may never enter execute. Its invocation proves the
        # skip, but cannot substitute for execution timing on a success.
        if not finished and status not in BUILT_STATUSES:
            return {
                **base,
                "state": "unchecked",
                "reason_code": "skipped"
                if status in SKIPPED_STATUSES
                else "build_failed",
                "result": status,
            }
    ran_at = _parse_time(finished)
    if ran_at is None or applied_at is None:
        return {**base, "state": "unchecked", "reason_code": "execution_time_unknown"}
    if ran_at <= applied_at:
        return {**base, "state": "unchecked", "reason_code": "no_build_after_apply"}
    invocation = getattr(run, "invocation_id", None)
    if status in SKIPPED_STATUSES:
        return {
            **base,
            "state": "unchecked",
            "reason_code": "skipped",
            "result": status,
        }
    if status not in BUILT_STATUSES:
        return {
            **base,
            "state": "unchecked",
            "reason_code": "build_failed",
            "result": status,
        }
    return {
        **base,
        "state": "built",
        "result": status,
        "invocation_id": invocation,
        "generated_at": getattr(run, "generated_at", None) or None,
        "completed_at": finished,
        # Sweeps record model labels; a label two nodes share names neither.
        # A sweep's scope holds model labels only.
        "verified_for_plan": bool(
            label_unique
            and node.kind == "model"
            and invocation
            and node.label in verified.get(str(invocation), set())
        ),
    }


def _execution_end(row: Mapping[str, Any]) -> str | None:
    for timing in row.get("timing") or ():
        if isinstance(timing, Mapping) and timing.get("name") == "execute":
            completed = timing.get("completed_at")
            return str(completed) if completed else None
    return None


# --- the command -----------------------------------------------------------


def _manifest(engine: DexEngine) -> tuple[dict[str, Any], Path, Path]:
    from ..dbt_project import manifest_file
    from ..errors import ProjectError, RepoRootRequiredError

    try:
        project_dir = Path(engine.project_dir())
    except (ProjectError, RepoRootRequiredError) as exc:
        raise PrerequisiteError(
            f"explore lineage reads a dbt project's manifest, and none was found: {exc}"
        ) from exc
    path = manifest_file(project_dir)
    if not path.is_file():
        raise PrerequisiteError(
            "explore lineage reads the dbt manifest and found none: run `dbt parse` "
            "(or `dex transform build`) in the project so `manifest.json` exists. "
            "Lineage never parses the project itself, so it stays free and "
            "connectionless"
        )
    try:
        manifest = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        raise PrerequisiteError(
            f"the dbt manifest could not be read ({type(exc).__name__}): run "
            "`dbt parse` to write it again"
        ) from exc
    if not isinstance(manifest, dict):
        raise PrerequisiteError(
            "the dbt manifest is not a JSON object: run `dbt parse`"
        )
    return manifest, path, project_dir


_SKIP_DIRS = frozenset(
    {"target", "dbt_packages", "logs", ".dex", ".git", "node_modules"}
)


def _newer_files(project_dir: Path, manifest_path: Path) -> int:
    """How many project files changed after the manifest was written."""

    try:
        written = manifest_path.stat().st_mtime
    except OSError:
        return 0
    newer = 0
    for path in project_dir.rglob("*"):
        if path.suffix not in (".sql", ".yml", ".yaml", ".csv"):
            continue
        if any(part in _SKIP_DIRS for part in path.relative_to(project_dir).parts):
            continue
        try:
            if path.stat().st_mtime > written:
                newer += 1
        except OSError:
            continue
    return newer


def _depth_value(value: int | bool | str | None) -> int | None:
    """``None`` for no walk, ``-1`` unbounded, else the hops (a positive int)."""

    if value is None or value is False:
        return None
    if value is True or value == "unbounded":
        return -1
    try:
        depth = int(value)
    except (TypeError, ValueError) as exc:
        raise select_mod.LineageSelectorError(
            f"a depth must be a positive whole number, not {value!r}"
        ) from exc
    if depth < 1:
        raise select_mod.LineageSelectorError(
            f"a depth must be a positive whole number, not {value!r}"
        )
    return depth


def _readable_cache(engine: DexEngine, notes: list[str]) -> DexCache | None:
    from ..storage.base import readable_cache

    try:
        return readable_cache(engine.store)
    except Exception as exc:  # the cache only adds PII flags; its absence is said
        notes.append(
            f"the exploration cache could not be read ({type(exc).__name__}), so "
            "PII flags come from the project's YAML alone"
        )
        return None


@dataclass
class PlanInput:
    """What the overlay reads of one plan: its id, edits, and evidence.

    ``stored`` is the stored plan, or ``None`` for a plan document.
    """

    plan_id: str
    edits: list[Any]
    stored: Any | None = None
    project_dir: Path | None = None
    document_digest: str | None = None


def lineage(
    engine: DexEngine,
    select: Sequence[str] | None = None,
    *,
    upstream: int | bool | str | None = None,
    downstream: int | bool | str | None = None,
    for_plan: str | None = None,
    for_plan_document: Any = None,
    compare: Sequence[str] | None = None,
    feeds: bool = False,
    columns: bool = False,
    column: str | None = None,
    json_paths: bool = False,
    full: bool = False,
    result_mode: ResultMode | None = None,
) -> LineageResult:
    """The project graph from the manifest, optionally with a plan's reach.

    Free and connectionless: it reads the manifest on disk, the exploration
    cache (for PII flags) and, with a plan, the plan store and the run
    artifacts beside the manifest. Nothing here opens a connection.
    """

    mode = engine.resolve_result_mode(result_mode)
    if for_plan is not None and for_plan_document is not None:
        raise select_mod.LineageSelectorError(
            "--for-plan and --for-plan-file name the same thing; pass one"
        )
    if for_plan is not None and not str(for_plan).strip():
        raise select_mod.LineageSelectorError("--for-plan was given an empty plan id")
    # Read the request before the manifest, so a malformed one is refused
    # first and for free.
    _json_paths_request(json_paths, column, upstream, downstream)
    _request(select, upstream, downstream, column=column)
    _compare_request(compare, feeds, select, upstream, downstream)
    _column_request(column, select, compare)
    if columns or column is not None:
        from ..guards.dialect import ensure_available

        ensure_available()

    manifest, manifest_path, project_dir = _manifest(engine)
    plan: PlanInput | None = None
    if for_plan is not None:
        stored = engine.require_full_store("reading a plan").load_plan(for_plan)
        _same_project(engine, stored.project_dir, project_dir, stored.plan_id)
        plan = PlanInput(str(for_plan), list(stored.edits), stored, project_dir)
    elif for_plan_document is not None:
        from ..transform.portable import verify_plan_document

        document = verify_plan_document(for_plan_document)
        _same_project(engine, document.project_dir, project_dir, document.plan_id)
        plan = PlanInput(
            document.plan_id, list(document.edits), None, project_dir, document.digest
        )
    notes: list[str] = []
    cache = _readable_cache(engine, notes)
    result = compose(
        manifest,
        select=select,
        upstream=upstream,
        downstream=downstream,
        plan=plan,
        cache=cache,
        compare=compare,
        feeds=feeds,
        columns=columns,
        column=column,
        json_paths=json_paths,
        seed_columns=(
            _seed_headers(manifest, project_dir)
            if columns or column is not None
            else None
        ),
        newer_files=_newer_files(project_dir, manifest_path),
        full=full,
        result_mode=mode,
    )
    result.notes[:0] = notes
    return result


def _seed_headers(
    manifest: Mapping[str, Any], project_dir: Path
) -> dict[str, list[str]]:
    """Each of the project's seeds with the column names its CSV starts with.

    Only the header is read. A seed whose file is not here (an installed
    package's), lies outside the project or cannot be read is left out, and its
    columns stay unknown.
    """

    import csv

    nodes = manifest.get("nodes")
    meta = manifest.get("metadata")
    project = meta.get("project_name") if isinstance(meta, Mapping) else None
    root = project_dir.resolve()
    found: dict[str, list[str]] = {}
    for uid, node in nodes.items() if isinstance(nodes, Mapping) else ():
        if not isinstance(node, Mapping) or node.get("resource_type") != "seed":
            continue
        path = node.get("original_file_path")
        if not isinstance(path, str) or node.get("package_name") != project:
            continue
        config = node.get("config")
        delimiter = config.get("delimiter") if isinstance(config, Mapping) else None
        try:
            # The manifest's path is data: it opens a file of this project or none.
            file = (root / posix(path)).resolve()
            if not file.is_relative_to(root) or not file.is_file():
                continue
            with file.open(encoding="utf-8-sig", newline="") as handle:
                header = next(csv.reader(handle, delimiter=delimiter or ","), [])
        # RuntimeError: a link that leads back to itself, before Python 3.13.
        except (OSError, RuntimeError, ValueError, TypeError, csv.Error):
            continue
        names = [name.strip() for name in header]
        if names and all(names):
            found[str(uid)] = names
    return found


def _same_project(
    engine: DexEngine, plan_dir: str | None, project_dir: Path, plan_id: str
) -> None:
    """Refuse a plan written for another project than the one whose manifest
    is read: its edit paths are relative to its own project, and matched
    against another they name another project's files."""

    from ..errors import RequestError

    root = getattr(engine, "repo_root", None)
    if root is None or plan_dir is None:
        return
    # An empty project directory is the repository root, as apply reads it.
    planned = (Path(root) / (plan_dir or ".")).resolve()
    if planned != project_dir.resolve():
        raise RequestError(
            f"plan {plan_id} was made for the project at `{plan_dir}`, and this "
            "repository's dbt project is another one: lineage reads one manifest, "
            "so run it where the plan's project is configured"
        )


def cmd_lineage(args: Any, engine: DexEngine) -> Any:
    """The CLI shim: arguments in, one envelope out.

    Here rather than beside the other explore shims, whose module carries the
    SQL machinery: lineage parses no SQL unless columns are asked for, so it runs
    on a base install, ahead of the dialect gate. Through the engine, so a refusal
    in values-free mode carries the mode's stable code.
    """

    from .. import envelope as env
    from ..errors import DexError
    from ..results import to_envelope
    from ..transform.native_semantic import read_payload_file
    from ..values_free import call_withholding

    def run() -> Any:
        document = None
        path = getattr(args, "for_plan_file", None)
        if path is not None:
            if not str(path).strip():
                raise select_mod.LineageSelectorError(
                    "empty --for-plan-file; pass the plan document's path (or `-` "
                    "for stdin), or omit the flag"
                )
            import sys

            document = sys.stdin.read() if path == "-" else read_payload_file(path)
        return engine.lineage(
            getattr(args, "select", None) or [],
            upstream=getattr(args, "upstream", None),
            downstream=getattr(args, "downstream", None),
            for_plan=getattr(args, "for_plan", None),
            for_plan_document=document,
            compare=getattr(args, "compare", None),
            feeds=getattr(args, "feeds", False),
            columns=getattr(args, "columns", False),
            column=getattr(args, "column", None),
            json_paths=getattr(args, "json_paths", False),
            full=getattr(args, "full", False),
        )

    try:
        # Held to the mode as a whole, so a refusal raised before the engine
        # call (a blank --for-plan-file) carries the mode's code too.
        return to_envelope(call_withholding(engine.resolve_result_mode(None), run))
    except (DexError, ValueError) as exc:
        return env.error_for(exc)


def _request(
    select: Sequence[str] | None,
    upstream: int | bool | str | None,
    downstream: int | bool | str | None,
    *,
    column: str | None = None,
) -> tuple[list[str], list[list[select_mod.Criterion]], int | None, int | None]:
    up = _depth_value(upstream)
    down = _depth_value(downstream)
    selectors = [str(s) for s in (select or []) if str(s).strip()]
    terms = select_mod.parse(selectors)
    if (up is not None or down is not None) and not terms and column is None:
        raise select_mod.LineageSelectorError(
            "--upstream and --downstream walk from a selection: pass --select "
            "(or --column)"
        )
    if column is not None and up is None and down is None:
        up = -1  # a column alone asks where it comes from
    return selectors, terms, up, down


def _column_request(
    column: str | None, select: Sequence[str] | None, compare: Sequence[str] | None
) -> None:
    if column is None:
        return
    if not str(column).strip():
        raise select_mod.LineageSelectorError("--column was given an empty name")
    if compare is not None or any(str(s).strip() for s in (select or [])):
        raise select_mod.LineageSelectorError(
            "--column follows one column by itself: pass it without --select or "
            "--compare"
        )


def _json_paths_request(
    json_paths: bool,
    column: str | None,
    upstream: int | bool | str | None,
    downstream: int | bool | str | None,
) -> None:
    if not json_paths:
        return
    if column is None:
        raise select_mod.LineageSelectorError(
            "--json-paths lists what reads one JSON column: name it with --column"
        )
    if _depth_value(upstream) is not None or _depth_value(downstream) not in (None, -1):
        raise select_mod.LineageSelectorError(
            "--json-paths follows the column to everything below it: pass it without "
            "--upstream and without a depth"
        )


def _compare_request(
    compare: Sequence[str] | None,
    feeds: bool,
    select: Sequence[str] | None,
    upstream: int | bool | str | None,
    downstream: int | bool | str | None,
) -> list[tuple[str, list[list[select_mod.Criterion]]]]:
    """Each side of ``--compare`` with its parsed selector, or an empty list."""

    if compare is None:
        if feeds:
            raise select_mod.LineageSelectorError(
                "--feeds says what a comparison walks: pass --compare"
            )
        return []
    sides = [compare] if isinstance(compare, str) else [str(side) for side in compare]
    if len(sides) != 2 or not all(side.strip() for side in sides):
        raise select_mod.LineageSelectorError("--compare takes two selectors")
    if any(str(s).strip() for s in (select or [])) or not (
        _depth_value(upstream) is None and _depth_value(downstream) is None
    ):
        raise select_mod.LineageSelectorError(
            "--compare selects and walks by itself: pass it without --select, "
            "--upstream or --downstream"
        )
    return [(side, select_mod.parse([side])) for side in sides]


def _declared_columns(
    node: LineageNode, full: bool
) -> tuple[dict[str, Any] | None, int, int]:
    """Return the manifest inventory, number omitted and number unreadable."""
    if node.kind not in BUILT_KINDS and node.kind != "source":
        return None, 0, 0
    raw = node.raw.get("columns", {})
    if not isinstance(raw, Mapping):
        return {"count": 0, "items": []}, 0, 1
    names: dict[str, None] = {}
    unreadable = 0
    for key, entry in raw.items():
        name = entry.get("name", key) if isinstance(entry, Mapping) else None
        if not isinstance(name, str) or not name.strip():
            unreadable += 1
            continue
        names[name] = None
    items = list(names)
    if not full:
        items = items[:COLUMN_CAP]
    return {"count": len(names), "items": items}, len(names) - len(items), unreadable


def _adapter(manifest: Mapping[str, Any]) -> str | None:
    meta = manifest.get("metadata")
    adapter = meta.get("adapter_type") if isinstance(meta, Mapping) else None
    return adapter if isinstance(adapter, str) else None


def _profile_columns(
    graph: LineageGraph, cache: DexCache | None
) -> dict[str, list[str]]:
    """Every column of each node the exploration cache holds one profile of."""

    if cache is None:
        return {}
    held = {d.identifier: d for d in cache.datasets if d.columns}
    found: dict[str, list[str]] = {}
    for uid, node in graph.nodes.items():
        relation = node.raw.get("relation_name")
        if not held or not isinstance(relation, str) or not relation:
            continue
        matched = match_identifier(strip_relation_quoting(relation), list(held))
        if len(matched) == 1:
            found[uid] = [column.name for column in held[matched[0]].columns]
    return found


def _members(raw: Any, code: str, full: bool) -> tuple[list[dict[str, str]], int, int]:
    """Project names and codes, counting capped and malformed entries separately."""
    if not isinstance(raw, list):
        return [], 0, 1
    shown = []
    elided = unreadable = 0
    for item in raw:
        if not isinstance(item, Mapping):
            unreadable += 1
            continue
        name, value = item.get("name"), item.get(code)
        if (
            not isinstance(name, str)
            or not name.strip()
            or not isinstance(value, str)
            or not value.strip()
        ):
            unreadable += 1
        elif full or len(shown) < MEMBER_CAP:
            shown.append({"name": name, code: value})
        else:
            elided += 1
    return shown, elided, unreadable


def compose(
    manifest: Mapping[str, Any],
    *,
    select: Sequence[str] | None = None,
    upstream: int | bool | str | None = None,
    downstream: int | bool | str | None = None,
    plan: PlanInput | None = None,
    cache: DexCache | None = None,
    compare: Sequence[str] | None = None,
    feeds: bool = False,
    columns: bool = False,
    column: str | None = None,
    json_paths: bool = False,
    seed_columns: Mapping[str, Sequence[str]] | None = None,
    newer_files: int = 0,
    full: bool = False,
    result_mode: ResultMode | None = None,
) -> LineageResult:
    """The lineage result for one parsed manifest, with no engine involved.

    Everything :func:`lineage` returns is computed here from what the caller
    read: the manifest, the plan, the cache. A host holding a manifest of its
    own can call it directly; the values-free conformance suite does.
    ``seed_columns`` is each seed's CSV header by unique id, which a manifest does
    not hold.
    """

    from ..values_free import ResultMode as Mode
    from .results import LineageResult

    mode = result_mode or Mode.FULL
    _json_paths_request(json_paths, column, upstream, downstream)
    if json_paths:
        downstream = True
    selectors, terms, up, down = _request(select, upstream, downstream, column=column)
    sides = _compare_request(compare, feeds, select, upstream, downstream)
    _column_request(column, select, compare)
    graph = read_graph(manifest)
    notes: list[str] = []
    warnings: list[str] = []

    warning_codes: list[dict[str, Any]] = []

    def warn(
        code: str, message: str, *, leaves_out: bool, count: int | None = None
    ) -> None:
        entry: dict[str, Any] = {"code": code, "leaves_out": leaves_out}
        if count is not None:
            entry["count"] = count
        warnings.append(message)
        warning_codes.append(entry)

    view: ColumnView | None = None
    tracer = None
    followed: dict[str, str] | None = None
    paths_read: dict[str, Any] | None = None
    elided_paths = 0
    if columns or column is not None:
        from ..guards.dialect import ensure_available

        ensure_available()
        from . import lineage_columns as columns_mod
        from .column_lineage import Tracer

        tracer = Tracer(
            graph.nodes,
            graph.parents,
            adapter=_adapter(manifest),
            seeds=seed_columns,
            profiles=_profile_columns(graph, cache),
        )

    marks: dict[str, str] = {}
    comparison: dict[str, Any] | None = None
    if column is not None and tracer is not None:
        begin = columns_mod.start(tracer, graph, column)
        view = columns_mod.path(tracer, graph, begin, upstream=up, downstream=down)
        selected, unmatched = {begin.node}, []
        included = set(view.nodes)
        if json_paths:
            paths_read, elided_paths = columns_mod.describe(
                tracer,
                graph,
                columns_mod.json_reads(tracer, graph, begin),
                stale=bool(newer_files),
                full=full,
            )
        followed = {
            "node": begin.node,
            "name": tracer.spelled(begin.node, begin.column),
        }
        if tracer.known(begin.node) is None and not view.edges:
            notes.append(
                f"the columns of {graph.nodes[begin.node].label} are not known, so "
                "Dex cannot tell whether it has the column asked for; "
                "`dex explore profile` would say"
            )
        if down is not None and any(
            graph.nodes[child].kind == "semantic_model"
            for uid in included
            for child in graph.children.get(uid, ())
        ):
            notes.append(
                "a column is followed through dbt models only: semantic models and "
                "metrics read some of these nodes, and --select <node> --downstream "
                "lists them"
            )
    elif sides:
        selected, unmatched = set(), []
        reads: list[set[str]] = []
        for selector, side_terms in sides:
            starts, missing = select_mod.evaluate(
                side_terms, graph.nodes, graph.parents, graph.children
            )
            if missing or not starts:
                raise select_mod.LineageSelectorError(
                    f"--compare: `{missing[0] if missing else selector}` matches no "
                    "node in the manifest"
                )
            selected |= starts
            reads.append(
                select_mod.walk(starts, graph.children if feeds else graph.parents, -1)
            )
        first, second = reads
        included = first | second
        for uid in included:
            marks[uid] = (
                "both"
                if uid in first and uid in second
                else ("first" if uid in first else "second")
            )
        counts = dict.fromkeys(COMPARE_SIDES, 0)
        for side in marks.values():
            counts[side] += 1
        comparison = {
            "first": sides[0][0],
            "second": sides[1][0],
            "walks": "descendants" if feeds else "ancestors",
            "both_count": counts["both"],
            "first_count": counts["first"],
            "second_count": counts["second"],
        }
    elif terms:
        selected, unmatched = select_mod.evaluate(
            terms, graph.nodes, graph.parents, graph.children
        )
        included = set(selected)
        if up is not None:
            included |= select_mod.walk(selected, graph.parents, up)
        if down is not None:
            included |= select_mod.walk(selected, graph.children, down)
        for part in unmatched:
            warn(
                "selector_unmatched",
                f"the selector `{part}` matched no node in the manifest",
                leaves_out=False,
            )
    else:
        selected, unmatched = set(), []
        included = set(graph.nodes)

    if tracer is not None and view is None:
        view = columns_mod.whole(tracer, graph, included)

    overlay: PlanOverlay | None = None
    if plan is not None:
        overlay = plan_overlay(
            graph,
            manifest,
            plan_id=plan.plan_id,
            edits=plan.edits,
            stored=plan.stored,
            project_dir=plan.project_dir,
            document_digest=plan.document_digest,
        )
        notes.extend(overlay.notes)
        if overlay.unplaced:
            warn(
                "plan_files_unplaced",
                f"{len(overlay.unplaced)} file(s) the plan writes have no node in the "
                "manifest yet (a model it creates, or a manifest older than the "
                "plan): they are listed under plan.unplaced, not drawn; run `dbt "
                "parse` after applying the plan to place them",
                leaves_out=True,
                count=len(overlay.unplaced),
            )
        if any(
            node.raw.get("version") not in (None, "") for node in graph.nodes.values()
        ):
            notes.append(
                "reached nodes are read from the manifest's graph, which follows "
                "model versions; `transform plan`'s change_scope.downstream does not "
                "yet, so the two can differ on this project"
            )

    if newer_files:
        warn(
            "manifest_stale",
            f"{newer_files} project file(s) changed after the manifest was written, "
            "so the graph may be out of date: run `dbt parse` to refresh it",
            leaves_out=True,
            count=newer_files,
        )
    if graph.dangling:
        notes.append(
            f"{graph.dangling} dependency reference(s) name a node the manifest does "
            "not draw (a disabled node, or a kind lineage leaves out) and are not "
            "edges"
        )

    rank = {"edited": 0, "reached": 1, "outside": 2}
    kind_rank = {kind: i for i, kind in enumerate(KINDS)}

    def order(uid: str) -> tuple:
        node = graph.nodes[uid]
        role = overlay.roles.get(uid, "outside") if overlay else "outside"
        return (rank[role], uid not in selected, kind_rank[node.kind], uid)

    ordered = sorted(included, key=order)
    kept = ordered if full else ordered[:NODE_CAP]
    elided_nodes = len(ordered) - len(kept)
    kept_set = set(kept)

    nodes_out: list[dict[str, Any]] = []
    elided_tests = elided_pii = 0
    elided_columns = unreadable_columns = 0
    metric_index = MetricIndex.of(graph)
    unresolved_inputs = 0
    unread_types: set[str] = set()
    cuts = {collection: 0 for collection, _ in MEMBERS}
    unreadable = 0
    for uid in kept:
        node = graph.nodes[uid]
        columns, omitted, invalid = _declared_columns(node, full)
        elided_columns += omitted
        unreadable_columns += invalid
        tests = graph.tests.get(uid, [])
        pii = _pii(node, cache)
        shown_tests = tests if full else tests[:TEST_CAP]
        shown_pii = pii if full else pii[:PII_CAP]
        elided_tests += len(tests) - len(shown_tests)
        elided_pii += len(pii) - len(shown_pii)
        metric = _metric(node, graph, metric_index)
        record: dict[str, Any] = {
            "id": uid,
            "label": node.label,
            "kind": node.kind,
            "package": node.package,
            "path": node.path,
            "materialization": node.materialization,
            "selected": uid in selected,
            "grain": _grain(node),
            "population": _population(node),
            "pii": shown_pii,
            "columns": columns,
            "tests": {"count": len(tests), "items": shown_tests},
            "metric": metric,
        }
        if view is not None:
            record["column_lineage"] = view.node(uid, None if full else COLUMN_EDGE_CAP)
        if comparison is not None:
            record["compare"] = marks[uid]
        if metric is not None:
            unresolved_inputs += sum(1 for i in metric["inputs"] if i["node"] is None)
            if metric["type"] not in METRIC_TYPES:
                unread_types.add(f"`{metric['type']}`" if metric["type"] else "none")
        if overlay is not None:
            role = overlay.roles.get(uid, "outside")
            plan_record: dict[str, Any] = {"role": role}
            if role != "outside":
                plan_record["evidence"] = overlay.evidence.get(uid, [])
            record["plan"] = plan_record
        for collection, code in MEMBERS:
            record[collection] = None
            if node.kind == "semantic_model":
                record[collection], cut, bad = _members(
                    node.raw.get(collection, []), code, full
                )
                cuts[collection] += cut
                unreadable += bad
        nodes_out.append(record)

    notes.append(
        "Column lists cover only dbt manifest declarations. A relation may have "
        "additional columns in the warehouse."
    )
    if unreadable_columns:
        warn(
            "column_entries_unreadable",
            f"Skipped {unreadable_columns} unreadable column entries or collections",
            leaves_out=True,
            count=unreadable_columns,
        )
    for collection, count in cuts.items():
        if count:
            notes.append(
                f"{count} {collection} past the cap of {MEMBER_CAP} per semantic model "
                "were left out. --full lists them all"
            )
    if unreadable:
        warn(
            "semantic_model_entries_unreadable",
            f"Skipped {unreadable} unreadable semantic model entries or collections",
            leaves_out=True,
            count=unreadable,
        )

    edges = [
        {"from": parent, "to": child, "kind": kind}
        for parent, child, kind in graph.edges
        if parent in kept_set
        and child in kept_set
        and (view is None or view.draws((parent, child)))
    ]
    edges.sort(key=lambda edge: (edge["from"], edge["to"]))
    edges_shown = edges if full else edges[:EDGE_CAP]
    elided_edges = len(edges) - len(edges_shown)

    untraced: list[dict[str, Any]] = []
    elided_column_edges = elided_untraced = 0
    if view is not None and tracer is not None:
        for edge in edges_shown:
            if edge["kind"] not in columns_mod.COLUMN_EDGES:
                continue
            detail, cut = view.edge(
                (edge["from"], edge["to"]), None if full else COLUMN_EDGE_CAP
            )
            edge.update(detail)
            elided_column_edges += cut
        untraced = view.indeterminate()
        if untraced:
            fix = columns_mod.remedy(graph, tracer, untraced)
            warn(
                "column_lineage_incomplete",
                f"{len(untraced)} column(s) or model(s) could not be traced and are "
                "listed under indeterminate with a reason_code"
                + (f". {fix[0].upper()}{fix[1:]}" if fix else ""),
                leaves_out=True,
                count=len(untraced),
            )
        completeness = "incomplete" if untraced else "complete"
        if not full:
            elided_untraced = max(0, len(untraced) - INDETERMINATE_CAP)
            untraced = untraced[:INDETERMINATE_CAP]
        notes.append(
            "columns are read from compiled SQL: `columns` pairs feed a value, "
            "`row_columns` decide which rows there are or how they group, and "
            "`other_columns` are named with no use found. Hooks and tests are not read"
        )

    for count, what in (
        (elided_nodes, f"node(s) past the cap of {NODE_CAP}"),
        (elided_edges, f"edge(s) past the cap of {EDGE_CAP}"),
        (elided_columns, f"declared column(s) past the cap of {COLUMN_CAP} per node"),
        (elided_tests, f"test(s) past the cap of {TEST_CAP} per node"),
        (elided_pii, f"PII flag(s) past the cap of {PII_CAP} per node"),
        (
            elided_column_edges,
            f"column name(s) or pair(s) past the cap of {COLUMN_EDGE_CAP} per list",
        ),
        (elided_paths, "json_paths entries past the caps"),
        (elided_untraced, f"indeterminate entries past the cap of {INDETERMINATE_CAP}"),
    ):
        if count:
            notes.append(f"{count} {what} were left out; --full lists them all")
    if unresolved_inputs:
        warn(
            "metric_inputs_unplaced",
            f"{unresolved_inputs} metric input(s) name no node lineage could place "
            "among the metric's parents: each is listed under metric.inputs with "
            "node null and its reason_code",
            leaves_out=False,
            count=unresolved_inputs,
        )
    if unread_types:
        notes.append(
            "lineage does not read the inputs of a metric of type "
            + ", ".join(sorted(unread_types))
            + ", so its metric.inputs is empty; its edges are still drawn"
        )
    notes.append(
        "tests, exposures, analyses and disabled nodes are not drawn; each test "
        "is listed on the node it tests"
    )

    meta = manifest.get("metadata")
    meta = meta if isinstance(meta, Mapping) else {}
    return LineageResult(
        schema_name=SCHEMA,
        schema_version=SCHEMA_VERSION,
        manifest={
            "project": str(meta.get("project_name") or "") or None,
            "dbt_version": str(meta.get("dbt_version") or "") or None,
            "generated_at": str(meta.get("generated_at") or "") or None,
            "stale": bool(newer_files),
            "newer_files": newer_files,
        },
        selection={
            "selectors": selectors,
            "upstream": up,
            "downstream": down,
            "unmatched": unmatched,
            "selected_count": len(selected),
            **({"column": followed} if followed is not None else {}),
        },
        nodes=nodes_out,
        edges=edges_shown,
        node_count=len(nodes_out),
        edge_count=len(edges_shown),
        elided_node_count=elided_nodes,
        elided_edge_count=elided_edges,
        elided_column_count=elided_columns,
        elided_test_count=elided_tests,
        elided_entity_count=cuts["entities"],
        elided_dimension_count=cuts["dimensions"],
        elided_measure_count=cuts["measures"],
        elided_pii_count=elided_pii,
        schedule=dict(SCHEDULE_NOT_READ),
        plan=overlay.summary() if overlay is not None else None,
        comparison=comparison,
        completeness=completeness if view is not None else None,
        indeterminate=untraced,
        json_paths=paths_read,
        elided_json_path_count=elided_paths,
        elided_column_edge_count=elided_column_edges,
        elided_indeterminate_count=elided_untraced,
        full=full,
        notes=notes,
        warnings=warnings,
        warning_codes=warning_codes,
        result_mode=mode,
    )


__all__ = [
    "COMPARE_SIDES",
    "KINDS",
    "METRIC_INPUT_KINDS",
    "METRIC_INPUT_REASON_CODES",
    "METRIC_INPUT_ROLES",
    "METRIC_TYPES",
    "REASON_CODES",
    "SCHEMA",
    "SCHEMA_VERSION",
    "LineageGraph",
    "LineageNode",
    "PlanInput",
    "PlanOverlay",
    "cmd_lineage",
    "compose",
    "lineage",
    "plan_overlay",
    "read_graph",
    "schema",
    "strict_schema",
]
