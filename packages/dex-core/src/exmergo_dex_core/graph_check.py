"""The reference index compared with the graph that runs (#1714).

Dex reads a project's graph from two kinds of place, and they answer different
questions. **The rule:**

- **The static index answers for a plan not yet applied.**
  :class:`~.references.ReferenceIndex` reads the project's files as they stand,
  or as a plan would leave them, with no compile. It is always current, free and
  needs no dbt, which is why everything that reasons about a proposed edit asks it.
- **The manifest answers for what runs.** dbt builds from the ``depends_on`` its
  parse writes into ``manifest.json``, and an orchestrator schedules from the
  graph it built out of that manifest. Neither is the index: a ``ref()`` the index
  reads one way, a version pin, a disabled model or a package override can each
  make the two disagree.
- **A plan that depends on both runs this check.** Where a plan derives something
  on the index (a schedule, a reach, a downstream set) that is then run on the
  manifest's graph or an orchestrator's, the two are compared first, and a
  disagreement is reported rather than assumed away.

**The check** reads the index's edges and the edges of one other graph, the
manifest's ``depends_on`` or a *graph file* an orchestrator writes, names every
endpoint with the node id of :mod:`.node_ids` (``<name>`` or ``<name>.v<N>``,
``source_name.table`` for a source), and reports each edge found on one side
only, as identifiers, codes and counts. It opens no connection, parses no SQL
and runs no dbt.

A versioned model's bare name is never a node, on either side: an edge to it is
reported (``bare_name``), never translated quietly to the latest version, since
the side that wrote it did not say which version it meant.

**Against the manifest, the semantic layer is compared too** (#1711): each
semantic model (``semantic_model:<name>``) and metric (``metric:<name>``) is a
node, and each edge into one (a semantic model's ``model:``, a metric's input
measures and metrics) is compared with the manifest's ``depends_on``. A graph
file holds no semantic node (an orchestrator schedules none), so against one
these edges are counted out of scope.

**The graph file** is how a process that holds a graph (an orchestrator's code
location, which builds its asset graph from the manifest) hands it to Dex. It
follows dagster-dex's ``artifact.py``: the side that has the graph reduces it
once and writes it down; the side that checks reads text. It holds the reduced
graph and nothing parsed: one node per id, its kind, and the ids it depends on.
:func:`dumps` and :func:`dump` write it (sorted, so unchanged inputs write
identical bytes; atomically, so a reader never sees half of it), and
:func:`loads` refuses anything it cannot vouch for, a schema version other than
its own included. Reading a missing file is the caller's to refuse.
"""

from __future__ import annotations

import contextlib
import json
import os
import re
import tempfile
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, Any, ClassVar

from pydantic import Field

from . import model_versions as mv
from .dbt_project import (
    DbtProjectView,
    _blank_like,
    jinja_regions,
    node_files,
    node_name,
)
from .errors import DexError, PrerequisiteError, RequestError
from .node_ids import (
    SEMANTIC_KINDS,
    NodeIds,
    manifest_node_label,
    semantic_id,
)
from .results import Result, to_envelope

if TYPE_CHECKING:
    import argparse

    from . import envelope as env
    from .engine import DexEngine
    from .references import Reference, ReferenceIndex

#: The graph file's ``schema`` and the version :func:`loads` requires. The check
#: is equality, not a floor: a reader meeting a version it does not know cannot
#: tell "newer and compatible" from "newer and reinterpreted".
SCHEMA = "dex.project_graph"
SCHEMA_VERSION = 1

#: What a graph node can be. A seed and a snapshot are built and ``ref()``-able
#: like a model; a source is read and never built.
NODE_KINDS = ("model", "seed", "snapshot", "source")
BUILT_KINDS = ("model", "seed", "snapshot")
#: What the manifest comparison also holds, beyond a graph file's kinds: the
#: semantic layer's nodes, compared node for node and edge for edge (#1711).
COMPARED_KINDS = (*BUILT_KINDS, *SEMANTIC_KINDS)

#: Why an edge's endpoint names no node, on the side that wrote it.
UNRESOLVED_REASONS = (
    # A versioned model's bare name, which names no single node (#1710).
    "bare_name",
    # A version the versioned model does not have.
    "unknown_version",
    # A graph file's dependency on an id it lists as no node.
    "not_a_node",
    # A `ref()` whose version pin dex cannot read (`v=var('x')`).
    "unread_version_pin",
    # A `ref()` or `source()` whose target dex cannot read (`ref(var('x'))`).
    "indeterminate_ref",
    # A source written as something other than `source_name.table`, such as an
    # orchestrator's asset key (`raw/orders`).
    "source_id_form",
    # A metric's input measure or metric that nothing in the project declares.
    "undeclared_input",
    # A metric of a type whose inputs dex does not read.
    "unread_metric_type",
)

#: Entries a disagreement list carries before the rest are counted.
_CAP = 100

_SNAPSHOT_BLOCK = re.compile(r"-?\s*snapshot\s+([A-Za-z_][A-Za-z0-9_]*)")
#: A whole ``{% raw %}`` block (group 1), or any other region: matching those too
#: steps over a ``{% raw %}`` that is only quoted inside one.
_RAW_OR_REGION = re.compile(
    r"(\{%[-+]?\s*raw\s*[-+]?%\}.*?\{%[-+]?\s*endraw\s*[-+]?%\})"
    r"|\{\{.*?\}\}|\{%.*?%\}",
    re.DOTALL,
)


class GraphFileError(DexError, ValueError):
    """A graph file could not be read; the message names what was wrong.

    A ``ValueError`` too, as dagster-dex's ``ArtifactError`` is, so a writer's
    side that already catches one reads the other the same way."""


# --- the graph file ---------------------------------------------------------------


@dataclass(frozen=True)
class GraphNode:
    """One node of a graph file: its id, its kind, and the ids it depends on."""

    id: str
    kind: str = "model"
    depends_on: tuple[str, ...] = ()


@dataclass(frozen=True)
class GraphFile:
    """A graph file as :func:`loads` read it."""

    project: str | None
    writer: str
    generated_at: str
    nodes: tuple[GraphNode, ...]
    schema_version: int = SCHEMA_VERSION


def dumps(
    nodes: Iterable[GraphNode],
    *,
    writer: str,
    generated_at: str,
    project: str | None = None,
) -> str:
    """A graph file's text: sorted, so two runs over one graph write the same
    bytes. ``generated_at`` is required, never defaulted to now: the module has
    no clock, so a replay is never mistaken for a fresh write."""

    document = {
        "schema": SCHEMA,
        "schema_version": SCHEMA_VERSION,
        "project": project,
        "writer": writer,
        "generated_at": generated_at,
        "nodes": [
            {
                "id": node.id,
                "kind": node.kind,
                "depends_on": sorted(set(node.depends_on)),
            }
            for node in sorted(nodes, key=lambda n: (n.id.lower(), n.id))
        ],
    }
    return json.dumps(document, indent=2, sort_keys=True, ensure_ascii=False) + "\n"


def dump(
    path: str | os.PathLike[str],
    nodes: Iterable[GraphNode],
    *,
    writer: str,
    generated_at: str,
    project: str | None = None,
) -> None:
    """:func:`dumps`, swapped into place so a reader sees the old file or the new
    one, never half of either. The staging file sits in the destination's own
    directory (a rename is atomic only within one filesystem), is fsynced before
    the swap, is readable by another user (0644), and is removed if anything
    fails. The parent directory is not created: a missing one is a mistake."""

    destination = Path(path)
    text = dumps(nodes, writer=writer, generated_at=generated_at, project=project)
    handle, staging = tempfile.mkstemp(
        prefix=f".{destination.name}.", suffix=".tmp", dir=str(destination.parent)
    )
    try:
        with os.fdopen(handle, "w", encoding="utf-8", newline="") as stream:
            stream.write(text)
            stream.flush()
            os.fsync(stream.fileno())
        Path(staging).chmod(0o644)
        Path(staging).replace(destination)
    except BaseException:
        # BaseException: an interrupt between the create and the swap must not
        # leave the staging file behind.
        with contextlib.suppress(OSError):
            Path(staging).unlink()
        raise


def loads(text: str) -> GraphFile:
    """Read a graph file, refusing anything it cannot vouch for.

    An unreadable file is never an empty graph: an empty graph is valid, and a
    check against one would report every index edge as missing from the graph
    that runs, which reads as a finding rather than as a file that could not be
    read.
    """

    try:
        document = json.loads(text)
    except json.JSONDecodeError as exc:
        raise GraphFileError(f"not valid JSON: {exc}") from exc
    if not isinstance(document, dict):
        raise GraphFileError("expected a JSON object at the top level")
    if document.get("schema") != SCHEMA:
        raise GraphFileError(
            f"'schema' must be {SCHEMA!r}; got {document.get('schema')!r}"
        )
    version = document.get("schema_version")
    if version != SCHEMA_VERSION:
        raise GraphFileError(
            f"schema_version {version!r} is not {SCHEMA_VERSION}, the one this "
            "release reads; write the file again with the matching release"
        )
    writer = document.get("writer")
    generated_at = document.get("generated_at")
    project = document.get("project")
    if not isinstance(writer, str) or not writer:
        raise GraphFileError("'writer' must name what wrote the file")
    if not isinstance(generated_at, str) or not generated_at:
        raise GraphFileError("'generated_at' must be the writer's timestamp")
    if project is not None and not isinstance(project, str):
        raise GraphFileError("'project' must be text or null")
    raw = document.get("nodes")
    if not isinstance(raw, list):
        raise GraphFileError("'nodes' must be a list")
    nodes: list[GraphNode] = []
    seen: dict[str, str] = {}
    for index, entry in enumerate(raw):
        if not isinstance(entry, dict):
            raise GraphFileError(f"nodes[{index}] must be an object")
        node_id = entry.get("id")
        if not isinstance(node_id, str) or not node_id:
            raise GraphFileError(f"nodes[{index}].id must be a non-empty string")
        kind = entry.get("kind", "model")
        if kind not in NODE_KINDS:
            raise GraphFileError(
                f"nodes[{index}].kind must be one of {', '.join(NODE_KINDS)}; "
                f"got {kind!r}"
            )
        depends = entry.get("depends_on", [])
        if not isinstance(depends, list) or not all(
            isinstance(item, str) and item for item in depends
        ):
            raise GraphFileError(
                f"nodes[{index}].depends_on must be a list of non-empty strings"
            )
        folded = node_id.lower()
        if folded in seen:
            raise GraphFileError(
                f"nodes[{index}].id {node_id!r} repeats {seen[folded]!r}"
            )
        seen[folded] = node_id
        nodes.append(GraphNode(node_id, kind, tuple(depends)))
    return GraphFile(
        project=project, writer=writer, generated_at=generated_at, nodes=tuple(nodes)
    )


def nodes_from_manifest(manifest: Mapping[str, Any]) -> list[GraphNode]:
    """A dbt manifest reduced to graph-file nodes: every enabled model, seed,
    snapshot and source, named by its node id, with the ``depends_on`` its parse
    states. The reference reduction for a writer that holds a manifest."""

    return [
        GraphNode(node.id, node.kind, tuple(sorted(node.parents)))
        for node in _manifest_nodes(manifest).values()
    ]


# --- one side of the comparison ---------------------------------------------------


@dataclass
class GraphSide:
    """One graph as the check reads it: its nodes and its edges, by node id.

    ``nodes`` maps each id, case-folded, to ``(id, kind, scope)``; ``scope`` is
    ``project`` for a node the project builds, ``package`` for one an installed
    package builds, ``external`` for a source. ``edges`` are
    ``(parent, child, kind)`` as the side wrote them; :func:`check` names their
    endpoints. ``unresolved`` holds what the side could not name at all.
    """

    origin: str
    nodes: dict[str, tuple[str, str, str]] = field(default_factory=dict)
    edges: list[tuple[str, str, str]] = field(default_factory=list)
    unresolved: list[dict[str, Any]] = field(default_factory=list)
    limits: list[str] = field(default_factory=list)
    out_of_scope: int = 0
    describe: dict[str, Any] = field(default_factory=dict)
    #: Ids, case-folded, of the project's nodes this side holds and does not
    #: build: a manifest's ``disabled`` section (``config(enabled=false)``, often
    #: through a var). A node the index lists and this side disables is reported
    #: with ``reason: disabled``, since that is the usual cause.
    disabled: set[str] = field(default_factory=set)
    #: Ephemeral nodes taken out of this side's graph by
    #: :func:`contract_ephemeral`, each edge through one replaced by the edges
    #: it stood for.
    contracted: list[str] = field(default_factory=list)

    def add_node(self, node_id: str, kind: str, scope: str = "project") -> None:
        self.nodes.setdefault(node_id.lower(), (node_id, kind, scope))

    def add_edge(self, parent: str, child: str, kind: str = "ref") -> None:
        self.edges.append((parent, child, kind))


def _snapshot_blocks(
    content: str,
) -> tuple[list[str], dict[tuple[int, str | None], set[str]]]:
    """The snapshots a SQL file builds, by block name in file order, and the
    block that holds each ``ref()`` and ``source()``, by the line and the
    case-folded name the index records for the call.

    A call before the first block counts as the first one's.
    """

    regions, masked = jinja_regions(content)
    # A raw block is text, so a declaration in one opens nothing.
    unraw = _RAW_OR_REGION.sub(
        lambda m: _blank_like(m.group(0)) if m.group(1) else m.group(0), masked
    )
    blocks = [
        (region.start, opening.group(1))
        for region in jinja_regions(unraw)[0]
        if region.kind == "statement"
        and (opening := _SNAPSHOT_BLOCK.match(region.body))
    ]
    names = [name for _start, name in blocks]
    held: dict[tuple[int, str | None], set[str]] = {}
    for region in regions:
        for call in region.calls:
            if not blocks or call.callee not in ("ref", "source"):
                continue
            parts = call.args[-1:] if call.callee == "ref" else call.args[-2:]
            read = [part.lower() for part in parts if part]
            complete = len(read) == (1 if call.callee == "ref" else 2)
            # The call's own offset: a lone `{{` in a raw block makes a region
            # that runs on into the next block.
            at = call.callee_span[0] if call.callee_span else region.start
            opened = [name for start, name in blocks if start < at]
            held.setdefault(
                (call.line, ".".join(read) if complete else None), set()
            ).add(opened[-1] if opened else names[0])
    return names, held


def from_index(index: ReferenceIndex, *, semantic: bool = True) -> GraphSide:
    """The graph the reference index states for this project's own nodes.

    Each model, seed and snapshot the project's files build is a node, a version
    by its label and a SQL snapshot by its block's name, one per block. Each
    ``ref()`` and ``source()`` those files make is an edge, a snapshot file's of
    the block that holds it: a ``ref()`` to a versioned model lands on the
    version the index resolved it to, never on the bare name.

    With ``semantic``, each of the project's semantic models and metrics is a
    node and each edge into one is an edge (#1711); without it (against a graph
    file, which holds none) those edges are counted out of scope.
    """

    view = index.view
    side = GraphSide(origin="index")
    kinds = index.project_node_kinds()
    versions = index.versions
    child_of_path: dict[str, str] = {}
    blocks_of_path: dict[str, dict[tuple[int, str | None], set[str]]] = {}
    for path, source in sorted(node_files(view).items()):
        stem = node_name(path)
        kind = kinds.get(stem, "model")
        node_id = stem
        if kind == "model":
            label = index.version_label_of_file(path)
            if label is None and mv.lookup(versions, stem) is not None:
                # A versioned model's unsuffixed file no version builds: dbt
                # reads it as no model at all.
                continue
            node_id = label or stem
        elif kind == "snapshot":
            names, blocks_of_path[path] = _snapshot_blocks(source.content)
            for name in names[1:]:
                side.add_node(name, kind)
            node_id = names[0] if names else stem
        side.add_node(node_id, kind)
        child_of_path[path] = node_id
    for stem, path in sorted(index.python_models().items()):
        node_id = index.version_label_of_file(path) or stem
        side.add_node(node_id, "model")
        child_of_path[path] = node_id

    def children_at(where: str, name: str | None) -> list[str]:
        """The nodes that read ``name`` at a ``path:line``: the file's own, or
        the snapshot blocks that hold the call. None for a test, an analysis, a
        macro or a YAML file, which are no node of the graph."""

        path, line = where.rsplit(":", 1)
        child = child_of_path.get(path)
        if child is None:
            return []
        call = (int(line), name.lower() if name else None)
        return sorted(blocks_of_path.get(path, {}).get(call, {child}))

    def children_of(reference: Reference) -> list[str]:
        if reference.form == "yaml_snapshot_relation":
            return [reference.owner] if reference.owner else []
        return children_at(f"{reference.path}:{reference.line}", reference.name)

    def parent_scope(name: str) -> tuple[str, str] | None:
        kind = index.node_kind(name)
        if kind is not None:
            return kind, "project"
        packaged = index.package_node_kind(name)
        if packaged is not None:
            return packaged[0], "package"
        for declared in ("model", "seed", "snapshot"):
            if any(
                reference.package is None
                for reference in index.declarations_of(name, (declared,))
            ):
                return declared, "project"
        # Nothing the index read declares it: no node, so the edge into it is
        # reported (`not_a_node`) rather than accepted.
        return None

    unread_sites = {
        where for sites in index.unread_version_pins().values() for where in sites
    }

    reads = [
        (read, child) for read in index.node_reads() for child in children_of(read)
    ]
    for reference, child in reads:
        if reference.form == "yaml_snapshot_relation":
            side.add_node(child, "snapshot")
        name = reference.name or ""
        if reference.kind == "source" or reference.form in (
            "source_call",
            "python_source",
        ):
            side.add_node(name, "source", "external")
            side.add_edge(name, child, "source")
            continue
        model = mv.lookup(versions, name)
        if model is not None:
            # The index resolved the version: a label, ``[]`` for a version the
            # model lacks, ``None`` for a pin it cannot read. Never the latest
            # by default here, which would hide an unreadable pin.
            labels = reference.versions
            if not labels:
                where = f"{reference.path}:{reference.line}"
                unread = (
                    labels is None
                    if reference.form == "yaml_snapshot_relation"
                    else where in unread_sites
                )
                if not unread:
                    side.unresolved.append(
                        {
                            "side": "index",
                            "parent": name,
                            "child": child,
                            "reason_code": "unknown_version",
                            "where": where,
                        }
                    )
                elif reference.form == "yaml_snapshot_relation":
                    side.unresolved.append(
                        {
                            "side": "index",
                            "parent": name,
                            "child": child,
                            "reason_code": "unread_version_pin",
                            "where": where,
                        }
                    )
                # A SQL or Python pin dex cannot read is listed below, once
                # per call site.
                continue
            for label in labels:
                side.add_edge(label, child, "ref")
            continue
        placed = parent_scope(name)
        if placed is not None:
            side.add_node(name, placed[0], placed[1])
        side.add_edge(name, child, "ref")
    if semantic:
        for node_id, node_kind, package in index.semantic_nodes():
            if package is None:
                side.add_node(node_id, node_kind)
    for parent, child, edge_kind, package in index.semantic_edges():
        if package is not None:
            continue
        if not semantic:
            side.out_of_scope += 1
            continue
        if parent.lower() not in side.nodes:
            parent_kind = index.graph_kind(parent)
            if parent_kind in SEMANTIC_KINDS:
                scope = "package" if index.graph_package(parent) else "project"
                side.add_node(parent, parent_kind, scope)
            else:
                placed = parent_scope(parent)
                if placed is not None:
                    side.add_node(parent, placed[0], placed[1])
        side.add_edge(parent, child, edge_kind)
    for base, sites in sorted(index.unread_version_pins().items()):
        for where in sites:
            side.unresolved.extend(
                {
                    "side": "index",
                    "parent": base,
                    "child": child,
                    "reason_code": "unread_version_pin",
                    "where": where,
                }
                for child in children_at(where, base)
            )
    for kind in ("model", "source"):
        for reference in index.indeterminate_for(kind):
            if reference.package is not None:
                continue
            for child in children_of(reference):
                if reference.form == "yaml_snapshot_relation":
                    side.add_node(child, "snapshot")
                side.unresolved.append(
                    {
                        "side": "index",
                        "parent": None,
                        "child": child,
                        "reason_code": "indeterminate_ref",
                        "where": f"{reference.path}:{reference.line}",
                    }
                )
    if semantic:
        for child, kind, name, site in index.undeclared_metric_inputs():
            if site.package is not None:
                continue
            side.unresolved.append(
                {
                    "side": "index",
                    "parent": name,
                    "child": child,
                    "reason_code": "undeclared_input",
                    "where": f"{site.path}:{site.line}",
                    "input_kind": kind,
                }
            )
        for reference in index.indeterminate_for("metric"):
            if reference.package is not None or not reference.owner:
                continue
            side.unresolved.append(
                {
                    "side": "index",
                    "parent": None,
                    "child": reference.owner,
                    "reason_code": "unread_metric_type",
                    "where": f"{reference.path}:{reference.line}",
                }
            )
    side.limits.extend(index.python_unread)
    side.limits.extend(
        limit
        for limit in index.limits
        if limit.startswith(("packages are declared", "package '", "dbt_project.yml"))
    )
    side.describe = {"kind": "index", "project_dir": str(view.root)}
    return side


@dataclass
class _ManifestNode:
    id: str
    kind: str
    package: str
    parents: list[str] = field(default_factory=list)


def _manifest_nodes(
    manifest: Mapping[str, Any], *, semantic: bool = False
) -> dict[str, _ManifestNode]:
    """unique id -> the node and its parents, by node id, for every enabled
    model, seed, snapshot and source the manifest holds, and with ``semantic``
    every semantic model and metric (#1711)."""

    kinds = (*NODE_KINDS, *SEMANTIC_KINDS) if semantic else NODE_KINDS
    sections = ("nodes", "sources", "semantic_models", "metrics")
    raw: dict[str, Mapping[str, Any]] = {}
    for section in sections if semantic else sections[:2]:
        block = manifest.get(section)
        if isinstance(block, Mapping):
            raw.update(
                (str(uid), node)
                for uid, node in block.items()
                if isinstance(node, Mapping)
            )
    found: dict[str, _ManifestNode] = {}
    for unique_id, node in raw.items():
        kind = node.get("resource_type")
        if kind not in kinds:
            continue
        config = node.get("config")
        if isinstance(config, Mapping) and config.get("enabled") is False:
            continue
        if kind == "source":
            node_id = f"{node.get('source_name')}.{node.get('name')}"
        elif kind in SEMANTIC_KINDS:
            node_id = semantic_id(str(kind), str(node.get("name")))
        else:
            node_id = manifest_node_label(unique_id, dict(node))
        found[unique_id] = _ManifestNode(
            id=node_id, kind=str(kind), package=str(node.get("package_name") or "")
        )
    for unique_id, entry in found.items():
        depends = raw[unique_id].get("depends_on")
        parents = depends.get("nodes") if isinstance(depends, Mapping) else None
        for parent_id in parents or ():
            parent = found.get(str(parent_id))
            if parent is not None and parent.id not in entry.parents:
                entry.parents.append(parent.id)
    return found


def from_manifest(
    manifest: Mapping[str, Any],
    project: str | None = None,
    *,
    semantic: bool = True,
) -> GraphSide:
    """The graph a dbt manifest's ``depends_on`` states, for the nodes of
    ``project`` (the manifest's own ``metadata.project_name`` by default). Each
    other package's nodes are parents only; their own edges are out of scope.
    ``semantic`` reads the semantic models and metrics too (#1711)."""

    metadata = manifest.get("metadata")
    root = project or (
        metadata.get("project_name") if isinstance(metadata, Mapping) else None
    )
    side = GraphSide(origin="manifest")
    nodes = _manifest_nodes(manifest, semantic=semantic)
    for entry in nodes.values():
        if entry.kind == "source":
            scope = "external"
        elif root is None or entry.package == root:
            scope = "project"
        else:
            scope = "package"
        side.add_node(entry.id, entry.kind, scope)
    for entry in nodes.values():
        if entry.kind == "source":
            continue
        if side.nodes[entry.id.lower()][2] != "project":
            side.out_of_scope += len(entry.parents)
            continue
        for parent in entry.parents:
            parent_kind = side.nodes[parent.lower()][1]
            side.add_edge(parent, entry.id, _edge_kind(parent_kind, entry.kind))
    disabled = manifest.get("disabled")
    for unique_id, versions in (
        disabled.items() if isinstance(disabled, Mapping) else ()
    ):
        for node in versions if isinstance(versions, list) else ():
            kind = node.get("resource_type") if isinstance(node, Mapping) else None
            if kind not in (COMPARED_KINDS if semantic else BUILT_KINDS):
                continue
            if root is not None and node.get("package_name") != root:
                continue
            node_id = (
                semantic_id(str(kind), str(node.get("name")))
                if kind in SEMANTIC_KINDS
                else manifest_node_label(str(unique_id), dict(node))
            )
            side.disabled.add(node_id.lower())
    if root is None:
        side.limits.append(
            "the manifest names no project, so every package's nodes were compared "
            "as the project's"
        )
    generated = metadata.get("generated_at") if isinstance(metadata, Mapping) else None
    side.describe = {"kind": "manifest", "generated_at": generated, "project": root}
    return side


def _edge_kind(parent_kind: str, child_kind: str) -> str:
    """An edge's kind as ``explore lineage`` names a manifest's."""

    if child_kind == "metric":
        return "metric_input"
    if child_kind == "semantic_model":
        return "semantic_model"
    return "source" if parent_kind == "source" else "ref"


_NODE_PREFIXES = {"model.", "seed.", "snapshot.", "source."}


def from_graph_file(graph: GraphFile, ids: NodeIds) -> GraphSide:
    """The graph a graph file states. Each id is translated through
    :mod:`.node_ids`: a model may be written as its label, its manifest unique id,
    its file stem or its warehouse relation; a seed, snapshot or source as its
    name or its unique id. A versioned model's bare name stays as written, and
    is reported."""

    side = GraphSide(origin="graph_file")
    translated: dict[str, str] = {}
    kinds = {node.id.lower(): node.kind for node in graph.nodes}

    def name_of(text: str, kind: str | None) -> str:
        if text in translated:
            return translated[text]
        out = text
        prefix = text.split(".", 1)[0] + "."
        if kind == "source" or (kind is None and prefix == "source."):
            parts = text.split(".")
            if prefix == "source." and len(parts) >= 4:
                out = ".".join(parts[2:])
        elif kind in ("seed", "snapshot") and prefix in _NODE_PREFIXES:
            out = manifest_node_label(text)
        else:
            found = ids.resolve(text)
            if found.label is not None:
                out = found.label
            elif prefix in _NODE_PREFIXES and len(text.split(".")) >= 3:
                out = manifest_node_label(text)
        translated[text] = out
        return out

    for node in graph.nodes:
        node_id = name_of(node.id, node.kind)
        scope = "external" if node.kind == "source" else "project"
        side.add_node(node_id, node.kind, scope)
    for node in graph.nodes:
        child = name_of(node.id, node.kind)
        for parent in node.depends_on:
            parent_kind = kinds.get(parent.lower())
            parent_id = name_of(parent, parent_kind)
            side.add_edge(
                parent_id, child, "source" if parent_kind == "source" else "ref"
            )
    side.describe = {
        "kind": "graph_file",
        "writer": graph.writer,
        "generated_at": graph.generated_at,
        "project": graph.project,
    }
    return side


# --- ephemeral models -------------------------------------------------------------

_EPHEMERAL_CONFIG = re.compile(
    r"config\s*\([^)]*materialized\s*=\s*['\"]ephemeral['\"]", re.IGNORECASE
)


def ephemeral_nodes(
    index: ReferenceIndex, manifest: Mapping[str, Any] | None = None
) -> tuple[set[str], list[str]]:
    """The project's ephemeral models, case-folded, and any limit on knowing them.

    The manifest says exactly (``config.materialized``). Without one, only a
    model's own ``config(materialized='ephemeral')`` is read, so a folder-level
    ``+materialized`` in ``dbt_project.yml`` is a stated limit.
    """

    if manifest is not None:
        nodes = manifest.get("nodes")
        found = {
            manifest_node_label(str(uid), dict(node)).lower()
            for uid, node in (nodes.items() if isinstance(nodes, Mapping) else ())
            if isinstance(node, Mapping)
            and node.get("resource_type") == "model"
            and isinstance(node.get("config"), Mapping)
            and node["config"].get("materialized") == "ephemeral"
        }
        return found, []
    found = set()
    for path, source in node_files(index.view).items():
        if _EPHEMERAL_CONFIG.search(source.content):
            label = index.version_label_of_file(path) or node_name(path)
            found.add(label.lower())
    return found, [
        "no manifest was read, so an ephemeral model is known only by its own "
        "config(materialized='ephemeral'); one made ephemeral in dbt_project.yml "
        "is compared as a node"
    ]


def contract_ephemeral(
    side: GraphSide, ephemeral: Iterable[str], keep: set[str]
) -> None:
    """Take each ephemeral model out of ``side``'s graph, joining its parents to
    its children, unless ``keep`` (case-folded ids the other side lists) holds it.

    dbt inlines an ephemeral model into each model that reads it, so it builds
    nothing and an orchestrator schedules nothing for it: dagster-dbt's asset
    graph has no node for one and draws the edge straight through. The manifest
    keeps the node, so the check contracts only where the other graph lacks it.
    """

    for key in sorted(set(ephemeral) - keep):
        entry = side.nodes.get(key)
        if entry is None or entry[2] != "project":
            continue
        # Deduplicated: a split and rejoin through ephemeral models would
        # otherwise double the copies of an edge at every stage.
        parents = list(
            dict.fromkeys((p, k) for p, c, k in side.edges if c.lower() == key)
        )
        children = list(dict.fromkeys(c for p, c, _k in side.edges if p.lower() == key))
        kept = [
            (p, c, k) for p, c, k in side.edges if key not in (p.lower(), c.lower())
        ]
        present = {(p.lower(), c.lower()) for p, c, _k in kept}
        for parent, kind in parents:
            for child in children:
                pair = (parent.lower(), child.lower())
                if pair[0] != pair[1] and pair not in present:
                    present.add(pair)
                    kept.append((parent, child, kind))
        side.edges = kept
        for row in side.unresolved:
            if str(row.get("child") or "").lower() == key:
                row["through"] = entry[0]
        del side.nodes[key]
        side.contracted.append(entry[0])


# --- the comparison ---------------------------------------------------------------


@dataclass
class GraphCheck:
    """What :func:`check` found: each edge on one side only, each node one side
    lists and the other does not, and each edge an endpoint of which names no
    node. ``agrees`` only when all three are empty."""

    shared: int
    index_edges: int
    graph_edges: int
    only_in_index: list[dict[str, str]]
    only_in_graph: list[dict[str, str]]
    nodes_only_in_index: list[dict[str, str]]
    nodes_only_in_graph: list[dict[str, str]]
    unresolved: list[dict[str, Any]]
    out_of_scope: int
    limits: list[str]
    contracted: list[str] = field(default_factory=list)
    #: Nodes both sides build under one id and call different kinds (a seed on
    #: one side, a model on the other).
    kind_differs: list[dict[str, str]] = field(default_factory=list)
    #: What the other graph was (``describe`` of its side).
    against: dict[str, Any] = field(default_factory=dict)

    @property
    def agrees(self) -> bool:
        return not (
            self.only_in_index
            or self.only_in_graph
            or self.nodes_only_in_index
            or self.nodes_only_in_graph
            or self.unresolved
            or self.kind_differs
        )

    def counts(self) -> dict[str, int]:
        return {
            "index_edges": self.index_edges,
            "graph_edges": self.graph_edges,
            "shared": self.shared,
            "only_in_index": len(self.only_in_index),
            "only_in_graph": len(self.only_in_graph),
            "nodes_only_in_index": len(self.nodes_only_in_index),
            "nodes_only_in_graph": len(self.nodes_only_in_graph),
            "unresolved": len(self.unresolved),
            "kind_differs": len(self.kind_differs),
            "out_of_scope": self.out_of_scope,
        }


def _name_endpoint(
    name: str, side: GraphSide, ids: NodeIds
) -> tuple[tuple[str, str, str] | None, str | None]:
    """The node an edge endpoint names on ``side``, or why it names none."""

    entry = side.nodes.get(name.lower())
    if entry is not None and entry[1] == "source" and "." not in entry[0]:
        return None, "source_id_form"
    if entry is not None and entry[1] != "model":
        # A seed, snapshot or source is never a version: `raw.vendors` is no
        # version `endors` of a model `raw`.
        return entry, None
    found = ids.label(name)
    if found.reason in ("bare_name", "unknown_version"):
        return None, found.reason
    if entry is None:
        return None, "not_a_node"
    return entry, None


def _side_edges(
    side: GraphSide, ids: NodeIds, scope_out: set[str]
) -> tuple[dict[tuple[str, str], dict[str, str]], list[dict[str, Any]], int]:
    edges: dict[tuple[str, str], dict[str, str]] = {}
    unresolved = list(side.unresolved)
    skipped = side.out_of_scope
    for parent, child, kind in side.edges:
        parent_entry, parent_reason = _name_endpoint(parent, side, ids)
        child_entry, child_reason = _name_endpoint(child, side, ids)
        if parent_entry is None or child_entry is None:
            unresolved.append(
                {
                    "side": side.origin,
                    "parent": parent,
                    "child": child,
                    "endpoint": "parent" if parent_entry is None else "child",
                    "reason_code": parent_reason or child_reason,
                }
            )
            continue
        if child_entry[2] != "project" or child_entry[0].lower() in scope_out:
            skipped += 1
            continue
        key = (parent_entry[0].lower(), child_entry[0].lower())
        edges.setdefault(
            key, {"parent": parent_entry[0], "child": child_entry[0], "kind": kind}
        )
    return edges, unresolved, skipped


def _built(side: GraphSide) -> dict[str, tuple[str, str, str]]:
    """The project's nodes a side lists, of every kind both sides compare: what
    dbt builds, and the semantic models and metrics (on a graph file, none)."""

    return {
        key: entry
        for key, entry in side.nodes.items()
        if entry[1] in COMPARED_KINDS and entry[2] == "project"
    }


def check(index: GraphSide, graph: GraphSide, ids: NodeIds) -> GraphCheck:
    """Compare the index's graph with ``graph`` (the manifest's, or a graph
    file's), edge for edge. Identifiers and counts only; no connection."""

    index_built = _built(index)
    graph_built = _built(graph)
    # A node one side builds as the project's and the other knows as a package's
    # (an orchestrator lists every asset, a package's models included) is out of
    # scope on both, so it is not reported as missing.
    packaged = {
        key
        for side in (index, graph)
        for key, entry in side.nodes.items()
        if entry[2] == "package"
    }
    scope_out = {
        key for key in packaged if not (key in index_built and key in graph_built)
    }
    index_edges, index_unresolved, index_skipped = _side_edges(index, ids, scope_out)
    graph_edges, graph_unresolved, graph_skipped = _side_edges(graph, ids, scope_out)

    # A child whose reads one side could not name: an edge only the other side
    # holds into it is most likely the read that side could not resolve.
    unread_children = {
        "index": {
            str(row["child"]).lower() for row in index_unresolved if row.get("child")
        },
        "graph": {
            str(row["child"]).lower() for row in graph_unresolved if row.get("child")
        },
    }

    def listed(
        keys: Iterable[tuple[str, str]],
        edges: Mapping[Any, dict[str, str]],
        other: GraphSide,
        other_name: str,
    ):
        rows = []
        for key in sorted(keys):
            row = dict(edges[key])
            if key[1] in other.disabled:
                row["reason"] = "child_disabled"
            elif key[1] in unread_children[other_name]:
                row["reason"] = f"child_unresolved_in_{other_name}"
            rows.append(row)
        return rows

    def node_rows(
        keys: Iterable[str], nodes: Mapping[str, tuple[str, str, str]], other: GraphSide
    ):
        return [
            {"id": nodes[key][0], "kind": nodes[key][1]}
            | ({"reason": "disabled"} if key in other.disabled else {})
            for key in sorted(keys)
            if key not in scope_out
        ]

    return GraphCheck(
        shared=len(index_edges.keys() & graph_edges.keys()),
        index_edges=len(index_edges),
        graph_edges=len(graph_edges),
        only_in_index=listed(
            index_edges.keys() - graph_edges.keys(), index_edges, graph, "graph"
        ),
        only_in_graph=listed(
            graph_edges.keys() - index_edges.keys(), graph_edges, index, "index"
        ),
        nodes_only_in_index=node_rows(
            index_built.keys() - graph_built.keys(), index_built, graph
        ),
        nodes_only_in_graph=node_rows(
            graph_built.keys() - index_built.keys(), graph_built, index
        ),
        unresolved=index_unresolved + graph_unresolved,
        out_of_scope=index_skipped + graph_skipped,
        limits=list(dict.fromkeys(index.limits + graph.limits)),
        contracted=sorted(index.contracted + graph.contracted, key=str.lower),
        kind_differs=[
            {
                "id": index_built[key][0],
                "index_kind": index_built[key][1],
                "graph_kind": graph_built[key][1],
            }
            for key in sorted(index_built.keys() & graph_built.keys())
            if index_built[key][1] != graph_built[key][1]
        ],
    )


# --- the command ------------------------------------------------------------------


class GraphCheckResult(Result):
    """``transform graph-check``: the verdict and counts first, then each
    disagreement, so a cut-off read still says whether the graphs agree."""

    status: str = "agree"
    against: dict[str, Any] = Field(default_factory=dict)
    counts: dict[str, int] = Field(default_factory=dict)
    disagreements: list[dict[str, str]] = Field(default_factory=list)
    nodes: dict[str, list[dict[str, str]]] = Field(default_factory=dict)
    unresolved: list[dict[str, Any]] = Field(default_factory=list)
    limits: list[str] = Field(default_factory=list)
    contracted: list[str] = Field(default_factory=list)
    elided: dict[str, int] = Field(default_factory=dict)

    always_reports_notes: ClassVar[bool] = True

    def data(self) -> dict[str, Any]:
        return {
            "status": self.status,
            "against": self.against,
            "counts": self.counts,
            "disagreements": self.disagreements,
            "nodes": self.nodes,
            "unresolved": self.unresolved,
            "contracted": self.contracted,
            "limits": self.limits,
            "elided": self.elided,
        }


def _capped(rows: list[Any], full: bool) -> tuple[list[Any], int]:
    if full or len(rows) <= _CAP:
        return rows, 0
    return rows[:_CAP], len(rows) - _CAP


def result_of(
    found: GraphCheck, against: dict[str, Any], *, full: bool = False
) -> GraphCheckResult:
    """The command's result for one comparison: each disagreement with its code
    (``only_in_index`` or ``only_in_graph``), capped at 100 per list unless
    ``full``, every cut counted under ``elided`` and in ``notes``."""

    disagreements = [
        {"code": "only_in_index", **row} for row in found.only_in_index
    ] + [{"code": "only_in_graph", **row} for row in found.only_in_graph]
    disagreements, cut_edges = _capped(disagreements, full)
    in_index, cut_index = _capped(found.nodes_only_in_index, full)
    in_graph, cut_graph = _capped(found.nodes_only_in_graph, full)
    unresolved, cut_unresolved = _capped(found.unresolved, full)
    kinds, cut_kinds = _capped(found.kind_differs, full)
    elided = {
        "disagreements": cut_edges,
        "nodes_only_in_index": cut_index,
        "nodes_only_in_graph": cut_graph,
        "unresolved": cut_unresolved,
        "kind_differs": cut_kinds,
    }
    notes = [
        f"{count} {name.replace('_', ' ')} not shown; --full lists them"
        for name, count in elided.items()
        if count
    ]
    return GraphCheckResult(
        status="agree" if found.agrees else "disagree",
        against=against,
        counts=found.counts(),
        disagreements=disagreements,
        nodes={
            "only_in_index": in_index,
            "only_in_graph": in_graph,
            "kind_differs": kinds,
        },
        unresolved=unresolved,
        limits=found.limits,
        contracted=found.contracted,
        elided=elided,
        notes=notes,
    )


def _read_manifest(project_dir: Path) -> tuple[dict[str, Any], Path]:
    from .dbt_project import manifest_file

    path = manifest_file(project_dir)
    if not path.is_file():
        raise PrerequisiteError(
            "transform graph-check compares the index with the graph dbt runs, and "
            "found no manifest: run `dbt parse` (or `dex transform build`) so "
            "`manifest.json` exists, or pass --graph-file. The check never parses "
            "the project itself, so it stays free and connectionless"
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
    return manifest, path


def _optional_manifest(project_dir: Path) -> dict[str, Any] | None:
    """The manifest on disk where it is readable; ``None`` where it is missing
    or corrupt, since a graph-file comparison only borrows names from it."""

    try:
        return _read_manifest(project_dir)[0]
    except PrerequisiteError:
        return None


def compare_project(
    view: DbtProjectView,
    *,
    manifest: Mapping[str, Any] | None = None,
    graph: GraphFile | None = None,
    manifest_current: bool = True,
) -> GraphCheck:
    """The check over one loaded project, with no engine: the index of ``view``
    against ``graph`` where one is given, else against ``manifest``. The entry
    point for a caller that holds a project, such as a plan validating the tree
    it would leave (#1724).

    The index is built as :class:`~.references.ReferenceIndex` builds it from a
    view: from ``view.files``, plus the Python models under the model paths on
    disk when the view carries no ``.py`` file, plus the installed packages under
    ``view.root``. A caller checking a throwaway copy should therefore build the
    view from that copy.

    With a graph file, ``manifest`` (the compile of the same tree, where there is
    one) still names the models: where each builds, so the file may name a model
    by its relation, and which are ephemeral, disabled or a package's. Each
    ephemeral model the file does not list is contracted out of the index's
    graph, since an orchestrator schedules nothing for a model dbt inlines.
    ``manifest_current=False`` (a project file changed after the manifest) keeps
    the manifest for translating relations only: ephemeral models are then read
    from the files, and nothing is called disabled or a package's on its word.
    """

    from .references import ReferenceIndex

    index = ReferenceIndex(view)
    files = {path: source.content for path, source in view.files.items()}
    ids = NodeIds.from_files(files, view.model_paths, package=view.project_name)
    if manifest is not None:
        ids = ids.merge(NodeIds.from_manifest(manifest))
    index_side = from_index(index, semantic=graph is None)
    limits: list[str] = []
    if graph is None and manifest is not None:
        other = from_manifest(manifest, view.project_name)
    elif graph is not None:
        if graph.project and graph.project != view.project_name:
            raise RequestError(
                f"the graph file is for project '{graph.project}', and this project "
                f"is '{view.project_name}'"
            )
        other = from_graph_file(graph, ids)
        trusted = manifest if manifest_current else None
        if trusted is not None:
            compiled = from_manifest(trusted, view.project_name)
            other.disabled = compiled.disabled
            # A graph file has no packages; the manifest says which of its nodes
            # a package builds (an orchestrator lists them as assets too), even
            # where the installed package's files are not there to index.
            for key, (_node_id, kind, scope) in compiled.nodes.items():
                if scope == "package" and key in other.nodes:
                    other.nodes[key] = (other.nodes[key][0], kind, scope)
        ephemeral, limits = ephemeral_nodes(index, trusted)
        contract_ephemeral(index_side, ephemeral, keep=set(other.nodes))
    else:
        raise RequestError("compare_project needs a manifest or a graph file")
    found = check(index_side, other, ids)
    found.limits = list(dict.fromkeys(found.limits + limits))
    found.against = other.describe
    return found


def run(
    engine: DexEngine, graph_file: str | None = None, *, full: bool = False
) -> GraphCheckResult:
    """Compare the reference index with the graph that runs: the manifest on
    disk, or ``graph_file``. Repo-only and free on every connector."""

    from .dbt_project import load as load_project
    from .explore.lineage import _newer_files

    project_dir = Path(engine.project_dir())
    # The source files only: the manifest is read below, and in graph-file mode
    # a corrupt one must not refuse a comparison that does not rest on it.
    view = load_project(project_dir, read_manifest=False)
    limits: list[str] = []
    graph: GraphFile | None = None
    manifest: dict[str, Any] | None
    current = True
    stale = (
        "{n} project file(s) changed after the manifest was written, so the "
        "manifest may not be the graph that runs next: run `dbt parse`"
    )
    if graph_file is None:
        manifest, path = _read_manifest(project_dir)
        newer = _newer_files(project_dir, path)
        if newer:
            limits.append(stale.format(n=newer))
    else:
        path = Path(graph_file)
        try:
            text = path.read_text(encoding="utf-8")
        except (OSError, UnicodeDecodeError) as exc:
            raise RequestError(
                f"the graph file could not be read ({type(exc).__name__}): {graph_file}"
            ) from exc
        try:
            graph = loads(text)
        except GraphFileError as exc:
            raise RequestError(f"the graph file is not one dex reads: {exc}") from exc
        manifest = _optional_manifest(project_dir)
        if manifest is not None:
            from .dbt_project import manifest_file

            newer = _newer_files(project_dir, manifest_file(project_dir))
            if newer:
                current = False
                limits.append(
                    stale.format(n=newer)
                    + "; it was used to translate relations only, not to say which "
                    "models are ephemeral, disabled or a package's"
                )
    found = compare_project(
        view, manifest=manifest, graph=graph, manifest_current=current
    )
    found.limits = list(dict.fromkeys(found.limits + limits))
    return result_of(found, {**found.against, "path": str(path)}, full=full)


def cmd_graph_check(args: argparse.Namespace, engine: DexEngine) -> env.Envelope:
    result = engine.graph_check(
        getattr(args, "graph_file", None), full=getattr(args, "full", False)
    )
    hints = (
        {
            "next": "each disagreement names an edge one graph has and the other "
            "lacks: run `dbt parse` if the manifest is stale, else read the ref() "
            "at the edge's child"
        }
        if result.status == "disagree"
        else None
    )
    return to_envelope(result, hints=hints)
