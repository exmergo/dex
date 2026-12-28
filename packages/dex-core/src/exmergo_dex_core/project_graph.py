"""The project graph a format supplies, and the one walk over it (#1713).

A project is a graph of nodes and the edges between them: a source read by a
model, a model read by another, a semantic model on a model, a metric on its
inputs. dbt's format reads it from its files (:class:`~.references.ReferenceIndex`
scans them); a format with no files, such as one defined by an orchestrator's
asset graph, supplies its nodes and edges directly. Either way the commands that
ask "what is above or below this node" read a :class:`ProjectGraph`, through
:class:`~.adapters.project.GraphProject`.

**Node ids** follow #1710: a model by its label (``<name>`` or ``<name>.v<N>``),
a seed or snapshot by its name, a source as ``source_name.table``, a semantic
model or metric as ``semantic_model:<name>`` or ``metric:<name>``.

**The walk** (#1712) is linear in nodes plus edges, over adjacency built once.
Each answer is a :class:`Lineage`, which says whether an edge the format could
not read (an :class:`UnreadEdge`) could change it.

Pure: no I/O, no dbt, nothing to import beyond the standard library.
"""

from __future__ import annotations

from collections import defaultdict, deque
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass

#: The kinds of node the project graph holds (#1711), in the order dbt builds
#: and reads them: a source is read by models, which semantic models read, which
#: metrics read.
GRAPH_KINDS = ("source", "seed", "snapshot", "model", "semantic_model", "metric")

#: The kinds dbt builds into the warehouse. A caller asking about the models a
#: change reaches walks with these, since a source is never built and a semantic
#: model or metric builds no relation.
BUILT_KINDS = ("model", "seed", "snapshot")

COMPLETE = "complete"
INCOMPLETE = "incomplete"


@dataclass(frozen=True)
class GraphEdge:
    """``child`` reads ``parent``; ``kind`` names how (``ref``, ``source``,
    ``semantic_model``, ``metric_input``), as ``explore lineage`` names a
    manifest's edges."""

    parent: str
    child: str
    kind: str = "ref"


@dataclass(frozen=True)
class UnreadEdge:
    """An edge into ``node`` the format could not read: a parent it cannot name.

    ``path`` and ``line`` say where it is written and ``form`` how (a
    ``ref_call`` dex could not resolve, a ``version_pin`` written as an
    expression). ``kind`` is what the unnamed parent could be. ``among`` bounds
    it where the format knows that much (a pinned version is one of its model's
    versions); ``None`` means any node. ``note`` is set where the edge is a
    limit rather than a reference, and is the sentence a walk reports for it.
    """

    node: str
    path: str
    line: int = 1
    form: str = "ref_call"
    kind: str = "model"
    among: frozenset[str] | None = None
    note: str | None = None


@dataclass(frozen=True)
class Lineage:
    """What one walk of the graph reached, and whether that is all of it.

    ``nodes`` never holds the node the walk started from. ``completeness`` is
    :data:`COMPLETE` unless an edge the format could not read could add a node:
    each such reference is in ``indeterminate`` (a ``ref(var('x'))``, with its
    path and line), and each other limit (a version pinned by an expression, a
    model whose reads were not read) is a sentence in ``limits``. An unread edge
    that could only add a node already reached is not one, so it does not make
    the answer incomplete.
    """

    nodes: frozenset[str]
    completeness: str = COMPLETE
    indeterminate: tuple[UnreadEdge, ...] = ()
    limits: tuple[str, ...] = ()


class ProjectGraph:
    """A project's nodes and edges, and the walk over them.

    ``nodes`` maps each node id to its kind, one of :data:`GRAPH_KINDS`, or
    ``None`` where the format read no definition of it (a node only an edge
    names). An edge endpoint missing from ``nodes`` is added with kind ``None``.
    ``aliases`` maps a name that is no node to the nodes a walk from it starts
    at: a version's file stem to its label, a versioned model's bare name to
    every version (as ``--select`` reads it). Looked up as written, then
    case-insensitively.
    """

    def __init__(
        self,
        nodes: Mapping[str, str | None],
        edges: Iterable[GraphEdge],
        *,
        unread: Iterable[UnreadEdge] = (),
        aliases: Mapping[str, Sequence[str]] | None = None,
    ) -> None:
        self._kinds: dict[str, str | None] = dict(nodes)
        self._edges = tuple(edges)
        self._unread = tuple(unread)
        self._aliases = {name: tuple(ids) for name, ids in (aliases or {}).items()}
        self._aliases_lower = {name.lower(): ids for name, ids in self._aliases.items()}
        parents: dict[str, set[str]] = defaultdict(set)
        children: dict[str, set[str]] = defaultdict(set)
        for edge in self._edges:
            if edge.parent == edge.child:
                continue
            parents[edge.child].add(edge.parent)
            children[edge.parent].add(edge.child)
            self._kinds.setdefault(edge.parent, None)
            self._kinds.setdefault(edge.child, None)
        self._parents = dict(parents)
        self._children = dict(children)

    # --- what the graph holds ---------------------------------------------

    @property
    def nodes(self) -> dict[str, str | None]:
        """Each node id and its kind (``None`` where no definition was read)."""

        return dict(self._kinds)

    @property
    def edges(self) -> tuple[GraphEdge, ...]:
        return self._edges

    @property
    def unread(self) -> tuple[UnreadEdge, ...]:
        return self._unread

    def kind_of(self, node: str) -> str | None:
        return self._kinds.get(node)

    # --- the walk -----------------------------------------------------------

    def above(
        self,
        node: str,
        *,
        depth: int | None = None,
        kinds: tuple[str, ...] | None = None,
    ) -> Lineage:
        """Everything ``node`` reads, transitively. ``depth`` stops after that
        many edges (``1`` is what ``node`` reads directly); ``kinds`` narrows
        what is returned, never what the walk crosses."""

        return self._walk(node, up=True, depth=depth, kinds=kinds)

    def below(
        self,
        node: str,
        *,
        depth: int | None = None,
        kinds: tuple[str, ...] | None = None,
    ) -> Lineage:
        """Everything that reads ``node``, transitively. The other direction
        from :meth:`above`, read the same way."""

        return self._walk(node, up=False, depth=depth, kinds=kinds)

    def _starts(self, node: str) -> tuple[str, ...]:
        if node in self._kinds:
            return (node,)
        found = self._aliases.get(node)
        if found is None:
            found = self._aliases_lower.get(node.lower())
        return found if found is not None else (node,)

    def _walk(
        self,
        node: str,
        *,
        up: bool,
        depth: int | None,
        kinds: tuple[str, ...] | None,
    ) -> Lineage:
        step = self._parents if up else self._children
        starts = self._starts(node)
        distance = dict.fromkeys(starts, 0)
        pending = deque(starts)
        while pending:
            current = pending.popleft()
            if depth is not None and distance[current] >= depth:
                continue
            for neighbour in step.get(current, ()):
                if neighbour not in distance:
                    distance[neighbour] = distance[current] + 1
                    pending.append(neighbour)
        reached = set(distance) - set(starts)

        def hides(edge: UnreadEdge) -> bool:
            """Whether ``edge`` could add a node to this answer. Going up, only
            what a walked node reads can, and only where the walk would have
            gone on from it. Going down, a node not already reached may read
            one that was; with a depth, so may a reached node further than one
            edge away, through a shorter path. A parent bounded by ``among``
            matters going down only where the walk reached one of them."""

            where = edge.node
            if up:
                return where in distance and (depth is None or distance[where] < depth)
            if edge.among is not None and not any(n in distance for n in edge.among):
                return False
            return where not in distance or (depth is not None and distance[where] > 1)

        found = [edge for edge in self._unread if hides(edge)]
        return Lineage(
            nodes=frozenset(self._of_kinds(reached, kinds)),
            completeness=INCOMPLETE if found else COMPLETE,
            indeterminate=tuple(edge for edge in found if edge.note is None),
            limits=tuple(edge.note for edge in found if edge.note is not None),
        )

    def _of_kinds(self, nodes: set[str], kinds: tuple[str, ...] | None) -> set[str]:
        """``nodes`` narrowed to those of ``kinds``. A node of no known kind
        counts as one dbt builds, so asking for :data:`BUILT_KINDS` drops only
        sources, semantic models and metrics."""

        if kinds is None:
            return nodes
        wanted = set(kinds)
        built = bool(wanted & set(BUILT_KINDS))
        out = set()
        for node in nodes:
            kind = self._kinds.get(node)
            if kind in wanted if kind is not None else built:
                out.add(node)
        return out
