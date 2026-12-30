"""What ``explore lineage --columns`` and ``--column`` add to the graph.

:mod:`.column_lineage` reads one model's SQL. This lays what it read on the
manifest's edges, for every node drawn or for the path of one column, and lists
what it could not trace. Like it, imported only past the dialect gate.
"""

from __future__ import annotations

from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

from . import lineage_select as select_mod
from .column_lineage import READS, ModelColumns, Read, Tracer, UntracedError

if TYPE_CHECKING:
    from .lineage import LineageGraph

#: The edges a column can cross. A semantic model or a metric names measures and
#: metrics, whose expressions are not compiled SQL.
COLUMN_EDGES = frozenset({"ref", "source"})
READ_KINDS = frozenset({"model", "snapshot"})
_NO_COLUMNS = frozenset({"semantic_model", "metric"})

Edge = tuple[str, str]
Problem = tuple[str, str | None, str, str]


@dataclass
class ColumnView:
    """Column detail for a set of nodes, by the tracer's own column keys."""

    tracer: Tracer
    nodes: set[str] = field(default_factory=set)
    #: With ``path``, the only edges the view draws; else every one between its nodes.
    path: bool = False
    edges: set[Edge] = field(default_factory=set)
    values: dict[Edge, dict[tuple[str, str], None]] = field(default_factory=dict)
    rows: dict[Edge, set[str]] = field(default_factory=dict)
    other: dict[Edge, set[str]] = field(default_factory=dict)
    problems: dict[Problem, None] = field(default_factory=dict)

    def draws(self, edge: Edge) -> bool:
        return not self.path or edge in self.edges

    def add_problems(self, uid: str, model: ModelColumns) -> None:
        for column, reads, code in model.problems():
            self.problems[(uid, column, reads, code)] = None

    def edge(self, edge: Edge, cap: int | None) -> tuple[dict[str, Any], int]:
        """One edge's column fields, and how many names the cap left out.

        ``None`` for each where the child's SQL could not be read, so that nothing
        read is never shown as no column read.
        """

        names = ("columns", "row_columns", "other_columns")
        parent, child = edge
        model = self.tracer.models.get(child)
        if model is None or model.reason:
            return dict.fromkeys(names), 0
        spell = self.tracer.spelled
        pairs = [
            {"from": spell(parent, source), "to": spell(child, output)}
            for source, output in self.values.get(edge, {})
        ]
        named = [
            sorted(spell(parent, key) for key in held.get(edge, ()))
            for held in (self.rows, self.other)
        ]
        lists: list[list[Any]] = [pairs, *named]
        cut = 0 if cap is None else sum(max(0, len(held) - cap) for held in lists)
        shown = [held if cap is None else held[:cap] for held in lists]
        return dict(zip(names, shown, strict=True)), cut

    def node(self, uid: str, cap: int | None) -> dict[str, Any] | None:
        model = self.tracer.models.get(uid)
        if model is None:
            return None
        bare = [model.outputs[key] for key, reads in model.values.items() if not reads]
        return {
            "status": model.status,
            "output_count": len(model.outputs),
            "no_input": {"count": len(bare), "items": bare[:cap]},
        }

    def indeterminate(self) -> list[dict[str, Any]]:
        rank = {reads: at for at, reads in enumerate(READS)}
        found = sorted(
            self.problems, key=lambda p: (p[0], rank[p[2]], p[1] or "", p[3])
        )
        return [
            {
                "node": uid,
                "column": self.tracer.spelled(uid, column) if column else None,
                "reads": reads,
                "reason_code": code,
            }
            for uid, column, reads, code in found
        ]


def whole(tracer: Tracer, graph: LineageGraph, nodes: Iterable[str]) -> ColumnView:
    """The column detail of every edge between ``nodes``."""

    view = ColumnView(tracer, set(nodes))
    tracer.read(uid for uid in view.nodes if graph.nodes[uid].kind in READ_KINDS)
    tracer.settle()
    for uid in view.nodes:
        model = tracer.models.get(uid)
        if model is None:
            continue
        for key, reads in model.values.items():
            for read in sorted(reads):
                view.values.setdefault((read.node, uid), {})[(read.column, key)] = None
        for held, reads in ((view.rows, model.rows), (view.other, model.other)):
            for read in reads:
                held.setdefault((read.node, uid), set()).add(read.column)
        view.add_problems(uid, model)
    return view


def start(tracer: Tracer, graph: LineageGraph, column: str) -> Read:
    """The node and column ``<model>.<column>`` names, or a refusal."""

    name, dot, wanted = column.strip().rpartition(".")
    if not dot or not name or not wanted or any(c in name for c in "+@:,*? "):
        raise select_mod.LineageSelectorError(
            "--column takes one `<model>.<column>`, or "
            f"`<source>.<table>.<column>` for a source, not `{column}`"
        )
    found, _ = select_mod.evaluate(
        select_mod.parse([name]), graph.nodes, graph.parents, graph.children
    )
    found = {uid for uid in found if graph.nodes[uid].kind not in _NO_COLUMNS}
    if len(found) != 1:
        many = ", ".join(sorted(found)[:5])
        raise select_mod.LineageSelectorError(
            f"--column: `{name}` matches {len(found)} nodes ({many}); name one"
            if found
            else f"--column: `{name}` matches no model, seed, snapshot or source in "
            "the manifest"
        )
    uid = next(iter(found))
    tracer.read([uid])
    key = tracer.name_key(wanted)
    known = tracer.known(uid)
    if known is not None and key not in known:
        # Named as it is spelled, for a dialect that tells case apart.
        near = [k for k, s in known.items() if wanted.casefold() == s.casefold()]
        if len(near) != 1:
            some = ", ".join(list(known.values())[:12])
            raise select_mod.LineageSelectorError(
                f"--column: {graph.nodes[uid].label} has no column `{wanted}`; it "
                f"has {some}" + (", ..." if len(known) > 12 else "")
            )
        key = near[0]
    return Read(uid, key)


def path(
    tracer: Tracer,
    graph: LineageGraph,
    begin: Read,
    *,
    upstream: int | None,
    downstream: int | None,
) -> ColumnView:
    """One column's path: what it is computed from, or what reads it.

    Upstream follows values. Downstream follows values too, and marks a model
    that only filters or joins on the column without going past it: such a column
    moves that model's rows, and so every one of its outputs.
    """

    view = ColumnView(tracer, {begin.node}, path=True)
    if downstream is not None:
        below = select_mod.walk({begin.node}, graph.children, downstream)
        tracer.read(uid for uid in below if graph.nodes[uid].kind in READ_KINDS)
    if upstream is not None:
        _follow(begin, upstream, lambda read: _above(view, read))
    if downstream is not None:
        _follow(begin, downstream, lambda read: _below(view, graph, read))
    followed: dict[str, set[str]] = {}
    for (parent, child), pairs in view.values.items():
        for source, output in pairs:
            followed.setdefault(parent, set()).add(source)
            followed.setdefault(child, set()).add(output)
    # A column followed for its value can decide rows on the same edge.
    for parent, child in view.edges:
        model = tracer.models[child]
        kept = {
            read.column
            for read in model.rows
            if read.node == parent and read.column in followed.get(parent, ())
        }
        if kept:
            view.rows.setdefault((parent, child), set()).update(kept)
    return view


def _follow(begin: Read, depth: int, step: Callable[[Read], list[Read]]) -> None:
    """``step`` on each column once, breadth first, to ``depth`` hops (``-1``: all)."""

    seen = {begin}
    level = [begin]
    while level and depth != 0:
        after = [found for read in level for found in step(read)]
        level = []
        for read in after:
            if read not in seen:
                seen.add(read)
                level.append(read)
        depth -= 1


def _above(view: ColumnView, read: Read) -> list[Read]:
    uid, key = read
    model = view.tracer.models.get(uid)
    if model is None:
        return []
    try:
        reads = sorted(model.value(key))
    except UntracedError as why:
        view.problems[(uid, None if model.reason else key, "value", why.code)] = None
        return []
    for above in reads:
        _draw(view, above, uid, key)
    return reads


def _below(view: ColumnView, graph: LineageGraph, read: Read) -> list[Read]:
    uid, key = read
    found: list[Read] = []
    for child in graph.children.get(uid, ()):
        model = view.tracer.models.get(child)
        if model is None:
            continue
        outputs = [out for out, reads in model.values.items() if read in reads]
        if not model.complete and key not in model.outputs:
            # A star that is not known in full still hands on a column known to
            # be there.
            try:
                if read in model.value(key):
                    outputs.append(key)
            except UntracedError:
                pass
        for output in outputs:
            _draw(view, read, child, output)
            found.append(Read(child, output))
        edge = (uid, child)
        for held, reads in ((view.rows, model.rows), (view.other, model.other)):
            if read in reads:
                held.setdefault(edge, set()).add(key)
                _touch(view, edge)
        if model.problems():
            # It may read the column where dex could not see.
            view.add_problems(child, model)
            _touch(view, edge)
    return found


def _touch(view: ColumnView, edge: Edge) -> None:
    view.edges.add(edge)
    view.nodes |= set(edge)


def _draw(view: ColumnView, read: Read, child: str, output: str) -> None:
    edge = (read.node, child)
    _touch(view, edge)
    view.values.setdefault(edge, {})[(read.column, output)] = None


def remedy(
    graph: LineageGraph, tracer: Tracer, problems: Sequence[Mapping[str, Any]]
) -> str:
    """What would trace more, for the codes that have an answer."""

    said = []
    uncompiled = {p["node"] for p in problems if p["reason_code"] == "not_compiled"}
    if uncompiled:
        said.append(
            f"{len(uncompiled)} model(s) have no compiled SQL in this manifest: run "
            "`dbt compile` (dbt connects to the warehouse for it, so Dex does not)"
        )
    unknown = {
        parent
        for p in problems
        if p["reason_code"] in ("star_columns_unknown", "ambiguous_column", "whole_row")
        for parent in graph.parents.get(p["node"], ())
        if tracer.known(parent) is None and parent not in uncompiled
    }
    names = sorted(
        str(node.raw.get("relation_name") or node.label)
        for node in (graph.nodes[uid] for uid in unknown)
        if node.kind != "model"
    )
    if names:
        listed = ", ".join(_plain(name) for name in names[:3])
        more = f" and {len(names) - 3} more" if len(names) > 3 else ""
        said.append(
            f"the columns of {listed}{more} are not known: `dex explore profile` on "
            "each supplies them"
        )
    return "; ".join(said)


def _plain(relation: str) -> str:
    return relation.translate(str.maketrans("", "", '"`[]'))
