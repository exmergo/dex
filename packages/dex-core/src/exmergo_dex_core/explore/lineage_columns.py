"""What ``explore lineage --columns`` and ``--column`` add to the graph.

:mod:`.column_lineage` reads one model's SQL. This lays what it read on the
manifest's edges, for every node drawn or for the path of one column, and lists
what it could not trace. Like it, imported only past the dialect gate.
"""

from __future__ import annotations

import contextlib
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

from . import lineage_select as select_mod
from .column_lineage import READS, ModelColumns, Read, Tracer, UntracedError, columns_of
from .json_paths import HELD, PRESENCE, REASONS, then, touches
from .json_shape import render_path

if TYPE_CHECKING:
    from .lineage import LineageGraph

#: The edges a column can cross. A semantic model or a metric names measures and
#: metrics, whose expressions are not compiled SQL.
COLUMN_EDGES = frozenset({"ref", "source"})
READ_KINDS = frozenset({"model", "snapshot"})
_NO_COLUMNS = frozenset({"semantic_model", "metric"})

Edge = tuple[str, str]
Problem = tuple[str, str | None, str, str]
#: The parent's column, the child's, and the JSON path between them where one is known.
Pair = tuple[str, str, tuple[str, ...] | None]


@dataclass
class ColumnView:
    """Column detail for a set of nodes, by the tracer's own column keys."""

    tracer: Tracer
    nodes: set[str] = field(default_factory=set)
    #: With ``path``, the only edges the view draws; else every one between its nodes.
    path: bool = False
    edges: set[Edge] = field(default_factory=set)
    values: dict[Edge, dict[Pair, None]] = field(default_factory=dict)
    rows: dict[Edge, set[str]] = field(default_factory=dict)
    other: dict[Edge, set[str]] = field(default_factory=dict)
    problems: dict[Problem, None] = field(default_factory=dict)

    def draws(self, edge: Edge) -> bool:
        return not self.path or edge in self.edges

    def add_problems(self, uid: str, model: ModelColumns) -> None:
        for column, reads, code in model.problems():
            self.problems[(uid, column, reads, code)] = None

    def add_path_problems(
        self, uid: str, model: ModelColumns, only: Read | None = None
    ) -> None:
        """The JSON paths the model reads and Dex cannot tell, or those in ``only``."""

        for problem, held in model.path_problems().items():
            if only is None or only in columns_of(held):
                self.problems[(uid, *problem)] = None

    def add_pair(self, read: Read, child: str, output: str) -> None:
        known = read.json and read.path and read.state not in REASONS
        pair = (read.column, output, read.path if known else None)
        self.values.setdefault((read.node, child), {})[pair] = None

    def _pairs(self, edge: Edge) -> list[dict[str, Any]]:
        """The edge's pairs. One with no path says nothing more where the same two
        columns are joined by a path, as in ``case when payload is not null``."""

        held = self.values.get(edge, {})
        pathed = {(source, output) for source, output, path in held if path}
        parent, child = edge
        spell = self.tracer.spelled
        pairs = []
        for source, output, path in held:
            if path is None and (source, output) in pathed:
                continue
            pair: dict[str, Any] = {
                "from": spell(parent, source),
                "to": spell(child, output),
            }
            if path is not None:
                pair["json_path"] = render_path(path)
                origins = json_origins(self.tracer, Read(parent, source, path))
                if origins:
                    pair["json_origins"] = [
                        {
                            "node": read.node,
                            "column": spell(read.node, read.column),
                            "json_path": render_path(read.path),
                        }
                        for read in origins
                    ]
            pairs.append(pair)
        return pairs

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
        pairs = self._pairs(edge)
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
                view.add_pair(read, uid, key)
        for held, reads in ((view.rows, model.rows), (view.other, model.other)):
            for read in reads:
                held.setdefault((read.node, uid), set()).add(read.column)
        view.add_problems(uid, model)
        view.add_path_problems(uid, model)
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
        for source, output, _path in pairs:
            followed.setdefault(parent, set()).add(source)
            followed.setdefault(child, set()).add(output)
    # A column followed for its value can decide rows on the same edge.
    for parent, child in view.edges:
        model = tracer.models[child]
        kept = {
            read.column
            for read in columns_of(model.rows)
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
    uid, key = read.node, read.column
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
        if above.json and above.state in REASONS:
            view.problems[(uid, key, "value", above.state)] = None
    return sorted(columns_of(reads))


def _below(view: ColumnView, graph: LineageGraph, read: Read) -> list[Read]:
    uid, key = read.node, read.column
    found: list[Read] = []
    for child in graph.children.get(uid, ()):
        model = view.tracer.models.get(child)
        if model is None:
            continue
        for output, reads in _outputs(model, read):
            for one in reads:
                _draw(view, one, child, output)
            found.append(Read(child, output))
        view.add_path_problems(child, model, read)
        edge = (uid, child)
        for held, reads in ((view.rows, model.rows), (view.other, model.other)):
            if read in columns_of(reads):
                held.setdefault(edge, set()).add(key)
                _touch(view, edge)
        if model.problems():
            # It may read the column where dex could not see.
            view.add_problems(child, model)
            _touch(view, edge)
    return found


def _outputs(model: ModelColumns, read: Read) -> list[tuple[str, list[Read]]]:
    """Each output of a model that reads a column of a parent, with what it reads."""

    asked = dict(model.values)
    if not model.complete and read.column not in model.outputs:
        # A star that is not known in full still hands on a column known to be there.
        with contextlib.suppress(UntracedError):
            asked[read.column] = model.value(read.column)
    found = []
    for output, reads in asked.items():
        mine = sorted(one for one in reads if one.bare == read)
        if mine:
            found.append((output, mine))
    return found


def _touch(view: ColumnView, edge: Edge) -> None:
    view.edges.add(edge)
    view.nodes |= set(edge)


def _draw(view: ColumnView, read: Read, child: str, output: str) -> None:
    _touch(view, (read.node, child))
    view.add_pair(read, child, output)


# --- the paths of one JSON column -------------------------------------------


def json_origins(tracer: Tracer, read: Read) -> list[Read]:
    """The JSON columns further up that ``read``'s own column is read from, each with
    the whole path, where ``read`` is a path of a column a model hands on."""

    found: set[Read] = set()
    pending, seen = [read._replace(state=HELD, json=True)], set()
    while pending:
        at = pending.pop()
        if at in seen:
            continue
        seen.add(at)
        model = tracer.models.get(at.node)
        above: list[Read] = []
        if model is not None:
            try:
                above = [
                    then(one, at)
                    for one in model.value(at.column)
                    if one.state == HELD and one.node in tracer.nodes
                ]
            except UntracedError:
                continue  # said of the model itself
        above = [one for one in above if one.state == HELD]
        if above:
            pending += above
        elif at.bare != read.bare:
            found.add(at)
    return sorted(found)


@dataclass(frozen=True)
class Reader:
    """One place that reads a JSON column: an output of a model, or its rows."""

    path: tuple[str, ...]
    node: str
    #: ``None`` for a filter, a join or a grouping.
    column: str | None
    reads: str
    #: ``PRESENCE`` where only whether the path is there was looked at.
    state: str = ""


@dataclass(frozen=True)
class Unknown:
    """Something that may read the column and could not be followed."""

    node: str
    column: str | None
    reads: str
    reason_code: str
    #: Where in the document it reads, as far as it is known.
    path: tuple[str, ...] = ()


@dataclass
class JsonReads:
    """Which paths of one JSON column are read, by what, and what is not known."""

    begin: Read
    readers: set[Reader] = field(default_factory=set)
    #: The outputs that hold the document whole.
    passed_on: set[tuple[str, str]] = field(default_factory=set)
    unknown: set[Unknown] = field(default_factory=set)

    def of(self, path: tuple[str, ...]) -> tuple[list[Reader], list[Unknown]]:
        """What reads ``path``, a path below it or one that holds it, and what might."""

        readers = [r for r in self.readers if touches(r.path, r.state, path)]
        unknown = [u for u in self.unknown if touches(u.path, "", path)]
        return (
            sorted(readers, key=_reader_order),
            sorted(unknown, key=lambda u: (u.node, u.column or "", u.reason_code)),
        )


def _reader_order(reader: Reader) -> tuple[Any, ...]:
    return (
        reader.path,
        reader.node,
        READS.index(reader.reads),
        reader.column or "",
        reader.state,
    )


def json_reads(tracer: Tracer, graph: LineageGraph, begin: Read) -> JsonReads:
    """Every read of the JSON column ``begin`` by the models below it.

    The document is followed wherever it is handed on: under another name, parsed, or
    one part of it. A value taken out of it is followed too, since what is read of a
    part is a longer path; a model that only hands that value on reads no path itself.
    """

    out = JsonReads(begin.bare)
    below = select_mod.walk({begin.node}, graph.children, -1)
    tracer.read(uid for uid in below if graph.nodes[uid].kind in READ_KINDS)
    pending, seen = [(begin.bare, begin.bare._replace(json=True))], set()
    while pending:
        at, held = pending.pop()
        if (at, held) in seen:
            continue
        seen.add((at, held))
        for child in graph.children.get(at.node, ()):
            model = tracer.models.get(child)
            if model is None:
                continue
            out.unknown |= {
                Unknown(child, column, reads, code)
                for column, reads, code in model.problems()
            }
            for output, reads in _outputs(model, at):
                for one in reads:
                    now = _taken(out, held, one, child, output, "value")
                    if now is not None:
                        pending.append((Read(child, output), now))
            for use, others in (("rows", model.rows), ("other", model.other_paths)):
                for one in others:
                    if one.bare == at:
                        _taken(out, held, one, child, None, use)
    return out


def _taken(
    out: JsonReads,
    held: Read,
    one: Read,
    child: str,
    output: str | None,
    use: str,
) -> Read | None:
    """Note one read of a column that holds the document at ``held``. What the output
    then holds, where it is still the value itself."""

    now = then(held, one)
    if now.state in REASONS:
        out.unknown.add(Unknown(child, output, use, now.state, now.path))
        if now.path:
            # Whatever it reads, it is in there.
            out.readers.add(Reader(now.path, child, output, use, PRESENCE))
        return None
    # A struct made of the document holds some of its fields, and which is not said.
    made = now.typed and now.state == HELD
    if one.path or (not now.path and (made or now.state not in (HELD, PRESENCE))):
        state = PRESENCE if now.state == PRESENCE else ""
        out.readers.add(Reader(now.path, child, output, use, state))
    elif not now.path and now.state == HELD and output is not None:
        out.passed_on.add((child, output))
    return now if now.state == HELD and output is not None else None


def describe(
    tracer: Tracer, graph: LineageGraph, found: JsonReads, *, stale: bool, full: bool
) -> tuple[dict[str, Any], int]:
    """``data.json_paths``, and how many entries the caps left out."""

    from .lineage import COLUMN_EDGE_CAP, INDETERMINATE_CAP, JSON_PATH_CAP

    spell = tracer.spelled
    cut = 0

    def capped(entries: list[Any], cap: int) -> list[Any]:
        nonlocal cut
        if full or len(entries) <= cap:
            return entries
        cut += len(entries) - cap
        return entries[:cap]

    def entry(reader: Reader) -> dict[str, Any]:
        return {
            "node": reader.node,
            "column": spell(reader.node, reader.column) if reader.column else None,
            "reads": reader.reads,
            "presence_only": reader.state == PRESENCE,
        }

    by_path: dict[tuple[str, ...], list[Reader]] = {}
    for reader in sorted(found.readers, key=_reader_order):
        by_path.setdefault(reader.path, []).append(reader)
    whole = by_path.pop((), [])
    unknown = sorted(
        found.unknown, key=lambda u: (u.node, u.column or "", u.reads, u.reason_code)
    )
    codes = {u.reason_code for u in unknown} | ({"manifest_stale"} if stale else set())
    payload = {
        "node": found.begin.node,
        "column": spell(found.begin.node, found.begin.column),
        "completeness": "incomplete" if codes else "complete",
        "reason_codes": sorted(codes),
        "path_count": len(by_path),
        "paths": [
            {
                "path": render_path(path),
                "readers": capped([entry(r) for r in readers], COLUMN_EDGE_CAP),
            }
            for path, readers in capped(list(by_path.items()), JSON_PATH_CAP)
        ],
        "whole_readers": capped([entry(r) for r in whole], COLUMN_EDGE_CAP),
        "passed_on": capped(
            [
                {"node": node, "column": spell(node, column)}
                for node, column in sorted(found.passed_on)
            ],
            COLUMN_EDGE_CAP,
        ),
        "indeterminate": capped(
            [
                {
                    "node": u.node,
                    "column": spell(u.node, u.column) if u.column else None,
                    "reads": u.reads,
                    "reason_code": u.reason_code,
                    "json_path": render_path(u.path) if u.path else None,
                }
                for u in unknown
            ],
            INDETERMINATE_CAP,
        ),
    }
    return payload, cut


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
