"""Column edges for ``explore lineage``, read from each model's compiled SQL.

dbt states which model reads which, and nothing about columns. This reads the
columns out of ``compiled_code`` in the manifest, the SQL dbt itself rendered,
and extends the manifest's own edges with them. It never adds an edge: a
relation the SQL names that is no parent in the manifest is a reason, not a
line.

For each model it answers three questions, each about its parents' columns:

- **values**: which columns each output is computed from;
- **rows**: which columns decide the rows: a filter, a join, a grouping, an
  order, an unnested array;
- **other**: which columns the SQL names that no output and no row decision was
  shown to use, such as a column a CTE selects and nothing reads. Dropping one can
  still break the model, so it is said.

**Nothing is guessed.** An output is traced whole or not at all: where one of its
inputs cannot be placed, the output is listed with a reason code and none of its
inputs is. Two readings of a name that SQL would settle by the columns a relation
has are compared, and where the columns are not known and the readings differ,
the name is ambiguous. The one thing taken for granted is that the SQL is valid,
so a name with a single place to come from comes from there.

Each read also says what became of the value, and for a column that holds a JSON
document which path of it was read (:mod:`.json_paths`). A column whose path cannot be
told is still a column read: the pair stands, and the path is what is said to be
unknown.

A parent's columns are known from its own compiled SQL, its seed header or its
cached profile, never from its YAML, which can be partial or out of date.

This module imports sqlglot, so it is imported only past
:func:`~..guards.dialect.ensure_available`. Every name leaves it as an
identifier; no literal, expression or parser message does.
"""

from __future__ import annotations

import logging
import threading
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import dataclass, field
from typing import Any, NamedTuple

import sqlglot
from sqlglot import expressions as exp
from sqlglot.dialects.dialect import Dialect

from ..errors import DexError
from ..sql_shape import SET_OPERATIONS
from . import json_paths
from .json_paths import HELD, PASS, USE, Step, then

#: Why a column, or a whole model, is not traced.
REASON_CODES = (
    # the model's SQL could not be read at all
    "not_compiled",
    "not_sql",
    "dialect_unknown",
    "unparsed",
    # one column, or the columns a model cannot name
    "ambiguous_column",
    "pivot",
    "recursive_cte",
    "relation_not_a_parent",
    "self_reference",
    "star_columns_unknown",
    "star_transform",
    "table_function",
    "unnamed_output",
    "unresolved_column",
    "unsupported_sql",
    "whole_row",
    # the column is known, the path of it that is read is not
    *sorted(json_paths.REASONS),
)
MODEL_REASONS = frozenset({"not_compiled", "not_sql", "dialect_unknown", "unparsed"})
#: What an untraced entry would have fed.
READS = ("value", "rows", "other")

EPHEMERAL_PREFIX = "__dbt__cte__"


def _words(text: str) -> frozenset[str]:
    return frozenset(text.split())


#: Dialects where a select's own aliases can be read elsewhere in its select
#: list and its WHERE. Everywhere else only the clauses after them see one.
_LATERAL_ALIASES = frozenset(
    {"duckdb", "snowflake", "redshift", "databricks", "spark", "spark2", "clickhouse"}
)
#: Dialects where an alias hides a column of the same name.
_ALIAS_FIRST = frozenset({"clickhouse"})
#: Dialects where a subquery in a FROM sees the relations before it unasked.
_LATERAL_SUBQUERIES = frozenset({"duckdb"})
#: Dialects where a CTE may read itself without the word RECURSIVE.
_RECURSIVE_OPTIONAL = frozenset({"snowflake", "tsql", "oracle"})

#: Bare words sqlglot can hand back as a column where the dialect reads a unit
#: or a function called without parentheses.
_KEYWORD_ARGUMENTS = _words(
    "microsecond millisecond second minute hour day dayofweek dayofyear week "
    "isoweek month quarter year isoyear epoch dow doy decade century weekday days "
    "weeks months years hours minutes seconds nanosecond sunday monday tuesday "
    "wednesday thursday friday saturday d w m q y dd mm yy yyyy qtr mon hh mi ss ms "
    "us ns"
)
_BARE_FUNCTIONS = _words(
    "sysdate systimestamp current_user session_user current_role user localtime "
    "localtimestamp current_schema current_database current_catalog rownum"
)

_FLATTEN_COLUMNS = ("seq", "key", "path", "index", "value", "this")


class Read(NamedTuple):
    """One column of one manifest node, by the dialect's own matching key, and what
    of it was read: the fields of a :class:`~.json_paths.Step`."""

    node: str
    column: str
    path: tuple[str, ...] = ()
    state: str = HELD
    json: bool = False
    listed: bool = False
    typed: bool = False

    @property
    def bare(self) -> Read:
        """The column alone."""

        return Read(self.node, self.column)


Reads = frozenset[Read]
NOTHING: Reads = frozenset()


def columns_of(reads: Iterable[Read]) -> Reads:
    """The columns read, whatever was read of each."""

    return frozenset(read.bare for read in reads)


def moved(reads: Iterable[Read], step: Step) -> Reads:
    """What ``step`` makes of ``reads``."""

    if step == PASS:
        return frozenset(reads)
    return frozenset(then(read, step) for read in reads)


#: The reads of its own relation a model is followed through.
_OWN_READS = 256
#: The node id standing for the model's own relation (``{{ this }}``).
SELF = ""


class UntracedError(DexError):
    """Internal: why a name cannot be placed. Lineage lists it, never raises it."""

    def __init__(self, code: str) -> None:
        super().__init__(code)
        self.code = code


@dataclass
class Found:
    """What an expression reads: for its value, and to decide rows inside it."""

    values: set[Read] = field(default_factory=set)
    rows: set[Read] = field(default_factory=set)
    failed: set[str] = field(default_factory=set)
    row_failed: set[str] = field(default_factory=set)

    def reads(self) -> Reads:
        if self.failed:
            raise UntracedError(sorted(self.failed)[0])
        return frozenset(self.values)


@dataclass
class ModelColumns:
    """One model's columns, as its compiled SQL states them."""

    #: Output key to its spelling, in order. Those the SQL names, with
    #: ``complete`` saying whether they are all of them.
    outputs: dict[str, str] = field(default_factory=dict)
    complete: bool = False
    #: Whether the order of ``outputs`` is the relation's.
    ordered: bool = True
    values: dict[str, Reads] = field(default_factory=dict)
    failed: dict[str, str] = field(default_factory=dict)
    #: Why some outputs have no name here.
    unnamed: set[str] = field(default_factory=set)
    rows: set[Read] = field(default_factory=set)
    row_failed: set[str] = field(default_factory=set)
    other: set[Read] = field(default_factory=set)
    #: Paths of a JSON column the SQL reads with no use found, whether or not the
    #: column has another.
    other_paths: set[Read] = field(default_factory=set)
    other_failed: set[str] = field(default_factory=set)
    #: Set when the SQL could not be read at all.
    reason: str | None = None
    #: Resolves an output the select list does not name, one asked for by a reader.
    ask: Callable[[str], Reads] | None = None

    def value(self, key: str) -> Reads:
        """What one output reads, or :class:`UntracedError`."""

        if self.reason:
            raise UntracedError(self.reason)
        if key in self.values:
            return self.values[key]
        if key in self.failed:
            raise UntracedError(self.failed[key])
        if self.complete or self.ask is None:
            raise UntracedError("unresolved_column")
        return self.ask(key)

    def problems(self) -> list[tuple[str | None, str, str]]:
        """``(output key or None, what it would feed, reason code)``, each once.

        A model none of whose outputs could be traced, all for one reason, is one
        entry with no column.
        """

        if self.reason:
            return [(None, "value", self.reason)]
        codes = set(self.failed.values()) | self.unnamed
        if not self.values and len(codes) == 1:
            code = next(iter(codes))
            found: list[tuple[str | None, str, str]] = [(None, "value", code)]
            whole = {code}
        else:
            found = [(None, "value", code) for code in sorted(self.unnamed)]
            found += [(key, "value", code) for key, code in self.failed.items()]
            whole = set()
        found += [(None, "rows", c) for c in sorted(self.row_failed - whole)]
        told = codes | self.row_failed
        found += [(None, "other", c) for c in sorted(self.other_failed - told)]
        return found

    def path_problems(self) -> dict[tuple[str | None, str, str], set[Read]]:
        """``(output key or None, what it feeds, reason code)`` of each path of a JSON
        column that could not be told, with the columns it is in."""

        found: dict[tuple[str | None, str, str], set[Read]] = {}
        held = [("value", key, reads) for key, reads in self.values.items()]
        for use, column, reads in (
            *held,
            ("rows", None, self.rows),
            ("other", None, self.other_paths),
        ):
            for read in reads:
                if read.json and read.state in json_paths.REASONS:
                    found.setdefault((column, use, read.state), set()).add(read)
        return found

    @property
    def status(self) -> str:
        if not self.problems():
            return "partial" if self.path_problems() else "traced"
        return "partial" if self.values else "indeterminate"


# --- relations -------------------------------------------------------------


class _Relation:
    """Something a FROM names. ``has`` answers ``None`` where it cannot tell."""

    def columns(self) -> list[str]:
        """Every column key, in order, or :class:`UntracedError`."""

        raise NotImplementedError

    def has(self, key: str) -> bool | None:
        raise NotImplementedError

    def reads(self, key: str) -> Reads:
        raise NotImplementedError

    def rows(self) -> Found:
        """What decides this relation's rows, in ``rows`` and ``row_failed``."""

        return Found()

    def positions(self) -> list[Callable[[], Reads]]:
        """What the column at each place reads, for a use that goes by place."""

        keys = self.columns()
        if not self.ordered():
            raise UntracedError("ambiguous_column")
        return [lambda k=key: self.reads(k) for key in keys]

    def everything(self) -> Found:
        """What all of its columns read together, for a use that names none."""

        out = Found()
        try:
            for key in self.columns():
                out.values |= self.reads(key)
        except UntracedError as why:
            out.failed.add(why.code)
        return out

    def ordered(self) -> bool:
        return True


class _Parent(_Relation):
    """A relation of the manifest: a parent, or the model's own (``SELF``)."""

    def __init__(self, uid: str, known: _Known | None) -> None:
        self.uid = uid
        self.known = known

    def columns(self) -> list[str]:
        if self.known is None or not self.known.complete:
            raise UntracedError("star_columns_unknown")
        return list(self.known.columns)

    def has(self, key: str) -> bool | None:
        if self.known is None:
            return None
        if key in self.known.columns:
            return True
        return False if self.known.complete else None

    def reads(self, key: str) -> Reads:
        return frozenset({Read(self.uid, key)})

    def ordered(self) -> bool:
        return self.known is None or self.known.ordered


class _Own(_Parent):
    """``{{ this }}``: its columns are the model's own outputs."""

    def __init__(self, root: Callable[[], _Relation | None]) -> None:
        super().__init__(SELF, None)
        self.root = root

    def has(self, key: str) -> bool | None:
        root = self.root()
        return None if root is None else root.has(key)


class _Failed(_Relation):
    """A relation whose columns cannot be followed, and why."""

    def __init__(self, code: str) -> None:
        self.code = code

    def columns(self) -> list[str]:
        raise UntracedError(self.code)

    def has(self, key: str) -> bool | None:
        return None

    def reads(self, key: str) -> Reads:
        raise UntracedError(self.code)

    def rows(self) -> Found:
        return Found(row_failed={self.code})


_WALK_ELEMENTS = json_paths.Walk((PASS,))


class _Function(_Relation):
    """``UNNEST``, ``FLATTEN``, a series: every output reads its arguments."""

    def __init__(
        self,
        found: Found,
        names: list[str] | None,
        closed: bool,
        walk: json_paths.Walk = _WALK_ELEMENTS,
        apart: list[Found] | None = None,
    ) -> None:
        self.found = found
        self.walk = walk
        #: One entry per output, where each reads an argument of its own.
        self.apart = apart
        self.names = names
        #: Whether ``names`` are all the columns it has.
        self.closed = closed

    def columns(self) -> list[str]:
        if not self.names or not self.closed:
            raise UntracedError("star_columns_unknown")
        return list(self.names)

    def has(self, key: str) -> bool | None:
        if self.names is None:
            return None
        return True if key in self.names else (False if self.closed else None)

    def reads(self, key: str) -> Reads:
        return self.member(key, key)

    def member(self, key: str, spelled: str) -> Reads:
        """One output, or a field of the element, by the SQL's own spelling."""

        names = self.names or []
        found = self.found
        if self.apart is not None and key in names[: len(self.apart)]:
            found = self.apart[names.index(key)]
            taken: tuple[Step, ...] = (json_paths.ELEMENT,)
        else:
            taken = json_paths.walked(self.walk, names, key, spelled)
        reads = found.reads()
        return frozenset(then(read, step) for read in reads for step in taken)

    def rows(self) -> Found:
        # The array's length is the row count.
        return Found(
            rows=set(moved(self.found.values, json_paths.PLACES)) | self.found.rows,
            row_failed=self.found.failed | self.found.row_failed,
        )


class _Renamed(_Relation):
    """``t (a, b)``: the inner relation's columns under other names, by position."""

    def __init__(self, inner: _Relation, names: list[str]) -> None:
        self.inner = inner
        self.names = names

    def columns(self) -> list[str]:
        if len(self.inner.positions()) == len(self.names):
            return list(self.names)
        return self.names + self.inner.columns()[len(self.names) :]

    def has(self, key: str) -> bool | None:
        if key in self.names:
            return True
        try:
            return key in self.columns()
        except UntracedError:
            return None

    def positions(self) -> list[Callable[[], Reads]]:
        return self.inner.positions()

    def reads(self, key: str) -> Reads:
        names = self.columns()
        if names.count(key) != 1:
            raise UntracedError("unresolved_column")
        return self.inner.positions()[names.index(key)]()

    def rows(self) -> Found:
        return self.inner.rows()


class _SetOperation(_Relation):
    """``UNION``, ``INTERSECT``, ``EXCEPT``: columns pair up by position."""

    def __init__(self, node: exp.Expression, left: _Relation, right: _Relation) -> None:
        self.left = left
        self.right = right
        self.by_name = bool(node.args.get("by_name"))
        self.modes = any(node.args.get(k) for k in ("kind", "side", "on"))
        #: Only a union hands on the right side's values; the others filter by it.
        self.union = isinstance(node, exp.Union)
        #: All but UNION ALL compare whole rows, so every column decides them.
        self.compares = not self.union or bool(node.args.get("distinct"))

    def columns(self) -> list[str]:
        if self.by_name:
            if self.modes:
                raise UntracedError("unsupported_sql")
            left = self.left.columns()
            return left + [k for k in self.right.columns() if k not in left]
        return self.left.columns()

    def has(self, key: str) -> bool | None:
        left = self.left.has(key)
        if not self.by_name or left:
            return left
        right = self.right.has(key)
        return True if right else (None if left is None or right is None else False)

    def positions(self) -> list[Callable[[], Reads]]:
        if self.by_name:
            return super().positions()
        if self.modes:
            raise UntracedError("unsupported_sql")
        left = self.left.positions()
        if not self.union:
            return left
        right = self.right.positions()
        if len(left) != len(right):
            raise UntracedError("unresolved_column")
        return [lambda a=a, b=b: a() | b() for a, b in zip(left, right, strict=True)]

    def reads(self, key: str) -> Reads:
        if self.modes:
            raise UntracedError("unsupported_sql")
        if not self.by_name:
            if not self.union:
                return self.left.reads(key)
            names = self.left.columns()
            if names.count(key) != 1:
                raise UntracedError(
                    "ambiguous_column" if key in names else "unresolved_column"
                )
            return self.positions()[names.index(key)]()
        found: Reads = NOTHING
        for side in (self.left, self.right):
            held = side.has(key)
            if held is None:
                raise UntracedError("star_columns_unknown")
            if held:
                found |= side.reads(key)
        return found

    def rows(self) -> Found:
        out = _merged(self.left.rows(), self.right.rows())
        if self.compares:
            for side in (self.left.everything(), self.right.everything()):
                out.rows |= moved(side.values, USE)
                out.row_failed |= side.failed
        return out

    def everything(self) -> Found:
        left = self.left.everything()
        return _merged(left, self.right.everything()) if self.union else left

    def ordered(self) -> bool:
        return self.left.ordered()


class _Arranged(_Relation):
    """A set operation, or a query in parentheses, with an ORDER BY of its own.

    It sees the output columns alone, and with a LIMIT it decides which rows stay.
    """

    def __init__(self, inner: _Relation, order: exp.Expression, key: Any) -> None:
        self.inner = inner
        self.order = order
        self.key = key

    def columns(self) -> list[str]:
        return self.inner.columns()

    def has(self, key: str) -> bool | None:
        return self.inner.has(key)

    def reads(self, key: str) -> Reads:
        return self.inner.reads(key)

    def positions(self) -> list[Callable[[], Reads]]:
        return self.inner.positions()

    def everything(self) -> Found:
        return self.inner.everything()

    def ordered(self) -> bool:
        return self.inner.ordered()

    def rows(self) -> Found:
        out = _merged(self.inner.rows())
        for item in self.order.expressions:
            bare = item.this if isinstance(item, exp.Ordered) else item
            if _is_all(bare):
                every = self.inner.everything()
                out.rows |= moved(every.values, USE)
                out.row_failed |= every.failed
                continue
            try:
                out.rows |= moved(self._item(bare), USE)
            except UntracedError as why:
                out.row_failed.add(why.code)
        return out

    def _item(self, item: exp.Expression) -> Reads:
        if isinstance(item, exp.Literal) and not item.is_string:
            places = self.inner.positions()
            at = int(item.name) - 1 if item.name.isdigit() else -1
            if not 0 <= at < len(places):
                raise UntracedError("unresolved_column")
            return places[at]()
        if item.find(exp.Query) or item.find(exp.Star):
            raise UntracedError("unsupported_sql")
        found: Reads = NOTHING
        for column in item.find_all(exp.Column):
            found |= self.inner.reads(self.key(column.this))
        return found


def _merged(*parts: Found) -> Found:
    out = Found()
    for part in parts:
        out.values |= part.values
        out.rows |= part.rows
        out.failed |= part.failed
        out.row_failed |= part.row_failed
    return out


# --- one select ------------------------------------------------------------


@dataclass
class _Source:
    """One relation in a FROM, and the names its columns can be qualified with."""

    relation: _Relation
    qualifiers: set[tuple[str, ...]]
    #: A semi or anti join's right side is seen by its ON alone.
    visible: bool = True


@dataclass
class _Using:
    """One ``USING`` column: the sources holding it, and whose value it is."""

    sources: list[_Source]
    value: list[_Source]


@dataclass
class _Output:
    """One entry of an expanded select list; one the SQL does not name has no key."""

    key: str
    spelling: str
    resolve: Callable[[], Reads]


class _OpenStar(NamedTuple):
    """A star whose columns are not known: what it draws from, and what it alters."""

    sources: list[_Source]
    hidden: frozenset[str]
    code: str


class _Select(_Relation):
    """One SELECT: its sources, its select list and the clauses around it."""

    def __init__(
        self,
        model: _Model,
        node: exp.Select,
        env: _Env,
        outer: _Select | None,
        beside: _Select | None = None,
    ) -> None:
        self.model = model
        self.node = node
        self.outer = outer
        #: The select whose FROM holds this one. Its other relations are out of
        #: scope here unless a dialect joins laterally without saying so, which a
        #: qualified name then shows.
        self.beside = beside
        self.sources: list[_Source] = []
        self.using: dict[str, _Using] = {}
        self.natural = False
        self.on: list[exp.Expression] = []
        self.aliases: dict[str, exp.Expression] = {}
        #: Aliases being read now, so one that names itself reads the column.
        self._open: set[str] = set()
        self._blocked: set[str] = set()
        self._through_cache: dict[int, Reads | UntracedError] = {}
        self._list: tuple[list[_Output], list[_OpenStar], set[str], bool] | None = None
        self._cached: dict[str, Reads | UntracedError] = {}
        self._rows: Found | None = None
        self._found: dict[int, Found] = {}
        self.env = model.with_ctes(node, env, self)
        model.selects.append(self)
        for projection in node.expressions:
            if isinstance(projection, exp.Alias):
                key = model.key(projection.args.get("alias"))
                self.aliases.setdefault(key, projection)
        self._read_from()

    # what it reads from

    def _read_from(self) -> None:
        from_ = self.node.args.get("from_") or self.node.args.get("from")
        if from_ is not None:
            self._add(from_.this)
        for join in self.node.args.get("joins") or []:
            self._join(join)
        for lateral in self.node.args.get("laterals") or []:
            self._add(lateral)

    def _add(self, node: exp.Expression, visible: bool = True) -> list[_Source]:
        if (
            isinstance(node, (exp.Subquery, exp.Paren))
            and not isinstance(node.this, exp.Query)
            and not node.alias
        ):
            made = self._add(node.this, visible)  # `(a join b on ...)`
        else:
            made = [self.model.source(node, self.env, self, visible)]
            self.sources += made
        for join in node.args.get("joins") or []:
            made += self._join(join, visible)
        return made

    def _join(self, join: exp.Join, visible: bool = True) -> list[_Source]:
        kind = str(join.args.get("kind") or "").upper()
        side = str(join.args.get("side") or "").upper()
        method = str(join.args.get("method") or "").upper()
        if kind == "ARRAY":
            return self._array_join(join)
        semi = kind in {"SEMI", "ANTI"} or side in {"SEMI", "ANTI"}
        before = [s for s in self.sources if s.visible]
        added = self._add(join.this, visible and not semi)
        if join.args.get("on") is not None:
            self.on.append(join.args["on"])
        names = [self.model.key(item) for item in join.args.get("using") or []]
        if method == "NATURAL":
            try:
                left = {k for s in before for k in s.relation.columns()}
                names = [k for k in added[0].relation.columns() if k in left]
            except UntracedError:
                self.natural = True
        for key in names:
            held = self.using.get(key)
            first = held.value if held else self._first_holder(before, key)
            value = first
            if side == "RIGHT":
                value = added
            elif side == "FULL":
                value = first + added
            sources = (held.sources if held else first) + added
            self.using[key] = _Using(sources, value)
        return added

    def _array_join(self, join: exp.Join) -> list[_Source]:
        """ClickHouse's ``ARRAY JOIN``: the array's elements, by its own name or
        by an alias."""

        items = [join.this, *(join.args.get("expressions") or [])]
        added = []
        for item in items:
            found = self.expression(item, "on")
            names: list[str] = []
            if isinstance(item, exp.Alias):
                names = [self.model.key(item.args["alias"])]
            qualifiers = {(name,) for name in names}
            added.append(_Source(_Function(found, names, True), qualifiers))
        self.sources += added
        return added

    def _first_holder(self, sources: list[_Source], key: str) -> list[_Source]:
        held = [s for s in sources if s.relation.has(key)]
        if held:
            return held[:1]
        open_ = [s for s in sources if s.relation.has(key) is None]
        # With no single place for it, every candidate is kept: reading the
        # column then finds more than one and says so.
        return open_ or sources

    # names

    def _qualified(self, parts: list[str]) -> tuple[_Source, int] | None:
        """The source a dotted name starts with, and how many parts name it."""

        for size in range(len(parts) - 1, 0, -1):
            found = [s for s in self.sources if tuple(parts[:size]) in s.qualifiers]
            if len(found) > 1:
                raise UntracedError("ambiguous_column")
            if found:
                return found[0], size
        return None

    def resolve(self, column: exp.Column, clause: str) -> Reads:
        """The parent columns one reference reads."""

        named = [p for p in column.parts if isinstance(p, exp.Identifier)]
        parts = [self.model.key(p) for p in named]
        if isinstance(column.this, exp.Star):
            return moved(self._whole_row(parts), json_paths.BUILD)
        level: _Select | None = self
        while level is not None and len(parts) > 1:
            found = level._qualified(parts)
            if found is not None:
                source, size = found
                if isinstance(source.relation, _Function):
                    reads = source.relation.member(parts[size], named[size].name)
                else:
                    reads = source.relation.reads(parts[size])
                return moved(reads, _fields(named[size + 1 :]))
            level = level.outer or level.beside
        # Not a qualifier: a field of a struct column, so the column is read.
        reads = self.unqualified(parts[0], clause, column if len(parts) == 1 else None)
        return moved(reads, _fields(named[1:]))

    def _whole_row(self, qualifier: list[str]) -> Reads:
        sources = [s for s in self.sources if s.visible]
        if qualifier:
            sources = [s for s in sources if tuple(qualifier) in s.qualifiers]
        found: Reads = NOTHING
        if len(sources) != 1 and qualifier:
            raise UntracedError("whole_row")
        for source in sources:
            try:
                for key in source.relation.columns():
                    found |= source.relation.reads(key)
            except UntracedError as why:
                code = why.code
                raise UntracedError(
                    "whole_row" if code == "star_columns_unknown" else code
                ) from None
        return found

    def _alias(self, key: str, clause: str) -> Reads | None:
        """What this select's own alias of that name reads, where it can be read."""

        scalar = self.env.scalars.get(key)
        if scalar is not None:
            return self._through(key, scalar) if self._may_open(key) else None
        if key not in self.aliases or clause in ("on", "star", "outer"):
            return None
        if clause in ("select", "where") and self.model.dialect not in _LATERAL_ALIASES:
            return None
        return self._through(key, self.aliases[key]) if self._may_open(key) else None

    def _may_open(self, key: str) -> bool:
        if key in self._open:
            self._blocked.add(key)
            return False
        return True

    def _through(self, key: str, node: exp.Expression) -> Reads:
        """What the expression named ``key`` reads, its own name read as a column.

        Kept once read, unless the answer rested on another name being read at
        the time."""

        known = self._through_cache.get(id(node))
        if known is None:
            outer, self._blocked = self._blocked, set()
            self._open.add(key)
            try:
                known = self.expression(node, "select").reads()
            except UntracedError as why:
                known = why
            finally:
                self._open.discard(key)
                rested = self._blocked - {key}
                self._blocked = outer | rested
            if not rested:
                self._through_cache[id(node)] = known
        if isinstance(known, UntracedError):
            raise UntracedError(known.code)
        return known

    def unqualified(
        self, key: str, clause: str, bare: exp.Column | None = None
    ) -> Reads:
        """The parent columns a name with no qualifier reads.

        ``bare`` is the reference itself where the name is all of it, which is
        when it can also be a keyword or a whole row.
        """

        alias = self._alias(key, clause)
        if alias is not None and self.model.dialect in _ALIAS_FIRST:
            return alias
        if alias is not None and clause == "order":
            if bare is not None and isinstance(bare.parent, exp.Ordered):
                return alias
            # `order by a + 1`: dialects differ on whether `a` is the output.
            if columns_of(self.unqualified(key, "star")) != columns_of(alias) and any(
                s.relation.has(key) is not False for s in self.sources
            ):
                raise UntracedError("ambiguous_column")
            return alias
        if key in self.using:
            # After a FULL join the value is whichever side has the row.
            found: Reads = NOTHING
            for source in self.using[key].value:
                found |= source.relation.reads(key)
            return found
        visible = [s for s in self.sources if s.visible or clause == "on"]
        held = [s for s in visible if s.relation.has(key)]
        if len(held) > 1 or (self.natural and not held):
            raise UntracedError("ambiguous_column")
        if held:
            return held[0].relation.reads(key)

        open_ = [s for s in visible if s.relation.has(key) is None]
        word = bare is not None and _is_keyword(bare)
        row = bare is not None and any((key,) in s.qualifiers for s in visible)
        if not open_:
            if alias is not None:
                return alias
            if row:
                return moved(self._whole_row([key]), json_paths.BUILD)
            if self.outer is not None:
                return self.outer.unqualified(key, "outer", bare)
            if word:
                return NOTHING
            # The SQL is valid, so a column no known list holds is one the list
            # misses: a pseudo column, or a profile older than the table.
            parents = [s for s in visible if isinstance(s.relation, _Parent)]
            if len(parents) == 1:
                return parents[0].relation.reads(key)
            raise UntracedError("unresolved_column")
        if row:
            raise UntracedError("whole_row")
        if len(open_) > 1 or word:
            # More than one place it could come from. One that fails for its own
            # reason says that reason rather than hiding it.
            codes = {s.relation.code for s in open_ if isinstance(s.relation, _Failed)}
            raise UntracedError(
                next(iter(codes)) if len(codes) == 1 else "ambiguous_column"
            )
        here = open_[0].relation.reads(key)
        rival = alias
        if rival is None and self.outer is not None and self.outer.may_hold(key):
            rival = self.outer.unqualified(key, "outer")
        if rival is not None and columns_of(rival) != columns_of(here):
            raise UntracedError("ambiguous_column")
        return here

    def may_hold(self, key: str) -> bool:
        if any(s.relation.has(key) is not False for s in self.sources):
            return True
        return self.outer is not None and self.outer.may_hold(key)

    # expressions

    def expression(self, node: exp.Expression, clause: str) -> Found:
        """What one expression reads, its nested queries included."""

        known = self._found.get(id(node))
        if known is not None and not self._open:
            return known
        out = Found()
        stack: list[tuple[Any, Step]] = [(node, PASS)]
        while stack:
            item, step = stack.pop()
            if isinstance(item, exp.Query):
                inner = self.model.query(item, self.env, self)
                out = _merged(out, inner.rows())
                if not isinstance(item.parent, exp.Exists):
                    every = inner.everything()
                    every.values = set(moved(every.values, step))
                    out = _merged(out, every)
                continue
            if isinstance(item, exp.Column):
                try:
                    out.values |= moved(self.resolve(item, clause), step)
                except UntracedError as why:
                    out.failed.add(why.code)
                continue
            if isinstance(item, exp.Star):
                # `count(*)` counts rows; any other `f(*)` reads the row.
                if not isinstance(item.parent, exp.Count):
                    try:
                        out.values |= moved(self._whole_row([]), json_paths.BUILD)
                    except UntracedError as why:
                        out.failed.add(why.code)
                continue
            if isinstance(item, (exp.Columns, exp.Comprehension)):
                out.failed.add(
                    "star_transform"
                    if isinstance(item, exp.Columns)
                    else "unsupported_sql"
                )
                continue
            if isinstance(item, exp.Window):
                named = item.args.get("alias")
                if named is not None:
                    window = self._named_window(self.model.key(named), out)
                    stack += [(part, USE) for part in window]
            if isinstance(item, exp.Explode):
                # A list unnested in a select list decides how many rows there are.
                inside = [self.expression(e, clause) for e in item.iter_expressions()]
                for part in inside:
                    out.rows |= moved(part.values, json_paths.PLACES)
                    out.row_failed |= part.failed
            stack.extend(json_paths.steps(item, step, self.model.dialect))
        if not self._open:
            self._found[id(node)] = out
        return out

    def _named_window(self, name: str, out: Found) -> list[exp.Expression]:
        """What a named window reads, with any window it is built on."""

        named = {
            self.model.key(window.this): window
            for window in self.node.args.get("windows") or []
        }
        found: list[exp.Expression] = []
        while (window := named.pop(name, None)) is not None:
            base = window.args.get("alias")
            # Its own name and its base's are names, not something it reads.
            found += [
                child
                for child in window.iter_expressions()
                if child is not window.this and child is not base
            ]
            if base is None:
                return found
            name = self.model.key(base)
        out.failed.add("unsupported_sql")
        return found

    # the select list

    def _expanded(self) -> tuple[list[_Output], list[_OpenStar], set[str], bool]:
        """The outputs by name, the stars left open, why some outputs have no
        name, and whether the order is the relation's."""

        if self._list is not None:
            return self._list
        outputs: list[_Output] = []
        open_: list[_OpenStar] = []
        unnamed: set[str] = set()
        ordered = True
        for projection in self.node.expressions:
            star, qualifier = self._star(projection)
            if star is not None:
                ordered = self._expand(star, qualifier, outputs, open_) and ordered
                continue
            if projection.find(exp.Columns):
                unnamed.add("star_transform")
                continue
            name = _output_name(projection)
            if name is None:
                unnamed.add("unnamed_output")
                outputs.append(_Output("", "", lambda p=projection: self._projected(p)))
                continue
            outputs.append(
                _Output(
                    self.model.key(name),
                    name.name,
                    lambda p=projection: self._projected(p),
                )
            )
        self._list = (outputs, open_, unnamed, ordered)
        return self._list

    def _projected(self, projection: exp.Expression) -> Reads:
        own = (
            self.model.key(projection.args.get("alias"))
            if isinstance(projection, exp.Alias)
            else None
        )
        if own is None or own in self._open:
            return self.expression(projection, "select").reads()
        return self._through(own, projection)

    def _star(self, projection: exp.Expression) -> tuple[exp.Star | None, list[str]]:
        """The star a projection is, with its qualifier's keys, or ``None``."""

        if isinstance(projection, exp.Star):
            return projection, []
        if isinstance(projection, exp.Column) and isinstance(projection.this, exp.Star):
            return projection.this, [self.model.key(p) for p in projection.parts[:-1]]
        return None, []

    def _expand(
        self,
        star: exp.Star,
        qualifier: list[str],
        outputs: list[_Output],
        open_: list[_OpenStar],
    ) -> bool:
        """Append a star's columns, or leave it open. False where the order is
        not certain."""

        model = self.model
        sources = [s for s in self.sources if s.visible]
        if qualifier:
            sources = [s for s in sources if tuple(qualifier) in s.qualifiers]
        dropped = {
            model.key(_last(c))
            for c in star.args.get("except_") or star.args.get("except") or []
        }
        renamed = {
            model.key(_last(item.this)): item.args["alias"]
            for item in star.args.get("rename") or []
            if isinstance(item, exp.Alias)
        }
        replaced = {
            model.key(item.args["alias"]): item
            for item in star.args.get("replace") or []
            if isinstance(item, exp.Alias)
        }
        known = {"except_", "except", "rename", "replace"}
        hidden = frozenset(dropped | set(renamed) | set(replaced))
        code = None
        if any(v for k, v in star.args.items() if k not in known) or not sources:
            code = "star_transform" if sources else "unresolved_column"
        elif self.natural and not qualifier:
            code = "star_columns_unknown"
        taken: list[_Output] = []
        ordered = True
        shared: set[str] = set()
        if code is None:
            try:
                for source in sources:
                    ordered = ordered and source.relation.ordered()
                    for key in source.relation.columns():
                        if key in self.using and not qualifier:
                            ordered = False
                            if key in shared:
                                continue
                            shared.add(key)
                        if key in dropped:
                            continue
                        name, spelling = key, model.spelling(key)
                        if key in renamed:
                            name = model.key(renamed[key])
                            spelling = renamed[key].name
                        taken.append(
                            _Output(
                                name,
                                spelling,
                                self._starred(source, key, replaced, not qualifier),
                            )
                        )
            except UntracedError as why:
                code = why.code
        if code is None:
            outputs += taken
            return ordered
        # What the star itself names is known even where the rest is not.
        for key, item in replaced.items():
            outputs.append(_Output(key, item.alias, lambda i=item: self._projected(i)))
        for key, new in renamed.items():
            outputs.append(
                _Output(model.key(new), new.name, lambda k=key: self._from(sources, k))
            )
        open_.append(_OpenStar(sources, hidden, code))
        return False

    def _starred(
        self,
        source: _Source,
        key: str,
        replaced: Mapping[str, exp.Expression],
        shared: bool,
    ) -> Callable[[], Reads]:
        if key in replaced:
            return lambda: self._projected(replaced[key])
        if shared and key in self.using:
            return lambda: self.unqualified(key, "star")
        return lambda: source.relation.reads(key)

    def _from(self, sources: list[_Source], key: str) -> Reads:
        """The one of ``sources`` a star takes ``key`` from."""

        if key in self.using and len(sources) > 1:
            return self.unqualified(key, "star")
        held = [s for s in sources if s.relation.has(key)]
        if not held:
            held = [s for s in sources if s.relation.has(key) is None]
        if len(held) != 1:
            raise UntracedError("ambiguous_column" if held else "unresolved_column")
        return held[0].relation.reads(key)

    def everything(self) -> Found:
        if any(self._star(p)[0] is not None for p in self.node.expressions):
            return super().everything()
        # An output with no name is still read here.
        parts = [self.expression(p, "select") for p in self.node.expressions]
        return _merged(*(Found(values=p.values, failed=p.failed) for p in parts))

    def columns(self) -> list[str]:
        outputs, open_, unnamed, _ = self._expanded()
        if open_ or unnamed:
            raise UntracedError(open_[0].code if open_ else sorted(unnamed)[0])
        return [o.key for o in outputs]

    def ordered(self) -> bool:
        return self._expanded()[3]

    def positions(self) -> list[Callable[[], Reads]]:
        outputs, open_, unnamed, ordered = self._expanded()
        if open_ or "star_transform" in unnamed:
            raise UntracedError(open_[0].code if open_ else "star_transform")
        if not ordered:
            raise UntracedError("ambiguous_column")
        return [output.resolve for output in outputs]

    def has(self, key: str) -> bool | None:
        outputs, open_, unnamed, _ = self._expanded()
        if any(o.key == key for o in outputs):
            return True
        for star in open_:
            if key in star.hidden:
                continue
            if any(s.relation.has(key) is not False for s in star.sources):
                return None
            if not star.sources:
                return None
        return None if unnamed else False

    def reads(self, key: str) -> Reads:
        known = self._cached.get(key)
        if known is None:
            try:
                known = self._reads(key)
            except UntracedError as why:
                known = why
            if not self._open:
                self._cached[key] = known
        if isinstance(known, UntracedError):
            raise UntracedError(known.code)
        return known

    def _reads(self, key: str) -> Reads:
        outputs, open_, unnamed, _ = self._expanded()
        named = [o for o in outputs if o.key == key]
        if len(named) > 1:
            raise UntracedError("ambiguous_column")
        if named:
            return named[0].resolve()
        stars = [
            s
            for s in open_
            if key not in s.hidden
            and any(r.relation.has(key) is not False for r in s.sources)
        ]
        if len(stars) != 1 or unnamed:
            raise UntracedError(
                sorted(unnamed)[0]
                if unnamed
                else "ambiguous_column"
                if stars
                else "unresolved_column"
            )
        if stars[0].code == "star_transform":
            raise UntracedError("star_transform")
        return self._from(stars[0].sources, key)

    # rows

    def rows(self) -> Found:
        """What decides this select's rows, its sources' own rows included."""

        if self._rows is not None:
            return self._rows
        out = Found()
        self._rows = out  # a cycle is refused before it is built
        parts = [source.relation.rows() for source in self.sources]
        clauses = [self.expression(on, "on") for on in self.on]
        for key, using in self.using.items():
            for source in using.sources:
                try:
                    out.rows |= moved(source.relation.reads(key), USE)
                except UntracedError as why:
                    out.row_failed.add(why.code)
        if self.natural:
            out.row_failed.add("star_columns_unknown")
        for name, value in self.node.args.items():
            if name in _NOT_ROWS or not value:
                continue
            if name == "match":
                out.row_failed.add("unsupported_sql")
                continue
            clauses += self._clause(name, value)
        distinct = self.node.args.get("distinct")
        if distinct is not None and not distinct.args.get("on"):
            clauses.append(self.everything())  # rows alike in every column are one
        parts += [
            Found(
                rows=set(moved(c.values, USE)) | c.rows,
                row_failed=c.failed | c.row_failed,
            )
            for c in clauses
        ]
        for projection in self.node.expressions:
            if self._star(projection)[0] is None:
                inner = self.expression(projection, "select")
                parts.append(Found(rows=inner.rows, row_failed=inner.row_failed))
        whole = _merged(out, *parts)
        self._rows = whole
        return whole

    def _clause(self, name: str, value: Any) -> Iterator[Found]:
        where = {"prewhere": "where", "sort": "order"}.get(name, name)
        nodes = value if isinstance(value, list) else [value]
        for node in nodes:
            if not isinstance(node, exp.Expression):
                continue
            if name == "group" and node.args.get("all"):
                for projection in self.node.expressions:
                    if not projection.find(exp.AggFunc):
                        yield self.expression(projection, "select")
            if name in ("group", "order"):
                for item in node.expressions:
                    bare = item.this if isinstance(item, exp.Ordered) else item
                    if isinstance(bare, exp.Literal) and not bare.is_string:
                        yield self._ordinal(bare)
                    elif name == "order" and _is_all(bare):
                        yield self.everything()
            yield self.expression(node, where)

    def _ordinal(self, literal: exp.Literal) -> Found:
        """``GROUP BY 1``: the output at that place."""

        outputs, open_, unnamed, ordered = self._expanded()
        entries = self.node.expressions
        try:
            at = int(literal.name) - 1
        except ValueError:
            return Found()
        if 0 <= at < len(entries) and not any(
            self._star(p)[0] is not None for p in entries[: at + 1]
        ):
            return self.expression(entries[at], "select")
        try:
            if open_ or unnamed or not ordered or not 0 <= at < len(outputs):
                raise UntracedError(open_[0].code if open_ else "ambiguous_column")
            return Found(values=set(outputs[at].resolve()))
        except UntracedError as why:
            return Found(failed={why.code})

    def named(self) -> Found:
        """Every column this select list names, whether or not anything uses it."""

        parts = []
        for projection in self.node.expressions:
            star, qualifier = self._star(projection)
            if star is None:
                parts.append(self.expression(projection, "select"))
                continue
            sources = [
                s
                for s in self.sources
                if s.visible and (not qualifier or tuple(qualifier) in s.qualifiers)
            ]
            listed = star.args.get("except_") or star.args.get("except") or []
            for column in listed:
                try:
                    reads = self._from(sources, self.model.key(_last(column)))
                    parts.append(Found(values=set(reads)))
                except UntracedError as why:
                    parts.append(Found(failed={why.code}))
        return _merged(*parts)


#: Select arguments that decide no row, or are read on their own.
_NOT_ROWS = frozenset(
    {
        "expressions",
        "from",
        "from_",
        "joins",
        "laterals",
        "with",
        "with_",
        "windows",
        "hint",
        "kind",
        "into",
        "operation_modifiers",
        "settings",
        "format",
        "options",
        "locks",
    }
)


def _fields(names: Sequence[exp.Identifier]) -> Step:
    """What follows a column's name: fields of a struct, or of a JSON document."""

    return Step(tuple(json_paths.key_segment(name.name) for name in names))


def _last(node: exp.Expression) -> exp.Expression:
    return node.this if isinstance(node, exp.Column) else node


def _output_name(projection: exp.Expression) -> exp.Identifier | None:
    """The name the SQL states for an output: an alias, a column or a field."""

    if isinstance(projection, exp.Alias):
        name = projection.args.get("alias")
    elif isinstance(projection, exp.Column):
        name = projection.this
    elif isinstance(projection, exp.Dot):
        name = projection.expression
    else:
        return None
    return name if isinstance(name, exp.Identifier) else None


def _is_all(item: exp.Expression) -> bool:
    """``ORDER BY ALL``: every output, in order."""

    return isinstance(item, exp.Var) and item.name.upper() == "ALL"


def _is_keyword(column: exp.Column) -> bool:
    """A bare word that may be a unit or a function called without parentheses."""

    if column.table or getattr(column.this, "quoted", False):
        return False
    name = column.name.lower()
    if name in _BARE_FUNCTIONS:
        return True
    return name in _KEYWORD_ARGUMENTS and isinstance(column.parent, exp.Func)


# --- one model -------------------------------------------------------------


@dataclass
class _Known:
    """A relation's columns, by key."""

    columns: list[str]
    complete: bool = True
    ordered: bool = True


@dataclass
class _Env:
    """The names a ``WITH`` puts in scope: relations, and ClickHouse's scalars."""

    relations: dict[str, _Relation] = field(default_factory=dict)
    scalars: dict[str, exp.Expression] = field(default_factory=dict)

    def copy(self) -> _Env:
        return _Env(dict(self.relations), dict(self.scalars))


#: Functions in a FROM whose rows come from their arguments and nowhere else.
_ROW_FUNCTIONS = _words(
    "unnest explode explode_outer posexplode posexplode_outer flatten inline "
    "generate_series generate_date_array generate_timestamp_array generate_array "
    "range sequence numbers split_to_table string_split_to_table json_each "
    "json_tree json_each_text jsonb_each jsonb_each_text json_array_elements "
    "json_array_elements_text jsonb_array_elements jsonb_array_elements_text "
    "json_object_keys jsonb_object_keys variant_explode "
    "variant_explode_outer regexp_split_to_table"
)


_ROW_NODES = (exp.Unnest, exp.Values, exp.Explode, exp.GenerateSeries)


class _Model:
    """One model's SQL, and the manifest relations its tables stand for."""

    def __init__(
        self,
        tracer: Tracer,
        relations: Mapping[tuple[str, ...], list[_Parent]],
        ephemeral: Mapping[str, list[_Parent]],
        own: tuple[str, ...] | None,
    ) -> None:
        self.tracer = tracer
        self.dialect = tracer.dialect
        self.key = tracer.key
        self.spelling = tracer.spelling
        self.relations = relations
        self.ephemeral = ephemeral
        self.own = own
        self.root: _Relation | None = None
        self.selects: list[_Select] = []
        self._queries: dict[int, _Relation] = {}

    def with_ctes(
        self, node: exp.Expression, env: _Env, select: _Select | None
    ) -> _Env:
        """``env`` with the CTEs ``node`` declares, each built once."""

        clause = node.args.get("with_") or node.args.get("with")
        if clause is None:
            return env
        env = env.copy()
        outer = select.outer if select is not None else None
        named = [(self.key(_alias(c)), c) for c in clause.expressions if _alias(c)]
        recursive = bool(clause.args.get("recursive"))
        if recursive:
            # A CTE may read one declared after it, which is a cycle to follow.
            env.relations |= {name: _Failed("recursive_cte") for name, _ in named}
        for name, cte in named:
            body = cte.this
            if name.casefold().startswith(EPHEMERAL_PREFIX):
                continue  # an ephemeral parent dbt wrote in: read as that node
            if not isinstance(body, exp.Query):
                env.scalars[name] = body
                continue
            loops = (recursive or self.dialect in _RECURSIVE_OPTIONAL) and any(
                not table.args.get("db") and self.key(table.this) == name
                for table in body.find_all(exp.Table)
                if isinstance(table.this, exp.Identifier)
            )
            if loops:
                env.relations[name] = _Failed("recursive_cte")
                self.query(body, env, outer)  # so the columns it names are read
                continue
            env.relations[name] = _renamed(
                self.query(body, env, outer), self._columns(cte)
            )
        return env

    def _columns(self, node: exp.Expression) -> list[str]:
        alias = node.args.get("alias")
        if not isinstance(alias, exp.TableAlias):
            return []
        return [self.key(c) for c in alias.args.get("columns") or []]

    def query(
        self,
        node: exp.Expression,
        env: _Env,
        outer: _Select | None,
        beside: _Select | None = None,
    ) -> _Relation:
        known = self._queries.get(id(node))
        if known is None:
            known = self._queries[id(node)] = self._query(node, env, outer, beside)
        return known

    def _query(
        self,
        node: exp.Expression,
        env: _Env,
        outer: _Select | None,
        beside: _Select | None,
    ) -> _Relation:
        if isinstance(node, exp.Select):
            if node.args.get("pivots"):
                return _Failed("pivot")
            return _Select(self, node, env, outer, beside)
        if isinstance(node, SET_OPERATIONS):
            env = self.with_ctes(node, env, None)
            both = _SetOperation(
                node,
                self.query(node.this, env, outer, beside),
                self.query(node.expression, env, outer, beside),
            )
            return self._arranged(both, node)
        if isinstance(node, exp.Subquery) and isinstance(node.this, exp.Query):
            if node.args.get("pivots"):
                return _Failed("pivot")
            env = self.with_ctes(node, env, None)
            return self._arranged(self.query(node.this, env, outer, beside), node)
        return _Failed("unsupported_sql")

    def _arranged(self, relation: _Relation, node: exp.Expression) -> _Relation:
        order = node.args.get("order")
        return relation if order is None else _Arranged(relation, order, self.key)

    # what a FROM names

    def source(
        self, node: exp.Expression, env: _Env, select: _Select, visible: bool
    ) -> _Source:
        relation = self._relation(node, env, select)
        alias = _alias(node)
        names = self._columns(node)
        if not isinstance(relation, _Function):
            relation = _renamed(relation, names)
        qualifiers: set[tuple[str, ...]] = set()
        if alias is not None:
            qualifiers = {(self.key(alias),)}
        elif isinstance(relation, _Function):
            # BigQuery names the element, not a table: `i.sku` is a field of `i`.
            qualifiers = {(name,) for name in names}
        elif isinstance(node, exp.Table):
            parts = [self.key(p) for p in node.parts if isinstance(p, exp.Identifier)]
            qualifiers = {tuple(parts[at:]) for at in range(len(parts))}
        return _Source(relation, qualifiers, visible)

    def _relation(self, node: exp.Expression, env: _Env, select: _Select) -> _Relation:
        if node.args.get("pivots"):
            return _Failed("pivot")
        if isinstance(node, exp.Subquery):
            beside = select if self.dialect in _LATERAL_SUBQUERIES else None
            return self.query(node.this, env, None, beside)
        if isinstance(node, exp.Lateral):
            if isinstance(node.this, exp.Subquery):
                return self.query(node.this, env, select)
            return self._function(node, node.this, select)
        if isinstance(node, (exp.Unnest, exp.Values)):
            return self._function(node, node, select)
        if isinstance(node, exp.TableFromRows):
            return self._function(node, node.this, select)
        if not isinstance(node, exp.Table):
            return _Failed("table_function")
        if node.args.get("match_recognize") or node.args.get("changes"):
            return _Failed("unsupported_sql")
        if not isinstance(node.this, exp.Identifier):
            return self._function(node, node.this, select)
        return self._table(node, env, select)

    def _table(self, node: exp.Table, env: _Env, select: _Select) -> _Relation:
        path = self.tracer.path(node)
        if len(path) == 1:
            name = self.key(node.this)
            held = self.ephemeral.get(name)
            if held:
                return held[0] if len(held) == 1 else _Failed("relation_not_a_parent")
            if name in env.relations:
                return env.relations[name]
        if path == self.own:
            return _Own(lambda: self.root)
        found = self.relations.get(path)
        if found is not None and len(found) == 1:
            return found[0]
        if len(path) > 1:
            # `from t, t.items`: an array column read as a relation.
            keys = [self.key(p) for p in node.parts if isinstance(p, exp.Identifier)]
            try:
                held_by = select._qualified(keys)
            except UntracedError:
                held_by = None
            if held_by is not None:
                inner = Found()
                named = [p for p in node.parts if isinstance(p, exp.Identifier)]
                try:
                    reads = held_by[0].relation.reads(keys[held_by[1]])
                    inner.values |= moved(reads, _fields(named[held_by[1] + 1 :]))
                except UntracedError as why:
                    inner.failed.add(why.code)
                return _Function(inner, None, closed=False)
        return _Failed("relation_not_a_parent")

    def _function(self, node: exp.Expression, call: Any, select: _Select) -> _Relation:
        name = str(call.name) if isinstance(call, exp.Anonymous) else ""
        if not isinstance(call, _ROW_NODES) and name.lower() not in _ROW_FUNCTIONS:
            return _Failed("table_function")
        lists = isinstance(call, (exp.Unnest, exp.Values))
        walk = json_paths.walk(call, self.dialect)
        if lists:
            each = [select.expression(e, "on") for e in call.expressions]
        else:
            each = self._walked(call, walk, select)
        found = _merged(*each)
        names = self._columns(node)
        # An element of an array of structs lends its fields unqualified in BigQuery;
        # one of a JSON array has none to lend.
        closed = self.dialect != "bigquery" or (
            bool(found.values)
            and not found.failed
            and all(read.json and read.state == HELD for read in found.values)
        )
        if self.dialect == "snowflake" and isinstance(call, exp.Explode):
            names = [self.key(c) for c in _FLATTEN_COLUMNS]
        elif not names:
            alias = _alias(node)
            # `generate_series(1, 5) as n` names its one column too.
            names = [self.key(alias)] if alias is not None else []
            closed = closed and self.dialect == "bigquery"
        offset = node.args.get("offset")
        if isinstance(offset, exp.Expression):
            names = [*names, self.key(offset)]
        paired = isinstance(call, exp.Unnest) and 1 < len(each) <= len(names)
        return _Function(found, names or None, closed, walk, each if paired else None)

    def _walked(
        self, call: exp.Expression, walk: json_paths.Walk, select: _Select
    ) -> list[Found]:
        """What a function in a FROM reads: the way to the list it walks, and its
        other arguments."""

        if walk.steps == (USE,):
            whole = select.expression(call, "on")
            return [whole]
        given = call.expressions if isinstance(call, exp.Anonymous) else [call.this]
        found = [select.expression(argument, "on") for argument in given]
        if not isinstance(call, exp.Anonymous):
            found += [select.expression(e, "on") for e in call.expressions]
        if found:
            reads = found[0].values
            found[0] = Found(
                {then(read, step) for read in reads for step in walk.steps},
                found[0].rows,
                found[0].failed,
                found[0].row_failed,
            )
        return found


def _alias(node: exp.Expression) -> exp.Identifier | None:
    alias = node.args.get("alias")
    if isinstance(alias, exp.TableAlias):
        alias = alias.this
    return alias if isinstance(alias, exp.Identifier) else None


def _renamed(relation: _Relation, names: list[str]) -> _Relation:
    return _Renamed(relation, names) if names else relation


# --- the project -----------------------------------------------------------


#: The logger is the whole process's, so the last reader out restores it.
_QUIET_LOCK = threading.Lock()
_quieted = 0
_was_disabled = False


@contextmanager
def _quiet() -> Iterator[None]:
    """sqlglot's own warnings quote the SQL they are about, so none is let out."""

    global _quieted, _was_disabled
    logger = logging.getLogger("sqlglot")
    with _QUIET_LOCK:
        if _quieted == 0:
            _was_disabled = logger.disabled
            logger.disabled = True
        _quieted += 1
    try:
        yield
    finally:
        with _QUIET_LOCK:
            _quieted -= 1
            if _quieted == 0:
                logger.disabled = _was_disabled


class Tracer:
    """Reads the models of one manifest, each once.

    ``nodes`` and ``parents`` are lineage's own graph. ``seeds`` holds each seed's
    header, and ``profiles`` each node's cached profile columns, by unique id.
    """

    def __init__(
        self,
        nodes: Mapping[str, Any],
        parents: Mapping[str, Sequence[str]],
        *,
        adapter: str | None,
        seeds: Mapping[str, Sequence[str]] | None = None,
        profiles: Mapping[str, Sequence[str]] | None = None,
    ) -> None:
        self.nodes = nodes
        self.parents = parents
        self.dialect = (adapter or "").strip().lower()
        self.models: dict[str, ModelColumns] = {}
        self._dialect: Dialect | None = None
        self._keys: dict[tuple[str, bool], str] = {}
        self._spelled: dict[str, str] = {}
        self._own_names: dict[str, dict[str, str]] = {}
        self._known: dict[str, _Known] = {}
        self._reader: Dialect | None = None
        try:
            if self.dialect:
                self._dialect = Dialect.get_or_raise(self.dialect)
                self._reader = json_paths.as_written(type(self._dialect)())
        except ValueError:
            self._dialect = None
        for held, quoted in ((seeds or {}, False), (profiles or {}, True)):
            for uid, names in held.items():
                if names and uid not in self._known:
                    keyed = {self.name_key(name, quoted=quoted): name for name in names}
                    self._own_names[uid] = keyed
                    self._known[uid] = _Known(list(keyed))

    # names

    def name_key(self, name: str, *, quoted: bool = False) -> str:
        """The form in which the dialect compares a column name."""

        known = self._keys.get((name, quoted))
        if known is None:
            identifier = exp.Identifier(this=name, quoted=quoted)
            if self._dialect is not None:
                identifier = self._dialect.normalize_identifier(identifier)
            known = self._keys[(name, quoted)] = str(identifier.name)
        return known

    def key(self, node: Any) -> str:
        if not isinstance(node, exp.Expression):
            return self.name_key(str(node))
        name = node.name
        key = self.name_key(name, quoted=bool(node.args.get("quoted")))
        self._spelled.setdefault(key, name)
        return key

    def spelling(self, key: str) -> str:
        return self._spelled.get(key, key)

    def spelled(self, uid: str, key: str) -> str:
        """A node's column as the node itself spells it, where it is known to."""

        return self._own_names.get(uid, {}).get(key) or self.spelling(key)

    def known(self, uid: str) -> dict[str, str] | None:
        """Every column of a node, key to spelling, or ``None`` where unknown."""

        held = self._known.get(uid)
        return self._own_names[uid] if held is not None and held.complete else None

    # models

    def read(self, wanted: Iterable[str]) -> None:
        """Read ``wanted`` and every ancestor of them, parents first."""

        with _quiet():
            for uid in self._ordered(wanted):
                node = self.nodes[uid]
                if node.kind not in ("model", "snapshot") or uid in self.models:
                    continue
                model = self.models[uid] = self._model(uid, node)
                if model.outputs or uid not in self._known:
                    self._own_names[uid] = {
                        **self._own_names.get(uid, {}),
                        **model.outputs,
                    }
                # A snapshot adds dbt's own columns to the ones its SQL names.
                complete = model.complete and node.kind == "model"
                if complete or uid not in self._known:
                    self._known[uid] = _Known(
                        list(model.outputs), complete, model.ordered
                    )

    def settle(self) -> None:
        """Trace what a reader of a model names and the model's own SQL does not.

        ``select * from raw`` names no column, so its outputs are unknown. A model
        below that reads ``id`` from it shows that ``id`` is one of them.
        """

        for uid in reversed(self._ordered(self.models)):
            model = self.models.get(uid)
            if model is None:
                continue
            asked = {*model.rows, *model.other}.union(*model.values.values())
            for parent, key in sorted({(read.node, read.column) for read in asked}):
                above = self.models.get(parent)
                if above is None or above.complete or key in above.outputs:
                    continue
                try:
                    reads = above.value(key)
                except UntracedError:
                    continue  # already said of the model as a whole
                above.values[key] = reads
                above.outputs[key] = self.spelling(key)

    def _ordered(self, wanted: Iterable[str]) -> list[str]:
        order: list[str] = []
        done: set[str] = set()
        for start in sorted(wanted):
            stack = [(start, False)]
            while stack:
                uid, left = stack.pop()
                if left:
                    order.append(uid)
                    continue
                if uid in done or uid not in self.nodes:
                    continue
                done.add(uid)
                stack.append((uid, True))
                stack += [(p, False) for p in sorted(self.parents.get(uid, ()))]
        return order

    def _model(self, uid: str, node: Any) -> ModelColumns:
        raw = node.raw
        if str(raw.get("language") or "sql").lower() != "sql":
            return ModelColumns(reason="not_sql")
        sql = raw.get("compiled_code")
        if not isinstance(sql, str) or not sql.strip():
            return ModelColumns(reason="not_compiled")
        if self._dialect is None:
            return ModelColumns(reason="dialect_unknown")
        try:
            trees = [t for t in sqlglot.parse(sql, read=self._reader) if t is not None]
        except Exception:  # the parser's message quotes the SQL, so none is kept
            return ModelColumns(reason="unparsed")
        if len(trees) != 1 or not isinstance(trees[0], exp.Query):
            return ModelColumns(reason="unsupported_sql")
        try:
            json_paths.mend_arrows(trees[0], self.dialect)
            return self._trace(uid, node, trees[0])
        except Exception:
            # One model's SQL never takes the project's lineage down with it.
            return ModelColumns(reason="unsupported_sql")

    def _path(self, relation: Any) -> tuple[str, ...] | None:
        if not isinstance(relation, str) or not relation.strip():
            return None
        try:
            table = exp.to_table(relation, dialect=self.dialect)
        except Exception:
            return None
        return self.path(table)

    def path(self, table: exp.Table) -> tuple[str, ...]:
        """A relation's name as the dialect compares one: BigQuery tells the case of
        a table apart, though not a column's."""

        return tuple(
            part.name
            if self.dialect == "bigquery"
            else self.name_key(part.name, quoted=bool(part.args.get("quoted")))
            for part in table.parts
            if isinstance(part, exp.Identifier)
        )

    def _trace(self, uid: str, node: Any, tree: exp.Expression) -> ModelColumns:
        relations: dict[tuple[str, ...], list[_Parent]] = {}
        ephemeral: dict[str, list[_Parent]] = {}
        for parent in self.parents.get(uid, ()):
            held = self.nodes[parent]
            made = _Parent(parent, self._known.get(parent))
            if held.materialization == "ephemeral":
                name = str(held.raw.get("alias") or held.name)
                key = self.name_key(EPHEMERAL_PREFIX + name)
                ephemeral.setdefault(key, []).append(made)
                continue
            path = self._path(held.raw.get("relation_name"))
            if path:
                relations.setdefault(path, []).append(made)
        model = _Model(
            self, relations, ephemeral, self._path(node.raw.get("relation_name"))
        )
        root = model.root = model.query(tree, _Env(), None)
        out = ModelColumns()

        def every_parent(key: str) -> Reads:
            """The parents' columns an output comes from through the model's own, each
            of those followed once whatever is read of it."""

            found: set[Read] = set()
            seen: set[str] = set()
            pending = {key}
            while pending:
                at = pending.pop()
                seen.add(at)
                if at != key and not root.has(at):
                    raise UntracedError("self_reference")
                with _quiet():
                    reads = columns_of(root.reads(at))
                found |= {read for read in reads if read.node != SELF}
                pending |= {r.column for r in reads if r.node == SELF} - seen
            return frozenset(found)

        def ask(key: str) -> Reads:
            """What an output reads. A column of the model's own relation is one of
            its outputs from an earlier run, so it stands for what that reads."""

            found: set[Read] = set()
            start = Read(SELF, key)
            seen: set[Read] = set()
            pending = [start]
            direct: Reads = NOTHING
            while pending:
                at = pending.pop()
                if at in seen:
                    continue
                seen.add(at)
                if len(seen) > _OWN_READS:
                    # It reads itself by more paths each time round, so only what it
                    # reads of its parents directly is told.
                    lost = Step((), json_paths.UNSUPPORTED, True)
                    return direct | moved(every_parent(key), lost)
                if at != start and not root.has(at.column):
                    raise UntracedError("self_reference")
                onward = Step(*at[2:])
                with _quiet():
                    reads = moved(root.reads(at.column), onward)
                found |= {read for read in reads if read.node != SELF}
                if at == start:
                    direct = frozenset(found)
                pending += [read for read in reads if read.node == SELF]
            return frozenset(found)

        out.ask = ask
        listed = root
        while isinstance(listed, _Arranged):
            listed = listed.inner  # ordering a query names no output
        if isinstance(listed, _Select):
            outputs, open_, unnamed, out.ordered = listed._expanded()
            out.outputs = {o.key: o.spelling for o in outputs if o.key}
            out.unnamed = unnamed | {star.code for star in open_}
        else:
            try:
                out.outputs = {k: self.spelling(k) for k in root.columns()}
                out.ordered = root.ordered()
            except UntracedError as why:
                out.unnamed = {why.code}
        out.complete = not out.unnamed
        for key in out.outputs:
            try:
                out.values[key] = ask(key)
            except UntracedError as why:
                out.failed[key] = why.code
        rows = root.rows()
        out.rows = {read for read in rows.rows if read.node != SELF}
        out.row_failed = rows.row_failed
        used = set(out.rows).union(*out.values.values())
        for select in list(model.selects):
            named = _merged(select.named(), select.rows())
            out.other |= named.values | named.rows
            out.other_failed |= named.failed | named.row_failed
        named_only = {r for r in out.other if r.node != SELF}
        columns = columns_of(used)
        out.other = {r for r in named_only if r.bare not in columns}
        out.other_paths = {r for r in named_only if not _covered(r, used)}
        return out


def _covered(read: Read, used: set[Read]) -> bool:
    """Whether a use was found for the read, or it is none. A value only handed on, as a
    CTE parses down to a path the select after it reads on from, is covered by a read
    below it. One that was used, or whose path is unknown, stands for itself."""

    if read.state != HELD or read.typed:
        return any(u[:4] == read[:4] for u in used)
    return not read.path or any(
        u.node == read.node
        and u.column == read.column
        and u.path[: len(read.path)] == read.path
        for u in used
    )


__all__ = [
    "MODEL_REASONS",
    "READS",
    "REASON_CODES",
    "ModelColumns",
    "Read",
    "Tracer",
    "UntracedError",
    "columns_of",
]
