"""How far a renamed column travels, and whether renaming it by name is safe.

A rename is made by name: every use of the old name in a model it reaches takes the
new one. That is right only where the name means the renamed column, so two things
are settled here first, from the SQL alone.

**Where the walk stops.** A model that reads the column and gives it another name
(``state as order_state``) is edited, and nothing below it is.

**Whether every use is the renamed column.** A model that joins a second input
carrying a column of the same name would have that one renamed too, and the result
parses, reads well and is wrong. Each use is traced to the relation it comes from,
through CTEs and subqueries, and a use that is not shown to come from the renamed
column refuses the change.
"""

from __future__ import annotations

from collections.abc import Callable, Iterable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import sqlglot
from sqlglot import expressions as exp

from .. import model_versions as mv
from ..dbt_project import (
    DbtProjectView,
    jinja_regions,
    node_files,
    node_name,
    path_family,
)
from ..references import (
    BUILT_KINDS,
    JINJA_PLACEHOLDER,
    ReferenceIndex,
    _written_version,
    blank_jinja,
)
from .rewrite import RewriteError, output_columns

#: Where one use of the name comes from. ``ABSENT`` is an input shown not to have
#: the column, ``OTHER`` one that has or may have its own, ``MIXED`` a query whose star
#: brings both.
RENAMED, ABSENT, OTHER, MIXED = "renamed", "absent", "other", "mixed"


@dataclass
class ColumnScope:
    """``edited``: the models whose SQL reads the column. ``carriers``: the nodes
    whose output has it, so whose YAML and readers are in scope too. ``unread``:
    Python models that read a carrier, which Dex does not rewrite. ``reached``:
    every model that reads a carrier, whether or not it reads the column.
    ``packaged``: the installed packages' models among those that may read it."""

    edited: set[str] = field(default_factory=set)
    carriers: set[str] = field(default_factory=set)
    unread: set[str] = field(default_factory=set)
    reached: set[str] = field(default_factory=set)
    packaged: set[str] = field(default_factory=set)

    @property
    def nodes(self) -> set[str]:
        return self.edited | self.carriers


class _Model:
    """One model's SQL: its tree, and which relation each placeholder stands for."""

    def __init__(self, path: str, content: str, index: ReferenceIndex) -> None:
        self.path = path
        self.content = content
        self.trees: list[exp.Expression] | None
        blanked = blank_jinja(content)
        try:
            self.trees = [t for t in sqlglot.parse(blanked, read="duckdb") if t]
        except Exception:  # the rewrite refuses it with the reason
            self.trees = None
        self.relations: dict[int, str | None] = {}
        regions, masked = jinja_regions(content)
        for region in regions:
            relation = None
            for call in region.calls:
                if not call.args or call.args[-1] is None:
                    continue
                if call.callee == "source" and len(call.args) >= 2 and call.args[-2]:
                    relation = f"{call.args[-2]}.{call.args[-1]}"
                elif call.callee == "ref":
                    label = mv.ref_target(
                        call.args[-1], _written_version(masked, call), index.versions
                    )
                    relation = index.stem_of(label or call.args[-1])
            if region.body.strip(" -{}%") == "this":
                relation = node_name(path)
            self.relations[region.start] = relation

    def columns(self, name: str) -> list[exp.Column]:
        return [
            column
            for tree in self.trees or []
            for column in tree.find_all(exp.Column)
            if column.name.casefold() == name.casefold()
        ]

    def unrewritten(self, name: str) -> str | None:
        """Where the model names the column other than as a column or an alias, the
        two uses a rename rewrites: a join's ``USING`` or a CTE's column list."""

        for tree in self.trees or []:
            for node in tree.find_all(exp.Join, exp.TableAlias):
                using = isinstance(node, exp.Join)
                listed = node.args.get("using" if using else "columns") or []
                if any(item.name.casefold() == name.casefold() for item in listed):
                    return "a join's USING" if using else "a CTE's column list"
        return None

    def relation_of(self, table: exp.Table) -> str | None:
        start = table.this.meta.get("start") if table.this is not None else None
        return self.relations.get(start) if start is not None else None


class _Origins:
    """Traces uses of one name in one model to the relations they come from."""

    def __init__(
        self,
        model: _Model,
        name: str,
        verdict: Callable[[str | None], str],
        *,
        unknown: str = OTHER,
    ) -> None:
        self.model = model
        self.name = name.casefold()
        self.verdict = verdict
        #: What an input that is no relation of the project is taken for.
        self.unknown = unknown
        self._open: set[int] = set()

    def of_column(self, column: exp.Column) -> str:
        qualifier = column.table.casefold()
        select = column.find_ancestor(exp.Select)
        while select is not None:
            inputs = _inputs(select)
            if qualifier:
                for item in inputs:
                    if qualifier in self._names(item):
                        return self.of_input(item)
            else:
                found = {self.of_input(item) for item in inputs} - {ABSENT}
                if found:
                    return RENAMED if found == {RENAMED} else OTHER
            select = select.find_ancestor(exp.Select)
        return OTHER

    def of_input(self, item: exp.Expression) -> str:
        if isinstance(item, exp.Subquery):
            return self.of_query(item.this)
        if not isinstance(item, exp.Table):
            return self.unknown
        if item.name == JINJA_PLACEHOLDER:
            return self.verdict(self.model.relation_of(item))
        cte = None if item.args.get("db") else _visible_cte(item)
        return self.unknown if cte is None else self.of_query(cte)

    def of_query(self, query: Any) -> str:
        """Where the column ``query`` outputs under the name comes from."""

        if isinstance(query, exp.Subquery):
            return self.of_query(query.this)
        if isinstance(query, exp.SetOperation):
            found = {self.of_query(query.left), self.of_query(query.right)}
            return _together(found)
        if not isinstance(query, exp.Select) or id(query) in self._open:
            return OTHER
        self._open.add(id(query))
        try:
            for projection in query.expressions:
                if projection.alias_or_name.casefold() == self.name:
                    read = [
                        self.of_column(column)
                        for column in projection.find_all(exp.Column)
                        if column.name.casefold() == self.name
                    ]
                    return RENAMED if set(read) == {RENAMED} else OTHER
            found = self.of_stars(query) - {ABSENT}
            return _together(found) if found else ABSENT
        finally:
            self._open.discard(id(query))

    def of_stars(self, select: exp.Select) -> set[str]:
        """What each input a star of ``select`` expands brings: ``c.*`` only c."""

        found: set[str] = set()
        for star in (p for p in select.expressions if _is_star(p)):
            named = star.table.casefold() if isinstance(star, exp.Column) else ""
            found |= {
                self.of_input(item)
                for item in _inputs(select)
                if not named or named in self._names(item)
            }
        return found

    def _names(self, item: exp.Expression) -> set[str]:
        if item.alias:
            return {item.alias.casefold()}
        names = {item.name.casefold()} if isinstance(item, exp.Table) else set()
        if isinstance(item, exp.Table) and item.name == JINJA_PLACEHOLDER:
            relation = self.model.relation_of(item)
            if relation:
                names.add(relation.rsplit(".", 1)[-1].casefold())
        return names


def _together(found: set[str]) -> str:
    if len(found) == 1:
        return next(iter(found))
    return MIXED if found & {RENAMED, MIXED} else OTHER


def _visible_cte(table: exp.Table) -> Any:
    """The query of the CTE ``table`` names, from the nearest ``WITH`` that declares
    it before this point, or ``None`` where it names no CTE."""

    name = table.name.casefold()
    node: Any = table
    while node is not None:
        parent = node.parent
        if isinstance(parent, exp.With):
            # Inside a CTE, only the ones declared before it are visible, and the
            # query that owns this WITH has nothing else to offer.
            at = next(i for i, c in enumerate(parent.expressions) if c is node)
            declared = parent.expressions[: at + 1 if parent.recursive else at]
            node = parent.parent
        else:
            with_ = node.args.get("with_") or node.args.get("with")
            declared = with_.expressions if with_ is not None else []
        for cte in reversed(declared):
            if cte.alias.casefold() == name:
                return cte.this
        node = node.parent if node is not None else None
    return None


def _inputs(select: exp.Select) -> list[exp.Expression]:
    from_ = select.args.get("from_") or select.args.get("from")
    items = [from_.this] if from_ is not None else []
    items += [join.this for join in select.args.get("joins") or []]
    items += list(select.args.get("laterals") or [])
    return items


def _is_star(projection: exp.Expression) -> bool:
    return isinstance(projection, exp.Star) or (
        isinstance(projection, exp.Column) and isinstance(projection.this, exp.Star)
    )


def column_scope(
    view: DbtProjectView,
    index: ReferenceIndex,
    old: str,
    new: str,
    *,
    roots: Iterable[str] = (),
    sources: Iterable[str] = (),
    source_columns: Callable[[str], set[str] | None] = lambda _source: None,
) -> ColumnScope:
    """The scope of renaming ``old`` to ``new`` from the models ``roots``, which
    define it, or from the relations ``sources`` name.

    ``source_columns`` answers a source's columns, casefolded, where the caller
    knows them; a source it cannot answer for may have any column. Raises
    ``RewriteError`` naming the model where renaming by name would be wrong.
    """

    # A singular test reads a model the way another model does.
    paths = {
        node_name(path): path
        for path in view.files
        if path.endswith(".sql") and path_family(Path(view.root), path, view) == "test"
    } | {node_name(path): path for path in node_files(view)}
    models: dict[str, _Model] = {}

    def model_of(node: str) -> _Model | None:
        path = paths.get(node)
        if path is None or not path.endswith(".sql"):
            return None
        if node not in models:
            models[node] = _Model(path, view.files[path].content, index)
        return models[node]

    def outputs(node: str) -> set[str] | None:
        """The node's output columns, casefolded; ``None`` is unknown."""

        path = paths.get(node)
        if path is None:
            return None
        content = view.files[path].content
        if path.endswith(".csv"):
            header = content.split("\n", 1)[0].split(",")
            return {cell.strip().strip('"').casefold() for cell in header}
        try:
            return output_columns(content, path, through_ctes=True)
        except RewriteError:
            return None

    def readers(parent: str) -> set[str]:
        below = index.below(index.node_id(parent), depth=1, kinds=BUILT_KINDS).nodes
        found = {index.stem_of(child) for child in below}
        found |= index.files_reading({index.stem_of(parent)})
        if parent in scope.carriers and "." in parent:
            found |= {
                node_name(hit.path)
                for hit in index.references_to(parent, "source")[0]
                if hit.form == "source_call" and hit.package is None
            }
        return found

    python = index.python_models()
    scope = ColumnScope(carriers={*roots, *sources})

    def has_new(relation: str | None) -> bool:
        """Whether an input that is not renamed is shown to have the new name."""

        if relation is None or relation in scope.carriers:
            return False
        columns = source_columns(relation) if "." in relation else outputs(relation)
        return new.casefold() in (columns or ())

    def carries(name: str) -> Callable[[str | None], str]:
        def verdict(relation: str | None) -> str:
            if relation is None:
                return OTHER
            if relation in scope.carriers:
                return RENAMED
            columns = source_columns(relation) if "." in relation else outputs(relation)
            if columns is None or name.casefold() in columns:
                return OTHER
            return ABSENT

        return verdict

    pending = list(scope.carriers)

    def star_carries(model: _Model) -> bool:
        """Whether a star in the model's output brings the renamed column."""

        origins = _Origins(model, old, carries(old))
        for tree in model.trees or []:
            if not isinstance(tree, exp.Select):
                return True
            if any(p.alias_or_name.casefold() == old.casefold() for p in tree.selects):
                return True
            if not origins.of_stars(tree) & {RENAMED, MIXED}:
                return False
        return True

    # A model is judged again for each carrier it reads: what a star over a join
    # brings depends on which of the inputs carry the column.
    while pending:
        parent = pending.pop()
        for node in readers(parent):
            if node in scope.carriers:
                continue
            scope.reached.add(node)
            if node in python:
                scope.unread.add(node)
                continue
            if node not in paths and _package_may_read(view, index, node, old):
                scope.packaged.add(node)
            model = model_of(node)
            if model is not None:
                mentioned = old.casefold() in model.content.casefold()
                star = "*" in model.content
                if not mentioned and not star:
                    continue
                if model.trees is not None:
                    reads = bool(model.columns(old) or model.unrewritten(old))
                    outs = outputs(node)
                    if reads:
                        scope.edited.add(node)
                    if outs is not None and (not reads or old.casefold() not in outs):
                        continue
                    if outs is None and not star_carries(model):
                        continue
                else:
                    scope.edited.add(node)
            scope.carriers.add(node)
            pending.append(node)

    defining = set(roots)
    for node in sorted(scope.nodes):
        model = model_of(node)
        if model is None or model.trees is None:
            continue
        if node not in defining:
            _refuse_other_input(model, old, _Origins(model, old, carries(old)))
            _refuse_unrewritten(model, old)
            _refuse_mixed_star(model, old, _Origins(model, old, carries(old)))
        taken = _Origins(
            model,
            new,
            lambda relation: OTHER if has_new(relation) else ABSENT,
            unknown=ABSENT,
        )
        _refuse_collision(model, old, new, taken)
    return scope


def selects_column(
    view: DbtProjectView,
    index: ReferenceIndex,
    sources: Iterable[str],
    column: str,
    source_columns: Callable[[str], set[str] | None],
) -> bool:
    """Whether a model reading one of ``sources`` reads ``column`` from it, by name or
    through a star its output keeps."""

    wanted = set(sources)

    def verdict(relation: str | None) -> str:
        if relation in wanted:
            return RENAMED
        columns = source_columns(relation) if relation and "." in relation else None
        return ABSENT if columns and column.casefold() not in columns else OTHER

    for path in {
        hit.path
        for name in wanted
        for hit in index.references_to(name, "source")[0]
        if hit.form == "source_call" and hit.package is None
    }:
        model = _Model(path, view.files[path].content, index)
        origins = _Origins(model, column, verdict)
        if any(origins.of_column(c) == RENAMED for c in model.columns(column)) or any(
            origins.of_stars(tree) & {RENAMED, MIXED}
            for tree in model.trees or []
            if isinstance(tree, exp.Select)
        ):
            return True
    return False


def _package_may_read(
    view: DbtProjectView, index: ReferenceIndex, node: str, name: str
) -> bool:
    path = index.package_file_of(node)
    if path is None:
        return False
    try:
        content = (Path(view.root) / path).read_text(encoding="utf-8")
    except (OSError, UnicodeError):
        return True
    return name.casefold() in content.casefold()


def _refuse_unrewritten(model: _Model, old: str) -> None:
    where = model.unrewritten(old)
    if where:
        raise RewriteError(
            f"{model.path}: '{old}' is named in {where}, which dex does not rewrite. "
            "Rename the uses in this model by hand"
        )


def _refuse_mixed_star(model: _Model, old: str, origins: _Origins) -> None:
    """A star over the renamed column and another input that has, or may have, one of
    the same name leaves the readers below unable to tell which they read."""

    for tree in model.trees or []:
        if not isinstance(tree, exp.Select):
            continue
        found = origins.of_stars(tree)
        if MIXED in found or found >= {RENAMED, OTHER}:
            raise RewriteError(
                f"{model.path}: its `*` brings the renamed column and what is, or may "
                f"be, another input's '{old}'. Name the columns it selects, then "
                "re-run"
            )


def _refuse_other_input(model: _Model, old: str, origins: _Origins) -> None:
    for column in model.columns(old):
        if origins.of_column(column) != RENAMED:
            raise RewriteError(
                f"{model.path}: '{column.sql()}' is not shown to come from the "
                "renamed column: another input of this model has, or may have, a "
                f"column called '{old}'. Rename the uses in this model by hand"
            )
    # An alias over an expression that never reads the column is a column of this
    # model's own that shares the name.
    for tree in model.trees or []:
        for select in tree.find_all(exp.Select):
            for projection in select.expressions:
                if (
                    isinstance(projection, exp.Alias)
                    and projection.alias.casefold() == old.casefold()
                    and not any(
                        column.name.casefold() == old.casefold()
                        for column in projection.find_all(exp.Column)
                    )
                ):
                    raise RewriteError(
                        f"{model.path}: this model computes its own '{old}' beside "
                        "the renamed column. Rename the uses in this model by hand"
                    )


def _refuse_collision(model: _Model, old: str, new: str, destination: _Origins) -> None:
    """Refuse where the new name would name two columns."""

    was, will = old.casefold(), new.casefold()
    for tree in model.trees or []:
        for select in tree.find_all(exp.Select):
            names = [p.alias_or_name.casefold() for p in select.expressions]
            renamed = names.count(was)
            taken = names.count(will)
            star = any(_is_star(p) for p in select.expressions)
            clash = bool(taken and renamed) or bool(taken and star)
            if not clash:
                inputs = _inputs(select)
                clash = len(inputs) > 1 and (
                    any(
                        not column.table and column.name.casefold() in (was, will)
                        for column in select.find_all(exp.Column)
                        if column.find_ancestor(exp.Select) is select
                    )
                    and any(destination.of_input(item) != ABSENT for item in inputs)
                )
            if clash:
                raise RewriteError(
                    f"{model.path}: '{new}' already names a column here, so renaming "
                    f"'{old}' to it would leave two. Settle which one the model "
                    "should keep, by hand"
                )
