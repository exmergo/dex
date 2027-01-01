"""Surgical edits: change the bytes that name a thing, and nothing else.

Every rewrite here is a splice into the original text at offsets a reader
computed, never a round trip through a printer. That is the whole design, and it
is worth being explicit about why, because regenerating is the obvious
alternative and it is wrong for this job.

A propagation plan is reviewed as a diff. Renaming a column across five models by
parsing each one and printing it back out produces five whole-file diffs in which
the actual change is invisible: comments are gone, the author's casing and line
breaks are gone, and every dialect spelling has been normalised to sqlglot's. The
reviewer cannot see what dex did, which defeats the point of proposing rather than
imposing. Splicing produces a diff with exactly the renamed identifiers in it.

Three readers, one per surface, each giving offsets into the *original* text:

- SQL, through ``sqlglot``. Its parse tree carries a byte range on every
  identifier and says what each one is, so a column name is distinguishable from
  the table that qualifies it and from a table that merely shares its spelling.
- YAML, through ``yaml.compose``, whose nodes carry marks. A structural walk
  reaches the scalars that *name* something and leaves descriptions, which may
  well contain the same word, alone.
- Jinja, through ``dbt_project.jinja_regions``, whose calls carry a span for the
  callee and for each resolved argument.

**Every SQL rewrite is checked after the fact** by re-reading the result and
comparing its output columns against what was intended. A splice at a wrong
offset produces SQL that still parses, so the offsets being right is not
something to take on trust.
"""

from __future__ import annotations

import re
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

import sqlglot
import yaml
from sqlglot import expressions as exp

from .. import model_versions as mv
from ..dbt_project import jinja_regions, metric_inputs, physical_column
from ..errors import DexError
from ..guards.pii_meta import entry_meta, says_pii
from ..references import blank_jinja
from ..yaml_items import dump_items
from ..yaml_spans import (
    before_trailing_blanks,
    block_end,
    indent_of,
    sequence_item_span,
    with_leading_comments,
)
from .claims import CLAIM_KEY, without_claim


class RewriteError(DexError):
    """A file dex cannot rewrite without guessing. Always names the file."""


class DecisionNeededError(RewriteError):
    """A rewrite that needs a decision about the model, not a better reader."""


@dataclass
class SqlRewrite:
    """The result of one SQL rewrite.

    ``star`` is not an error and not a silent skip. A model whose outermost
    SELECT projects ``*`` carries every column of its inputs through by
    construction, so a renamed column arrives downstream under its new name with
    no edit at all, and a threaded column arrives the same way. The caller has to
    say that in the plan, which is why it comes back as a fact rather than as a
    zero count.
    """

    content: str
    changed: int = 0
    star: bool = False


def splice(content: str, edits: list[tuple[int, int, str]]) -> str:
    """Replace each half-open ``[start, end)`` range with its text.

    Applied right to left so an earlier edit's offsets are never shifted by a
    later one, and an insertion lands ahead of a range that starts where it does.
    Overlapping ranges are a caller bug rather than an input condition, so they
    are asserted rather than reconciled.
    """

    ordered = sorted(edits, key=lambda edit: edit[:2], reverse=True)
    last_start = len(content) + 1
    out = content
    for start, end, text in ordered:
        if end > last_start:
            raise RewriteError(
                f"overlapping rewrites at {start}-{end}; dex would have produced "
                "a file it could not predict, so nothing was changed"
            )
        last_start = start
        out = out[:start] + text + out[end:]
    return out


# --- SQL ----------------------------------------------------------------------


def _outermost_select(parsed: exp.Expression) -> exp.Select | None:
    """The SELECT whose projections are the model's output columns.

    ``None`` for a set operation, where each branch projects independently and
    there is no single list to read or to add to.
    """

    node: Any = parsed
    while isinstance(node, (exp.With, exp.Subquery)):
        node = node.this
    return node if isinstance(node, exp.Select) else None


def _parse_model(content: str, path: str) -> tuple[str, exp.Expression, exp.Select]:
    """The jinja-blanked SQL, its parse tree, and its outermost SELECT.

    Blanking preserves every offset and newline, so an offset the parse tree
    reports is an offset into the file a human opens. Anything that does not
    reduce to a single SELECT is refused here rather than guessed at, which is
    what makes every caller below able to assume it has a projection list.
    """

    blanked = blank_jinja(content)
    try:
        parsed = sqlglot.parse_one(blanked, read="duckdb")
    except Exception as exc:
        raise RewriteError(
            f"{path}: dex could not parse this model's SQL ({exc}), so it cannot "
            "rewrite it without guessing. Fix the SQL, or make this edit by hand"
        ) from exc
    if parsed is None:
        raise RewriteError(f"{path}: this model's SQL is empty")
    select = _outermost_select(parsed)
    if select is None:
        raise RewriteError(
            f"{path}: this model's outermost statement is a set operation, whose "
            "branches each project their own columns; dex will not guess which "
            "branch a column change belongs in. Make this edit by hand"
        )
    return blanked, parsed, select


def _projects_star(select: exp.Select) -> bool:
    return any(
        isinstance(projection, exp.Star)
        or (
            isinstance(projection, exp.Column) and isinstance(projection.this, exp.Star)
        )
        for projection in select.expressions
    )


def _passes_through(select: exp.Select) -> bool:
    """Whether ``select`` is a bare ``select * from <one relation>``.

    A filter, an ordering, a limit or a ``distinct`` changes which rows reach the
    output and not which columns, so the list beneath is still the model's list.
    A join or a lateral adds the other side's columns to the star, and a grouping
    makes the star something else, so following any of those would put an edit
    in a list the output does not simply mirror.
    """

    if len(select.expressions) != 1 or not isinstance(select.expressions[0], exp.Star):
        return False
    from_ = select.args.get("from_") or select.args.get("from")
    if from_ is None or not isinstance(from_.this, exp.Table):
        return False
    return not any(
        select.args.get(key) for key in ("joins", "laterals", "group", "having")
    )


def _projecting_select(
    parsed: exp.Expression, select: exp.Select, through_ctes: bool
) -> tuple[exp.Select, str | None]:
    """The SELECT that names the model's columns, and the CTE it is the body of.

    Without ``through_ctes`` that is the outermost SELECT and no CTE, which is
    what every caller saw before the option existed. With it, a final
    ``select * from renamed`` is followed into ``renamed``, and on through any
    chain of bare stars, to the first list that names columns: the shape the dbt
    scaffold writes, and the one where a column is added or removed by a person.
    A star over something that is not one of this query's CTEs (a ``source()``,
    a table) stops the walk where it is, so the caller still sees a star.
    """

    if not through_ctes:
        return select, None
    with_ = parsed.args.get("with_") or parsed.args.get("with")
    ctes = {
        cte.alias.lower(): cte.this
        for cte in (with_.expressions if with_ is not None else [])
        if isinstance(cte, exp.CTE) and isinstance(cte.this, exp.Select)
    }
    current, name, seen = select, None, set()
    while _passes_through(current):
        from_ = current.args.get("from_") or current.args.get("from")
        table = from_.this
        target = table.name.lower()
        if table.args.get("db") or target not in ctes or target in seen:
            break
        seen.add(target)
        current, name = ctes[target], target
    return current, name


def output_columns(
    content: str, path: str, *, through_ctes: bool = False
) -> set[str] | None:
    """The lowercased output column names, or ``None`` where a star hides them.

    ``None`` is *unknown*, never *empty*. A caller proving an ancestor has the
    inputs a derivation needs cannot treat a star as proof of anything.
    ``through_ctes`` reads the list a trailing ``select * from <cte>`` mirrors
    (see :func:`_projecting_select`) rather than the star itself.
    """

    _blanked, parsed, outer = _parse_model(content, path)
    select, _cte = _projecting_select(parsed, outer, through_ctes)
    if _projects_star(select):
        return None
    names = set()
    for projection in select.expressions:
        name = projection.alias_or_name
        if not name:
            return None
        names.add(name.lower())
    return names


def rename_column_in_sql(content: str, path: str, old: str, new: str) -> SqlRewrite:
    """Rename every use of column ``old`` in one model's SQL.

    Identifiers are taken from the parse tree rather than from the token stream,
    which is what keeps a table called ``order_id`` and the ``o`` in
    ``o.order_id`` out of the rewrite: the tree says which slot each identifier
    sits in, and only a column's own name and an output alias are renamed.

    A quoted identifier keeps its quotes, because the span covers what is inside
    them.
    """

    _blanked, parsed, select = _parse_model(content, path)
    star = _projects_star(select)

    edits: list[tuple[int, int, str]] = []
    for identifier in parsed.find_all(exp.Identifier):
        parent = identifier.parent
        if parent is None or identifier.name != old:
            continue
        slot = next(
            (key for key, value in parent.args.items() if value is identifier), None
        )
        is_column_name = isinstance(parent, exp.Column) and slot == "this"
        is_output_alias = isinstance(parent, exp.Alias) and slot == "alias"
        if not (is_column_name or is_output_alias):
            continue
        start, end = identifier.meta.get("start"), identifier.meta.get("end")
        if start is None or end is None:
            raise RewriteError(
                f"{path}: dex read a use of '{old}' it could not locate in the "
                "file, so it will not rewrite this model"
            )
        edits.append((start, end + 1, new))

    if not edits:
        return SqlRewrite(content=content, changed=0, star=star)

    rewritten = splice(content, edits)
    _verify_rename(content, rewritten, path, old, new)
    return SqlRewrite(content=rewritten, changed=len(edits), star=star)


def _verify_rename(before: str, after: str, path: str, old: str, new: str) -> None:
    """Re-read the rewritten model and check it says what dex meant it to say.

    A splice at a wrong offset yields SQL that still parses, so this is the only
    thing standing between an offset bug and a plan that looks reviewable and is
    not. Compares the whole output column set rather than only the renamed name,
    so a rewrite that also disturbed a neighbouring column is caught.
    """

    was = output_columns(before, path)
    now = output_columns(after, path)
    if was is None or now is None:
        return
    expected = {new.lower() if name == old.lower() else name for name in was}
    if now != expected:
        raise RewriteError(
            f"{path}: rewriting '{old}' to '{new}' would have produced columns "
            f"{sorted(now)} where {sorted(expected)} was intended, so nothing "
            "was changed. This is a defect in dex; make this edit by hand and "
            "please report it"
        )


def project_column_in_sql(
    content: str,
    path: str,
    expression: str,
    alias: str,
    *,
    through_ctes: bool = False,
) -> SqlRewrite:
    """Add one projection to a model's outermost SELECT.

    Inserted before the top-level ``FROM``, at the indentation the last existing
    projection uses, so a threaded column lands where a human would have put it.

    A model projecting a star is returned untouched: it already carries the
    column, and adding it explicitly would shadow the star's copy with a second
    one of the same name.

    ``through_ctes`` adds to the list a trailing ``select * from <cte>`` mirrors
    instead (see :func:`_projecting_select`). It also counts a bare column as
    already there when any projection reads it, however it is spelled or
    aliased: ``cast(x as ...) as x`` and ``x as x_label`` both mean a person
    already brought the column in, and a second copy beside theirs would be a
    duplicate, not a fix.
    """

    blanked, parsed, outer = _parse_model(content, path)
    select, cte = _projecting_select(parsed, outer, through_ctes)
    if _projects_star(select):
        return SqlRewrite(content=content, changed=0, star=True)
    projected = {(p.alias_or_name or "").lower() for p in select.expressions}
    if alias.lower() in projected:
        return SqlRewrite(content=content, changed=0)
    if through_ctes and expression == alias and _reads(select.expressions, alias):
        return SqlRewrite(content=content, changed=0)
    _refuse_ungrouped(select, path, expression, alias)

    insert_at = _projection_end(blanked, path, cte)
    projection = expression if expression == alias else f"{expression} as {alias}"
    indent = _indent_before(content, insert_at)
    rewritten = splice(content, [(insert_at, insert_at, f",\n{indent}{projection}")])

    now = output_columns(rewritten, path, through_ctes=through_ctes)
    if now is None or alias.lower() not in now:
        raise RewriteError(
            f"{path}: adding '{alias}' did not produce a column called that, so "
            "nothing was changed. This is a defect in dex; make this edit by "
            "hand and please report it"
        )
    return SqlRewrite(content=rewritten, changed=1)


def _refuse_ungrouped(
    select: exp.Select, path: str, expression: str, alias: str
) -> None:
    """Refuse to add a non-aggregate column to an aggregating SELECT.

    A model with a ``GROUP BY`` projects one row per group, so a bare column added
    to it is neither grouped nor aggregated and the query is invalid. Which of the
    two it should become is a question about what the model *means*: grouping by
    it changes the grain, aggregating it picks one value out of many, and dex
    cannot know which was wanted. Refusing and naming both options is the honest
    move, and it fails here rather than at ``dbt run``.

    An aggregate expression is admitted, because that one needs no decision.
    """

    if not select.args.get("group"):
        return
    try:
        added = sqlglot.parse_one(expression, read="duckdb")
    except Exception:
        added = None
    if added is not None and list(added.find_all(exp.AggFunc)):
        return
    raise DecisionNeededError(
        f"{path}: this model groups its rows, so '{alias}' cannot simply be "
        "added to it. Decide what it means here: add it to the GROUP BY to make "
        "it part of the grain, or wrap it in an aggregate (min, max, any_value) "
        "to pick one value per group. dex will not choose that for you"
    )


def _projection_spans(
    blanked: str, path: str, cte: str | None = None
) -> list[tuple[int, int]]:
    """The span of each projection in the outermost SELECT, in source order.

    Read off the token stream rather than the parse tree because a projection is
    not always an identifier: ``1 as n`` and ``count(*)`` carry no span the tree
    would report, and removing one means removing all of its text, not the part
    that happens to be a name.

    Depth tracking is what keeps a CTE's own ``SELECT``/``FROM`` and every
    subquery's out of this: only the top-level pair bounds the list, and only a
    top-level comma separates it. Positionally aligned with
    ``select.expressions``, since both are in source order.

    ``cte`` reads the list inside that CTE's body instead, measured the same way
    from inside its parentheses. Token offsets are offsets into the whole file,
    so the spans need no translating either way.
    """

    try:
        tokens = sqlglot.tokenize(blanked)
    except Exception as exc:
        raise RewriteError(f"{path}: dex could not read this model's SQL") from exc
    if cte is not None:
        tokens = _cte_body(tokens, cte, path)

    depth = 0
    inside: list[Any] = []
    started = False
    for token in tokens:
        if token.token_type is sqlglot.TokenType.L_PAREN:
            depth += 1
        elif token.token_type is sqlglot.TokenType.R_PAREN:
            depth -= 1
        elif depth == 0 and token.token_type is sqlglot.TokenType.SELECT:
            inside, started = [], True
            continue
        elif depth == 0 and started and token.token_type is sqlglot.TokenType.FROM:
            break
        if started:
            inside.append((token, depth))

    if not started:
        raise RewriteError(
            f"{path}: dex could not find this model's column list, so it will "
            "not change it"
        )

    spans: list[tuple[int, int]] = []
    current: list[Any] = []
    for token, token_depth in inside:
        if token_depth == 0 and token.token_type is sqlglot.TokenType.COMMA:
            if current:
                spans.append((current[0].start, current[-1].end + 1))
            current = []
            continue
        current.append(token)
    if current:
        spans.append((current[0].start, current[-1].end + 1))
    return spans


def _cte_body(tokens: list[Any], cte: str, path: str) -> list[Any]:
    """The tokens between the parentheses of ``<cte> as ( ... )``.

    Matched at the depth a ``with`` list sits at, so a subquery aliased the same
    way inside some other CTE is never mistaken for it.
    """

    depth = 0
    for index, token in enumerate(tokens):
        if token.token_type is sqlglot.TokenType.L_PAREN:
            depth += 1
        elif token.token_type is sqlglot.TokenType.R_PAREN:
            depth -= 1
        elif (
            depth == 0
            and token.text.strip('"`').lower() == cte
            and index + 2 < len(tokens)
            and tokens[index + 1].token_type is sqlglot.TokenType.ALIAS
            and tokens[index + 2].token_type is sqlglot.TokenType.L_PAREN
        ):
            inner, level = [], 0
            for candidate in tokens[index + 3 :]:
                if candidate.token_type is sqlglot.TokenType.L_PAREN:
                    level += 1
                elif candidate.token_type is sqlglot.TokenType.R_PAREN:
                    if level == 0:
                        return inner
                    level -= 1
                inner.append(candidate)
            break
    raise RewriteError(
        f"{path}: dex could not find the body of the '{cte}' CTE, so it will not "
        "change its column list"
    )


def _projection_end(blanked: str, path: str, cte: str | None = None) -> int:
    """The offset just past the last projection of the outermost SELECT, or of
    ``cte``'s SELECT when one is named."""

    spans = _projection_spans(blanked, path, cte)
    if not spans:
        raise RewriteError(
            f"{path}: this model projects no columns, so dex has nothing to add to"
        )
    return spans[-1][1]


def unproject_column_in_sql(
    content: str, path: str, column: str, *, through_ctes: bool = False
) -> SqlRewrite:
    """Remove one projection from a model's outermost SELECT.

    The comma that separated it goes with it, chosen from whichever side exists
    so removing the first or the last projection leaves valid SQL either way.

    A model projecting a star is left alone and says so: the column is not named
    there, and dex will not rewrite a star into an explicit list to exclude one
    column, because that would freeze every other column at today's shape.

    ``through_ctes`` removes it from the list a trailing ``select * from <cte>``
    mirrors instead (see :func:`_projecting_select`), and is the mode for a
    column that is *gone upstream* rather than one being retired by choice. Only
    a projection that is the column itself goes, ``status`` or
    ``cast(paid_at as timestamp(6)) as paid_at``: every column it reads is this
    one and it keeps the name. Any other read of the column anywhere in the model
    (``status as order_status``, ``md5(status)``, a ``where`` on it) is refused
    with what it is, because what that logic should become without its input is
    a decision about the model, and deleting it would be making it.
    """

    blanked, parsed, outer = _parse_model(content, path)
    select, cte = _projecting_select(parsed, outer, through_ctes)
    if _projects_star(select):
        if through_ctes:
            # A star the walk could not see past (one over a join) still leaves
            # every list beneath it naming the column, so a read anywhere is
            # refused here exactly as it is below.
            _refuse_hand_written_reads(select, parsed, [], column, blanked, path)
        return SqlRewrite(content=content, changed=0, star=True)

    spans = _projection_spans(blanked, path, cte)
    if len(spans) != len(select.expressions):
        raise RewriteError(
            f"{path}: dex read {len(spans)} column(s) in this model where its "
            f"parser read {len(select.expressions)}, so it will not edit the "
            "list. Make this edit by hand"
        )
    target = column.lower()
    matched = [
        index
        for index, projection in enumerate(select.expressions)
        if (projection.alias_or_name or "").lower() == target
    ]
    if through_ctes:
        _refuse_hand_written_reads(select, parsed, matched, column, blanked, path)
        if matched and not _reads([select.expressions[matched[0]]], target):
            # `'n/a' as status` keeps its name and reads nothing upstream, so the
            # column going away upstream does not touch it.
            matched = []
    if not matched:
        return SqlRewrite(content=content, changed=0)
    if len(spans) == 1:
        raise DecisionNeededError(
            f"{path}: '{column}' is the only column this model projects, so "
            "removing it would leave no query. Delete the model instead"
        )

    index = matched[0]
    start, end = spans[index]
    # Removed by whole lines where the column owns its lines, which is how dbt
    # models are written and what makes the diff read as "this column is gone"
    # rather than as a reflow. A trailing `-- comment` on that line goes with it,
    # because it was a comment about this column.
    region = _own_lines(content, start, end) or (start, end)
    edits = [(region[0], region[1], "")]
    if index + 1 < len(spans):
        comma = content.find(",", end, spans[index + 1][0])
        if comma >= region[1]:
            edits.append((comma, comma + 1, ""))
    else:
        # The last column carries no comma of its own; the one that separated it
        # from the column above has to go or the list ends on a comma.
        comma = content.rfind(",", spans[index - 1][1] - 1, start)
        if 0 <= comma < region[0]:
            edits.append((comma, comma + 1, ""))
    rewritten = splice(content, edits)

    now = output_columns(rewritten, path, through_ctes=through_ctes)
    if now is None or column.lower() in now:
        raise RewriteError(
            f"{path}: removing '{column}' left it still projected, so nothing "
            "was changed. This is a defect in dex; make this edit by hand and "
            "please report it"
        )
    return SqlRewrite(content=rewritten, changed=1)


def _refuse_hand_written_reads(
    select: exp.Select,
    parsed: exp.Expression,
    matched: list[int],
    column: str,
    blanked: str,
    path: str,
) -> None:
    """Refuse a removal that would take, or leave broken, logic a person wrote.

    The one projection that may go is the column itself under its own name; every
    other read of it is named in the refusal so the reader knows what to look at.
    """

    target = column.lower()
    own = select.expressions[matched[0]] if matched else None
    if own is not None and _reads([own], target) and not _only_reads(own, target):
        raise DecisionNeededError(
            f"{path}: '{column}' is projected from an expression that also reads "
            "other columns, so dex removed nothing: what it becomes without "
            f"'{column}' is a decision about the model. Change it by hand or with "
            "`transform plan`"
        )
    owned = (
        {id(node) for node in own.find_all(exp.Column)} if own is not None else set()
    )
    elsewhere = [
        node
        for node in parsed.find_all(exp.Column)
        if node.name.lower() == target and id(node) not in owned
    ]
    if elsewhere:
        raise DecisionNeededError(
            f"{path}: '{column}' is read by hand-written logic in this model "
            f"({_where_read(elsewhere[0], blanked)}), so dex removed nothing: what "
            "that logic becomes without the column is a decision about the model. "
            "Change it by hand or with `transform plan`"
        )


def _reads(projections: list[exp.Expression], column: str) -> bool:
    """Whether any of ``projections`` reads ``column``, under any alias."""

    target = column.lower()
    return any(
        node.name.lower() == target
        for projection in projections
        for node in projection.find_all(exp.Column)
    )


def _only_reads(projection: exp.Expression, column: str) -> bool:
    """Whether every column ``projection`` reads is ``column``, and it reads one."""

    names = {node.name.lower() for node in projection.find_all(exp.Column)}
    return names == {column}


def _where_read(node: exp.Expression, blanked: str) -> str:
    """A short, honest label for where ``node`` sits: the projection it is part
    of, by output name, or the clause that holds it."""

    current: Any = node
    while current.parent is not None:
        parent = current.parent
        if isinstance(parent, exp.Select):
            slot = next(
                (key for key, value in parent.args.items() if value is current), None
            )
            if any(e is current for e in parent.expressions):
                name = current.alias_or_name
                return f"in the projection '{name}'" if name else "in a projection"
            return f"in a {slot.rstrip('_')} clause" if slot else "in the query"
        if isinstance(parent, (exp.Where, exp.Group, exp.Having, exp.Join)):
            return f"in a {parent.key} clause"
        current = parent
    return "in the query"


def _own_lines(content: str, start: int, end: int) -> tuple[int, int] | None:
    """The whole-line span around ``[start, end)``, when nothing else shares it.

    ``None`` when the column sits on a line with other columns, where taking the
    line would take them too. Trailing content is allowed to be a comma and a
    ``--`` comment, since both belong to the column being removed.
    """

    line_start = content.rfind("\n", 0, start) + 1
    if content[line_start:start].strip():
        return None
    line_end = content.find("\n", end)
    line_end = len(content) if line_end < 0 else line_end
    tail = content[end:line_end].strip()
    if tail.startswith(","):
        tail = tail[1:].strip()
    if tail and not tail.startswith("--"):
        return None
    return (line_start, min(line_end + 1, len(content)))


def _indent_before(content: str, offset: int) -> str:
    """The leading whitespace of the line ``offset`` sits on, or four spaces."""

    line_start = content.rfind("\n", 0, offset) + 1
    line = content[line_start:offset]
    indent = line[: len(line) - len(line.lstrip())]
    return indent or "    "


# --- YAML ---------------------------------------------------------------------


@dataclass
class YamlName:
    """One scalar in a YAML file that *names* something, with its exact span.

    ``form`` uses the same vocabulary ``references.Reference.form`` does, so a
    caller deciding which occurrences a given change touches reasons in one set
    of terms across the report and the rewrite. Two forms are the rewrite's
    alone, for a nested semantic ``expr`` a column rename must refuse rather
    than rewrite: ``semantic_expr_computed`` (``name`` is the whole expression),
    ``semantic_expr_implicit`` (a simple metric with no ``expr``, reading the
    column its own name spells), and ``semantic_member_shared`` (a column
    member, or a semantic ``expr``, reused through a YAML anchor, which
    cannot be edited for one occurrence alone).
    """

    name: str
    form: str
    kind: str
    span: tuple[int, int]
    owner: str | None = None
    #: Inside a versioned model's entry, the versions this name applies to, as
    #: :attr:`~..references.Reference.versions` has them (#1126).
    versions: list[str] | None = None
    #: The version whose ``versions:`` item this is written under, or ``None``
    #: at the model's top level.
    version: str | None = None
    #: For a column of another relation (a relationship test's ``field``, a unit
    #: test's fixture row), the ``ref()`` or ``source()`` it is a column of.
    relation: str | None = None
    #: Where a semantic member names its column only by its own name, the offset
    #: an ``expr`` goes at and the text before its value.
    implicit: tuple[int, str] | None = None
    #: Where a column's ``entity`` or ``dimension`` takes the column's name
    #: because it writes no ``name:`` of its own, the splice that states that
    #: name explicitly, so a column rename keeps the member's name (#2101).
    keep: tuple[int, int, str] | None = None


def yaml_names(
    content: str, versioned: Mapping[str, mv.VersionedModel] | None = None
) -> list[YamlName]:
    """Every structural position in one YAML file that names something.

    A structural walk, not a text scan, which is the point: a column's
    ``description`` routinely contains the column's own name and must not be
    rewritten, while a name buried in a test's arguments must be. Mirrors what
    :class:`~..references.ReferenceIndex` reads, so the two cannot drift into
    disagreeing about what a file declares.

    ``versioned`` is the project's versioned models, which places a semantic
    model's columns in the version its ``ref()`` resolves to. A model's own
    versions are read from its entry and need nothing passed.
    """

    try:
        root = yaml.compose(content)
        parsed = yaml.safe_load(content)
    except yaml.YAMLError:
        return []
    if not isinstance(parsed, dict) or root is None:
        return []

    found: list[YamlName] = []
    shared = _shared_node_ids(root)
    for key, node in _mapping(root):
        if key == "unit_tests":
            for entry in _sequence(node):
                _walk_unit_test(entry, found)
        elif key in ("models", "seeds", "snapshots"):
            for entry in _sequence(node):
                _walk_node_entry(entry, found, content, shared)
        elif key == "sources":
            for entry in _sequence(node):
                _walk_source_entry(entry, found, content, shared)
        elif key == "semantic_models":
            for entry in _sequence(node):
                _walk_semantic_model(entry, found, versioned or {}, shared)
        elif key == "metrics":
            for entry in _sequence(node):
                _walk_metric(entry, found)
        elif key in ("vars", "+vars"):
            for name, _value in _mapping(node, spans=True):
                found.append(
                    YamlName(
                        name=name[0], form="project_yml_var", kind="var", span=name[1]
                    )
                )
    for name in found:
        if name.relation is None:
            continue
        name.owner = _relation_target(name.relation)
        label = (
            mv.ref_target(
                name.owner, mv.written_ref_version(name.relation), versioned or {}
            )
            if name.owner is not None and "." not in name.owner
            else None
        )
        name.versions = [label] if label else None
        name.version = None
    for name in found:
        if name.implicit is not None and name.implicit[1].startswith("\n"):
            # On a line of its own, after a comment that shares the name's line.
            end = content.find("\n", name.implicit[0])
            name.implicit = (
                len(content) if end < 0 else end,
                name.implicit[1],
            )
    return found


def _walk_unit_test(entry: Any, found: list[YamlName]) -> None:
    """The columns a unit test's inline rows name. Rows written as SQL, CSV or a
    fixture file are not read here."""

    fields = dict(_mapping(entry))
    model = _scalar_value(fields.get("model"))
    blocks = [
        (_scalar_value(given_fields.get("input")), given_fields.get("rows"))
        for given_fields in (dict(_mapping(g)) for g in _sequence(fields.get("given")))
    ]
    if model:
        expect = dict(_mapping(fields.get("expect")))
        blocks.append((f"ref('{model}')", expect.get("rows")))
    for relation, rows in blocks:
        if relation is None:
            continue
        found.extend(
            YamlName(
                name=name,
                form="unit_test_row",
                kind="column",
                span=span,
                relation=f"ref('{model}')" if relation.strip() == "this" else relation,
            )
            for row in _sequence(rows)
            for (name, span), _value in _mapping(row, spans=True)
        )


def _walk_node_entry(
    entry: Any, found: list[YamlName], content: str, shared: set[int]
) -> None:
    fields = dict(_mapping(entry, merged_keys=True))
    owner = _scalar_value(fields.get("name"))
    parsed = _construct(entry)
    if owner and isinstance(parsed, dict) and mv.version_items(parsed):
        found.append(
            YamlName(
                name=owner,
                form="yaml_model_entry",
                kind="model",
                span=_span(fields["name"]),
            )
        )
        _walk_versioned_entry(parsed, fields, found, owner, content, shared)
        labels = [
            label
            for item in _sequence(fields.get("versions"))
            if (label := _version_label(owner, item)) is not None
        ]
        _walk_nested_semantic(fields, found, owner, content, shared, labels or None)
        return
    if "name" in fields:
        found.append(
            YamlName(
                name=_scalar_value(fields["name"]) or "",
                form="yaml_model_entry",
                kind="model",
                span=_span(fields["name"]),
            )
        )
    # dbt 1.9 YAML snapshots name their parent through ``relation:``. Mirror
    # references._record_snapshot_relation so rename rewrites the call the same
    # way it rewrites a relationship test's ``to:``.
    if "relation" in fields:
        relation_node = fields["relation"]
        target = _relation_target(_scalar_value(relation_node))
        if target is not None:
            found.append(
                YamlName(
                    name=target,
                    form="yaml_snapshot_relation",
                    kind="source" if "." in target else "model",
                    span=_relation_span(relation_node),
                )
            )
    _walk_columns(fields, found, owner, content=content, shared=shared)
    _walk_declaration(fields, found, owner)
    _walk_nested_semantic(fields, found, owner, content, shared)
    for key in ("tests", "data_tests"):
        for test in _sequence(fields.get(key)):
            _walk_test(test, found, owner)


def _walk_nested_semantic(
    fields: dict[str, Any],
    found: list[YamlName],
    owner: str | None,
    content: str,
    shared: set[int],
    versions: list[str] | None = None,
) -> None:
    """The columns a model's nested semantic definitions read (#2101).

    In dbt's latest spec a simple metric and a ``derived_semantics`` dimension
    or entity sit under the model entry, not in a top-level ``semantic_models``
    list, and each reads its column through ``expr``. A bare ``expr`` is a
    ``semantic_expr`` like a measure's, so a column rename rewrites it. A
    computed one, and a simple metric with no ``expr`` at all (which reads the
    column its name spells), are recorded under their own forms so the rename
    can refuse them by line instead of leaving the old name behind. Only a
    simple metric's ``expr`` names a column: a derived metric's names other
    metrics, so it is not read here. The entities and dimensions declared on
    the columns themselves are read with the columns, in
    :func:`_walk_column_semantic`.
    """

    for key, node in fields.items():
        if key == "metrics":
            for item in _sequence(node):
                item_fields = dict(_mapping(item))
                metric_type = (
                    _scalar_value(item_fields.get("type")) or "simple"
                ).lower()
                if metric_type == "simple":
                    _nested_expr(
                        item_fields,
                        found,
                        owner,
                        versions,
                        content,
                        shared,
                        item_shared=id(node) in shared or id(item) in shared,
                        implicit=True,
                    )
        elif key == "derived_semantics":
            derived = dict(_mapping(node))
            for role in ("dimensions", "entities"):
                sequence = derived.get(role)
                for item in _sequence(sequence):
                    _nested_expr(
                        dict(_mapping(item)),
                        found,
                        owner,
                        versions,
                        content,
                        shared,
                        item_shared=(
                            id(node) in shared
                            or id(sequence) in shared
                            or id(item) in shared
                        ),
                    )


def _expr_span(expr_node: Any, column: str | None, content: str) -> tuple[int, int]:
    """A bare ``expr``'s span, narrowed to the column inside a block scalar.

    ``expr: |`` with the column on the next line spans the block header and
    the trailing newline as well, so replacing the whole span would join the
    new name to the key after the block and break the YAML. Narrowing to the
    column itself keeps the block formatting exactly as written.
    """

    start, end = _span(expr_node)
    if column is None or getattr(expr_node, "style", None) not in ("|", ">"):
        return start, end
    body = content.find("\n", start, end)
    if body < 0:
        return start, end
    match = re.search(rf"\b{re.escape(column)}\b", content[body:end], re.IGNORECASE)
    if match is None:
        return start, end
    return body + match.start(), body + match.end()


def _nested_expr(
    item_fields: dict[str, Any],
    found: list[YamlName],
    owner: str | None,
    versions: list[str] | None,
    content: str,
    shared: set[int],
    *,
    item_shared: bool = False,
    implicit: bool = False,
) -> None:
    name = _scalar_value(item_fields.get("name"))
    expr_node = item_fields.get("expr")
    # A null ``expr`` states no expression, as ``_simple_metric_measure``
    # reads it, so the metric reads the column its name spells. Classifying
    # the token instead would rewrite an unrelated ``expr: null`` when a
    # column named ``null`` is renamed, and leave this metric behind.
    if expr_node is None or _null_tagged(expr_node):
        if implicit and name and "name" in item_fields:
            found.append(
                YamlName(
                    name=name,
                    form="semantic_expr_implicit",
                    kind="column",
                    span=_span(item_fields["name"]),
                    owner=owner,
                    versions=versions,
                )
            )
        return
    expr = _scalar_value(expr_node)
    if expr is None:
        return
    column = physical_column({"name": name, "expr": expr})
    if item_shared or id(expr_node) in shared:
        # The expr is written once and read wherever its anchor is reused,
        # so renaming the column here would rename it for every other
        # reader too. Refuse it by line, as a shared member is refused.
        found.append(
            YamlName(
                name=expr,
                form="semantic_member_shared",
                kind="column",
                span=_expr_span(expr_node, column, content),
                owner=owner,
                versions=versions,
            )
        )
        return
    found.append(
        YamlName(
            name=column if column is not None else expr,
            form="semantic_expr" if column is not None else "semantic_expr_computed",
            kind="column",
            span=_expr_span(expr_node, column, content),
            owner=owner,
            versions=versions,
        )
    )


def _walk_declaration(
    fields: dict[str, Any],
    found: list[YamlName],
    owner: str | None,
    versions: list[str] | None = None,
    version: str | None = None,
) -> None:
    """The columns a model's ``meta.dex`` declaration names (#2054): its grain, its
    population's filters and parent key, its assumptions and its partitions."""

    config = dict(_mapping(fields.get("config")))
    for meta in (config.get("meta"), fields.get("meta")):
        dex = dict(_mapping(dict(_mapping(meta)).get("dex")))
        population = dict(_mapping(dex.get("population")))
        named = [
            *_sequence(dex.get("grain")),
            *(
                dict(_mapping(item)).get("column")
                for item in (
                    *_sequence(population.get("filters")),
                    *_sequence(dex.get("assumptions")),
                    dex.get("partitions"),
                )
            ),
        ]
        parent = dict(_mapping(population.get("parent")))
        key = parent.get("key")
        named += [node for node, _v in key.value] if _mapping(key) else []
        found.extend(
            YamlName(
                name=node.value,
                form="yaml_declaration_column",
                kind="column",
                span=_span(node),
                owner=owner,
                versions=versions,
                version=version,
            )
            for node in named
            if isinstance(node, yaml.ScalarNode)
        )
        parent_model = _scalar_value(parent.get("model"))
        if parent_model:
            found.extend(
                YamlName(
                    name=node.value,
                    form="yaml_declaration_column",
                    kind="column",
                    span=_span(node),
                    relation=f"ref('{parent_model}')",
                )
                for _name, node in _mapping(key)
                if isinstance(node, yaml.ScalarNode)
            )


def _walk_source_entry(
    entry: Any, found: list[YamlName], content: str, shared: set[int]
) -> None:
    fields = dict(_mapping(entry))
    source_name = _scalar_value(fields.get("name"))
    for table in _sequence(fields.get("tables")):
        table_fields = dict(_mapping(table))
        table_name = _scalar_value(table_fields.get("name"))
        if source_name and table_name and "name" in table_fields:
            found.append(
                YamlName(
                    name=f"{source_name}.{table_name}",
                    form="definition",
                    kind="source",
                    span=_span(table_fields["name"]),
                )
            )
        owner = f"{source_name}.{table_name}" if source_name and table_name else None
        _walk_columns(table_fields, found, owner, content=content, shared=shared)


def _walk_columns(
    fields: dict[str, Any],
    found: list[YamlName],
    owner: str | None,
    versions: Any = None,
    version: str | None = None,
    test_versions: Any = None,
    content: str = "",
    shared: set[int] | None = None,
) -> None:
    for column in _sequence(fields.get("columns")):
        column_fields = dict(_mapping(column))
        name_node = column_fields.get("name")
        if name_node is None:
            continue
        name = _scalar_value(name_node) or ""
        reached = versions(name) if versions is not None else None
        found.append(
            YamlName(
                name=name,
                form="yaml_column",
                kind="column",
                span=_span(name_node),
                owner=owner,
                versions=reached,
                version=version,
            )
        )
        _walk_column_semantic(
            column_fields,
            name,
            found,
            owner,
            reached,
            version,
            content,
            shared or set(),
        )
        for key in ("tests", "data_tests"):
            for test in _sequence(column_fields.get(key)):
                _walk_test(
                    test,
                    found,
                    owner,
                    test_versions(name) if test_versions is not None else reached,
                    version,
                )


def _dumped_scalar(value: str) -> str:
    """``value`` as YAML writes it, quoted where it would not read as a string."""

    dumped = yaml.safe_dump(
        [value], default_flow_style=True, allow_unicode=True, width=float("inf")
    )
    return dumped.strip()[1:-1]


def _keep_member_name(
    node: Any,
    item_fields: dict[str, Any],
    column: str,
    content: str,
    shared: set[int],
) -> tuple[int, int, str] | None:
    """The splice stating a column member's inherited name explicitly (#2101).

    A mapping with an empty ``name:`` has that value filled in; a flow mapping
    gains ``name:`` first; a block mapping gains it above its first key, at
    that key's indentation. ``None`` where the written ``name:`` is not a
    scalar dex can fill in.
    """

    dumped = _dumped_scalar(column)
    if "name" in item_fields:
        name_node = item_fields["name"]
        if not isinstance(name_node, yaml.ScalarNode) or id(name_node) in shared:
            return None
        start, end = _span(name_node)
        if name_node.style in ("|", ">"):
            # An empty block scalar spans its header and the newline after
            # it, and a comment may sit between them. Replace the header
            # alone, so the newline before the next key survives.
            header = re.match(r"[|>][+-]?[0-9]*|[|>][0-9]*[+-]?", content[start:end])
            if header is None:
                return None
            return start, start + header.end(), dumped
        return start, end, dumped if content[start:end] else f" {dumped}"
    if node.flow_style:
        # An anchor or tag sits before the brace, and the node's start mark
        # points at that, not at the brace itself.
        brace = content.find("{", node.start_mark.index, node.end_mark.index)
        if brace < 0:
            return None
        at = brace + 1
        return at, at, f"name: {dumped}, " if node.value else f"name: {dumped}"
    if not node.value:
        return None
    first_key = node.value[0][0]
    if id(first_key) in shared:
        # The first key was merged in from anchored defaults, so splicing
        # the name above it would state it in the defaults, for every
        # reader of the anchor. Refuse, as a shared member is refused.
        return None
    at = first_key.start_mark.index
    return at, at, f"name: {dumped}\n" + " " * first_key.start_mark.column


def _walk_column_semantic(
    column_fields: dict[str, Any],
    column: str,
    found: list[YamlName],
    owner: str | None,
    versions: list[str] | None,
    version: str | None,
    content: str,
    shared: set[int],
) -> None:
    """The ``entity`` or ``dimension`` a column declares (#2101).

    In dbt's latest spec the member sits on the column entry, written as its
    type alone (``dimension: time``) or as a mapping. With no ``name:`` of its
    own it takes the column's name, so renaming the column would rename the
    member and strand whatever names it, such as ``agg_time_dimension`` or
    ``primary_entity``: the occurrence carries the splice that states the old
    name explicitly, and the member then reads the renamed column by default,
    as a member named after its column does in the older spelling. An explicit
    ``expr`` is read as a nested definition's is: a bare one renames with its
    column, a computed one is recorded so the rename can refuse it by line.
    """

    for key in ("entity", "dimension"):
        node = column_fields.get(key)
        if node is None:
            continue
        if isinstance(node, yaml.ScalarNode):
            start, end = _span(node)
            if id(node) in shared or _null_tagged(node):
                # A null member (`dimension:` with no value, or `~`) states
                # no type to keep, and splicing a typed mapping in its place
                # would write a type YAML never read, or bytes that do not
                # parse. Refuse it by line, as a shared member is refused.
                found.append(
                    YamlName(
                        name=column,
                        form="semantic_member_shared",
                        kind="column",
                        span=(start, end),
                        owner=owner,
                        versions=versions,
                        version=version,
                    )
                )
                continue
            if node.style in ("|", ">"):
                # The span runs through the newline after the block's last
                # line. Splice up to that newline, not over it, or the next
                # key is pulled onto this line.
                end -= len(content[start:end]) - len(content[start:end].rstrip("\n"))
            found.append(
                YamlName(
                    name=column,
                    form="semantic_expr",
                    kind="column",
                    span=(start, end),
                    owner=owner,
                    versions=versions,
                    version=version,
                    keep=(
                        start,
                        end,
                        f"{{type: {_dumped_scalar(node.value.strip())}, "
                        f"name: {_dumped_scalar(column)}}}",
                    ),
                )
            )
            continue
        if not isinstance(node, yaml.MappingNode):
            continue
        item_fields = dict(_mapping(node))
        name_node = item_fields.get("name")
        # A `name:` YAML does not read as a string, such as `~`, states no
        # name, as `_column_element` reads it: the member still takes the
        # column's.
        explicit = (
            _scalar_value(name_node)
            if getattr(name_node, "tag", None) == "tag:yaml.org,2002:str"
            else None
        )
        if not explicit:
            keep = (
                None
                if id(node) in shared
                else _keep_member_name(node, item_fields, column, content, shared)
            )
            found.append(
                YamlName(
                    name=column,
                    form="semantic_expr"
                    if keep is not None
                    else "semantic_member_shared",
                    kind="column",
                    span=_span(node),
                    owner=owner,
                    versions=versions,
                    version=version,
                    keep=keep,
                )
            )
        expr_node = item_fields.get("expr")
        expr = _scalar_value(expr_node)
        # A null ``expr`` states no expression, as an absent one does.
        if expr_node is None or expr is None or _null_tagged(expr_node):
            continue
        if id(node) in shared or id(expr_node) in shared:
            found.append(
                YamlName(
                    name=expr,
                    form="semantic_member_shared",
                    kind="column",
                    span=_span(expr_node),
                    owner=owner,
                    versions=versions,
                    version=version,
                )
            )
            continue
        physical = physical_column({"name": explicit or column, "expr": expr})
        found.append(
            YamlName(
                name=physical if physical is not None else expr,
                form="semantic_expr"
                if physical is not None
                else "semantic_expr_computed",
                kind="column",
                span=_expr_span(expr_node, physical, content),
                owner=owner,
                versions=versions,
                version=version,
            )
        )


def _walk_versioned_entry(
    parsed: dict[str, Any],
    fields: dict[str, Any],
    found: list[YamlName],
    owner: str,
    content: str,
    shared: set[int],
) -> None:
    """A versioned model's columns, each placed in the versions it applies to.

    Mirrors ``ReferenceIndex._scan_versioned_entry``: a top-level column entry
    applies to every version that inherits it, a version's own entries and tests
    to that version, and a name in an ``include`` or ``exclude`` list to the
    versions the top-level entry of that name reaches (#1126). A top-level entry
    with tests also reaches the versions that run them beside an entry of their
    own, since an edit to it moves those tests (#2100).
    """

    _walk_columns(
        fields,
        found,
        owner,
        lambda c: mv.column_entry_versions(parsed, c),
        test_versions=lambda c: mv.column_versions(parsed, c, tests=True),
        content=content,
        shared=shared,
    )
    inheriting = mv.versions_inheriting_tests(parsed)
    for key in ("tests", "data_tests"):
        for test in _sequence(fields.get(key)):
            _walk_test(test, found, owner, inheriting)
    labels = [_version_label(owner, i) for i in _sequence(fields.get("versions"))]
    _walk_declaration(fields, found, owner, [label for label in labels if label])
    for item in _sequence(fields.get("versions")):
        label = _version_label(owner, item)
        if label is None:
            continue
        item_fields = dict(_mapping(item))
        _walk_declaration(item_fields, found, owner, [label], label)
        element = _include_element(item_fields.get("columns"))
        for key, form in (
            ("include", "yaml_version_include"),
            ("exclude", "yaml_version_exclude"),
        ):
            listed = dict(_mapping(element)).get(key) if element is not None else None
            found.extend(
                YamlName(
                    name=node.value,
                    form=form,
                    kind="column",
                    span=_span(node),
                    owner=owner,
                    versions=mv.column_entry_versions(parsed, node.value),
                    version=label,
                )
                for node in _sequence(listed)
                if isinstance(node, yaml.ScalarNode)
            )
        _walk_columns(
            item_fields,
            found,
            owner,
            lambda _c, lb=label: [lb],
            label,
            content=content,
            shared=shared,
        )
        for key in ("tests", "data_tests"):
            for test in _sequence(item_fields.get(key)):
                _walk_test(test, found, owner, [label], label)


def _construct(node: Any) -> Any:
    """The Python value of one composed node, as ``yaml.safe_load`` reads it."""

    if node is None:
        return None
    loader = yaml.SafeLoader("")
    try:
        return loader.construct_document(node)
    except yaml.YAMLError:
        return None
    finally:
        loader.dispose()


def _version_label(base: str, item: Any) -> str | None:
    """``base.v<v>`` for one ``versions:`` item node, or ``None``."""

    parsed = _construct(item)
    if not isinstance(parsed, dict) or "v" not in parsed:
        return None
    return f"{base}.v{mv.version_text(parsed['v'])}"


def _include_element(columns: Any) -> Any:
    """The ``include``/``exclude`` element of a version's ``columns:``."""

    return next(
        (node for node in _sequence(columns) if "include" in dict(_mapping(node))),
        None,
    )


#: Test argument keys whose value names a column. The same set
#: ``references._column_names`` reads, for the same reason: everything else a
#: generic test carries is configuration and names nothing.
_COLUMN_ARG_KEYS = ("field", "column_name", "combination_of_columns", "compare_columns")


def _walk_test(
    test: Any,
    found: list[YamlName],
    owner: str | None,
    versions: list[str] | None = None,
    version: str | None = None,
) -> None:
    if isinstance(test, yaml.ScalarNode):
        found.append(
            YamlName(
                name=test.value, form="yaml_test_ref", kind="macro", span=_span(test)
            )
        )
        return
    for name, body in _mapping(test, spans=True):
        found.append(
            YamlName(name=name[0], form="yaml_test_ref", kind="macro", span=name[1])
        )
        # Since dbt 1.10 a test's inputs sit under `arguments:`, over the keys beside
        # it, as `dbt_project._test_arguments` reads them.
        inputs = dict(_mapping(body))
        inputs.update(_mapping(inputs.get("arguments")))
        related = _scalar_value(inputs.get("to"))
        for key, value in inputs.items():
            if key == "to":
                target = _relation_target(_scalar_value(value))
                if target is not None:
                    found.append(
                        YamlName(
                            name=target,
                            form="yaml_relationship_to",
                            kind="source" if "." in target else "model",
                            span=_relation_span(value),
                        )
                    )
            elif key in _COLUMN_ARG_KEYS:
                carried = (
                    [value] if isinstance(value, yaml.ScalarNode) else _sequence(value)
                )
                found.extend(
                    YamlName(
                        name=node.value,
                        form="yaml_test_column",
                        kind="column",
                        span=_span(node),
                        owner=owner,
                        versions=versions,
                        version=version,
                        relation=related if key == "field" else None,
                    )
                    for node in carried
                    if isinstance(node, yaml.ScalarNode)
                )


def _walk_semantic_model(
    entry: Any,
    found: list[YamlName],
    versioned: Mapping[str, mv.VersionedModel],
    shared: set[int],
) -> None:
    fields = dict(_mapping(entry))
    model_node = fields.get("model")
    owner = None
    versions = None
    if model_node is not None:
        owner = _relation_target(_scalar_value(model_node))
        if owner is not None and "." not in owner:
            label = mv.ref_target(
                owner,
                mv.written_ref_version(_scalar_value(model_node) or ""),
                versioned,
            )
            versions = [label] if label else None
        if owner is not None:
            found.append(
                YamlName(
                    name=owner,
                    form="semantic_model_ref",
                    kind="source" if "." in owner else "model",
                    span=_relation_span(model_node),
                )
            )
    for role, kind in (
        ("entities", "entity"),
        ("dimensions", "dimension"),
        ("measures", "measure"),
    ):
        sequence = fields.get(role)
        for item in _sequence(sequence):
            item_fields = dict(_mapping(item))
            if "name" in item_fields:
                found.append(
                    YamlName(
                        name=_scalar_value(item_fields["name"]) or "",
                        form="semantic_definition",
                        kind=kind,
                        span=_span(item_fields["name"]),
                    )
                )
            written = {key: _scalar_value(value) for key, value in _mapping(item)}
            # A null ``expr`` states no expression, so the member reads the
            # column its name spells. It cannot take the implicit splice,
            # which would leave a second ``expr`` key behind, so it is
            # refused by line below, as a shared member is.
            null_expr = _null_tagged(item_fields.get("expr"))
            if null_expr:
                written["expr"] = None
            column = physical_column(written)
            expr_node = item_fields.get("expr") or item_fields.get("name")
            if column and expr_node is not None:
                item_shared = (
                    null_expr
                    or id(sequence) in shared
                    or id(item) in shared
                    or id(expr_node) in shared
                )
                found.append(
                    YamlName(
                        name=column,
                        form="semantic_member_shared"
                        if item_shared
                        else "semantic_expr",
                        kind="column",
                        span=_span(expr_node),
                        owner=owner,
                        versions=versions,
                        implicit=None
                        if item_fields.get("expr") or item_shared
                        else _after_name(item, expr_node),
                    )
                )


def _after_name(item: Any, name: Any) -> tuple[int, str]:
    """Where an ``expr`` goes in a semantic member that has none."""

    at = name.end_mark.index
    if item.flow_style:
        return at, ", expr: "
    column = next(key.start_mark.column for key, value in item.value if value is name)
    return at, "\n" + " " * column + "expr: "


def _walk_metric(entry: Any, found: list[YamlName]) -> None:
    fields = dict(_mapping(entry))
    if "name" in fields:
        found.append(
            YamlName(
                name=_scalar_value(fields["name"]) or "",
                form="definition",
                kind="metric",
                span=_span(fields["name"]),
            )
        )
    plain = yaml.safe_load(yaml.serialize(entry)) if entry is not None else None
    if not isinstance(plain, dict):
        return
    measures, metrics = metric_inputs(plain)
    wanted = dict.fromkeys(measures, "measure")
    wanted.update(dict.fromkeys(metrics, "metric"))
    for node in _all_scalars(entry):
        kind = wanted.get(node.value)
        if kind is not None:
            found.append(
                YamlName(
                    name=node.value,
                    form=f"metric_input_{kind}",
                    kind=kind,
                    span=_span(node),
                )
            )


def _relation_target(value: str | None) -> str | None:
    """A ``ref()`` / ``source()`` string read as the name it points at."""

    if not isinstance(value, str):
        return None
    text = value if "{{" in value else "{{ " + value + " }}"
    for region in jinja_regions(text)[0]:
        for call in region.calls:
            if call.callee == "ref" and call.args and call.args[-1]:
                return call.args[-1]
            if (
                call.callee == "source"
                and len(call.args) >= 2
                and None not in call.args
            ):
                return f"{call.args[-2]}.{call.args[-1]}"
    return None


def _relation_span(node: Any) -> tuple[int, int]:
    """The span of the *name* inside a ``{{ ref('x') }}`` scalar, not the whole scalar.

    So renaming a model rewrites the argument and leaves the call, the quoting
    and any surrounding text exactly as the author wrote them.
    """

    outer = _span(node)
    text = node.value if isinstance(node, yaml.ScalarNode) else ""
    body = text if "{{" in text else "{{ " + text + " }}"
    shift = outer[0] - (0 if "{{" in text else 3)
    for region in jinja_regions(body)[0]:
        for call in region.calls:
            if call.callee in ("ref", "source") and call.arg_spans:
                span = call.arg_spans[-1]
                if span is not None:
                    return (shift + span[0], shift + span[1])
    return outer


def _shared_node_ids(root: Any) -> set[int]:
    """Ids of composed nodes an alias reuses somewhere in the document.

    ``yaml.compose`` hands back the same node object at an anchor and at
    every alias of it, so a node reached twice is written once and read in
    several places. Editing its span edits every reader. A shared node's
    descendants are shared with it: constructing a mapping expands its
    merge keys in place, so an ``expr`` merged in from anchored defaults
    reaches each reader as the defaults' own node, written once there.
    """

    counts: dict[int, int] = {}
    nodes: dict[int, Any] = {}
    expanded: set[int] = set()
    stack = [root]
    while stack:
        node = stack.pop()
        counts[id(node)] = counts.get(id(node), 0) + 1
        nodes[id(node)] = node
        if id(node) in expanded:
            continue
        expanded.add(id(node))
        if isinstance(node, yaml.MappingNode):
            for key, value in node.value:
                stack.extend((key, value))
        elif isinstance(node, yaml.SequenceNode):
            stack.extend(node.value)
    shared = {node_id for node_id, count in counts.items() if count > 1}
    stack = [nodes[node_id] for node_id in shared]
    while stack:
        node = stack.pop()
        if isinstance(node, yaml.MappingNode):
            children = [child for pair in node.value for child in pair]
        elif isinstance(node, yaml.SequenceNode):
            children = list(node.value)
        else:
            continue
        for child in children:
            if id(child) not in shared:
                shared.add(id(child))
                stack.append(child)
    return shared


def _null_tagged(node: Any) -> bool:
    """Whether a composed node is a YAML null: empty, ``~`` or ``null``."""

    return getattr(node, "tag", None) == "tag:yaml.org,2002:null"


def _mapping(
    node: Any,
    *,
    spans: bool = False,
    merged_keys: bool = False,
    _seen: frozenset[int] = frozenset(),
) -> list[Any]:
    """A mapping node's pairs, optionally following ``<<`` merge keys.

    ``spans`` keys each pair by ``(name, span)``. When ``merged_keys`` is set,
    keys written directly on ``node`` win over merged ones, matching
    ``yaml.safe_load``.
    """

    if not isinstance(node, yaml.MappingNode) or id(node) in _seen:
        return []
    if not merged_keys:
        return [
            ((key.value, _span(key)) if spans else key.value, value)
            for key, value in node.value
            if isinstance(key, yaml.ScalarNode)
        ]
    seen = _seen | {id(node)}
    explicit: list[tuple[yaml.ScalarNode, Any]] = []
    merges: list[Any] = []
    for key, value in node.value:
        if not isinstance(key, yaml.ScalarNode):
            continue
        if key.tag == "tag:yaml.org,2002:merge":
            if isinstance(value, yaml.MappingNode):
                merges.append(value)
            elif isinstance(value, yaml.SequenceNode):
                merges.extend(
                    item for item in value.value if isinstance(item, yaml.MappingNode)
                )
            continue
        explicit.append((key, value))
    present = {key.value for key, _ in explicit}
    pairs = [
        ((key.value, _span(key)) if spans else key.value, value)
        for key, value in explicit
    ]
    for merged in merges:
        for item_key, value in _mapping(
            merged, spans=spans, merged_keys=True, _seen=seen
        ):
            name = item_key[0] if spans else item_key
            if name in present:
                continue
            present.add(name)
            pairs.append((item_key, value))
    return pairs


def _sequence(node: Any) -> list[Any]:
    return list(node.value) if isinstance(node, yaml.SequenceNode) else []


def _all_scalars(node: Any) -> list[yaml.ScalarNode]:
    if isinstance(node, yaml.ScalarNode):
        return [node]
    if isinstance(node, yaml.SequenceNode):
        return [s for item in node.value for s in _all_scalars(item)]
    if isinstance(node, yaml.MappingNode):
        return [s for _key, value in node.value for s in _all_scalars(value)]
    return []


def _scalar_value(node: Any) -> str | None:
    return node.value if isinstance(node, yaml.ScalarNode) else None


def _span(node: Any) -> tuple[int, int]:
    """A scalar's span, narrowed past its quotes so the quoting style survives."""

    start, end = node.start_mark.index, node.end_mark.index
    return (start, end)


@dataclass
class YamlBlock:
    """A whole YAML declaration, spanning every line it occupies.

    Distinct from :class:`YamlName`, which spans only the scalar that names the
    thing. A rename edits the name; a removal has to take the block, and the
    block is what carries the tests, the description and the meta that only
    existed to describe what is being removed.

    ``span`` covers the entry's own lines including its ``- `` bullet and its
    trailing newline, so splicing it out leaves neither a stranded bullet nor a
    blank line where the entry was. In a flow-style list or mapping, where the
    entry can share its line, it is what :func:`_flow_spans` gives (#2170).
    """

    name: str
    form: str
    kind: str
    span: tuple[int, int]
    owner: str | None = None
    #: As on :class:`YamlName`: the versions a column entry of a versioned
    #: model applies to, and the version it is written under.
    versions: list[str] | None = None
    version: str | None = None


def yaml_blocks(content: str, *, versions: bool = False) -> list[YamlBlock]:
    """Every removable declaration in one YAML file, with its full span.

    The set a removal needs, and no more: a model, seed or snapshot entry, a
    column entry, a source table entry, a semantic definition, a metric, and a
    declared var. Anything else is either not removable on its own or is reached
    by removing one of these.

    ``versions`` also returns the column entries a versioned model's versions
    write under ``versions:`` (#1126), which only a caller that reads
    :attr:`YamlBlock.version` can tell from the model's top-level columns.
    """

    try:
        root = yaml.compose(content)
    except yaml.YAMLError:
        return []
    if not isinstance(root, yaml.MappingNode):
        return []

    found: list[YamlBlock] = []
    for key, node in _mapping(root):
        if key in ("models", "seeds", "snapshots"):
            for entry, span in _entries(content, node):
                fields = dict(_mapping(entry, merged_keys=True))
                name = _scalar_value(fields.get("name"))
                if name:
                    found.append(YamlBlock(name, "yaml_model_entry", "model", span))
                parsed = _construct(entry)
                if not (name and isinstance(parsed, dict) and mv.version_items(parsed)):
                    found.extend(_column_blocks(content, fields, name))
                    continue
                for block in _column_blocks(content, fields, name):
                    block.versions = mv.column_entry_versions(parsed, block.name)
                    found.append(block)
                if not versions:
                    continue
                for item in _sequence(fields.get("versions")):
                    label = _version_label(name, item)
                    if label is None:
                        continue
                    for block in _column_blocks(content, dict(_mapping(item)), name):
                        block.versions = [label]
                        block.version = label
                        found.append(block)
        elif key == "sources":
            for entry in _sequence(node):
                fields = dict(_mapping(entry))
                source_name = _scalar_value(fields.get("name"))
                for table, span in _entries(content, fields.get("tables")):
                    table_fields = dict(_mapping(table))
                    table_name = _scalar_value(table_fields.get("name"))
                    owner = (
                        f"{source_name}.{table_name}"
                        if source_name and table_name
                        else None
                    )
                    if owner:
                        found.append(YamlBlock(owner, "definition", "source", span))
                    found.extend(_column_blocks(content, table_fields, owner))
        elif key == "metrics":
            for entry, span in _entries(content, node):
                name = _scalar_value(dict(_mapping(entry)).get("name"))
                if name:
                    found.append(YamlBlock(name, "definition", "metric", span))
        elif key in ("vars", "+vars") and isinstance(node, yaml.MappingNode):
            if node.flow_style:
                spans = _flow_spans(content, node)
            else:
                spans = [_pair_span(content, _span(k), v) for k, v in node.value]
            for (name_node, _value), span in zip(node.value, spans, strict=True):
                name = _scalar_value(name_node)
                if name is not None:
                    found.append(YamlBlock(name, "project_yml_var", "var", span))
    return found


def _column_blocks(
    content: str, fields: dict[str, Any], owner: str | None
) -> list[YamlBlock]:
    blocks = []
    for column, span in _entries(content, fields.get("columns")):
        name = _scalar_value(dict(_mapping(column)).get("name"))
        if name:
            blocks.append(YamlBlock(name, "yaml_column", "column", span, owner))
    return blocks


def _entries(content: str, node: Any) -> list[tuple[Any, tuple[int, int]]]:
    """Each entry of a list, with the span that removes it and no sibling.

    The list's own style decides, not the entry's: ``- {name: a}`` in a block
    list goes as a line, since its own text alone would leave a bare ``-``.
    """

    items = _sequence(node)
    if items and node.flow_style:
        return list(zip(items, _flow_spans(content, node), strict=True))
    return [(item, _entry_span(content, item)) for item in items]


_FLOW_OPENS = (yaml.FlowSequenceStartToken, yaml.FlowMappingStartToken)
_FLOW_CLOSES = (yaml.FlowSequenceEndToken, yaml.FlowMappingEndToken)


def _flow_spans(content: str, node: Any) -> list[tuple[int, int]]:
    """Where each entry of a flow-style list or mapping starts and stops.

    Measured from the tokens between the brackets rather than from the entries'
    nodes, because an alias's node carries the position of its original.
    """

    base = node.start_mark.index
    entries: list[tuple[int, int, int | None]] = []
    depth = 0
    for token in yaml.scan(content[base : node.end_mark.index], yaml.SafeLoader):
        start, end = base + token.start_mark.index, base + token.end_mark.index
        if isinstance(token, _FLOW_CLOSES):
            depth -= 1
        if depth == 1 and isinstance(token, yaml.FlowEntryToken):
            entries[-1] = (*entries[-1][:2], start)
        elif depth and (not entries or entries[-1][2] is not None):
            entries.append((start, end, None))
        elif depth:
            entries[-1] = (entries[-1][0], end, None)
        if isinstance(token, _FLOW_OPENS):
            depth += 1
    previous = [None, *(comma for _start, _end, comma in entries)]
    return [
        _flow_entry_span(content, *entry, before)
        for entry, before in zip(entries, previous, strict=False)
    ]


#: The rest of a line that holds nothing more, and the blank lines after it.
_LINE_DONE = re.compile(r"[ \t]*(?:#[^\n]*)?\n(?:[ \t]*\n)*")


def _flow_entry_span(
    content: str, start: int, end: int, comma: int | None, before: int | None
) -> tuple[int, int]:
    """One flow-style entry's own text and one comma, and no sibling's text.

    ``comma`` is the one after the entry and ``before`` the one ahead of it. An
    entry with its lines to itself goes as whole lines, as a block entry does;
    the comma that then trails the entry above is valid YAML. One that opens its
    line takes the comments between it and a comma on a later line.
    """

    def opens_line(at: int) -> bool:
        return not content[content.rfind("\n", 0, at) + 1 : at].strip()

    stop = end if comma is None else comma + 1
    if before is not None and not content[before + 1 : start].strip():
        # Nothing but space is in between, so no comment goes with the comma.
        if comma is None:
            whole_lines = opens_line(start) and _LINE_DONE.match(content, stop)
            take_before = not whole_lines
        else:
            # `, {name: b}` on its line: the comma on the next line is the next's.
            take_before = not opens_line(start) and "\n" in content[end:comma]
        if take_before:
            start, stop = before, end
    done = _LINE_DONE.match(content, stop)
    if done and opens_line(start):
        return (content.rfind("\n", 0, start) + 1, done.end())
    after = len(content) - len(content[stop:].lstrip(" \t"))
    if not opens_line(start) and (done or content[after] in "]}"):
        return (len(content[:start].rstrip(" \t")), stop)
    return (start, after)


def removal_start(content: str, block: YamlBlock) -> int:
    """Where removing ``block`` begins: above the comments written on it.

    A comment above a line the entry only shares is about the whole line, or
    about the list that opens on it, so it stays.
    """

    start, end = block.span
    if end < len(content) and content[end - 1] != "\n":
        return start
    return with_leading_comments(content, start)


def sole_column_removal(
    content: str, span: tuple[int, int], start: int
) -> tuple[int, int, str] | None:
    """The splice leaving ``columns: []``, when the entry at ``span`` is the only
    one in its list; ``start`` is where its plain removal would begin. A bare
    ``columns:`` parses as None, which dbt refuses."""

    declared = []
    pending = [yaml.compose(content)]
    while pending:
        node = pending.pop()
        if not isinstance(node, yaml.MappingNode):
            continue
        for key, value in node.value:
            name = getattr(key, "value", None)
            if name == "columns" and isinstance(value, yaml.SequenceNode):
                declared.append((key, value))
            elif name in _HOLDS_COLUMNS:
                # Nothing else is walked: `meta` may have a `columns` key too.
                pending.extend(_sequence(value))
    for key, value in declared:
        if len(value.value) != 1 or _entries(content, value)[0][1] != span:
            continue
        if sum(other is value for _, other in declared) > 1:
            raise RewriteError(
                "columns: this list is shared through a YAML alias, so emptying it "
                "would change every entry that reuses it. Make this edit by hand"
            )
        if value.flow_style:
            opening = content.index("[", value.start_mark.index)
            return (opening, value.end_mark.index, "[]")
        # Insert before any comment, after any anchor on the key line.
        line = content[key.end_mark.index :].split("\n", 1)[0]
        at = key.end_mark.index + len(re.split(r"\s+#", line)[0].rstrip())
        return (at, span[1], " []" + content[at:start])
    return None


_HOLDS_COLUMNS = frozenset(
    {"models", "seeds", "snapshots", "analyses", "sources", "tables", "versions"}
)


def stop_inheriting_column(
    content: str,
    base: str,
    label: str,
    column: str,
    new: str | None,
    *,
    copied_from: str | None = None,
) -> list[tuple[int, int, str]]:
    """Splices that stop version ``label`` inheriting the top-level ``column``.

    For a change to one version of a column every version shares through
    ``include`` (#1126): the top-level entry stays for the others, and this
    version drops it from its ``include`` list, or adds it to its ``exclude``
    list, or gains an ``include: all`` element excluding it. With ``new`` the
    version also declares its own entry, a copy of the top-level one under the
    new name, so the rename carries its description, tests and meta. The copy is
    read from ``copied_from`` where it is given: the same file with what else the
    rename changes inside that entry already changed.

    Only block-style YAML is edited. A flow-style entry shares its lines with
    what is not being changed, so it is refused rather than rewritten.
    """

    where = f"'{label}' in the YAML entry of '{base}'"
    try:
        root = yaml.compose(content)
    except yaml.YAMLError as exc:
        raise RewriteError(f"{where}: the YAML did not parse") from exc
    entry = _model_entry(root, base)
    if entry is None:
        raise RewriteError(f"{where}: dex could not find the entry")
    fields = dict(_mapping(entry))
    item = next(
        (
            node
            for node in _sequence(fields.get("versions"))
            if _version_label(base, node) == label
        ),
        None,
    )
    top = _top_level_column(entry, column)
    if item is None or top is None:
        raise RewriteError(f"{where}: dex could not find the version or the column")
    for node in (entry, fields.get("versions"), item, fields.get("columns")):
        if getattr(node, "flow_style", False):
            raise RewriteError(
                f"{where} is written in flow style, and dex only splices "
                "block-style YAML. Make this edit by hand"
            )
    own = None
    if new is not None:
        if copied_from is not None:
            entry = _model_entry(yaml.compose(copied_from), base)
        copied = _construct(_top_level_column(entry, column))
        own = {"name": new, **{k: v for k, v in copied.items() if k != "name"}}

    edits: list[tuple[int, int, str]] = []
    item_fields = dict(_mapping(item))
    columns = item_fields.get("columns")
    if columns is None:
        line_start = content.rfind("\n", 0, item.start_mark.index) + 1
        end = before_trailing_blanks(
            content, block_end(content, line_start, indent_of(content, line_start))
        )
        block = {"columns": [{"include": "all", "exclude": [column]}]}
        if own is not None:
            block["columns"].append(own)
        edits.append((end, end, dump_items(block, item.start_mark.column)))
        return _merged(content, edits)
    if (
        not isinstance(columns, yaml.SequenceNode)
        or columns.flow_style
        or not columns.value
    ):
        raise RewriteError(
            f"{where}: its `columns:` is not a block-style list, and dex only "
            "splices block-style YAML. Make this edit by hand"
        )
    dash = _dash_indent(content, columns.value[0], where)
    element = _include_element(columns)
    if element is None:
        first = with_leading_comments(
            content, content.rfind("\n", 0, columns.value[0].start_mark.index) + 1
        )
        edits.append(
            (first, first, dump_items([{"include": "all", "exclude": [column]}], dash))
        )
    else:
        edits.extend(_exclude_from(content, element, column, where))
    if own is not None:
        last = columns.value[-1]
        line_start = content.rfind("\n", 0, last.start_mark.index) + 1
        end = before_trailing_blanks(content, block_end(content, line_start, dash))
        edits.append((end, end, dump_items([own], dash)))
    return _merged(content, edits)


#: The reference form of a name in a version's ``include`` or ``exclude`` list.
_LIST_FORMS = {"include": "yaml_version_include", "exclude": "yaml_version_exclude"}


def version_list_removals(
    content: str, base: str, column: str
) -> list[tuple[str, tuple[int, int, str]]]:
    """``(form, splice)`` taking ``column`` out of every version's ``include``
    and ``exclude`` lists, for a removal of the top-level entry they name."""

    try:
        root = yaml.compose(content)
    except yaml.YAMLError:
        return []
    entry = _model_entry(root, base)
    if entry is None:
        return []
    out = []
    for item in _sequence(dict(_mapping(entry)).get("versions")):
        element = _include_element(dict(_mapping(item)).get("columns"))
        if element is None:
            continue
        for key, value in element.value:
            if _scalar_value(key) not in _LIST_FORMS or not isinstance(
                value, yaml.SequenceNode
            ):
                continue
            target = next((n for n in value.value if _scalar_value(n) == column), None)
            if target is not None:
                out.append(
                    (
                        _LIST_FORMS[key.value],
                        _list_item_removal(content, key, value, target, base),
                    )
                )
    return out


def _model_entry(root: Any, base: str) -> Any:
    """The ``models:`` entry named ``base`` in a composed document, or ``None``."""

    for key, node in _mapping(root):
        if key != "models":
            continue
        for entry in _sequence(node):
            if _scalar_value(dict(_mapping(entry)).get("name")) == base:
                return entry
    return None


def _top_level_column(entry: Any, column: str) -> Any:
    """The top-level ``columns:`` item named ``column``, or ``None``."""

    return next(
        (
            node
            for node in _sequence(dict(_mapping(entry)).get("columns"))
            if _scalar_value(dict(_mapping(node)).get("name")) == column
        ),
        None,
    )


def _dash_indent(content: str, item: Any, where: str) -> int:
    """The column of the dash that opens a block-sequence item."""

    span = sequence_item_span(content, item.start_mark.index)
    if span is None:
        raise RewriteError(
            f"{where}: a list item shares its line with another, and dex only "
            "splices one item per line. Make this edit by hand"
        )
    return indent_of(content, span[0])


def _exclude_from(
    content: str, element: Any, column: str, where: str
) -> list[tuple[int, int, str]]:
    """Splices that make one ``include``/``exclude`` element drop ``column``."""

    if element.flow_style:
        raise RewriteError(
            f"{where}: its `include` element is written in flow style, and dex "
            "only splices block-style YAML. Make this edit by hand"
        )
    pairs = {_scalar_value(key): (key, value) for key, value in element.value}
    include_key, include = pairs["include"]
    if isinstance(include, yaml.SequenceNode):
        target = next((n for n in include.value if _scalar_value(n) == column), None)
        if target is None:
            return []
        return [_list_item_removal(content, include_key, include, target, where)]
    if "exclude" not in pairs:
        line_start = content.rfind("\n", 0, element.start_mark.index) + 1
        end = before_trailing_blanks(
            content, block_end(content, line_start, indent_of(content, line_start))
        )
        return [
            (end, end, dump_items({"exclude": [column]}, element.start_mark.column))
        ]
    _key, exclude = pairs["exclude"]
    if not isinstance(exclude, yaml.SequenceNode):
        raise RewriteError(
            f"{where}: its `exclude` is not a list. Make this edit by hand"
        )
    if exclude.flow_style:
        close = exclude.end_mark.index - 1
        if content[close] != "]":
            raise RewriteError(f"{where}: dex could not read its `exclude` list")
        return [(close, close, (", " if exclude.value else "") + column)]
    last = exclude.value[-1]
    line_start = content.rfind("\n", 0, last.start_mark.index) + 1
    indent = indent_of(content, line_start)
    end = before_trailing_blanks(content, block_end(content, line_start, indent))
    return [(end, end, dump_items([column], indent))]


def _list_item_removal(
    content: str, key: Any, sequence: Any, item: Any, where: str
) -> tuple[int, int, str]:
    """The splice taking one scalar out of a list, leaving ``[]`` for the last."""

    kept = [node for node in sequence.value if node is not item]
    if sequence.flow_style:
        text = ", ".join(
            content[node.start_mark.index : node.end_mark.index] for node in kept
        )
        return (sequence.start_mark.index, sequence.end_mark.index, f"[{text}]")
    span = sequence_item_span(content, item.start_mark.index)
    if span is None:
        raise RewriteError(
            f"{where}: a list item shares its line with another, and dex only "
            "splices one item per line. Make this edit by hand"
        )
    end = before_trailing_blanks(content, span[1])
    if kept:
        return (span[0], end, "")
    newline = "\n" if content[end - 1 : end] == "\n" else ""
    return (key.end_mark.index, end, ": []" + newline)


def _merged(
    content: str, edits: list[tuple[int, int, str]]
) -> list[tuple[int, int, str]]:
    """Insertions at one offset folded into one, in the order they were made.

    ``splice`` applies equal offsets right to left, which would put the second
    insertion ahead of the first. An inserted line is given the line break it
    needs where it lands at the end of a file that has none.
    """

    out: list[tuple[int, int, str]] = []
    inserted: dict[int, int] = {}
    for start, end, text in edits:
        if start != end:
            out.append((start, end, text))
            continue
        if start in inserted:
            position = inserted[start]
            out[position] = (start, end, out[position][2] + text)
            continue
        if text.endswith("\n") and start and content[start - 1] != "\n":
            text = "\n" + text
        inserted[start] = len(out)
        out.append((start, end, text))
    return out


def column_anchor(content: str, model: str) -> tuple[int, str] | None:
    """Where a new column entry goes under ``model``, and the indent to write it at.

    The indent is read from the entries already there rather than assumed, because
    this runs against files dex did not write. A model declaring no columns has no
    precedent to read and no contract to keep current, so it answers ``None``
    rather than inventing one.

    The offset is backed up over trailing blank lines: :func:`block_end` walks
    past them to find the next line with content, so the raw span end sits *after*
    the separator a human put before the next key, and an insertion there lands the
    new column on the far side of the gap.
    """

    blocks = [
        block
        for block in yaml_blocks(content)
        if block.form == "yaml_column" and block.owner == model
    ]
    if not blocks:
        return None
    last = max(blocks, key=lambda block: block.span[1])
    line_start = content.rfind("\n", 0, last.span[0]) + 1
    indent = content[line_start:][
        : len(content[line_start:]) - len(content[line_start:].lstrip(" "))
    ]
    return (before_trailing_blanks(content, last.span[1]), indent)


@dataclass
class ColumnTests:
    """One column's declared tests, and the spans needed to change the list.

    ``spans`` carries the *scalar* items and a mapping that is exactly the
    unsampled test dex renders. Any other test written as a mapping
    (``- accepted_values: {...}``) is counted in ``values`` under its single key
    and carries no span, so it is never rewritten and never removed: dex changes
    the tests it wrote and leaves configured ones alone.
    """

    key: str | None
    values: list[str]
    spans: dict[str, tuple[int, int]]
    key_span: tuple[int, int] | None
    value_span: tuple[int, int] | None
    items: list[tuple[int, int]]
    entry_span: tuple[int, int]
    bullet_indent: str
    flow: bool
    #: The column is marked as personal data, so a test dex adds to it keeps no
    #: stored failures (#1463).
    personal: bool = False


def column_tests(content: str, model: str, column: str) -> ColumnTests | None:
    """One column's test list, resolved inside that column's own bytes.

    Scoped through :func:`yaml_blocks` first, which bounds the entry by
    indentation. That is what keeps two columns of the same model that both carry
    ``not_null`` from being confused for each other: the search never leaves the
    one column's span, so the ambiguity cannot arise rather than being resolved.
    """

    try:
        root = yaml.compose(content)
    except yaml.YAMLError:
        return None
    entry_span = next(
        (
            block.span
            for block in yaml_blocks(content)
            if block.form == "yaml_column"
            and block.owner == model
            and block.name == column
        ),
        None,
    )
    if entry_span is None:
        return None
    line = content[entry_span[0] :]
    bullet_indent = line[: len(line) - len(line.lstrip(" "))]

    node = _column_node(root, model, column)
    personal = node is not None and says_pii(entry_meta(_construct(node)))
    for key in ("tests", "data_tests"):
        listed = dict(_mapping(node, spans=True)) if node is not None else {}
        found = next((v for k, v in listed.items() if k[0] == key), None)
        if found is None:
            continue
        key_span = next(k[1] for k in listed if k[0] == key)
        values: list[str] = []
        spans: dict[str, tuple[int, int]] = {}
        items: list[tuple[int, int]] = []
        for item in _sequence(found):
            if isinstance(item, yaml.ScalarNode):
                values.append(item.value)
                spans[item.value] = _span(item)
                items.append(_span(item))
            else:
                named = [name for name, _body in _mapping(item)]
                values.append(named[0] if named else "")
                items.append((item.start_mark.index, item.end_mark.index))
                # The unsampled test dex rendered is dex's to move; any other
                # mapping is someone's configuration and stays hands-off.
                if named and is_unsampled_render(_construct(item), named[0]):
                    spans[named[0]] = items[-1]
        return ColumnTests(
            key=key,
            values=values,
            spans=spans,
            key_span=key_span,
            value_span=(found.start_mark.index, found.end_mark.index),
            items=items,
            entry_span=entry_span,
            bullet_indent=bullet_indent,
            flow=bool(getattr(found, "flow_style", False)),
            personal=personal,
        )
    return ColumnTests(
        key=None,
        values=[],
        spans={},
        key_span=None,
        value_span=None,
        items=[],
        entry_span=entry_span,
        bullet_indent=bullet_indent,
        flow=False,
        personal=personal,
    )


NO_STORED_FAILURES: dict[str, Any] = {
    "store_failures": False,
    "store_failures_as": "ephemeral",
}
"""The config a test on a personal-data column carries (#1463). dbt applies
``store_failures_as`` after the configs merge and lets it override
``store_failures`` at every level, so a project's ``+store_failures_as: table``
would store the failures despite ``store_failures: false``; the test's own
``ephemeral`` is the more specific setting and wins. ``store_failures: false``
stays for a dbt that predates ``store_failures_as``."""


def _unsampled(
    name: str, *, claim: str | None = None, personal: bool = False, **body: Any
) -> dict[str, Any]:
    """A rendered test that tells Elementary to keep no sample of its failing rows.

    A failing ``not_null``, ``unique`` or ``relationships`` test returns key
    values, and Elementary's test materialization copies up to
    ``test_sample_row_count`` of them into ``test_result_rows``. Its
    ``disable_test_samples`` meta flag turns that off for this test (from package
    0.20.0) and does nothing where Elementary is not installed. It sits under
    ``config``: Elementary reads either spelling, and dbt 1.12 warns on a test's
    top-level ``meta`` (``PropertyMovedToConfigDeprecation``).

    ``claim`` is the id of the declared fact the test checks (#1448), written
    beside the flag as ``config.meta.dex.claim``. A test that checks no declared
    fact (one the scaffold or ``maintain reconcile`` adds) carries none.

    ``personal`` is for a column marked as personal data (#1463): the test also
    carries :data:`NO_STORED_FAILURES`. The built-ins stay dbt's own, which
    every tool reads by name, so a failure still returns the failing values. A
    test's own ``store_failures`` beats the project's and dbt's
    ``--store-failures`` flag, but not a ``store_failures_as`` set anywhere,
    which dbt applies last; the test's own ``store_failures_as: ephemeral`` is
    the most specific of those, so none of the values is copied into an audit
    table.
    """

    meta: dict[str, Any] = {"disable_test_samples": True}
    if claim is not None:
        meta["dex"] = {CLAIM_KEY: claim}
    config: dict[str, Any] = dict(NO_STORED_FAILURES) if personal else {}
    return {name: {**body, "config": {**config, "meta": meta}}}


def generated_spec(
    name: str,
    *,
    cadence: str,
    claim: str,
    arguments: Mapping[str, Any] | None = None,
    test_name: str | None = None,
) -> dict[str, Any]:
    """A generated test as a declaration renders it (#1449).

    The built-ins' shape (:func:`_unsampled`: the sampling flag and the claim)
    plus the kind's cadence as a dbt tag, under ``config`` where dbt reads a
    test's tags, so ``dbt build --select tag:dex_scheduled`` selects it. The
    generic test's arguments go under ``arguments:``, dbt's spelling from 1.10.
    ``test_name`` is the dbt test ``name``, where the kind names its tests
    rather than letting dbt build a name from the arguments (#1458).
    """

    [(_, rendered)] = _unsampled(name, claim=claim).items()
    body: dict[str, Any] = {"name": test_name} if test_name else {}
    if arguments:
        body["arguments"] = dict(arguments)
    return {name: {**body, "config": {"tags": [cadence], **rendered["config"]}}}


def is_unsampled_render(test: Any, name: str) -> bool:
    """Whether a parsed test entry is exactly the test Dex renders as ``name``,
    with or without a claim id, and with or without the config that stores no
    failures a column marked as personal data adds (#1463): the shape Dex may
    move, remove or claim."""

    unclaimed = without_claim(test)
    return unclaimed in (_unsampled(name), _unsampled(name, personal=True))


def prevailing_test_key(content: str) -> str:
    """Whether this file spells its tests ``tests`` or ``data_tests``.

    dbt accepts both and a file that already chose one should not gain the other.
    Decided by which spelling more entries use. With no precedent, or a tie,
    ``data_tests``: it is dbt's current key, ``tests`` is a silent alias for it,
    and it is what dex's own scaffold writes. Only a column with no test list
    takes this answer; a list that exists keeps its own key.
    """

    counts = {
        key: len(re.findall(rf"(?<![\w-]){key}:", content))
        for key in ("tests", "data_tests")
    }
    return "tests" if counts["tests"] > counts["data_tests"] else "data_tests"


def column_tests_span(
    content: str, current: ColumnTests, wanted: list[str], *, key: str
) -> tuple[int, int, str] | None:
    """One replacement span that makes ``current`` say ``wanted``.

    Surgical rather than a re-render, so a mapping test sitting in the same list
    survives untouched and a flow list stays on its line. ``None`` when the file
    already says ``wanted``, which is what keeps a no-op out of the plan.
    """

    if current.values == wanted:
        return None
    added = [name for name in wanted if name not in current.values]
    removed = [name for name in current.values if name not in wanted]
    if len(added) + len(removed) != 1:
        raise RewriteError(
            "a test list changes one name at a time; dex would have produced a "
            "file it could not predict, so nothing was changed"
        )

    if removed:
        name = removed[0]
        span = current.spans.get(name)
        if span is None or current.key_span is None or current.value_span is None:
            return None
        if len(current.values) == 1:
            # The whole key goes rather than being left as an empty list, which
            # declares nothing and reads as a test someone deleted the body of.
            start, end = _pair_span(content, current.key_span, None)
            return (start, before_trailing_blanks(content, end), "")
        if current.flow:
            index = current.items.index(span)
            if index > 0:
                return (current.items[index - 1][1], span[1], "")
            return (span[0], current.items[index + 1][0], "")
        start = content.rfind("\n", 0, span[0]) + 1
        end = block_end(content, start, indent_of(content, start))
        return (start, before_trailing_blanks(content, end), "")

    name = added[0]
    # Every test dex adds carries the unsampled flag a declaration renders.
    spec = _unsampled(name, personal=current.personal)
    flow = yaml.safe_dump(spec, default_flow_style=True).strip()
    if current.key is None:
        field_indent = current.bullet_indent + "  "
        at = before_trailing_blanks(content, current.entry_span[1])
        return (at, at, f"{field_indent}{key}: [{flow}]\n")
    if current.value_span is None:
        return None
    if current.flow:
        end = current.value_span[1]
        if content[end - 1] != "]":
            raise RewriteError(
                f"the test list for a column is not closed at {end}; dex would "
                "have produced a file it could not predict, so nothing was changed"
            )
        return (end - 1, end - 1, f", {flow}" if current.values else flow)
    last = max(current.items, key=lambda span: span[1])
    start = content.rfind("\n", 0, last[0]) + 1
    indent = indent_of(content, start)
    at = block_end(content, start, indent)
    return (at, at, dump_items([spec], indent))


def _column_node(root: Any, model: str, column: str) -> Any:
    for key, node in _mapping(root):
        if key not in ("models", "seeds", "snapshots"):
            continue
        for entry in _sequence(node):
            fields = dict(_mapping(entry))
            if _scalar_value(fields.get("name")) != model:
                continue
            for candidate in _sequence(fields.get("columns")):
                candidate_fields = dict(_mapping(candidate))
                if _scalar_value(candidate_fields.get("name")) == column:
                    return candidate
    return None


def _entry_span(content: str, node: Any) -> tuple[int, int]:
    """A block entry's span: its own lines, and none of its sibling's.

    Measured by indentation rather than from the node's marks, because PyYAML's
    ``end_mark`` on a block collection is where the parser stopped reading, which
    is inside the *next* entry. Trusting it makes removing one column take the
    column below it with it, silently, in a file the reviewer sees as one
    deletion.

    The rule is YAML's own: an entry owns every following line indented deeper
    than the line it starts on, and ends at the first line that is not.
    """

    start = node.start_mark.index
    line_start = content.rfind("\n", 0, start) + 1
    indent = len(content[line_start:]) - len(content[line_start:].lstrip(" "))
    return (line_start, block_end(content, line_start, indent))


def _pair_span(content: str, key_span: tuple[int, int], _value: Any) -> tuple[int, int]:
    """A mapping entry's span, by the same indentation rule as a sequence item.

    A block sequence value may be written indentless, its dashes at the key's
    own column (PyYAML's ``safe_dump`` default). Those items belong to the pair,
    so the span runs on over every dash line at the key's column, and over the
    comments at that column between two of them (#1495). A key
    sharing its line with a bullet is measured from the bullet's column, where
    a dash line is the next item of the outer list, so it is left as it was.
    """

    line_start = content.rfind("\n", 0, key_span[0]) + 1
    indent = len(content[line_start:]) - len(content[line_start:].lstrip(" "))
    end = block_end(content, line_start, indent)
    if key_span[0] - line_start != indent:
        return (line_start, end)
    while True:
        # Comments and blank lines at the key's column between two items belong
        # to the list; after its last item they are left to what follows.
        at = end
        while at < len(content):
            newline = content.find("\n", at)
            line = content[at : len(content) if newline < 0 else newline]
            if line.strip() and not (
                indent_of(content, at) == indent and line.lstrip(" ").startswith("#")
            ):
                break
            at += len(line) + 1
        if not (
            at < len(content)
            and indent_of(content, at) == indent
            and re.match(r"-(\s|$)", content[at + indent :])
        ):
            return (line_start, end)
        end = block_end(content, at, indent)


def narrow_quotes(content: str, span: tuple[int, int]) -> tuple[int, int]:
    """``span`` without its surrounding quote characters, if it has any."""

    start, end = span
    if (
        end - start >= 2
        and content[start] == content[end - 1]
        and content[start] in "'\""
    ):
        return (start + 1, end - 1)
    return span


# --- Jinja --------------------------------------------------------------------


@dataclass
class JinjaName:
    """One name written inside a jinja call, with the span of that name alone."""

    name: str
    form: str
    kind: str
    span: tuple[int, int]
    node: str | None = None


#: dbt's own callees, which name nothing a project can rename. `config()`
#: configures the node it sits in; the other three are read as their own kinds.
_BUILTINS = frozenset({"ref", "source", "var", "config"})

#: Statement keywords that *define* rather than call. Renaming a macro has to
#: rewrite its definition too, so these are reported, distinguished by form.
_DEFINING = ("macro", "test", "materialization")


def jinja_names(content: str, node: str | None = None) -> list[JinjaName]:
    """Every name a jinja call in ``content`` refers to, with its exact span.

    Argument spans cover what is inside the quotes, so a rewrite changes the name
    and leaves the author's quoting alone. A call whose argument dex did not
    resolve contributes nothing here: there is no name to point at, and the
    reference index is what reports its existence.
    """

    regions, _masked = jinja_regions(content)
    found: list[JinjaName] = []
    for region in regions:
        keyword = region.body.strip().lstrip("-").strip().split("(")[0].split()
        defining = region.kind == "statement" and keyword and keyword[0] in _DEFINING
        for index, call in enumerate(region.calls):
            if call.callee == "config" or call.callee_span is None:
                continue
            if defining and index == 0:
                if keyword[0] in ("macro", "test", "materialization"):
                    found.append(
                        JinjaName(
                            name=call.callee,
                            form="definition",
                            kind="macro",
                            span=call.callee_span,
                            node=node,
                        )
                    )
                continue
            found.extend(_call_names(call, node))
    return found


def _call_names(call: Any, node: str | None) -> list[JinjaName]:
    if call.callee == "ref":
        span = call.arg_spans[-1] if call.arg_spans else None
        if span is None or not call.args or call.args[-1] is None:
            return []
        return [JinjaName(call.args[-1], "ref_call", "model", span, node)]
    if call.callee == "source":
        if len(call.args) < 2 or None in call.args[-2:]:
            return []
        source_span, table_span = call.arg_spans[-2], call.arg_spans[-1]
        if source_span is None or table_span is None:
            return []
        name = f"{call.args[-2]}.{call.args[-1]}"
        return [
            JinjaName(name, "source_call_namespace", "source", source_span, node),
            JinjaName(name, "source_call", "source", table_span, node),
        ]
    if call.callee == "var":
        span = call.arg_spans[0] if call.arg_spans else None
        if span is None or not call.args or call.args[0] is None:
            return []
        return [JinjaName(call.args[0], "var_call", "var", span, node)]
    if call.callee in _BUILTINS:
        return []
    return [JinjaName(call.callee, "macro_call", "macro", call.callee_span, node)]
