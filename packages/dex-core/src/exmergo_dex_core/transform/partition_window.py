"""The partition window in an incremental model's branch (#1739).

A partitioned run (#1738) passes dbt its window as the vars ``min_date`` and
``max_date``, half-open in UTC. A model that reads neither var runs its own
watermark on every partition, so a backfill of March loads whatever is newer
than the target's maximum, not March. The plan that declares ``partitions``
therefore rewrites the model's one ``{% if is_incremental() %}`` branch into
two arms:

.. code-block:: text

    {% if is_incremental() %}{% if var('min_date', none) is not none and
    var('max_date', none) is not none %} <window> {% else %} <the branch,
    verbatim> {% endif %}{% endif %}

``<window>`` is the branch with its one watermark comparison replaced, where it
sits, by ``(<column> >= '{{ var("min_date") }}' and <column> <
'{{ var("max_date") }}')`` on the comparison's own column: every other
predicate of the branch stays in both arms. A run with no partition passes no
vars and takes the second arm, which is the branch as it was written.

``transform compare`` compiles the model ephemeral, so it never sees this
branch. The rewrite is held by construction instead (:func:`check_rewrite`):
the fallback arm is the original branch verbatim, and the full build (every
byte outside the branch, the branch's own tags, and any ``{% else %}``) is
unchanged. A rewrite that fails either check, Dex's or an agent's, is refused
at plan, naming the model. Line endings are read as text: a CRLF file and the
same file with LF are one program.

Where the rewrite cannot be made (no one flat branch, no single watermark
comparison in it, a watermark on another column than the partitions'), the
``partitions`` declaration is refused, naming why. A model whose SQL already
reads both vars is accepted as written, held to the same replay rule below and
refused where it reads them only outside its ``{% if is_incremental() %}``
branch, whose incremental run then keeps its own filter (:func:`branch_refusal`,
#1904).

The window selects its whole range on every run, so a re-run partition loads it
again. The rewrite, and a model accepted as written, is refused where that run
would add the rows twice (:func:`replay_refusal`): an effective
``incremental_strategy`` of ``append``, or ``merge`` or ``delete+insert`` with
no ``unique_key``.
"""

from __future__ import annotations

import ast
import re
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from pathlib import PurePosixPath
from typing import Any

import yaml

from ..dbt_project import _project_vars, jinja_regions
from ..semantic_declarations import DeclarationError
from .plans import EditKind, EditOp, PlanEdit

__all__ = [
    "ADAPTER_DEFAULTS",
    "GUARD",
    "WINDOW_VARS",
    "Block",
    "Nested",
    "apply",
    "branch_refusal",
    "check_rewrite",
    "flat_block",
    "nested_shape",
    "partitions_changes",
    "reads_window_vars",
    "replay_refusal",
    "rewrite",
    "window_arm_refusal",
]


#: The vars a partitioned run passes, as ``dagster/ejected.py`` names them
#: (#1738). Kept here too because that module's package imports Dagster; a
#: test holds the two to one spelling.
WINDOW_VARS = ("min_date", "max_date")

#: The inner guard: the window arm runs only where both vars are passed.
GUARD = (
    "{% if var('min_date', none) is not none and var('max_date', none) is not none %}"
)

#: The guard's expression, reduced to compare an agent's spelling with it:
#: whitespace dropped, quotes made single, ``None`` read as ``none``.
_GUARD_FORMS = frozenset(
    {
        "ifvar('min_date',none)isnotnoneandvar('max_date',none)isnotnone",
        "ifvar('max_date',none)isnotnoneandvar('min_date',none)isnotnone",
    }
)

#: The window, half-open, on the watermark comparison's own column.
WINDOW = (
    "({column} >= '{{{{ var(\"min_date\") }}}}' "
    "and {column} < '{{{{ var(\"max_date\") }}}}')"
)

_IF_INCREMENTAL = re.compile(r"if\s+is_incremental\s*\(\s*\)")


# --- reading the SQL ------------------------------------------------------------


def reads_window_vars(sql: str) -> set[str]:
    """Which of ``min_date`` and ``max_date`` the SQL reads with ``var()``."""

    from ..dbt_project import jinja_calls

    return {
        call.args[0]
        for call in jinja_calls(sql or "")
        if call.callee == "var" and call.args and call.args[0] in WINDOW_VARS
    }


def _word(body: str) -> str:
    return " ".join(body.strip().strip("-").split())


@dataclass(frozen=True)
class Block:
    """The model's one flat ``{% if is_incremental() %}`` block, as spans of
    its text: the opening tag, the branch, an optional ``{% else %}`` tag and
    its body, and the closing tag."""

    open: tuple[int, int]
    body: tuple[int, int]
    otherwise: tuple[int, int] | None
    otherwise_body: tuple[int, int] | None
    close: tuple[int, int]


def flat_block(sql: str) -> Block | str:
    """The one flat branch, or why there is none to put a window in.

    The shape the unit test scaffold reads (``_incremental_variants``), held to
    one block: a ``{% set %}``, a ``for``, another ``if`` or a nested one, a
    second ``is_incremental()`` block, and a ``{{ this }}`` outside the branch
    are each a reason.
    """

    regions, _text = jinja_regions(sql)
    statements = [r for r in regions if r.kind == "statement"]
    opens = [r for r in statements if _IF_INCREMENTAL.fullmatch(_word(r.body))]
    if not opens:
        if any("is_incremental" in r.body for r in statements):
            return (
                "tests is_incremental() in a condition other than a plain "
                "`{% if is_incremental() %}`, and the window goes into that branch"
            )
        return "has no `{% if is_incremental() %}` branch to put the window in"
    if len(opens) > 1:
        return (
            f"has {len(opens)} `{{% if is_incremental() %}}` blocks, and the "
            "window goes into one flat branch"
        )
    sequence = [_word(r.body) for r in statements]
    other = next(
        (
            w
            for w in sequence
            if not _IF_INCREMENTAL.fullmatch(w) and w not in ("else", "endif")
        ),
        None,
    )
    if other is not None:
        return (
            f"holds `{{% {other.split(' ')[0]} %}}` beside its "
            "`{% if is_incremental() %}` branch, and the window goes into one "
            "flat branch"
        )
    if sequence[1:] not in (["endif"], ["else", "endif"]):
        if sequence[1:] in ([], ["else"]):
            return "has a `{% if is_incremental() %}` branch that is never closed"
        return "has a `{% if is_incremental() %}` branch that is not one flat block"
    first = statements[0]
    otherwise = statements[1] if len(statements) == 3 else None
    close = statements[-1]
    block = Block(
        open=(first.start, first.end),
        body=(first.end, (otherwise or close).start),
        otherwise=(otherwise.start, otherwise.end) if otherwise else None,
        otherwise_body=(otherwise.end, close.start) if otherwise else None,
        close=(close.start, close.end),
    )
    for region in regions:
        if (
            region.kind == "expression"
            and _word(region.body) == "this"
            and not block.body[0] <= region.start < block.body[1]
        ):
            return (
                "reads `{{ this }}` outside its `{% if is_incremental() %}` "
                "branch, which the full build cannot read"
            )
    return block


@dataclass(frozen=True)
class Nested:
    """The rewritten shape: the outer branch's tags and ``{% else %}`` as in
    :class:`Block`, and inside it the guard, the window arm and the fallback
    arm. ``lead`` and ``trail`` are the outer branch's text before the guard
    and after the inner ``{% endif %}``."""

    open: tuple[int, int]
    lead: tuple[int, int]
    guard: tuple[int, int]
    window: tuple[int, int]
    fallback: tuple[int, int]
    trail: tuple[int, int]
    otherwise: tuple[int, int] | None
    otherwise_body: tuple[int, int] | None
    close: tuple[int, int]


def _is_guard(body: str) -> bool:
    reduced = re.sub(r"\s+", "", body.strip().strip("-")).replace('"', "'")
    return reduced.replace("None", "none") in _GUARD_FORMS


def nested_shape(sql: str) -> Nested | None:
    """The one nested shape the rewrite writes, or ``None``: one
    ``is_incremental()`` block holding one guard, its window arm and its
    fallback arm, and nothing else in jinja statements."""

    regions, _text = jinja_regions(sql)
    statements = [r for r in regions if r.kind == "statement"]
    words = [_word(r.body) for r in statements]
    if len(statements) not in (5, 6):
        return None
    if not _IF_INCREMENTAL.fullmatch(words[0]) or not _is_guard(statements[1].body):
        return None
    if words[2:] not in (
        ["else", "endif", "endif"],
        ["else", "endif", "else", "endif"],
    ):
        return None
    outer_open, guard, inner_else, inner_end = statements[:4]
    if len(statements) == 6:
        otherwise, close = statements[4], statements[5]
        otherwise_span = (otherwise.start, otherwise.end)
        otherwise_body = (otherwise.end, close.start)
        trail_end = otherwise.start
    else:
        close = statements[4]
        otherwise_span = otherwise_body = None
        trail_end = close.start
    return Nested(
        open=(outer_open.start, outer_open.end),
        lead=(outer_open.end, guard.start),
        guard=(guard.start, guard.end),
        window=(guard.end, inner_else.start),
        fallback=(inner_else.end, inner_end.start),
        trail=(inner_end.end, trail_end),
        otherwise=otherwise_span,
        otherwise_body=otherwise_body,
        close=(close.start, close.end),
    )


# --- where the watermark sits in the text -----------------------------------------

_IDENT = r'(?:[A-Za-z_][A-Za-z0-9_$]*|"[^"\n]*"|`[^`\n]*`|\[[^\]\n]*\])'
_QUALIFIED = rf"{_IDENT}(?:\s*\.\s*{_IDENT})*"
_COLUMN_BEFORE = re.compile(rf"({_QUALIFIED})\s*$")
_COLUMN_AFTER = re.compile(rf"^\s*({_QUALIFIED})")
#: Words a comparison operand ends at, read case-insensitively.
_STOP_WORDS = frozenset(
    {
        "and",
        "or",
        "group",
        "order",
        "having",
        "qualify",
        "limit",
        "union",
        "intersect",
        "except",
        "window",
        "then",
        "when",
        "else",
        "end",
        "where",
        "on",
        "not",
        "is",
        "in",
        "like",
        "ilike",
        "between",
    }
)
#: Words a comparison may start after.
_LEAD_WORDS = frozenset({"where", "and", "having"})


def _structure(sql: str) -> tuple[str, list[tuple[int, int]]]:
    """``sql`` with every jinja region, comment and quoted string's content
    masked (same length), and the spans of its ``{{ this }}`` regions that SQL
    reads (not those inside a comment)."""

    regions, masked = jinja_regions(sql)
    chars = list(masked)
    this = [
        (r.start, r.end)
        for r in regions
        if r.kind == "expression" and _word(r.body) == "this"
    ]
    for region in regions:
        for i in range(region.start, region.end):
            if chars[i] not in "\r\n":
                chars[i] = "~"
    text = "".join(chars)
    out = chars[:]
    i, n = 0, len(text)
    commented: list[tuple[int, int]] = []

    def blank(start: int, end: int, fill: str) -> None:
        for j in range(start, end):
            if out[j] not in "\r\n":
                out[j] = fill

    while i < n:
        char = text[i]
        if char == "'":
            j = i + 1
            while j < n:
                if text[j] == "\\" or (text[j] == "'" and text[j + 1 : j + 2] == "'"):
                    j += 2
                elif text[j] == "'":
                    break
                else:
                    j += 1
            blank(i + 1, min(j, n), "x")
            i = j + 1
            continue
        if char in '"`':
            end = text.find(char, i + 1)
            i = n if end < 0 else end + 1
            continue
        pair = text[i : i + 2]
        if pair in ("--", "/*"):
            if pair == "--":
                end = text.find("\n", i)
                end = n if end < 0 else end
            else:
                end = text.find("*/", i + 2)
                end = n if end < 0 else end + 2
            blank(i, end, " ")
            commented.append((i, end))
            i = end
            continue
        i += 1
    live = [(s, e) for s, e in this if not any(c0 <= s < c1 for c0, c1 in commented)]
    return "".join(out), live


def _enclosing(s: str, lo: int, hi: int, b0: int, b1: int) -> tuple[int, int] | None:
    """The paren group around ``[lo, hi)`` inside ``[b0, b1)``, widened over a
    function name before it (``coalesce(...)``)."""

    depth, left = 0, None
    for i in range(lo - 1, b0 - 1, -1):
        if s[i] == ")":
            depth += 1
        elif s[i] == "(":
            if depth == 0:
                left = i
                break
            depth -= 1
    if left is None:
        return None
    depth, right = 0, None
    for j in range(hi, b1):
        if s[j] == "(":
            depth += 1
        elif s[j] == ")":
            if depth == 0:
                right = j
                break
            depth -= 1
    if right is None:
        return None
    start = left
    while start > b0 and (s[start - 1].isalnum() or s[start - 1] == "_"):
        start -= 1
    return start, right + 1


def _operator_before(s: str, at: int, b0: int) -> tuple[int, str] | None:
    """The comparison operator that ends just before ``at``: ``>=``, ``<=``,
    ``>`` or ``<``, never part of ``<>``, ``=>``, ``->`` or ``!=``."""

    p = at
    while p > b0 and s[p - 1].isspace():
        p -= 1
    if p - 2 >= b0 and s[p - 2 : p] in (">=", "<="):
        if p - 3 >= b0 and s[p - 3] in "<>!=":
            return None
        return p - 2, s[p - 2 : p]
    if p - 1 >= b0 and s[p - 1] in ("<", ">"):
        if p - 2 >= b0 and s[p - 2] in "<>-=!":
            return None
        return p - 1, s[p - 1]
    return None


def _operator_after(s: str, at: int, b1: int) -> tuple[int, str] | None:
    p = at
    while p < b1 and s[p].isspace():
        p += 1
    two = s[p : p + 2]
    if two in (">=", "<="):
        return (p, two) if s[p + 2 : p + 3] not in ("=", ">", "<") else None
    one = s[p : p + 1]
    if one in ("<", ">") and s[p + 1 : p + 2] not in ("=", ">", "<", "-"):
        return p, one
    return None


def _word_before(s: str, at: int, b0: int) -> str:
    p = at
    while p > b0 and s[p - 1].isspace():
        p -= 1
    if p == b0:
        return "^"
    if s[p - 1] == "(":
        return "("
    q = p
    while q > b0 and (s[q - 1].isalnum() or s[q - 1] == "_"):
        q -= 1
    return s[q:p].lower()


def _end_of_operand(s: str, at: int, b1: int) -> int:
    """Where a comparison operand that starts at ``at`` ends: at depth 0, the
    next boolean or clause word, a closing paren, a ``;``, or the branch's end."""

    depth, i = 0, at
    while i < b1:
        char = s[i]
        if char == "(":
            depth += 1
        elif char == ")":
            if depth == 0:
                break
            depth -= 1
        elif char == ";" and depth == 0:
            break
        elif (
            depth == 0
            and (char.isalpha() or char == "_")
            and (i == 0 or not (s[i - 1].isalnum() or s[i - 1] == "_"))
        ):
            j = i
            while j < b1 and (s[j].isalnum() or s[j] == "_"):
                j += 1
            if s[i:j].lower() in _STOP_WORDS:
                break
            i = j
            continue
        i += 1
    while i > at and s[i - 1].isspace():
        i -= 1
    return i


def _start_of_operand(s: str, at: int, b0: int) -> int:
    """Where a comparison operand that ends at ``at`` starts, read backwards."""

    depth, i = 0, at
    while i > b0:
        char = s[i - 1]
        if char == ")":
            depth += 1
        elif char == "(":
            if depth == 0:
                break
            depth -= 1
        elif depth == 0 and (char.isalpha() or char == "_"):
            j = i
            while j > b0 and (s[j - 1].isalnum() or s[j - 1] == "_"):
                j -= 1
            if s[j:i].lower() in _STOP_WORDS:
                break
            i = j
            continue
        i -= 1
    while i < at and s[i].isspace():
        i += 1
    return i


@dataclass(frozen=True)
class _Comparison:
    span: tuple[int, int]
    column: str
    column_name: str
    operator: str


def _unquote(identifier: str) -> str:
    """The last part of a possibly qualified identifier, unquoted."""

    last = re.findall(_IDENT, identifier)[-1]
    if last[:1] in ('"', "`", "[") and len(last) >= 2:
        return last[1:-1]
    return last


def _comparisons(sql: str, b0: int, b1: int) -> list[_Comparison]:
    """Each comparison of one column with an operand reading ``{{ this }}``,
    inside ``[b0, b1)``, read from the text: what the rewrite replaces."""

    s, this = _structure(sql)
    found: list[_Comparison] = []
    for lo, hi in this:
        if not b0 <= lo < b1:
            continue
        group = _enclosing(s, lo, hi, b0, b1)
        while group is not None:
            g0, g1 = group
            before = _operator_before(s, g0, b0)
            if before is not None:
                op_at, op = before
                match = _COLUMN_BEFORE.search(s[b0:op_at])
                if match is not None:
                    c0 = b0 + match.start(1)
                    if _word_before(s, c0, b0) in _LEAD_WORDS | {"^", "("}:
                        end = _end_of_operand(s, op_at + len(op), b1)
                        column = sql[c0 : b0 + match.end(1)]
                        found.append(
                            _Comparison((c0, end), column, _unquote(column), op)
                        )
                break
            after = _operator_after(s, g1, b1)
            if after is not None:
                op_at, op = after
                match = _COLUMN_AFTER.match(s[op_at + len(op) : b1])
                if match is not None:
                    c1 = op_at + len(op) + match.end(1)
                    start = _start_of_operand(s, g0, b0)
                    if _word_before(s, start, b0) in _LEAD_WORDS | {"^", "("}:
                        column = sql[op_at + len(op) + match.start(1) : c1]
                        flipped = {">": "<", ">=": "<=", "<": ">", "<=": ">="}[op]
                        found.append(
                            _Comparison((start, c1), column, _unquote(column), flipped)
                        )
                break
            group = _enclosing(s, g0, g1, b0, b1)
    return found


# --- the rewrite ------------------------------------------------------------------


def _parsed_watermark(sql: str) -> Any:
    """The watermark ``_watermark`` reads in the model's incremental program,
    or why there is none."""

    import sqlglot

    from .row_attribution import UnattributableError, naming_resolver, render_model_sql
    from .test_scaffold import _incremental_variants, _watermark

    variants = _incremental_variants(sql)
    if variants is None:
        return (
            "has a `{% if is_incremental() %}` branch the unit test scaffold "
            "cannot read"
        )
    try:
        rendered = render_model_sql(variants.incremental, naming_resolver)
        parsed = sqlglot.parse_one(rendered, read="duckdb")
    except Exception as exc:  # a render refusal or a parse error, named below
        detail = (
            str(exc) if isinstance(exc, UnattributableError) else type(exc).__name__
        )
        return f"has an incremental branch that could not be read statically ({detail})"
    watermark = _watermark(parsed, {})
    if watermark is None:
        return (
            "has no single watermark comparison in its incremental branch (one "
            "column compared with a subquery over `{{ this }}`)"
        )
    if not _a_conjunct(parsed):
        return (
            "compares its watermark under an OR, a NOT or a CASE, where the "
            "window put in its place would not select one partition's rows; the "
            "watermark has to be one condition the branch's WHERE ANDs with the "
            "rest"
        )
    return watermark


def _a_conjunct(parsed: Any) -> bool:
    """Whether every watermark comparison (a column against an operand reading
    ``{{ this }}``) sits in its WHERE as a top-level AND conjunct, under
    nothing but ANDs and parentheses, so the window put in its place filters
    the rows the branch selects."""

    from sqlglot import exp

    from .test_scaffold import _OPERATORS, _is_this

    for where in parsed.find_all(exp.Where):
        for predicate in where.find_all(*_OPERATORS):
            if predicate.find_ancestor(exp.Where) is not where:
                continue
            sides = (predicate.this, predicate.expression)
            if not any(
                isinstance(column, exp.Column)
                and any(_is_this(t) for t in bound.find_all(exp.Table))
                for column, bound in (sides, sides[::-1])
            ):
                continue
            node = predicate.parent
            while node is not None and node is not where:
                if not isinstance(node, (exp.And, exp.Paren)):
                    return False
                node = node.parent
    return True


def _window_parses(rewritten: str) -> str | None:
    """Why the rewritten model's window program does not render and parse
    with a window passed, or ``None``."""

    import sqlglot

    from .row_attribution import naming_resolver, render_model_sql
    from .test_scaffold import _incremental_variants

    variants = _incremental_variants(rewritten)
    if variants is None or variants.window is None:
        return "leaves a branch the unit test scaffold cannot read"
    try:
        rendered = render_model_sql(
            variants.window,
            naming_resolver,
            {"min_date": "2024-01-02", "max_date": "2024-01-03"},
        )
        sqlglot.parse_one(rendered, read="duckdb")
    except Exception as exc:  # a render refusal or a parse error, named below
        return f"leaves a window arm that does not parse ({type(exc).__name__})"
    return None


#: Stand-ins for the two vars when the window arm is rendered to be read: no
#: model compares its clock with these dates for any other reason.
_MIN_MARK = "1001-01-01"
_MAX_MARK = "9009-09-09"


def window_arm_refusal(
    rewritten: str, column: str, bound_column: str | None = None
) -> str | None:
    """Why the window arm of the nested shape does not select the half-open
    window on ``column``, or ``None`` (#1905).

    The arm is rendered with stand-in dates and read: its WHERE has to AND
    ``column >= min_date`` and ``column < max_date`` (either side of the
    operator, the column or the date under a cast), each a top-level
    conjunct of one WHERE that filters the model's rows (not one inside a
    subquery a predicate reads), each bound the date itself, so ``where
    1=1``, a closed ``<=``, a shifted bound or a window on another column is
    refused. ``bound_column`` is the input column the model outputs
    ``column`` from (``raw_ts as loaded_at``), where the window is written.
    Other predicates beside the window stay valid."""

    import sqlglot
    from sqlglot import exp

    from .row_attribution import naming_resolver, render_model_sql
    from .test_scaffold import _incremental_variants

    variants = _incremental_variants(rewritten)
    if variants is None or variants.window is None:
        return "leaves a window arm the unit test scaffold cannot read"
    try:
        rendered = render_model_sql(
            variants.window,
            naming_resolver,
            {"min_date": _MIN_MARK, "max_date": _MAX_MARK},
        )
        parsed = sqlglot.parse_one(rendered, read="duckdb")
    except Exception as exc:  # a render refusal or a parse error, named below
        return f"leaves a window arm that does not parse ({type(exc).__name__})"

    target = _unquote(bound_column or column).lower()

    def is_column(node: Any) -> bool:
        node = _unwrap(node)
        return isinstance(node, exp.Column) and node.name.lower() == target

    def is_mark(node: Any, mark: str) -> bool:
        node = _unwrap(node)
        return isinstance(node, exp.Literal) and node.is_string and node.this == mark

    def filters_rows(where: Any) -> bool:
        # A WHERE in a subquery a predicate reads (EXISTS, IN, a scalar)
        # filters that subquery's rows, not the model's.
        node = where.parent
        while node is not None:
            if isinstance(node, (exp.Exists, exp.In, exp.Any, exp.All)):
                return False
            if isinstance(node, exp.Subquery) and not isinstance(
                node.parent, (exp.From, exp.Join)
            ):
                return False
            node = node.parent
        return True

    def top_level(predicate: Any, where: Any) -> bool:
        node = predicate.parent
        while node is not None and node is not where:
            if not isinstance(node, (exp.And, exp.Paren)):
                return False
            node = node.parent
        return node is where

    for where in parsed.find_all(exp.Where):
        if not filters_rows(where):
            continue
        lower = upper = False
        for predicate in where.find_all(exp.GT, exp.GTE, exp.LT, exp.LTE):
            if not top_level(predicate, where):
                continue
            left, right = predicate.this, predicate.expression
            if isinstance(predicate, (exp.GT, exp.LT)) and is_column(right):
                # ``max_date > col`` reads as ``col < max_date``.
                left, right = right, left
                kind = exp.LT if isinstance(predicate, exp.GT) else exp.GT
            elif isinstance(predicate, (exp.GTE, exp.LTE)) and is_column(right):
                left, right = right, left
                kind = exp.GTE if isinstance(predicate, exp.LTE) else exp.LTE
            else:
                kind = type(predicate)
            if not is_column(left):
                continue
            if kind is exp.GTE and is_mark(right, _MIN_MARK):
                lower = True
            elif kind is exp.LT and is_mark(right, _MAX_MARK):
                upper = True
        if lower and upper:
            return None
    return (
        "has a window arm that does not select the half-open window on "
        f"{column}: its WHERE has to AND `{column} >= var('min_date')` and "
        f"`{column} < var('max_date')`, each a condition of its own"
    )


def rewrite(sql: str, model: str, column: str) -> str:
    """``sql`` with the window written into its one branch, on the declared
    time ``column``; refused, naming the model and why, where it cannot be."""

    def refuse(reason: str) -> DeclarationError:
        return DeclarationError(
            f"'{model}' declares partitions, and dex cannot write the partition "
            f"window into its SQL: it {reason}. Write the window into the model "
            "yourself, reading both vars (`{% if var('min_date', none) is not none "
            "and var('max_date', none) is not none %}`), or drop `partitions`"
        )

    block = flat_block(sql)
    if isinstance(block, str):
        raise refuse(block)
    watermark = _parsed_watermark(sql)
    if isinstance(watermark, str):
        raise refuse(watermark)
    found = _comparisons(sql, *block.body)
    if len(found) != 1:
        raise refuse(
            "has a watermark comparison dex could not place in its text"
            if not found
            else (
                f"compares a column with `{{{{ this }}}}` {len(found)} times in "
                "its branch"
            )
        )
    (comparison,) = found
    if (
        comparison.column_name.lower() != watermark.column.lower()
        or comparison.operator != watermark.operator
    ):
        raise refuse("has a watermark comparison dex could not place in its text")
    bound = watermark.this_column
    if bound is None or bound.lower() != column.lower():
        raise refuse(
            f"reads its watermark from `{{{{ this }}}}`.{bound or '<an expression>'}"
            f", and the partitions are cut on '{column}'; the window and the "
            "watermark have to be on one column"
        )
    clock = _passed_through(sql, column)
    if clock is None:
        raise refuse(
            f"cuts its partitions on '{column}', which it computes (or whose "
            "SELECT dex cannot read), so the input column the window would "
            "filter is not the clock the partitions are cut on; output the "
            "time column as an input column, as it is or cast"
        )
    if comparison.column_name.lower() != clock.lower():
        raise refuse(
            f"compares `{comparison.column_name}` with its watermark, and the "
            f"partitions are cut on '{column}', which the model outputs from "
            f"`{clock}`; the window would cut another clock than the partitions"
        )
    other = _another_relation(sql, column, comparison)
    if other is not None:
        raise refuse(other)
    body = sql[block.body[0] : block.body[1]]
    start, end = (p - block.body[0] for p in comparison.span)
    window = body[:start] + WINDOW.format(column=comparison.column) + body[end:]
    rewritten = (
        sql[: block.open[1]]
        + GUARD
        + window
        + "{% else %}"
        + body
        + "{% endif %}"
        + sql[block.body[1] :]
    )
    reason = check_rewrite(sql, rewritten) or _window_parses(rewritten)
    if reason is not None:
        raise refuse(reason)
    return rewritten


def _passed_through(sql: str, column: str) -> str | None:
    """The input column the model's ``column`` passes through, unchanged or
    only cast (``loaded_at``, ``raw_ts as loaded_at``, ``cast(raw_ts as
    timestamp) as loaded_at``, or under a bare ``select *``), or ``None``
    where it is computed or its SELECT cannot be read."""

    from sqlglot import exp

    projection = _projection(sql, column)
    if projection is None:
        return column if _selects_star(sql, column) else None
    inner = projection.this if isinstance(projection, exp.Alias) else projection
    if isinstance(inner, (exp.Cast, exp.TryCast)):
        inner = inner.this
    return inner.name if isinstance(inner, exp.Column) else None


def _another_relation(sql: str, column: str, comparison: Any) -> str | None:
    """Why the watermark's column and the partition column may be read from
    two relations, or ``None`` where they are one.

    Each is followed in its own SQL scope first (:func:`_traced_clocks`):
    the partition column along its whole projection path, CTEs and ``*``
    modifiers included, and the watermark's in the SELECT that compares it; a
    path that computes the clock is refused (#1906). Where that cannot run,
    each is traced to the model input it reads, as the unit test scaffold
    traces columns (through CTEs and subqueries): the partition column from
    the full build's output, the watermark's from the incremental program,
    where one input alone reads a column of that name. Where the trace cannot
    run (a ``*`` with no profile to expand, a shape the scaffold refuses), the
    two columns' table qualifiers decide: different ones, or one qualified in
    a SELECT that joins, cannot be matched."""

    from sqlglot import exp

    from .test_scaffold import (
        THIS,
        THIS_PLACEHOLDER,
        ModelInput,
        _find_inputs,
        _incremental_variants,
        _parse_model,
        _resolve_reads,
    )

    # Each column followed in its own scope, through CTEs, subqueries, casts
    # and `*` modifiers (#1906): where that trace runs, it decides.
    clock, watermark = _traced_clocks(sql, column)
    if clock == ("computed",):
        return (
            f"cuts its partitions on '{column}', which it computes on its way to "
            "the output (in a CTE, a subquery or a `*` modifier), so the window "
            "would filter another clock than the partitions are cut on; output "
            "the time column as an input column, as it is or cast, in every scope"
        )
    if clock is not None and watermark is not None:
        if clock == watermark:
            return None
        where = (
            f"from {watermark[1]}.{watermark[2]}"
            if watermark[0] == "input"
            else "computed in its own scope"
        )
        return (
            f"compares `{comparison.column}` ({where}) with its watermark, and "
            f"outputs '{column}' from {clock[1]}.{clock[2]}; the window would "
            "cut another relation's clock than the partitions"
        )

    variants = _incremental_variants(sql)
    inputs = {i.name.lower(): i for i in _find_inputs(sql)}
    traced: tuple[str, str] | None = None
    owners: list[str] = []
    try:
        if variants is None:
            raise ValueError("no branch")
        output = _resolve_reads(
            _parse_model("model", variants.full), {}, inputs, {}, None, outermost=True
        )
        reads: dict[str, set[str]] = {}
        _resolve_reads(
            _parse_model("model", variants.incremental),
            {},
            {**inputs, THIS_PLACEHOLDER: ModelInput(THIS, THIS)},
            reads,
            None,
            outermost=True,
        )
        reads.pop(THIS, None)
        traced = output.get(column.lower())
        name = comparison.column_name.lower()
        owners = [i for i, cols in reads.items() if name in {c.lower() for c in cols}]
    except Exception:  # untraceable statically: the qualifiers decide
        traced = None
    if traced is not None and owners:
        if len(owners) > 1:
            return (
                f"compares `{comparison.column}` with its watermark, a column "
                f"{len(owners)} of its inputs read ({', '.join(sorted(owners))}), so "
                "dex cannot tell which relation the window would cut"
            )
        if (owners[0], comparison.column_name.lower()) != (
            traced[0],
            traced[1].lower(),
        ):
            return (
                f"compares `{comparison.column}` from {owners[0]} with its "
                f"watermark, and outputs '{column}' from {traced[0]}.{traced[1]}; "
                "the window would cut another relation's clock than the partitions"
            )
        return None
    projection = _projection(sql, column)
    inner = projection.this if isinstance(projection, exp.Alias) else projection
    if isinstance(inner, (exp.Cast, exp.TryCast)):
        inner = inner.this
    output_table = (inner.table or "").lower() if isinstance(inner, exp.Column) else ""
    parts = [p.strip().strip('"`[]') for p in comparison.column.split(".")]
    compared_table = parts[-2].lower() if len(parts) > 1 else ""
    if output_table and compared_table and output_table != compared_table:
        return (
            f"compares `{comparison.column}` with its watermark, and outputs "
            f"'{column}' from `{output_table}`; the window would cut another "
            "relation's clock than the partitions"
        )
    if bool(output_table) != bool(compared_table) and _joins(sql):
        return (
            f"compares `{comparison.column}` with its watermark in a model that "
            f"joins, and dex cannot match it to the relation '{column}' is "
            "output from; qualify both with one table"
        )
    return None


# --- following a column through every scope (#1906) --------------------------------

#: A traced column: ``("input", relation, column)`` where it passes an input's
#: column through (renamed or cast at most), ``("computed",)`` where a scope on
#: its path computes it or drops it, ``None`` where the trace cannot say.
_Origin = tuple[str, ...] | None


def _unwrap(node: Any) -> Any:
    from sqlglot import exp

    while isinstance(node, (exp.Cast, exp.TryCast, exp.Paren)):
        node = node.this
    return node


def _scope_sources(select: Any, env: dict[str, Any]) -> tuple[dict, dict] | None:
    """The CTEs a SELECT sees and the sources it reads, by alias: a CTE or a
    subquery as ``(query, env, column list)``, an input as its table name.
    ``None`` where a source has no name to read it by."""

    from sqlglot import exp

    from .test_scaffold import _from_and_join_nodes

    def renamed(node: Any) -> tuple[str, ...]:
        # ``with fresh(a, b) as (...)``: the outputs named by position.
        alias = node.args.get("alias")
        columns = alias.columns if isinstance(alias, exp.TableAlias) else []
        return tuple(c.name.lower() for c in columns)

    local = dict(env)
    for cte in select.ctes:
        local[cte.alias_or_name.lower()] = (cte.this, dict(local), renamed(cte))
    sources: dict[str, Any] = {}
    for node in _from_and_join_nodes(select):
        alias = (node.alias_or_name or "").lower()
        if not alias:
            return None
        if isinstance(node, exp.Table):
            parts = [node.catalog, node.db, node.name]
            name = ".".join(p.lower() for p in parts if p)
            # Only an unqualified name can be a CTE (a quoted one may hold a
            # dot); a qualified one is the relation its whole name gives.
            qualified = bool(node.catalog or node.db)
            sources[alias] = name if qualified else local.get(name, name)
            if renamed(node):
                return None
        elif isinstance(node, exp.Subquery):
            sources[alias] = (node.this, local, renamed(node))
        else:
            return None
    return local, sources


def _from_source(source: Any, name: str) -> _Origin:
    if isinstance(source, str):
        return ("input", source, name.lower())
    query, env, renamed = source
    if not renamed:
        return _output_origin(query, env, name)
    if name.lower() in renamed:
        return _output_origin(query, env, name, renamed.index(name.lower()))
    # A partial list renames a prefix; the outputs after it keep their names.
    return _output_origin(query, env, name, after=len(renamed))


def _column_origin(column: Any, sources: dict[str, Any]) -> _Origin:
    """Where a column a SELECT reads comes from, in that SELECT's scope."""

    qualifier = (column.table or "").lower()
    if qualifier:
        source = sources.get(qualifier)
    elif len(sources) == 1:
        (source,) = sources.values()
    else:
        return None  # unqualified across joined sources: the SQL decides
    return None if source is None else _from_source(source, column.name)


def _output_origin(
    query: Any,
    env: dict[str, Any],
    name: str,
    position: int | None = None,
    *,
    after: int | None = None,
) -> _Origin:
    """Where the output column ``name`` of ``query`` comes from: its own
    projection of that name (a column, renamed or cast, traced on; anything
    else computed), else the one ``*`` that passes it, its ``REPLACE``,
    ``RENAME`` and ``EXCLUDE`` read. With a ``position`` (a column list on
    the CTE or subquery names its outputs), the projection at that place;
    with ``after`` (a list naming only the first outputs), the projection of
    that name among the rest, never one the list renamed."""

    from sqlglot import exp

    while isinstance(query, exp.Subquery):
        query = query.this
    if not isinstance(query, exp.Select):
        return None  # a set operation: each branch decides
    scope = _scope_sources(query, env)
    if scope is None:
        return None
    _local, sources = scope
    target = name.lower()
    if position is not None or after is not None:
        projections = query.expressions
        if any(
            isinstance(p, exp.Star)
            or (isinstance(p, exp.Column) and isinstance(p.this, exp.Star))
            for p in projections
        ):
            return None  # a ``*`` leaves the positions to the warehouse
        if position is None:
            named = [
                p
                for p in projections[after:]
                if (p.alias_or_name or "").lower() == target
            ]
            if len(named) != 1:
                return ("computed",) if not named else None
            projection = named[0]
        elif position >= len(projections):
            return None
        else:
            projection = projections[position]
        inner = _unwrap(
            projection.this if isinstance(projection, exp.Alias) else projection
        )
        if not isinstance(inner, exp.Column):
            return ("computed",)
        return _column_origin(inner, sources)
    stars: list[Any] = []
    for projection in query.expressions:
        star = projection if isinstance(projection, exp.Star) else None
        if isinstance(projection, exp.Column) and isinstance(projection.this, exp.Star):
            star = projection
        if star is not None:
            stars.append(star)
            continue
        if (projection.alias_or_name or "").lower() != target:
            continue
        inner = _unwrap(
            projection.this if isinstance(projection, exp.Alias) else projection
        )
        if not isinstance(inner, exp.Column):
            return ("computed",)
        return _column_origin(inner, sources)
    passing: list[Any] = []
    for star in stars:
        modifiers = star.this if isinstance(star, exp.Column) else star
        if not _star_keeps(modifiers, target):
            excluded = modifiers.args.get("except_") or modifiers.args.get("except")
            if any(
                (getattr(e, "name", "") or "").lower() == target for e in excluded or []
            ):
                continue  # excluded: this star does not output it
            return ("computed",)  # replaced or renamed onto the clock
        qualifier = (star.table or "").lower() if isinstance(star, exp.Column) else ""
        over = [sources[qualifier]] if qualifier in sources else list(sources.values())
        if qualifier and qualifier not in sources:
            return None
        if len(over) != 1:
            return None  # which of the joined sources holds it is the warehouse's
        passing.append(over[0])
    if len(passing) == 1:
        # Traced only once one star alone passes it, so stars over a source
        # joined to itself are not each followed down.
        return _from_source(passing[0], target)
    # Not output at all (no projection, every star excluding it) is a clock
    # the partitions cannot be cut on; two stars passing it is ambiguous.
    return ("computed",) if not passing else None


def _watermark_origin(parsed: Any) -> _Origin:
    """Where the incremental program's one watermark comparison reads its
    column from, resolved in the SELECT that compares it."""

    from sqlglot import exp

    from .test_scaffold import _OPERATORS, _from_and_join_nodes, _is_this

    found: list[_Origin] = []

    def walk(query: Any, env: dict[str, Any]) -> None:
        while isinstance(query, exp.Subquery):
            query = query.this
        if not isinstance(query, exp.Select):
            return
        scope = _scope_sources(query, env)
        if scope is None:
            return
        local, sources = scope
        for cte in query.ctes:
            walk(cte.this, local[cte.alias_or_name.lower()][1])
        for node in _from_and_join_nodes(query):
            if isinstance(node, exp.Subquery):
                walk(node.this, local)
        where = query.args.get("where")
        if where is None:
            return
        for predicate in where.find_all(*_OPERATORS):
            if predicate.find_ancestor(exp.Select) is not query:
                continue
            for column, bound in (
                (predicate.this, predicate.expression),
                (predicate.expression, predicate.this),
            ):
                column = _unwrap(column)
                if isinstance(column, exp.Column) and any(
                    _is_this(t) for t in bound.find_all(exp.Table)
                ):
                    found.append(_column_origin(column, sources))

    walk(parsed, {})
    return found[0] if len(found) == 1 else None


def _traced_clocks(sql: str, column: str) -> tuple[_Origin, _Origin]:
    """The partition column's origin in the full build and the watermark's in
    the incremental program, each ``None`` where it cannot be traced."""

    from .test_scaffold import _incremental_variants, _parse_model

    variants = _incremental_variants(sql)
    if variants is None:
        return None, None
    try:
        output = _output_origin(_parse_model("model", variants.full), {}, column)
        watermark = _watermark_origin(_parse_model("model", variants.incremental))
    except Exception:  # unreadable statically: the caller's fallback decides
        return None, None
    return output, watermark


def _joins(sql: str) -> bool:
    """Whether the model's full build joins anywhere (read as text where it
    cannot be parsed)."""

    import sqlglot
    from sqlglot import exp

    from .row_attribution import naming_resolver, render_model_sql
    from .test_scaffold import _incremental_variants

    variants = _incremental_variants(sql)
    program = variants.full if variants is not None else sql
    try:
        parsed = sqlglot.parse_one(
            render_model_sql(program, naming_resolver), read="duckdb"
        )
    except Exception:  # unreadable: a join cannot be ruled out
        return True
    return parsed.find(exp.Join) is not None


def _selects_star(sql: str, column: str) -> bool:
    """Whether the model's full build selects ``*`` in its outermost SELECT
    and so passes ``column`` through under its own name: a ``*`` whose
    ``REPLACE``, ``RENAME`` or ``EXCLUDE`` names ``column`` does not."""

    import sqlglot
    from sqlglot import exp

    from .row_attribution import naming_resolver, render_model_sql
    from .test_scaffold import _incremental_variants

    variants = _incremental_variants(sql)
    program = variants.full if variants is not None else sql
    try:
        parsed = sqlglot.parse_one(
            render_model_sql(program, naming_resolver), read="duckdb"
        )
    except Exception:  # unreadable statically: no pass-through established
        return False
    if not isinstance(parsed, exp.Select):
        return False
    stars = [p for p in parsed.expressions if isinstance(p, exp.Star)]
    return bool(stars) and all(_star_keeps(star, column) for star in stars)


def _star_keeps(star: Any, column: str) -> bool:
    """Whether a ``*`` passes ``column`` through unchanged."""

    name = column.lower()
    for replaced in star.args.get("replace") or []:
        if (replaced.alias_or_name or "").lower() == name:
            return False
    for renamed in star.args.get("rename") or []:
        source = getattr(renamed, "this", None)
        names = {(renamed.alias_or_name or "").lower()}
        names.add((getattr(source, "name", "") or "").lower())
        if name in names:
            return False
    for excluded in star.args.get("except_") or star.args.get("except") or []:
        if (getattr(excluded, "name", "") or "").lower() == name:
            return False
    return True


#: The tags the rewrite adds, which may carry no whitespace control: a ``-`` on
#: one trims the fallback's own text as dbt renders it.
def _trims(tag: str) -> bool:
    return tag.startswith("{%-") or tag.endswith("-%}")


def _lf(text: str) -> str:
    """``text`` with its line endings read as Python's universal newlines
    read a model file, as the project view does: CRLF and a lone CR are LF."""

    return text.replace("\r\n", "\n").replace("\r", "\n")


def check_rewrite(original: str, rewritten: str) -> str | None:
    """Why ``rewritten`` is not ``original`` with a window added, or ``None``.

    The fallback arm must be the original branch verbatim, the text between the
    outer tags and the inner block whitespace at most, and every byte of the
    full build (outside the branch, the branch's own tags, an ``{% else %}``
    and its body) unchanged. CRLF, a lone CR and LF are one line ending.
    """

    block = flat_block(original)
    if isinstance(block, str):
        return f"is not a model whose branch a window can go into: it {block}"
    shape = nested_shape(rewritten)
    if shape is None:
        return (
            "reads the window vars outside the one shape the plan checks: "
            f"`{{% if is_incremental() %}}{GUARD} <window> {{% else %}} <the "
            "branch, verbatim> {% endif %}{% endif %}`"
        )

    def text(source: str, span: tuple[int, int] | None) -> str:
        return "" if span is None else _lf(source[span[0] : span[1]])

    added = (
        rewritten[shape.guard[0] : shape.guard[1]],
        rewritten[shape.window[1] : shape.fallback[0]],
        rewritten[shape.fallback[1] : shape.trail[0]],
    )
    if any(_trims(tag) for tag in added):
        return (
            "carries whitespace control (`{%-` or `-%}`) on the window's own "
            "tags, which changes the fallback's text as dbt renders it"
        )
    # The inner tags separate the fallback from the original tags, so a
    # trim facing the branch can no longer reach its leading or trailing space.
    body = text(original, block.body)
    if text(original, block.open).endswith("-%}") and body[:1].isspace():
        return (
            "uses whitespace control (`-%}`) to trim the start of the incremental "
            "branch, which the window would leave untrimmed"
        )
    end_tag = text(original, block.otherwise or block.close)
    if end_tag.startswith("{%-") and body[-1:].isspace():
        return (
            "uses whitespace control (`{%-`) to trim the end of the incremental "
            "branch, which the window would leave untrimmed"
        )
    if text(rewritten, shape.fallback) != body:
        return "has a fallback arm that is not its original incremental branch verbatim"
    if text(rewritten, shape.lead).strip() or text(rewritten, shape.trail).strip():
        return (
            "has text beside the window's `{% if %}` inside the incremental "
            "branch, which the fallback would run"
        )
    full_before = [
        _lf(original[: block.open[0]]),
        text(original, block.open),
        text(original, block.otherwise),
        text(original, block.otherwise_body),
        text(original, block.close),
        _lf(original[block.close[1] :]),
    ]
    full_after = [
        _lf(rewritten[: shape.open[0]]),
        text(rewritten, shape.open),
        text(rewritten, shape.otherwise),
        text(rewritten, shape.otherwise_body),
        text(rewritten, shape.close),
        _lf(rewritten[shape.close[1] :]),
    ]
    if full_before != full_after:
        return "changes its full build, which the window rewrite leaves byte-unchanged"
    return None


# --- replaying a window -------------------------------------------------------------

#: What each adapter runs where ``incremental_strategy`` is unset, read from
#: its own macros at the version ``uv.lock`` pins. A tuple is (with a
#: ``unique_key``, without one).
ADAPTER_DEFAULTS: dict[str, str | tuple[str, str]] = {
    # dbt-duckdb 1.11.1, macros/adapters.sql: duckdb__get_incremental_default_sql
    "duckdb": "delete+insert",
    "motherduck": "delete+insert",
    # dbt-postgres 1.11.0, incremental_strategies.sql
    "postgres": ("delete+insert", "append"),
    # dbt-redshift 1.11.2 dispatches to postgres (its plugin depends on it)
    "redshift": ("delete+insert", "append"),
    # dbt-snowflake 1.12.6, incremental.sql:
    # snowflake__get_incremental_default_sql
    "snowflake": "merge",
    # dbt-bigquery 1.12.5, incremental.sql:
    # dbt_bigquery_validate_get_incremental_strategy
    "bigquery": "merge",
    # dbt-databricks 1.13.1, strategies.sql: get_incremental_strategy
    "databricks": "merge",
    # dbt-trino 1.12.0 has no default of its own: dbt-core's default__ (append)
    "trino": "append",
    # dbt-clickhouse 1.10.4, impl.py calculate_incremental_strategy: no key,
    # append; a key, delete_insert or legacy (both replace by key)
    "clickhouse": ("delete+insert", "append"),
}

_UNREADABLE = object()


def _config_state(
    files: Mapping[str, str], path: str, model: str, key: str
) -> tuple[Any, str]:
    """``key`` as dbt reads it for the model, and where: its value (``None``
    where unset), or :data:`_UNREADABLE` where jinja decides it. Precedence as
    :func:`~.materialization.config_value`: the model's ``config()`` calls (the
    last wins), its YAML ``config``, then ``dbt_project.yml``'s folder config."""

    from .materialization import (
        CONFIG_CALL,
        effective_yaml_config,
        project_configs,
        strip_comments,
    )

    content = strip_comments(files.get(path, "") or "")
    regions, _text = jinja_regions(content)
    blocks = [r for r in regions if r.kind == "statement"]
    stated: list[Any] = []
    for match in CONFIG_CALL.finditer(content):
        found, value = _call_argument(match.group(1), key)
        if not found:
            continue
        inside = _inside_statement(blocks, match.start())
        stated.append(_UNREADABLE if inside else value)
    if stated:
        return stated[-1], f"in {path}'s config()"
    entry = effective_yaml_config(files, path, model)
    if key in entry:
        return _yaml_value(entry[key]), f"in {model}'s YAML config"
    value = project_configs(files)(path, key)
    return _yaml_value(value), "in dbt_project.yml's models: config"


#: Jinja statements that open a block an ``end<word>`` closes. A ``set`` does
#: only in its block form, with no ``=``.
_BLOCKS = frozenset({"if", "for", "macro", "call", "filter", "raw", "block"})


def _inside_statement(blocks: list[Any], at: int) -> bool:
    """Whether ``at`` sits inside a jinja block: an ``if``, a ``for``, a
    block-form ``set`` and the rest, read as a stack, so a closed block
    before ``at`` is closed."""

    stack: list[str] = []
    for region in blocks:
        if region.start >= at:
            break
        words = _word(region.body).split(" ")
        word = words[0]
        if word in _BLOCKS or (word == "set" and "=" not in region.body):
            stack.append(word)
        elif word.startswith("end") and stack and stack[-1] == word[3:]:
            stack.pop()
    return bool(stack)


def _call_argument(arguments: str, key: str) -> tuple[bool, Any]:
    try:
        parsed = ast.parse(f"f({arguments})", mode="eval").body
    except SyntaxError:
        return (key in arguments), _UNREADABLE if key in arguments else None
    calls = [n for n in ast.walk(parsed) if isinstance(n, ast.Call)]
    call = next(
        (c for c in calls if isinstance(c.func, ast.Name) and c.func.id == "f"), None
    )
    if call is None:
        return False, None
    stated: tuple[bool, Any] = (False, None)
    for argument in call.args:
        if isinstance(argument, ast.Dict):
            for name, value in zip(argument.keys, argument.values, strict=True):
                if isinstance(name, ast.Constant) and name.value == key:
                    stated = (True, _literal(value))
    for keyword in call.keywords:
        if keyword.arg == key:
            stated = (True, _literal(keyword.value))
    return stated


def _literal(node: ast.AST) -> Any:
    if isinstance(node, ast.Constant):
        return node.value
    if isinstance(node, ast.Name) and node.id in ("none", "None"):
        return None
    if isinstance(node, (ast.List, ast.Tuple)) and all(
        isinstance(e, ast.Constant) for e in node.elts
    ):
        return [e.value for e in node.elts]  # type: ignore[attr-defined]
    return _UNREADABLE


def _yaml_value(value: Any) -> Any:
    if isinstance(value, str) and ("{{" in value or "{%" in value):
        return _UNREADABLE
    if isinstance(value, list) and any(
        isinstance(v, str) and ("{{" in v or "{%" in v) for v in value
    ):
        return _UNREADABLE
    return value


def _has_key(value: Any) -> bool | None:
    if value is _UNREADABLE:
        return None
    if value is None:
        return False
    if isinstance(value, str):
        return bool(value.strip())
    if isinstance(value, (list, tuple)):
        return any(isinstance(v, str) and v.strip() for v in value)
    return True


def replay_refusal(
    files: Mapping[str, str], path: str, model: str, dialect: str | None
) -> tuple[str | None, str | None]:
    """``(refusal, note)`` for re-running a window of the model built from
    ``path``: a refusal where the run would load the window's rows again, a
    note where the strategy or the key cannot be read without dbt."""

    strategy, source = _config_state(files, path, model, "incremental_strategy")
    key, _key_source = _config_state(files, path, model, "unique_key")
    has_key = _has_key(key)
    if strategy is _UNREADABLE:
        return None, (
            f"'{model}': its incremental_strategy is decided by jinja, so whether "
            "re-running a partition loads its window twice was not checked; it "
            "does under `append`, and under `merge` or `delete+insert` with no "
            "unique_key"
        )
    source = f"set {source}"
    if isinstance(strategy, str) and strategy.strip().lower() == "default":
        # dbt dispatches an explicit `default` to the adapter's default macro.
        strategy = None
    if strategy is None:
        default = ADAPTER_DEFAULTS.get(dialect or "")
        if default is None:
            return None, (
                f"'{model}' sets no incremental_strategy, and the connector's "
                "adapter default is not known here, so whether re-running a "
                "partition loads its window twice was not checked"
            )
        if isinstance(default, tuple):
            if has_key is None:
                return None, (
                    f"'{model}': its unique_key is decided by jinja, so whether "
                    "re-running a partition loads its window twice was not checked"
                )
            default = default[0] if has_key else default[1]
        strategy = default
        source = f"the {dialect} adapter's default, since the model sets none"
    effective = str(strategy).strip().lower().replace("delete_insert", "delete+insert")
    fix = (
        "set incremental_strategy to 'delete+insert' or 'merge' with a unique_key "
        "the window's rows are replaced on, then declare partitions again"
    )
    if effective == "append":
        return (
            f"'{model}' declares partitions, and a re-run of a partition would load "
            f"its window twice: incremental_strategy is `append` ({source}), which "
            f"inserts every row the window selects. {fix[0].upper()}{fix[1:]}"
        ), None
    if effective in ("merge", "delete+insert"):
        if has_key is None:
            return None, (
                f"'{model}': its unique_key is decided by jinja, so whether "
                f"`{effective}` replaces a re-run window's rows was not checked"
            )
        if not has_key:
            return (
                f"'{model}' declares partitions, and a re-run of a partition would "
                f"load its window twice: incremental_strategy is `{effective}` "
                f"({source}) and it sets no unique_key, so nothing is replaced. "
                f"{fix[0].upper()}{fix[1:]}"
            ), None
    if effective == "insert_overwrite":
        partition_by, _where = _config_state(files, path, model, "partition_by")
        if dialect == "snowflake" or (dialect == "databricks" and partition_by is None):
            return None, (
                f"'{model}': incremental_strategy `insert_overwrite` ({source}) "
                f"on {dialect} overwrites the whole table"
                + (" with no partition_by" if dialect == "databricks" else "")
                + ", so each partition run would leave only its own window; "
                "`delete+insert` or `merge` with a unique_key replaces one window"
            )
    return None, None


def _incremental_bodies(sql: str) -> tuple[list[tuple[int, int]], bool]:
    """The spans of every plain ``{% if is_incremental() %}`` branch's own
    body (up to its ``elif``, ``else`` or ``endif``, nested blocks included),
    and whether ``is_incremental()`` is tested in any other condition, which
    leaves the incremental program unread here."""

    regions, _text = jinja_regions(sql)
    spans: list[tuple[int, int]] = []
    other = False
    # One entry per open ``if``: the start of a plain branch's body, or None.
    stack: list[int | None] = []
    for region in regions:
        if region.kind != "statement":
            continue
        word = _word(region.body)
        head = word.split(" ")[0]
        if head == "if":
            plain = bool(_IF_INCREMENTAL.fullmatch(word))
            other = other or (not plain and "is_incremental" in word)
            stack.append(region.end if plain else None)
        elif head in ("elif", "else", "endif") and stack:
            start = stack[-1]
            if start is not None:
                spans.append((start, region.start))
            if head == "elif":
                other = other or "is_incremental" in word
            if head == "endif":
                stack.pop()
            else:
                stack[-1] = None
        elif "is_incremental" in word:
            other = True
    return spans, other


def branch_refusal(sql: str, model: str) -> tuple[str | None, str | None]:
    """``(refusal, note)`` for a model that reads both window vars itself:
    refused where every read sits outside its ``{% if is_incremental() %}``
    branch, so the incremental run keeps the branch's own filter and a
    backfill of an old window skips that window's rows (#1904). A model with
    no such branch reads the vars on every run; one testing
    ``is_incremental()`` in another condition is a note."""

    spans, other = _incremental_bodies(sql)
    if not spans:
        if other:
            return None, (
                f"'{model}' tests is_incremental() in a condition other than a "
                "plain `{% if is_incremental() %}`, so whether its incremental "
                "run reads var('min_date') and var('max_date') was not checked"
            )
        return None, None
    regions, _text = jinja_regions(sql)
    inside = any(
        call.callee == "var" and call.args and call.args[0] in WINDOW_VARS
        for region in regions
        if any(lo <= region.start < hi for lo, hi in spans)
        for call in region.calls
    )
    if inside:
        return None, None
    return (
        f"'{model}' declares partitions and reads var('min_date') and "
        "var('max_date') only outside its `{% if is_incremental() %}` branch, so "
        "its incremental run keeps the branch's own filter and a backfill of an "
        "old window skips that window's rows. Read both vars inside the branch "
        "(the window as `>= min_date` and `< max_date` on the partitions' "
        "column), or remove them and let the plan that declares partitions "
        "write the window"
    ), None


# --- the plan's pass ----------------------------------------------------------------


def _model_of(path: str, files: Mapping[str, str]) -> str:
    from .. import model_versions as mv

    return (
        mv.label_for_file(path, mv.cached_version_map(files))
        or PurePosixPath(path).stem
    )


def _partitioned(files: Mapping[str, str], model: str) -> bool:
    from .. import model_versions as mv
    from .drafting import read_declared

    if read_declared(files, model).get("partitions") is not None:
        return True
    base, version = mv.split_label(model)
    return (
        version is not None and read_declared(files, base).get("partitions") is not None
    )


def apply(
    view: Any,
    edits: list[PlanEdit],
    targets: Iterable[tuple[str, str, str, str]],
    dialect: str | None,
) -> tuple[list[PlanEdit], list[str]]:
    """Write the window into each model a ``partitions`` declaration names,
    and hold every rewrite the plan carries to the plan check.

    ``targets`` is ``(declared model, label, SQL path, time column)`` for each
    file a declaration's ``partitions`` governs (one per version of a
    versioned model). A model already reading both vars is accepted as
    written; one an edit of this plan made read them is an agent's rewrite,
    checked against the file on disk.
    """

    from .declarations import post_change_files

    files = post_change_files(view, edits)
    original = {path: source.content for path, source in view.files.items()}
    notes: list[str] = []
    written: dict[str, str] = {}
    targets = list(targets)
    preset = sorted(declared_project_vars(files))
    if targets and len(preset) == 1:
        notes.append(
            f"dbt_project.yml sets {preset[0]} only, so a run that passes no "
            "partition window still takes the watermark arm, and a unit test that "
            "overrides neither var counts as neither run (partial) for the replay "
            "obligation"
        )
    elif targets and preset:
        notes.append(
            f"dbt_project.yml sets {', '.join(preset)}, so a run that passes no "
            "partition window still takes the window arm of a partitioned model, "
            "never its watermark, and so does a unit test that overrides neither "
            "var, which the replay obligation counts as a window test"
        )
    for _declared, label, path, column in targets:
        sql = files.get(path)
        if sql is None or path in written:
            continue
        reads = reads_window_vars(sql)
        if reads == set(WINDOW_VARS):
            # Accepted as written (an agent's rewrite is checked below), and
            # held to the rules the rewrite is: the vars govern the incremental
            # run, and a re-run window replaces its rows (#1904).
            for refusal, note in (
                branch_refusal(sql, label),
                replay_refusal(files, path, label, dialect),
            ):
                if refusal is not None:
                    raise DeclarationError(refusal)
                if note is not None:
                    notes.append(note)
            continue
        if reads:
            (one,) = reads
            notes.append(
                f"'{label}' already reads var('{one}'); a partitioned run passes it "
                "too, so that read sees the partition's window"
            )
        refusal, note = replay_refusal(files, path, label, dialect)
        if refusal is not None:
            raise DeclarationError(refusal)
        if note is not None:
            notes.append(note)
        written[path] = rewrite(sql, label, column)

    checked: list[PlanEdit] = []
    for edit in edits:
        if (
            edit.kind is EditKind.MODEL_SQL
            and edit.op is EditOp.UPSERT
            and edit.new_content is not None
            and edit.path not in written
        ):
            _check_agent_rewrite(edit, original, files, dialect, notes)
        checked.append(edit)

    out = list(checked)
    for path, content in written.items():
        at = next(
            (
                i
                for i, edit in enumerate(out)
                if edit.path == path and edit.op is EditOp.UPSERT
            ),
            None,
        )
        if at is not None:
            out[at] = out[at].model_copy(update={"new_content": content})
        else:
            out.append(
                PlanEdit(path=path, kind=EditKind.MODEL_SQL, new_content=content)
            )
    return out, notes


def _check_agent_rewrite(
    edit: PlanEdit,
    original: Mapping[str, str],
    files: Mapping[str, str],
    dialect: str | None,
    notes: list[str],
) -> None:
    """Refuse a model edit that writes the window into a partitioned model's
    branch, or edits a branch that already carries it (#1905), where its
    fallback or its full build is not the file on disk's, or its window arm
    does not select the half-open window on the partitions' column."""

    before = original.get(edit.path)
    after = edit.new_content or ""
    if before is None or reads_window_vars(after) != set(WINDOW_VARS):
        return
    windowed = reads_window_vars(before) == set(WINDOW_VARS)
    shape = nested_shape(before) if windowed else None
    if windowed and shape is None:
        return  # a window the model wrote for itself, held by #1904's rules
    model = _model_of(edit.path, files)
    if not _partitioned(files, model):
        return
    if shape is not None:
        # The branch as it read before the window: the fallback arm in its
        # place, every byte of the full build kept.
        before = before[: shape.open[1]] + (
            before[shape.fallback[0] : shape.fallback[1]] + before[shape.trail[1] :]
        )
    column = _window_column(files, model)
    reason = check_rewrite(before, after) or (
        window_arm_refusal(after, column, _passed_through(before, column))
        if column is not None
        else None
    )
    if reason is not None:
        if shape is not None:
            raise DeclarationError(
                f"'{model}' declares partitions, and this plan's edit to "
                f"{edit.path} changes its windowed incremental branch, but the "
                f"result {reason}. Change only the window arm, or write the model "
                "without the window and declare partitions again in the same "
                "plan, which writes it"
            )
        raise DeclarationError(
            f"'{model}' declares partitions, and this plan's edit to {edit.path} "
            "rewrites its incremental branch for the window, but the rewrite "
            f"{reason}. "
            "Leave the branch as it was and let the plan that declares partitions "
            "write the window, or make any other change to the model in a plan of "
            "its own"
        )
    refusal, note = replay_refusal(files, edit.path, model, dialect)
    if refusal is not None:
        raise DeclarationError(refusal)
    if note is not None:
        notes.append(note)


def _window_column(files: Mapping[str, str], model: str) -> str | None:
    """The column the model's partitions are cut on, as its YAML leaves it:
    the ``partitions.column`` named, else its one ``role: time`` column."""

    from .. import model_versions as mv
    from .drafting import read_declared

    declared = read_declared(files, model)
    partitions = declared.get("partitions")
    base, version = mv.split_label(model)
    if partitions is None and version is not None:
        partitions = read_declared(files, base).get("partitions")
    if isinstance(partitions, dict) and isinstance(partitions.get("column"), str):
        return str(partitions["column"])
    times = [
        name
        for name, column in (declared.get("columns") or {}).items()
        if isinstance(column, dict) and column.get("role") == "time"
    ]
    return times[0] if len(times) == 1 else None


def held_by_construction(project: Any, edits: Iterable[PlanEdit]) -> set[str]:
    """The models whose edit in this plan is a partition window rewrite the
    plan check holds: the file on disk read neither var pair, the edit reads
    both, and the fallback and the full build are the file's. A comparison
    cannot see that branch, so none is offered for them."""

    from pathlib import Path

    from ..dbt_project import DbtProjectError
    from ..dbt_project import load as load_project
    from .declarations import post_change_files

    edits = list(edits)
    candidates: list[tuple[PlanEdit, str]] = []
    for edit in edits:
        if (
            edit.kind is not EditKind.MODEL_SQL
            or edit.op is not EditOp.UPSERT
            or edit.new_content is None
        ):
            continue
        path = Path(project) / edit.path
        if not path.is_file():
            continue
        try:
            before = path.read_text(encoding="utf-8")
        except (OSError, UnicodeDecodeError):
            # Unreadable here: it is held by nothing, and its offer stands.
            continue
        if reads_window_vars(before) == set(WINDOW_VARS):
            continue
        if reads_window_vars(edit.new_content) != set(WINDOW_VARS):
            continue
        candidates.append((edit, before))
    if not candidates:
        return set()
    # Read only where an edit could be a window rewrite; a project that cannot
    # be read cannot say a model is partitioned, so its offer stands.
    try:
        files = post_change_files(load_project(project), edits)
    except (DbtProjectError, OSError):
        return set()
    held: set[str] = set()
    for edit, before in candidates:
        model = _model_of(edit.path, files)
        if (
            _partitioned(files, model)
            and check_rewrite(before, edit.new_content or "") is None
        ):
            held.add(PurePosixPath(edit.path).stem)
    return held


def time_column_type(
    files: Mapping[str, str],
    label: str,
    path: str,
    column: str,
    cache: Any = None,
) -> tuple[str | None, str]:
    """The type of the model's time ``column`` and where it was read, or
    ``(None, "")``: its YAML ``data_type``, else a cast the model's full build
    writes for it, else the exploration cache's profile of the model's own
    relation, else of the one input a bare column passes through from."""

    from .. import model_versions as mv

    base, version = mv.split_label(label)
    yaml_type = _yaml_data_type(files, base, version, column)
    if yaml_type:
        return yaml_type, "its YAML data_type"
    sql = files.get(path) or ""
    traced = _trace_column_origin(sql, column)
    if traced is not None and traced[0] == "cast":
        return traced[1], "the cast in its SQL"
    if cache is not None:
        model_paths = _model_paths(files)
        # A model with config(alias=...) is profiled under its alias, not
        # the name the model writes (#2017).
        own_relation = _alias_of_model(files, model_paths, base) or base
        found = _cached_type(cache, own_relation, column)
        if found:
            return found, "the exploration cache's profile of the model"
        if traced is not None and traced[0] == "input":
            from .test_scaffold import (
                _cached_relation,
                _declared_source_relations,
                _source_key,
            )

            _, origin_name, input_column = traced
            matched = _matching_input(sql, origin_name)
            if matched is not None:
                # A source() is profiled under the relation its YAML
                # declares (schema, identifier), which can differ from the
                # table name the model writes (#1908). Resolve it the way
                # the unit test scaffold does, keeping the bare-name lookup
                # where the declared relation was never cached.
                relation = matched.name
                if matched.literal.startswith("source("):
                    declared = _declared_source_relations(files)
                    known = [
                        d.identifier for d in getattr(cache, "datasets", None) or []
                    ]
                    relation = (
                        _cached_relation(declared.get(_source_key(matched), ""), known)
                        or relation
                    )
                elif matched.literal.startswith("ref("):
                    relation = (
                        _alias_of_model(files, model_paths, matched.name)
                        or matched.name
                    )
                found = _cached_type(cache, relation, input_column)
                if found:
                    return found, f"the exploration cache's profile of {relation}"
    return None, ""


def _matching_input(sql: str, origin_name: str) -> Any:
    """The single ``ref()``/``source()`` call in ``sql`` whose name matches
    ``origin_name``, or ``None`` when none does or two different calls share
    that name."""

    from ..dbt_project import REF_PATTERN, SOURCE_PATTERN
    from .test_scaffold import ModelInput

    targets = {origin_name.lower(), origin_name.rsplit(".", 1)[-1].lower()}
    by_literal: dict[str, ModelInput] = {}
    for match in REF_PATTERN.finditer(sql):
        name = match.group(1)
        if name.lower() in targets:
            literal = f"ref('{name}')"
            by_literal.setdefault(literal, ModelInput(name, literal))
    for match in SOURCE_PATTERN.finditer(sql):
        name = match.group(2)
        if name.lower() in targets:
            literal = f"source('{match.group(1)}', '{name}')"
            by_literal.setdefault(literal, ModelInput(name, literal))
    if len(by_literal) != 1:
        return None
    return next(iter(by_literal.values()))


def _model_paths(files: Mapping[str, str]) -> list[str]:
    """The model roots configured in ``dbt_project.yml``, defaulting to
    ``["models"]``."""

    try:
        project = yaml.safe_load(files.get("dbt_project.yml") or "") or {}
    except yaml.YAMLError:
        project = {}
    raw = project.get("model-paths") if isinstance(project, dict) else None
    if isinstance(raw, list):
        paths = [p.strip("/") for p in raw if isinstance(p, str) and p.strip("/")]
        if paths:
            return paths
    return ["models"]


def _alias_of_model(
    files: Mapping[str, str], model_paths: list[str], name: str
) -> str | None:
    """The ``config(alias=...)``/YAML alias of ``name``, or ``None``."""

    from .drafting import _alias_of_model as resolve

    return resolve(files, model_paths, name)


def _trace_column_origin(
    sql: str, column: str
) -> tuple[str, str, str] | tuple[str, str] | tuple[str] | None:
    """Where ``column`` comes from in the model's full build, traced through
    CTEs and subqueries the way :func:`_output_origin` traces an output
    column: ``("cast", type)`` for a cast anywhere on the path,
    ``("input", relation, input_column)`` for a bare column read from one
    input, ``("computed",)`` for a column whose value the model computes,
    and ``None`` when the shape cannot be placed."""

    import sqlglot
    from sqlglot import exp

    from .row_attribution import naming_resolver, render_model_sql
    from .test_scaffold import _incremental_variants

    variants = _incremental_variants(sql)
    program = variants.full if variants is not None else sql
    try:
        parsed = sqlglot.parse_one(
            render_model_sql(program, naming_resolver), read="duckdb"
        )
    except Exception:
        return None
    while isinstance(parsed, exp.Subquery):
        parsed = parsed.this
    if not isinstance(parsed, exp.Select):
        return None
    try:
        return _trace_column_in(parsed, {}, column)
    except Exception:
        return None


def _trace_column_in(
    query: Any,
    env: dict[str, Any],
    name: str,
    position: int | None = None,
    *,
    after: int | None = None,
) -> tuple[str, str, str] | tuple[str, str] | tuple[str] | None:
    """Trace one output column of ``query``: a cast wins wherever it sits
    on the path, a bare column traces to the input it was read from."""

    from sqlglot import exp

    while isinstance(query, exp.Subquery):
        query = query.this
    if not isinstance(query, exp.Select):
        return None
    # A cast names its type whatever the FROM holds, so sources that cannot be
    # placed only stop a bare column or a ``*`` from being traced on.
    scope = _scope_sources(query, env)
    sources = scope[1] if scope is not None else None
    target = name.lower()

    def trace_projection(projection: Any):
        inner = projection.this if isinstance(projection, exp.Alias) else projection
        while isinstance(inner, exp.Paren):
            inner = inner.this
        if isinstance(inner, (exp.Cast, exp.TryCast)) and inner.to is not None:
            return ("cast", inner.to.sql(dialect="duckdb"))
        if not isinstance(inner, exp.Column):
            return ("computed",)
        if sources is None:
            return None
        qualifier = (inner.table or "").lower()
        if qualifier:
            if qualifier not in sources:
                return None
            source = sources[qualifier]
        elif len(sources) == 1:
            source = next(iter(sources.values()))
        else:
            return None
        return _trace_column_from_source(source, inner.name)

    if position is not None or after is not None:
        projections = list(query.expressions)
        if any(
            isinstance(p, exp.Star)
            or (isinstance(p, exp.Column) and isinstance(p.this, exp.Star))
            for p in projections
        ):
            return None
        if position is None:
            # ``after``: the projections before it were renamed by a column
            # list, so only the rest can still output this name.
            named = [
                p
                for p in (projections[after:] if after is not None else projections)
                if (p.alias_or_name or "").lower() == target
            ]
            if len(named) != 1:
                return ("computed",) if not named else None
            return trace_projection(named[0])
        if position >= len(projections):
            return None
        return trace_projection(projections[position])

    for projection in query.expressions:
        if isinstance(projection, exp.Star) or (
            isinstance(projection, exp.Column) and isinstance(projection.this, exp.Star)
        ):
            continue
        if (projection.alias_or_name or "").lower() == target:
            return trace_projection(projection)
    if sources is None:
        return None
    passing: list[Any] = []
    for projection in query.expressions:
        if isinstance(projection, exp.Star):
            star, modifiers = projection, projection
        elif isinstance(projection, exp.Column) and isinstance(
            projection.this, exp.Star
        ):
            star, modifiers = projection, projection.this
        else:
            continue
        if not _star_keeps(modifiers, target):
            excluded = modifiers.args.get("except_") or modifiers.args.get("except")
            if any(
                (getattr(e, "name", "") or "").lower() == target for e in excluded or []
            ):
                continue  # excluded: this star does not output it
            return ("computed",)  # replaced or renamed onto the column
        qualifier = (star.table or "").lower() if isinstance(star, exp.Column) else ""
        if qualifier and qualifier not in sources:
            return None
        over = [sources[qualifier]] if qualifier else list(sources.values())
        if len(over) != 1:
            return None  # which of the joined sources holds it is the warehouse's
        passing.append(over[0])
    if len(passing) == 1:
        return _trace_column_from_source(passing[0], target)
    return ("computed",) if not passing else None


def _trace_column_from_source(
    source: Any, name: str
) -> tuple[str, str, str] | tuple[str, str] | tuple[str] | None:
    """Trace ``name`` from a source of a SELECT: an input relation by its
    name, or a CTE/subquery by its own outputs, honouring a renamed
    column list."""

    if isinstance(source, str):
        return ("input", source, name)
    query, env, renamed = source
    if not renamed:
        return _trace_column_in(query, env, name)
    if name.lower() in renamed:
        return _trace_column_in(query, env, name, renamed.index(name.lower()))
    return _trace_column_in(query, env, name, after=len(renamed))


def _yaml_data_type(
    files: Mapping[str, str], model: str, version: str | None, column: str
) -> str | None:
    """The ``data_type`` the model's YAML gives ``column``: for a version, from
    its effective entry (its own columns replacing the shared ones), so a
    version that declares its own column without a type falls through."""

    from .. import model_versions as mv

    versioned = mv.lookup(mv.cached_version_map(files), model) if version else None
    item = versioned.version(version) if versioned is not None and version else None
    if versioned is not None and item is not None:
        entry = mv.effective_entry(versioned.entry, item.item)
        for col in entry.get("columns") or []:
            if (
                isinstance(col, dict)
                and str(col.get("name", "")).lower() == column.lower()
            ):
                found = col.get("data_type")
                return found if isinstance(found, str) else None
        return None
    for path, text in sorted(files.items()):
        if not path.endswith((".yml", ".yaml")) or path == "dbt_project.yml":
            continue
        try:
            parsed = yaml.safe_load(text)
        except yaml.YAMLError:
            continue
        listed = parsed.get("models") if isinstance(parsed, dict) else None
        for entry in listed if isinstance(listed, list) else []:
            if not isinstance(entry, dict) or entry.get("name") != model:
                continue
            blocks = [entry.get("columns")]
            for item in entry.get("versions") or []:
                if isinstance(item, dict) and str(item.get("v")) == str(version):
                    blocks.insert(0, item.get("columns"))
            for block in blocks:
                for col in block if isinstance(block, list) else []:
                    if (
                        isinstance(col, dict)
                        and str(col.get("name", "")).lower() == column.lower()
                        and isinstance(col.get("data_type"), str)
                    ):
                        return col["data_type"]
    return None


def _projection(sql: str, column: str) -> Any:
    """The outermost SELECT's projection named ``column`` in the model's full
    build, or ``None`` where it cannot be read statically."""

    import sqlglot
    from sqlglot import exp

    from .row_attribution import naming_resolver, render_model_sql
    from .test_scaffold import _incremental_variants

    variants = _incremental_variants(sql)
    program = variants.full if variants is not None else sql
    try:
        parsed = sqlglot.parse_one(
            render_model_sql(program, naming_resolver), read="duckdb"
        )
    except Exception:  # unreadable statically: the type stays unknown
        return None
    while isinstance(parsed, exp.Subquery):
        parsed = parsed.this
    if not isinstance(parsed, exp.Select):
        return None
    for projection in parsed.expressions:
        if (projection.alias_or_name or "").lower() == column.lower():
            return projection
    return None


def _cached_type(cache: Any, relation: str, column: str) -> str | None:
    from ..cache import match_identifier

    datasets = getattr(cache, "datasets", None) or []
    matches = match_identifier(relation, [d.identifier for d in datasets])
    if len(matches) != 1:
        return None
    dataset = next(d for d in datasets if d.identifier == matches[0])
    for profiled in dataset.columns:
        if profiled.name.lower() == column.lower() and profiled.data_type:
            return str(profiled.data_type)
    return None


def declared_project_vars(files: Mapping[str, str]) -> set[str]:
    """The window vars ``dbt_project.yml`` sets, which would take the window
    arm on a run that passes none."""

    try:
        project = yaml.safe_load(files.get("dbt_project.yml") or "") or {}
    except yaml.YAMLError:
        return set()
    if not isinstance(project, dict):
        return set()
    name = project.get("name")
    variables = _project_vars(project, name if isinstance(name, str) else "")
    return {key for key in WINDOW_VARS if variables.get(key) is not None}


# --- the models a plan's YAML gives or takes partitions --------------------------


def partitions_changes(
    before: Mapping[str, str] | None,
    after: Mapping[str, str],
    paths: Iterable[str],
) -> list[str]:
    """The models whose declared ``partitions`` differ between ``before`` and
    ``after`` (#1903): added, changed or removed. A ``partitions`` written in
    YAML alone turns on a schedule whose window run a ``--for-plan`` build owes
    a test of, though the plan writes no SQL.

    Only the models a YAML file in ``paths`` names, on either side, are read: a
    version of a versioned model by its label (``dim_teams.v2``). The two
    declarations are compared as parsed values, so reflowing the YAML is not a
    change. With ``before`` unknown (``None``), every such model is returned,
    since a removal cannot be told from no ``partitions`` at all, so the
    obligation reads unchecked rather than going missing. Never raises.
    """

    from .drafting import read_declared

    wanted = [p for p in paths if p.endswith((".yml", ".yaml"))]
    names: set[str] = set()
    for files in (before, after):
        for path in wanted if files is not None else ():
            names.update(_models_named(files.get(path)))

    def declared(files: Mapping[str, str], model: str) -> Any:
        try:
            return read_declared(files, model).get("partitions")
        except Exception:  # an unreadable side reads as none
            return None

    if before is None:
        # Nothing to compare with: a removal reads as no partitions after, so
        # every model the plan's YAML names counts, declared or not.
        return sorted(names)
    return [
        model
        for model in sorted(names)
        if declared(before, model) != declared(after, model)
    ]


def _models_named(text: str | None) -> set[str]:
    """Each model a YAML file has an entry for, and each version's label."""

    if not text:
        return set()
    try:
        parsed = yaml.safe_load(text)
    except yaml.YAMLError:
        return set()
    if not isinstance(parsed, dict):
        return set()
    found: set[str] = set()
    for entry in parsed.get("models") or []:
        if not isinstance(entry, dict) or not isinstance(entry.get("name"), str):
            continue
        name = entry["name"]
        labels = {
            f"{name}.v{item['v']}"
            for item in entry.get("versions") or []
            if isinstance(item, dict) and item.get("v") is not None
        }
        # A versioned model is read by version: each label's effective entry
        # merges the shared one, so moving a shared `partitions` onto each
        # version changes no version, and the bare name is never compared.
        found.update(labels or {name})
    return found
