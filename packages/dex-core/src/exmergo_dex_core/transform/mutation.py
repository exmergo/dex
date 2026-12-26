"""Planted defects for a model's tests to catch, and the reading of what they caught.

A test suite that passes proves the tests ran, not that they would notice if the
model were wrong. Counting tests does not distinguish the two, and neither does
coverage in any sense dbt can report: a model with a `not_null` on its key and a
model with a unit test pinning its arithmetic both read as "tested".

The way to tell them apart is to break the model on purpose and see whether
anything complains. Each mutation here stands for a defect class that recurs in
real analytics code, so a mutant that survives is not a curiosity about SQL: it
is a sentence about the suite, that this defect could ship through it. The
report is written that way, in the defect's terms rather than as a diff, because
the reader's next action is to write a test, not to read SQL they already know.

Three properties this module keeps, all of them load-bearing:

- **Pure.** Nothing here runs dbt, opens a connection, or touches the filesystem.
  It turns SQL into other SQL and reads statuses. That is what makes the defect
  library testable without a warehouse, and it is why the caller owns every
  decision about cost.
- **Mutants never compound.** Each one is applied to a fresh copy of the parsed
  tree, so a survivor means *this* defect survived, not this defect on top of the
  previous one.
- **The identity is a mutant too.** The unmutated tree goes through the same
  render, so a round trip that changes what the tests see shows up once, in the
  baseline, instead of being blamed on every mutant separately.

Mutation runs against the model's **compiled** SQL, which is what makes it work
on real projects: dbt has already expanded the macros, the ``var()`` calls and
the ``{% if %}`` branches, so a model that plan-time attribution has to refuse
for its jinja is mutated here without complaint. The cost is that the compiled
form names physical relations, and a test fixture addresses its inputs by
``ref()``. :func:`prepare` restores those references so both halves work.

A survivor is not always a gap in the assertions. Some mutants produce exactly
the model's rows on the data the dev target holds (an inner join where every key
resolves, a window frame no partition is long enough to reach), and no test over
that data could ever tell them apart; only a fixture that reaches the case can.
:func:`equivalence_model` measures that, as the size of the symmetric difference
between the mutant's rows and the model's, counted over whole-row fingerprints.
It counts a multiset rather than a set, so a mutant that only duplicates rows
still differs, and it projects four integers and nothing else, so no row value
can leave the warehouse through it.

A defect is also caught if a test on a model *downstream* fails. dbt inlines an
ephemeral model into whatever reads it, so making the models that read the
mutant ephemeral too routes the defect through them and into their tests with
nothing materialized. :func:`downstream_closure` decides which of them can carry
it, and :func:`classify` keeps a catch there apart from a catch by the model's own
tests, so the per-model score still answers for the model's own suite.

An incremental model is two programs, and an ephemeral model is never
incremental, so its compiled SQL is only the full build: the
``{% if is_incremental() %}`` branch, where the watermark comparison lives, is
never in it (#1132). :func:`incremental_source` rewrites the model file with the
branch taken, the caller compiles that a second time, and
:func:`enumerate_mutants` plants comparison and filter defects in the sites only
that program has, under the same cap, as a batch of their own.
"""

from __future__ import annotations

import json
import re
from collections.abc import Callable, Iterable, Sequence
from dataclasses import dataclass, field
from typing import Any, NamedTuple

import sqlglot
from sqlglot import expressions as exp

from .. import sql_shape
from ..errors import DexError
from . import window_frames

#: How many mutants one run may execute. Every mutant is a dbt invocation, so
#: this is a bound on wall time and on spend, not a matter of taste. A caller may
#: ask for fewer; nothing may ask for more, because the ceiling is what makes the
#: command's cost predictable before it is priced.
MAX_MUTANTS = 20

#: How many models downstream of the mutant a run will route it through. Each
#: one is inlined, with the mutant beneath it, into every test that reads it, so
#: the statements grow with the chain; the nearest models are the ones whose
#: tests most often pin what the mutated model feeds them, so they are kept first.
MAX_DOWNSTREAM_MODELS = 50

#: What every mutant is written into the copied project with. Appended rather
#: than prepended: dbt gives scalar config keys to the *last* ``config()`` call
#: in a file, so a model carrying its own ``materialized='incremental'`` would
#: otherwise win and the mutant would build a relation.
#:
#: Each key earns its place. ``ephemeral`` means dbt inlines the mutant into each
#: test as a CTE and materializes nothing, so no relation is created, replaced or
#: dropped, and there is nothing to clean up. ``contract`` off because a mutant
#: legitimately changes the shape a contract pins, and the contract failing would
#: mask whether the tests noticed. ``access='protected'`` because dbt refuses to
#: parse a `public` model that is ephemeral, which would otherwise make this
#: command unusable on exactly the models most worth testing.
EPHEMERAL_HEADER = (
    "{{ config(materialized='ephemeral', contract={'enforced': false}, "
    "access='protected') }}"
)

#: dbt's own prefix for an inlined ephemeral parent.
DBT_CTE_PREFIX = "__dbt__cte__"

#: What ``{{ this }}`` is written as before the incremental program is compiled.
#: dbt renders ``this`` as the model's physical relation even when the model is
#: ephemeral, and a unit test binds its ``this`` fixture only to the jinja, so it
#: has to survive the compile as a name :func:`prepare` can turn back into
#: ``{{ this }}``. The leading ``__dex`` keeps it apart from any project's names.
THIS_SENTINEL = "__dex_this__"

#: The defect classes planted in an incremental branch. A branch's job is to
#: choose the rows a run loads, so a boundary and a filter are what it can get
#: wrong; everything else it shares with the full build, where it is planted.
INCREMENTAL_OPERATORS = ("comparison", "predicate_drop", "predicate_negate")

#: Why an incremental survivor is never compared on the dev data: its program
#: reads ``{{ this }}``, which is the model itself, so outside a unit test there
#: is no relation to read it from without building one.
INCREMENTAL_NOT_COMPARED = (
    "the incremental branch reads {{ this }}, which only a unit test fixture "
    "supplies here, so it is not compared with the model on the dev data"
)

_IS_INCREMENTAL_CALL = re.compile(r"\bis_incremental\s*\(\s*\)")

#: The unmutated model, written beside the mutant under a name of its own so the
#: equivalence check has something to compare each survivor against. Both sides
#: reach the warehouse through dbt's same ephemeral inlining, so a difference
#: between them is the mutant's and never the harness's.
BASELINE_TWIN = "dex_mutation_baseline"

#: The aggregate comparison of whatever the model file holds against the twin.
EQUIVALENCE_NODE = "dex_mutation_equivalence"

#: How each warehouse fingerprints a whole row, given the alias it is read under.
#: All four are type tolerant, so a mutant that turns a column into a typed NULL
#: hashes differently instead of failing the join. A connector missing here gets
#: no equivalence check rather than an unverified one: a fingerprint that quietly
#: skipped a column would report a mutant that changes it as equivalent.
_ROW_FINGERPRINT = {
    "duckdb": "hash({alias})",
    "bigquery": "farm_fingerprint(to_json_string({alias}))",
    "snowflake": "hash(*)",
    "postgres": "hashtextextended({alias}::text, 0)",
}

#: The four integers the comparison projects, and the only thing it may return.
EQUIVALENCE_COUNTS = (
    "mutant_rows",
    "baseline_rows",
    "only_in_mutant",
    "only_in_baseline",
)

_EQUIVALENCE_SQL = """\
with dex_mutant as (
    select {mutant_row} as dex_row from {mutant} as dex_m
),
dex_baseline as (
    select {baseline_row} as dex_row from {baseline} as dex_b
),
dex_mutant_rows as (
    select dex_row, count(*) as dex_n from dex_mutant group by dex_row
),
dex_baseline_rows as (
    select dex_row, count(*) as dex_n from dex_baseline group by dex_row
)
select
    coalesce(sum(coalesce(m.dex_n, 0)), 0) as mutant_rows,
    coalesce(sum(coalesce(b.dex_n, 0)), 0) as baseline_rows,
    coalesce(sum(case when coalesce(m.dex_n, 0) > coalesce(b.dex_n, 0)
        then coalesce(m.dex_n, 0) - coalesce(b.dex_n, 0) else 0 end), 0)
        as only_in_mutant,
    coalesce(sum(case when coalesce(b.dex_n, 0) > coalesce(m.dex_n, 0)
        then coalesce(b.dex_n, 0) - coalesce(m.dex_n, 0) else 0 end), 0)
        as only_in_baseline
from dex_mutant_rows as m
full outer join dex_baseline_rows as b on m.dex_row = b.dex_row
"""

#: What an operator hands back: the fragment before, the fragment after, and
#: the sentence describing the defect. ``None`` when the site turned out not to
#: be mutable after all.
Applied = tuple[str, str, str]

_PLACEHOLDER = "__dex_ref_{}__"
_PLACEHOLDER_RE = re.compile(r"__dex_ref_(\d+)__")

# A defect is only worth reporting if the reader can act on it, and the action is
# always the same shape: write the test that would have caught this. Naming that
# test per operator is what turns a finding into a next step.
_SUGGESTED_TEST = {
    "comparison": "a unit test with a row exactly on the boundary",
    "predicate_drop": "an `expression_is_true` test asserting the filter holds",
    "predicate_negate": "an `expression_is_true` test asserting the filter holds",
    "join_type": "a `relationships` test, or a row-count assertion against the parent",
    # Deliberately not `accepted_values`: a dropped branch makes its rows fall
    # through to a category that is still in the allowed list, so that test
    # cannot see it. Only an assertion that a known input lands in a known
    # category can.
    "case_branch": "a unit test with a row in each branch's category",
    "division": "a unit test pinning a known ratio",
    "window_frame": "a unit test over several rows in one partition",
    "aggregate": "a unit test with more than one row per group",
}

# A defect in the incremental branch is only reachable by a unit test that runs
# the branch, so each suggestion names dbt's override and the `this` fixture
# first: without them, no assertion of any kind reaches the code.
_SUGGESTED_INCREMENTAL = {
    "comparison": (
        "a unit test that overrides is_incremental to true, with a `this` "
        "fixture and an input row exactly on the boundary the branch compares"
    ),
    "predicate_drop": (
        "a unit test that overrides is_incremental to true, with a `this` "
        "fixture and an input row the branch's filter has to exclude"
    ),
    "predicate_negate": (
        "a unit test that overrides is_incremental to true, with a `this` "
        "fixture and an input row the branch's filter has to exclude"
    ),
}

# Once the dev data has been compared, the two kinds of survivor need different
# tests. One the data cannot tell apart needs a fixture that reaches the case at
# all, since no assertion over today's rows can see it; one the data already
# tells apart needs an assertion over those rows, which would catch it today.
_SUGGESTED_BY_EQUIVALENCE = {
    "comparison": (
        "a unit test with a row exactly on the boundary",
        "an `expression_is_true` test pinning which side of the boundary the "
        "rows sitting on it belong to",
    ),
    "predicate_drop": (
        "a unit test with a row the filter has to exclude",
        "an `expression_is_true` test asserting the filter holds over the model's rows",
    ),
    "predicate_negate": (
        "a unit test with a row the filter has to exclude",
        "an `expression_is_true` test asserting the filter holds over the model's rows",
    ),
    "join_type": (
        "a unit test with a row whose key has no match in the joined relation",
        "a `relationships` test, or a row-count assertion against the parent",
    ),
    "case_branch": (
        "a unit test with a row in the dropped branch's category",
        "a singular test asserting that rows meeting the branch's condition "
        "land in its category",
    ),
    "division": (
        "a unit test pinning a known ratio",
        "an `expression_is_true` test bounding the ratio",
    ),
    "window_frame": (
        "a unit test with a partition longer than the frame",
        "a unit test over several rows in one partition, since a data "
        "assertion rarely pins a frame",
    ),
    "aggregate": (
        "a unit test with more than one row per group",
        "a singular test reconciling the total against its source",
    ),
}


class MutationError(DexError):
    """A model dex will not mutate, always saying which property stopped it."""


@dataclass(frozen=True)
class ParentRelation:
    """One input of the model, in both the spellings that matter.

    ``rendered`` is how the compiled SQL names it: a physical relation for an
    ordinary parent, or dbt's ``__dbt__cte__`` alias for one that is ephemeral.
    ``jinja`` is how a dbt file has to name it for a unit test fixture to bind.
    """

    rendered: str
    jinja: str
    ephemeral: bool = False


@dataclass
class PreparedModel:
    """A model's compiled SQL, parsed, with its inputs turned back into refs."""

    tree: exp.Expression
    dialect: str
    refs: dict[str, str] = field(default_factory=dict)
    rendered: dict[str, str] = field(default_factory=dict)
    notes: list[str] = field(default_factory=list)

    def compiled(self, tree: exp.Expression | None = None) -> str:
        """The tree as the warehouse spells it, for pricing a statement.

        The model file :func:`render` writes is jinja, which no SQL parser reads,
        so it cannot be spliced into a test's compiled SQL to price what that
        test will scan. This is the same tree with each placeholder put back as
        the relation dbt compiled it to. An ephemeral parent comes back as its
        ``__dbt__cte__`` alias rather than as a copy of its body, because dbt
        hoists every ephemeral ancestor into the statement around the model as
        a sibling CTE, and the alias is what resolves there.
        """

        sql = (tree if tree is not None else self.tree).sql(dialect=self.dialect)
        return _PLACEHOLDER_RE.sub(
            lambda match: self.rendered.get(match.group(0), match.group(0)), sql
        )

    def readable(self, text: str) -> str:
        """The same text with dex's internal ref placeholders spelled as names.

        Placeholders exist so a reference survives SQL generation as an
        identifier. They must never reach a person: a finding that says the join
        to ``__dex_ref_1__`` changed names nothing the reader can act on.
        """

        def name(match: re.Match[str]) -> str:
            jinja = self.refs.get(match.group(0), match.group(0))
            quoted = re.search(r"'([^']+)'\s*\)\s*\}\}", jinja)
            return quoted.group(1) if quoted else jinja

        return _PLACEHOLDER_RE.sub(name, text)


@dataclass(frozen=True)
class Mutant:
    """One planted defect: what it is, where, and what would have caught it.

    ``body`` is the model file dbt runs; ``compiled`` is the same mutant as the
    warehouse spells it, which is what pricing splices into a test's SQL.
    """

    id: str
    operator: str
    scope: str
    defect: str
    before: str
    after: str
    suggested_test: str
    body: str
    compiled: str = ""
    #: For a window-frame mutant, the bound it moved and the boundary a fixture
    #: has to reach (see :func:`_frame_payload`); ``None`` for every other class.
    frame: dict[str, object] | None = None

    def payload(self) -> dict[str, object]:
        record: dict[str, object] = {
            "id": self.id,
            "operator": self.operator,
            "scope": self.scope,
            "defect": self.defect,
            "before": self.before,
            "after": self.after,
            "suggested_test": self.suggested_test,
        }
        if self.frame is not None:
            record["frame"] = self.frame
        return record


@dataclass
class IncrementalBatch:
    """The mutants planted in an incremental model's ``is_incremental()`` branch.

    Kept apart from the full build's because it is a different program, run
    against different tests: only a unit test that overrides ``is_incremental``
    to true executes the branch. ``identity`` is the branch-taken model file,
    with ``{{ this }}`` restored, that those tests run as their baseline.
    ``elided`` and ``considered`` are this program's share of the run's cap.
    """

    identity: str
    identity_compiled: str = ""
    mutants: list[Mutant] = field(default_factory=list)
    elided: dict[str, int] = field(default_factory=dict)
    considered: int = 0

    @property
    def elided_total(self) -> int:
        """How many of the branch's mutants the cap cut, across classes."""

        return sum(self.elided.values())


@dataclass
class MutantBatch:
    """The mutants a run will execute, and an honest account of the rest.

    ``elided`` is per operator rather than a single number because the cap is
    spread across defect classes: a caller who sees five comparison mutants and
    no join mutant has to be able to tell "this model has no joins" from "the cap
    cut the joins off".

    ``mutants``, ``elided`` and ``considered`` describe the full build.
    ``incremental`` holds the branch's own, and is ``None`` for a model with no
    branch dex compiled; the cap binds both together.
    """

    identity: str
    mutants: list[Mutant] = field(default_factory=list)
    elided: dict[str, int] = field(default_factory=dict)
    considered: int = 0
    unparsed: int = 0
    cap: int = MAX_MUTANTS
    identity_compiled: str = ""
    #: Window-frame bounds no mutant moves, each with a ``reason_code``. They
    #: are not mutants, so they count toward neither ``considered`` nor the cap;
    #: they are listed so a boundary nothing tested never reads as tested.
    unsupported: list[dict[str, str]] = field(default_factory=list)
    incremental: IncrementalBatch | None = None

    @property
    def elided_total(self) -> int:
        """How many of the full build's mutants the cap cut, across classes."""

        return sum(self.elided.values())


@dataclass(frozen=True)
class Verdict:
    """What one mutant's run says about the suite.

    ``caught_by`` names the model's own tests that failed; ``caught_downstream``
    the tests on models downstream of it that did, which is reported even when
    the model's own tests caught the defect too.
    """

    outcome: str
    caught_by: list[str] = field(default_factory=list)
    warn_only: bool = False
    caught_downstream: list[str] = field(default_factory=list)


@dataclass
class DownstreamClosure:
    """The models a mutant can be routed through, and the ones it cannot.

    ``eligible`` is in walk order, nearest first. ``cut`` names each model where
    the walk stopped and why; nothing below a cut model is visited, because the
    mutant cannot pass through a relation that is read as it stands in the
    warehouse. ``elided`` counts the eligible models the cap left out, which
    are cut in the same sense.
    """

    eligible: list[str] = field(default_factory=list)
    cut: list[dict[str, str]] = field(default_factory=list)
    elided: int = 0

    @property
    def blocked(self) -> set[str]:
        return {entry["unique_id"] for entry in self.cut}


@dataclass(frozen=True)
class Equivalence:
    """Whether a survivor's output differs from the model's on the dev data.

    ``equivalent`` means the mutant and the model produced the same rows, so no
    test over that data could have told them apart. ``distinguishable`` means
    the data already differs and no test looked. ``not_checked`` carries the
    reason, because a survivor that was never compared must not read as either.
    The counts are the comparison itself: aggregates, never a row.
    """

    status: str
    mutant_rows: int | None = None
    baseline_rows: int | None = None
    only_in_mutant: int | None = None
    only_in_baseline: int | None = None
    reason: str | None = None

    @classmethod
    def unchecked(cls, reason: str) -> Equivalence:
        return cls(status="not_checked", reason=reason)

    def payload(self) -> dict[str, object]:
        return {
            "status": self.status,
            "only_in_mutant": self.only_in_mutant,
            "only_in_baseline": self.only_in_baseline,
            "mutant_rows": self.mutant_rows,
            "baseline_rows": self.baseline_rows,
            "reason": self.reason,
        }


# --- preparing the model -------------------------------------------------------


def prepare(
    compiled_code: str,
    *,
    dialect: str,
    parents: Sequence[ParentRelation] = (),
) -> PreparedModel:
    """Parse a model's compiled SQL and put its ``ref()`` and ``source()`` back.

    dbt compiles a reference into a physical relation name, and inlines an
    ephemeral parent as a ``__dbt__cte__`` CTE. Both have to be undone: a unit
    test binds its fixtures to the *reference*, so a mutant that still named the
    warehouse relation would quietly read real data in a test that was supposed
    to be reading fixtures, and would pass for the wrong reason.

    Matching is exact on the parsed relation, never on a suffix. dbt renders a
    ``relation_name`` through the same code that renders a ``ref()``, so the two
    texts agree by construction, and an exact match is therefore available; a
    tolerant one would risk binding two same-named relations in different
    databases to a single reference, which silently mutates the wrong model.
    A relation matching no parent is left exactly as written and noted, since
    dex would rather read a hardcoded table honestly than guess at a reference
    the project never declared.
    """

    try:
        tree = sqlglot.parse_one(compiled_code, read=dialect)
    except Exception as exc:
        raise MutationError(
            f"dex could not parse this model's compiled SQL ({_clip(str(exc))}), "
            "so it cannot plant a defect in it without guessing"
        ) from exc
    if tree is None:
        raise MutationError("the model's compiled SQL is empty")
    if not isinstance(tree, (exp.Select, exp.SetOperation, exp.With, exp.Subquery)):
        raise MutationError(
            f"the model's compiled SQL is a {type(tree).__name__.lower()} rather "
            "than a single query, and dex will not mutate a statement it cannot "
            "reason about as one SELECT"
        )

    prepared = PreparedModel(tree=tree, dialect=dialect)
    by_rendered = {p.rendered: p for p in parents}

    # The ephemeral parents first: they are CTEs in this tree, and removing one
    # has to happen before its references are rewritten, or the CTE body itself
    # gets a placeholder pointing at the parent it *is*.
    cte_jinja: dict[str, str] = {}
    with_clause = tree.args.get("with_") or tree.args.get("with")
    if with_clause is not None:
        keep = []
        for cte in list(with_clause.expressions):
            alias = cte.alias_or_name
            if not alias.startswith(DBT_CTE_PREFIX):
                keep.append(cte)
                continue
            parent = by_rendered.get(alias)
            if parent is None:
                raise MutationError(
                    f"the compiled SQL inlines '{alias}', which dex cannot match to "
                    "any of this model's declared parents, so it cannot restore the "
                    "reference it stands for"
                )
            cte_jinja[alias.lower()] = parent.jinja
        if keep:
            with_clause.set("expressions", keep)
        else:
            tree.set("with_", None)
            tree.set("with", None)

    for table in tree.find_all(exp.Table):
        bare = _relation_text(table, dialect)
        parent = by_rendered.get(bare)
        jinja = parent.jinja if parent is not None else cte_jinja.get(bare.lower())
        if jinja is None:
            if not _names_a_scope(table, tree):
                prepared.notes.append(
                    f"{bare} matches none of this model's declared parents and is "
                    "left as written; a unit test fixture cannot stand in for it"
                )
            continue
        token = _PLACEHOLDER.format(len(prepared.refs))
        prepared.refs[token] = jinja
        prepared.rendered[token] = parent.rendered if parent is not None else bare
        table.set("this", exp.to_identifier(token, quoted=False))
        table.set("db", None)
        table.set("catalog", None)

    return prepared


def render(prepared: PreparedModel, tree: exp.Expression | None = None) -> str:
    """A parsed tree back to a dbt model file: refs restored, the rest inert.

    Everything that is not a reference is wrapped in ``{% raw %}``. Compiled SQL
    is data as far as this command is concerned, and dbt would otherwise render a
    ``{{`` inside a string literal or a comment a second time, which is both a
    wrong mutant and a way to make dbt evaluate text that came out of a
    warehouse.
    """

    sql = (tree if tree is not None else prepared.tree).sql(
        dialect=prepared.dialect, pretty=True
    )
    if "endraw" in sql:
        raise MutationError(
            "the model's compiled SQL contains the text 'endraw', which dex "
            "cannot safely quote for dbt; mutation coverage is unavailable here"
        )
    out: list[str] = []
    cursor = 0
    for match in _PLACEHOLDER_RE.finditer(sql):
        literal = sql[cursor : match.start()]
        if literal:
            out.append("{% raw %}" + literal + "{% endraw %}")
        out.append(prepared.refs.get(match.group(0), match.group(0)))
        cursor = match.end()
    tail = sql[cursor:]
    if tail:
        out.append("{% raw %}" + tail + "{% endraw %}")
    return "".join(out) + "\n" + EPHEMERAL_HEADER + "\n"


def incremental_source(source: str) -> str | None:
    """The model file as its next incremental run reads it, or ``None``.

    Every ``is_incremental()`` call in a jinja block becomes ``true``, so dbt
    compiles the branch an ephemeral model would otherwise drop, and every
    ``{{ this }}`` becomes :data:`THIS_SENTINEL`, so the compiled SQL names the
    model's own relation in a way :func:`prepare` can restore. Text outside
    jinja, and jinja that names neither, is left exactly as written; dbt still
    does the rendering. ``None`` when no jinja calls ``is_incremental()``, since
    then there is no second program to read.
    """

    from ..dbt_project import jinja_regions

    regions, _ = jinja_regions(source)
    out: list[str] = []
    cursor = 0
    taken = False
    for region in regions:
        out.append(source[cursor : region.start])
        text = source[region.start : region.end]
        word = " ".join(region.body.strip().strip("-").split())
        if region.kind == "expression" and word == "this":
            text = THIS_SENTINEL
        else:
            text, count = _IS_INCREMENTAL_CALL.subn("true", text)
            taken = taken or count > 0
        out.append(text)
        cursor = region.end
    out.append(source[cursor:])
    return "".join(out) if taken else None


# --- the defect library --------------------------------------------------------


def _comparison_sites(tree: exp.Expression) -> list[exp.Expression]:
    # Boundary comparisons only. Flipping `=` to `<>` is a different defect and,
    # in a join condition, one the warehouse or the tests reject immediately,
    # which would spend a run to learn nothing.
    return list(tree.find_all(exp.GT, exp.GTE, exp.LT, exp.LTE))


def _flip_comparison(node: exp.Expression, dialect: str) -> Applied | None:
    pairs = {exp.GT: exp.GTE, exp.GTE: exp.GT, exp.LT: exp.LTE, exp.LTE: exp.LT}
    replacement = pairs[type(node)](this=node.this, expression=node.expression)
    before, after = _text(dialect, node), _text(dialect, replacement)
    node.replace(replacement)
    inclusive = isinstance(replacement, (exp.GTE, exp.LTE))
    return (
        before,
        after,
        f"the boundary '{before}' "
        f"{'now includes' if inclusive else 'now excludes'} the edge value "
        f"('{after}'), so a row sitting exactly on it "
        f"{'enters' if inclusive else 'leaves'} the model",
    )


def _predicate_sites(tree: exp.Expression) -> list[exp.Expression]:
    sites: list[exp.Expression] = []
    for select in tree.find_all(exp.Select):
        for clause in ("where", "having", "qualify"):
            sites.extend(sql_shape.predicates(select, clause))
    return sites


def _drop_predicate(node: exp.Expression, dialect: str) -> Applied | None:
    select, clause = _owning_clause(node)
    if select is None:
        return None
    before = _text(dialect, node)
    kept = [
        p
        for p in sql_shape.predicates(select, clause)
        if sql_shape.match_key(p) != sql_shape.match_key(node)
    ]
    sql_shape.set_predicates(select, clause, kept)
    return (
        before,
        "",
        f"the filter '{before}' stops filtering, so every row it was excluding "
        "now flows into the model",
    )


def _negate_predicate(node: exp.Expression, dialect: str) -> Applied | None:
    select, clause = _owning_clause(node)
    if select is None:
        return None
    before = _text(dialect, node)
    negated = exp.Not(this=exp.Paren(this=node.copy()))
    swapped = [
        negated if sql_shape.match_key(p) == sql_shape.match_key(node) else p
        for p in sql_shape.predicates(select, clause)
    ]
    sql_shape.set_predicates(select, clause, swapped)
    return (
        before,
        _text(dialect, negated),
        f"the filter '{before}' is inverted, so the model keeps exactly the rows "
        "it was written to exclude",
    )


def _join_sites(tree: exp.Expression) -> list[exp.Expression]:
    sites: list[exp.Expression] = []
    for select in tree.find_all(exp.Select):
        sites.extend(
            join.node
            for join in sql_shape.joins(select)
            if join.side in {"inner", "left"}
        )
    return sites


def _retype_join(node: exp.Expression, dialect: str) -> Applied | None:
    side = " ".join(p for p in (node.side or "", node.kind or "") if p).lower()
    relation = _text(dialect, node.this)
    if side == "left":
        node.set("side", None)
        node.set("kind", "INNER")
        return (
            f"left join {relation}",
            f"inner join {relation}",
            f"the left join to {relation} became an inner join, so every row "
            "whose match is missing is silently dropped from the model",
        )
    node.set("side", "LEFT")
    node.set("kind", None)
    return (
        f"inner join {relation}",
        f"left join {relation}",
        f"the inner join to {relation} became a left join, so rows that should "
        "have been filtered out survive, carrying nulls",
    )


def _case_sites(tree: exp.Expression) -> list[exp.Expression]:
    return [c for c in tree.find_all(exp.Case) if (c.args.get("ifs") or [])]


def _drop_case_branch(node: exp.Expression, dialect: str) -> Applied | None:
    branches = list(node.args.get("ifs") or [])
    dropped = branches[0]
    # A lone branch prints as a whole `CASE WHEN ... END`, which reads as though
    # the entire expression were the thing being dropped.
    before = (
        f"when {_text(dialect, dropped.this)} "
        f"then {_text(dialect, dropped.args.get('true'))}"
    )
    remaining = branches[1:]
    if remaining:
        node.set("ifs", remaining)
        after = _text(dialect, node)
    else:
        # A CASE with no branches is not printable, so the whole expression
        # collapses to whatever it would have fallen through to.
        fallback = node.args.get("default") or exp.null()
        after = _text(dialect, fallback)
        node.replace(fallback)
    return (
        before,
        after,
        f"the branch '{before}' is gone, so the category it handled falls "
        "through to the default and is reported as something it is not",
    )


def _division_sites(tree: exp.Expression) -> list[exp.Expression]:
    return list(tree.find_all(exp.Div, exp.SafeDivide))


def _swap_division(node: exp.Expression, dialect: str) -> Applied | None:
    before = _text(dialect, node)
    numerator, denominator = node.this, node.expression
    node.set("this", denominator)
    node.set("expression", numerator)
    after = _text(dialect, node)
    # A guarded division (Snowflake's DIV0, a NULLIF wrapper) tests the
    # denominator by name, and swapping the operands without the guard leaves it
    # checking the operand that is no longer the divisor.
    guard = _enclosing_zero_guard(node, denominator)
    if guard is not None:
        guard.set("this", numerator.copy())
    return (
        before,
        after,
        f"the ratio '{before}' is inverted, so it reports the reciprocal of the "
        "rate it is named for",
    )


class _FrameSite(NamedTuple):
    """One window-frame mutation: the bound it moves and which way.

    A frame is one site per mutation rather than one per frame, because an
    interval bound carries two defects worth planting (one unit wider, one
    unit narrower) and each must be its own mutant to be its own finding.
    """

    spec: exp.WindowSpec
    bound: str
    step: int


def _window_sites(tree: exp.Expression) -> list[_FrameSite]:
    """The frame bounds dex can shift, in the order the frames are written.

    Per frame, only the first bound dex can read is moved, as it always was: a
    bare number one step wider, an interval one unit wider and, while it is
    above zero, one unit narrower. An interval carries both because a calendar
    window has two boundary questions (does the day after the last eligible
    day leak in, is the last eligible day still counted) and a fixture can
    answer one without the other. Every other offset bound is accounted for by
    :func:`_unmutated_frame_bounds`, never silently.
    """

    sites: list[_FrameSite] = []
    for spec in tree.find_all(exp.WindowSpec):
        readable = [
            o
            for o in window_frames.offsets(spec)
            if isinstance(o, window_frames.FrameOffset)
        ]
        if not readable:
            continue
        first = readable[0]
        sites.append(_FrameSite(spec, first.bound, 1))
        if first.is_interval and first.value >= 1:
            sites.append(_FrameSite(spec, first.bound, -1))
    return sites


def _unmutated_frame_bounds(tree: exp.Expression, dialect: str) -> list[dict[str, str]]:
    """Every offset bound no mutant moves, and why, so none reads as tested.

    Two kinds: a bound dex cannot read exactly (a column, a fraction, a
    compound interval), and the second readable bound of a frame whose first
    one is already mutated. ``UNBOUNDED`` and ``CURRENT ROW`` are not offsets
    and are not listed: there is no boundary there to be off by one.
    """

    unmutated: list[dict[str, str]] = []
    for spec in tree.find_all(exp.WindowSpec):
        mutated = False
        for offset in window_frames.offsets(spec):
            if isinstance(offset, window_frames.FrameOffset) and not mutated:
                mutated = True
                continue
            if isinstance(offset, window_frames.FrameOffset):
                code, reason = (
                    "other_bound_of_mutated_frame",
                    "dex shifts one bound per frame, and this frame's other bound "
                    "is the one it shifted",
                )
            else:
                code, reason = offset.reason_code, offset.reason
            unmutated.append(
                {
                    "operator": "window_frame",
                    "scope": _scope_label(spec, tree),
                    "bound": _clip(_text(dialect, spec.args.get(offset.bound))),
                    "side": offset.side,
                    "reason_code": code,
                    "reason": reason,
                }
            )
    return unmutated


def _shift_window_frame(site: _FrameSite, dialect: str) -> Applied | None:
    offset = window_frames.read_bound(site.spec, site.bound)
    if not isinstance(offset, window_frames.FrameOffset):
        return None
    target = offset.value + site.step
    if target < 0:
        return None
    before = _text(dialect, site.spec)
    window_frames.with_value(offset, target)
    after = _text(dialect, site.spec)
    return before, after, _frame_defect(offset, target)


def _frame_defect(offset: window_frames.FrameOffset, target: int) -> str:
    """The sentence for a moved bound, in the frame's own units.

    A ROWS bound counts rows and a numeric RANGE bound counts the ordering
    value, so "one row further" is only true of the first. An interval's
    sentence names the calendar consequence, since that is what a fixture has
    to reach.
    """

    value = offset.value
    if offset.is_interval:
        unit = offset.unit
        direction = "back" if offset.side == "preceding" else "ahead"
        span = (
            f"{window_frames.plural(unit, value)} became "
            f"{window_frames.plural(unit, target)}"
        )
        if target > value:
            return (
                f"the window reaches one {unit} further {direction} ({span}), so "
                f"a row on the first {unit} it should exclude is counted"
            )
        return (
            f"the window stops one {unit} short ({span}), so a row on the last "
            f"{unit} it should include is dropped"
        )
    if offset.kind == "range":
        return (
            "the window frame reaches one unit of the ordering value further than "
            f"it should ({value} became {target}), so a row whose ordering value "
            "sits just past the boundary is counted"
        )
    return (
        f"the window frame reaches one row further than it should "
        f"({value} became {target}), so every rolling value is computed "
        "over the wrong span"
    )


def _frame_payload(site: _FrameSite) -> dict[str, object] | None:
    """What a fixture needs to reach this boundary, in the frame's units.

    ``last_included`` and ``first_excluded`` are offsets from the current row,
    in ``unit``, on the bound's own side. A RANGE interval frame over dates
    with ``6 day PRECEDING`` includes the row six days back and excludes the
    one seven days back: a fixture with rows on exactly those two days, and a
    gap in the dates so a ROWS frame cannot give the same answer, is the one
    that tells the widened and the narrowed mutant from the model.
    """

    offset = window_frames.read_bound(site.spec, site.bound)
    if not isinstance(offset, window_frames.FrameOffset):
        return None
    return {
        **offset.payload(),
        "from": offset.value,
        "to": offset.value + site.step,
        "last_included": offset.value,
        "first_excluded": offset.value + 1,
    }


def _aggregate_sites(tree: exp.Expression) -> list[exp.Expression]:
    return list(tree.find_all(exp.Sum, exp.Max))


def _swap_aggregate(node: exp.Expression, dialect: str) -> Applied | None:
    before = _text(dialect, node)
    replacement = (exp.Max if isinstance(node, exp.Sum) else exp.Sum)(this=node.this)
    node.replace(replacement)
    after = _text(dialect, replacement)
    original, swapped = (
        ("total", "largest single value")
        if isinstance(node, exp.Sum)
        else ("largest single value", "total")
    )
    return (
        before,
        after,
        f"'{before}' now reports the {swapped} rather than the {original}, which "
        "agrees with it whenever a group holds exactly one row",
    )


@dataclass(frozen=True)
class _Operator:
    name: str
    sites: Callable[[exp.Expression], list[Any]]
    apply: Callable[[Any, str], Applied | None]


# Ordered as the issue's defect table is, and iterated round robin, so a cap cuts
# the tail of each class rather than everything after the first.
_OPERATORS: tuple[_Operator, ...] = (
    _Operator("comparison", _comparison_sites, _flip_comparison),
    _Operator("predicate_drop", _predicate_sites, _drop_predicate),
    _Operator("join_type", _join_sites, _retype_join),
    _Operator("case_branch", _case_sites, _drop_case_branch),
    _Operator("division", _division_sites, _swap_division),
    _Operator("window_frame", _window_sites, _shift_window_frame),
    _Operator("aggregate", _aggregate_sites, _swap_aggregate),
    _Operator("predicate_negate", _predicate_sites, _negate_predicate),
)


#: The two programs an incremental model is, as the round robin keys them.
_FULL = "full"
_INCREMENTAL = "incremental"


def enumerate_mutants(
    prepared: PreparedModel,
    *,
    cap: int = MAX_MUTANTS,
    incremental: PreparedModel | None = None,
) -> MutantBatch:
    """Every defect this model can carry, ordered so a cap stays representative.

    Sites are counted on the original tree and each mutant is then applied to a
    fresh copy, which is what keeps them independent: mutant seven is this model
    with one defect, not with seven.

    The round robin is the whole reason the order is not simply "all comparisons,
    then all joins". A model with forty comparisons and one join would otherwise
    spend an entire capped run proving things about comparisons and never test
    whether anything catches a join defect, which is the more expensive bug.

    ``incremental`` is the same model compiled with its ``is_incremental()``
    branch taken (#1132). Its comparison and filter sites that the full build
    does not also have are planted into ``batch.incremental``, as defect classes
    of their own in the same round robin and under the same cap, so a capped
    run on a model with forty comparisons still tests its watermark. Ids are
    ``m01``... for the full build and ``i01``... for the branch. A site both
    programs share is the full build's, and is planted once.
    """

    cap = max(0, min(cap, MAX_MUTANTS))
    identity = render(prepared)

    planned: list[tuple[str, str, int]] = []
    for operator in _OPERATORS:
        found = len(operator.sites(prepared.tree))
        planned.extend((_FULL, operator.name, index) for index in range(found))
    branch: IncrementalBatch | None = None
    if incremental is not None:
        branch = IncrementalBatch(
            identity=render(incremental),
            identity_compiled=incremental.compiled(),
        )
        for operator in _OPERATORS:
            if operator.name in INCREMENTAL_OPERATORS:
                planned.extend(
                    (_INCREMENTAL, operator.name, index)
                    for index in _branch_only_sites(operator, prepared, incremental)
                )

    ordered = _round_robin(planned)
    batch = MutantBatch(
        identity=identity,
        considered=sum(1 for program, _, _ in ordered if program == _FULL),
        cap=cap,
        identity_compiled=prepared.compiled(),
        unsupported=[
            {**entry, "bound": prepared.readable(entry["bound"])}
            for entry in _unmutated_frame_bounds(prepared.tree, prepared.dialect)
        ],
        incremental=branch,
    )
    if branch is not None:
        branch.considered = len(ordered) - batch.considered
    by_name = {operator.name: operator for operator in _OPERATORS}

    for program, operator_name, index in ordered:
        source = prepared
        owner: MutantBatch | IncrementalBatch = batch
        if program == _INCREMENTAL and branch is not None and incremental is not None:
            source, owner = incremental, branch
        generated = len(batch.mutants) + (len(branch.mutants) if branch else 0)
        if generated >= cap:
            owner.elided[operator_name] = owner.elided.get(operator_name, 0) + 1
            continue
        operator = by_name[operator_name]
        tree = source.tree.copy()
        sites = operator.sites(tree)
        if index >= len(sites):
            continue
        node = sites[index]
        frame = _frame_payload(node) if isinstance(node, _FrameSite) else None
        scope = _scope_label(node.spec if isinstance(node, _FrameSite) else node, tree)
        applied = operator.apply(node, source.dialect)
        if applied is None:
            continue
        before, after, defect = (source.readable(part) for part in applied)
        try:
            body = render(source, tree)
            # A mutant that cannot be re-read is a mutant dex cannot stand
            # behind, so it is dropped here rather than sent to the warehouse to
            # fail there and be reported as a defect the tests "rejected".
            sqlglot.parse_one(
                _PLACEHOLDER_RE.sub("x", tree.sql(dialect=source.dialect)),
                read=source.dialect,
            )
        except Exception:
            batch.unparsed += 1
            continue
        in_branch = owner is not batch
        owner.mutants.append(
            Mutant(
                id=f"{'i' if in_branch else 'm'}{len(owner.mutants) + 1:02d}",
                operator=operator_name,
                scope=scope,
                defect=(
                    f"in the is_incremental() branch, {defect}" if in_branch else defect
                ),
                before=before,
                after=after,
                suggested_test=(
                    incremental_suggested_test(operator_name)
                    if in_branch
                    else suggested_test(operator_name, frame=frame)
                ),
                body=body,
                compiled=source.compiled(tree),
                frame=frame,
            )
        )
    return batch


def _branch_only_sites(
    operator: _Operator, full: PreparedModel, incremental: PreparedModel
) -> list[int]:
    """The indexes of ``operator``'s sites only the incremental program has.

    A site is matched across the two programs by its scope and its text with
    every reference spelled as its name, since the two compiles number their
    placeholders independently. Matching is a multiset subtraction, so a
    predicate written once outside the branch and once inside it is planted
    once in each program.
    """

    def key(source: PreparedModel, node: exp.Expression) -> tuple[str, str]:
        """A site's scope and readable text, comparable across the two compiles."""

        return (
            _scope_label(node, source.tree),
            source.readable(_text(source.dialect, node)),
        )

    shared: dict[tuple[str, str], int] = {}
    for node in operator.sites(full.tree):
        shared[key(full, node)] = shared.get(key(full, node), 0) + 1
    only: list[int] = []
    for index, node in enumerate(operator.sites(incremental.tree)):
        found = key(incremental, node)
        if shared.get(found, 0) > 0:
            shared[found] -= 1
            continue
        only.append(index)
    return only


# --- reading the runs ----------------------------------------------------------


def classify(
    baseline: dict[str, str],
    run: dict[str, str] | None,
    *,
    warn_severity: Iterable[str] = (),
    downstream: Iterable[str] = (),
) -> Verdict:
    """What one mutant's test statuses say, judged only against what passed before.

    Only the tests that passed at baseline can testify. A test that was already
    failing says nothing about this defect, and counting it as a catch would
    report a suite as strong precisely because it was broken.

    ``rejected`` is kept apart from ``killed`` deliberately. A mutant every test
    errors on is one the warehouse refused to run, so a real change of that shape
    would fail the build outright rather than ship: that is not evidence the
    tests would have caught it, and folding it into ``killed`` would flatter the
    suite.

    ``downstream`` names the tests that sit on models downstream of the mutated
    one. A catch only by those is ``caught_downstream``, not ``killed``: the
    defect could not ship, but the model's own suite still missed it, and the
    per-model score has to keep saying so.
    """

    if not run:
        return Verdict(outcome="not_run")
    passing = [name for name, status in baseline.items() if status == "pass"]
    missing = [name for name in passing if name not in run]
    if missing:
        return Verdict(outcome="not_run")

    below = set(downstream)
    caught = [n for n in passing if run[n] in {"fail", "warn"}]
    own = sorted(n for n in caught if n not in below)
    further = sorted(n for n in caught if n in below)
    errored = [n for n in passing if run[n] == "error"]
    warned = set(warn_severity)
    if own:
        return Verdict(
            outcome="killed",
            caught_by=own,
            warn_only=all(run[n] == "warn" or n in warned for n in own),
            caught_downstream=further,
        )
    if further:
        return Verdict(
            outcome="caught_downstream",
            warn_only=all(run[n] == "warn" or n in warned for n in further),
            caught_downstream=further,
        )
    if errored:
        return Verdict(outcome="rejected", caught_by=sorted(errored))
    return Verdict(outcome="survived")


def downstream_closure(
    manifest: dict,
    unique_id: str,
    *,
    cap: int = MAX_DOWNSTREAM_MODELS,
) -> DownstreamClosure:
    """The models downstream of ``unique_id`` a mutant can be routed through.

    Breadth first over the manifest's ``child_map``, nearest first and by name
    within one distance, so the cap keeps the models one hop away before any two
    hops away. A model qualifies when dex can make it ephemeral in the copy the
    way it makes the mutant ephemeral: a SQL model of this project with no
    ``sql_header``. Anything else (a snapshot, a Python model, a package's
    model) stops the walk on that branch and is named, because what it reads
    is its relation in the warehouse rather than the mutant, and so is
    everything below it. A model reached by two paths is visited once.

    The manifest's graph, not the project graph: the static graph answers for a
    plan not yet applied and the manifest for what runs (#1714). A mutant is
    routed through what dbt compiled, and whether a node can be is read from
    its compiled config (``sql_header``, its package), which only the manifest
    holds.
    """

    nodes = manifest.get("nodes") or {}
    children = manifest.get("child_map") or {}
    project = (manifest.get("metadata") or {}).get("project_name")
    closure = DownstreamClosure()
    seen = {unique_id}
    frontier = [unique_id]
    while frontier:
        reached = sorted(
            {
                child
                for parent in frontier
                for child in children.get(parent, [])
                if child not in seen and str(child).startswith(("model.", "snapshot."))
            },
            key=lambda uid: ((nodes.get(uid) or {}).get("name") or "", uid),
        )
        seen.update(reached)
        frontier = []
        for uid in reached:
            node = nodes.get(uid) or {}
            reason = _not_routable(node, project)
            if reason is None and len(closure.eligible) >= cap:
                closure.elided += 1
                reason = f"beyond the cap of {cap} downstream models, nearest first"
            if reason is not None:
                closure.cut.append(
                    {
                        "unique_id": uid,
                        "name": node.get("name") or uid,
                        "reason": reason,
                    }
                )
                continue
            closure.eligible.append(uid)
            frontier.append(uid)
    return closure


def _not_routable(node: dict, project: str | None) -> str | None:
    """Why a downstream node cannot carry the mutant, or ``None`` if it can."""

    if node.get("resource_type") != "model":
        return (
            "it is a snapshot, a table in the warehouse, so its tests read that "
            "table rather than the mutant"
        )
    if node.get("language") == "python":
        return (
            "it is a Python model, which cannot be made ephemeral, so the "
            "mutant cannot pass through it"
        )
    if project is not None and node.get("package_name") != project:
        return (
            "it belongs to an installed package, and dex does not rewrite a "
            "package's models"
        )
    if (node.get("config") or {}).get("sql_header"):
        return (
            "it declares a sql_header, which only a materialization emits, so "
            "it cannot run ephemeral as written"
        )
    return None


def suggested_test(
    operator: str,
    equivalence: str | None = None,
    *,
    frame: dict[str, object] | None = None,
) -> str:
    """The test that would catch this survivor, once its label is known.

    Without a label (the comparison did not run) the operator's general
    suggestion stands. With one, an ``equivalent`` survivor gets the fixture
    that reaches the case and a ``distinguishable`` one gets the assertion over
    data that already differs.

    An interval frame gets its own sentence whatever the label, naming the two
    days a fixture needs rows on. An assertion over the dev data rarely pins a
    calendar boundary, and a fixture on consecutive days cannot tell a day
    window from a row window, so the gap is part of the advice.
    """

    if operator == "window_frame" and frame and frame.get("unit"):
        return _interval_fixture_advice(frame)

    pair = _SUGGESTED_BY_EQUIVALENCE.get(operator)
    if pair is not None and equivalence == "equivalent":
        return pair[0]
    if pair is not None and equivalence == "distinguishable":
        return pair[1]
    return _SUGGESTED_TEST[operator]


def incremental_suggested_test(operator: str) -> str:
    """The test that would catch a survivor planted in the incremental branch.

    The same advice whether or not a test ran: a defect there is reachable only
    by a unit test that overrides ``is_incremental`` to true, so that override
    is what the suggestion has to name, ahead of the row that pins the case.
    """

    return _SUGGESTED_INCREMENTAL.get(operator, _SUGGESTED_TEST[operator])


def _interval_fixture_advice(frame: dict[str, object]) -> str:
    unit = str(frame["unit"])
    side = "before" if frame.get("side") == "preceding" else "after"
    last = window_frames.plural(unit, int(frame["last_included"]))  # type: ignore[arg-type]
    first = window_frames.plural(unit, int(frame["first_excluded"]))  # type: ignore[arg-type]
    return (
        f"a unit test with one row {last} {side} the current row (the last one "
        f"the window includes) and one {first} {side} it (the first it excludes), "
        f"with a gap in the {unit}s so a row-count window cannot give the same answer"
    )


def equivalence_model(model_ref: str, dialect: str) -> str | None:
    """The comparison node: the model file's rows against the twin's, as counts.

    ``model_ref`` is the jinja that names the mutated model (a versioned model
    needs its ``v=``). ``None`` when dex has no verified whole-row fingerprint
    for the warehouse, which the caller reports rather than guessing at one.

    The node is ephemeral like everything else written into the copy, so no
    command could materialize it, and it projects exactly
    :data:`EQUIVALENCE_COUNTS`.
    """

    fingerprint = _ROW_FINGERPRINT.get(dialect)
    if fingerprint is None:
        return None
    body = _EQUIVALENCE_SQL.format(
        mutant_row=fingerprint.format(alias="dex_m"),
        baseline_row=fingerprint.format(alias="dex_b"),
        mutant=model_ref,
        baseline=f"{{{{ ref('{BASELINE_TWIN}') }}}}",
    )
    return body + EPHEMERAL_HEADER + "\n"


def twin_model(identity: str, *, group: str | None = None) -> str:
    """The unmutated model file, made fit to live under :data:`BASELINE_TWIN`.

    The model's own ``group`` has to come with it. The identity is written from
    compiled SQL, where the model's ``config()`` calls are gone, and a twin
    outside the group cannot ``ref()`` a parent that is private to it: the
    whole copy would then fail to parse and take every test run down with it.
    """

    if not group:
        return identity
    return identity + "{{ config(group=" + json.dumps(group) + ") }}\n"


def read_equivalence(rows: object) -> Equivalence | None:
    """The comparison's one row, read strictly, or ``None``.

    Exactly one row, exactly the four counts, each a non-negative integer, and
    consistent with each other: the mutant's rows less the model's equal what
    only the mutant has less what only the model has. Anything else is treated
    as a comparison that did not run rather than surfaced, which is what keeps
    a value that is not a count from ever reaching the envelope through here.
    Column names compare case-insensitively, since Snowflake upper-cases an
    unquoted alias.
    """

    if not isinstance(rows, list) or len(rows) != 1 or not isinstance(rows[0], dict):
        return None
    row = {str(key).lower(): value for key, value in rows[0].items()}
    if set(row) != set(EQUIVALENCE_COUNTS):
        return None
    counts: dict[str, int] = {}
    for key in EQUIVALENCE_COUNTS:
        value = row[key]
        if isinstance(value, bool):
            return None
        if isinstance(value, float) and value.is_integer():
            value = int(value)
        if not isinstance(value, int) or value < 0:
            return None
        counts[key] = value
    if (
        counts["mutant_rows"] - counts["baseline_rows"]
        != counts["only_in_mutant"] - counts["only_in_baseline"]
    ):
        return None
    differs = counts["only_in_mutant"] or counts["only_in_baseline"]
    return Equivalence(status="distinguishable" if differs else "equivalent", **counts)


def inline_into_test(
    test_sql: str, *, model_name: str, body: str, dialect: str
) -> str | None:
    """A test's compiled SQL with the mutant standing in for the model.

    Only used for pricing, and only on connectors that charge by what a statement
    scans: a mutant that drops a partition predicate scans more than the model it
    came from, so pricing every mutant at the baseline's cost would under-report
    the batch, which is the one direction a cost guard must never round.

    Substring replacement is not available here. dbt inlines a model's ephemeral
    parents into the model's own compiled SQL, so the text in the manifest and
    the text inside the test's CTE are different strings whenever the model has
    an ephemeral parent. Returns ``None`` when the CTE cannot be found or the
    test will not parse, and the caller prices that test at its baseline.

    ``body`` is SQL as the warehouse spells it (:attr:`Mutant.compiled`), never
    the model file, whose jinja no parser reads.
    """

    try:
        tree = sqlglot.parse_one(test_sql, read=dialect)
        replacement = sqlglot.parse_one(body, read=dialect)
    except Exception:
        return None
    if tree is None or replacement is None:
        return None
    alias = f"{DBT_CTE_PREFIX}{model_name}".lower()
    with_clause = tree.args.get("with_") or tree.args.get("with")
    if with_clause is None:
        return None
    for cte in with_clause.expressions:
        if cte.alias_or_name.lower() == alias:
            cte.set("this", replacement)
            return tree.sql(dialect=dialect)
    return None


# --- helpers -------------------------------------------------------------------


def _round_robin(planned: list[tuple[str, str, int]]) -> list[tuple[str, str, int]]:
    """One site per defect class per round, in the issue's order of classes.

    The incremental branch's comparisons and filters are classes of their own,
    each right after the full build's class of the same kind, so even a cap of
    two reaches the branch's watermark."""

    by_class: dict[tuple[str, str], list[tuple[str, str, int]]] = {}
    for entry in planned:
        by_class.setdefault((entry[0], entry[1]), []).append(entry)
    classes: list[tuple[str, str]] = []
    for operator in _OPERATORS:
        classes.append((_FULL, operator.name))
        if operator.name in INCREMENTAL_OPERATORS:
            classes.append((_INCREMENTAL, operator.name))
    ordered: list[tuple[str, str, int]] = []
    while any(by_class.values()):
        for key in classes:
            queue = by_class.get(key)
            if queue:
                ordered.append(queue.pop(0))
    return ordered


def _text(dialect: str, node: exp.Expression | None) -> str:
    """A fragment as the model's own dialect spells it.

    :func:`sql_shape.text` is dialect free, which is right for matching and
    wrong for a report: read as duckdb, ``a / b`` carries a safe-division flag
    that the default dialect prints as ``a / NULLIF(b, 0)``. Showing a reader SQL
    that is not what will run undermines the one thing a finding has to be.
    """

    return "" if node is None else node.sql(dialect=dialect, comments=False).strip()


def _relation_text(table: exp.Table, dialect: str) -> str:
    """A relation's identity with any alias removed, in the dialect's spelling."""

    bare = table.copy()
    bare.set("alias", None)
    return bare.sql(dialect=dialect)


def _names_a_scope(table: exp.Table, tree: exp.Expression) -> bool:
    """True when this table reference is really a CTE name defined in the tree."""

    return table.name.lower() in {
        cte.alias.lower() for cte in tree.find_all(exp.CTE) if cte.alias
    }


def _owning_clause(node: exp.Expression) -> tuple[exp.Select | None, str]:
    """The SELECT whose WHERE/HAVING/QUALIFY this predicate belongs to."""

    clauses = (
        (exp.Where, "where"),
        (exp.Having, "having"),
        (exp.Qualify, "qualify"),
    )
    for clause, key in clauses:
        owner = node.find_ancestor(clause)
        if owner is not None:
            select = owner.find_ancestor(exp.Select)
            if select is not None:
                return select, key
    return None, ""


def _enclosing_zero_guard(
    node: exp.Expression, denominator: exp.Expression
) -> exp.EQ | None:
    """The ``denominator = 0`` test guarding this division, if there is one.

    Snowflake's ``DIV0`` does not survive a parse and a print: it comes back as a
    conditional testing the divisor by name. Swapping the operands underneath
    that guard would leave it checking a column that is no longer the divisor.
    """

    conditional = node.find_ancestor(exp.If, exp.Case)
    if conditional is None:
        return None
    wanted = sql_shape.match_key(denominator)
    for candidate in conditional.find_all(exp.EQ):
        other = candidate.expression
        if (
            isinstance(other, exp.Literal)
            and str(other.this) == "0"
            and sql_shape.match_key(candidate.this) == wanted
        ):
            return candidate
    return None


def _scope_label(node: exp.Expression, tree: exp.Expression) -> str:
    """Where in the model a site sits, named the way its author would name it."""

    select = node if isinstance(node, exp.Select) else node.find_ancestor(exp.Select)
    if select is None:
        return sql_shape.MAIN_SCOPE
    cte = select.find_ancestor(exp.CTE)
    if cte is not None:
        return cte.alias_or_name
    union = select.find_ancestor(exp.SetOperation)
    if union is not None:
        branches = list(union.find_all(exp.Select))
        if select in branches:
            return f"branch {branches.index(select) + 1} of the final union"
    return sql_shape.MAIN_SCOPE


def _clip(text: str, limit: int = 160) -> str:
    flat = " ".join(text.split())
    return flat if len(flat) <= limit else f"{flat[: limit - 3]}..."
