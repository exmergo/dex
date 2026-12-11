"""Drafting: the measured half of a declaration, read off the cache and the SQL.

A declaration (#491) has two halves. The intent half (what the model is for,
which rows belong, what was assumed) is the author's. The measured half is
already known to dex: ``explore`` proved the upstream keys, verified the joins,
flagged the PII, recorded the NULL rates and value domains, and noticed the
running totals. None of that reached the plan of a model built on top of them,
so an agent either probed again or guessed (#493).

For every model a plan creates or edits, this module returns three parts:

- ``drafted``: what the cache and the SQL support, each fact with the evidence
  behind it. A draft is never written into the project. It is offered, so the
  author can confirm it into a declaration or override it.
- ``declared``: what the project's YAML says once the plan lands, which is the
  payload's declarations rendered over whatever the entry already carried.
- ``missing``: the intent fields nobody has supplied, each also a warning.

Two rules hold throughout. Drafting reads the repository and the cache and
nothing else, so it is free on every connector and opens no connection; an
upstream relation the cache has not profiled is named with the command that
would profile it, rather than skipped. And a fact dex cannot support is left
out with the reason stated, never approximated: a join whose multiplicity is
unknown does not keep a key unique, and a column on the outer side of a join is
not drafted as non-null.
"""

from __future__ import annotations

import re
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass, field
from decimal import Decimal
from pathlib import PurePosixPath
from typing import TYPE_CHECKING, Any

import yaml

from ..cache import (
    ColumnProfile,
    Dataset,
    DexCache,
    Relationship,
    match_identifier,
)
from ..dbt_project import strip_relation_quoting
from ..guards.pii_meta import entry_meta
from .declarations import DEX_META_KEY, model_sql_path, snapshot_defined

if TYPE_CHECKING:
    from ..references import ReferenceIndex
    from .population_inference import Draft, KeyFacts

#: The model-level intent fields every declaration is expected to state, in the
#: order a reader would ask about them.
INTENT_FIELDS = ("description", "grain", "population", "assumptions")

#: Column fields a declaration states and dex renders; read back into
#: ``declared`` the same way :func:`.declarations.render` wrote them.
_COLUMN_FIELDS = (
    "role",
    "null_rule",
    "aggregation",
    "additivity",
    "unit",
    "references",
    "freshness",
    "continuity",
)

_INTEGER_TYPES = ("int", "integer", "bigint", "smallint", "tinyint", "hugeint")
_PERCENT_HINTS = ("pct", "percent", "percentage")


@dataclass
class _Origin:
    """Where an output column comes from, when it passes through unchanged."""

    relation: str
    column: str
    #: The outer join that can make this column NULL where it found no match.
    outer_join: str | None = None
    is_ref: bool = False


@dataclass
class Usage:
    """One thing a model does with one upstream column: a filter conjunct, a
    ``CASE`` condition, or an aggregation over it.

    ``expression`` is the fragment as sqlglot renders it, with every column the
    lineage resolved rewritten to its bare upstream name, so ``o.status <> 'x'``
    in one model and ``status != 'x'`` in another read as the same decision.
    ``literals`` is set only for a bare-column comparison (``=``, ``<>``, ``IN``,
    ``NOT IN``) against literals, the one shape whose literals can be checked
    against a value domain; ``lower(status) = 'x'`` compares something else.
    """

    relation: str
    column: str
    clause: str
    expression: str
    literals: list[str | Decimal] | None = None
    is_ref: bool = False


@dataclass
class _Reading:
    """Everything one model's SQL says, structurally."""

    origins: dict[str, _Origin] = field(default_factory=dict)
    produced: list[str] | None = None
    #: Output column name (lowered) to the expression that produces it, for a
    #: reader that needs more than lineage (a cast's type, say).
    expressions: dict[str, Any] = field(default_factory=dict)
    grain: list[str] | None = None
    grain_evidence: str | None = None
    grain_withheld: str | None = None
    #: Every key the statement's output provably carries, not only the one the
    #: grain preference picked. The contradiction check matches a declared
    #: grain against this set, so an edit that strips a key of its proof still
    #: contradicts a declaration resting on it (#1079).
    proven_grains: list[list[str]] | None = None
    #: Columns the SQL filters or branches on, resolved to their upstream origin:
    #: (relation, column, is_ref) -> the clauses that use it.
    used: dict[tuple[str, str, bool], set[str]] = field(default_factory=dict)
    #: Each filter conjunct, ``CASE`` condition and aggregation, one fragment
    #: at a time, for precedent and the literal check.
    usages: list[Usage] = field(default_factory=list)
    #: Column names a usage fragment reads whose lineage dex could not follow,
    #: so a reader of one is not mistaken for a model that ignores it.
    untraced: set[str] = field(default_factory=set)
    #: Bare column names the SQL filters on, for the population hint.
    filtered: list[str] = field(default_factory=list)
    relations: list[str] = field(default_factory=list)
    input_origins: list[tuple[str, bool]] = field(default_factory=list)
    #: The relations that decide which rows exist: the FROM relation followed
    #: through CTEs and subqueries, plus what a RIGHT, FULL or CROSS join keeps.
    driving: list[str] = field(default_factory=list)
    #: The subset of ``driving`` written as a literal name, not through jinja.
    driving_literal: list[str] = field(default_factory=list)
    #: Why the driving relations could not be read in full, when they could not.
    driving_unread: str | None = None
    #: The statement manufactures its rows and names no warehouse relation.
    generated_sql: bool = False
    incomplete: list[str] = field(default_factory=list)
    #: Placeholder identifier -> the dbt relation name it stands for.
    tokens: dict[str, str] = field(default_factory=dict)
    #: Output columns an aggregate produces, followed through CTEs: the columns
    #: that read NULL or zero on a parent with no children (#1228).
    aggregated: list[str] = field(default_factory=list)
    #: Output columns carried from the outer side of a join, which read NULL
    #: where the join found no match (#1228).
    outer_joined: list[str] = field(default_factory=list)
    #: Every column the statement reads, resolved to its upstream origin, with
    #: the roles it is read in (``predicate``, ``join``, ``aggregation``,
    #: ``grouping``, ``projection``). Filled only when :func:`read` is asked for
    #: references (#1282).
    referenced: dict[tuple[str, str, bool], set[str]] = field(default_factory=dict)
    #: Column names read that could not be traced to a relation, when asked.
    unreferenced: set[str] = field(default_factory=set)
    #: Per output column, every upstream column its value is computed from and
    #: how (#1100): ``pass_through`` (carried unchanged, an alias included),
    #: ``preserved`` (through a function that keeps the value: a cast, case
    #: folding, trimming, ``coalesce``, ``min``/``max``), ``measured`` (through
    #: a measuring aggregate such as ``count`` or ``sum``) or ``unresolved``
    #: (any other expression, a hash included). ``None`` where the lineage
    #: could not be followed; an empty list for a constant.
    value_paths: dict[str, list[tuple[_Origin, str]] | None] = field(
        default_factory=dict
    )


def draft(
    models: Iterable[str],
    files: Mapping[str, str],
    model_paths: Iterable[str],
    cache: DexCache | None,
    *,
    dialect: str,
    vars: Mapping[str, Any] | None = None,
    domain_cap: int = 25,
    cumulative: Mapping[str, set[str]] | None = None,
    cache_note: str | None = None,
    dev_namespace: str | None = None,
    index: Callable[[], ReferenceIndex] | None = None,
    prior: Mapping[str, str] | None = None,
    package_documented: Mapping[str, Mapping[str, str]] | None = None,
    packaged: Callable[[str], str | None] | None = None,
    manifest: Mapping[str, Any] | None = None,
    manifest_stale: bool = False,
    package_target: Callable[[str], Any] | None = None,
    key_facts: Callable[[], KeyFacts | None] | None = None,
    declared_index: Callable[[str], dict[str, Any]] | None = None,
) -> tuple[dict[str, dict[str, Any]], list[str]]:
    """Each model's ``drafted``/``declared``/``missing``, and the warnings.

    ``files`` is the project as it reads once the plan lands. ``cache`` has had
    any ``pii_overrides`` applied already. ``cumulative`` maps a cache identifier
    to the columns the cumulative detector flagged there. ``cache_note`` says
    why the cache is absent, where it is. ``dev_namespace`` is the namespace dbt
    dev builds write into when the source allowlist does not reach it, so the
    command an unprofiled project model is named with is one that can find its
    dev build (#893). ``index`` builds the reference index
    of that same project state, called at most once and only when a model uses
    a column precedent can be read for; without it no precedent is drafted.
    ``prior`` is the project as it reads before the plan; with it, a model that
    already exists also carries ``contradictions`` (see :mod:`.contradictions`),
    whose warnings the caller renders once row attribution has run.
    ``package_documented`` names, by model, the overrides of a package model
    the package documents (``package`` and ``package_entry``): dbt gives such an
    override the package's YAML entry and allows it none of its own, so it owes
    no intent and its entry says where its documentation lives (#1161).
    ``manifest`` is the compiled dbt manifest, used to resolve ambiguous
    ``ref()`` inputs when not stale (#989).
    ``key_facts`` builds the keys and joins the project states (see
    :mod:`.population_inference`), called at most once; with it, a model that
    declares no ``population.parent`` gets a drafted one (#1228).
    """

    model_paths = list(model_paths)
    cumulative = cumulative or {}
    out: dict[str, dict[str, Any]] = {}
    warnings: list[str] = []
    built: list[ReferenceIndex] = []
    effective_manifest = (
        None
        if (manifest_stale or (manifest and manifest.get("stale") is True))
        else manifest
    )

    if package_target is None:
        package_target = getattr(packaged, "target", None)

    def reference_index() -> ReferenceIndex | None:
        if index is None:
            return None
        if not built:
            built.append(index())
        return built[0]

    facts_read: list[KeyFacts | None] = []

    def facts() -> KeyFacts | None:
        if not facts_read:
            if key_facts is not None:
                facts_read.append(key_facts())
            else:
                facts_read.append(_facts_from_files(files, model_paths))
        return facts_read[0]

    declared_of = (
        declared_index if declared_index is not None else index_declared(files)
    )
    prior_declared_cache: list[Callable[[str], dict[str, Any]]] = []

    def prior_declared(model_name: str) -> dict[str, Any]:
        if prior is None:
            return {}
        if not prior_declared_cache:
            prior_declared_cache.append(index_declared(prior))
        return prior_declared_cache[0](model_name)

    for model in sorted(set(models)):
        sql_path = model_sql_path(files, model_paths, model)
        if sql_path is None:
            continue
        declared = declared_of(model)
        stated = facts()
        reading = read(
            files[sql_path],
            cache,
            dialect=dialect,
            vars=vars,
            files=files,
            model_paths=model_paths,
            manifest=effective_manifest,
            known_keys=stated.known_keys() if stated is not None else None,
        )
        drafted = _drafted(
            reading,
            cache,
            files,
            model_paths,
            model=model,
            domain_cap=domain_cap,
            cumulative=cumulative,
            cache_note=cache_note,
            dev_namespace=dev_namespace,
            packaged=packaged,
            manifest=effective_manifest,
            package_target=package_target,
            prior=prior,
        )
        if reading.usages and (found := reference_index()) is not None:
            precedent = _precedent(
                model, reading, files, model_paths, cache, found, dialect, vars
            )
            if precedent:
                drafted["precedent"] = precedent
        documented = (package_documented or {}).get(model)
        parent_draft = None
        if not documented and (stated := facts()) is not None:
            parent_draft = _draft_parent(
                model,
                reading,
                declared,
                files,
                model_paths,
                cache,
                stated,
                reference_index,
                packaged,
                dialect,
                vars,
                warnings,
            )
            if parent_draft is not None:
                drafted["population_parent"] = parent_draft.as_dict()
        missing = [] if documented else _missing(declared, reading)
        found = _contradictions(
            model,
            reading,
            declared,
            files,
            prior,
            model_paths,
            cache,
            dialect=dialect,
            vars=vars,
            cumulative=cumulative,
            warnings=warnings,
            index=reference_index,
            prior_declared=prior_declared,
        )
        model_warnings = _warnings(
            model,
            declared,
            drafted,
            reading,
            missing,
            grain_judged=any(c["check"] == "grain" for c in found or []),
        )
        model_warnings.extend(
            _literal_warnings(model, reading, cache, manifest=effective_manifest)
        )
        if parent_draft is not None and parent_draft.model is not None:
            model_warnings.append(_parent_draft_warning(model, parent_draft))
        if (
            not documented
            and not declared.get("history")
            and _reads_snapshot_history(files[sql_path], files)
        ):
            missing.append("history")
            model_warnings.append(
                f"'{model}' reads a snapshot's versions and declares no `history`: "
                "whether the first observation is a transition, the NULL-status "
                "policy, its entities and its timestamp provenance stay unstated, "
                "and verification cannot check them"
            )
        out[model] = {
            "drafted": _untoken(drafted, reading.tokens),
            "declared": declared,
            "missing": _untoken(missing, reading.tokens),
        }
        if documented:
            out[model]["package_documented"] = dict(documented)
        if isinstance(declared.get("population"), dict):
            out[model]["population_contract"] = population_contract(declared)
        if found is not None:
            out[model]["contradictions"] = found
        warnings.extend(_untoken(model_warnings, reading.tokens))
    return out, warnings


def _facts_from_files(
    files: Mapping[str, str],
    model_paths: Iterable[str],
    manifest: Mapping[str, Any] | None = None,
) -> KeyFacts | None:
    """Build key facts directly from project files and manifest when
    key_facts is not supplied."""

    from types import SimpleNamespace

    from ..dbt_project import _declared_from_manifest, _declared_from_yaml
    from ..project_definitions import ProjectDefinitions
    from .population_inference import key_facts

    defs_list: list[ProjectDefinitions] = []
    try:
        from_yaml = ProjectDefinitions(present=True)
        view = SimpleNamespace(
            files={p: SimpleNamespace(path=p, content=c) for p, c in files.items()},
            model_paths=list(model_paths),
        )
        _declared_from_yaml(view, from_yaml)
        defs_list.append(from_yaml)
    except Exception:  # noqa: S110 - a key fact is evidence, never a failure
        pass
    if manifest and isinstance(manifest.get("nodes"), dict):
        try:
            compiled = ProjectDefinitions(present=True)
            _declared_from_manifest(dict(manifest), compiled)
            defs_list.append(compiled)
        except Exception:  # noqa: S110 - a key fact is evidence, never a failure
            pass
    return key_facts(*defs_list) if defs_list else None


def _draft_parent(
    model: str,
    reading: _Reading,
    declared: dict[str, Any],
    files: Mapping[str, str],
    model_paths: list[str],
    cache: DexCache | None,
    stated: KeyFacts,
    index: Callable[[], ReferenceIndex | None],
    packaged: Callable[[str], str | None] | None,
    dialect: str,
    vars: Mapping[str, Any] | None,
    warnings: list[str],
) -> Draft | None:
    """The parent drafted for a model that declares none (#1228); commentary,
    so a defect is a warning naming the exception and never a missing draft."""

    from .population_inference import draft_parent

    try:
        if not reading.grain and stated.unique:
            path = model_sql_path(files, model_paths, model)
            if path is not None:
                reading = read(
                    files[path],
                    cache,
                    dialect=dialect,
                    vars=vars,
                    files=files,
                    model_paths=model_paths,
                    known_keys=stated.known_keys(),
                )
        return draft_parent(
            model,
            reading,
            declared=declared,
            files=files,
            model_paths=model_paths,
            cache=cache,
            facts=stated,
            index=index(),
            packaged=packaged,
            dialect=dialect,
            vars=vars,
        )
    except Exception as exc:
        warnings.append(
            f"could not draft the parent of '{model}' ({type(exc).__name__}: "
            f"{exc}); the plan itself is unaffected"
        )
        return None


def _parent_draft_warning(model: str, draft: Draft) -> str:
    """One sentence naming the drafted parent, what it rests on, and what the
    build will do with it."""

    key = ", ".join(f"{o} -> {draft.model}.{p}" for o, p in draft.key.items())
    sentence = (
        f"'{model}' declares no population.parent; dex drafts {draft.model} "
        f"({key}) from {draft.evidence} evidence. `transform build --verify` "
        "measures the model against it (orphan keys, missing parents, parents "
        "with no children); declare the parent, or record the population you "
        "intend as an assumption"
    )
    if draft.drives_from_parent is False:
        sentence += (
            f". Its rows are driven from {', '.join(draft.driving)}, outside "
            f"{draft.model}'s lineage, so its keys are whatever that relation "
            "holds"
        )
    return sentence


def _contradictions(
    model: str,
    reading: _Reading,
    declared: dict[str, Any],
    files: Mapping[str, str],
    prior: Mapping[str, str] | None,
    model_paths: list[str],
    cache: DexCache | None,
    *,
    dialect: str,
    vars: Mapping[str, Any] | None,
    cumulative: Mapping[str, set[str]],
    warnings: list[str],
    index: Callable[[], ReferenceIndex | None],
    prior_declared: Callable[[str], dict[str, Any]] | None = None,
) -> list[dict[str, Any]] | None:
    """What this edit contradicts in the model's declaration, or None where
    there is nothing to report. A model the plan creates has no prior to compare,
    so only the rule that needs none applies: its declared parent (#1029)."""

    if prior is None:
        return None
    prior_path = model_sql_path(prior, model_paths, model)
    from .contradictions import check, check_new

    # Commentary on the plan, like the draft around it: a defect here is a
    # warning naming the exception, never a draft or a plan that fails to exist.
    try:
        if prior_path is None:
            created = check_new(
                model,
                reading=reading,
                declared=declared,
                files=files,
                model_paths=model_paths,
                index=index,
            )
            return [item.as_dict() for item in created] or None
        found = check(
            model,
            prior_reading=read(prior[prior_path], cache, dialect=dialect, vars=vars),
            reading=reading,
            prior_declared=(
                prior_declared(model)
                if prior_declared is not None
                else read_declared(prior, model)
            ),
            declared=declared,
            prior_files=prior,
            files=files,
            model_paths=model_paths,
            cache=cache,
            cumulative=cumulative,
            index=index,
        )
    except Exception as exc:
        warnings.append(
            f"could not check '{model}' against its declaration "
            f"({type(exc).__name__}: {exc}); the plan itself is unaffected"
        )
        return None
    return [item.as_dict() for item in found]


def population_contract(declared: Mapping[str, Any]) -> str:
    """What the declared population is, to anything that could check it.

    ``executable`` states a parent or filters verification can measure. ``prose``
    is a rule only, which nothing can run. Whether a measurement actually ran is
    the build's to say, under ``data.verification``.
    """

    population = declared.get("population")
    if not isinstance(population, dict):
        return "none"
    if population.get("parent") or population.get("filters"):
        return "executable"
    return "prose" if population.get("rule") else "none"


def _untoken(value: Any, tokens: Mapping[str, str]) -> Any:
    """``value`` with every parse placeholder put back to the relation it
    stands for, so no internal name reaches a reader."""

    if isinstance(value, str):
        # Longest first, so `dex_relation_1` cannot rewrite part of `_10`.
        for token in sorted(tokens, key=len, reverse=True):
            value = value.replace(token, tokens[token])
        return value
    if isinstance(value, list):
        return [_untoken(item, tokens) for item in value]
    if isinstance(value, dict):
        return {_untoken(k, tokens): _untoken(v, tokens) for k, v in value.items()}
    return value


# --- reading what the project declares ------------------------------------------


def _versioned_declared(vmap: Any, model: str) -> tuple[bool, dict[str, Any]]:
    from .. import model_versions as mv

    base, version = mv.split_label(model)
    if version is not None and mv.lookup(vmap, base) is not None:
        label: str | None = model
    elif mv.lookup(vmap, model) is not None:
        label = None
    else:
        label = mv.label_for_stem(model, vmap)
    if label is None:
        return False, {}
    base, version = mv.split_label(label)
    versioned = mv.lookup(vmap, base)
    item = versioned.version(version) if versioned and version else None
    if versioned is None or item is None:
        return True, {}
    return True, _declared_from(mv.effective_entry(versioned.entry, item.item))


def index_declared(files: Mapping[str, str]) -> Callable[[str], dict[str, Any]]:
    """Index model declarations across ``files`` once per snapshot.

    Returns a lookup callable matching :func:`read_declared` (including versioned
    labels and file stems merged with ``model_versions.effective_entry``).
    """

    from .. import model_versions as mv

    vmap = mv.cached_version_map(files)
    entries: dict[str, Mapping[str, Any]] = {}
    for path in sorted(files):
        if not path.endswith((".yml", ".yaml")) or path == "dbt_project.yml":
            continue
        try:
            parsed = yaml.safe_load(files[path])
        except yaml.YAMLError:
            continue
        if not isinstance(parsed, dict):
            continue
        for entry in parsed.get("models") or []:
            if isinstance(entry, dict):
                name = entry.get("name")
                if isinstance(name, str) and name not in entries:
                    entries[name] = entry

    def lookup(model: str) -> dict[str, Any]:
        is_versioned, resolved = _versioned_declared(vmap, model)
        if is_versioned:
            return resolved
        entry = entries.get(model)
        return _declared_from(entry) if entry is not None else {}

    return lookup


def read_declared(files: Mapping[str, str], model: str) -> dict[str, Any]:
    """What the model's YAML entry declares, in the declaration's own shape.

    A version (its label ``dim_teams.v2``, or the file stem that builds it) is
    read from its effective entry, the shared entry merged with the version's
    the way dbt merges them (#895); the bare name of a versioned model is its
    shared top-level entry.
    """

    from .. import model_versions as mv

    vmap = mv.cached_version_map(files)
    is_versioned, resolved = _versioned_declared(vmap, model)
    if is_versioned:
        return resolved
    for path in sorted(files):
        if not path.endswith((".yml", ".yaml")) or path == "dbt_project.yml":
            continue
        try:
            parsed = yaml.safe_load(files[path])
        except yaml.YAMLError:
            continue
        if not isinstance(parsed, dict):
            continue
        for entry in parsed.get("models") or []:
            if isinstance(entry, dict) and entry.get("name") == model:
                return _declared_from(entry)
    return {}


def _declared_from(entry: dict[str, Any]) -> dict[str, Any]:
    out: dict[str, Any] = {}
    if isinstance(entry.get("description"), str) and entry["description"].strip():
        out["description"] = entry["description"]
    dex = entry_meta(entry).get(DEX_META_KEY)
    if isinstance(dex, dict):
        for key in ("grain", "population", "assumptions", "history"):
            if dex.get(key):
                out[key] = dex[key]
    columns: dict[str, Any] = {}
    for column in entry.get("columns") or []:
        if not isinstance(column, dict) or not isinstance(column.get("name"), str):
            continue
        stated: dict[str, Any] = {}
        if isinstance(column.get("description"), str) and column["description"]:
            stated["description"] = column["description"]
        column_dex = entry_meta(column).get(DEX_META_KEY)
        if isinstance(column_dex, dict):
            stated.update({k: column_dex[k] for k in _COLUMN_FIELDS if k in column_dex})
        if stated:
            columns[column["name"]] = stated
    if columns:
        out["columns"] = columns
    return out


# --- reading the SQL --------------------------------------------------------------


def read(
    sql: str,
    cache: DexCache | None,
    *,
    dialect: str,
    vars: Mapping[str, Any] | None,
    files: Mapping[str, str] | None = None,
    model_paths: list[str] | None = None,
    manifest: Mapping[str, Any] | None = None,
    known_keys: Mapping[str, Any] | None = None,
    references: bool = False,
) -> _Reading:
    """Read one model's SQL statically.

    ``files`` and ``model_paths`` let profile lookups resolve a relation to the
    model's configured alias; readers without them still read everything that
    needs no alias. ``manifest`` is the compiled dbt manifest, used to resolve
    ambiguous ``ref()`` inputs (#989). ``known_keys`` maps a lowered relation
    name to keys the project tests or declares unique on it, which stand in
    where the cache has no profile (#1228, #1252). ``references`` also records
    every column the statement reads and the role it is read in, under
    ``referenced`` (#1282).
    """
    reading = _Reading()
    try:
        from ..guards import dialect as dialect_guard

        dialect_guard.ensure_available()
    except Exception:
        reading.incomplete.append(
            "the SQL was not read: sqlglot is not installed, so nothing was "
            "drafted from it"
        )
        return reading

    import sqlglot

    from .row_attribution import UnattributableError, render_model_sql

    relations = reading.tokens

    def resolve(name: str) -> str:
        # A placeholder rather than the dbt name, so `with orders as (select *
        # from {{ ref('orders') }})` cannot read the CTE as its own source.
        for token, known in relations.items():
            if known == name:
                return token
        token = f"dex_relation_{len(relations)}"
        relations[token] = name
        return token

    try:
        rendered = render_model_sql(sql, resolve, vars)
    except UnattributableError as exc:
        reading.incomplete.append(f"the SQL was not read statically: {exc}")
        return reading
    try:
        tree = sqlglot.parse_one(rendered, dialect=dialect)
    except sqlglot.errors.ParseError as exc:
        reading.incomplete.append(
            f"the SQL did not parse ({type(exc).__name__}), so nothing was drafted "
            "from it"
        )
        return reading

    lineage = _Lineage(
        tree,
        relations,
        cache,
        reading,
        files=files,
        model_paths=model_paths,
        manifest=manifest,
        known_keys=known_keys,
    )
    lineage.run()
    if references:
        lineage.collect_references()
    return reading


def _keeps_joined_rows(join: Any) -> bool:
    """Whether a join keeps every row of the relation it joins in."""

    words = join.side.split()
    if "right" in words or "full" in words or "cross" in words:
        return True
    return join.on is None and not join.using


class _Lineage:
    """Column lineage and key propagation through one statement's scopes."""

    def __init__(
        self,
        tree: Any,
        relations: Mapping[str, str],
        cache: DexCache | None,
        reading: _Reading,
        files: Mapping[str, str] | None = None,
        model_paths: list[str] | None = None,
        manifest: Mapping[str, Any] | None = None,
        known_keys: Mapping[str, Any] | None = None,
    ) -> None:
        from .. import sql_shape

        self.known_keys = known_keys or {}

        self.shape = sql_shape
        self.tree = tree
        self.relations = relations
        self.cache = cache
        self.reading = reading
        self.files = files or {}
        self.model_paths = list(model_paths or [])
        self.manifest = manifest
        self.ctes = {
            name: scope
            for name, scope in sql_shape.scopes(tree).items()
            if name != sql_shape.MAIN_SCOPE
        }
        self._outputs: dict[int, dict[str, Any] | None] = {}

    def run(self) -> None:
        from sqlglot import expressions as exp

        shape = self.shape
        self._read_driving()
        # Inputs first: a statement whose columns cannot be followed (a set
        # operation) still names what it reads, so a reader can say which
        # protected relation an untraced output may carry (#1100).
        self._read_inputs()
        if shape.SET_OPERATIONS and isinstance(self.tree, shape.SET_OPERATIONS):
            self.reading.incomplete.append(
                "the model is a set operation (UNION and the like), so no column "
                "or key was carried through it"
            )
            return
        if not isinstance(self.tree, exp.Select):
            self.reading.incomplete.append("the model's SQL is not a SELECT")
            return

        outputs = self.outputs(self.tree)
        if outputs is None:
            self.reading.incomplete.append(
                "the final SELECT list could not be read (a `*` over a relation "
                "the cache has no columns for), so no column was drafted"
            )
        else:
            self.reading.produced = list(outputs)
            self.reading.expressions = {
                name: self.resolve_expression(self.tree, expression)
                for name, expression in outputs.items()
            }
            for name, expression in outputs.items():
                origin = self.origin(self.tree, expression)
                if origin is not None:
                    self.reading.origins[name] = origin
            self._read_children(outputs)
            noted = len(self.reading.incomplete)
            for name, expression in outputs.items():
                self.reading.value_paths[name] = self.value_paths(self.tree, expression)
            # Commentary only, as `_read_children` is: what `origin` could not
            # follow is already recorded once.
            del self.reading.incomplete[noted:]

        keys, evidence = self.keys(self.tree)
        if keys:
            chosen, note = self._grain_choice(keys)
            order = self._output_order(outputs)
            self.reading.grain = sorted(chosen, key=order)
            self.reading.proven_grains = [sorted(key, key=order) for key in keys]
            self.reading.grain_evidence = (
                evidence if note is None else f"{evidence}; {note}"
            )
        else:
            self.reading.grain_withheld = evidence

        for scope in [*self.ctes.values(), self.tree]:
            if shape.SET_OPERATIONS and isinstance(scope, shape.SET_OPERATIONS):
                for branch in shape.select_branches(scope):
                    self._collect_usage(branch)
            else:
                self._collect_usage(scope)

    def _read_inputs(self) -> None:
        from sqlglot import expressions as exp

        # Warehouse relations only, in the order the statement names them.
        # ``range()`` and ``read_csv_auto()`` parse as a table with an empty
        # name, and a VALUES clause is not a table at all. Neither is a
        # relation ``explore profile`` can read.
        named: list[str] = []
        input_origins: list[tuple[str, bool]] = []
        parentless = False
        for table in self.tree.find_all(exp.Table):
            kind, target = self.target(table)
            if kind == "generated":
                parentless = True
                continue
            if kind in {"physical", "ref"} and target:
                if target not in named:
                    named.append(target)
                origin_entry = (target, kind == "ref")
                if origin_entry not in input_origins:
                    input_origins.append(origin_entry)
        if any(True for _ in self.tree.find_all(exp.Values)):
            parentless = True
        self.reading.relations = named
        self.reading.input_origins = input_origins
        self.reading.generated_sql = parentless and not named

    def _read_driving(self) -> None:
        """Walk the FROM chain to the relations the model's rows come from.

        A RIGHT, FULL or CROSS join keeps the joined side's rows too, so a date
        spine crossed with a parent is driven by that parent as well.
        """

        from sqlglot import expressions as exp

        reading = self.reading
        seen: set[int] = set()
        pending = [self.tree]
        while pending:
            scope = pending.pop()
            if id(scope) in seen:
                continue
            seen.add(id(scope))
            if not isinstance(scope, exp.Select):
                reading.driving_unread = (
                    "it is driven by a set operation (UNION and the like), which "
                    "has no single driving relation"
                )
                continue
            driving = self.shape.from_relation(scope)
            if driving is None:
                reading.driving_unread = "it selects from nothing"
                continue
            keeping = [
                join.relation
                for join in self.shape.joins(scope)
                if _keeps_joined_rows(join)
            ]
            for relation in (driving, *keeping):
                kind, target = self.target(relation)
                if kind == "scope":
                    pending.append(target)
                elif kind in {"physical", "ref"}:
                    if target not in reading.driving:
                        reading.driving.append(target)
                    literal = kind == "physical"
                    if literal and target not in reading.driving_literal:
                        reading.driving_literal.append(target)
                elif relation is driving:
                    reading.driving_unread = (
                        "its driving relation is generated in SQL or is not a "
                        "table or subquery dex can follow"
                    )

    def _read_children(self, outputs: dict[str, Any]) -> None:
        """Which output columns describe a child rather than the row's entity:
        those an aggregate produces, and those carried from the outer side of a
        join. A parent kept with no children reads NULL or zero in all of them,
        which is what verification counts (#1228). Commentary only: a column
        whose lineage cannot be followed is simply not listed, and nothing it
        tried is recorded as incomplete."""

        noted = len(self.reading.incomplete)
        for name, expression in outputs.items():
            found = self._child_kind(self.tree, expression, 0)
            if found == "aggregate":
                self.reading.aggregated.append(name)
            elif found == "outer":
                self.reading.outer_joined.append(name)
        del self.reading.incomplete[noted:]

    def _child_kind(self, select: Any, expression: Any, depth: int) -> str | None:
        """``aggregate`` where ``expression`` is computed by an aggregate,
        through any CTE or subquery, ``outer`` where it reads a column from the
        outer side of a join, otherwise ``None``."""

        from sqlglot import expressions as exp

        if depth > 32 or expression is None:
            return None
        if self.shape.SET_OPERATIONS and isinstance(select, self.shape.SET_OPERATIONS):
            return None
        if any(
            node.find_ancestor(exp.Select) in (None, select)
            for node in expression.find_all(exp.AggFunc)
        ):
            return "aggregate"
        outer = False
        for column in expression.find_all(exp.Column):
            if isinstance(column.this, exp.Star):
                continue
            found = self.source_of(select, column)
            if found is None:
                continue
            _alias, relation, join = found
            if self.outer_join(select, join) is not None and join is not None:
                outer = True
            kind, target = self.target(relation)
            if kind != "scope":
                continue
            inner_outputs = self.outputs(target)
            inner = (
                None
                if inner_outputs is None
                else inner_outputs.get(column.name.lower())
            )
            deeper = self._child_kind(target, inner, depth + 1)
            if deeper == "aggregate":
                return "aggregate"
            outer = outer or deeper == "outer"
        return "outer" if outer else None

    @staticmethod
    def _output_order(outputs: dict[str, Any] | None):
        order = {name: i for i, name in enumerate(outputs or {})}
        return lambda name: (order.get(name, len(order)), name)

    # -- sources and outputs ------------------------------------------------------

    def sources(self, select: Any) -> list[tuple[str, Any, Any]]:
        """``(alias, relation, join)`` for the FROM relation and every join."""

        found = []
        driving = self.shape.from_relation(select)
        if driving is not None:
            found.append((self.alias(driving), driving, None))
        found.extend(
            (self.alias(join.relation), join.relation, join)
            for join in self.shape.joins(select)
        )
        return found

    def alias(self, relation: Any) -> str:
        """The name a column qualifier uses for ``relation``.

        An unaliased ``{{ ref('stg_orders') }}`` renders to a table named
        ``stg_orders``, so ``stg_orders.status`` qualifies it, even though the
        statement was parsed with a placeholder in its place.
        """

        from sqlglot import expressions as exp

        if (
            isinstance(relation, exp.Table)
            and not relation.alias
            and relation.name in self.relations
        ):
            return self.relations[relation.name].rsplit(".", 1)[-1].lower()
        return relation.alias_or_name.lower()

    def target(self, relation: Any) -> tuple[str, Any]:
        """``("physical", name)``, ``("scope", select)``, ``("generated", None)``
        or ``("unknown", None)``.

        ``generated`` is a table function or VALUES clause. sqlglot gives the
        table an empty name, and that empty string is not a warehouse relation.
        """

        from sqlglot import expressions as exp

        if isinstance(relation, exp.Values):
            return "generated", None
        if isinstance(relation, exp.Subquery) and isinstance(relation.this, exp.Select):
            return "scope", relation.this
        if isinstance(relation, exp.Table):
            name = relation.name
            if not name and not relation.db and not relation.catalog:
                return "generated", None
            if not relation.db and name in self.relations:
                return "ref", self.relations[name]
            if not relation.db and name.lower() in self.ctes:
                return "scope", self.ctes[name.lower()]
            return "physical", ".".join(
                part for part in (relation.catalog, relation.db, name) if part
            )
        return "unknown", None

    def columns_of(self, relation: Any) -> list[str] | None:
        kind, target = self.target(relation)
        if kind == "scope":
            outputs = self.outputs(target)
            return None if outputs is None else list(outputs)
        if kind in {"physical", "ref"}:
            manifest = self.manifest if kind == "ref" else None
            dataset = dataset_for(self.cache, target, manifest=manifest)
            if dataset is not None and dataset.columns:
                return [column.name for column in dataset.columns]
        return None

    def outputs(self, select: Any) -> dict[str, Any] | None:
        """Output column name (lowered) to the expression that produces it."""

        from sqlglot import expressions as exp

        if id(select) in self._outputs:
            return self._outputs[id(select)]
        self._outputs[id(select)] = None  # a cycle reads as unreadable
        if self.shape.SET_OPERATIONS and isinstance(select, self.shape.SET_OPERATIONS):
            out = {
                name.lower(): exp.column(name)
                for name in getattr(select, "named_selects", [])
                if name and name != "*"
            }
            self._outputs[id(select)] = out or None
            return self._outputs[id(select)]
        out: dict[str, Any] = {}
        sources = self.sources(select)
        for projection in select.expressions:
            star = projection if isinstance(projection, exp.Star) else None
            if isinstance(projection, exp.Column) and isinstance(
                projection.this, exp.Star
            ):
                star = projection
            if star is None:
                # An unnamed expression (`count(*)`) is named by the warehouse,
                # differently on each; its text keeps GROUP BY ordinals aligned.
                name = projection.alias_or_name or self.shape.text(projection)
                out[name.lower()] = projection
                continue
            qualifier = star.table.lower() if isinstance(star, exp.Column) else ""
            expanded = [
                (alias, relation)
                for alias, relation, _join in sources
                if not qualifier or alias == qualifier
            ]
            if not expanded:
                return None
            # A star carries its own reshaping: EXCLUDE/EXCEPT drop columns,
            # REPLACE keeps the name but changes the expression, RENAME moves
            # the name. The star itself holds them. A modifier may name its
            # column qualified (`a.id`); a qualified name matches that source
            # alone, a bare one every source the star expands.
            star_node = star.this if isinstance(star, exp.Column) else star
            excluded = {
                (column.table.lower() or "", column.name.lower())
                for column in star_node.args.get("except_") or []
                if isinstance(column, exp.Column)
            }
            replaced = {
                replacement.alias.lower(): replacement
                for replacement in star_node.args.get("replace") or []
                if isinstance(replacement, exp.Alias)
            }
            renamed = {
                (
                    replacement.this.table.lower() or "",
                    replacement.this.name.lower(),
                ): replacement
                for replacement in star_node.args.get("rename") or []
                if isinstance(replacement, exp.Alias)
                and isinstance(replacement.this, exp.Column)
            }
            for alias, relation in expanded:
                columns = self.columns_of(relation)
                if columns is None:
                    return None
                for column in columns:
                    name = column.lower()
                    if (alias, name) in excluded or ("", name) in excluded:
                        continue
                    move = renamed.get((alias, name)) or renamed.get(("", name))
                    if move is not None:
                        # RENAME moves the name; a REPLACE of the same column
                        # still decides what it produces (Snowflake runs both),
                        # so the replacement expression carries the new name.
                        replacement = replaced.get(name)
                        produced = (
                            replacement.this
                            if replacement is not None
                            else exp.column(column, table=alias)
                        )
                        out.setdefault(
                            move.alias.lower(), exp.alias_(produced, move.alias)
                        )
                        continue
                    if name in replaced:
                        out.setdefault(name, replaced[name])
                        continue
                    out.setdefault(name, exp.column(column, table=alias))
        self._outputs[id(select)] = out
        return out

    # -- column origins -----------------------------------------------------------

    def origin(self, select: Any, expression: Any, depth: int = 0) -> _Origin | None:
        """Where ``expression`` comes from, if it is a column carried unchanged."""

        from sqlglot import expressions as exp

        if depth > 32:
            return None
        if self.shape.SET_OPERATIONS and isinstance(select, self.shape.SET_OPERATIONS):
            return None
        node = expression.this if isinstance(expression, exp.Alias) else expression
        while isinstance(node, exp.Paren):
            node = node.this
        if not isinstance(node, exp.Column) or isinstance(node.this, exp.Star):
            return None
        found = self.source_of(select, node)
        if found is None:
            return None
        _alias, relation, join = found
        outer = self.outer_join(select, join)
        kind, target = self.target(relation)
        if kind in {"physical", "ref"}:
            return _Origin(target, node.name, outer, is_ref=(kind == "ref"))
        if kind != "scope":
            return None
        outputs = self.outputs(target)
        inner = None if outputs is None else outputs.get(node.name.lower())
        if inner is None:
            return None
        carried = self.origin(target, inner, depth + 1)
        if carried is not None and carried.outer_join is None:
            carried.outer_join = outer
        return carried

    def value_paths(
        self, select: Any, expression: Any, depth: int = 0
    ) -> list[tuple[_Origin, str]] | None:
        """Every upstream column ``expression``'s value is computed from, each
        with how it gets there (see ``_Reading.value_paths``), followed through
        CTEs and subqueries. ``None`` where any column it reads cannot be
        followed, so a partial answer never reads as a complete one."""

        from sqlglot import expressions as exp

        if depth > 32 or expression is None:
            return None
        if self.shape.SET_OPERATIONS and isinstance(select, self.shape.SET_OPERATIONS):
            return None
        node = expression.this if isinstance(expression, exp.Alias) else expression
        while isinstance(node, exp.Paren):
            node = node.this
        if isinstance(node, exp.Column):
            if isinstance(node.this, exp.Star):
                return None
            return self._column_paths(select, node, depth)
        if isinstance(node, (exp.Subquery, exp.Select)) or (
            self.shape.SET_OPERATIONS and isinstance(node, self.shape.SET_OPERATIONS)
        ):
            # A scalar subquery reads its own scope, which this walk does not
            # enter: not followed, rather than read against the wrong scope.
            return None
        if isinstance(node, exp.Window):
            # The function's value is the output; its partition and order are
            # not part of it.
            return self.value_paths(select, node.this, depth + 1)
        layer = _value_layer(node)
        paths: list[tuple[_Origin, str]] = []
        for child in _value_children(node, layer):
            found = self.value_paths(select, child, depth + 1)
            if found is None:
                return None
            paths.extend(
                (origin, _VALUE_KINDS[max(_VALUE_RANK[kind], _VALUE_RANK[layer])])
                for origin, kind in found
            )
        return paths

    def _column_paths(
        self, select: Any, column: Any, depth: int
    ) -> list[tuple[_Origin, str]] | None:
        from sqlglot import expressions as exp

        found = self.source_of(select, column)
        if found is None:
            return None
        _alias, relation, _join = found
        kind, target = self.target(relation)
        if kind in {"physical", "ref"}:
            return [
                (
                    _Origin(target, column.name, None, is_ref=(kind == "ref")),
                    "pass_through",
                )
            ]
        if kind == "generated":
            return []
        if kind != "scope":
            return None
        outputs = self.outputs(target)
        inner = None if outputs is None else outputs.get(column.name.lower())
        if inner is None:
            # `select *` over one relation: a column of that name can only come
            # from it.
            if not isinstance(target, exp.Select) or len(self.sources(target)) != 1:
                return None
            stars = [
                e.this if isinstance(e, exp.Column) else e
                for e in target.expressions
                if isinstance(e, exp.Star)
                or (isinstance(e, exp.Column) and isinstance(e.this, exp.Star))
            ]
            if not stars:
                return None
            if any(
                star.args.get(modifier)
                for star in stars
                # sqlglot stores EXCLUDE/EXCEPT as `except_` (older releases
                # as `except`), and an ILIKE filter narrows the star too.
                for modifier in ("except_", "except", "replace", "rename", "ilike")
            ):
                # `* REPLACE (phone AS note)` puts another column under the
                # name: an unmodified star is the only one the name follows.
                return None
            return self._column_paths(target, exp.column(column.name), depth + 1)
        return self.value_paths(target, inner, depth + 1)

    def resolve_expression(self, select: Any, expression: Any, depth: int = 0) -> Any:
        """Resolve a column expression back through CTEs to its producing expression."""
        if depth > 32:
            return expression
        from sqlglot import expressions as exp

        node = expression.this if isinstance(expression, exp.Alias) else expression
        while isinstance(node, exp.Paren):
            node = node.this
        if not isinstance(node, exp.Column) or isinstance(node.this, exp.Star):
            return expression
        found = self.source_of(select, node)
        if found is None:
            return expression
        _alias, relation, _join = found
        kind, target = self.target(relation)
        if kind != "scope":
            return expression
        outputs = self.outputs(target)
        inner = None if outputs is None else outputs.get(node.name.lower())
        if inner is None:
            return expression
        return self.resolve_expression(target, inner, depth + 1)

    def source_of(self, select: Any, column: Any) -> tuple[str, Any, Any] | None:
        sources = self.sources(select)
        qualifier = column.table.lower()
        if qualifier:
            return next((s for s in sources if s[0] == qualifier), None)
        if len(sources) == 1:
            return sources[0]
        having = [
            s
            for s in sources
            if column.name.lower() in [c.lower() for c in self.columns_of(s[1]) or []]
        ]
        if len(having) == 1:
            return having[0]
        if not any(self.columns_of(s[1]) is None for s in sources) and not having:
            return None
        self.reading.incomplete.append(
            f"'{column.name}' is not qualified in a select that reads several "
            "relations, so its lineage was not followed"
        )
        return None

    def outer_join(self, select: Any, join: Any) -> str | None:
        """The join that can turn this source's columns NULL, if any does."""

        joins = self.shape.joins(select)
        if join is not None and ("left" in join.side or "full" in join.side):
            return self.label(join)
        for later in joins:
            if later is join:
                continue
            if "full" in later.side or "right" in later.side:
                return self.label(later)
        return None

    # -- keys ---------------------------------------------------------------------

    def keys(self, select: Any, depth: int = 0) -> tuple[list[frozenset[str]], str]:
        """The output column sets proven unique in ``select``, and why.

        Conservative by construction: a key survives a join only when the join
        is an equality on a key proven unique on the joined side, so it can
        match at most one row; any other join, a set operation or an unnest
        withholds the key and says which construct did.
        """

        if depth > 32:
            return [], "the CTE chain is too deep to follow"
        if self.shape.SET_OPERATIONS and isinstance(select, self.shape.SET_OPERATIONS):
            return [], "it is a set operation, so no key was carried through it"
        outputs = self.outputs(select)
        if outputs is None:
            return [], "the SELECT list could not be read"

        group = select.args.get("group")
        if group is not None:
            names = []
            for expression in group.expressions:
                name = self._output_name(select, outputs, expression)
                if name is None:
                    return [], (
                        "it groups by an expression that is not an output column "
                        f"({self.shape.text(expression)})"
                    )
                names.append(name)
            return [frozenset(names)], (
                f"the model groups by {', '.join(names)}, so each combination is "
                "one row"
            )
        if select.args.get("distinct") is not None:
            return [frozenset(outputs)], "SELECT DISTINCT makes every output row unique"
        if self.shape.multiplies_rows(select):
            return [], "an UNNEST or LATERAL turns one input row into several"

        driving = self.shape.from_relation(select)
        if driving is None:
            return [], "it selects from nothing"
        alias = self.alias(driving)
        base, base_evidence = self.relation_keys(driving, depth)
        if not base:
            return [], base_evidence

        for join in self.shape.joins(select):
            if "semi" in join.side or "anti" in join.side:
                continue
            if "right" in join.side or "full" in join.side:
                return [], (
                    f"the {self.label(join)} brings in rows with no match on the "
                    "driving side, so its key is not carried"
                )
            joined_alias = self.alias(join.relation)
            joined_keys, _ = self.relation_keys(join.relation, depth)
            on_joined = self._equated(join, joined_alias)
            if not any(key <= on_joined for key in joined_keys):
                return [], (
                    f"the {self.label(join)} is not an equality on a key proven unique "
                    "on its joined side, so it can fan rows out"
                )

        carried: list[frozenset[str]] = []
        for key in base:
            names = []
            for column in sorted(key):
                name = self._projected_as(select, outputs, alias, column)
                if name is None:
                    break
                names.append(name)
            else:
                carried.append(frozenset(names))
        if not carried:
            return [], (
                f"the key of {self._display(driving)} ({base_evidence}) is not "
                "selected unchanged"
            )
        if base_evidence.endswith("carried through unchanged"):
            return carried, base_evidence
        return carried, f"{base_evidence}, carried through unchanged"

    def _grain_choice(
        self, keys: list[frozenset[str]]
    ) -> tuple[frozenset[str], str | None]:
        """Which proven key drafts as the grain, and the note to append.

        A candidate with no PII-flagged column wins over a flagged one, so a
        profiled email never silently becomes the grain; when every proven
        candidate is flagged, the first still drafts and the evidence names
        the flag, so the proposal shows why it chose the column.
        """

        for key in keys:
            if not self._pii_columns(key):
                return key, None
        flagged = ", ".join(sorted(self._pii_columns(keys[0])))
        return keys[0], f"{flagged} is flagged as PII in the profile"

    def _pii_columns(self, key: frozenset[str]) -> list[str]:
        """The key's output columns whose origin profile carries a PII flag.

        Columns with no readable origin or no profile count as unflagged, so
        without a cache the draft degrades to the first proven key. The origin
        relation resolves through its model's configured alias, so a profile
        stored under ``config(alias=…)`` still reads (#1079).
        """
        flagged: list[str] = []
        for name in sorted(key):
            origin = self.reading.origins.get(name.lower())
            if origin is None:
                continue
            dataset = _dataset_for_model(
                self.cache,
                origin.relation,
                self.files,
                self.model_paths,
                manifest=self.manifest if origin.is_ref else None,
            )
            profile = _column(dataset, origin.column)
            if profile is not None and profile.pii is not None:
                flagged.append(name)
        return flagged

    def relation_keys(
        self, relation: Any, depth: int
    ) -> tuple[list[frozenset[str]], str]:
        kind, target = self.target(relation)
        if kind == "scope":
            return self.keys(target, depth + 1)
        if kind == "generated":
            return [], "it is generated in SQL, so no key of it is proven"
        if kind not in {"physical", "ref"}:
            return [], "its driving relation is not one dex can follow"
        manifest = self.manifest if kind == "ref" else None
        dataset = dataset_for(self.cache, target, manifest=manifest)
        if dataset is not None and dataset.columns:
            proven = proven_keys(dataset)
            if proven:
                lowered = [frozenset(c.lower() for c in key) for key in proven]
                shown = " + ".join(", ".join(key) for key in proven)
                verb = (
                    "is a proven unique key"
                    if len(proven) == 1
                    else "are proven unique keys"
                )
                return lowered, f"{shown} {verb} of {target}"
            return [], f"{target} has no proven unique key in the cache"

        stated_raw = self.known_keys.get(target.rsplit(".", 1)[-1].lower())
        if stated_raw:
            stated: list[tuple[list[str], str]] = []
            for item in stated_raw:
                if (
                    isinstance(item, tuple)
                    and len(item) == 2
                    and isinstance(item[1], str)
                ):
                    stated.append((list(item[0]), item[1]))
                else:
                    stated.append((list(item), "a unique test"))

            lowered = [frozenset(c.lower() for c in key) for key, _ in stated]
            evidences = []
            for key, source in stated:
                col_names = ", ".join(key)
                if source == "its declared grain":
                    evidences.append(f"{col_names} is the declared grain of {target}")
                elif source == "its primary entity":
                    evidences.append(f"{col_names} is the primary entity of {target}")
                elif source in ("its primary key", "a primary key"):
                    evidences.append(f"{col_names} is the primary key of {target}")
                elif source == "a unique test":
                    evidences.append(f"{col_names} has a unique test on {target}")
                elif source in (
                    "a unique_combination_of_columns test",
                    "a combination test",
                ):
                    evidences.append(
                        f"{col_names} has a unique_combination_of_columns test "
                        f"on {target}"
                    )
                elif source.startswith("a ") and source.endswith(" test"):
                    evidences.append(f"{col_names} has {source} on {target}")
                else:
                    evidences.append(f"{col_names} ({source}) on {target}")
            return lowered, "; ".join(evidences)

        return [], f"{target} is not profiled, so no key of it is proven"

    def _equated(self, join: Any, joined_alias: str) -> frozenset[str]:
        """Joined-side columns the ON (or USING) requires equal to something."""

        from sqlglot import expressions as exp

        if join.using:
            return frozenset(name.lower() for name in join.using)
        if join.on is None:
            return frozenset()
        stack, conjuncts = [join.on], []
        while stack:
            node = stack.pop()
            if isinstance(node, exp.And):
                stack.extend((node.this, node.expression))
            elif isinstance(node, exp.Paren):
                stack.append(node.this)
            else:
                conjuncts.append(node)
        columns: set[str] = set()
        for node in conjuncts:
            if not isinstance(node, exp.EQ):
                continue
            for side in (node.this, node.expression):
                if isinstance(side, exp.Column) and side.table.lower() == joined_alias:
                    columns.add(side.name.lower())
        return frozenset(columns)

    def _output_name(
        self, select: Any, outputs: dict[str, Any], expression: Any
    ) -> str | None:
        from sqlglot import expressions as exp

        if isinstance(expression, exp.Literal) and expression.is_int:
            index = int(expression.this) - 1
            names = list(outputs)
            return names[index] if 0 <= index < len(names) else None
        wanted = self.shape.match_key(expression)
        for name, projection in outputs.items():
            inner = projection.this if isinstance(projection, exp.Alias) else projection
            if self.shape.match_key(inner) == wanted:
                return name
        if isinstance(expression, exp.Column) and expression.name.lower() in outputs:
            return expression.name.lower()
        return None

    def _projected_as(
        self, select: Any, outputs: dict[str, Any], alias: str, column: str
    ) -> str | None:
        from sqlglot import expressions as exp

        single = len(self.sources(select)) == 1
        for name, projection in outputs.items():
            inner = projection.this if isinstance(projection, exp.Alias) else projection
            if not isinstance(inner, exp.Column) or inner.name.lower() != column:
                continue
            qualifier = inner.table.lower()
            if qualifier == alias or (not qualifier and single):
                return name
            if not qualifier:
                found = self.source_of(select, inner)
                if found is not None and found[0] == alias:
                    return name
        return None

    def label(self, join: Any) -> str:
        """A join named by the relation the author wrote, not the placeholder
        the statement was parsed with."""

        on = f" on {self.shape.text(join.on)}" if join.on is not None else ""
        return f"{join.side} join to {self._display(join.relation)}{on}"

    def _display(self, relation: Any) -> str:
        kind, target = self.target(relation)
        if kind in {"physical", "ref"}:
            return target
        return relation.alias_or_name or "a subquery"

    # -- every column read, for the referenced tier (#1282) ----------------------

    def collect_references(self) -> None:
        """Record every column each SELECT in the statement reads, and its role.

        Walks every SELECT, set-operation branches and subqueries included, so
        a ``UNION ALL`` of checks (the usual shape of a singular test) is read
        branch by branch. A column carried through a CTE or subquery resolves
        to the relation it comes from; one a scope computes (``amount * 2 as
        a2``) passes its role on to the columns its expression reads.
        """

        from sqlglot import expressions as exp

        for select in self.tree.find_all(exp.Select):
            nested_in_predicate = self._under_predicate(select)
            aliases = {
                e.alias.lower(): e.this
                for e in select.expressions
                if isinstance(e, exp.Alias) and e.alias
            }
            for column in select.find_all(exp.Column):
                if column.find_ancestor(exp.Select) is not select:
                    continue
                if isinstance(column.this, exp.Star):
                    continue
                roles = self._roles(select, column)
                if nested_in_predicate:
                    roles.add("predicate")
                origins = self._read_alias(select, column, aliases)
                if origins is None:
                    origins = self._trace(select, column, 0)
                if origins is None:
                    self.reading.unreferenced.add(column.name.lower())
                for origin in origins or []:
                    key = (origin.relation, origin.column, origin.is_ref)
                    self.reading.referenced.setdefault(key, set()).update(roles)
            self._using_keys(select)

    def _read_alias(
        self, select: Any, column: Any, aliases: dict[str, Any]
    ) -> list[_Origin] | None:
        """A SELECT alias read back in the same SELECT (``having total < 0``).

        Outside the select list an unqualified name matching an alias is the
        alias, so it resolves to the columns its expression reads rather than
        to a column of that name on the source. ``None`` when it is not one.
        """

        from sqlglot import expressions as exp

        if column.table or column.name.lower() not in aliases:
            return None
        node = column
        while node.parent is not None and node.parent is not select:
            node = node.parent
        if node.arg_key not in {"having", "qualify", "order", "group"}:
            return None
        traced: list[_Origin] = []
        for read in aliases[column.name.lower()].find_all(exp.Column):
            found = self._trace(select, read, 1)
            if found is None:
                return None
            traced.extend(found)
        return traced

    def _using_keys(self, select: Any) -> None:
        """Join keys a ``USING`` names: identifiers sqlglot does not parse as
        columns, read on the joined relation and on the left side's relation
        that carries the key.

        The left side is the one relation before the join, or among several
        the one whose columns are known to hold the key; a key the left side
        cannot place is untraced, never credited to every relation there.
        Each side is traced, so a key a CTE computes reaches its columns.
        """

        from sqlglot import expressions as exp

        sources = self.sources(select)
        for join in select.args.get("joins") or []:
            names = [
                getattr(item, "name", None) or str(item)
                for item in join.args.get("using") or []
            ]
            if not names:
                continue
            # As sources() names it: an unaliased ref() goes by its dbt name.
            joined = self.alias(join.this).lower()
            position = next(
                (i for i, s in enumerate(sources) if s[0] == joined), len(sources)
            )
            left = sources[:position]
            for name in names:
                sides = [sources[position]] if position < len(sources) else []
                if len(left) == 1:
                    sides.append(left[0])
                else:
                    holding = [
                        s
                        for s in left
                        if name.lower()
                        in [c.lower() for c in self.columns_of(s[1]) or []]
                    ]
                    if len(holding) == 1:
                        sides.append(holding[0])
                    else:
                        self.reading.unreferenced.add(name.lower())
                for alias, _relation, _join in sides:
                    traced = self._trace(select, exp.column(name, table=alias), 0)
                    if traced is None:
                        self.reading.unreferenced.add(name.lower())
                        continue
                    for origin in traced:
                        key = (origin.relation, origin.column, origin.is_ref)
                        self.reading.referenced.setdefault(key, set()).add("join")

    @staticmethod
    def _under_predicate(select: Any) -> bool:
        """Whether this SELECT sits in another's WHERE, HAVING or QUALIFY."""

        node = select
        while node.parent is not None:
            if node.arg_key in {"where", "having", "qualify"}:
                return True
            node = node.parent
        return False

    @staticmethod
    def _roles(select: Any, column: Any) -> set[str]:
        from sqlglot import expressions as exp

        roles: set[str] = set()
        node = column
        clause = None
        while node is not None and node is not select:
            parent = node.parent
            if isinstance(node, exp.AggFunc):
                roles.add("aggregation")
            if (
                isinstance(parent, exp.If)
                and node.arg_key == "this"
                and isinstance(parent.parent, exp.Case)
            ):
                roles.add("predicate")
            if parent is select:
                clause = node.arg_key
            node = parent
        if clause in {"where", "having", "qualify"}:
            roles.add("predicate")
        elif clause == "joins":
            roles.add("join")
        elif clause in {"group", "order"}:
            roles.add("grouping")
        elif (clause == "expressions" and not roles) or not roles:
            roles.add("projection")
        return roles

    def _trace(self, select: Any, column: Any, depth: int) -> list[_Origin] | None:
        """Where a read column comes from, through computed scope outputs too.

        ``None`` when it could not be traced; an empty list when it was, and
        the scope computes it from no column at all (``count(*) as c``).
        """

        from sqlglot import expressions as exp

        if depth > 16:
            return None
        origin = self.origin(select, column)
        if origin is not None:
            return [origin]
        found = self.source_of(select, column)
        if found is None:
            return None
        kind, target = self.target(found[1])
        if kind != "scope":
            return None
        outputs = self.outputs(target)
        if outputs is None:
            return self._through_star(target, column, depth)
        inner = outputs.get(column.name.lower())
        if inner is None:
            return self._through_star(target, column, depth)
        traced: list[_Origin] = []
        for read in inner.find_all(exp.Column):
            if read.find_ancestor(exp.Select) is not target:
                continue
            found_origins = self._trace(target, read, depth + 1)
            if found_origins is None:
                return None
            traced.extend(found_origins)
        return traced

    def _through_star(
        self, scope: Any, column: Any, depth: int
    ) -> list[_Origin] | None:
        """A column read through ``select *`` over exactly one relation.

        With no catalog the star cannot be expanded, but over a single source a
        column of that name can only come from it.
        """

        from sqlglot import expressions as exp

        if not isinstance(scope, exp.Select):
            return None
        stars = [
            e
            for e in scope.expressions
            if isinstance(e, exp.Star)
            or (isinstance(e, exp.Column) and isinstance(e.this, exp.Star))
        ]
        sources = self.sources(scope)
        if not stars or len(sources) != 1:
            return None
        return self._trace(scope, exp.column(column.name), depth + 1)

    # -- what the SQL filters and branches on -------------------------------------

    def _collect_usage(self, select: Any) -> None:
        from sqlglot import expressions as exp

        for clause in ("where", "having", "qualify"):
            node = select.args.get(clause)
            if node is None:
                continue
            for column in node.find_all(exp.Column):
                self._use(select, column, clause)
                if column.name.lower() not in self.reading.filtered:
                    self.reading.filtered.append(column.name.lower())
            for conjunct in _conjuncts(node.this):
                self._fragment(select, conjunct, clause)
        # A column compared to literals inside a join's ON decides which joined
        # rows count, the way a WHERE does for the driving ones, and it is where a
        # filter has to live under a LEFT JOIN that must keep every parent. The
        # key equalities beside it compare two columns and are not usages.
        for join in select.args.get("joins") or []:
            on = join.args.get("on")
            if on is None:
                continue
            for conjunct in _conjuncts(on):
                if _compared_literals(conjunct) is None:
                    continue
                for column in conjunct.find_all(exp.Column):
                    self._use(select, column, "join")
                self._fragment(select, conjunct, "join")
        for case in select.find_all(exp.Case):
            for branch in case.args.get("ifs") or []:
                for column in branch.this.find_all(exp.Column):
                    self._use(select, column, "case")
                if case.find_ancestor(exp.Select) is select:
                    self._fragment(select, branch.this, "case")
        for aggregate in select.find_all(exp.AggFunc):
            if aggregate.find_ancestor(exp.Select) is not select:
                continue
            self._fragment(select, aggregate, "aggregation")

    def _use(self, select: Any, column: Any, clause: str) -> None:
        if column.find_ancestor(type(select)) is not select:
            return
        origin = self.origin(select, column)
        if origin is None:
            return
        self.reading.used.setdefault(
            (origin.relation, origin.column, origin.is_ref), set()
        ).add(clause)

    def _fragment(self, select: Any, node: Any, clause: str) -> None:
        """Record ``node`` as one usage of each upstream column it resolves to."""

        from sqlglot import expressions as exp

        columns = list(node.find_all(exp.Column))
        origins: list[_Origin | None] = []
        for column in columns:
            in_scope = column.find_ancestor(exp.Select) is select
            star = isinstance(column.this, exp.Star)
            origin = self.origin(select, column) if in_scope and not star else None
            if origin is None and in_scope and not star:
                self.reading.untraced.add(column.name.lower())
            origins.append(origin)
        if not any(origins):
            return

        # The copy walks in the same order as the original, which is how each
        # copied column finds its origin; the model's own tree is not touched.
        rendered = node.copy()
        copies = list(rendered.find_all(exp.Column))
        for copied, origin in zip(copies, origins, strict=True):
            if isinstance(copied.this, exp.Star):
                continue
            name = origin.column if origin is not None else copied.name
            replacement = exp.column(name.lower())
            if copied is rendered:
                rendered = replacement
            else:
                copied.replace(replacement)
        expression = self.shape.text(rendered)

        literals = _compared_literals(node)
        seen: set[tuple[str, str]] = set()
        for column, origin in zip(columns, origins, strict=True):
            if origin is None:
                continue
            key = (origin.relation, origin.column.lower())
            if key in seen:
                continue
            seen.add(key)
            self.reading.usages.append(
                Usage(
                    relation=origin.relation,
                    column=origin.column,
                    clause=clause,
                    expression=expression,
                    literals=(
                        literals[1] if literals and literals[0] is column else None
                    ),
                    is_ref=origin.is_ref,
                )
            )


# How a value travels from an upstream column into an output (#1100), ranked so
# the strongest step on the path decides: a `count` over a hash is a count, and
# a hash over a cast is a hash.
_VALUE_KINDS = ("pass_through", "preserved", "unresolved", "measured")
_VALUE_RANK = {kind: rank for rank, kind in enumerate(_VALUE_KINDS)}


def _value_layer(node: Any) -> str:
    """How one expression node treats the values of what it reads."""

    from sqlglot import expressions as exp

    from ..guards.query_firewall import measures

    if isinstance(node, exp.Func) and measures(node):
        return "measured"
    if isinstance(node, _preserving_types()):
        return "preserved"
    return "unresolved"


def _value_children(node: Any, layer: str) -> list[Any]:
    """The child expressions whose values flow into ``node``'s value.

    A preserving function passes its value-bearing arguments through (a cast's
    operand, every argument of ``coalesce``, ``lag``'s first); a type or a
    literal carries nothing. Any other node reads every column beneath it.
    """

    from sqlglot import expressions as exp

    if layer == "preserved":
        if isinstance(node, (exp.Lag, exp.Lead)):
            # The value, and the default a missing neighbour falls back to;
            # never the offset, which is a count of rows.
            default = node.args.get("default")
            return [node.this] + ([default] if default is not None else [])
        if isinstance(node, (exp.Cast, exp.TryCast)):
            return [node.this]
        children = [node.this] if node.this is not None else []
        children.extend(node.expressions or [])
        return [c for c in children if isinstance(c, exp.Expression)]
    return [c for c in node.iter_expressions() if not isinstance(c, exp.DataType)]


def _preserving_types() -> tuple[type, ...]:
    """Functions whose result is one of their arguments' values, or that value
    re-typed, re-cased or trimmed: what reaches the output is still the input's
    value, so a stamp on the input belongs on the output too (#1100)."""

    from sqlglot import expressions as exp

    names = (
        "Cast",
        "TryCast",
        "Lower",
        "Upper",
        "Trim",
        "Coalesce",
        "Min",
        "Max",
        "AnyValue",
        "First",
        "Last",
        "FirstValue",
        "LastValue",
        "Lag",
        "Lead",
    )
    return tuple(getattr(exp, name) for name in names if hasattr(exp, name))


def _conjuncts(node: Any) -> list[Any]:
    """The top-level ``AND`` terms of a predicate, parentheses unwrapped."""

    from sqlglot import expressions as exp

    stack, out = [node], []
    while stack:
        current = stack.pop()
        if isinstance(current, exp.And):
            stack.extend((current.expression, current.this))
        elif isinstance(current, exp.Paren):
            stack.append(current.this)
        else:
            out.append(current)
    return out


def _compared_literals(node: Any) -> tuple[Any, list[str | Decimal]] | None:
    """``(column, literals)`` when ``node`` compares a bare column to literals.

    ``=``, ``<>``, ``IN`` and their negations only. A column wrapped in a
    function, a comparison against another column or a subquery, and a NULL
    test are not a value the domain could contain, so they return None.
    """

    from sqlglot import expressions as exp

    while isinstance(node, (exp.Not, exp.Paren)):
        node = node.this
    if isinstance(node, (exp.EQ, exp.NEQ)):
        sides = (node.this, node.expression)
        for column, other in (sides, sides[::-1]):
            if isinstance(column, exp.Column) and not isinstance(column.this, exp.Star):
                value = _literal(other)
                return (column, [value]) if value is not None else None
        return None
    if isinstance(node, exp.In) and isinstance(node.this, exp.Column):
        if node.args.get("query") is not None or not node.expressions:
            return None
        values = [_literal(item) for item in node.expressions]
        if any(value is None for value in values):
            return None
        return node.this, values  # type: ignore[return-value]
    return None


def _literal(node: Any) -> str | Decimal | None:
    from decimal import InvalidOperation

    from sqlglot import expressions as exp

    if isinstance(node, exp.Neg) and isinstance(node.this, exp.Literal):
        value = _literal(node.this)
        return -value if isinstance(value, Decimal) else None
    if not isinstance(node, exp.Literal):
        return None
    if node.is_string:
        return str(node.this)
    try:
        return Decimal(str(node.this))
    except InvalidOperation:
        return None


# --- cache reads --------------------------------------------------------------------


_SQL_CONFIG_ALIAS = re.compile(
    r"""\{\{[\s\S]*?\bconfig\s*\([\s\S]*?\balias\s*=\s*(['\"])([^'\"]+)\1""",
    re.IGNORECASE,
)


def _literal_model_aliases(
    files: Mapping[str, str], model_paths: list[str]
) -> dict[str, str]:
    """Map a lowercased relation alias to the model stem that declares it.

    Only literal aliases are resolved: ``config(alias='…')`` in SQL, and
    ``config: alias:`` on a model's YAML entry. A Jinja expression, a
    ``generate_alias_name`` macro, or a non-literal ``+alias`` cannot be
    known from the repository alone and is left out so the draft never
    invents a parent.
    """

    roots = [PurePosixPath(p) for p in model_paths]
    out: dict[str, str] = {}
    for path, content in files.items():
        candidate = PurePosixPath(path)
        if candidate.suffix == ".sql" and any(r in candidate.parents for r in roots):
            match = _SQL_CONFIG_ALIAS.search(content)
            if match:
                out[match.group(2).lower()] = candidate.stem
            continue
        if not path.endswith((".yml", ".yaml")) or path.endswith("dbt_project.yml"):
            continue
        try:
            data = yaml.safe_load(content) or {}
        except yaml.YAMLError:
            continue
        if not isinstance(data, dict):
            continue
        for entry in data.get("models") or []:
            if not isinstance(entry, dict):
                continue
            name = entry.get("name")
            config = entry.get("config") or {}
            alias = config.get("alias") if isinstance(config, dict) else None
            if (
                isinstance(name, str)
                and isinstance(alias, str)
                and alias
                and "{{" not in alias
            ):
                out[alias.lower()] = name
    return out


def _alias_of_model(
    files: Mapping[str, str], model_paths: list[str], model: str
) -> str | None:
    """The literal alias a model declares, or ``None`` when it has none."""

    wanted = model.lower()
    for alias, stem in _literal_model_aliases(files, model_paths).items():
        if stem.lower() == wanted:
            return alias
    return None


def _matches_manifest_relation(candidate: str, relation: str) -> bool:
    """Whether a cached dataset identifier matches a manifest relation name.

    Handles exact match or matching schema.table suffix / prefix when catalog
    qualification differs.
    """
    c = candidate.lower()
    r = relation.lower()
    return c == r or c.endswith(f".{r}") or r.endswith(f".{c}")


def _manifest_model_relations(
    manifest: Mapping[str, Any] | None,
) -> dict[str, str]:
    """Map lowercased model, seed, or snapshot names and aliases to their
    stripped relation_name from the compiled manifest (#989).

    Model names take precedence over physical aliases, and colliding entries
    for the same name or alias across multiple nodes are omitted as ambiguous.
    """
    if not manifest or not isinstance(manifest, Mapping):
        return {}
    nodes = manifest.get("nodes")
    if not isinstance(nodes, Mapping):
        return {}
    name_to_rels: dict[str, set[str]] = {}
    alias_to_rels: dict[str, set[str]] = {}
    for node in nodes.values():
        if not isinstance(node, Mapping):
            continue
        rel = node.get("relation_name")
        if not isinstance(rel, str) or not rel:
            continue
        stripped = strip_relation_quoting(rel)
        name = node.get("name")
        if isinstance(name, str) and name:
            name_to_rels.setdefault(name.lower(), set()).add(stripped)
        alias = node.get("alias")
        if isinstance(alias, str) and alias:
            alias_to_rels.setdefault(alias.lower(), set()).add(stripped)

    out: dict[str, str] = {}
    for name, rels in name_to_rels.items():
        if len(rels) == 1:
            out[name] = next(iter(rels))
    for alias, rels in alias_to_rels.items():
        if alias not in out and alias not in name_to_rels and len(rels) == 1:
            out[alias] = next(iter(rels))
    return out


def _dataset_for_model(
    cache: DexCache | None,
    name: str,
    files: Mapping[str, str],
    model_paths: list[str],
    manifest: Mapping[str, Any] | None = None,
) -> Dataset | None:
    """Cache dataset for a model name, falling back to its literal alias."""

    found = dataset_for(cache, name, manifest=manifest)
    if found is not None:
        return found
    alias = _alias_of_model(files, model_paths, name)
    if alias is None:
        return None
    return dataset_for(cache, alias, manifest=manifest)


def dataset_for(
    cache: DexCache | None,
    name: str,
    manifest: Mapping[str, Any] | None = None,
) -> Dataset | None:
    """The cache's one dataset ``name`` resolves to, or None (absent or ambiguous)."""

    if cache is None:
        return None
    matches = match_identifier(name, [d.identifier for d in cache.datasets])
    if len(matches) == 1:
        return next(d for d in cache.datasets if d.identifier == matches[0])
    if len(matches) > 1 and manifest:
        relations = _manifest_model_relations(manifest)
        target_rel = relations.get(name.lower())
        if target_rel:
            matched = [m for m in matches if _matches_manifest_relation(m, target_rel)]
            if len(matched) == 1:
                return next(d for d in cache.datasets if d.identifier == matched[0])
    return None


def proven_keys(dataset: Dataset) -> list[list[str]]:
    """Keys a profile *proved*: exact single-column uniqueness, or a composite
    an exact combination probe found unique. An approximate count is a signal,
    not a proof, and is not carried."""

    singles = [
        [column.name]
        for column in dataset.columns
        if column.is_unique
        and column.distinct_count_exact
        and column.null_fraction in (0.0, None)
    ]
    return singles + [list(key) for key in dataset.composite_keys]


def _column(dataset: Dataset | None, name: str) -> ColumnProfile | None:
    if dataset is None:
        return None
    return next((c for c in dataset.columns if c.name.lower() == name.lower()), None)


def _is_plan_created_or_edited(
    files: Mapping[str, str],
    prior: Mapping[str, str] | None,
    model_paths: list[str],
    relation: str,
) -> bool:
    """whether ``relation`` is created or edited by the current plan."""

    if prior is None:
        return False
    current_path = model_sql_path(files, model_paths, relation)
    if current_path is None:
        return False
    prior_path = model_sql_path(prior, model_paths, relation)
    if prior_path is None:
        return True
    return prior.get(prior_path) != files.get(current_path)


_MACRO_GENERATE_SCHEMA_NAME = re.compile(r"\{%-?\s*macro\s+generate_schema_name\b")


def _has_custom_generate_schema_name(files: Mapping[str, str]) -> bool:
    """whether the project overrides dbt's default ``generate_schema_name``."""

    return any(
        bool(_MACRO_GENERATE_SCHEMA_NAME.search(content))
        for path, content in files.items()
        if path.endswith(".sql")
    )


# --- assembling the draft -------------------------------------------------------------


def _drafted(
    reading: _Reading,
    cache: DexCache | None,
    files: Mapping[str, str],
    model_paths: list[str],
    *,
    domain_cap: int,
    cumulative: Mapping[str, set[str]],
    cache_note: str | None,
    model: str | None = None,
    dev_namespace: str | None = None,
    packaged: Callable[[str], str | None] | None = None,
    manifest: Mapping[str, Any] | None = None,
    package_target: Callable[[str], Any] | None = None,
    prior: Mapping[str, str] | None = None,
) -> dict[str, Any]:
    drafted: dict[str, Any] = {}
    if reading.grain:
        drafted["grain"] = {"value": reading.grain, "evidence": reading.grain_evidence}
    elif reading.grain_withheld and reading.produced is not None:
        drafted["grain"] = {"value": None, "withheld": reading.grain_withheld}

    columns: dict[str, Any] = {}
    candidates = (
        reading.produced if reading.produced is not None else list(reading.origins)
    )
    for name in candidates:
        facts = _column_facts(
            name,
            reading.origins.get(name),
            reading,
            cache,
            files,
            model_paths,
            cumulative=cumulative,
            model=model,
            packaged=packaged,
            manifest=manifest,
        )
        if facts:
            columns[name] = facts
    if columns:
        drafted["columns"] = columns

    domain_clauses: dict[tuple[str, str], tuple[set[str], bool]] = {}
    for (relation, column, is_ref), clauses in reading.used.items():
        key = (relation, column)
        if key not in domain_clauses:
            domain_clauses[key] = (set(clauses), is_ref)
        else:
            existing_clauses, existing_ref = domain_clauses[key]
            existing_clauses.update(clauses)
            domain_clauses[key] = (existing_clauses, existing_ref or is_ref)

    domains = []
    for (relation, column), (clauses, is_ref) in sorted(domain_clauses.items()):
        effective_manifest = manifest if is_ref else None
        entry = _domain(
            relation,
            column,
            clauses,
            cache,
            domain_cap,
            manifest=effective_manifest,
        )
        if entry is not None:
            domains.append(entry)
    if domains:
        drafted["domains"] = domains

    inputs = []
    input_origins = reading.input_origins or [(r, True) for r in reading.relations]
    for relation, is_ref in input_origins:
        effective_manifest = manifest if is_ref else None
        dataset = _dataset_for_model(
            cache,
            relation,
            files,
            model_paths,
            manifest=effective_manifest,
        )
        entry: dict[str, Any] = {"relation": relation}
        if dataset is not None and dataset.columns:
            entry["profiled"] = True
            entry["identifier"] = dataset.identifier
            if is_ref and cache is not None and manifest:
                ambiguous = match_identifier(
                    relation, [d.identifier for d in cache.datasets]
                )
                if len(ambiguous) > 1:
                    target_name = (
                        (manifest.get("metadata") or {}).get("target_name")
                        if isinstance(manifest, Mapping)
                        else None
                    ) or "dev"
                    entry["evidence"] = (
                        f"resolved through the compiled manifest's relation for "
                        f"target `{target_name}`"
                    )
        else:
            entry["profiled"] = False
            ambiguous = (
                match_identifier(relation, [d.identifier for d in cache.datasets])
                if cache is not None
                else []
            )
            if len(ambiguous) > 1:
                # Profiling again cannot help: every candidate is profiled
                # already, and a bare name matches all of them (#893).
                entry["reason"] = (
                    f"it matches {len(ambiguous)} relations in the cache "
                    f"({', '.join(ambiguous)}), and a ref() is read by name, so "
                    "no profile run can settle which one it means"
                )
            elif _is_plan_created_or_edited(files, prior, model_paths, relation):
                built = _alias_of_model(files, model_paths, relation) or relation
                if dev_namespace is not None:
                    build_cmd = "transform build --target dev"
                    target_cmd = f"explore profile {dev_namespace}.{built} --target dev"
                else:
                    build_cmd = "transform build"
                    target_cmd = f"explore profile {built}"
                entry["reason"] = (
                    f"it is built by this plan; run `{build_cmd}`, then `{target_cmd}`"
                )
            elif (
                dev_namespace is not None
                and model_sql_path(files, model_paths, relation) is not None
            ):
                # A project model's dev build is outside the allowlist, so only
                # a read of the dev namespace finds it; qualified, so a prod
                # copy the allowlist does reach cannot make it ambiguous.
                built = _alias_of_model(files, model_paths, relation) or relation
                entry["reason"] = cache_note or (
                    "the cache has not profiled it, and its dev build in "
                    f"{dev_namespace} is outside the source allowlist"
                )
                entry["command"] = (
                    f"explore profile {dev_namespace}.{built} --target dev"
                )
            elif dev_namespace is not None and (
                (packaged is not None and packaged(relation) is not None)
                or (package_target is not None and package_target(relation) is not None)
            ):
                # an installed package model or seed. under dbt's default
                # generate_schema_name, a custom schema is appended to the dev
                # target's schema (<target.schema>_<custom>). when the project
                # overrides generate_schema_name, the effective dev namespace
                # cannot be safely determined, so withhold the command.
                target = (
                    package_target(relation) if package_target is not None else None
                )
                custom = getattr(target, "schema", None) if target is not None else None
                if custom:
                    if _has_custom_generate_schema_name(files):
                        entry["reason"] = cache_note or (
                            "the cache has not profiled it, and the project overrides "
                            "generate_schema_name so its dev namespace cannot be "
                            "determined"
                        )
                    else:
                        parts = dev_namespace.split(".")
                        derived = ".".join([*parts[:-1], f"{parts[-1]}_{custom}"])
                        entry["reason"] = cache_note or (
                            "the cache has not profiled it, and its dev build in "
                            f"{derived} is outside the source allowlist"
                        )
                        entry["command"] = (
                            f"explore profile {derived}.{relation} --target dev"
                        )
                else:
                    derived = dev_namespace
                    entry["reason"] = cache_note or (
                        "the cache has not profiled it, and its dev build in "
                        f"{derived} is outside the source allowlist"
                    )
                    entry["command"] = (
                        f"explore profile {derived}.{relation} --target dev"
                    )
            else:
                entry["reason"] = cache_note or "the cache has not profiled it"
                entry["command"] = f"explore profile {relation}"
        inputs.append(entry)
    if inputs:
        drafted["inputs"] = inputs
    if reading.incomplete:
        drafted["incomplete"] = list(dict.fromkeys(reading.incomplete))
    return drafted


def _column_facts(
    name: str,
    origin: _Origin | None,
    reading: _Reading,
    cache: DexCache | None,
    files: Mapping[str, str],
    model_paths: list[str],
    *,
    cumulative: Mapping[str, set[str]],
    model: str | None = None,
    packaged: Callable[[str], str | None] | None = None,
    manifest: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    facts: dict[str, Any] = {}
    if origin is not None:
        dataset = _dataset_for_model(
            cache,
            origin.relation,
            files,
            model_paths,
            manifest=manifest if origin.is_ref else None,
        )
        profile = _column(dataset, origin.column)
        source: str | None = f"{origin.relation}.{origin.column}"
        facts["from"] = source
    else:
        dataset = None
        profile = None
        source = None

    if reading.grain == [name]:
        facts["role"] = {
            "value": "key",
            "evidence": f"the model's drafted grain: {reading.grain_evidence}",
        }
    elif origin is not None and dataset is not None and cache is not None:
        reference = _verified_reference(
            cache,
            dataset,
            origin.column,
            files,
            model_paths,
            model=model,
            packaged=packaged,
        )
        if model is not None and not _reachable(
            reference, files, model_paths, packaged
        ):
            # A staging model's column comes from a raw table, whose joins on a
            # warehouse reach only other raw tables (#892). Once the model is
            # built, its own relation's joins reach the models beside it.
            built = _dataset_for_model(
                cache, model, files, model_paths, manifest=manifest
            )
            if built is not None and built is not dataset:
                own = _verified_reference(
                    cache,
                    built,
                    name,
                    files,
                    model_paths,
                    model=model,
                    packaged=packaged,
                )
                if _reachable(own, files, model_paths, packaged):
                    reference = own
        if reference is not None and reference[0] is not None:
            facts["role"] = {"value": "foreign_key", "evidence": reference[1]}
            facts["references"] = {"value": reference[0], "evidence": reference[1]}
        elif reference is not None:
            facts["references"] = {"value": None, "withheld": reference[1]}

    if origin is not None and profile is not None and source is not None:
        if profile.pii is not None:
            facts["pii"] = {
                "value": {
                    "category": profile.pii.category.value,
                    "confidence": profile.pii.confidence,
                },
                "evidence": f"flagged on {source} by the profile",
            }

        if origin.outer_join is not None:
            facts["nullable"] = {
                "value": True,
                "evidence": (
                    f"it comes from the outer side of the {origin.outer_join}; a row "
                    "with no match carries NULL here"
                ),
            }
        elif profile.null_fraction == 0.0:
            facts["nullable"] = {
                "value": False,
                "evidence": (
                    f"{source} held no NULL when profiled, and no outer join sits "
                    "between it and this column"
                ),
            }
        elif profile.null_fraction is not None:
            facts["nullable"] = {
                "value": True,
                "evidence": (
                    f"{source} was {profile.null_fraction:.1%} NULL when profiled"
                ),
            }

        if dataset is not None and origin.column.lower() in {
            c.lower() for c in cumulative.get(dataset.identifier, set())
        }:
            facts["additivity"] = {
                "value": "semi_additive",
                "evidence": (
                    f"the cumulative check found {source} never decreasing within an "
                    "entity over time; summing it across rows multiplies the true value"
                ),
            }

        unit = _unit_shape(name, profile)
        if unit is not None:
            facts["unit"] = {
                "value": unit[0],
                "evidence": (
                    f"{unit[1]} in {source}; a hypothesis about the unit, not a "
                    "certified one"
                ),
            }

    if "additivity" not in facts:
        computed = _computed_additivity(reading.expressions.get(name))
        if computed is not None:
            facts["additivity"] = computed

    return facts


def _is_running_frame(spec: Any) -> bool:
    """Whether a window frame forms a running total."""
    if spec is None:
        return True
    kind = str(spec.args.get("kind") or "").lower()
    if kind not in ("rows", "range"):
        return False
    start = str(spec.args.get("start") or "").upper()
    start_side = str(spec.args.get("start_side") or "").lower()
    if start != "UNBOUNDED" or start_side != "preceding":
        return False
    if spec.args.get("exclude") is not None:
        return False
    end = spec.args.get("end")
    end_str = str(end).upper() if end is not None else None
    end_side = spec.args.get("end_side")
    end_side_str = str(end_side).upper() if end_side is not None else None
    if end_str not in (None, "CURRENT ROW"):
        return False
    return end_side_str in (None, "CURRENT ROW")


def _computed_additivity(expression: Any) -> dict[str, str] | None:
    """Semi-additive fact when ``expression`` is a running sum/count window."""
    if expression is None:
        return None
    from sqlglot import expressions as exp

    node = expression.this if isinstance(expression, exp.Alias) else expression
    while isinstance(node, exp.Paren):
        node = node.this
    if not isinstance(node, exp.Window):
        return None

    func = node.this
    while isinstance(func, exp.Paren):
        func = func.this
    if isinstance(func, exp.Sum) or (
        isinstance(func, exp.Anonymous) and func.name.lower() == "sum"
    ):
        agg_name = "sum"
    elif isinstance(func, exp.Count) or (
        isinstance(func, exp.Anonymous) and func.name.lower() == "count"
    ):
        agg_name = "count"
    else:
        return None

    order = node.args.get("order")
    if order is None or not order.expressions:
        return None

    spec = node.args.get("spec")
    if not _is_running_frame(spec):
        return None

    partitions = [
        p.name if isinstance(p, exp.Column) else p.sql().lower()
        for p in (node.args.get("partition_by") or [])
    ]
    orders = [
        (o.this.name if isinstance(o.this, exp.Column) else o.this.sql().lower())
        if isinstance(o, exp.Ordered)
        else (o.name if isinstance(o, exp.Column) else o.sql().lower())
        for o in order.expressions
    ]
    part_str = ", ".join(partitions)
    ord_str = ", ".join(orders)
    if partitions:
        window_desc = f"over {part_str} ordered by {ord_str}"
    else:
        window_desc = f"ordered by {ord_str}"
    evidence = f"a running {agg_name} {window_desc}"
    return {"value": "semi_additive", "evidence": evidence}


def _verified_reference(
    cache: DexCache,
    dataset: Dataset,
    column: str,
    files: Mapping[str, str],
    model_paths: list[str],
    *,
    model: str | None = None,
    packaged: Callable[[str], str | None] | None = None,
) -> tuple[str | None, str] | None:
    """The reference a verified join supports: ``(target, evidence)``, or
    ``(None, why)`` for a join that was measured and did not hold.

    ``verified`` means *measured*, not clean: the probe also records a join
    whose values mostly miss. A declared ``references`` renders a dbt
    ``relationships`` test, which fails on a single orphan, so only a join
    measured with none is drafted as one.

    A column usually joins to several relations once a project is built: the raw
    table, the staging model over it, and the dimension downstream. Every one is
    weighed rather than whichever the cache lists first. A parent whose column is
    measured not unique is no key to reference, and the model itself is no
    parent. Of the clean joins left, a model of this project comes first (a
    ``references`` names something ``ref()`` can reach), then a seed or snapshot,
    then a model, seed or snapshot of an installed package (``packaged`` names
    its package, #1155), then the model nearest this one in the project tree,
    so a mart references the dimension beside it and a staging model the
    staging model beside it.
    """

    candidates = [
        edge
        for edge in cache.relationships
        if edge.verified
        and edge.from_dataset == dataset.identifier
        and len(edge.from_columns) == 1
        and edge.from_columns[0].lower() == column.lower()
    ]
    if not candidates:
        return None
    here = model_sql_path(files, model_paths, model) if model else None

    def joined(edge: Relationship) -> str:
        return (
            f"the join {dataset.identifier}.{column} -> {edge.to_dataset}."
            f"{edge.to_columns[0]}"
        )

    def rank(edge: Relationship) -> tuple[int, int, str]:
        parent = _project_name(files, model_paths, edge.to_dataset)
        path = model_sql_path(files, model_paths, parent)
        if path is not None:
            kind = 0
        elif _is_seed_or_snapshot(files, model_paths, parent):
            kind = 1
        elif packaged is not None and packaged(parent) is not None:
            kind = 2
        else:
            kind = 3
        shared = 0
        if path is not None and here is not None:
            for a, b in zip(
                PurePosixPath(here).parent.parts,
                PurePosixPath(path).parent.parts,
                strict=False,
            ):
                if a != b:
                    break
                shared += 1
        return (kind, -shared, parent.lower())

    clean: list[Relationship] = []
    held: list[str] = []
    for edge in candidates:
        parent = edge.to_dataset.rsplit(".", 1)[-1]
        if model is not None and parent.lower() == model.lower():
            continue
        target = next(
            (d for d in cache.datasets if d.identifier == edge.to_dataset), None
        )
        target_column = _column(target, edge.to_columns[0])
        if target_column is not None and target_column.is_unique is False:
            held.append(
                f"{joined(edge)} was verified, but {edge.to_columns[0]} is not "
                f"unique in {edge.to_dataset}, so it is no key to reference"
            )
        elif edge.orphan_fraction is None:
            held.append(
                f"{joined(edge)} was probed with no non-NULL value to match, so it "
                "proves nothing"
            )
        elif edge.orphan_fraction > 0:
            held.append(
                f"{joined(edge)} was verified with {edge.orphan_fraction:.1%} of its "
                "values unmatched; a relationships test on it would fail"
            )
        else:
            clean.append(edge)
    if not clean:
        return (None, held[0]) if held else None

    edge = min(clean, key=rank)
    parent = _project_name(files, model_paths, edge.to_dataset)
    parent_column = edge.to_columns[0]
    if parent != edge.to_dataset.rsplit(".", 1)[-1] and parent_column.isupper():
        # A warehouse that folds unquoted names to upper case reports the
        # project's own lower-case model and column in capitals.
        parent_column = parent_column.lower()
    target = f"{parent}.{parent_column}"
    evidence = f"{joined(edge)} was verified, no orphans"
    package = packaged(parent) if packaged is not None else None
    if package is not None and model_sql_path(files, model_paths, parent) is None:
        evidence += f"; {parent} is defined by the installed package {package}"
    elif model_sql_path(files, model_paths, parent) is None:
        evidence += (
            f"; {parent} is not a model of this project, so declare `references` "
            "only once one stands for it"
        )
    if len(clean) > 1:
        others = sorted(
            {e.to_dataset.rsplit(".", 1)[-1] for e in clean if e is not edge}
        )
        evidence += f" (also clean: {', '.join(others)})"
    return target, evidence


def _reachable(
    reference: tuple[str | None, str] | None,
    files: Mapping[str, str],
    model_paths: list[str],
    packaged: Callable[[str], str | None] | None = None,
) -> bool:
    """Whether a drafted reference names something ``ref()`` reaches: a model,
    seed or snapshot of this project or of an installed package, rather than a
    raw table."""

    if reference is None or reference[0] is None:
        return False
    parent = reference[0].rsplit(".", 1)[0]
    return (
        model_sql_path(files, model_paths, parent) is not None
        or _is_seed_or_snapshot(files, model_paths, parent)
        or (packaged is not None and packaged(parent) is not None)
    )


def _project_name(
    files: Mapping[str, str], model_paths: list[str], identifier: str
) -> str:
    """The relation ``identifier`` names, spelled as the project spells it.

    Snowflake reports ``STG_CUSTOMERS`` for the model a project writes as
    ``stg_customers.sql``; a comparison by exact case would miss every model on
    a warehouse that folds unquoted names to upper case.
    """

    name = identifier.rsplit(".", 1)[-1]
    roots = [PurePosixPath(p) for p in model_paths]
    for path in files:
        candidate = PurePosixPath(path)
        if candidate.suffix not in (".sql", ".csv"):
            continue
        if candidate.stem.lower() != name.lower():
            continue
        if candidate.suffix == ".csv" or any(r in candidate.parents for r in roots):
            return candidate.stem
    aliases = _literal_model_aliases(files, model_paths)
    if name.lower() in aliases:
        return aliases[name.lower()]
    return name


def _is_seed_or_snapshot(
    files: Mapping[str, str], model_paths: list[str], name: str
) -> bool:
    """A seed (``<name>.csv``) or a snapshot block named ``name`` outside the
    model paths, read from the files alone."""

    roots = [PurePosixPath(p) for p in model_paths]
    for path, content in files.items():
        candidate = PurePosixPath(path)
        if any(root in candidate.parents for root in roots):
            continue
        if candidate.suffix == ".csv" and candidate.stem == name:
            return True
        if candidate.suffix == ".sql" and re.search(
            rf"{{%-?\s*snapshot\s+{re.escape(name)}\s*-?%}}", content
        ):
            return True
    return False


def _unit_shape(name: str, profile: ColumnProfile) -> tuple[str, str] | None:
    bounds = []
    for value in (profile.min_value, profile.max_value):
        if isinstance(value, bool) or not isinstance(value, (int, float, Decimal)):
            return None
        bounds.append(float(value))
    low, high = bounds
    lowered = name.lower()
    if any(hint in lowered for hint in _PERCENT_HINTS) and low >= 0 and high <= 100:
        return (
            "percent",
            "it is named like a percentage and every profiled value lies between "
            "0 and 100",
        )
    integer = any(t in profile.data_type.lower() for t in _INTEGER_TYPES)
    if not integer and low >= 0 and high <= 1:
        return "fraction", "every profiled value lies between 0 and 1"
    return None


def _domain(
    relation: str,
    column: str,
    clauses: set[str],
    cache: DexCache | None,
    cap: int,
    manifest: Mapping[str, Any] | None = None,
) -> dict[str, Any] | None:
    dataset = dataset_for(cache, relation, manifest=manifest)
    profile = _column(dataset, column)
    if profile is None:
        return None
    entry: dict[str, Any] = {
        "column": f"{relation}.{column}",
        "used_in": sorted(clauses),
    }
    if profile.pii is not None:
        # The same rule `explore semantic values` applies: a flagged column's
        # values are never drafted, at any confidence.
        entry["values"] = None
        entry["withheld"] = (
            f"flagged as {profile.pii.category.value}; a PII column's domain is never "
            "drafted (clear a reviewed column with pii_overrides in .dex/config.yml)"
        )
        return entry
    domain = profile.value_domain
    if domain is None:
        entry["values"] = None
        entry["withheld"] = (
            "the profile recorded no value domain for it (too many distinct values, "
            "or a profile that kept none)"
        )
        return entry
    values = [item.value for item in domain.values]
    entry["values"] = values[:cap]
    entry["elided"] = domain.elided + max(0, len(values) - cap)
    entry["complete"] = entry["elided"] == 0
    return entry


# --- precedent and literals ---------------------------------------------------------


def _precedent(
    model: str,
    reading: _Reading,
    files: Mapping[str, str],
    model_paths: list[str],
    cache: DexCache | None,
    index: ReferenceIndex,
    dialect: str,
    vars: Mapping[str, Any] | None,
) -> list[dict[str, Any]]:
    """What the project's other models do with each column this one uses."""

    from .precedent import usage_of

    own: dict[tuple[str, str], list[dict[str, str]]] = {}
    for usage in reading.usages:
        entry = {"usage": usage.clause, "expression": usage.expression}
        uses = own.setdefault((usage.relation, usage.column.lower()), [])
        if entry not in uses:
            uses.append(entry)
    found = usage_of(
        [(relation, column) for relation, column in own],
        files,
        model_paths,
        cache,
        dialect=dialect,
        vars=vars,
        index=index,
        exclude=model,
    )
    out = []
    for key in sorted(own):
        answer = found[key]
        out.append({"column": answer.pop("column"), "this_model": own[key], **answer})
    return out


def _literal_warnings(
    model: str,
    reading: _Reading,
    cache: DexCache | None,
    manifest: Mapping[str, Any] | None = None,
) -> list[str]:
    """A compared literal the column's complete, exact domain never holds.

    Silent unless the domain can prove absence: profiled, no PII flag at any
    confidence (the rule the drafted domain already follows, and stricter than
    the firewall's threshold), and nothing elided. The profiler builds a domain
    from an exact distinct count over the whole relation, so ``elided == 0`` is
    the complete domain as of that profile. A warning, never a refusal: a filter
    on a value that does not exist yet is sometimes the intent.
    """

    out: list[str] = []
    seen: set[tuple[str, str, str]] = set()
    for usage in reading.usages:
        if not usage.literals:
            continue
        profile = _column(
            dataset_for(
                cache, usage.relation, manifest=manifest if usage.is_ref else None
            ),
            usage.column,
        )
        if profile is None or profile.pii is not None:
            continue
        domain = profile.value_domain
        if domain is None or domain.elided or not domain.values:
            continue
        values = [item.value for item in domain.values]
        source = f"{usage.relation}.{usage.column}"
        for literal in usage.literals:
            key = (usage.relation, usage.column.lower(), repr(literal))
            if key in seen:
                continue
            seen.add(key)
            present = _held(literal, values)
            if present is None or present:
                continue
            shown = f"'{literal}'" if isinstance(literal, str) else str(literal)
            message = (
                f"'{model}' compares {source} to {shown}, which none of its "
                f"{len(values)} profiled values is"
            )
            close = _closest(literal, values)
            if close:
                message += (
                    "; "
                    + ", ".join(f"'{value}'" for value in close)
                    + " matches it ignoring case and whitespace"
                )
            else:
                message += (
                    "; check the literal, or keep it if the value is expected to "
                    "appear later"
                )
            out.append(message)
    return out


def _held(literal: str | Decimal, values: list[Any]) -> bool | None:
    """Whether ``values`` holds ``literal``, or None when the types differ and
    the comparison would prove nothing (a string literal against a number
    column is cast by the warehouse, not by dex)."""

    if isinstance(literal, str):
        strings = [v for v in values if isinstance(v, str)]
        if len(strings) != len(values):
            return None
        return literal in strings
    numbers = []
    for value in values:
        if isinstance(value, bool) or not isinstance(value, (int, float, Decimal)):
            return None
        numbers.append(Decimal(str(value)))
    return literal in numbers


def _closest(literal: str | Decimal, values: list[Any], limit: int = 3) -> list[str]:
    if not isinstance(literal, str):
        return []

    def fold(text: str) -> str:
        return " ".join(text.split()).casefold()

    wanted = fold(literal)
    return [v for v in values if isinstance(v, str) and fold(v) == wanted][:limit]


# --- what is missing ------------------------------------------------------------------


#: SQL that walks a snapshot's versions, rather than reading its current rows.
_VERSION_WALK = re.compile(
    r"\b(lag|lead|row_number|dbt_valid_from|dbt_updated_at)\b", re.IGNORECASE
)


def _reads_snapshot_history(sql: str, files: Mapping[str, str]) -> bool:
    """A model that refs a snapshot and walks its versions, read from the text.

    Only ever raises a warning, so the cost of a wrong answer is one sentence. A
    model that only takes the current row (`dbt_valid_to is null`) is not one.
    """

    if not _VERSION_WALK.search(sql):
        return False
    return any(
        snapshot_defined(files, name)
        for name in re.findall(r"ref\(\s*['\"]([^'\"]+)['\"]\s*\)", sql)
    )


def _missing(declared: dict[str, Any], reading: _Reading) -> list[str]:
    missing = [name for name in INTENT_FIELDS if not declared.get(name)]
    stated = {k.lower(): v for k, v in (declared.get("columns") or {}).items()}
    for column in reading.produced or []:
        entry = stated.get(column, {})
        if not entry.get("role"):
            missing.append(f"columns.{column}.role")
        elif entry["role"] == "measure":
            missing.extend(
                f"columns.{column}.{key}"
                for key in ("aggregation", "additivity", "unit")
                if not entry.get(key)
            )
    return missing


def _warnings(
    model: str,
    declared: dict[str, Any],
    drafted: dict[str, Any],
    reading: _Reading,
    missing: list[str],
    *,
    grain_judged: bool = False,
) -> list[str]:
    out = []
    for name in INTENT_FIELDS:
        if name not in missing:
            continue
        if name == "description":
            out.append(f"'{model}' declares no description of what one row is for")
        elif name == "grain":
            grain = drafted.get("grain") or {}
            if grain.get("value"):
                out.append(
                    f"'{model}' declares no grain; dex drafted "
                    f"[{', '.join(grain['value'])}] ({grain['evidence']}), confirm it "
                    "or declare another"
                )
            else:
                out.append(f"'{model}' declares no grain")
        elif name == "population":
            if reading.filtered:
                hint = ""
                filtering = {"where", "having", "qualify"}
                counted = [
                    f"{p['column']} ({p['readers']})"
                    for p in drafted.get("precedent", [])
                    if p["readers"]
                    and any(use["usage"] in filtering for use in p["this_model"])
                ]
                if counted:
                    hint = (
                        "; drafted.precedent shows how the project's other models "
                        f"treat {', '.join(counted)}"
                    )
                out.append(
                    f"'{model}' declares no population rule; its SQL filters on "
                    f"{', '.join(reading.filtered)}{hint}"
                )
            else:
                out.append(f"'{model}' declares no population rule (which rows are in)")
        elif name == "assumptions":
            out.append(
                f"'{model}' declares no assumptions, so no decision it rests on is "
                "recorded"
            )
    measure_fields: dict[str, set[str]] = {}
    for entry in missing:
        if entry.startswith("columns.") and not entry.endswith(".role"):
            _, column, field = entry.split(".", 2)
            measure_fields.setdefault(column, set()).add(field)
    groups: dict[tuple[str, ...], list[str]] = {}
    for column, fields in sorted(measure_fields.items()):
        absent = tuple(
            field for field in ("aggregation", "additivity", "unit") if field in fields
        )
        groups.setdefault(absent, []).append(column)
    for fields, columns in groups.items():
        plural = len(columns) > 1
        out.append(
            f"'{model}' declares {'measures' if plural else 'measure'} "
            f"{', '.join(columns)} without {'their' if plural else 'its'} "
            f"{', '.join(fields)}"
        )
    unprofiled = [
        i for i in drafted.get("inputs", []) if not i["profiled"] and i["relation"]
    ]
    if unprofiled:
        runnable = [i["command"] for i in unprofiled if i.get("command")]
        stuck = [i for i in unprofiled if not i.get("command")]
        out.append(
            f"'{model}' reads {', '.join(i['relation'] for i in unprofiled)}, "
            "which the cache has not profiled, so nothing was drafted from it"
            + ("; run " + ", ".join(f"`{c}`" for c in runnable) if runnable else "")
            + "".join(f"; {i['relation']}: {i['reason']}" for i in stuck)
        )
    elif reading.generated_sql:
        out.append(f"'{model}' is generated in SQL; nothing to draft from")
    # A contradiction already says the same thing about this edit, with the side
    # that looks stale, so the generic disagreement would only repeat it.
    if (grain_declared := declared.get("grain")) and not grain_judged:
        grain = (drafted.get("grain") or {}).get("value")
        # The declaration is accepted against every proven key, not only the one
        # the draft picked: the pick may pass over a proven key for its PII flag
        # (#1079), and the contradiction check already reads the declaration that
        # way, so warning here would send the two the opposite way.
        proven = (
            reading.proven_grains
            if reading.proven_grains is not None
            else ([grain] if grain else [])
        )
        if (
            grain
            and sorted(c.lower() for c in grain_declared) != sorted(grain)
            and not any(
                {c.lower() for c in key} == {c.lower() for c in grain_declared}
                for key in proven
            )
        ):
            out.append(_grain_disagreement(model, grain_declared, grain))
    return out


def _grain_disagreement(model: str, declared: list[str], drafted: list[str]) -> str:
    """Say how a declared grain and the drafted one differ.

    A declared grain narrower than the drafted one is often right: the SQL groups
    by a key and an attribute the key determines (``group by customer_id,
    country_code``), so the key alone is the grain. Calling one of them wrong
    there would push an agent to declare the wider, weaker grain, so the
    narrower case names the condition under which it holds instead.
    """

    shown, draft = ", ".join(declared), ", ".join(drafted)
    narrower = {c.lower() for c in declared}
    wider = {c.lower() for c in drafted}
    if narrower < wider:
        rest = ", ".join(c for c in drafted if c.lower() not in narrower)
        return (
            f"'{model}' declares grain [{shown}], narrower than the [{draft}] dex "
            f"drafted from the SQL and the cache; it holds only if [{shown}] "
            f"determines {rest}, which a uniqueness test on [{shown}] proves at build"
        )
    if wider < narrower:
        return (
            f"'{model}' declares grain [{shown}], wider than the [{draft}] dex "
            f"drafted from the SQL and the cache; if [{draft}] is already unique, "
            "it is the grain and the extra columns are attributes"
        )
    return (
        f"'{model}' declares grain [{shown}] and dex drafted [{draft}] from the "
        "SQL and the cache; one of them is wrong"
    )
