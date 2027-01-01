"""Declared facts against the built relation (#496).

A declaration (#491) says what a model means: what one row is, which rows are
in, what unit a column is in, whether it adds up. It is only worth trusting if
something checks it, and most of what it says can be checked against the
relation dbt built, with one aggregate statement per relation:

- **Unit.** A column declared ``fraction`` holding values outside 0 to 1, or
  one declared ``percent`` whose values all fall within 0 to 1, is
  ``unit_out_of_range``. The first is arithmetic; the second is a diagnostic,
  since a column of genuinely small percentages lands there too, and the
  finding says so rather than calling it proof.
- **Date format** (#2052). A non-NULL value of a text column that is not a date
  in its declared ``date_format``, an impossible date included, is
  ``date_format_mismatch``, stated as a count and never as the text.
- **Additivity.** A column declared ``additive`` that the cumulative detector
  (:mod:`~..explore.cumulative`) reads as a running total is
  ``additivity_contradicted``: summing it multiplies the true value, which is
  the error the declaration exists to prevent.
- **Population.** A value a ``population.filters`` entry excludes (or, for an
  ``includes`` list, any value it does not include) still present in the
  relation is ``population_contradicted``, stated as a count and never as rows.
- **Parent population** (#857). A ``population.parent`` names the model, seed
  or snapshot the rows are drawn from and the key that identifies one row per
  parent. Parent keys absent from the output are ``parent_population_missing``
  and output keys absent from the parent ``parent_population_unexpected``, both
  stated as distinct-key counts. A ``population.filters`` entry whose column the
  parent also has is applied to the parent first, so a parent the declaration
  excludes is counted as excluded rather than missing.
- **Temporal contract** (#1027). A ``history`` block states how a model reads a
  snapshot's versions. :mod:`~.temporal_contracts` derives each entity's expected
  values from the snapshot and that policy and counts the disagreements.
- **Grain**, on the build path only. `maintain verify` checks a declared grain
  through its own grain axis, where the declaration is the first of four
  sources (:func:`~.verify.grain_plan`); a build's sweep folds a declared grain
  no ``unique`` test covers into the same statement here, so it is priced with
  the rest rather than through a second gate.

``null_rule: never`` needs nothing here: it renders as a ``not_null`` test,
which the build already runs and reports.

Every statement is aggregate-only by construction (``COUNT``, ``MIN``, ``MAX``
and the detector's lag-and-compare), so no row leaves the warehouse, and the
literals in a population check are the declaration's own committed values,
quoted and escaped, never a value read from data. What this module could not
check is named per finding class in ``suppressed`` or per model in ``notes``,
so a class that did not run is never an empty, clean-looking list.
"""

from __future__ import annotations

from collections.abc import Callable, Iterable, Iterator
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import Any

from ..cache import match_identifier
from ..date_formats import accepts as holds_text
from ..date_formats import mismatch, read_format
from ..dbt_project import manifest_node_label, strip_relation_quoting
from ..guards.pii_meta import entry_meta
from ..ranges import Bounds, read_bounds
from . import freshness as freshness_mod
from . import not_future as not_future_mod
from . import temporal_contracts as temporal_mod
from .drift import DriftFinding
from .drift_codes import DriftCode

#: The declared-fact finding classes this module owns, as `suppressed` names them.
CLASSES = (
    "range",
    "unit",
    "date_format",
    "additivity",
    "population",
    "parent_population",
    "temporal",
    "freshness",
    "not_future",
)

#: The units this module can check. Anything else (``currency:EUR``, ``count``,
#: a plain unit) has no range to check against.
_CHECKED_UNITS = frozenset({"fraction", "percent"})

#: The classes the one aggregate statement measures, so an empty relation or a
#: refused statement leaves each of them unmeasured.
_AGGREGATE_CLASSES = ("range", "unit", "date_format", "population")

#: How many of a filter's values a finding names before counting the rest.
_VALUES_SHOWN = 5

#: The share of a model's rows that may hold a parent with no children before
#: a drafted parent's population asks for a decision (#1228). Orphan keys and
#: missing parents ask at any count.
ZERO_CHILD_SHARE = 0.05

#: The evidence tiers an assumption settles a drafted population at. Observed
#: data never settles which rows a model is for, and a `default` is a guess.
SETTLING_TIERS = ("request", "contract", "precedent")


@dataclass(frozen=True)
class PopulationRule:
    column: str
    includes: tuple[Any, ...] | None = None
    excludes: tuple[Any, ...] | None = None


@dataclass(frozen=True)
class ParentRule:
    """A declared ``population.parent``, with the parent's relation as the
    manifest names it (``None`` when no project node by that name has one)."""

    model: str
    relation: str | None
    #: (output column, parent column) pairs, in declared order.
    key: tuple[tuple[str, str], ...]
    #: Drafted by :mod:`~..transform.population_inference` rather than declared
    #: (#1228): judged into ``population_delta``, never ``parent_population``.
    drafted: bool = False
    evidence: str | None = None
    supported_by: tuple[str, ...] = ()
    detail: str | None = None
    alternatives: tuple[str, ...] = ()
    #: Output columns that read NULL or zero on a parent with no children (the
    #: aggregates, else the columns from a join's outer side).
    empty_columns: tuple[str, ...] = ()
    #: The assumption that records the population chosen, where one does at a
    #: tier that settles it (``request``, ``contract`` or ``precedent``).
    settled_by: tuple[tuple[str, str], ...] | None = None


@dataclass(frozen=True)
class DeclaredModel:
    """One model's checkable declared facts, read from the compiled manifest.

    ``grain`` is carried for the build path's own grain check and for choosing
    the entity and time columns the additivity probe orders by; ``roles`` is
    there for the second of those only.
    """

    model: str
    unique_id: str
    relation: str
    ranges: tuple[tuple[str, Bounds | None], ...] = ()
    units: tuple[tuple[str, str], ...] = ()
    #: (column, format) per declared ``date_format`` (#2052), the format ``None``
    #: where the YAML states one dex cannot read.
    date_formats: tuple[tuple[str, str | None], ...] = ()
    additive: tuple[str, ...] = ()
    filters: tuple[PopulationRule, ...] = ()
    grain: tuple[str, ...] = ()
    roles: tuple[tuple[str, str], ...] = ()
    #: Lowered columns a dbt ``unique`` test already covers on this model.
    unique_tested: frozenset[str] = frozenset()
    #: The manifest's declared ``data_type`` per lowered column, where one is.
    declared_types: tuple[tuple[str, str], ...] = ()
    parent: ParentRule | None = None
    history: temporal_mod.HistoryRule | None = None
    #: Each declared ``freshness`` on a time column (#1460).
    freshness: tuple[freshness_mod.FreshnessRule, ...] = ()
    #: Each declared ``not_future`` on a time column (#2053).
    not_future: tuple[not_future_mod.NotFutureRule, ...] = ()
    #: Each ``freshness`` block the schema refuses (#2206), as (column, why):
    #: no rule a reader could judge, reported ``unchecked`` rather than
    #: dropped whole.
    freshness_unreadable: tuple[tuple[str, str], ...] = ()
    #: Each ``not_future`` block the schema refuses (#2206), as (column, why).
    not_future_unreadable: tuple[tuple[str, str], ...] = ()

    def declares(self, finding_class: str) -> bool:
        return bool(
            {
                "range": self.ranges,
                "unit": self.units,
                "date_format": self.date_formats,
                "additivity": self.additive,
                "population": self.filters,
                "parent_population": self.parent is not None
                and not self.parent.drafted,
                "temporal": self.history,
                "freshness": self.freshness or self.freshness_unreadable,
                "not_future": self.not_future or self.not_future_unreadable,
            }[finding_class]
        )


def plan(
    project_dir: Path,
    *,
    scope: set[str] | None = None,
    drafted: dict[str, ParentRule] | None = None,
) -> tuple[list[DeclaredModel], list[str]]:
    """Every selected model's checkable declared facts. Free and connectionless:
    read from ``the compiled ``manifest.json``, where dbt has already merged each
    model's and column's ``config.meta`` into the node.

    ``scope`` holds model unique ids or lowered labels, the same convention
    :func:`~.verify.row_population_plan` follows, so a build (ids) and a
    `maintain verify` call (names) narrow this the same way. An ephemeral model
    has no relation to check and is left out.

    ``drafted`` maps a lowered model label to the parent drafted for it where
    it declares none (#1228); its relation is resolved here, as a declared
    parent's is, and a declared parent always wins.
    """

    from .verify import _manifest_nodes

    nodes = _manifest_nodes(project_dir)
    if nodes is None:
        return [], [
            "no compiled manifest found; run `dbt compile` or `dbt build` for "
            "declared-fact findings"
        ]

    unique_tested: dict[str, set[str]] = {}
    for node in nodes.values():
        if not isinstance(node, dict) or node.get("resource_type") != "test":
            continue
        meta = node.get("test_metadata")
        if not isinstance(meta, dict) or meta.get("name") != "unique":
            continue
        raw_kwargs = meta.get("kwargs")
        kwargs: dict[str, Any] = raw_kwargs if isinstance(raw_kwargs, dict) else {}
        column = kwargs.get("column_name")
        attached = node.get("attached_node")
        if isinstance(column, str) and isinstance(attached, str):
            unique_tested.setdefault(attached, set()).add(column.lower())

    # A parent is named the way `ref()` names it: a version label
    # (`dim_teams.v2`) is that version, and the bare name of a versioned model
    # is the version an unversioned `ref()` resolves to, its `latest_version`
    # (#895), never whichever version the manifest happens to list first.
    relations_by_name: dict[str, str] = {}
    for uid, node in nodes.items():
        if not (
            isinstance(node, dict)
            and node.get("resource_type") in ("model", "seed", "snapshot")
            and isinstance(node.get("name"), str)
            and isinstance(node.get("relation_name"), str)
            and node["relation_name"]
        ):
            continue
        built = strip_relation_quoting(node["relation_name"])
        version = node.get("version")
        if node.get("resource_type") == "model" and version not in (None, ""):
            relations_by_name[manifest_node_label(uid, node).lower()] = built
            if str(version) == str(node.get("latest_version")):
                relations_by_name[node["name"].lower()] = built
            continue
        relations_by_name.setdefault(node["name"].lower(), built)

    snapshots = temporal_mod.snapshot_nodes(nodes, project_dir)

    models: list[DeclaredModel] = []
    for uid, node in nodes.items():
        if not isinstance(node, dict) or node.get("resource_type") != "model":
            continue
        if not (isinstance(node.get("name"), str) and node["name"]):
            continue
        name = manifest_node_label(uid, node)
        if scope is not None and uid not in scope and name.lower() not in scope:
            continue
        relation = node.get("relation_name")
        if not (isinstance(relation, str) and relation):
            continue
        declared = _read(node)
        if declared is None:
            continue
        (
            ranges,
            units,
            formats,
            additive,
            filters,
            grain,
            roles,
            types,
            stated_parent,
        ) = declared
        parent = (
            ParentRule(
                model=stated_parent[0],
                relation=relations_by_name.get(stated_parent[0].lower()),
                key=stated_parent[1],
            )
            if stated_parent is not None
            else None
        )
        if parent is None and drafted and name.lower() in drafted:
            draft = drafted[name.lower()]
            parent = replace(draft, relation=relations_by_name.get(draft.model.lower()))
        model_dex = entry_meta(node).get("dex")
        history = temporal_mod.read_rule(
            model_dex.get("history") if isinstance(model_dex, dict) else None,
            snapshots,
            nodes,
            uid,
        )
        freshness = _freshness_rules(node)
        not_future = _not_future_rules(node)
        freshness_unreadable = tuple(
            (name, problem)
            for name, dex in _column_dex(node)
            if (problem := freshness_mod.unreadable(dex.get("freshness"))) is not None
        )
        not_future_unreadable = tuple(
            (name, problem)
            for name, dex in _column_dex(node)
            if (problem := not_future_mod.unreadable(dex)) is not None
        )
        if not (
            ranges
            or units
            or formats
            or additive
            or filters
            or grain
            or parent
            or history
            or freshness
            or not_future
            or freshness_unreadable
            or not_future_unreadable
        ):
            continue
        models.append(
            DeclaredModel(
                model=name,
                unique_id=uid,
                relation=strip_relation_quoting(relation),
                ranges=ranges,
                units=units,
                date_formats=formats,
                additive=additive,
                filters=filters,
                grain=grain,
                roles=roles,
                unique_tested=frozenset(unique_tested.get(uid, set())),
                declared_types=types,
                parent=parent,
                history=history,
                freshness=freshness,
                not_future=not_future,
                freshness_unreadable=freshness_unreadable,
                not_future_unreadable=not_future_unreadable,
            )
        )
    return sorted(models, key=lambda m: m.model), []


def _read(node: dict[str, Any]):
    model_dex = entry_meta(node).get("dex")
    model_dex = model_dex if isinstance(model_dex, dict) else {}
    ranges = []
    units: list[tuple[str, str]] = []
    formats: list[tuple[str, str | None]] = []
    additive: list[str] = []
    roles: list[tuple[str, str]] = []
    types: list[tuple[str, str]] = []
    columns = node.get("columns")
    for key, column in columns.items() if isinstance(columns, dict) else []:
        if not isinstance(column, dict):
            continue
        name = column.get("name") if isinstance(column.get("name"), str) else key
        if not isinstance(name, str) or not name:
            continue
        if isinstance(column.get("data_type"), str) and column["data_type"]:
            types.append((name.lower(), column["data_type"]))
        dex = entry_meta(column).get("dex")
        if not isinstance(dex, dict):
            continue
        if "range" in dex:
            ranges.append((name, read_bounds(dex["range"])))
        unit = dex.get("unit")
        if isinstance(unit, str) and unit.strip().lower() in _CHECKED_UNITS:
            units.append((name, unit.strip().lower()))
        if dex.get("date_format") is not None:
            formats.append((name, read_format(dex["date_format"])))
        if dex.get("additivity") == "additive":
            additive.append(name)
        if isinstance(dex.get("role"), str):
            roles.append((name, dex["role"]))

    filters: list[PopulationRule] = []
    population = model_dex.get("population")
    entries = population.get("filters") if isinstance(population, dict) else None
    for entry in entries if isinstance(entries, list) else []:
        if not isinstance(entry, dict) or not isinstance(entry.get("column"), str):
            continue
        includes = _values(entry.get("includes"))
        excludes = _values(entry.get("excludes"))
        # A filter stating both lists is two rules, each judged on its own list
        # (#1453): one probe per list, as the generated tests check them.
        if includes:
            filters.append(PopulationRule(entry["column"], includes=includes))
        if excludes:
            filters.append(PopulationRule(entry["column"], excludes=excludes))

    from ..project_definitions import read_population_parent

    stated = read_population_parent(
        population.get("parent") if isinstance(population, dict) else None
    )
    parent = (stated.model, tuple(stated.key.items())) if stated is not None else None

    grain = model_dex.get("grain")
    grain_columns = (
        tuple(grain)
        if isinstance(grain, list) and grain and all(isinstance(g, str) for g in grain)
        else ()
    )
    return (
        tuple(ranges),
        tuple(units),
        tuple(formats),
        tuple(additive),
        tuple(filters),
        grain_columns,
        tuple(roles),
        tuple(types),
        parent,
    )


def _freshness_rules(node: dict[str, Any]) -> tuple[freshness_mod.FreshnessRule, ...]:
    """Each check each column's declared ``freshness`` states (#1460, #1486),
    in column order."""

    # A lag, a deadline (#1486), or both: one rule per check.
    return tuple(
        rule
        for name, dex in _column_dex(node)
        for rule in freshness_mod.read_rules(name, dex.get("freshness"))
    )


def _not_future_rules(
    node: dict[str, Any],
) -> tuple[not_future_mod.NotFutureRule, ...]:
    """Each column's declared ``not_future`` (#2053), in column order."""

    rules = (not_future_mod.read_rule(name, dex) for name, dex in _column_dex(node))
    return tuple(rule for rule in rules if rule is not None)


def _column_dex(node: dict[str, Any]) -> Iterator[tuple[str, dict[str, Any]]]:
    """Each column of ``node`` with a ``config.meta.dex``, in column order."""

    columns = node.get("columns")
    for key, column in columns.items() if isinstance(columns, dict) else []:
        if not isinstance(column, dict):
            continue
        name = column.get("name") if isinstance(column.get("name"), str) else key
        dex = entry_meta(column).get("dex")
        if isinstance(name, str) and name and isinstance(dex, dict):
            yield name, dex


def _values(raw: Any) -> tuple[Any, ...] | None:
    if not isinstance(raw, list):
        return None
    kept = tuple(value for value in raw if isinstance(value, str | int | float | bool))
    return kept or None


# --- turning a plan into statements ----------------------------------------------


@dataclass
class _Probe:
    """One model's statements, and what each alias in them means."""

    model: DeclaredModel
    identifier: str
    aggregate_sql: str | None = None
    ranges: list[tuple[int, str]] = field(default_factory=list)
    units: list[tuple[int, str, str, str | None]] = field(default_factory=list)
    date_formats: list[tuple[int, str, str]] = field(default_factory=list)
    filters: list[tuple[int, PopulationRule, str]] = field(default_factory=list)
    grain: list[str] | None = None
    cumulative: Any = None
    #: The relation's spelling of a probed column -> the declaration's, so a
    #: finding names the column the way the model declares it, as every other
    #: finding here does, whatever case the warehouse folded it to.
    spellings: dict[str, str] = field(default_factory=dict)
    cumulative_sql: str | None = None
    #: The parent-population statement and what it applied (#857).
    parent_sql: str | None = None
    parent_identifier: str | None = None
    parent_filters_applied: list[str] = field(default_factory=list)
    parent_filters_unapplied: list[str] = field(default_factory=list)
    #: The columns a drafted parent's empty-row count read (#1228).
    empty_columns: list[str] = field(default_factory=list)
    #: The temporal contract's statement (#1027) and what it measured.
    temporal: temporal_mod.Written | None = None
    #: The freshness statement (#1460) and the rules it measures.
    freshness: freshness_mod.Written | None = None
    #: The not-in-the-future statement (#2053) and the rules it measures.
    not_future: not_future_mod.Written | None = None

    def statements(self) -> list[str]:
        return [
            s
            for s in (
                self.aggregate_sql,
                self.cumulative_sql,
                self.parent_sql,
                self.temporal.sql if self.temporal else None,
                self.freshness.sql if self.freshness else None,
                self.not_future.sql if self.not_future else None,
            )
            if s
        ]


@dataclass
class Prepared:
    """Every statement the checks need, settled before anything is priced.

    Built once and then priced and run, so the metadata read that decides each
    statement's shape (which columns exist, and their types) happens once per
    relation rather than once for the estimate and again for the run.
    """

    probes: list[_Probe] = field(default_factory=list)
    notes: list[str] = field(default_factory=list)
    #: Per finding class: how many models declare it in scope, and the reason
    #: each one that will not be checked was dropped.
    declared: dict[str, int] = field(default_factory=dict)
    dropped: dict[str, list[str]] = field(default_factory=dict)
    #: Every model in scope that declares a parent population, or has one
    #: drafted (#1228), so each one gets a record whether or not a statement
    #: could be written for it.
    parent_models: list[DeclaredModel] = field(default_factory=list)
    #: Every model in scope that declares a temporal contract (#1027).
    temporal_models: list[DeclaredModel] = field(default_factory=list)
    #: Each contract no statement could be written for, with why (#1027).
    temporal_unwritten: dict[str, tuple[str, str]] = field(default_factory=dict)
    #: Every model in scope that declares a freshness (#1460), and each rule
    #: no statement could be written for, by (model, column, check), with why.
    freshness_models: list[DeclaredModel] = field(default_factory=list)
    freshness_unwritten: dict[tuple[str, str, str], tuple[str, str]] = field(
        default_factory=dict
    )
    #: Every model in scope that declares a ``not_future`` (#2053), and each
    #: column no statement could be written for, with why.
    not_future_models: list[DeclaredModel] = field(default_factory=list)
    not_future_unwritten: dict[tuple[str, str], tuple[str, str]] = field(
        default_factory=dict
    )
    #: Each parent check no statement could be written for, with code and why.
    parent_unwritten: dict[str, tuple[str, str]] = field(default_factory=dict)
    #: A ``grain_coverage`` record for each declared grain no statement could
    #: be written for (#1223); the measured ones are added when they run.
    grain_records: list[dict] = field(default_factory=list)
    #: The selector expression that scoped the build, when one did.
    selection: str | None = None

    def statements(self) -> list[str]:
        return [s for probe in self.probes for s in probe.statements()]


def prepare(
    adapter,
    models: list[DeclaredModel],
    live_identifiers: list[str] | None,
    *,
    check_grain: bool = False,
    tested_grain: bool = False,
    selection: str | None = None,
    pii_overrides: Any = None,
) -> Prepared:
    """Resolve each model to its relation and write the statements that check it.

    ``live_identifiers`` ``None`` means the relations cannot be listed yet (the
    build has not run, at pricing time): each model's own relation name is used
    as written and its columns are the ones the declaration names. Otherwise a
    model whose relation does not match exactly one live object is dropped with
    the reason, and its columns are resolved against what the relation has, so
    a declared spelling that differs only in case still reaches the column and a
    declared column the relation lacks is named rather than sent to fail.

    ``check_grain`` folds a declared grain into the aggregate statement, so
    it is counted against the same ``COUNT(*)`` and priced with everything
    else rather than resting on a catalog row count a freshly built relation
    may not have yet. A single-column grain a ``unique`` test already covers is
    left to that test unless ``tested_grain`` says otherwise: a build runs the
    test itself, while `maintain verify` ranks the declaration first among its
    grain sources and so checks it here instead.

    ``selection`` carries the build selector, when one was used, so a parent
    omitted by a narrow selection can say which selector skipped it.
    """

    from ..guards.cost_guard import CostGuardError

    prepared = Prepared(selection=selection)
    for finding_class in CLASSES:
        prepared.declared[finding_class] = sum(
            m.declares(finding_class) for m in models
        )
        prepared.dropped[finding_class] = []
    prepared.parent_models = [m for m in models if m.parent is not None]
    prepared.temporal_models = [m for m in models if m.history is not None]
    prepared.freshness_models = [
        m for m in models if m.freshness or m.freshness_unreadable
    ]
    prepared.not_future_models = [
        m for m in models if m.not_future or m.not_future_unreadable
    ]
    # A block that cannot be read is named where a reader looks for why a
    # class did not run, and warned about, as an unreadable raw log is
    # (#2206). Its record is written by ``record_unmeasured``.
    for model in models:
        for column, problem in model.freshness_unreadable:
            reason = (
                f"the declared freshness on {model.model}.{column} could not "
                f"be read: {problem}; it was not checked"
            )
            prepared.notes.append(reason)
            prepared.dropped["freshness"].append(f"{model.model}: {reason}")
        for column, problem in model.not_future_unreadable:
            reason = (
                f"the declared not_future on {model.model}.{column} could "
                f"not be read: {problem}; it was not checked"
            )
            prepared.notes.append(reason)
            prepared.dropped[not_future_mod.CLASS].append(f"{model.model}: {reason}")

    for model in models:
        grain_here = check_grain and (tested_grain or grain_untested(model))
        if live_identifiers is None:
            identifier = model.relation
            live = None
        else:
            matches = match_identifier(model.relation, live_identifiers)
            if len(matches) != 1:
                _drop(
                    prepared,
                    model,
                    f"{model.model}: no single relation in the warehouse matched "
                    f"{model.relation}",
                    check_grain,
                )
                if grain_here:
                    prepared.grain_records.append(
                        _grain_record(
                            model.model,
                            model.grain,
                            "unchecked",
                            "ambiguous" if matches else "no_relation",
                        )
                    )
                continue
            identifier = matches[0]
            try:
                _meta, columns = adapter.table_metadata(identifier)
            except CostGuardError:
                raise
            except Exception as exc:
                _drop(
                    prepared,
                    model,
                    f"{model.model}: the relation's columns could not be read "
                    f"({_refusal(exc)})",
                    check_grain,
                )
                if grain_here:
                    prepared.grain_records.append(
                        _grain_record(
                            model.model,
                            model.grain,
                            "unchecked",
                            "metadata_unreadable",
                        )
                    )
                continue
            live = {c.name.lower(): (c.name, c.data_type) for c in columns}
            if not live:
                live = None
        probe = _probe(
            model,
            identifier,
            live,
            adapter.dialect,
            prepared,
            grain_here,
        )
        if model.parent is not None:
            _parent_probe(adapter, probe, live, live_identifiers, prepared)
        if model.history is not None:
            temporal_mod.write_probe(adapter, probe, live, live_identifiers, prepared)
        if model.freshness:
            freshness_mod.write_probe(
                probe, live, adapter.dialect, prepared, pii_overrides
            )
        if model.not_future:
            not_future_mod.write_probe(
                probe,
                live,
                adapter.dialect,
                prepared,
                pricing=live_identifiers is None,
            )
        if probe.statements():
            prepared.probes.append(probe)
    return prepared


def _drop(
    prepared: Prepared, model: DeclaredModel, reason: str, check_grain: bool
) -> None:
    for finding_class in CLASSES:
        if model.declares(finding_class):
            prepared.dropped[finding_class].append(reason)
    if model.parent is not None and model.parent.drafted:
        prepared.parent_unwritten[model.model] = (
            "no_relation",
            reason.partition(": ")[2] or reason,
        )
    if check_grain and model.grain:
        prepared.notes.append(f"the declared grain was not checked for {reason}")


def _grain_record(
    model: str,
    grain: Iterable[str],
    status: str,
    reason: str | None = None,
    *,
    rows: int | None = None,
    distinct: int | None = None,
) -> dict:
    """A ``grain_coverage`` record for a declared grain (#1223)."""

    from .verify import GrainCandidate, grain_record, measured_grain_record

    candidate = GrainCandidate(columns=list(grain), source="declaration")
    if rows is not None and distinct is not None:
        return measured_grain_record(model, candidate, rows, distinct)
    return grain_record(model, candidate, status, reason)


def grain_untested(model: DeclaredModel) -> bool:
    """A declared grain no ``unique`` test checks: a composite, or a single
    column whose test the declaration did not render."""

    if not model.grain:
        return False
    return len(model.grain) > 1 or model.grain[0].lower() not in model.unique_tested


def _probe(
    model: DeclaredModel,
    identifier: str,
    live: dict[str, tuple[str, str]] | None,
    dialect: str,
    prepared: Prepared,
    check_grain: bool,
) -> _Probe:
    from ..explore import cumulative as cumulative_mod
    from ..explore.profile import is_numeric_type
    from ..guards.sql_guard import assert_select_only

    declared_types = dict(model.declared_types)

    def resolve(column: str) -> tuple[str, str | None] | None:
        if live is None:
            return column, declared_types.get(column.lower())
        return live.get(column.lower())

    probe = _Probe(model=model, identifier=identifier)
    parts = ["COUNT(*) AS dex_rows"]
    missing: dict[str, list[str]] = {}

    for index, (column, bounds) in enumerate(model.ranges):
        if bounds is None:
            reason = f"{model.model}.{column}: invalid declared range, not checked"
            prepared.notes.append(reason)
            prepared.dropped["range"].append(reason)
            continue
        resolved = resolve(column)
        if not resolved or not resolved[1] or not bounds.accepts(resolved[1]):
            reason = (
                f"the declared range of {model.model}.{column} was not checked: "
                "missing column or incompatible or unknown type"
            )
            prepared.notes.append(reason)
            prepared.dropped["range"].append(reason)
            continue
        q = _quote(resolved[0])
        parts.append(
            f"COUNT({q}) AS dex_range_n_{index}, "
            f"COUNT(CASE WHEN {bounds.predicate(q)} THEN 1 END) AS dex_bad_{index}"
        )
        probe.ranges.append((index, column))
    for index, (column, unit) in enumerate(model.units):
        resolved = resolve(column)
        if resolved is None:
            missing.setdefault("unit", []).append(column)
            continue
        spelled, data_type = resolved
        if data_type is not None and not is_numeric_type(data_type):
            prepared.notes.append(
                f"the declared unit of {model.model}.{column} was not checked: the "
                f"column is {data_type}, not a number"
            )
            continue
        q = _quote(spelled)
        parts.append(
            f"MIN({q}) AS dex_min_{index}, MAX({q}) AS dex_max_{index}, "
            f"COUNT({q}) AS dex_n_{index}"
        )
        if unit == "fraction":
            # The rows outside 0 to 1, the count dex_unit_range fails with
            # (#1455), so the generated test and this check agree on a number.
            parts.append(
                f"COUNT(CASE WHEN {q} < 0 OR {q} > 1 THEN 1 END) AS dex_out_{index}"
            )
        probe.units.append((index, column, unit, data_type))

    for index, (column, stated) in enumerate(model.date_formats):
        if stated is None:
            prepared.notes.append(
                f"the declared date_format of {model.model}.{column} was not checked: "
                "it is not a format dex supports"
            )
            continue
        resolved = resolve(column)
        if resolved is None:
            missing.setdefault("date_format", []).append(column)
            continue
        spelled, data_type = resolved
        if data_type is not None and not holds_text(data_type):
            prepared.notes.append(
                f"the declared date_format of {model.model}.{column} was not checked: "
                f"the column is {data_type}, not text"
            )
            continue
        q = _quote(spelled)
        # The rows dex_date_format fails with, by the same comparison.
        parts.append(
            f"COUNT({q}) AS dex_fmt_n_{index}, "
            f"COUNT(CASE WHEN {mismatch(q, stated)} THEN 1 END) AS dex_fmt_{index}"
        )
        probe.date_formats.append((index, column, stated))

    for index, rule in enumerate(model.filters):
        resolved = resolve(rule.column)
        if resolved is None:
            missing.setdefault("population", []).append(rule.column)
            continue
        spelled, data_type = resolved
        subject, values = _comparison(
            spelled, data_type, rule.includes or rule.excludes
        )
        if rule.excludes:
            parts.append(
                f"COUNT(CASE WHEN {subject} IN ({values}) THEN 1 END) "
                f"AS dex_pop_{index}"
            )
        else:
            parts.append(
                f"COUNT(CASE WHEN {_quote(spelled)} IS NULL OR {subject} NOT IN "
                f"({values}) THEN 1 END) AS dex_pop_{index}, "
                f"COUNT(CASE WHEN {_quote(spelled)} IS NULL THEN 1 END) "
                f"AS dex_popnull_{index}"
            )
        probe.filters.append((index, rule, rule.column))

    if check_grain and model.grain:
        resolved_grain = [resolve(column) for column in model.grain]
        if all(r is not None for r in resolved_grain):
            names = [r[0] for r in resolved_grain if r is not None]
            parts.append(
                "(SELECT COUNT(*) FROM (SELECT DISTINCT "  # noqa: S608
                + ", ".join(_quote(n) for n in names)
                + f" FROM {_quote_relation(identifier)}) AS dex_g) AS dex_grain"
            )
            probe.grain = list(model.grain)
        else:
            prepared.grain_records.append(
                _grain_record(model.model, model.grain, "unchecked", "missing_columns")
            )
            prepared.notes.append(
                f"the declared grain on {model.model} names a column the relation "
                "does not have, so it was not checked: "
                + ", ".join(
                    c
                    for c, r in zip(model.grain, resolved_grain, strict=True)
                    if r is None
                )
            )

    for finding_class, columns in sorted(missing.items()):
        prepared.notes.append(
            f"the declared {finding_class} on {model.model} names column(s) the "
            "built relation does not have, so it was not checked: "
            + ", ".join(columns)
            + (
                "; a column a model aggregates away cannot carry its population "
                "rule into the result, so that rule is checked upstream or not at all"
                if finding_class == "population"
                else ""
            )
        )

    if (
        probe.ranges
        or probe.units
        or probe.date_formats
        or probe.filters
        or probe.grain
    ):
        sql = f"SELECT {', '.join(parts)} FROM {_quote_relation(identifier)}"  # noqa: S608
        probe.aggregate_sql = assert_select_only(
            _transpile(sql, dialect), dialect=dialect
        )

    if model.additive:
        candidate, reason = _cumulative_candidate(model, resolve, live)
        if candidate is None:
            prepared.notes.append(
                f"the declared additivity on {model.model} was not checked: {reason}"
            )
            prepared.dropped["additivity"].append(f"{model.model}: {reason}")
        else:
            probe.cumulative = candidate
            probe.spellings = {
                resolved[0]: column
                for column in (*model.additive, *model.grain, *dict(model.roles))
                if (resolved := resolve(column)) is not None
            }
            probe.cumulative_sql = assert_select_only(
                _transpile(cumulative_mod.probe_sql(identifier, candidate), dialect),
                dialect=dialect,
            )

    probed = {
        "range": probe.ranges,
        "unit": probe.units,
        "date_format": probe.date_formats,
        "population": probe.filters,
    }
    for finding_class in _AGGREGATE_CLASSES:
        if model.declares(finding_class) and not probed[finding_class]:
            prepared.dropped[finding_class].append(
                f"{model.model}: no declared column could be measured"
            )
    return probe


def _parent_probe(
    adapter,
    probe: _Probe,
    live: dict[str, tuple[str, str]] | None,
    live_identifiers: list[str] | None,
    prepared: Prepared,
) -> None:
    """Write the statement that holds a model's keys to its declared parent's.

    One aggregate statement of scalar subqueries, each an ungrouped count over
    one row, so nothing but counts comes back:

    - the output's rows, its distinct non-NULL keys, and its rows with a NULL
      key component;
    - the parent's distinct non-NULL keys, and those its population filters
      keep (the eligible parents);
    - how many eligible parents the output holds, and how many output keys the
      parent holds (each a LEFT JOIN of distinct keys against distinct keys
      with a hit flag compared ``= 1``, so a connector that fills a miss with a
      default still counts it as one).

    A filter applies to the parent only where the parent has that column: the
    declaration states the filter over the model's columns, and the parent is a
    different relation, so a filter it cannot evaluate is named as unapplied
    rather than guessed at.
    """

    from ..guards.cost_guard import CostGuardError
    from ..guards.sql_guard import assert_select_only

    model = probe.model
    parent = model.parent
    if parent is None:  # pragma: no cover - callers only pass parent models
        raise ValueError("no declared parent")
    name = model.model
    if parent.relation is None:
        why = (
            f"the project has no built model, seed or snapshot named "
            f"'{parent.model}' to compare against"
        )
        _unwritten(prepared, model, "no_such_relation", why)
        return

    parent_live: dict[str, tuple[str, str]] | None = None
    if live_identifiers is None:
        parent_identifier = parent.relation
    else:
        matches = match_identifier(parent.relation, live_identifiers)
        if not matches:
            if prepared.selection:
                why = (
                    f"the declared parent '{parent.model}' was not built by selection "
                    f"'{prepared.selection}': add it to --select "
                    f"(a parent that is not an ancestor is never built by +{name})"
                )
            else:
                why = (
                    f"the declared parent '{parent.model}' was not built: "
                    f"no relation in the warehouse matched '{parent.relation}'"
                )
            _unwritten(prepared, model, "parent_not_built", why)
            return
        if len(matches) > 1:
            why = (
                f"no single relation in the warehouse matched the parent "
                f"{parent.relation}"
            )
            _unwritten(prepared, model, "not_measured", why)
            return
        parent_identifier = matches[0]
        try:
            _meta, columns = adapter.table_metadata(parent_identifier)
        except CostGuardError:
            raise
        except Exception as exc:
            why = f"the parent's columns could not be read ({_refusal(exc)})"
            _unwritten(prepared, model, "columns_unread", why)
            return
        parent_live = {c.name.lower(): (c.name, c.data_type) for c in columns} or None

    declared_types = dict(model.declared_types)

    def out_column(column: str) -> str | None:
        if live is None:
            return column
        found = live.get(column.lower())
        return found[0] if found else None

    def parent_column(column: str) -> tuple[str, str | None] | None:
        if parent_live is None:
            return column, None
        return parent_live.get(column.lower())

    out_keys = [out_column(o) for o, _p in parent.key]
    parent_keys = [parent_column(p) for _o, p in parent.key]
    absent = [o for (o, _p), r in zip(parent.key, out_keys, strict=True) if r is None]
    absent += [
        f"{parent.model}.{p}"
        for (_o, p), r in zip(parent.key, parent_keys, strict=True)
        if r is None
    ]
    if absent:
        why = (
            f"the parent key names column(s) a relation does not have "
            f"({', '.join(absent)})"
        )
        _unwritten(prepared, model, "key_missing", why)
        return

    out_names = [c for c in out_keys if c is not None]
    parent_names = [c[0] for c in parent_keys if c is not None]
    out_rel = _quote_relation(probe.identifier)
    parent_rel = _quote_relation(parent_identifier)
    out_nonnull = " AND ".join(f"{_quote(c)} IS NOT NULL" for c in out_names)
    out_anynull = " OR ".join(f"{_quote(c)} IS NULL" for c in out_names)
    parent_nonnull = " AND ".join(f"{_quote(c)} IS NOT NULL" for c in parent_names)

    kept: list[str] = []
    for rule in model.filters:
        resolved = parent_column(rule.column)
        if resolved is None:
            probe.parent_filters_unapplied.append(rule.column)
            continue
        spelled, data_type = resolved
        data_type = data_type or declared_types.get(rule.column.lower())
        subject, values = _comparison(
            spelled, data_type, rule.includes or rule.excludes
        )
        if rule.excludes:
            kept.append(f"({_quote(spelled)} IS NULL OR {subject} NOT IN ({values}))")
        else:
            kept.append(f"{subject} IN ({values})")
        probe.parent_filters_applied.append(rule.column)
    eligible_where = " AND ".join([parent_nonnull, *kept])

    out_select = ", ".join(f"{_quote(c)} AS k{i}" for i, c in enumerate(out_names))
    parent_select = ", ".join(
        f"{_quote(c)} AS k{i}" for i, c in enumerate(parent_names)
    )
    on = " AND ".join(f"a.k{i} = b.k{i}" for i in range(len(out_names)))

    def distinct(select: str, relation: str, where: str, hit: bool = False) -> str:
        flag = ", 1 AS dex_hit" if hit else ""
        return f"(SELECT DISTINCT {select}{flag} FROM {relation} WHERE {where})"  # noqa: S608

    empty = _empty_condition(parent, live, probe)
    empty_sql = (
        f", (SELECT COUNT(*) FROM {out_rel} WHERE {empty}) AS dex_empty_rows"  # noqa: S608
        if empty
        else ""
    )

    out_d = distinct(out_select, out_rel, out_nonnull)
    out_hit = distinct(out_select, out_rel, out_nonnull, hit=True)
    parent_all = distinct(parent_select, parent_rel, parent_nonnull)
    parent_all_hit = distinct(parent_select, parent_rel, parent_nonnull, hit=True)
    parent_eligible = distinct(parent_select, parent_rel, eligible_where)
    sql = (
        "SELECT "  # noqa: S608
        f"(SELECT COUNT(*) FROM {out_rel}) AS dex_out_rows, "
        f"(SELECT COUNT(*) FROM {out_rel} WHERE {out_anynull}) AS dex_out_null, "
        f"(SELECT COUNT(*) FROM {out_d} a) AS dex_out_keys, "
        f"(SELECT COUNT(*) FROM {parent_all} a) AS dex_parent_keys, "
        f"(SELECT COUNT(*) FROM {parent_eligible} a) AS dex_eligible_parents, "
        f"(SELECT COUNT(CASE WHEN b.dex_hit = 1 THEN 1 END) FROM {parent_eligible} a "
        f"LEFT JOIN {out_hit} b ON {on}) AS dex_parents_present, "
        f"(SELECT COUNT(CASE WHEN b.dex_hit = 1 THEN 1 END) FROM {out_d} a "
        f"LEFT JOIN {parent_all_hit} b ON {on}) AS dex_out_known"
        f"{empty_sql}"
    )
    probe.parent_identifier = parent_identifier
    probe.parent_sql = assert_select_only(
        _transpile(sql, adapter.dialect), dialect=adapter.dialect
    )


def _unwritten(prepared: Prepared, model: DeclaredModel, code: str, why: str) -> None:
    """Record why a parent check got no statement. A declared parent's reason
    also suppresses its class; a drafted one's never does (#1228), since a
    draft that could not be measured is reported on its own record."""

    prepared.parent_unwritten[model.model] = (code, why)
    if model.parent is not None and not model.parent.drafted:
        prepared.dropped["parent_population"].append(f"{model.model}: {why}")


def _empty_condition(
    parent: ParentRule,
    live: dict[str, tuple[str, str]] | None,
    probe: _Probe,
) -> str | None:
    """The predicate a row with no children satisfies: every column a drafted
    parent names as describing the children is NULL, or zero where it is a
    number (#1228). ``None`` where there is nothing to read."""

    from ..explore.profile import is_numeric_type

    if not parent.drafted or not parent.empty_columns:
        return None
    keys = {o.lower() for o, _p in parent.key}
    terms = []
    for column in parent.empty_columns:
        if column.lower() in keys:
            continue
        if live is None:
            spelled, data_type = column, None
        else:
            found = live.get(column.lower())
            if found is None:
                continue
            spelled, data_type = found
        probe.empty_columns.append(spelled)
        if data_type is not None and is_numeric_type(data_type):
            terms.append(f"({_quote(spelled)} IS NULL OR {_quote(spelled)} = 0)")
        else:
            terms.append(f"{_quote(spelled)} IS NULL")
    return " AND ".join(terms) or None


def _cumulative_candidate(model: DeclaredModel, resolve, live):
    """The entity and time columns the detector orders an additive column by.

    Read from the declaration rather than guessed from a profile, since a built
    relation in the dev target is never profiled: a composite grain pairing an
    entity with a time column is the strongest choice (the table is one row per
    entity per period by its own statement), then a ``time`` role and a
    ``foreign_key`` (or ``key``) role, then the relation's first temporal column
    and first id-shaped one. A single-column grain is never the entity, since a
    partition of one row per key has no sequence to read.
    """

    from ..adapters.base import is_temporal_type
    from ..explore.cumulative import CumulativeCandidate
    from ..explore.profile import is_numeric_type
    from ..explore.relationships import is_id_shaped

    roles = dict(model.roles)

    def temporal(column: str) -> bool:
        resolved = resolve(column)
        if resolved is None:
            return False
        return roles.get(column) == "time" or (
            resolved[1] is not None and is_temporal_type(resolved[1])
        )

    grain = list(model.grain)
    temporals = [c for c in grain if temporal(c)]
    temporals += [c for c, role in model.roles if role == "time" and resolve(c)]
    entities = [c for c in grain if len(grain) > 1 and not temporal(c) and resolve(c)]
    entities += [
        c for c, role in model.roles if role in ("foreign_key", "key") and resolve(c)
    ]
    single_key = grain[0].lower() if len(grain) == 1 else None
    entities = [c for c in entities if c.lower() != single_key]
    if live is not None:
        temporals += [
            spelled
            for spelled, data_type in live.values()
            if is_temporal_type(data_type)
        ]
        entities += [
            spelled
            for spelled, _ in live.values()
            if is_id_shaped(spelled) and spelled.lower() != single_key
        ]
    if not temporals or not entities:
        missing = " and ".join(
            f"no {what}"
            for what, found in (("entity", entities), ("time column", temporals))
            if not found
        )
        return None, (
            f"there is {missing} to order it by; declare a `time` role and a "
            "`foreign_key` role, or a composite grain naming both"
        )
    entity, time = resolve(entities[0])[0], resolve(temporals[0])[0]
    measures = []
    for column in model.additive:
        resolved = resolve(column)
        if resolved is None or resolved[0] in (entity, time):
            continue
        if resolved[1] is not None and not is_numeric_type(resolved[1]):
            continue
        measures.append(resolved[0])
    if not measures:
        return None, "no column declared additive is a numeric column of the relation"
    return CumulativeCandidate(entity, time, measures), None


def _comparison(
    column: str, data_type: str | None, values: tuple[Any, ...] | None
) -> tuple[str, str]:
    """The column and literal list a population check compares, kept to one type.

    A filter declared as strings against a numeric column (or the reverse) would
    be refused by a strict warehouse, so the two sides are compared as text
    whenever their types disagree, and as written whenever they agree.
    """

    from ..adapters.base import is_string_type

    values = values or ()
    textual_column = data_type is not None and is_string_type(data_type)
    as_text = any(isinstance(v, str) for v in values) or textual_column
    subject = _quote(column)
    if as_text and data_type is not None and not textual_column:
        subject = f"CAST({subject} AS VARCHAR)"
    rendered = ", ".join(_literal(v, as_text=as_text) for v in values)
    return subject, rendered


def _literal(value: Any, *, as_text: bool) -> str:
    if as_text:
        text = ("true" if value else "false") if isinstance(value, bool) else str(value)
        return "'" + text.replace("'", "''") + "'"
    if isinstance(value, bool):
        return "TRUE" if value else "FALSE"
    return repr(value)


def _quote(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def _quote_relation(identifier: str) -> str:
    return ".".join(_quote(part) for part in identifier.split("."))


def _transpile(sql: str, dialect: str) -> str:
    if dialect == "duckdb":
        return sql
    import sqlglot

    return sqlglot.transpile(sql, read="duckdb", write=dialect)[0]


# --- pricing ------------------------------------------------------------------------


def cost(adapter, prepared: Prepared) -> tuple[float, int]:
    """``(estimate, statement_count)`` for every statement ``prepared`` holds.

    Zero on a connector with no cost gate, where the statements bill nothing.
    """

    from .. import command_args

    statements = prepared.statements()
    if not statements or command_args.cost_gate(adapter) is None:
        return 0.0, len(statements)
    estimator = getattr(adapter, "query_estimate", None)
    if estimator is None:
        return 0.0, len(statements)
    return sum(float(estimator(sql)) for sql in statements), len(statements)


def _standalone_handshake(adapter) -> Callable[[float, int], object | None]:
    from .. import command_args

    def ask(estimate: float, statement_count: int):
        return command_args.confirmation_request(
            "maintain verify",
            adapter,
            estimate,
            per_table={"(declared facts)": estimate},
            axes=["declared_facts"],
            notes=[
                f"the estimate buys {statement_count} aggregate statement(s) "
                "checking what the project's declarations say against the "
                "relations they describe"
            ],
        )

    return ask


# --- running and judging --------------------------------------------------------


@dataclass
class DeclaredFactsResult:
    findings: list[DriftFinding] = field(default_factory=list)
    notes: list[str] = field(default_factory=list)
    suppressed: dict[str, str] = field(default_factory=dict)
    offer: object | None = None
    # The declared grains the statement counted unique, per model (#841).
    proven_grains: dict[str, dict] = field(default_factory=dict)
    #: One record per declared parent population, measured or not (#857): the
    #: declaration, the counts, and a status, so a clean check is visible as
    #: evidence rather than as an absent finding.
    parent_coverage: list[dict] = field(default_factory=list)
    #: One record per declared temporal contract, measured or not (#1027).
    temporal_contracts: list[dict] = field(default_factory=list)
    #: One record per declared freshness, measured or not (#1460).
    freshness: list[dict] = field(default_factory=list)
    #: One record per declared ``not_future``, measured or not (#2053).
    not_future: list[dict] = field(default_factory=list)
    #: One record per drafted parent, measured or not (#1228): the population
    #: a model with no declared parent holds against the entity dex drafted.
    population_delta: list[dict] = field(default_factory=list)
    #: One record per declared grain this statement was to count, measured or
    #: not (#1223), in the shape :func:`~.verify.grain_record` writes.
    grain_coverage: list[dict] = field(default_factory=list)
    #: Each (model, class, lowered column) a statement judged, a finding or
    #: not: a declared unit, population filter or additivity whose own claim
    #: was measured (#1728). What is not here was not measured, so a reader
    #: holding one claim never reads its absence of findings as a pass.
    measured: set[tuple[str, str, str]] = field(default_factory=set)
    #: Models whose built relation held no rows when the statement ran, so
    #: their unit and population claims had nothing to judge (#1728).
    empty: set[str] = field(default_factory=set)


def nothing_declared(finding_class: str, where: str) -> str:
    return {
        "range": f"no model {where} declares a range",
        "unit": f"no model {where} declares a column's unit as fraction or percent",
        "date_format": f"no model {where} declares a column's date_format",
        "additivity": f"no model {where} declares a column additive",
        "population": (
            f"no model {where} declares population filters with includes or excludes"
        ),
        "parent_population": f"no model {where} declares a population.parent",
        "temporal": f"no model {where} declares a history temporal contract",
        "freshness": f"no model {where} declares a freshness on a time column",
        "not_future": f"no model {where} declares a not_future on a time column",
    }[finding_class]


def findings(
    adapter,
    prepared: Prepared,
    *,
    where: str = "in scope",
    timeout_seconds: float = 30.0,
    handshake: Callable[[float, int], object | None] | None = None,
    pii_overrides: Any = None,
    min_rows: int = 100,
) -> DeclaredFactsResult:
    """Run what ``prepared`` holds and judge each declared fact against it.

    ``handshake`` gates the statements exactly as :func:`~.verify.relation_
    counts` gates its counts: handed the estimate and the statement count, it
    returns a request to defer behind or ``None`` to proceed. ``where`` names
    the scope in a suppression reason ("in scope", "this build ran").
    """

    from ..explore import cumulative as cumulative_mod
    from ..guards.cost_guard import CostGuardError

    result = DeclaredFactsResult(
        notes=list(prepared.notes), grain_coverage=list(prepared.grain_records)
    )
    for finding_class in CLASSES:
        if not prepared.declared.get(finding_class):
            result.suppressed[finding_class] = nothing_declared(finding_class, where)

    statements = prepared.statements()
    if statements:
        estimate, count = cost(adapter, prepared)
        ask = handshake if handshake is not None else _standalone_handshake(adapter)
        offer = ask(estimate, count)
        if offer is not None:
            reason = (
                "checking it is a scan, offered above; the declarations were read "
                "but not measured"
            )
            for finding_class in CLASSES:
                if prepared.declared.get(finding_class):
                    result.suppressed[finding_class] = reason
            pending = sorted(p.model.model for p in prepared.probes if p.grain)
            result.grain_coverage.extend(
                _grain_record(p.model.model, p.grain, "unchecked", "scan_offered")
                for p in prepared.probes
                if p.grain
            )
            if pending:
                result.notes.append(
                    "the declared grain was not measured for "
                    + ", ".join(pending)
                    + ": counting it is a scan, offered above"
                )
            result.offer = offer
            _unchecked_parents(prepared, result, "scan_offered", reason)
            temporal_mod.record_unmeasured(prepared, result, "scan_offered", reason)
            freshness_mod.record_unmeasured(prepared, result, "scan_offered", reason)
            not_future_mod.record_unmeasured(prepared, result, "scan_offered", reason)
            return result

    checked: dict[str, int] = dict.fromkeys(CLASSES, 0)
    for probe in prepared.probes:
        model = probe.model.model
        if probe.aggregate_sql:
            try:
                answer = adapter.run_query(
                    probe.aggregate_sql, max_rows=1, timeout_seconds=timeout_seconds
                )
            except CostGuardError:
                raise
            except Exception as exc:
                detail = _refusal(exc)
                reason = f"{model}: the warehouse refused the check ({detail})"
                result.notes.append(
                    f"the declared facts on {model} could not be measured: the "
                    f"warehouse refused the statement ({detail})"
                )
                if probe.grain:
                    result.grain_coverage.append(
                        _grain_record(model, probe.grain, "unchecked", "refused")
                    )
                for finding_class in _AGGREGATE_CLASSES:
                    if probe.model.declares(finding_class):
                        prepared.dropped[finding_class].append(reason)
            else:
                row = dict(zip(answer.columns, answer.cells[0], strict=True))
                row = {str(k).lower(): v for k, v in row.items()}
                _judge_aggregate(
                    probe, row, result, checked, prepared, pii_overrides, min_rows
                )
        if probe.parent_sql:
            _run_parent(adapter, probe, result, checked, prepared, timeout_seconds)
        if probe.temporal is not None:
            temporal_mod.run_probe(
                adapter, probe, result, checked, prepared, timeout_seconds
            )
        if probe.freshness is not None:
            freshness_mod.run_probe(
                adapter,
                probe,
                result,
                checked,
                prepared,
                timeout_seconds,
                pii_overrides,
            )
        if probe.not_future is not None:
            not_future_mod.run_probe(
                adapter, probe, result, checked, prepared, timeout_seconds
            )
        if probe.cumulative is not None:
            try:
                fractions = cumulative_mod.measure_fractions(
                    adapter,
                    probe.identifier,
                    probe.cumulative,
                    timeout_seconds=timeout_seconds,
                )
            except CostGuardError:
                raise
            except Exception as exc:
                detail = _refusal(exc)
                result.notes.append(
                    f"the declared additivity on {model} could not be measured: "
                    f"the warehouse refused the statement ({detail})"
                )
                prepared.dropped["additivity"].append(
                    f"{model}: the warehouse refused the check ({detail})"
                )
            else:
                _judge_additivity(probe, fractions, result, checked, prepared)

    _unchecked_parents(prepared, result, "not_measured", None)
    temporal_mod.record_unmeasured(prepared, result, "not_measured", None)
    freshness_mod.record_unmeasured(prepared, result, "not_measured", None)
    not_future_mod.record_unmeasured(prepared, result, "not_measured", None)
    for finding_class in CLASSES:
        if finding_class in result.suppressed:
            continue
        if prepared.declared.get(finding_class) and not checked[finding_class]:
            reasons = prepared.dropped.get(finding_class) or [
                "no declared column could be measured"
            ]
            result.suppressed[finding_class] = _suppression_reason(reasons)
    return result


def _unchecked_parents(
    prepared: Prepared,
    result: DeclaredFactsResult,
    reason_code: str,
    reason: str | None,
) -> None:
    """A record for every declared parent population that has none yet, so an
    obligation nothing measured reads as unchecked rather than as absent."""

    recorded = {r["model"] for r in result.parent_coverage}
    recorded |= {r["model"] for r in result.population_delta}
    for model in prepared.parent_models:
        if model.model in recorded:
            continue
        if model.model in prepared.parent_unwritten:
            code, why = prepared.parent_unwritten[model.model]
        elif reason is not None:
            code, why = reason_code, reason
        else:
            code = reason_code
            why = next(
                (
                    d.partition(": ")[2]
                    for d in prepared.dropped.get("parent_population", [])
                    if d.startswith(f"{model.model}: ")
                ),
                "the check could not be written",
            )
        probe = next(
            (p for p in prepared.probes if p.model.model == model.model),
            _Probe(model=model, identifier=model.relation),
        )
        record = _parent_record(probe, None, "unchecked", code, why)
        _records(result, model).append(record)


def _run_parent(
    adapter,
    probe: _Probe,
    result: DeclaredFactsResult,
    checked: dict[str, int],
    prepared: Prepared,
    timeout_seconds: float,
) -> None:
    from ..guards.cost_guard import CostGuardError

    model = probe.model.model
    try:
        answer = adapter.run_query(
            probe.parent_sql, max_rows=1, timeout_seconds=timeout_seconds
        )
    except CostGuardError:
        raise
    except Exception as exc:
        detail = _refusal(exc)
        result.notes.append(
            f"the declared population.parent on {model} could not be measured: "
            f"the warehouse refused the statement ({detail})"
        )
        if not probe.model.declares("parent_population"):
            _records(result, probe.model).append(
                _parent_record(probe, None, "unchecked", "probe_refused", detail)
            )
            return
        prepared.dropped["parent_population"].append(
            f"{model}: the warehouse refused the check ({detail})"
        )
        result.parent_coverage.append(
            _parent_record(probe, None, "unchecked", "probe_refused", detail)
        )
        return
    row = {
        str(k).lower(): int(v or 0)
        for k, v in zip(answer.columns, answer.cells[0], strict=True)
    }
    if probe.model.parent is not None and probe.model.parent.drafted:
        _judge_delta(probe, row, result)
        return
    _judge_parent(probe, row, result, checked, prepared)


def _records(result: DeclaredFactsResult, model: DeclaredModel) -> list[dict]:
    """The record list a model's parent check reports to: ``population_delta``
    for a drafted parent, ``parent_population`` for a declared one."""

    if model.parent is not None and model.parent.drafted:
        return result.population_delta
    return result.parent_coverage


def _parent_record(
    probe: _Probe,
    counts: dict[str, Any] | None,
    status: str,
    reason_code: str | None = None,
    reason: str | None = None,
) -> dict[str, Any]:
    """Build one parent population coverage record for payload output."""

    parent = probe.model.parent
    if parent is None:  # pragma: no cover - callers only pass parent models
        raise ValueError("no declared parent")
    stated = {
        "parent": parent.model,
        "key": [{"column": o, "parent_column": p} for o, p in parent.key],
        "filters_applied": list(probe.parent_filters_applied),
        "filters_unapplied": list(probe.parent_filters_unapplied),
    }
    record: dict[str, Any] = {"model": probe.model.model}
    if parent.drafted:
        record["drafted"] = {
            **stated,
            "evidence": parent.evidence,
            "supported_by": list(parent.supported_by),
            "detail": parent.detail,
            **(
                {"alternatives": list(parent.alternatives)}
                if parent.alternatives
                else {}
            ),
        }
    else:
        record["declared"] = stated
    record["parent_relation"] = probe.parent_identifier or parent.relation
    record["status"] = status
    if counts is not None:
        record["measured"] = counts
    if reason_code is not None:
        record["reason_code"] = reason_code
    if reason is not None:
        record["reason"] = reason
        record["detail"] = reason
    return record


def _judge_parent(
    probe: _Probe,
    row: dict[str, int],
    result: DeclaredFactsResult,
    checked: dict[str, int],
    prepared: Prepared,
) -> None:
    """Judge one declared parent population from its counts.

    Coverage is undefined, never 100%, when nothing is eligible on the parent
    side: an empty parent cannot be fully represented or under-represented. An
    output with rows but no parent keys still has its unexpected keys judged,
    since every one of them is unexpected.
    """

    model = probe.model.model
    parent = probe.model.parent
    if parent is None:  # pragma: no cover - callers only pass parent models
        raise ValueError("no declared parent")
    out_keys = row.get("dex_out_keys", 0)
    eligible = row.get("dex_eligible_parents", 0)
    present = row.get("dex_parents_present", 0)
    known = row.get("dex_out_known", 0)
    parent_keys = row.get("dex_parent_keys", 0)
    missing = eligible - present
    unexpected = out_keys - known
    counts = {
        "output_rows": row.get("dex_out_rows", 0),
        "output_keys": out_keys,
        "output_null_key_rows": row.get("dex_out_null", 0),
        "parent_keys": parent_keys,
        "eligible_parent_keys": eligible,
        "excluded_by_filters": parent_keys - eligible,
        "parents_present": present,
        "missing_parents": missing,
        "unexpected_keys": unexpected,
        "coverage": round(present / eligible, 4) if eligible else None,
    }
    if eligible == 0 and out_keys == 0:
        reason = (
            "the parent has no eligible key and the output none either, so "
            "coverage is undefined rather than complete"
        )
        prepared.dropped["parent_population"].append(f"{model}: {reason}")
        result.parent_coverage.append(
            _parent_record(probe, counts, "not_applicable", "empty_input", reason)
        )
        return
    checked["parent_population"] += 1
    key_text = ", ".join(f"{o} -> {parent.model}.{p}" for o, p in parent.key)
    data: dict[str, Any] = {
        "model": model,
        "parent": parent.model,
        "parent_relation": probe.parent_identifier,
        "key": [{"column": o, "parent_column": p} for o, p in parent.key],
        "filters_applied": list(probe.parent_filters_applied),
        "filters_unapplied": list(probe.parent_filters_unapplied),
        **counts,
    }
    contradicted = False
    if missing > 0:
        contradicted = True
        unapplied = probe.parent_filters_unapplied
        scope = (
            f" after the declared filters on {', '.join(probe.parent_filters_applied)} "
            "excluded the parents they rule out"
            if probe.parent_filters_applied
            else ""
        )
        caveat = (
            f"; the declared filter(s) on {', '.join(unapplied)} name columns the "
            "parent does not have, so some of these may be exclusions the count "
            "cannot see"
            if unapplied
            else ""
        )
        result.findings.append(
            DriftFinding.builtin(
                axis="declaration",
                code=DriftCode.PARENT_POPULATION_MISSING,
                identifier=model,
                severity="medium" if unapplied else "high",
                detail=(
                    f"'{model}' declares one row per {parent.model} ({key_text}), "
                    f"but {missing} of {eligible} eligible {parent.model} key(s) "
                    f"have no row in it{scope}{caveat}: a model driven from "
                    "another relation, or an inner join, drops the parents with "
                    "nothing to join"
                ),
                data=data,
            )
        )
    if unexpected > 0:
        contradicted = True
        result.findings.append(
            DriftFinding.builtin(
                axis="declaration",
                code=DriftCode.PARENT_POPULATION_UNEXPECTED,
                identifier=model,
                severity="high",
                detail=(
                    f"'{model}' declares one row per {parent.model} ({key_text}), "
                    f"but {unexpected} of its {out_keys} distinct key(s) are not "
                    f"{parent.model} keys: its rows come from somewhere other than "
                    "the declared parent. They are not a replacement population; "
                    "drive the model from the parent, or correct the declaration"
                ),
                data=data,
            )
        )
    result.parent_coverage.append(
        _parent_record(probe, counts, "contradicted" if contradicted else "satisfied")
    )


def _judge_delta(
    probe: _Probe, row: dict[str, int], result: DeclaredFactsResult
) -> None:
    """Judge a model against the parent drafted for it (#1228).

    Three counts can each mean a wrong population: output keys the parent does
    not have (orphans, which no fixed rule ever keeps silently), parent keys
    the output lacks, and rows whose child columns are all NULL or zero (a
    parent kept with no children). Which of them the model should have is the
    author's decision, not dex's, so a non-trivial count is ``needs_decision``
    and a ``population_delta`` finding asks for it, unless an assumption at a
    settling tier already records the choice (``settled``).
    """

    parent = probe.model.parent
    if parent is None:  # pragma: no cover - callers only pass parent models
        raise ValueError("no drafted parent")
    model = probe.model.model
    out_rows = row.get("dex_out_rows", 0)
    out_keys = row.get("dex_out_keys", 0)
    eligible = row.get("dex_eligible_parents", 0)
    present = row.get("dex_parents_present", 0)
    known = row.get("dex_out_known", 0)
    parent_keys = row.get("dex_parent_keys", 0)
    missing = eligible - present
    orphans = out_keys - known
    empty = row.get("dex_empty_rows") if probe.empty_columns else None
    share = round(empty / out_rows, 4) if empty is not None and out_rows else None
    counts: dict[str, Any] = {
        "output_rows": out_rows,
        "output_keys": out_keys,
        "output_null_key_rows": row.get("dex_out_null", 0),
        "parent_keys": parent_keys,
        "eligible_parent_keys": eligible,
        "excluded_by_filters": parent_keys - eligible,
        "parents_present": present,
        "missing_parents": missing,
        "orphan_keys": orphans,
        "empty_rows": empty,
        "empty_columns": list(probe.empty_columns),
        "empty_share": share,
        "coverage": round(present / eligible, 4) if eligible else None,
        "thresholds": {"empty_share": ZERO_CHILD_SHARE},
    }
    if eligible == 0 and out_keys == 0:
        reason = (
            "the drafted parent has no eligible key and the output none either, "
            "so there is no population to compare"
        )
        result.population_delta.append(
            _parent_record(probe, counts, "not_applicable", "empty_input", reason)
        )
        return

    asks = []
    if orphans > 0:
        asks.append("orphan_keys")
    if missing > 0:
        asks.append("missing_parents")
    if share is not None and share > ZERO_CHILD_SHARE:
        asks.append("empty_rows")
    if not asks:
        result.population_delta.append(_parent_record(probe, counts, "satisfied"))
        return
    if parent.settled_by:
        record = _parent_record(probe, counts, "settled")
        record["asks"] = asks
        record["settled_by"] = dict(parent.settled_by)
        result.population_delta.append(record)
        return

    key_text = ", ".join(f"{o} -> {parent.model}.{p}" for o, p in parent.key)
    key_columns = ", ".join(o for o, _p in parent.key)
    said = []
    if orphans:
        said.append(
            f"{orphans} of its {out_keys} distinct key(s) are not {parent.model} "
            "keys"
            + (
                " (every one: the join or this parent is suspect, which is no "
                "reason to drive the model from the child table)"
                if orphans == out_keys
                else ""
            )
        )
    if missing:
        said.append(f"{missing} of {eligible} {parent.model} key(s) have no row")
    if "empty_rows" in asks:
        said.append(
            f"{empty} of its {out_rows} row(s) carry no child "
            f"({', '.join(probe.empty_columns)} all NULL or zero)"
        )
    severity = "high" if orphans else "medium" if missing else "low"
    data: dict[str, Any] = {
        "model": model,
        "parent": parent.model,
        "parent_relation": probe.parent_identifier,
        "drafted": True,
        "evidence": parent.evidence,
        "key": [{"column": o, "parent_column": p} for o, p in parent.key],
        "asks": asks,
        **counts,
    }
    result.findings.append(
        DriftFinding.builtin(
            axis="declaration",
            code=DriftCode.POPULATION_DELTA,
            identifier=model,
            severity=severity,
            detail=(
                f"'{model}' declares no population.parent; against the parent dex "
                f"drafts for it, {parent.model} ({key_text}, from {parent.evidence} "
                f"evidence), {'; '.join(said)}. Which rows belong is a decision: "
                "declare population.parent, or record the population you intend "
                f"as an assumption naming `{key_columns}` at request, contract or "
                "precedent tier. Observed counts do not settle it"
            ),
            data=data,
        )
    )
    record = _parent_record(probe, counts, "needs_decision")
    record["asks"] = asks
    record["finding"] = "population_delta"
    record["severity"] = severity
    result.population_delta.append(record)


def _suppression_reason(reasons: list[str]) -> str:
    """One class's suppression line, with models that share a reason named once.

    Each reason reads ``model: why``. When every model is dropped for the same
    ``why``, repeating it per model buries the fact that the whole axis is off
    for the project, so equal reasons collapse into one entry that lists the
    models it applies to.
    """
    grouped: dict[str, list[str]] = {}
    for reason in reasons:
        model, separator, why = reason.partition(": ")
        if not separator:
            model, why = "", reason
        names = grouped.setdefault(why, [])
        if model and model not in names:
            names.append(model)
    if len(grouped) == 1:
        ((why, names),) = grouped.items()
        if len(names) > 1:
            return (
                f"no declaration could be checked ({len(names)} models: "
                f"{', '.join(names)}): {why}"
            )
    return "no declaration could be checked: " + "; ".join(
        f"{', '.join(names)}: {why}" if names else why for why, names in grouped.items()
    )


def _refusal(exc: Exception) -> str:
    """A refused statement's reason, redacted and with any value it quotes
    masked (#1070): one check going unmeasured is that check's note, never the
    sweep's failure, whatever the driver raised."""

    from ..envelope import failure_text

    return failure_text(exc, detail_only=True)


def _number(value: Any) -> float | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def _judge_aggregate(
    probe: _Probe,
    row: dict[str, Any],
    result: DeclaredFactsResult,
    checked: dict[str, int],
    prepared: Prepared,
    pii_overrides: Any,
    min_rows: int,
) -> None:
    from ..explore.profile import detect_pii, is_min_max_safe

    model = probe.model.model
    rows = int(row.get("dex_rows") or 0)
    if probe.grain:
        distinct = row.get("dex_grain")
        result.grain_coverage.append(
            _grain_record(model, probe.grain, "unchecked", "scan")
            if distinct is None
            else _grain_record(
                model, probe.grain, "measured", rows=rows, distinct=int(distinct)
            )
        )
    if rows == 0:
        result.empty.add(model)
        reason = f"{model}: the built relation has no rows"
        result.notes.append(
            f"the declared facts on {model} were not checked: the built relation "
            "has no rows, so there is nothing for a declaration to be wrong about yet"
        )
        for finding_class in _AGGREGATE_CLASSES:
            if probe.model.declares(finding_class):
                prepared.dropped[finding_class].append(reason)
        return

    range_checked = False
    for index, column in probe.ranges:
        n = int(row.get(f"dex_range_n_{index}") or 0)
        bad = row.get(f"dex_bad_{index}")
        if not n or bad is None:
            reason = f"the declared range of {model}.{column} was not checked: "
            reason += "no non-NULL observations"
            result.notes.append(reason)
            prepared.dropped["range"].append(reason)
            continue
        range_checked = True
        result.measured.add((model, "range", column.lower()))
        if int(bad):
            result.findings.append(
                DriftFinding.builtin(
                    axis="declaration",
                    code=DriftCode.RANGE_OUT_OF_BOUNDS,
                    identifier=model,
                    column=column,
                    severity="medium",
                    detail=f"{model}.{column}: {int(bad)} rows outside range",
                    data={
                        "model": model,
                        "column": column,
                        "non_null_count": n,
                        "out_of_range_rows": int(bad),
                    },
                )
            )
    if range_checked:
        checked["range"] += 1
    unit_checked = False
    for index, column, unit, data_type in probe.units:
        non_null = int(row.get(f"dex_n_{index}") or 0)
        low, high = (
            _number(row.get(f"dex_min_{index}")),
            _number(row.get(f"dex_max_{index}")),
        )
        if non_null == 0 or low is None or high is None:
            result.notes.append(
                f"the declared unit of {model}.{column} was not checked: the column "
                "holds no non-NULL numeric value"
            )
            continue
        unit_checked = True
        result.measured.add((model, "unit", column.lower()))
        outside = row.get(f"dex_out_{index}")
        # A percent whose every value sits within 0 to 1 is the fraction it
        # was probably computed as; a fraction outside it is arithmetic, decided
        # by the exact count where the probe has one: a float extremum can round
        # a high-precision decimal just past 1 down to 1.0 (#1455).
        if unit == "fraction":
            wrong = int(outside) > 0 if outside is not None else low < 0 or high > 1
        else:
            wrong = high <= 1 and low >= 0
        if not wrong:
            continue
        path = f"{probe.identifier}.{column}"
        cleared = pii_overrides is not None and path.lower() in pii_overrides
        safe = cleared or is_min_max_safe(
            data_type or "DOUBLE", detect_pii(column, data_type or "DOUBLE")
        )
        result.findings.append(
            _unit_finding(
                model,
                column,
                unit,
                low,
                high,
                non_null,
                safe,
                out_of_range=None if outside is None else int(outside),
            )
        )
    if unit_checked:
        checked["unit"] += 1

    format_checked = False
    for index, column, stated in probe.date_formats:
        non_null = int(row.get(f"dex_fmt_n_{index}") or 0)
        if non_null == 0:
            result.notes.append(
                f"the declared date_format of {model}.{column} was not checked: the "
                "column holds no non-NULL value"
            )
            continue
        format_checked = True
        result.measured.add((model, "date_format", column.lower()))
        mismatched = int(row.get(f"dex_fmt_{index}") or 0)
        if mismatched:
            result.findings.append(
                _date_format_finding(model, column, stated, mismatched, non_null)
            )
    if format_checked:
        checked["date_format"] += 1

    population_checked = False
    for index, rule, _column in probe.filters:
        present = int(row.get(f"dex_pop_{index}") or 0)
        population_checked = True
        result.measured.add((model, "population", rule.column.lower()))
        if present == 0:
            continue
        nulls = int(row.get(f"dex_popnull_{index}") or 0)
        result.findings.append(_population_finding(model, rule, present, nulls, rows))
    if population_checked:
        checked["population"] += 1

    if probe.grain is not None:
        distinct = row.get("dex_grain")
        if distinct is not None and int(distinct) >= rows:
            result.proven_grains[model] = {
                "columns": list(probe.grain),
                "source": "declaration",
            }
        if distinct is not None and int(distinct) < rows:
            from .verify import _grain_broken_finding

            result.findings.append(
                _grain_broken_finding(
                    model,
                    list(probe.grain),
                    rows,
                    int(distinct),
                    exact=True,
                    source="declaration",
                    min_rows=min_rows,
                )
            )


def _unit_finding(
    model: str,
    column: str,
    unit: str,
    low: float,
    high: float,
    non_null: int,
    show_values: bool,
    *,
    out_of_range: int | None = None,
) -> DriftFinding:
    if show_values:
        observed = f"its values run from {low:g} to {high:g}"
    else:
        observed = (
            "its observed range is withheld because the column looks like personal data"
        )
    if unit == "fraction":
        rows = (
            ""
            if out_of_range is None
            else f" ({out_of_range} row{'' if out_of_range == 1 else 's'} outside it)"
        )
        detail = (
            f"'{model}.{column}' is declared a fraction (0 to 1), but {observed}"
            f"{rows}; a share computed as a percentage, or a ratio over the wrong "
            "denominator, lands here"
        )
    else:
        detail = (
            f"'{model}.{column}' is declared a percent, but {observed}, all within "
            "0 to 1, which is what a fraction stored as a percent looks like; a "
            "column of genuinely small percentages lands here too, so read it as a "
            "question rather than proof"
        )
    data: dict[str, Any] = {
        "model": model,
        "column": column,
        "declared_unit": unit,
        "non_null_count": non_null,
    }
    if out_of_range is not None:
        data["out_of_range_rows"] = out_of_range
    if show_values:
        data.update({"min": low, "max": high})
    else:
        data["values_withheld"] = True
    return DriftFinding.builtin(
        axis="declaration",
        code=DriftCode.UNIT_OUT_OF_RANGE,
        identifier=model,
        column=column,
        severity="medium",
        detail=detail,
        data=data,
    )


def _date_format_finding(
    model: str, column: str, stated: str, mismatched: int, non_null: int
) -> DriftFinding:
    """A count and the declared format, never the text that failed (#2052)."""

    return DriftFinding.builtin(
        axis="declaration",
        code=DriftCode.DATE_FORMAT_MISMATCH,
        identifier=model,
        column=column,
        severity="medium",
        detail=(
            f"'{model}.{column}' is declared as dates written {stated}, but "
            f"{mismatched} of its {non_null} non-NULL value(s) are not: the text has "
            "another shape, or names a date the calendar does not have. A cast to a "
            "date fails on those rows or returns NULL"
        ),
        data={
            "model": model,
            "column": column,
            "declared_format": stated,
            "non_null_count": non_null,
            "mismatched_rows": mismatched,
        },
    )


def _shown(values: Iterable[Any]) -> str:
    values = list(values)
    head = ", ".join(
        repr(v) if isinstance(v, str) else str(v) for v in values[:_VALUES_SHOWN]
    )
    extra = len(values) - _VALUES_SHOWN
    return head + (f" and {extra} more" if extra > 0 else "")


def _population_finding(
    model: str, rule: PopulationRule, present: int, nulls: int, rows: int
) -> DriftFinding:
    if rule.excludes:
        claim = f"excludes {rule.column} in ({_shown(rule.excludes)})"
        found = f"{present} of its {rows} row(s) still hold an excluded value"
    else:
        claim = f"includes only {rule.column} in ({_shown(rule.includes or ())})"
        found = f"{present} of its {rows} row(s) hold a value outside that list" + (
            f", {nulls} of them NULL" if nulls else ""
        )
    data: dict[str, Any] = {
        "model": model,
        "column": rule.column,
        "row_count": rows,
        "contradicting_rows": present,
    }
    if rule.excludes:
        data["excludes"] = list(rule.excludes)
    else:
        data["includes"] = list(rule.includes or ())
        data["null_rows"] = nulls
    return DriftFinding.builtin(
        axis="declaration",
        code=DriftCode.POPULATION_CONTRADICTED,
        identifier=model,
        column=rule.column,
        severity="high",
        detail=(
            f"'{model}' declares that its population {claim}, but {found}: the "
            "filter the declaration describes is missing from the SQL, or the "
            "declaration no longer describes the model"
        ),
        data=data,
    )


def _judge_additivity(
    probe: _Probe,
    fractions: dict[str, tuple[float, int]],
    result: DeclaredFactsResult,
    checked: dict[str, int],
    prepared: Prepared,
) -> None:
    from ..explore.cumulative import MIN_OBSERVATIONS, reads_cumulative

    model = probe.model.model
    candidate = probe.cumulative
    entity = probe.spellings.get(candidate.entity, candidate.entity)
    temporal = probe.spellings.get(candidate.temporal, candidate.temporal)
    any_verdict = False
    for probed in candidate.measures:
        measure = probe.spellings.get(probed, probed)
        fraction, observations = fractions.get(probed, (0.0, 0))
        verdict = reads_cumulative(fraction, observations)
        if verdict is None:
            result.notes.append(
                f"the declared additivity of {model}.{measure} was not checked: "
                f"only {observations} consecutive observation(s) within "
                f"{entity} ordered by {temporal}, and the "
                f"cumulative detector needs {MIN_OBSERVATIONS}"
            )
            continue
        any_verdict = True
        result.measured.add((model, "additivity", measure.lower()))
        if not verdict:
            continue
        result.findings.append(
            DriftFinding.builtin(
                axis="declaration",
                code=DriftCode.ADDITIVITY_CONTRADICTED,
                identifier=model,
                column=measure,
                severity="medium",
                detail=(
                    f"'{model}.{measure}' is declared additive, but over "
                    f"{observations} consecutive observations within "
                    f"{entity}, ordered by {temporal}, only "
                    f"{fraction:.1%} decreased: it reads as a running total or a "
                    "snapshot, and summing it across rows multiplies the true "
                    "value. Declare it semi_additive, or derive the per-row "
                    "increment"
                ),
                data={
                    "model": model,
                    "column": measure,
                    "entity": entity,
                    "ordered_by": temporal,
                    "observations": observations,
                    "decrease_fraction": fraction,
                },
            )
        )
    if any_verdict:
        checked["additivity"] += 1
    else:
        prepared.dropped["additivity"].append(
            f"{model}: too few observations for the cumulative detector"
        )
