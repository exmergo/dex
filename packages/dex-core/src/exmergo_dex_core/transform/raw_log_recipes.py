"""The staging model a declared raw log calls for (#2113).

A source table declared an append-only log (:mod:`..raw_log`) holds every version of
every record, so a staging model that selects its rows is the wrong model. The delete
rule chooses one of four, and the declaration gives the key, the order and the loads:

===================  ==============================  ==================================
recipe               for                             rows
===================  ==============================  ==================================
``newest_version``   ``none``, ``tombstone``         the newest version of each key
``latest_load``      ``absent_from_full`` where      the latest complete full load
                     ``full: true``
``still_present``    ``absent_from_full`` where      the newest version of each key seen
                     only some loads are full        since the latest complete full load
``latest_slices``    ``absent_from_slice``           the latest complete load of each
                                                     window
===================  ==============================  ==================================

The SQL is in the shipped ``dex_log_*`` and ``dex_payload`` macros, dispatched per
adapter and copied into the project by the plan that first calls them. This module
writes the model that calls them, its YAML, and a unit test of the incremental run.

What maps a payload path to a typed column is the author's to say. Where the shape of
the payload is pinned in the baseline, the paths that hold one type are written as a
first draft.
"""

from __future__ import annotations

import json
import re
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from enum import Enum
from typing import Any

import yaml

from ..cache import ColumnProfile, Dataset
from ..dbt_project import DbtProjectView, SourceFile
from ..guards.pii_meta import stamp_lines
from ..raw_log import (
    DeclaredRawLog,
    DeleteRule,
    OrderBy,
    RawLog,
    RawLogReason,
    unseparated,
)
from ..storage import ExploreStore
from .plans import EditKind, PlanEdit
from .rewrite import _unsampled
from .scaffold import ScaffoldError

__all__ = [
    "RawLogRecipeError",
    "RecipeReason",
    "StagingRecipe",
    "build",
    "declared_logs",
    "log_of",
]

#: The most payload paths a scaffold writes as columns, and names as left out.
MAPPED_PATHS = 200
LISTED_PATHS = 50


class RecipeReason(str, Enum):
    """Why a declared log got no staging model, stable for a host to match on."""

    #: The declaration on disk cannot be read. ``data.declaration_reason_code``
    #: is not repeated: the message carries it.
    DECLARATION_UNREADABLE = "declaration_unreadable"
    #: A column the declaration names is not in the table's profile.
    DECLARED_COLUMN_MISSING = "declared_column_missing"
    #: A payload path the recipes cannot read one value from.
    PAYLOAD_PATH_UNSUPPORTED = "payload_path_unsupported"
    #: The source's relation is not known until dbt renders its schema.
    SOURCE_RELATION_UNRESOLVED = "source_relation_unresolved"
    #: A column of the log has a name the macros use for their own.
    COLUMN_NAME_RESERVED = "column_name_reserved"
    #: The loads relation is a source or a model the project does not have.
    LOADS_RELATION_UNDECLARED = "loads_relation_undeclared"
    LOADS_NOT_SEPARATED = RawLogReason.LOADS_NOT_SEPARATED.value


class RawLogRecipeError(ScaffoldError):
    """A declared raw log the recipes cannot serve. Nothing is planned.

    ``reason_code`` is a :class:`RecipeReason` value; a CLI envelope carries it as
    ``data.reason_code``.
    """

    def __init__(self, message: str, *, reason_code: RecipeReason) -> None:
        super().__init__(message)
        self.reason_code = reason_code.value


@dataclass
class StagingRecipe:
    """One log's model: the edits, the shipped macros they call, and the report."""

    edits: list[PlanEdit]
    macros: list[str]
    #: What the model means, as a plan's ``declarations`` state it: the delete rule
    #: settles which records belong, so nothing has to guess it from the data.
    declaration: dict[str, Any]
    #: What to write in place of the model's YAML where the project already has an
    #: entry for it: the payload's test on its own, and the unit test.
    beside_entry: list[PlanEdit]
    report: dict[str, Any]
    notes: list[str] = field(default_factory=list)


# --- which log a table is ----------------------------------------------------------


def declared_logs(
    view: DbtProjectView | None, edits: Iterable[PlanEdit] = ()
) -> list[DeclaredRawLog]:
    """The raw logs the project declares as ``edits`` leave it, so one plan can
    declare a log and scaffold it."""

    if view is None:
        return []
    from ..dbt_project import (
        definitions,
        raw_logs_from_yaml,
        yaml_documents,
        yaml_source_relations,
    )
    from . import declarations as declarations_mod

    after = declarations_mod.post_change_files(view, list(edits))
    changed = view.model_copy(
        update={
            "files": {
                path: SourceFile(path=path, content=content, sha256="")
                for path, content in after.items()
            }
        }
    )
    defs = definitions(view.root, view.root)
    # The manifest resolved the sources as they were. One this plan moves is wherever
    # the new YAML puts it.
    before = yaml_source_relations(parsed for parsed, _path in yaml_documents(view))
    now = yaml_source_relations(parsed for parsed, _path in yaml_documents(changed))
    for label in before.keys() | now.keys():
        if before.get(label) != now.get(label):
            defs.source_relations.pop(label, None)
    return raw_logs_from_yaml(changed, defs)


def log_of(
    dataset: Dataset, logs: Sequence[DeclaredRawLog], live: Sequence[str]
) -> DeclaredRawLog | None:
    """The declaration on ``dataset``, or ``None``.

    By relation. One whose schema only dbt can render has none until the project is
    compiled. Where it names this table it is refused, not taken for it: dbt could
    read another relation than the one profiled."""

    from ..maintain.raw_logs import resolve

    for log in logs:
        if log.relation is not None and resolve(log.relation, live) == (
            dataset.identifier
        ):
            return log
    table = dataset.identifier.split(".")[-1].lower()
    for log in logs:
        if log.relation is None and log.table.lower() == table:
            raise RawLogRecipeError(
                f"{log.label} is declared a raw log and its schema is only known once "
                f"dbt renders it, so it cannot be told whether it is "
                f"{dataset.identifier}. Compile the project (`dbt parse`), then "
                "scaffold",
                reason_code=RecipeReason.SOURCE_RELATION_UNRESOLVED,
            )
    return None


# --- writing names and literals ----------------------------------------------------

_PLAIN = re.compile(r"[A-Za-z_][A-Za-z0-9_]*\Z")
#: Words every dialect, or enough of them, reads as syntax. sqlglot lists the
#: reserved words of only some dialects.
_KEYWORDS = frozenset(
    {
        "all",
        "and",
        "as",
        "asc",
        "by",
        "case",
        "check",
        "column",
        "cross",
        "current",
        "default",
        "desc",
        "distinct",
        "else",
        "end",
        "except",
        "exists",
        "false",
        "for",
        "from",
        "full",
        "grant",
        "group",
        "having",
        "in",
        "inner",
        "intersect",
        "into",
        "is",
        "join",
        "left",
        "like",
        "limit",
        "not",
        "null",
        "of",
        "offset",
        "on",
        "or",
        "order",
        "outer",
        "partition",
        "primary",
        "references",
        "right",
        "row",
        "rows",
        "select",
        "set",
        "table",
        "then",
        "to",
        "true",
        "union",
        "unique",
        "user",
        "using",
        "when",
        "where",
        "window",
        "with",
    }
)


def _sql_name(name: str, dialect: str | None, *, physical: bool) -> str:
    """``name`` as SQL text: bare where the warehouse resolves it so, else quoted.
    ``physical`` says it is spelled as the warehouse stores it."""

    from ..reserved_words import reserved_column_names

    known = dialect or "duckdb"
    folds_up = known == "snowflake"
    reserved = name.lower() in _KEYWORDS or bool(reserved_column_names(known, [name]))
    if _PLAIN.match(name) and not reserved:
        folded = name.upper() if folds_up else name.lower()
        if not physical or name == folded or known not in _FOLDING:
            return name
    import sqlglot.expressions as exp

    spelled = name.upper() if folds_up and not physical else name
    return exp.to_identifier(spelled, quoted=True).sql(dialect=known)


#: The warehouses where a bare name is folded, so another case has to be quoted.
_FOLDING = frozenset({"snowflake", "postgres"})


def _jinja(text: str) -> str:
    """``text`` as a Jinja string literal."""

    if "'" not in text and "\\" not in text and "\n" not in text:
        return f"'{text}'"
    escaped = text.replace("\\", "\\\\").replace('"', '\\"').replace("\n", "\\n")
    return f'"{escaped}"'


def _jinja_list(items: Iterable[str]) -> str:
    return "[" + ", ".join(items) + "]"


def _keys(path: str) -> list[str] | None:
    """The keys of a declared ``payload_path``: ``a.b``, or ``$.a."b.c"``. ``None``
    where it does not name one value (an array, a map)."""

    from ..adapters.json_shape import KEY
    from ..explore.json_shape import parse_path

    if not path.startswith("$"):
        parts = path.split(".")
        simple = all(parts) and "[" not in path and "*" not in path
        return parts if simple and _readable(parts) else None
    try:
        segments = parse_path(path)
    except ValueError:
        return None
    if not segments or not all(s.startswith(KEY) for s in segments):
        return None
    keys = [s.removeprefix(KEY) for s in segments]
    return keys if _readable(keys) else None


def _readable(keys: Iterable[str]) -> bool:
    """Whether every dialect's path can spell the keys: a double quote, a backslash or
    a control character inside one is escaped differently on each, or on some not at
    all."""

    return not any(re.search(r'["\\\x00-\x1f]', key) for key in keys)


def _value_call(parsed: str, keys: Sequence[str], kind: str) -> str:
    listed = _jinja_list(_jinja(key) for key in keys)
    return f"dex_payload_value({parsed}, {listed}, '{kind}')"


# --- the model ---------------------------------------------------------------------

#: How each warehouse replaces the rows a run returns. The rows are one per unique
#: key, so a merge and a delete with an insert leave the same table.
_STRATEGIES = {
    "bigquery": "merge",
    "snowflake": "merge",
    "databricks": "merge",
    "trino": "merge",
    "clickhouse": "delete_insert",
}


#: The names the macros add to a log's rows.
_INTERNAL = re.compile(
    r"dex_(version|gone|held|slice|read|load_id|load_start|last_seen"
    r"|(value|settled)_\d+)\Z"
)


@dataclass
class _Log:
    """A declared log with every name settled for the warehouse it is on."""

    declared: DeclaredRawLog
    raw: RawLog
    dataset: Dataset
    dialect: str | None
    loads_columns: Mapping[str, ColumnProfile]

    def __post_init__(self) -> None:
        self.columns = {c.name.lower(): c for c in self.dataset.columns}
        if own := sorted(name for name in self.columns if _INTERNAL.match(name)):
            raise RawLogRecipeError(
                f"{self.declared.label} has column(s) {', '.join(own)}, names the "
                "dex_log macros use for their own; stage the log by hand, or rename "
                "them in a view the source reads",
                reason_code=RecipeReason.COLUMN_NAME_RESERVED,
            )
        missing = sorted(
            {n for _f, n in self.raw.columns() if n.lower() not in self.columns}
        )
        if missing:
            raise RawLogRecipeError(
                f"{self.declared.label} is declared a raw log with "
                f"{', '.join(missing)}, which its profile does not hold. Correct the "
                "declaration, or run `explore profile` on it again where the table "
                "changed",
                reason_code=RecipeReason.DECLARED_COLUMN_MISSING,
            )

    def name(self, column: str) -> str:
        return _sql_name(self.columns[column.lower()].name, self.dialect, physical=True)

    def loads_name(self, column: str) -> str:
        held = self.loads_columns.get(column.lower())
        return _sql_name(
            held.name if held else column, self.dialect, physical=held is not None
        )

    @property
    def key(self) -> list[str]:
        return [self.name(column) for column in self.raw.key]

    @property
    def source(self) -> str:
        return f"source('{self.declared.source_name}', '{self.declared.table}')"

    def order(self, taken: set[str]) -> _Order:
        """The declared order as the macros take it. A step a row can lack is settled
        (``dex_log_versions``): every step before the one that says when the row was
        observed, or, where the log does not say, a first column, and always a payload
        path, which a delete with no payload lacks."""

        steps = self.raw.order
        observed = (self.raw.observed_at or "").lower()
        at = next(
            (i for i, s in enumerate(steps) if observed and _lower(s) == observed), None
        )
        out = _Order()
        for index, step in enumerate(steps):
            if at is not None:
                settled = index < at or step.column is None
            elif observed:
                settled = True
            else:
                settled = step.column is None or (index == 0 and len(steps) > 1)
            value = self._step(step)
            if not settled:
                out.steps.append(value)
                if step.column is not None:
                    out.arrival.append(value)
                continue
            keys = (
                [step.column]
                if step.column is not None
                else _path_keys(step, self.declared.label)
            )
            name = _free(f"version_{_column_name(keys)}", taken)
            out.settle[name] = value
            if (at is not None and index < at) or at is None:
                out.outranks |= step.column is None or step.column.lower() not in {
                    key.lower() for key in self.raw.key
                }
            out.settled[name] = step
            out.steps.append(f"'dex_settled_{len(out.settle)}'")
        if observed and at is None:
            out.arrival.insert(0, _jinja(self.name(self.raw.observed_at or "")))
        return out

    def _step(self, step: OrderBy) -> str:
        if step.column is not None:
            return _jinja(self.name(step.column))
        keys = _path_keys(step, self.declared.label)
        parsed = f"dex_payload({_jinja(self.name(self.raw.payload or ''))})"
        return _value_call(parsed, keys, step.type.value if step.type else "")

    def gone(self) -> str | None:
        """The rows that are deletes, or ``None`` where the log marks none."""

        operation = self.raw.operation
        if operation is None:
            return None
        return self._holds(self.name(operation.column), operation.delete)

    def _holds(self, column: str, values: Sequence[Any]) -> str:
        import sqlglot.expressions as exp

        written = [exp.convert(v).sql(dialect=self.dialect) for v in values]
        if len(written) == 1:
            return f"{column} = {written[0]}"
        return f"{column} in ({', '.join(written)})"

    def loads_where(self, *conditions: Any) -> str | None:
        """Every condition on the loads relation, together, as SQL."""

        return (
            " and ".join(
                self._holds(self.loads_name(name), values)
                for condition in conditions
                if isinstance(condition, dict)
                for name, values in condition.items()
            )
            or None
        )


@dataclass
class _Order:
    """The order as Jinja: its steps, those settled by name, and what says in which
    order rows arrived."""

    steps: list[str] = field(default_factory=list)
    settle: dict[str, str] = field(default_factory=dict)
    settled: dict[str, OrderBy] = field(default_factory=dict)
    arrival: list[str] = field(default_factory=list)
    #: Whether something that changes between a record's versions comes before when it
    #: was observed, so an older version can be observed later.
    outranks: bool = False


def _lower(step: OrderBy) -> str | None:
    return step.column.lower() if step.column is not None else None


def _path_keys(step: OrderBy, label: str) -> list[str]:
    keys = _keys(step.payload_path or "")
    if keys is None:
        raise RawLogRecipeError(
            f"{label} orders its versions by payload_path {step.payload_path}, which "
            "does not name one value: write keys, as customer.updated_at, or "
            '$.customer."updated.at" where a key holds a dot',
            reason_code=RecipeReason.PAYLOAD_PATH_UNSUPPORTED,
        )
    return keys


def _plain(name: str) -> str:
    """``name`` as one every warehouse reads bare."""

    out = re.sub(r"\W", "_", name, flags=re.ASCII)
    return f"_{out}" if out[:1].isdigit() else out


def _free(name: str, taken: set[str]) -> str:
    out, at = name, 2
    while out.lower() in taken:
        out, at = f"{name}_{at}", at + 1
    taken.add(out.lower())
    return out


def build(
    dataset: Dataset,
    log: DeclaredRawLog,
    *,
    logs: Sequence[DeclaredRawLog],
    datasets: Sequence[Dataset],
    view: DbtProjectView,
    edits: Sequence[PlanEdit],
    store: ExploreStore,
    connector: str | None,
) -> StagingRecipe:
    """The staging model ``log`` calls for, or :class:`RawLogRecipeError`."""

    raw = log.raw_log
    if raw is None:
        raise RawLogRecipeError(
            f"{log.label} declares a raw log dex cannot read ({log.reason_code}): "
            f"{log.problem}",
            reason_code=RecipeReason.DECLARATION_UNREADABLE,
        )
    if why := unseparated(logs).get(log.label):
        raise RawLogRecipeError(why, reason_code=RecipeReason.LOADS_NOT_SEPARATED)
    if raw.loads is not None and raw.deletes in (
        DeleteRule.ABSENT_FROM_FULL,
        DeleteRule.ABSENT_FROM_SLICE,
    ):
        _refuse_unknown_loads(log, raw, view, edits)
    from ..adapters import get_dialect

    # MotherDuck speaks DuckDB: a connector's name is not always its dialect's.
    dialect = get_dialect(connector) if connector else None
    named = _Log(log, raw, dataset, dialect, _loads_columns(log, datasets))

    table = dataset.identifier.split(".")[-1]
    model = f"stg_{table}"
    taken = set(named.columns)
    columns = [_sql_name(c.name, dialect, physical=True) for c in dataset.columns]
    order = named.order(taken)
    settle = ", ".join(f"'{name}': {value}" for name, value in order.settle.items())
    common: dict[str, str | None] = {
        "log": named.source,
        "key": _jinja_list(_jinja(k) for k in named.key),
        "order": _jinja_list(order.steps),
        "columns": _jinja_list(_jinja(c) for c in columns),
        "settle": f"{{{settle}}}" if settle else None,
        "arrival": _jinja_list(order.arrival) if settle and order.arrival else None,
    }
    plan = _choose(named, common, taken)
    # Only the model an incremental run reads back has to keep them.
    settled = list(order.settle) if plan.materialized == "incremental" else []
    if plan.slice:
        settled = []

    deleted = None
    if plan.recipe == "newest_version" and (gone := named.gone()):
        deleted = (
            _free("is_deleted", taken),
            f"case when {gone} then true else false end",
        )
    parsed = _free(_plain(raw.payload) + "_json", taken) if raw.payload else None
    mapping = _mapping(store, dataset, raw.payload, taken) if parsed else _Mapping()

    sql = _model_sql(plan, named, [*columns, *settled], deleted, parsed, mapping)
    unit_test, owed = _unit_test(model, plan, named, deleted, order)
    macros = [*plan.macros, *(["dex_payload"] if raw.payload else [])]
    document, combined = _model_yaml(
        model, plan, named, settled, deleted, parsed, mapping, unit_test
    )
    if combined:
        macros.append("dex_unique_combination")

    notes = list(plan.notes)
    if owed:
        notes.append(f"{model}: {owed}")
    report: dict[str, Any] = {
        "table": dataset.identifier,
        "declared_on": log.label,
        "model": model,
        "recipe": plan.recipe,
        "deletes": raw.deletes.value,
        "materialized": plan.materialized,
        "unique_key": plan.unique_key,
        "macros": macros,
        "payload_columns": [entry.name for entry in mapping.columns],
        "payload_paths_unmapped": mapping.unmapped,
        "payload_shape": mapping.source,
        "incremental_unit_test": (
            "not_applicable"
            if plan.materialized != "incremental"
            else ("owed" if unit_test is None else "written")
        ),
    }
    if deleted:
        report["deleted_flag"] = deleted[0]
    return StagingRecipe(
        edits=[
            PlanEdit(
                path=f"models/staging/{model}.sql",
                kind=EditKind.MODEL_SQL,
                new_content=sql,
            ),
            PlanEdit(
                path=f"models/staging/{model}.yml",
                kind=EditKind.SCHEMA_YML,
                new_content=document,
            ),
        ],
        macros=macros,
        beside_entry=_beside_entry(model, view, named, parsed, unit_test),
        declaration=_declaration(model, plan, named, deleted),
        report=report,
        notes=notes,
    )


def _refuse_unknown_loads(
    log: DeclaredRawLog,
    raw: RawLog,
    view: DbtProjectView,
    edits: Sequence[PlanEdit],
) -> None:
    """Refuse a loads relation the project does not have. dbt would, later and
    without naming the declaration."""

    from pathlib import PurePosixPath

    from ..dbt_project import _list_of
    from . import declarations as declarations_mod

    assert raw.loads is not None  # noqa: S101
    after = declarations_mod.post_change_files(view, list(edits))
    if raw.loads.names_a_model:
        stems = {PurePosixPath(p).stem for p in after if p.endswith((".sql", ".csv"))}
        known = (
            raw.loads.name in stems
            or raw.loads.name in _named_models(after)
            or raw.loads.name in _package_models(view)
        )
    else:
        known = False
        for path, content in after.items():
            if not path.endswith((".yml", ".yaml")):
                continue
            try:
                parsed = yaml.safe_load(content)
            except yaml.YAMLError:
                continue
            for source in (
                _list_of((parsed or {}).get("sources"))
                if isinstance(parsed, dict)
                else ()
            ):
                if isinstance(source, dict):
                    known = known or any(
                        isinstance(table, dict)
                        and f"{source.get('name')}.{table.get('name')}"
                        == raw.loads.name
                        for table in _list_of(source.get("tables"))
                    )
    if not known:
        what = "model" if raw.loads.names_a_model else "source"
        raise RawLogRecipeError(
            f"{log.label} reads its complete loads from {raw.loads.relation}, a "
            f"{what} this project does not have; declare it, then scaffold",
            reason_code=RecipeReason.LOADS_RELATION_UNDECLARED,
        )


def _package_models(view: DbtProjectView) -> set[str]:
    """The models installed packages bring, as the manifest lists them."""

    return {
        str(node.get("name"))
        for node in ((view.manifest or {}).get("nodes") or {}).values()
        if isinstance(node, dict)
        and node.get("resource_type") in ("model", "seed", "snapshot")
        and node.get("package_name") != view.project_name
    }


def _named_models(files: Mapping[str, str]) -> set[str]:
    """Models only a versioned entry names (``runs`` built from ``runs_v2.sql``)."""

    from ..dbt_project import _list_of

    out: set[str] = set()
    for path, content in files.items():
        if not path.endswith((".yml", ".yaml")):
            continue
        try:
            parsed = yaml.safe_load(content)
        except yaml.YAMLError:
            continue
        for entry in _list_of(parsed.get("models")) if isinstance(parsed, dict) else ():
            if isinstance(entry, dict) and entry.get("versions"):
                out.add(str(entry.get("name")))
    return out


def _loads_columns(
    log: DeclaredRawLog, datasets: Sequence[Dataset]
) -> dict[str, ColumnProfile]:
    """The loads relation's columns where it was profiled, by lowered name."""

    from ..maintain.raw_logs import resolve

    found = resolve(log.loads_relation, [d.identifier for d in datasets])
    for dataset in datasets:
        if dataset.identifier == found:
            return {c.name.lower(): c for c in dataset.columns}
    return {}


@dataclass
class _Plan:
    """The recipe chosen, and the macro call that is its rows."""

    recipe: str
    materialized: str
    macros: list[str]
    call: str
    comment: list[str]
    unique_key: list[str] = field(default_factory=list)
    slice: str | None = None
    hook: str | None = None
    notes: list[str] = field(default_factory=list)


def _call(macro: str, arguments: Mapping[str, str | None], indent: str = "    ") -> str:
    lines = [f"{indent}    {k}={v}" for k, v in arguments.items() if v is not None]
    return f"{macro}(\n" + ",\n".join(lines) + f"\n{indent})"


_EXISTING = "this if is_incremental() else none"


def _choose(log: _Log, common: dict[str, str | None], taken: set[str]) -> _Plan:
    raw = log.raw
    gone = log.gone()
    gone_argument = _jinja(gone) if gone else None
    observed = _jinja(log.name(raw.observed_at)) if raw.observed_at else None
    label = log.declared.label

    if raw.deletes in (DeleteRule.NONE, DeleteRule.TOMBSTONE):
        incremental = observed is not None
        arguments: dict[str, str | None] = {**common, "gone": gone_argument}
        if incremental:
            arguments |= {
                "observed_at": observed,
                "lookback_days": "3",
                "existing": _EXISTING,
            }
        comment = [f"The newest version of each record in {label}, an append-only log."]
        if gone:
            comment += [
                "A deleted record stays, flagged: dropping it would let an older",
                "version that lands late bring it back.",
            ]
        if incremental:
            comment += [
                "lookback_days has to be longer than a row can take to land after it",
                "was observed. A row later than that needs a --full-refresh.",
            ]
        notes = (
            []
            if incremental
            else [
                f"{label} declares no observed_at, the column saying when the loader "
                "saw a row, so its staging model is rebuilt in full on every run; "
                "declare it and scaffold again for an incremental model"
            ]
        )
        return _Plan(
            "newest_version",
            "incremental" if incremental else "table",
            ["dex_log_versions", "dex_log_newest"],
            _call("dex_log_newest", arguments),
            comment,
            unique_key=log.key if incremental else [],
            notes=notes,
        )

    loads = raw.loads
    assert loads is not None  # noqa: S101
    ledger: dict[str, str | None] = {
        "load": _jinja(log.name(raw.load or "")),
        "loads": loads.relation,
        "load_id": _jinja(log.loads_name(loads.id)),
        "started_at": _jinja(log.loads_name(loads.started_at)),
    }
    if raw.deletes is DeleteRule.ABSENT_FROM_FULL:
        complete = _jinja(
            log.loads_where(loads.match, loads.complete, loads.full) or "true"
        )
        if loads.full is True:
            return _Plan(
                "latest_load",
                "table",
                ["dex_log_versions", "dex_log_latest_load"],
                _call(
                    "dex_log_latest_load",
                    {**common, **ledger, "complete": complete, "gone": gone_argument},
                ),
                [
                    f"The latest complete load of {label}. Every load rewrites it, so",
                    "a record that load does not hold is gone. Keep this a table: a",
                    "merge would never remove it.",
                ],
            )
        match = log.loads_where(loads.match)
        return _Plan(
            "still_present",
            "table",
            ["dex_log_versions", "dex_log_still_present"],
            _call(
                "dex_log_still_present",
                {
                    **common,
                    **ledger,
                    "full": complete,
                    "match": _jinja(match) if match and not observed else None,
                    "gone": gone_argument,
                    "observed_at": observed,
                },
            ),
            [
                f"The newest version of each record in {label} seen since its latest",
                "complete full load started. Until there is one, every record stays.",
                "Keep this a table: a merge would never remove a record that is gone.",
            ],
        )

    window = _jinja(log.loads_name(loads.window or ""))
    complete = _jinja(log.loads_where(loads.match, loads.complete) or "true")
    name = _free("load_window", taken)
    reads = {**ledger, "window": window, "complete": complete}
    arguments = {**common, **reads, "slice": f"'{name}'", "gone": gone_argument}
    hook_arguments = ", ".join(f"{k}={v}" for k, v in arguments.items() if v)
    return _Plan(
        "latest_slices",
        "incremental",
        ["dex_log_versions", "dex_log_latest_slices"],
        _call(
            "dex_log_latest_slices",
            {**arguments, "existing": _EXISTING},
        ),
        [
            f"The latest complete load of each window of {label}. A run reads the",
            "windows loaded again since the last one, and the post-hook removes the",
            "rows their earlier loads left. Keep the two together: the merge alone",
            "would count a withdrawn row for ever.",
        ],
        unique_key=[name, *log.key],
        slice=name,
        hook="{{ dex_log_drop_superseded(this, " + hook_arguments + ") }}",
    )


def _model_sql(
    plan: _Plan,
    log: _Log,
    columns: list[str],
    deleted: tuple[str, str] | None,
    parsed: str | None,
    mapping: _Mapping,
) -> str:
    config = [f"materialized='{plan.materialized}'"]
    if plan.materialized == "incremental":
        strategy = _STRATEGIES.get(log.dialect or "", "delete+insert")
        config += [
            f"incremental_strategy='{strategy}'",
            "unique_key=" + _jinja_list(_jinja(k) for k in plan.unique_key),
            # A column added here would stay NULL on every row already loaded.
            "on_schema_change='fail'",
        ]
    if plan.hook:
        config.append(f"post_hook={_jinja(plan.hook)}")
    out = ["{{ config(", *(f"    {line}," for line in config), ") }}", ""]
    out += [f"-- {line}" for line in plan.comment]
    out += [
        "with records as (",
        f"    select * from {{{{ {plan.call} }}}} as dex_log",  # noqa: S608
        ")",
    ]
    source = "records"
    if parsed:
        payload = _jinja(log.name(log.raw.payload or ""))
        out[-1] += ","
        out += [
            "",
            "parsed as (",
            "    select",
            "        records.*,",
            f"        {{{{ dex_payload({payload}) }}}} as {parsed}",
            "    from records",
            ")",
        ]
        source = "parsed"
    outputs = [*columns, *([plan.slice] if plan.slice else [])]
    if deleted:
        outputs.append(f"{deleted[1]} as {deleted[0]}")
    if parsed:
        outputs.append(parsed)
    outputs += [
        f"{{{{ {_value_call(_jinja(parsed or ''), entry.keys, entry.kind)} }}}} "
        f"as {entry.name}"
        for entry in mapping.columns
    ]
    out += ["", "select", ",\n".join(f"    {line}" for line in outputs)]
    if parsed:
        out += [f"    {line}" for line in mapping.comments(parsed)]
    out += [f"from {source}", ""]
    return "\n".join(out)


# --- the payload's first draft of columns --------------------------------------------


@dataclass(frozen=True)
class _Mapped:
    name: str
    keys: tuple[str, ...]
    kind: str


@dataclass
class _Mapping:
    columns: list[_Mapped] = field(default_factory=list)
    listed: list[str] = field(default_factory=list)
    unmapped: int = 0
    #: ``baseline`` where a pinned shape was read, else ``not_pinned``.
    source: str = "not_pinned"

    def comments(self, parsed: str) -> list[str]:
        if self.source == "not_pinned":
            # A Jinja comment: dbt would render the call in a SQL one.
            return [
                "{# Map the payload's paths to typed columns here, for example:",
                "   , {{ dex_payload_value('" + parsed + "', ['customer', 'id'], "
                "'string') }} as customer_id #}",
            ]
        if not self.unmapped:
            return []
        out = [
            f"-- {self.unmapped} path(s) were left for you: an array, a map, or more "
            "than one type"
        ]
        out += [f"--   {path}" for path in self.listed]
        if len(self.listed) < self.unmapped:
            out.append(f"--   and {self.unmapped - len(self.listed)} more")
        return out


_KINDS = {"string": "string", "number": "number", "boolean": "boolean"}
#: A path safe to write in a SQL comment dbt renders.
_COMMENTABLE = re.compile(r"[A-Za-z0-9_$.\[\]*\" -]+\Z")


def _mapping(
    store: ExploreStore, dataset: Dataset, payload: str | None, taken: set[str]
) -> _Mapping:
    """The payload paths as columns, from the shape pinned in the baseline."""

    from ..adapters.json_shape import KEY
    from ..errors import DexError
    from ..explore.json_shape import render_path

    # A host's store need not hold baselines.
    load = getattr(store, "load_snapshot", None)
    try:
        snapshot = load() if load is not None else None
    except (DexError, ValueError, OSError):
        snapshot = None
    shape = next(
        (
            s
            for s in (snapshot.warehouse.shapes if snapshot is not None else ())
            if s.relation.lower() == dataset.identifier.lower()
            and s.column.lower() == (payload or "").lower()
        ),
        None,
    )
    if shape is None:
        return _Mapping()
    out = _Mapping(source="baseline")
    left: list[str] = []
    covered: list[tuple[str, ...]] = []
    tree = shape.tree()
    # An object whose own fields are listed is read through them.
    parents = {
        path[:-1] for path in tree if path and render_path(path[:-1]) not in shape.maps
    }
    for segments, entry in sorted(tree.items()):
        if not segments or any(segments[: len(c)] == c for c in covered):
            continue
        kinds = set(entry.types) - {"null"}
        if kinds == {"object"} and segments in parents:
            continue
        kind = _KINDS.get(next(iter(kinds))) if len(kinds) == 1 else None
        if (
            kind is None
            or not all(s.startswith(KEY) for s in segments)
            or not _readable(s.removeprefix(KEY) for s in segments)
            or len(out.columns) >= MAPPED_PATHS
        ):
            covered.append(segments)
            left.append(render_path(segments))
            continue
        keys = tuple(s.removeprefix(KEY) for s in segments)
        out.columns.append(_Mapped(_free(_column_name(keys), taken), keys, kind))
    out.unmapped = len(left)
    out.listed = [p for p in left if _COMMENTABLE.match(p)][:LISTED_PATHS]
    return out


def _column_name(keys: Sequence[str]) -> str:
    text = "_".join(keys)
    text = re.sub(r"(?<=[a-z0-9])(?=[A-Z])", "_", text)
    text = re.sub(r"[^A-Za-z0-9]+", "_", text).strip("_").lower()
    if not text or text[0].isdigit() or _reserved_anywhere(text):
        text = f"payload_{text}".rstrip("_")
    return text[:120]


def _reserved_anywhere(name: str) -> bool:
    from ..reserved_words import reserved_column_names

    return name in _KEYWORDS or any(
        reserved_column_names(dialect, [name])
        for dialect in ("duckdb", "bigquery", "redshift", "trino")
    )


# --- the YAML ------------------------------------------------------------------------


def _tests(*specs: dict[str, Any]) -> str:
    rendered = [
        yaml.safe_dump(s, default_flow_style=True, width=10_000).strip() for s in specs
    ]
    return f"data_tests: [{', '.join(rendered)}]"


def _model_yaml(
    model: str,
    plan: _Plan,
    log: _Log,
    settled: Sequence[str],
    deleted: tuple[str, str] | None,
    parsed: str | None,
    mapping: _Mapping,
    unit_test: list[str] | None,
) -> tuple[str, bool]:
    """The model's YAML, and whether it calls ``dex_unique_combination``."""

    from ..explore.profile import detect_pii

    keys = {name.lower() for name in log.raw.key}
    personal_key = any(log.columns[name].pii is not None for name in keys)
    payload = log.columns[log.raw.payload.lower()] if log.raw.payload else None
    flags = {
        entry.name: flag
        for entry in mapping.columns
        if (
            flag := detect_pii(
                entry.name, "VARCHAR" if entry.kind == "string" else entry.kind
            )
        )
    }
    flagged = bool(flags) or any(c.pii for c in log.dataset.columns)
    grain = [*([plan.slice] if plan.slice else []), *log.key]

    lines = ["version: 2", "", "models:", f"  - name: {model}"]
    if flagged:
        lines += stamp_lines("    ")
    combined = len(grain) > 1
    if combined:
        lines.append(
            "    "
            + _tests(
                _unsampled(
                    "dex_unique_combination",
                    personal=personal_key,
                    arguments={"columns": grain},
                )
            )
        )
    lines.append("    columns:")

    def column(name: str, category: str | None = None, *, quote: bool = False) -> None:
        lines.append(f"      - name: {json.dumps(name) if quote else name}")
        if quote:
            lines.append("        quote: true")
        if category is not None:
            lines.extend(stamp_lines("        ", category))

    for held in log.dataset.columns:
        personal = held.pii is not None
        spelled = _sql_name(held.name, log.dialect, physical=True)
        column(
            held.name,
            held.pii.category.value if held.pii is not None else None,
            quote=spelled != held.name,
        )
        # A one-column key is the declared grain, which renders both its tests.
        if combined and held.name.lower() in keys:
            lines.append("        " + _tests(_unsampled("not_null", personal=personal)))
    if plan.slice:
        column(plan.slice)
        lines.append(
            "        description: The window the row was read in, by the load that "
            "wrote it."
        )
    for name in settled:
        column(name)
        lines.append(
            "        description: What orders this version, or for a row without it "
            "the newest seen before it. The next run reads it back."
        )
    if deleted:
        column(deleted[0])
        lines.append(
            "        description: True where the record's newest version is a delete. "
            "Filter on it to count records that exist."
        )
        lines.append("        " + _tests(_unsampled("not_null")))
    if parsed and payload is not None:
        column(parsed, payload.pii.category.value if payload.pii is not None else None)
        lines.append(
            "        description: The payload, parsed. NULL where there is none; the "
            "test fails where there is one and it did not parse."
        )
        lines.append(
            "        "
            + _tests(
                _unsampled(
                    "dex_payload_parsed",
                    arguments={"payload": log.name(payload.name)},
                )
            )
        )
    for entry in mapping.columns:
        flag = flags.get(entry.name)
        column(entry.name, flag.category.value if flag else None)
    if unit_test:
        lines += ["", "unit_tests:", *unit_test]
    return "\n".join(lines) + "\n", combined


def _declaration(
    model: str, plan: _Plan, log: _Log, deleted: tuple[str, str] | None
) -> dict[str, Any]:
    label, raw = log.declared.label, log.raw
    keys = [log.columns[name.lower()].name for name in raw.key]
    rule = {
        "newest_version": f"Every record of {label}, deleted ones included"
        if deleted
        else f"Every record of {label}",
        "latest_load": f"The records in the latest complete load of {label}",
        "still_present": (
            f"The records of {label} seen since its latest complete full load started; "
            "all of them until there is one"
        ),
        "latest_slices": (
            f"The records in the latest complete load of each window of {label}"
        ),
    }[plan.recipe]
    return {
        "model": model,
        "description": _describe(plan, log, deleted),
        "grain": [*([plan.slice] if plan.slice else []), *keys],
        "population": {"rule": f"{rule}."},
        "columns": {name: {"role": "key"} for name in keys},
        "assumptions": [
            {
                "decision": "Which records belong",
                "chosen": rule,
                "evidence": "contract",
                "detail": f"{label} declares deletes: {raw.deletes.value}",
                "column": keys[0],
            }
        ],
    }


def _beside_entry(
    model: str,
    view: DbtProjectView,
    log: _Log,
    parsed: str | None,
    unit_test: list[str] | None,
) -> list[PlanEdit]:
    out = []
    if parsed and view.test_paths:
        payload = log.name(log.raw.payload or "")
        out.append(
            PlanEdit(
                path=f"{view.test_paths[0].rstrip('/')}/{model}_payload_parsed.sql",
                kind=EditKind.TEST_SQL,
                new_content=(
                    "{{ config(fail_calc='coalesce(sum(unparsed_rows), 0)', "  # noqa: S608
                    "meta={'disable_test_samples': true}) }}\n\n"
                    "-- Fails with the count of rows whose payload did not parse.\n"
                    "select unparsed_rows\n"
                    "from (\n"
                    "    select count(*) as unparsed_rows\n"
                    f"    from {{{{ ref('{model}') }}}}\n"
                    f"    where {payload} is not null and {parsed} is null\n"
                    ") as counted\n"
                    "where unparsed_rows > 0\n"
                ),
            )
        )
    if unit_test:
        lines = ["version: 2", "", "unit_tests:", *unit_test]
        out.append(
            PlanEdit(
                path=f"models/staging/{model}.yml",
                kind=EditKind.SCHEMA_YML,
                new_content="\n".join(lines) + "\n",
            )
        )
    return out


def _describe(plan: _Plan, log: _Log, deleted: tuple[str, str] | None) -> str:
    label = log.declared.label
    said = {
        "newest_version": f"One row per record of {label}, its newest version.",
        "latest_load": f"One row per record in the latest complete load of {label}.",
        "still_present": (
            f"One row per record of {label} seen since its latest complete full load "
            "started, its newest version."
        ),
        "latest_slices": (
            f"One row per window and record of {label}, from the window's latest "
            "complete load."
        ),
    }[plan.recipe]
    return said + (f" Deleted records stay, with {deleted[0]} true." if deleted else "")


# --- the unit test of the incremental run ---------------------------------------------


def _value(data_type: str, step: int) -> Any:
    """A value of ``data_type`` that grows with ``step``, or ``None`` for a type this
    writes no literal of."""

    from .test_scaffold import _ordered_value

    upper = data_type.upper()
    if any(m in upper for m in ("[", "ARRAY", "STRUCT", "MAP", "INTERVAL", "TUPLE")):
        return None
    if (found := _ordered_value(data_type, step)) is not None:
        return found
    if "UUID" in upper:
        return f"00000000-0000-0000-0000-00000000000{step}"
    if any(m in upper for m in ("CHAR", "TEXT", "STRING")):
        return f"example_{step}"
    return None


def _select(row: Mapping[str, tuple[Any, str | None]]) -> str:
    """One typed row. A value with no type is written as the literal it is."""

    from .test_scaffold import _sql_literal

    out = []
    for name, (value, data_type) in row.items():
        if data_type is None:
            text = (
                ("true" if value else "false")
                if isinstance(value, bool)
                else str(value)
                if isinstance(value, int)
                else "'" + str(value).replace("'", "''") + "'"
            )
            out.append(f"{text} as {name}")
        else:
            out.append(f"{_sql_literal(value, data_type)} as {name}")
    return "select " + ", ".join(out)


def _given(
    name: str, rows: Sequence[Mapping[str, tuple[Any, str | None]]]
) -> list[str]:
    body = " union all\n".join(_select(row) for row in rows).split("\n")
    return [
        f"      - input: {name}",
        "        format: sql",
        "        rows: |",
        *(f"          {line}" for line in body),
    ]


def _unit_test(
    model: str,
    plan: _Plan,
    log: _Log,
    deleted: tuple[str, str] | None,
    order: _Order,
) -> tuple[list[str] | None, str | None]:
    """A dbt unit test of the run after the first, or why there is none."""

    if plan.materialized != "incremental":
        return None, None
    raw = log.raw
    needed = [*raw.key, *(s.column for s in raw.order if s.column)]
    needed += [n for n in (raw.observed_at, raw.load) if n]
    if any(_value(log.columns[n.lower()].data_type, 1) is None for n in needed):
        return None, (
            "no unit test of the incremental run was written, because a column it "
            "turns on has a type dex writes no example of; write one with `transform "
            f"test --scaffold {model}`"
        )

    def row(record: int, version: int, **fixed: int) -> dict[str, tuple[Any, str]]:
        """A log row: ``record`` picks the key, ``version`` everything that orders."""

        out: dict[str, tuple[Any, str]] = {}
        keys = {n.lower() for n in raw.key}
        for held in log.dataset.columns:
            lowered = held.name.lower()
            step = record if lowered in keys else fixed.get(lowered, version)
            out[log.name(held.name)] = (_value(held.data_type, step), held.data_type)
        if raw.payload:
            held = log.columns[raw.payload.lower()]
            body: dict[str, Any] = {}
            for order in raw.order:
                if order.payload_path and order.type:
                    at = body
                    *parents, last = _path_keys(order, log.declared.label)
                    for parent in parents:
                        at = at.setdefault(parent, {})
                    at[last] = _json_value(order.type.value, version)
            out[log.name(held.name)] = (json.dumps(body), held.data_type)
        if raw.operation:
            held = log.columns[raw.operation.column.lower()]
            deletes = {str(marker).lower() for marker in raw.operation.delete}
            kept = (_value(held.data_type, n) for n in range(1, len(deletes) + 2))
            value = next((v for v in kept if str(v).lower() not in deletes), None)
            out[log.name(held.name)] = (value, held.data_type)
        return out

    # By the column's own name: dbt quotes it where the warehouse needs it.
    expected: dict[str, Any] = {
        json.dumps(log.columns[n.lower()].name): _value(
            log.columns[n.lower()].data_type, 1
        )
        for n in raw.key
    }
    if plan.recipe == "newest_version":
        observed = (raw.observed_at or "").lower()

        def held(record: int) -> dict[str, tuple[Any, str]]:
            """A row the model holds: the log's columns and the settled ones."""

            out = row(record, 2)
            for name, step in order.settled.items():
                if step.column is not None:
                    out[name] = out[log.name(step.column)]
                else:
                    said = step.type.value if step.type else "string"
                    out[name] = (
                        _instant(2, log.dialect)
                        if said == "timestamp"
                        else _json_value(said, 2),
                        _cast_type(said, log.dialect),
                    )
            return out

        # The older version is observed last where something else says it is older.
        late = {observed: 3} if order.outranks else {}
        given = [
            *_given(log.source, [row(1, 3), row(2, 1, **late)]),
            *_given("this", [held(1), held(2)]),
        ]
        if deleted:
            expected[deleted[0]] = False
        said = "keeps no older version that lands late"
    else:
        loads = raw.loads
        assert loads is not None  # noqa: S101
        load = (raw.load or "").lower()
        load_type = log.columns[load].data_type
        started = log.loads_columns.get(loads.started_at.lower())
        started_type = started.data_type if started else "timestamp"
        if _value(started_type, 1) is None:
            started_type = "timestamp"
        held_reads: list[dict[str, tuple[Any, str | None]]] = []
        for step in (1, 2):
            read: dict[str, tuple[Any, str | None]] = {
                log.loads_name(loads.id): (_value(load_type, step), load_type),
                log.loads_name(loads.started_at): (
                    _value(started_type, step),
                    started_type,
                ),
                log.loads_name(loads.window or ""): ("window_1", None),
            }
            for condition in (loads.match, loads.complete):
                for column, values in (condition or {}).items():
                    read.setdefault(log.loads_name(column), (values[0], None))
            held_reads.append(read)
        given = [
            *_given(log.source, [row(1, 1), row(2, 1), row(1, 2)]),
            *_given(loads.relation, held_reads),
            *_given("this", [row(1, 1), row(2, 1)]),
        ]
        expected[plan.slice or ""] = "window_1"
        said = "reads only the windows that were loaded again"
    from .test_scaffold import _yaml_flow_mapping

    return [
        f"  - name: {_test_name(model)}",
        f"    description: The run after the first {said}.",
        f"    model: {model}",
        "    overrides:",
        "      macros:",
        "        is_incremental: true",
        "    given:",
        *given,
        "    expect:",
        "      rows:",
        f"        - {_yaml_flow_mapping(expected)}",
    ], None


_CAST_TYPES = {
    "timestamp": {
        "bigquery": "timestamp",
        "snowflake": "timestamp_tz",
        "databricks": "timestamp",
        "clickhouse": "Nullable(DateTime64(6, 'UTC'))",
        "trino": "timestamp(6) with time zone",
    },
    "integer": {"bigquery": "int64", "snowflake": "number(38, 0)"},
    "number": {
        "bigquery": "float64",
        "redshift": "double precision",
        "postgres": "double precision",
        "snowflake": "double",
    },
    "string": {"bigquery": "string", "databricks": "string"},
}


def _cast_type(kind: str, dialect: str | None) -> str:
    """The type ``dex_payload_value`` gives ``kind`` on ``dialect``."""

    default = {
        "timestamp": "timestamp with time zone",
        "integer": "bigint",
        "number": "double",
        "string": "varchar",
    }.get(kind, kind)
    return _CAST_TYPES.get(kind, {}).get(dialect or "", default)


def _test_name(model: str) -> str:
    """The unit test's name, within the 63 characters Postgres names a relation in:
    dbt builds the test under it."""

    name = f"{model}_next_run"
    if len(name) <= 63:
        return name
    import hashlib

    return f"{model[:45]}_{hashlib.sha256(model.encode()).hexdigest()[:8]}_next_run"


def _instant(step: int, dialect: str | None) -> str:
    """The instant ``_json_value`` writes, as text the warehouse casts."""

    zone = {"trino": " UTC", "clickhouse": ""}.get(dialect or "", "+00:00")
    return f"2024-01-0{step} 00:00:00{zone}"


def _json_value(kind: str, step: int) -> Any:
    if kind == "timestamp":
        return f"2024-01-0{step}T00:00:00Z"
    if kind == "date":
        return f"2024-01-0{step}"
    return step if kind in ("integer", "number") else f"example_{step}"
