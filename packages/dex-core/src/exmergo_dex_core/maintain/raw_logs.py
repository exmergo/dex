"""A declared raw log, held to the warehouse (#2112).

The declaration (:mod:`..raw_log`) says how to read an append-only log. Two
classes of ``maintain verify`` check it, apart so a caller can run the cheap one
alone:

- ``raw_log``: the columns it names exist, on the log and on the loads relation,
  and no row lacks the record key. Columns are free metadata, and a key column
  the warehouse holds to ``NOT NULL`` is proven by it; any other is counted.
- ``load_freshness``: how old the latest complete load may be. It reads the loads
  relation and never the log, because a log with nothing new to report is fresh
  and has no new rows. It counts the complete loads that started within the limit
  by the warehouse's clock, and returns nothing from a row.

The engine writes every statement from the names the declaration gives. The logs
that share a loads relation are counted in one statement, each under its own
``match``; where the warehouse refuses it, each log is tried alone, so one
declaration that is wrong does not hide the others.

``explore profile`` and ``explore map`` read the same relation for the age of the
latest complete load (:func:`latest_loads`): a number of seconds, never the time.
"""

from __future__ import annotations

import contextlib
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from ..cache import match_identifier
from ..raw_log import DeclaredRawLog, Loads, RawLogReason, unseparated
from .drift import DriftFinding
from .drift_codes import DriftCode

__all__ = [
    "CLASSES",
    "CONTRACT",
    "FRESHNESS",
    "LoadsReader",
    "RawLogCheck",
    "RawLogResult",
    "judged_logs",
    "latest_loads",
    "resolve",
]

#: The finding classes, as ``suppressed`` names them.
CONTRACT = "raw_log"
FRESHNESS = "load_freshness"
CLASSES = (CONTRACT, FRESHNESS)

#: The axis both ask for their statements under.
AXIS = "raw_logs"

#: How many logs one statement counts. A relation shared by more takes several.
LOGS_PER_STATEMENT = 50

# Why a declared log, or half of one, was not judged.
RELATION_NOT_FOUND = "relation_not_found"
LOADS_RELATION_NOT_FOUND = "loads_relation_not_found"
COLUMNS_UNREADABLE = "columns_unreadable"
COLUMN_MISSING = "column_missing"
NOT_TEMPORAL = "not_temporal"
NOT_CONFIRMED = "not_confirmed"
BUDGET_EXHAUSTED = "budget_exhausted"
PROBE_REFUSED = "probe_refused"

#: Why a log's loading reads as stopped.
OLDER_THAN_LIMIT = "older_than_limit"
LOAD_AHEAD_OF_CLOCK = "load_ahead_of_clock"
NO_COMPLETE_LOAD = "no_complete_load"


def resolve(relation: str | None, live: Sequence[str]) -> str | None:
    """The one live identifier ``relation`` names, or ``None``.

    By its full name, else by schema and table, since a manifest's database
    routinely differs from the adapter's. Never by table alone: loads relations
    are called ``runs`` in every schema that has one."""

    parts = (relation or "").split(".")
    if len(parts) < 2:
        return None
    for name in dict.fromkeys((".".join(parts), ".".join(parts[-2:]))):
        matches = [
            found
            for found in match_identifier(name, list(live))
            if found.lower().split(".")[-2:] == name.lower().split(".")[-2:]
        ]
        if matches:
            return matches[0] if len(matches) == 1 else None
    return None


def judged_logs(
    project_dir: Path, declared: Sequence[DeclaredRawLog]
) -> tuple[Sequence[DeclaredRawLog], dict[str, list[str]]]:
    """The logs to judge, and the models that read each, by label.

    Both from the manifest where there is one, as every declared fact is: it is
    what a caller pins to judge a deployment, and the working tree may have moved
    past it. Else what the project's YAML declares, and no readers."""

    from ..dbt_project import raw_logs_from_manifest
    from .verify import _manifest_document

    document = None
    with contextlib.suppress(OSError, ValueError):
        document = _manifest_document(project_dir)
    if document is None:
        return declared, {}
    return raw_logs_from_manifest(document), _readers(document)


def _readers(document: Mapping[str, Any]) -> dict[str, list[str]]:
    from ..node_ids import manifest_node_label

    sources = {
        uid: f"{node.get('source_name')}.{node.get('name')}"
        for uid, node in (document.get("sources") or {}).items()
        if isinstance(node, dict)
    }
    out: dict[str, set[str]] = {}
    for uid, node in (document.get("nodes") or {}).items():
        if not isinstance(node, dict) or node.get("resource_type") != "model":
            continue
        depends = node.get("depends_on")
        for parent in (depends.get("nodes") if isinstance(depends, dict) else ()) or ():
            if parent in sources:
                out.setdefault(sources[parent], set()).add(
                    manifest_node_label(uid, node)
                )
    return {label: sorted(models) for label, models in out.items()}


# --- the loads statement ------------------------------------------------------------


def _quote(dialect: str, name: str) -> str:
    import sqlglot.expressions as exp

    return exp.to_identifier(name, quoted=True).sql(dialect=dialect)


def _relation(dialect: str, identifier: str) -> str:
    return ".".join(_quote(dialect, part) for part in identifier.split("."))


def _literal(dialect: str, value: Any) -> str:
    import sqlglot.expressions as exp

    return exp.convert(value).sql(dialect=dialect)


def _condition(
    dialect: str,
    condition: Mapping[str, Sequence[Any]] | None,
    live: Mapping[str, tuple[str, str]],
) -> list[str]:
    terms = []
    for name, values in (condition or {}).items():
        column = _quote(dialect, live[name.lower()][0])
        written = [_literal(dialect, value) for value in values]
        terms.append(
            f"{column} = {written[0]}"
            if len(written) == 1
            else f"{column} IN ({', '.join(written)})"
        )
    return terms


@dataclass(frozen=True)
class LoadsReader:
    """One log's own loads in the relation that records them."""

    label: str
    identifier: str
    loads: Loads
    live: Mapping[str, tuple[str, str]]
    kind: str
    max_lag_seconds: int | None = None


def _loads_sql(
    readers: Sequence[LoadsReader], dialect: str, *, age: bool, within: bool = True
) -> str:
    """One statement over one loads relation: each log's loads, the complete ones,
    with ``age`` the age of the latest complete one, and with ``within``, by its
    limit, the complete ones that started within it and the ones that start ahead
    of the warehouse's clock. ``verify`` asks for both in the one statement (#2220);
    ``explore`` asks for the age alone."""

    from ..guards.sql_guard import assert_select_only
    from .freshness import epoch_sql, now_sql

    parts = []
    for index, reader in enumerate(readers):
        started = _quote(dialect, reader.live[reader.loads.started_at.lower()][0])
        own = _condition(dialect, reader.loads.match, reader.live)
        complete = own + _condition(dialect, reader.loads.complete, reader.live)
        done = " AND ".join([*complete, f"{started} IS NOT NULL"])
        parts.append(
            f"COUNT(CASE WHEN {' AND '.join(own)} THEN 1 END) AS dex_loads_{index}"
            if own
            else f"COUNT(*) AS dex_loads_{index}"
        )
        parts.append(f"COUNT(CASE WHEN {done} THEN 1 END) AS dex_complete_{index}")
        lag = f"({now_sql(dialect)}) - ({epoch_sql(dialect, started, reader.kind)})"
        if age:
            # ``verify``'s age is of the latest load at or before the clock (#2220).
            past = f"{done} AND {lag} >= 0" if within else done
            latest = f"MAX(CASE WHEN {past} THEN {started} END)"
            parts.append(
                f"({now_sql(dialect)}) - ({epoch_sql(dialect, latest, reader.kind)}) "
                f"AS dex_age_{index}"
            )
        if within and reader.max_lag_seconds is not None:
            parts.append(
                f"COUNT(CASE WHEN {done} AND {lag} BETWEEN 0 AND "
                f"{reader.max_lag_seconds} THEN 1 END) AS dex_within_{index}"
            )
            parts.append(
                f"COUNT(CASE WHEN {done} AND {lag} < 0 THEN 1 END) AS dex_ahead_{index}"
            )
    sql = f"SELECT {', '.join(parts)} FROM {_relation(dialect, readers[0].identifier)}"  # noqa: S608
    return assert_select_only(sql, dialect=dialect)


@dataclass
class _Statement:
    """A statement, what it is about, and what to run instead where it is refused."""

    sql: str
    about: Any
    alone: list[_Statement] = field(default_factory=list)


def _loads_statements(
    found: Iterable[LoadsReader], dialect: str, *, age: bool, within: bool = True
) -> list[_Statement]:
    by_relation: dict[str, list[LoadsReader]] = {}
    for reader in found:
        by_relation.setdefault(reader.identifier, []).append(reader)
    out = []
    for group in by_relation.values():
        for start in range(0, len(group), LOGS_PER_STATEMENT):
            shared = group[start : start + LOGS_PER_STATEMENT]
            out.append(
                _Statement(
                    _loads_sql(shared, dialect, age=age, within=within),
                    shared,
                    [
                        _Statement(
                            _loads_sql([one], dialect, age=age, within=within), [one]
                        )
                        for one in shared
                    ]
                    if len(shared) > 1
                    else [],
                )
            )
    return out


def _price(
    adapter: Any,
    statements: list[_Statement],
    refused: Callable[[_Statement, str], None],
) -> tuple[list[_Statement], float]:
    """The statements that can run, and what they cost. A warehouse that prices by
    a dry run refuses a bad one here: it is dropped, split where it can be."""

    from .. import command_args
    from ..guards.cost_guard import CostGuardError
    from .declared_facts import _refusal

    estimator = getattr(adapter, "query_estimate", None)
    if command_args.cost_gate(adapter) is None or estimator is None:
        return statements, 0.0
    kept: list[_Statement] = []
    total = 0.0
    queue = list(statements)
    while queue:
        statement = queue.pop(0)
        try:
            total += float(estimator(statement.sql))
        except CostGuardError:
            raise
        except Exception as exc:
            if statement.alone:
                queue = [*statement.alone, *queue]
            else:
                refused(statement, _refusal(exc))
            continue
        kept.append(statement)
    return kept, total


def _run(
    adapter: Any,
    statements: list[_Statement],
    timeout_seconds: float | None,
    refused: Callable[[_Statement, str], None],
    answered: Callable[[_Statement, dict[str, Any]], None],
) -> None:
    from ..guards.cost_guard import CostGuardError
    from .declared_facts import _refusal

    queue = list(statements)
    while queue:
        statement = queue.pop(0)
        try:
            answer = adapter.run_query(
                statement.sql, max_rows=1, timeout_seconds=timeout_seconds
            )
        except CostGuardError:
            raise
        except Exception as exc:
            if statement.alone:
                queue = [*statement.alone, *queue]
            else:
                refused(statement, _refusal(exc))
            continue
        row = dict(zip(answer.columns, answer.cells[0], strict=True))
        answered(statement, {str(k).lower(): v for k, v in row.items()})


class _Columns:
    """Each relation's columns, read once: lowered name to its spelling and type,
    and which are ``NOT NULL``."""

    def __init__(self, adapter: Any, live: Sequence[str]) -> None:
        self.adapter = adapter
        self.live = live
        self._read: dict[str, tuple[dict[str, tuple[str, str]], set[str]] | None] = {}

    def of(self, identifier: str) -> tuple[dict[str, tuple[str, str]], set[str]] | None:
        from ..guards.cost_guard import CostGuardError

        if identifier not in self._read:
            try:
                _meta, columns = self.adapter.table_metadata(identifier)
            except CostGuardError:
                raise
            except Exception:
                self._read[identifier] = None
            else:
                self._read[identifier] = (
                    {c.name.lower(): (c.name, c.data_type) for c in columns},
                    {c.name.lower() for c in columns if not c.nullable},
                )
        return self._read[identifier]


def _loads_reader(
    log: DeclaredRawLog, columns: _Columns, fields: Iterable[str]
) -> LoadsReader | tuple[str, str]:
    """What reads this log's loads, or the code and reason nothing can."""

    from .freshness import temporal_kind

    declared = log.raw_log
    assert declared is not None and declared.loads is not None  # noqa: S101
    loads = declared.loads
    identifier = resolve(log.loads_relation, columns.live)
    if identifier is None:
        return LOADS_RELATION_NOT_FOUND, (
            f"no single relation this connection reads is {loads.name}: it does not "
            "exist, or the source allowlist leaves it out"
        )
    read = columns.of(identifier)
    if not read or not read[0]:
        return COLUMNS_UNREADABLE, f"the columns of {loads.name} could not be read"
    live = read[0]
    wanted = tuple(fields)
    missing = [
        name
        for where, name in loads.columns()
        if where.split(".")[0] in wanted and name.lower() not in live
    ]
    if missing:
        return COLUMN_MISSING, f"{loads.name} has no column {', '.join(missing)}"
    data_type = live[loads.started_at.lower()][1]
    kind = temporal_kind(columns.adapter.dialect, data_type)
    if kind is None:
        return NOT_TEMPORAL, (
            f"{loads.name}.{loads.started_at} is {data_type}, not a date or timestamp"
        )
    limit = declared.freshness.max_lag_seconds if declared.freshness else None
    return LoadsReader(log.label, identifier, loads, live, kind, limit)


#: The parts of ``loads`` the age of a load is read from. The rest are the
#: contract's to check, and a missing ``window`` does not make a load any older.
_AGE_FIELDS = ("started_at", "match", "complete")


# --- maintain verify ----------------------------------------------------------------


@dataclass
class RawLogResult:
    #: One record per declared log in scope, measured or not.
    records: list[dict[str, Any]] = field(default_factory=list)
    findings: list[DriftFinding] = field(default_factory=list)
    warnings: list[str] = field(default_factory=list)
    suppressed: dict[str, str] = field(default_factory=dict)
    offer: Any = None


class RawLogCheck:
    """Every raw log one ``maintain verify`` holds to its declaration.

    ``scope`` is the lowered names the command was given, or ``None`` for all: a
    log's own label, or, with ``by_reader``, a model that reads it. ``classes``
    are the ones to run, and ``classes_of`` narrows them for one log, by its lowered
    label."""

    def __init__(
        self,
        logs: Sequence[DeclaredRawLog],
        read_by: Mapping[str, list[str]],
        *,
        scope: Iterable[str] | None = None,
        by_reader: bool = True,
        classes: Iterable[str] = CLASSES,
        classes_of: Mapping[str, frozenset[str]] | None = None,
    ) -> None:
        self.classes = frozenset(classes) & frozenset(CLASSES)
        self._classes_of = classes_of or {}
        self.read_by = read_by
        wanted = None if scope is None else {name.lower() for name in scope}

        def selected(log: DeclaredRawLog) -> bool:
            if wanted is None or log.label.lower() in wanted:
                return True
            return by_reader and any(
                model.lower() in wanted for model in read_by.get(log.label, ())
            )

        self.logs = [log for log in logs if self.classes and selected(log)]
        self._scoped = wanted is not None
        # Over every log and not the selected ones: a shared relation is shared
        # whether or not the other log was asked about.
        self._unseparated = unseparated(logs)
        self.result = RawLogResult()
        self._records: dict[str, dict[str, Any]] = {}
        self._statements: list[_Statement] | None = None
        self._estimate = 0.0

    @property
    def labels(self) -> set[str]:
        return {log.label.lower() for log in self.logs}

    # ---- free: the declaration and the columns -----------------------------------

    def prepare(self, adapter: Any, live: Sequence[str]) -> None:
        """Judge what metadata settles and write the statements for the rest."""

        columns = _Columns(adapter, live)
        dialect = adapter.dialect
        contracts: list[_Statement] = []
        reading: list[LoadsReader] = []
        for log in self.logs:
            record: dict[str, Any] = {
                "log": log.label,
                "relation": resolve(log.relation, live),
                "models": list(self.read_by.get(log.label, ())),
            }
            self._records[log.label] = record
            self.result.records.append(record)
            wanted = self.classes & self._classes_of.get(
                log.label.lower(), self.classes
            )
            declared = log.raw_log
            if declared is None:
                self.result.warnings.append(
                    f"the raw log declared on {log.label} was not checked: "
                    f"{log.problem}"
                )
                for name in sorted(wanted):
                    self._unchecked(log, name, str(log.reason_code), str(log.problem))
                continue
            record["declaration"] = declared.report()
            if CONTRACT in wanted:
                statement = self._contract(log, columns, dialect)
                if statement is not None:
                    contracts.append(statement)
            if FRESHNESS in wanted and declared.freshness is not None:
                record[FRESHNESS] = {
                    "max_lag": declared.freshness.max_lag,
                    "max_lag_seconds": declared.freshness.max_lag_seconds,
                }
                if log.label in self._unseparated:
                    why = self._unseparated[log.label]
                    self.result.warnings.append(why)
                    self._unchecked(
                        log, FRESHNESS, RawLogReason.LOADS_NOT_SEPARATED.value, why
                    )
                    continue
                reader = _loads_reader(log, columns, _AGE_FIELDS)
                if isinstance(reader, tuple):
                    self._unchecked(log, FRESHNESS, *reader)
                    continue
                record[FRESHNESS]["loads_relation"] = reader.identifier
                reading.append(reader)
        self._statements, self._estimate = _price(
            adapter,
            [*contracts, *_loads_statements(reading, dialect, age=True)],
            self._refused,
        )

    def _unchecked(
        self, log: DeclaredRawLog, name: str, code: str, reason: str
    ) -> None:
        self._records[log.label].setdefault(name, {}).update(
            status="unchecked", reason_code=code, reason=reason
        )

    def _contract(
        self, log: DeclaredRawLog, columns: _Columns, dialect: str
    ) -> _Statement | None:
        """The free half of the contract, and the count of missing keys where the
        warehouse does not already rule them out."""

        declared = log.raw_log
        assert declared is not None  # noqa: S101
        record = self._records[log.label]
        contract = record[CONTRACT] = {}
        gaps: list[tuple[str, str]] = []
        missing: list[dict[str, str]] = []
        identifier = record["relation"]
        read = columns.of(identifier) if identifier is not None else None
        if identifier is None:
            gaps.append(
                (
                    RELATION_NOT_FOUND,
                    f"no single relation this connection reads is {log.label}: it "
                    "does not exist, or the source allowlist leaves it out",
                )
            )
        elif not read or not read[0]:
            gaps.append(
                (COLUMNS_UNREADABLE, f"the columns of {log.label} could not be read")
            )
        else:
            missing += [
                {"field": where, "column": name, "relation": identifier}
                for where, name in declared.columns()
                if name.lower() not in read[0]
            ]
        if declared.loads is not None:
            loads = resolve(log.loads_relation, columns.live)
            found = columns.of(loads) if loads is not None else None
            if loads is None:
                gaps.append(
                    (
                        LOADS_RELATION_NOT_FOUND,
                        "no single relation this connection reads is "
                        f"{declared.loads.name}: it does not exist, or the source "
                        "allowlist leaves it out",
                    )
                )
            elif not found or not found[0]:
                gaps.append(
                    (
                        COLUMNS_UNREADABLE,
                        f"the columns of {declared.loads.name} could not be read",
                    )
                )
            else:
                missing += [
                    {"field": f"loads.{where}", "column": name, "relation": loads}
                    for where, name in declared.loads.columns()
                    if name.lower() not in found[0]
                ]
        contract["missing_columns"] = missing
        for item in missing:
            self.result.findings.append(self._missing(log, item))
        if missing:
            contract.update(
                status="contradicted", finding=DriftCode.RAW_LOG_COLUMN_MISSING.value
            )
        elif gaps:
            self._unchecked(log, CONTRACT, *gaps[0])
        else:
            contract["status"] = "satisfied"

        live, never_null = read or ({}, set())
        keys = [name for name in declared.key if name.lower() in live]
        counted = [name for name in keys if name.lower() not in never_null]
        if not keys or identifier is None:
            return None
        if not counted:
            contract["null_keys"] = {"evidence": "not_null_constraint", "rows": 0}
            return None
        missing_in = [
            f"{_quote(dialect, live[name.lower()][0])} IS NULL" for name in counted
        ]
        parts = [
            "COUNT(*) AS dex_rows",
            # A row lacks its key where any part of it is missing.
            f"COUNT(CASE WHEN {' OR '.join(missing_in)} THEN 1 END) AS dex_null_any",
            *(
                f"COUNT(CASE WHEN {test} THEN 1 END) AS dex_null_{index}"
                for index, test in enumerate(missing_in)
            ),
        ]
        from ..guards.sql_guard import assert_select_only

        sql = f"SELECT {', '.join(parts)} FROM {_relation(dialect, identifier)}"  # noqa: S608
        return _Statement(assert_select_only(sql, dialect=dialect), (log, counted))

    # ---- priced --------------------------------------------------------------------

    def cost(self) -> tuple[float, int]:
        """``(estimate, statements)``. Free on a warehouse that bills nothing."""

        return self._estimate, len(self._statements or ())

    def run(
        self,
        adapter: Any,
        handshake: Callable[[float, int], Any | None],
        timeout_seconds: float | None = None,
    ) -> RawLogResult:
        estimate, count = self.cost()
        self.result.offer = handshake(estimate, count) if count else None
        if self.result.offer is not None:
            for statement in self._statements or ():
                self._unanswered(
                    statement,
                    NOT_CONFIRMED,
                    "the count is a scan, offered with its price; it was not run",
                )
        else:
            _run(
                adapter,
                self._statements or [],
                timeout_seconds,
                self._refused,
                self._answered,
            )
        self._finish()
        return self.result

    def _unanswered(self, statement: _Statement, code: str, reason: str) -> None:
        """Mark what ``statement`` was to measure as unchecked. A contract its
        columns already contradicted stays contradicted."""

        if isinstance(statement.about, tuple):
            log, _counted = statement.about
            contract = self._records[log.label][CONTRACT]
            contract["null_keys"] = {"evidence": "unchecked", "reason_code": code}
            if contract.get("status") == "satisfied":
                self._unchecked(log, CONTRACT, code, reason)
            return
        labels = {reader.label for reader in statement.about}
        for log in self.logs:
            if log.label in labels:
                self._unchecked(log, FRESHNESS, code, reason)

    def _refused(self, statement: _Statement, detail: str) -> None:
        self._unanswered(
            statement, PROBE_REFUSED, f"the warehouse refused the statement ({detail})"
        )

    def _answered(self, statement: _Statement, row: dict[str, Any]) -> None:
        if isinstance(statement.about, tuple):
            log, counted = statement.about
            self._judge_key(log, counted, row)
            return
        by_label = {log.label: log for log in self.logs}
        for index, reader in enumerate(statement.about):
            self._judge_loads(by_label[reader.label], reader, index, row)

    def _judge_key(
        self, log: DeclaredRawLog, counted: list[str], row: dict[str, Any]
    ) -> None:
        contract = self._records[log.label][CONTRACT]
        nulls = {
            name: int(row.get(f"dex_null_{index}") or 0)
            for index, name in enumerate(counted)
        }
        rows = int(row.get("dex_rows") or 0)
        keyless = int(row.get("dex_null_any") or 0)
        contract["row_count"] = rows
        contract["null_keys"] = {"evidence": "counted", "rows": keyless}
        for name, count in nulls.items():
            if not count:
                continue
            if contract.get("status") != "contradicted":
                contract.update(
                    status="contradicted", finding=DriftCode.RAW_LOG_KEY_NULL.value
                )
                contract.pop("reason_code", None)
                contract.pop("reason", None)
            self.result.findings.append(
                self._finding(
                    log,
                    DriftCode.RAW_LOG_KEY_NULL,
                    f"{name}, the record key declared on {log.label}, is NULL on "
                    f"{count} of {rows} row(s): those rows belong to no record, and "
                    "a model that keeps the newest row of each key folds them into "
                    "one",
                    {"null_key_rows": count, "row_count": rows},
                    column=name,
                )
            )

    def _judge_loads(
        self, log: DeclaredRawLog, reader: LoadsReader, index: int, row: dict[str, Any]
    ) -> None:
        from .freshness import _lag_text

        record = self._records[log.label][FRESHNESS]
        loads = int(row.get(f"dex_loads_{index}") or 0)
        complete = int(row.get(f"dex_complete_{index}") or 0)
        within = int(row.get(f"dex_within_{index}") or 0)
        ahead = int(row.get(f"dex_ahead_{index}") or 0)
        started = complete - ahead
        age = row.get(f"dex_age_{index}")
        # Seconds since the latest complete load up to the clock; with none, no age.
        lag = int(age) if complete and age is not None else None
        record.update(
            loads=loads,
            complete_loads=complete,
            complete_loads_within=within,
            complete_loads_ahead=ahead,
        )
        if lag is not None:
            record["lag_seconds"] = lag
        if within:
            record["status"] = "satisfied"
            return
        if started:
            reason = OLDER_THAN_LIMIT
        elif ahead:
            reason = LOAD_AHEAD_OF_CLOCK
        else:
            reason = NO_COMPLETE_LOAD
        record.update(
            status="contradicted",
            finding=DriftCode.RAW_LOG_LOAD_STALE.value,
            reason_code=reason,
        )
        limit = record["max_lag"]
        where = reader.loads.name
        if started:
            since = (
                f": the latest started {_lag_text(lag)} ({lag} seconds) ago"
                if lag is not None
                else ""
            )
            found = (
                f"none of its {started} complete load(s) in {where} started within "
                f"that, by the warehouse's clock{since}"
            )
            if ahead:
                found += f", and {ahead} more start ahead of that clock and don't count"
        elif ahead:
            found = (
                f"its {ahead} complete load(s) in {where} all start ahead of the "
                "warehouse's clock, so none shows when loading last ran"
            )
        elif loads:
            found = (
                f"none of its {loads} row(s) in {where} records a complete load: a "
                "failed or partial load is not a fresh one"
            )
        else:
            found = f"{where} holds no row for this log at all"
        self.result.findings.append(
            self._finding(
                log,
                DriftCode.RAW_LOG_LOAD_STALE,
                f"the latest complete load of {log.label} may be at most {limit} old, "
                f"but {found}; loading has stopped or fallen behind upstream",
                {
                    "reason": reason,
                    "loads_relation": reader.identifier,
                    "max_lag": limit,
                    "max_lag_seconds": record["max_lag_seconds"],
                    "loads": loads,
                    "complete_loads": complete,
                    "complete_loads_ahead": ahead,
                    **({"lag_seconds": lag} if lag is not None else {}),
                },
            )
        )

    # ---- reporting -------------------------------------------------------------------

    def _missing(self, log: DeclaredRawLog, item: dict[str, str]) -> DriftFinding:
        return self._finding(
            log,
            DriftCode.RAW_LOG_COLUMN_MISSING,
            f"the raw log declared on {log.label} names {item['column']} as its "
            f"{item['field']}, and {item['relation']} has no such column",
            {"field": item["field"], "missing_from": item["relation"]},
            column=item["column"],
        )

    def _finding(
        self,
        log: DeclaredRawLog,
        code: DriftCode,
        detail: str,
        data: dict[str, Any],
        column: str | None = None,
    ) -> DriftFinding:
        record = self._records[log.label]
        return DriftFinding.builtin(
            axis="declaration",
            code=code,
            identifier=log.label,
            column=column,
            severity="high",
            detail=detail,
            data={
                "relation": record["relation"],
                **data,
                **({"declared_in": log.path} if log.path else {}),
            },
            impacted_models=list(record["models"]),
        )

    def _finish(self) -> None:
        where = "in scope " if self._scoped else ""
        for name in CLASSES:
            if name not in self.classes:
                self.result.suppressed[name] = "not_selected"
                continue
            judged = [r[name] for r in self.result.records if name in r]
            if not judged:
                self.result.suppressed[name] = (
                    f"no source table {where}declares a raw_log"
                    if name == CONTRACT
                    else f"no raw log {where}declares how old its latest load may be"
                )
            elif all(r.get("status") == "unchecked" for r in judged):
                codes = sorted({str(r.get("reason_code")) for r in judged})
                self.result.suppressed[name] = (
                    f"no declared raw log was judged: {', '.join(codes)} "
                    "(see data.declared_logs)"
                )


# --- explore ------------------------------------------------------------------------


class LatestLoads:
    """The latest complete load of each log a profile or a map shows: priced
    first, so a caller folds it into its own ask or offers it."""

    def __init__(
        self, adapter: Any, logs: Sequence[DeclaredRawLog], shown: set[str]
    ) -> None:
        self.adapter = adapter
        self.answers: dict[str, dict[str, Any]] = {}
        shared = unseparated(logs)
        reading: list[LoadsReader] = []
        declaring = [
            log
            for log in logs
            if log.label in shown and log.raw_log and log.raw_log.loads
        ]
        if declaring:
            live = [meta.identifier for meta in adapter.list_objects()]
            columns = _Columns(adapter, live)
            for log in declaring:
                if log.label in shared:
                    self._not_read(log.label, RawLogReason.LOADS_NOT_SEPARATED.value)
                    continue
                reader = _loads_reader(log, columns, _AGE_FIELDS)
                if isinstance(reader, tuple):
                    self._not_read(log.label, reader[0])
                else:
                    reading.append(reader)
        from ..guards.cost_guard import CostGuardError

        statements = _loads_statements(reading, adapter.dialect, age=True, within=False)
        self.statements: list[_Statement] = []
        self.estimate = 0.0
        try:
            self.statements, self.estimate = _price(
                adapter,
                statements,
                lambda statement, _detail: self._skip(statement, PROBE_REFUSED),
            )
        except CostGuardError:
            # A detail of a report, never a reason to refuse the report.
            for statement in statements:
                self._skip(statement, BUDGET_EXHAUSTED)

    def _not_read(self, label: str, code: str) -> None:
        self.answers[label] = {"status": "unchecked", "reason_code": code}

    def _skip(self, statement: _Statement, code: str) -> None:
        for reader in statement.about:
            self._not_read(reader.label, code)

    def decline(self, code: str = NOT_CONFIRMED) -> None:
        """Leave unread what was not read yet, and say why: the caller was offered
        the price, or the budget ran out first."""

        for statement in self.statements:
            for reader in statement.about:
                if reader.label not in self.answers:
                    self._not_read(reader.label, code)

    def read(self, timeout_seconds: float | None = None) -> None:
        _run(
            self.adapter,
            self.statements,
            timeout_seconds,
            lambda statement, _detail: self._skip(statement, PROBE_REFUSED),
            self._answered,
        )

    def _answered(self, statement: _Statement, row: dict[str, Any]) -> None:
        for index, reader in enumerate(statement.about):
            complete = int(row.get(f"dex_complete_{index}") or 0)
            answer: dict[str, Any] = {
                "status": "found" if complete else "none",
                "complete_loads": complete,
            }
            age = row.get(f"dex_age_{index}")
            if complete and age is not None:
                answer["age_seconds"] = int(age)
            self.answers[reader.label] = answer


def latest_loads(
    adapter: Any, logs: Sequence[DeclaredRawLog], shown: set[str]
) -> LatestLoads:
    """The loads of the logs labelled in ``shown``. ``logs`` is every declared one,
    since a log left out may share a loads relation with one that is shown."""

    return LatestLoads(adapter, logs, shown)
