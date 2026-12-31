"""Not in the future: a declared time column whose values may not lie ahead of
the warehouse's clock (#2053).

A declaration states it on the column with role ``time``::

    columns:
      loaded_at:
        role: time
        not_future: true
      event_date:
        role: time
        not_future: {timezone: Europe/Rome, tolerance: 5m}

``maintain verify`` (and ``transform build --verify``) counts the rows whose
value is later than the clock plus ``tolerance`` and raises ``future_values``
where there are any. A value equal to the limit passes and NULL never fails. The
generated test ``dex_not_future`` (``transform/assets/macros``) sends the same
expressions per warehouse, so the two agree row for row.

The clock is the warehouse's. ``timezone`` is the zone the column's values are
written in: a date is held to that zone's date, and a timestamp carrying no zone
to that zone's wall clock (UTC where none is declared, as ``freshness`` reads
one). A date needs the zone, since "today" means nothing without it: without one
the check is ``unchecked``, never a guess. A timestamp that carries its zone is
an instant, which ``timezone`` does not change.

Values are compared as the warehouse holds them, not as the epoch seconds
``freshness`` uses: those are floored to a second, read an infinite timestamp as
NULL on DuckDB, and wrap past 2106 on ClickHouse, and a value far in the future
is what this rule is for.

Counts only, never a value, so a column that looks like personal data is judged
the same way.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from .drift_codes import DriftCode
from .freshness import (
    COLUMN_MISSING,
    NOT_TEMPORAL,
    _int,
    _quote,
    _relation,
    model_type,
    temporal_kind,
)

if TYPE_CHECKING:
    from .declared_facts import DeclaredFactsResult, Prepared, _Probe
    from .drift import DriftFinding

#: The finding code both checks agree on.
CODE = DriftCode.FUTURE_VALUES.value

#: The declared-fact class, as ``suppressed`` names it.
CLASS = "not_future"

#: A block the schema refuses (#2206): reported ``unchecked`` rather than
#: dropped whole, as an unreadable ``raw_log`` is.
UNREADABLE = "invalid_declaration"

#: Why a declared rule on a date column was not measured.
TIMEZONE_MISSING = "timezone_missing"

#: Why a rule was not measured where the relation's columns could not be read.
TYPE_UNREAD = "type_unread"

#: The zone a timestamp with none is read in where the declaration names none.
DEFAULT_ZONE = "UTC"


@dataclass(frozen=True)
class NotFutureRule:
    """One column's declared ``not_future``, on its column as declared."""

    column: str
    timezone: str | None = None
    tolerance: str | None = None
    tolerance_seconds: int = 0
    #: The column declares a ``freshness`` too, whose verdict a future value
    #: makes unreliable.
    freshness_declared: bool = False


def read_rule(column: str, dex: Any) -> NotFutureRule | None:
    """The rule a column's ``config.meta.dex`` states, or ``None`` where it
    states none or one the declaration schema would refuse (a hand edit)."""

    from ..semantic_declarations import read_not_future

    if not isinstance(dex, dict):
        return None
    declared = read_not_future(dex.get("not_future"))
    if declared is None:
        return None
    return NotFutureRule(
        column,
        declared.timezone,
        declared.tolerance,
        declared.tolerance_seconds,
        isinstance(dex.get("freshness"), dict),
    )


def unreadable(dex: Any) -> str | None:
    """Why a column's stated ``dex.not_future`` cannot be read (#2206), or
    ``None`` where it states none or one the schema accepts.

    The problem names the fields at fault, never a value under one, so the
    record it lands on is the same in values-free mode."""

    if not isinstance(dex, dict) or dex.get("not_future") is None:
        return None
    from ..semantic_declarations import NotFuture, read_not_future

    value = dex["not_future"]
    if read_not_future(value) is not None:
        return None
    if isinstance(value, dict):
        unknown = sorted(str(key) for key in value if key not in NotFuture.model_fields)
        if unknown:
            return (
                ", ".join(f"not_future.{key}" for key in unknown)
                + " is not a not_future field"
            )
    return "not_future is true, or a mapping with a timezone, a tolerance or both"


def unreadable_record(model: str, column: str, problem: str) -> dict[str, Any]:
    """The ``data.not_future`` record for a block that cannot be read: no
    rule was stated that a reader could judge, so it is ``unchecked`` with
    why, and raises no finding (#2206)."""

    return {
        "model": model,
        "column": column,
        "status": "unchecked",
        "reason_code": UNREADABLE,
        "reason": (
            f"the declared not_future on {model}.{column} could not be read: "
            f"{problem}; it was not checked"
        ),
    }


# --- the expressions, per warehouse ----------------------------------------------
#
# Each mirrors a `<adapter>__dex_not_future_clock` / `_limit` macro in
# transform/assets/macros/dex_not_future.sql; change one, change the other.


def clock_sql(dialect: str) -> str:
    """The warehouse's clock, as an instant."""

    return {
        "bigquery": "CURRENT_TIMESTAMP()",
        "snowflake": "CURRENT_TIMESTAMP()",
        "databricks": "CURRENT_TIMESTAMP()",
        # now() has no fraction of a second, so a row written this second
        # would read as later than it.
        "clickhouse": "now64(6)",
        # Whole seconds, in the session's time zone; the cast reads it there.
        "redshift": "CAST(GETDATE() AS TIMESTAMPTZ)",
    }.get(dialect, "CURRENT_TIMESTAMP")


def limit_sql(dialect: str, kind: str, zone: str | None, tolerance: int) -> str:
    """The latest value a column of ``kind`` may hold: the clock plus
    ``tolerance`` seconds, as an instant, or as the wall clock or the date of
    ``zone``. ``zone`` is one :func:`~..semantic_declarations.valid_timezone`
    accepted, whose characters cannot end a SQL string."""

    now = clock_sql(dialect)
    seconds = int(tolerance)
    if seconds:
        if dialect == "bigquery":
            now = f"TIMESTAMP_ADD({now}, INTERVAL {seconds} SECOND)"
        elif dialect == "snowflake":
            now = f"DATEADD(second, {seconds}, {now})"
        elif dialect == "databricks":
            now = f"TIMESTAMPADD(SECOND, {seconds}, {now})"
        elif dialect == "clickhouse":
            now = f"addSeconds({now}, {seconds})"
        elif dialect == "trino":
            now = f"DATE_ADD('second', {seconds}, {now})"
        else:
            now = f"({now} + INTERVAL '{seconds} seconds')"
    if kind != "date" and (kind != "ntz" or dialect == "clickhouse"):
        # An instant, as every ClickHouse DateTime is.
        return now
    zone = zone or DEFAULT_ZONE
    if dialect == "bigquery":
        return f"{'DATE' if kind == 'date' else 'DATETIME'}({now}, '{zone}')"
    if dialect == "clickhouse":
        return f"toDate(toTimeZone({now}, '{zone}'))"
    if dialect in ("snowflake", "databricks"):
        wall = f"CONVERT_TIMEZONE('{zone}', {now})"
    else:
        wall = f"({now} AT TIME ZONE '{zone}')"
    if kind == "date":
        return f"CAST({wall} AS DATE)"
    if dialect == "snowflake":
        return f"CAST({wall} AS TIMESTAMP_NTZ)"
    if dialect == "trino":
        return f"CAST({wall} AS TIMESTAMP)"
    return wall


def future_sql(
    dialect: str, quoted_column: str, kind: str, zone: str | None, tolerance: int
) -> str:
    """The count of rows later than the limit. NULL compares as unknown, so it
    is never counted."""

    limit = limit_sql(dialect, kind, zone, tolerance)
    return f"COUNT(CASE WHEN {quoted_column} > {limit} THEN 1 END)"


# --- the statement ------------------------------------------------------------------


@dataclass
class Written:
    """One model's statement and which rule each alias measures."""

    sql: str
    rules: list[tuple[int, NotFutureRule]]


def write_probe(
    probe: _Probe,
    live: dict[str, tuple[str, str]] | None,
    dialect: str,
    prepared: Prepared,
    *,
    pricing: bool = False,
) -> None:
    """Write the statement counting every declared column's future rows, or
    record why a column gets none. Free: the columns were already read.

    ``pricing`` is before the build, when no type can be read yet: the
    statement is written to be priced, never run."""

    from ..guards.sql_guard import assert_select_only

    model = probe.model
    parts = ["COUNT(*) AS dex_rows"]
    rules: list[tuple[int, NotFutureRule]] = []

    def unwritten(rule: NotFutureRule, code: str, why: str) -> None:
        text = (
            f"the declared not_future on {model.model}.{rule.column} was not "
            f"checked: {why}"
        )
        prepared.notes.append(text)
        prepared.dropped[CLASS].append(f"{model.model}: {text}")
        prepared.not_future_unwritten[(model.model, rule.column)] = (code, why)

    for index, rule in enumerate(model.not_future):
        if live is None:
            spelled, data_type = rule.column, model_type(model, rule.column)
        else:
            found = live.get(rule.column.lower())
            if found is None:
                unwritten(rule, COLUMN_MISSING, "the built relation has no such column")
                continue
            spelled, data_type = found
        kind = temporal_kind(dialect, data_type)
        if kind is None:
            unwritten(
                rule,
                NOT_TEMPORAL,
                f"the column is {data_type}, not a date or timestamp",
            )
            continue
        if kind == "unknown" and not pricing:
            unwritten(
                rule,
                TYPE_UNREAD,
                "the column's type could not be read, so how it compares with the "
                "clock is not known",
            )
            continue
        if kind == "date" and rule.timezone is None:
            unwritten(
                rule,
                TIMEZONE_MISSING,
                "the column is a date and the declaration names no timezone, so "
                "which day is today is not known; declare not_future: "
                "{timezone: <IANA zone>}",
            )
            continue
        q = _quote(dialect, spelled)
        counted = future_sql(dialect, q, kind, rule.timezone, rule.tolerance_seconds)
        parts.append(
            f"COUNT({q}) AS dex_future_n_{index}, {counted} AS dex_future_{index}"
        )
        rules.append((index, rule))
    if not rules:
        return
    sql = f"SELECT {', '.join(parts)} FROM {_relation(dialect, probe.identifier)}"  # noqa: S608
    probe.not_future = Written(assert_select_only(sql, dialect=dialect), rules)


# --- judging ------------------------------------------------------------------------


def run_probe(
    adapter,
    probe: _Probe,
    result: DeclaredFactsResult,
    checked: dict[str, int],
    prepared: Prepared,
    timeout_seconds: float | None,
) -> None:
    """Run ``probe``'s statement and judge each rule it measures."""

    from ..guards.cost_guard import CostGuardError
    from .declared_facts import _refusal

    written = probe.not_future
    if written is None:  # pragma: no cover - callers check
        return
    model = probe.model.model
    try:
        answer = adapter.run_query(
            written.sql, max_rows=1, timeout_seconds=timeout_seconds
        )
    except CostGuardError:
        raise
    except Exception as exc:
        why = f"the warehouse refused the statement ({_refusal(exc)})"
        result.notes.append(
            f"the declared not_future on {model} could not be measured: {why}"
        )
        prepared.dropped[CLASS].append(f"{model}: {why}")
        for _index, rule in written.rules:
            result.not_future.append(
                record(model, rule, "unchecked", reason_code="probe_refused", why=why)
            )
        return
    row = dict(zip(answer.columns, answer.cells[0], strict=True))
    row = {str(k).lower(): v for k, v in row.items()}
    rows = _int(row.get("dex_rows")) or 0
    for index, rule in written.rules:
        checked[CLASS] += 1
        values = _int(row.get(f"dex_future_n_{index}")) or 0
        future = _int(row.get(f"dex_future_{index}")) or 0
        if values == 0:
            reason = "no_rows" if rows == 0 else "all_null"
            result.not_future.append(
                record(
                    model,
                    rule,
                    "not_applicable",
                    reason_code=reason,
                    rows=rows,
                    values=0,
                )
            )
            continue
        status = "contradicted" if future else "satisfied"
        result.not_future.append(
            record(model, rule, status, rows=rows, values=values, future=future)
        )
        if future:
            result.findings.append(finding(model, rule, future, values))


def record(
    model: str,
    rule: NotFutureRule,
    status: str,
    *,
    rows: int | None = None,
    values: int | None = None,
    future: int | None = None,
    reason_code: str | None = None,
    why: str | None = None,
) -> dict[str, Any]:
    """A ``data.not_future`` record: the declaration, the counts, and a status
    of ``satisfied``, ``contradicted``, ``not_applicable`` (no value to judge)
    or ``unchecked``."""

    out: dict[str, Any] = {"model": model, "column": rule.column}
    if rule.timezone is not None:
        out["timezone"] = rule.timezone
    if rule.tolerance is not None:
        out["tolerance"] = rule.tolerance
    out["status"] = status
    if status == "contradicted":
        out["finding"] = CODE
    measured = {
        "rows": rows,
        "non_null_count": values,
        "future_rows": future,
        "reason_code": reason_code,
        "reason": why,
    }
    out.update({key: value for key, value in measured.items() if value is not None})
    return out


def finding(model: str, rule: NotFutureRule, future: int, values: int) -> DriftFinding:
    from .drift import DriftFinding

    allowed = f" by more than {rule.tolerance}" if rule.tolerance else ""
    detail = (
        f"'{model}.{rule.column}' must not lie in the future, but {future} of "
        f"{values} value(s) are later than the warehouse's clock{allowed}; look "
        "for a time zone read wrongly, a swapped day and month, or a placeholder "
        "date upstream"
    )
    data: dict[str, Any] = {
        "column": rule.column,
        "timezone": rule.timezone,
        "tolerance": rule.tolerance,
        # The count dex_not_future fails with.
        "future_rows": future,
        "non_null_count": values,
    }
    if rule.freshness_declared:
        detail += (
            "; the column also declares a freshness, whose verdict cannot be "
            "relied on while these rows exist, since one of them can make a "
            "stale table look fresh"
        )
        data["freshness_declared"] = True
    return DriftFinding.builtin(
        axis="declaration",
        code=CODE,
        identifier=model,
        column=rule.column,
        severity="medium",
        detail=detail,
        data=data,
    )


def record_unmeasured(
    prepared: Prepared,
    result: DeclaredFactsResult,
    reason_code: str,
    reason: str | None,
) -> None:
    """A record for every declared rule that has none, so one nothing measured
    reads as unchecked rather than as absent."""

    recorded = {(r["model"], r["column"]) for r in result.not_future}
    for model in prepared.not_future_models:
        for column, problem in model.not_future_unreadable:
            if (model.model, column) not in recorded:
                result.not_future.append(
                    unreadable_record(model.model, column, problem)
                )
                recorded.add((model.model, column))
    for model in prepared.not_future_models:
        for rule in model.not_future:
            key = (model.model, rule.column)
            if key in recorded:
                continue
            code, why = prepared.not_future_unwritten.get(key, (reason_code, reason))
            if why is None:
                code = "relation_not_found"
                why = next(
                    (
                        d.partition(": ")[2]
                        for d in prepared.dropped.get(CLASS, [])
                        if d.startswith(f"{model.model}: ")
                    ),
                    "the check could not be written",
                )
            result.not_future.append(
                record(model.model, rule, "unchecked", reason_code=code, why=why)
            )
