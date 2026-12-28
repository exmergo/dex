"""A source table declared as an append-only raw log (#2112).

A raw log holds every version of every record: a change-data export, an event
stream, a loader that lands each record as it arrived. Reading one takes facts
the table does not state, so the project states them on the source table, under
``meta.dex.raw_log``::

    sources:
      - name: shop_raw
        tables:
          - name: orders
            meta:
              dex:
                raw_log:
                  key: _dex_key
                  payload: _dex_payload
                  operation: _dex_op
                  order:
                    - {payload_path: updated_at, type: timestamp}
                    - _dex_observed_at
                  observed_at: _dex_observed_at
                  load: _dex_run_id
                  loads:
                    relation: source('shop_raw_ledger', 'runs')
                    id: run_id
                    match: {stream: shop.orders}
                    started_at: started_at
                    complete: {event: committed, complete: true}
                    full: {refresh: full}
                    window: slice
                  deletes: absent_from_full
                  freshness: {max_lag: 26h}

Every column name is an argument: no layout is assumed. A declaration Dex cannot
read is refused with the path of the key and a ``reason_code``
(:class:`RawLogReason`), when a plan writes it. One already on disk is reported
by the same code and never stops a read.

**No report carries a literal.** ``match``, ``complete``, ``full`` and the
delete marker hold values of the data, so :meth:`RawLog.report` names their
columns alone.

A leaf: pydantic and dex's errors, so the YAML reader, the plan's validation and the
envelope all read it without importing one another.
"""

from __future__ import annotations

import re
from collections.abc import Iterable, Iterator, Mapping
from enum import Enum
from typing import Any

from pydantic import (
    BaseModel,
    ConfigDict,
    ValidationError,
    field_validator,
    model_validator,
)

from .errors import DexError

__all__ = [
    "DeclaredRawLog",
    "DeleteRule",
    "RawLog",
    "RawLogError",
    "RawLogReason",
    "check_document",
    "check_separation",
    "document_raw_logs",
    "parse_raw_log",
]

#: The field under ``meta.dex`` a source table states it in.
FIELD = "raw_log"
#: How a message spells the path to it.
WHERE = f"meta.dex.{FIELD}"


class RawLogReason(str, Enum):
    """Why a declaration was refused, stable for a host to match on."""

    UNKNOWN_KEY = "unknown_key"
    INVALID_VALUE = "invalid_value"
    MISPLACED = "misplaced"
    #: The delete rule cannot be read without a loads relation.
    LOADS_REQUIRED = "loads_required"
    #: A limit on a load's age cannot be read without one either.
    LOADS_REQUIRED_FOR_FRESHNESS = "loads_required_for_freshness"
    LOAD_REQUIRED = "load_required"
    FULL_REQUIRED = "full_required"
    WINDOW_REQUIRED = "window_required"
    OPERATION_REQUIRED = "operation_required"
    PAYLOAD_REQUIRED = "payload_required"
    #: Several logs share a loads relation and one does not say which are its own.
    LOADS_NOT_SEPARATED = "loads_not_separated"


class RawLogError(DexError, ValueError):
    """A raw log declaration dex refuses, naming the key and the fix.

    ``reason_code`` is a :class:`RawLogReason` value; a CLI envelope carries it
    as ``data.reason_code``.
    """

    def __init__(self, message: str, *, reason_code: RawLogReason) -> None:
        super().__init__(message)
        self.reason_code = reason_code.value


class _Strict(BaseModel):
    model_config = ConfigDict(extra="forbid")


class DeleteRule(str, Enum):
    """What a reader may conclude about a key that is not there."""

    #: Nothing is ever gone, as in an event log.
    NONE = "none"
    #: A key whose newest row is a delete is gone.
    TOMBSTONE = "tombstone"
    #: A key not seen since the latest complete full load started is gone.
    ABSENT_FROM_FULL = "absent_from_full"
    #: Within a window, only the rows of its latest complete load count.
    ABSENT_FROM_SLICE = "absent_from_slice"


class PathType(str, Enum):
    TIMESTAMP = "timestamp"
    DATE = "date"
    INTEGER = "integer"
    NUMBER = "number"
    STRING = "string"


Scalar = str | int | bool


def _column(value: Any, what: str = "a column name") -> str:
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"write {what} as text")
    return value.strip()


def _values(value: Any) -> tuple[Scalar, ...]:
    """The values a condition accepts for one column, without duplicates."""

    given = value if isinstance(value, list | tuple) else [value]
    if not given:
        raise ValueError("list at least one value")
    out: list[Scalar] = []
    for item in given:
        if not isinstance(item, str | int):
            raise ValueError(
                "a condition compares a column with text, a whole number, true or "
                "false, or a list of those"
            )
        # `True == 1`, so the type is part of what makes two values one.
        if not any(type(item) is type(kept) and item == kept for kept in out):
            out.append(item)
    return tuple(out)


class Operation(_Strict):
    """The column that marks what a row did, and its values that mean *deleted*."""

    column: str
    delete: tuple[Scalar, ...] = ("delete",)

    @field_validator("column", mode="before")
    @classmethod
    def _name(cls, value: Any) -> str:
        return _column(value)

    @field_validator("delete", mode="before")
    @classmethod
    def _delete(cls, value: Any) -> tuple[Scalar, ...]:
        return _values(value)


class OrderBy(_Strict):
    """One step of "which version is newest", greatest first: a column of the
    log, or a path in its payload with the type to compare it as."""

    column: str | None = None
    payload_path: str | None = None
    type: PathType | None = None

    @model_validator(mode="before")
    @classmethod
    def _bare_column(cls, value: Any) -> Any:
        return {"column": value} if isinstance(value, str) else value

    @field_validator("column", "payload_path", mode="before")
    @classmethod
    def _name(cls, value: Any) -> str:
        return _column(value, "a column name or a payload path")

    @model_validator(mode="after")
    def _one_or_the_other(self) -> OrderBy:
        if (self.column is None) == (self.payload_path is None):
            raise ValueError("name a column or a payload_path, one of the two")
        if self.payload_path is not None and self.type is None:
            raise ValueError(
                "a payload_path needs the type to compare it as: "
                + ", ".join(kind.value for kind in PathType)
            )
        if self.column is not None and self.type is not None:
            raise ValueError("type is read with a payload_path only")
        return self


_SOURCE = re.compile(
    r"""^\s*(?:\{\{-?\s*)?source\(\s*(['"])([^'"]+)\1\s*,\s*(['"])([^'"]+)\3\s*\)"""
    r"""\s*(?:-?\}\})?\s*$"""
)
_REF = re.compile(
    r"""^\s*(?:\{\{-?\s*)?ref\(\s*(['"])([^'"]+)\1\s*\)\s*(?:-?\}\})?\s*$"""
)


class Loads(_Strict):
    """The relation holding one row per load, or per event of a load.

    ``match``, ``complete`` and ``full`` are conditions: a column to the value,
    or values, it must hold, all of them together. ``match`` says which loads are
    this log's, where several logs share the relation; an empty one says every
    load is. A column name alone means that column is true.
    """

    relation: str
    id: str
    started_at: str
    complete: dict[str, tuple[Scalar, ...]]
    match: dict[str, tuple[Scalar, ...]] | None = None
    #: ``True`` where every load reads everything.
    full: dict[str, tuple[Scalar, ...]] | bool | None = None
    window: str | None = None

    @field_validator("relation", mode="before")
    @classmethod
    def _relation(cls, value: Any) -> str:
        if isinstance(value, str):
            if found := _SOURCE.match(value):
                return f"source('{found.group(2)}', '{found.group(4)}')"
            if found := _REF.match(value):
                return f"ref('{found.group(2)}')"
        raise ValueError(
            "name the relation as source('<source>', '<table>') or ref('<model>')"
        )

    @field_validator("id", "started_at", "window", mode="before")
    @classmethod
    def _name(cls, value: Any) -> str:
        return _column(value)

    @field_validator("match", "complete", "full", mode="before")
    @classmethod
    def _condition(cls, value: Any, info: Any) -> Any:
        if info.field_name == "full" and value is True:
            return True
        if isinstance(value, str) and info.field_name != "match":
            return {_column(value): (True,)}
        if not isinstance(value, Mapping):
            raise ValueError("write a condition as {<column>: <value>}")
        if not value and info.field_name != "match":
            raise ValueError("name at least one column")
        return {_column(name): _values(wanted) for name, wanted in value.items()}

    @property
    def name(self) -> str:
        """The relation as ``source.table``, or the model's name."""

        if found := _SOURCE.match(self.relation):
            return f"{found.group(2)}.{found.group(4)}"
        found = _REF.match(self.relation)
        return found.group(2) if found else self.relation

    @property
    def names_a_model(self) -> bool:
        return self.relation.startswith("ref(")

    def columns(self) -> list[tuple[str, str]]:
        """``(field, column)`` for every column of the relation this names."""

        out = [("id", self.id), ("started_at", self.started_at)]
        for field in ("match", "complete", "full"):
            condition = getattr(self, field)
            if isinstance(condition, dict):
                out += [(f"{field}.{name}", name) for name in condition]
        if self.window is not None:
            out.append(("window", self.window))
        return out


class LoadFreshness(_Strict):
    """How old the latest complete load may be, by the warehouse's clock."""

    max_lag: str

    @field_validator("max_lag", mode="before")
    @classmethod
    def _lag(cls, value: Any) -> str:
        from .semantic_declarations import lag_seconds, normalized_lag

        if not isinstance(value, str):
            raise ValueError(
                "max_lag is a whole number and a unit, s, m, h, d or w, written as "
                "text (for example '26h')"
            )
        return normalized_lag(lag_seconds(value))

    @property
    def max_lag_seconds(self) -> int:
        from .semantic_declarations import lag_seconds

        return lag_seconds(self.max_lag)


class RawLog(_Strict):
    """What a reader has to know to read the log. See the module docstring."""

    key: tuple[str, ...]
    order: tuple[OrderBy, ...]
    deletes: DeleteRule
    payload: str | None = None
    operation: Operation | None = None
    #: When the loader saw the row, by the warehouse's clock. ``order`` cannot say
    #: it: its first column may be the source's own version time.
    observed_at: str | None = None
    load: str | None = None
    loads: Loads | None = None
    freshness: LoadFreshness | None = None

    @field_validator("key", mode="before")
    @classmethod
    def _key(cls, value: Any) -> tuple[str, ...]:
        given = value if isinstance(value, list | tuple) else [value]
        if not given:
            raise ValueError("name the column, or columns, that identify a record")
        names = [_column(name) for name in given]
        if len({name.lower() for name in names}) != len(names):
            raise ValueError("a key column is named twice")
        return tuple(names)

    @field_validator("payload", "observed_at", "load", mode="before")
    @classmethod
    def _name(cls, value: Any) -> str:
        return _column(value)

    @field_validator("operation", mode="before")
    @classmethod
    def _operation(cls, value: Any) -> Any:
        return {"column": value} if isinstance(value, str) else value

    @field_validator("order", mode="before")
    @classmethod
    def _order(cls, value: Any) -> Any:
        if not isinstance(value, list | tuple) or not value:
            raise ValueError(
                "list what says which version is newest, the strongest first"
            )
        return value

    def columns(self) -> list[tuple[str, str]]:
        """``(field, column)`` for every column of the log this names."""

        out = [("key", name) for name in self.key]
        if self.payload is not None:
            out.append(("payload", self.payload))
        if self.operation is not None:
            out.append(("operation", self.operation.column))
        out += [("order", step.column) for step in self.order if step.column]
        if self.observed_at is not None:
            out.append(("observed_at", self.observed_at))
        if self.load is not None:
            out.append(("load", self.load))
        return out

    def positions(self) -> frozenset[str]:
        """The lowered columns that say where a row sits in the log: its load, when
        it was observed, and what orders it. Every other column belongs to the record,
        and repeats with each of its versions."""

        names = [self.load, self.observed_at, *(step.column for step in self.order)]
        return frozenset(name.lower() for name in names if name)

    def report(self) -> dict[str, Any]:
        """The declaration as every report states it: names, never a literal."""

        out: dict[str, Any] = {
            "key": list(self.key),
            "order": [
                step.model_dump(mode="json", exclude_none=True) for step in self.order
            ],
            "deletes": self.deletes.value,
        }
        if self.payload is not None:
            out["payload"] = self.payload
        if self.operation is not None:
            out["operation"] = self.operation.column
        if self.observed_at is not None:
            out["observed_at"] = self.observed_at
        if self.load is not None:
            out["load"] = self.load
        if self.loads is not None:
            loads = self.loads
            out["loads"] = {
                "relation": loads.name,
                "id": loads.id,
                "started_at": loads.started_at,
                "match_columns": list(loads.match or {}),
                "complete_columns": list(loads.complete),
            }
            if loads.full is True:
                out["loads"]["every_load_is_full"] = True
            elif isinstance(loads.full, dict):
                out["loads"]["full_columns"] = list(loads.full)
            if loads.window is not None:
                out["loads"]["window"] = loads.window
        if self.freshness is not None:
            out["max_lag"] = self.freshness.max_lag
        return out

    def canonical(self) -> dict[str, Any]:
        """The declaration by field, in the one form its fingerprint and its claims
        are taken from: two spellings of one statement read the same. A column is
        found whatever its case, so its case says nothing. A literal keeps its own."""

        out = self.model_dump(mode="json", exclude_none=True)
        out["key"] = sorted(name.lower() for name in self.key)
        for field in ("payload", "observed_at", "load"):
            if field in out:
                out[field] = out[field].lower()
        for step in out["order"]:
            if "column" in step:
                step["column"] = step["column"].lower()
        if self.operation is not None:
            out["operation"] = {
                "column": self.operation.column.lower(),
                "delete": _unordered(self.operation.delete),
            }
        if self.loads is not None:
            loads = out["loads"]
            for field in ("id", "started_at", "window"):
                if field in loads:
                    loads[field] = loads[field].lower()
            for field in ("match", "complete", "full"):
                condition = getattr(self.loads, field)
                if isinstance(condition, dict):
                    loads[field] = {
                        name.lower(): _unordered(values)
                        for name, values in condition.items()
                    }
        return out


def _unordered(values: Iterable[Scalar]) -> list[Scalar]:
    return sorted(values, key=lambda value: (type(value).__name__, str(value)))


class DeclaredRawLog(BaseModel):
    """One source table's declaration as the project states it.

    ``raw_log`` is ``None`` where it could not be read, and ``reason_code`` and
    ``problem`` say why. ``relation`` and ``loads_relation`` are the physical
    relations, where the project resolves them.
    """

    source_name: str
    table: str
    relation: str | None = None
    raw_log: RawLog | None = None
    loads_relation: str | None = None
    reason_code: str | None = None
    problem: str | None = None
    path: str | None = None
    source: str

    @property
    def label(self) -> str:
        return f"{self.source_name}.{self.table}"


# --- reading one ------------------------------------------------------------------


def parse_raw_log(value: Any, *, at: str = WHERE) -> RawLog:
    """``value`` as a declaration, or a :class:`RawLogError` naming the key's
    path under ``at``."""

    if not isinstance(value, Mapping):
        raise RawLogError(
            f"{at}: write the raw log as a mapping with key, order and deletes",
            reason_code=RawLogReason.INVALID_VALUE,
        )
    try:
        declared = RawLog.model_validate(dict(value))
    except ValidationError as exc:
        raise _refusal(exc, at) from None
    _hold_together(declared, at)
    return declared


def _refusal(exc: ValidationError, at: str) -> RawLogError:
    problems: list[str] = []
    unknown = False
    for error in exc.errors(include_input=False, include_url=False):
        path = at
        for part in error["loc"]:
            path += f"[{part}]" if isinstance(part, int) else f".{part}"
        if error["type"] == "extra_forbidden":
            unknown = True
            problems.append(f"{path} is not a raw_log field")
        elif error["type"] == "missing":
            problems.append(f"{path} is required")
        else:
            said = error["msg"].removeprefix("Value error, ")
            problems.append(f"{path}: {said}")
    return RawLogError(
        "; ".join(problems),
        reason_code=(
            RawLogReason.UNKNOWN_KEY if unknown else RawLogReason.INVALID_VALUE
        ),
    )


def _hold_together(declared: RawLog, at: str) -> None:
    """Refuse a statement that needs a fact the declaration does not give."""

    def refuse(reason: RawLogReason, message: str) -> None:
        raise RawLogError(f"{at}.{message}", reason_code=reason)

    rule, loads = declared.deletes, declared.loads
    if rule is DeleteRule.TOMBSTONE and declared.operation is None:
        refuse(
            RawLogReason.OPERATION_REQUIRED,
            "deletes: tombstone needs operation, the column that marks a delete",
        )
    if rule in (DeleteRule.ABSENT_FROM_FULL, DeleteRule.ABSENT_FROM_SLICE):
        if loads is None:
            refuse(
                RawLogReason.LOADS_REQUIRED,
                f"deletes: {rule.value} needs loads, the relation that says which "
                "loads were complete",
            )
        elif rule is DeleteRule.ABSENT_FROM_FULL and loads.full is None:
            refuse(
                RawLogReason.FULL_REQUIRED,
                "deletes: absent_from_full needs loads.full, which loads read "
                "everything (true where every load does)",
            )
        elif rule is DeleteRule.ABSENT_FROM_SLICE and loads.window is None:
            refuse(
                RawLogReason.WINDOW_REQUIRED,
                "deletes: absent_from_slice needs loads.window, the column that "
                "names the window a load read",
            )
    if declared.freshness is not None and loads is None:
        refuse(
            RawLogReason.LOADS_REQUIRED_FOR_FRESHNESS,
            "freshness needs loads: a log is as fresh as its latest complete load, "
            "not as its newest row",
        )
    if loads is not None and declared.load is None:
        refuse(
            RawLogReason.LOAD_REQUIRED,
            "loads needs load, the log's column that holds a load's id",
        )
    if declared.payload is None and any(s.payload_path for s in declared.order):
        refuse(
            RawLogReason.PAYLOAD_REQUIRED,
            "order names a payload_path, so payload has to name the column it is in",
        )


# --- reading a project's ----------------------------------------------------------


def _stated(entry: Any) -> Any:
    """The ``raw_log`` an entry's ``meta.dex`` states, or ``None``."""

    from .guards.pii_meta import entry_meta

    dex = entry_meta(entry).get("dex")
    return dex.get(FIELD) if isinstance(dex, Mapping) else None


def _entries(parent: Any, key: str) -> Iterator[dict[str, Any]]:
    listed = parent.get(key) if isinstance(parent, Mapping) else None
    for entry in listed if isinstance(listed, list) else ():
        if isinstance(entry, dict):
            yield entry


def declare(
    entry: Any, source_name: str, table: str, **fields: Any
) -> DeclaredRawLog | None:
    """The declaration a table's YAML entry or manifest node states, read
    leniently: one that cannot be read is kept, with why."""

    value = _stated(entry)
    if value is None:
        return None
    declared = DeclaredRawLog(source_name=source_name, table=table, **fields)
    try:
        declared.raw_log = parse_raw_log(value)
    except RawLogError as exc:
        declared.reason_code, declared.problem = exc.reason_code, str(exc)
    return declared


def document_raw_logs(
    parsed: Any, path: str | None = None
) -> Iterator[tuple[DeclaredRawLog, dict[str, Any], dict[str, Any]]]:
    """Every raw log one YAML document declares, with its source and table
    entries."""

    for source in _entries(parsed, "sources"):
        name = source.get("name")
        for table in _entries(source, "tables"):
            if not isinstance(name, str) or not isinstance(table.get("name"), str):
                continue
            found = declare(table, name, table["name"], path=path, source="yaml")
            if found is not None:
                yield found, source, table


def check_document(path: str, parsed: Any) -> None:
    """Refuse a YAML file whose raw log declarations dex cannot read, or that
    states one where nothing reads it."""

    def misplaced(where: str) -> None:
        raise RawLogError(
            f"{path}: {where} states {WHERE}, which is read on a source's table only",
            reason_code=RawLogReason.MISPLACED,
        )

    for source in _entries(parsed, "sources"):
        if _stated(source) is not None:
            misplaced(f"source {source.get('name')}")
        for table in _entries(source, "tables"):
            label = f"{source.get('name')}.{table.get('name')}"
            for column in _entries(table, "columns"):
                if _stated(column) is not None:
                    misplaced(f"column {column.get('name')} of {label}")
            value = _stated(table)
            if value is not None:
                parse_raw_log(value, at=f"{path}: {label}: {WHERE}")
    for kind in ("models", "seeds", "snapshots"):
        for entry in _entries(parsed, kind):
            stated = [entry, *_entries(entry, "columns")]
            if any(_stated(item) is not None for item in stated):
                misplaced(f"{kind.removesuffix('s')} {entry.get('name')}")


def unseparated(logs: Iterable[DeclaredRawLog]) -> dict[str, str]:
    """Each log, by label, that shares a loads relation and does not say which
    loads are its own, with why. Left alone it would be judged by another's."""

    sharing: dict[tuple[str, str], list[DeclaredRawLog]] = {}
    for log in logs:
        if log.raw_log is not None and log.raw_log.loads is not None:
            # By the relation and not its name: two sources can name one table.
            # One nothing resolved is known by its name alone, which is no relation.
            shared = (
                ("relation", log.loads_relation.lower())
                if log.loads_relation
                else ("name", log.raw_log.loads.name.lower())
            )
            sharing.setdefault(shared, []).append(log)
    out: dict[str, str] = {}
    for group in sharing.values():
        if len(group) < 2:
            continue
        for log in group:
            loads = log.raw_log.loads if log.raw_log else None
            if loads is not None and loads.match is None:
                others = ", ".join(o.label for o in group if o is not log)
                out[log.label] = (
                    f"{log.label}: {WHERE}.loads.match is required: "
                    f"{loads.name} is shared with {others}, so say which loads are "
                    "this log's, as {<column>: <value>} (or {} where every load "
                    "writes this log)"
                )
    return out


def check_separation(logs: Iterable[DeclaredRawLog]) -> None:
    """Refuse logs that share a loads relation without saying whose load is whose."""

    problems = unseparated(logs)
    if problems:
        raise RawLogError(
            "; ".join(problems[label] for label in sorted(problems)),
            reason_code=RawLogReason.LOADS_NOT_SEPARATED,
        )
