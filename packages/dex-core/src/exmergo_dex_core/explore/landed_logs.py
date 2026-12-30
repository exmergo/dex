"""Raw logs recognized in the warehouse, and the ledger that says how to read each
(#2114).

:mod:`..recognized_log` says what the layout is. This module finds it, which is free:
a table is a log by its column names, and a namespace is a ledger by its three tables
and theirs. A ledger usually sits apart from its logs, so what ties the two is the
``landing_table`` each stream records, never a shared namespace.

The contracts come from one statement for each ledger: the current row of every stream,
beside the count of its complete loads and the age of the latest. It reads the ledger
and never a log. On a warehouse that bills, it is priced and left to the caller to ask
for or to offer.
"""

from __future__ import annotations

from collections.abc import Callable, Iterable, Sequence
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

from ..recognized_log import (
    LEDGER_COLUMNS,
    LOG_COLUMNS,
    ContractReason,
    RecognizedLog,
    is_log,
    read_contract,
)

if TYPE_CHECKING:
    from ..adapters.base import Adapter, ObjectMeta

#: The most streams one ledger's read returns.
MAX_STREAMS = 1000

_STREAM_FIELDS = (
    "contract_version",
    "stream",
    "landing_table",
    "kind",
    "key",
    "delete_rule",
    "order_rule",
    "payload_format",
)


@dataclass(frozen=True)
class Ledger:
    """A namespace that holds the three tables, with ``streams`` and ``runs`` as the
    warehouse spells them."""

    namespace: str
    streams: str
    runs: str
    #: Lowered column name to its spelling and type.
    stream_columns: dict[str, tuple[str, str]] = field(hash=False)
    run_columns: dict[str, tuple[str, str]] = field(hash=False)


def candidates(metas: Iterable[ObjectMeta]) -> list[str]:
    """The tables whose columns are worth reading, by how many there are."""

    return [
        meta.identifier
        for meta in metas
        if meta.object_type == "table" and meta.column_count == len(LOG_COLUMNS)
    ]


class _Catalog:
    """A table's columns from metadata alone. ``table_metadata`` counts the rows on an
    adapter that has the ``table_columns`` hook, which finding a log must not do."""

    def __init__(self, adapter: Adapter) -> None:
        self._adapter = adapter
        self._listed: Callable[[str], list[Any]] | None = getattr(
            adapter, "table_columns", None
        )
        self._types: dict[str, str] | None = None

    def columns(self, identifier: str) -> dict[str, tuple[str, str]] | None:
        """``None`` for a view, and for a table whose columns cannot be read: one
        that keeps them to itself is not recognized."""

        from ..guards.cost_guard import CostGuardError

        try:
            if self._listed is None:
                meta, columns = self._adapter.table_metadata(identifier)
                kind = meta.object_type
            else:
                if self._types is None:
                    self._types = {
                        m.identifier: m.object_type
                        for m in self._adapter.list_objects()
                    }
                kind = self._types.get(identifier, "")
                columns = self._listed(identifier)
        except CostGuardError:
            raise
        except Exception:
            return None
        if kind != "table":
            return None
        return {c.name.lower(): (c.name, c.data_type) for c in columns}


def find_logs(adapter: Adapter, identifiers: Iterable[str]) -> list[str]:
    """The identifiers that are raw logs by their column names. Free metadata."""

    catalog = _Catalog(adapter)
    return [
        identifier
        for identifier in identifiers
        if (found := catalog.columns(identifier)) is not None and is_log(found)
    ]


def find_ledgers(adapter: Adapter, live: Iterable[str]) -> list[Ledger]:
    """Every ledger among ``live``. Names narrow it first, so only a namespace with
    all three tables has their columns read."""

    named: dict[str, dict[str, str]] = {}
    for identifier in live:
        namespace, _, table = identifier.rpartition(".")
        if table.lower() in LEDGER_COLUMNS:
            named.setdefault(namespace, {})[table.lower()] = identifier
    catalog = _Catalog(adapter)
    out: list[Ledger] = []
    for namespace, tables in sorted(named.items()):
        if len(tables) != len(LEDGER_COLUMNS):
            continue
        read = {table: catalog.columns(tables[table]) for table in LEDGER_COLUMNS}
        if any(
            columns is None or not LEDGER_COLUMNS[table] <= columns.keys()
            for table, columns in read.items()
        ):
            continue
        out.append(
            Ledger(
                namespace=namespace,
                streams=tables["streams"],
                runs=tables["runs"],
                stream_columns=read["streams"] or {},
                run_columns=read["runs"] or {},
            )
        )
    return out


def names(landing_table: str, identifier: str) -> bool:
    """Whether a ledger's ``landing_table`` is ``identifier``: every part both spell
    is the same, and at least the schema and the table. Another database's table of
    the same schema and name is another table."""

    said, held = landing_table.lower().split("."), identifier.lower().split(".")
    shared = min(len(said), len(held))
    return shared >= 2 and said[-shared:] == held[-shared:]


def ledger_sql(ledger: Ledger, dialect: str) -> str:
    """The current contract of every stream, with its complete loads.

    ``RANK`` and not ``ROW_NUMBER``: two rows recorded at one moment both come back,
    and a stream with two current contracts has none."""

    from ..guards.sql_guard import assert_select_only
    from ..maintain.freshness import epoch_sql, now_sql, temporal_kind
    from ..maintain.raw_logs import _literal, _quote, _relation

    def stream(name: str) -> str:
        return _quote(dialect, ledger.stream_columns[name][0])

    def run(name: str) -> str:
        return _quote(dialect, ledger.run_columns[name][0])

    started = run("started_at")
    kind = temporal_kind(dialect, ledger.run_columns["started_at"][1])
    age = (
        f"({now_sql(dialect)}) - ({epoch_sql(dialect, f'MAX({started})', kind)})"
        if kind is not None
        else "NULL"
    )
    listed = ", ".join(f"{stream(name)} AS dex_{name}" for name in _STREAM_FIELDS)
    shown = ", ".join(f"dex_s.dex_{name} AS dex_{name}" for name in _STREAM_FIELDS)
    sql = (
        f"SELECT {shown}, dex_r.dex_complete AS dex_complete, dex_r.dex_age AS dex_age "  # noqa: S608
        f"FROM (SELECT {listed}, RANK() OVER (PARTITION BY {stream('stream')} "
        f"ORDER BY {stream('at')} DESC) AS dex_rank "
        f"FROM {_relation(dialect, ledger.streams)}) AS dex_s "
        f"LEFT JOIN (SELECT {run('stream')} AS dex_run_stream, "
        f"COUNT(*) AS dex_complete, {age} AS dex_age "
        f"FROM {_relation(dialect, ledger.runs)} "
        f"WHERE {run('event')} = {_literal(dialect, 'committed')} "
        f"AND {run('complete')} = {_literal(dialect, True)} "
        f"AND {started} IS NOT NULL GROUP BY {run('stream')}) AS dex_r "
        "ON dex_s.dex_stream = dex_r.dex_run_stream WHERE dex_s.dex_rank = 1 "
        # So that a read cut short is cut at one table: every other is whole.
        "ORDER BY dex_landing_table"
    )
    return assert_select_only(sql, dialect=dialect)


class LandedLogs:
    """The recognized logs of one command: found for free, their ledgers priced, and
    then read or declined."""

    def __init__(
        self,
        adapter: Adapter,
        logs: Sequence[str],
        live: Callable[[], Iterable[str]],
    ) -> None:
        from ..maintain.raw_logs import _price, _Statement

        self._adapter = adapter
        self.logs = list(logs)
        self.answers: dict[str, RecognizedLog] = {}
        #: The latest complete load of each log whose contract was read.
        self.loads: dict[str, dict[str, Any]] = {}
        self.statements: list[Any] = []
        #: The namespaces this command's scope reaches.
        self.namespaces: set[str] = set()
        self.estimate = 0.0
        self._refused = False
        self._truncated = False
        self._rows: list[tuple[Ledger, dict[str, Any]]] = []
        if not self.logs:
            return
        from ..guards.cost_guard import CostGuardError

        listed = list(live())
        self.namespaces = {name.rpartition(".")[0] for name in listed}
        ledgers = find_ledgers(adapter, listed)
        if not ledgers:
            self._unknown(ContractReason.LEDGER_NOT_FOUND)
            return
        try:
            self.statements, self.estimate = _price(
                adapter,
                [_Statement(ledger_sql(one, adapter.dialect), one) for one in ledgers],
                self._refuse,
            )
        except CostGuardError:
            self._unknown(ContractReason.BUDGET_EXHAUSTED)
            return
        if not self.statements:
            self._unknown(ContractReason.PROBE_REFUSED)

    def __bool__(self) -> bool:
        return bool(self.logs)

    def _refuse(self, _statement: Any, _detail: str) -> None:
        self._refused = True

    def _unknown(self, reason: ContractReason) -> None:
        for identifier in self.logs:
            if identifier not in self.answers:
                self.answers[identifier] = RecognizedLog(
                    identifier=identifier, reason_code=reason.value
                )

    def decline(
        self, reason: ContractReason, known: dict[str, RecognizedLog] | None = None
    ) -> None:
        """Leave the ledgers unread and say why. A contract an earlier run kept
        still stands; the age of its latest load does not."""

        for identifier in self.logs:
            held = (known or {}).get(identifier)
            if identifier not in self.answers and held is not None and held.known:
                self.answers[identifier] = held
                self.loads[identifier] = {
                    "status": "unchecked",
                    "reason_code": reason.value,
                }
        self._unknown(reason)

    def read(self, timeout_seconds: float, now: str) -> None:
        """Read every ledger. A refusal of the cost guard's goes through, with the
        ledgers read before it already answered for."""

        from ..guards.cost_guard import CostGuardError

        for statement in self.statements:
            try:
                answer = self._adapter.run_query(
                    statement.sql,
                    max_rows=MAX_STREAMS,
                    timeout_seconds=timeout_seconds,
                )
            except CostGuardError:
                self._answer(now)
                raise
            except Exception:
                self._refused = True
                continue
            spelled = [
                str(name).lower().removeprefix("dex_") for name in answer.columns
            ]
            rows = [dict(zip(spelled, cells, strict=True)) for cells in answer.cells]
            if answer.truncated and rows:
                # The last table's rows may go on past the cut, and one that
                # contradicts the others would be missing.
                self._truncated = True
                cut = rows[-1].get("landing_table")
                rows = [row for row in rows if row.get("landing_table") != cut]
            self._rows += [(statement.about, row) for row in rows]
        self._answer(now)
        self._unknown(
            ContractReason.PROBE_REFUSED
            if self._refused
            else ContractReason.LEDGER_TOO_LARGE
            if self._truncated
            else ContractReason.STREAM_NOT_IN_LEDGER
        )

    def _answer(self, now: str) -> None:
        """Each log the rows read so far name."""

        from ..maintain.freshness import temporal_kind

        said: dict[str, list[tuple[Ledger, dict[str, Any]]]] = {}
        for ledger, row in self._rows:
            named = row.get("landing_table")
            for found in self.logs if isinstance(named, str) else ():
                if names(str(named), found) and (ledger, row) not in said.setdefault(
                    found, []
                ):
                    said[found].append((ledger, row))
        for identifier, rows in said.items():
            if len(rows) > 1:
                self.answers[identifier] = RecognizedLog(
                    identifier=identifier,
                    reason_code=ContractReason.LEDGER_AMBIGUOUS.value,
                )
                continue
            [(ledger, row)] = rows
            log = read_contract(identifier, row)
            log.ledger, log.loads_relation = ledger.namespace, ledger.runs
            log.read_at = now
            self.answers[identifier] = log
            if not log.known:
                continue
            complete = int(row.get("complete") or 0)
            started = ledger.run_columns["started_at"][1]
            if temporal_kind(self._adapter.dialect, started) is None:
                self.loads[identifier] = {
                    "status": "unchecked",
                    "reason_code": "not_temporal",
                }
                continue
            self.loads[identifier] = {
                "status": "found" if complete else "none",
                "complete_loads": complete,
                **({"age_seconds": int(row["age"])} if complete else {}),
            }

    def block(self, identifier: str, *, values_free: bool) -> dict[str, Any]:
        """What the log's dataset carries."""

        block = self.answers[identifier].report(values_free=values_free)
        if identifier in self.loads:
            block["latest_complete_load"] = self.loads[identifier]
        return block
