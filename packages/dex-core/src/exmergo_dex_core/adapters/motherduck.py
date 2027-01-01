"""The MotherDuck adapter (#822): one MotherDuck database, read live under
the cost guard.

MotherDuck speaks DuckDB's dialect, so this subclasses the DuckDB adapter, but
it is not free: it bills compute (per query on a Pulse instance, wall clock
plus a cooldown tail on every other size). Two doors, kept apart:

- ``_catalog``: what MotherDuck serves from synced metadata, which never
  appears as an instance query. The inventory (``duckdb_tables()``,
  ``duckdb_views()``), each table's columns, its row count
  (``estimated_size``: exact on a table with no deletes, high on one that has
  had rows deleted and not yet compacted) and its compressed bytes
  (``pragma_storage_info``). Free, never charged.
- ``_billed_run``: every statement that scans rows (a profile's aggregates, a
  query, a distinct count). Charged against the cost gate before it runs,
  capped by a watchdog that interrupts it on the server when the budget runs
  out, and settled from its measured wall time afterwards, failed or not.

The cooldown a wall-clock instance bills after a command's last statement
belongs to the command, not to a statement: :class:`_InstanceUptime` quotes it
once in the handshake and settles it as a ledger line of its own.

dbt builds on MotherDuck itself, into ``motherduck.dev`` (#1816), so a read
of the dev target comes through this adapter like any other read.

The token is found by ``motherduck_token.discover`` (#1818). One from the
environment is left to the extension, which reads it there itself; one found
in a dbt profile is handed to the connection's config, and to nothing else.
A connection error is rebuilt from the database name and a stable reason,
because the extension's own text can quote a local path under ``$HOME``.
"""

from __future__ import annotations

import contextlib
import dataclasses
import threading
import time
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import Any

from .. import motherduck_pricing as pricing
from ..engine_version import running_version
from ..envelope import EstimateQuality, Paradigm
from ..errors import ConnectorError
from ..guards.cost_guard import CeilingRequiredError, OverCeilingError
from ..guards.sql_guard import assert_select_only
from . import json_shape
from .base import (
    ColumnMeta,
    ObjectMeta,
    QueryResult,
    ValueDomainSample,
    affordable_combinations,
    dev_target_entries,
    is_blob_type,
    json_safe,
)
from .duckdb import _COLUMN_BATCH, DuckDBAdapter, _quote_ident, _refusal


class MotherDuckConnectionError(ConnectorError):
    """MotherDuck could not be opened. The message names the database and a
    stable reason, never the connection string or the extension's text."""


#: The unit a refusal names: what ``--budget`` is raised in.
_UNIT = "compute-second"

#: How far past its estimate a statement may run before the watchdog stops it,
#: where the ceiling has room. The watchdog is capped by what the command
#: booked, not by ``--budget``, and a statement is priced from the bytes it
#: reads: a join or a slow round trip outruns that without being runaway work.
#: Without headroom the cap is the estimate itself, and no larger budget could
#: ever let such a statement finish. Booked, never billed: settlement records
#: what the statement ran for, and the rest is released.
_STATEMENT_HEADROOM = 4.0
_HEADROOM_STEPS = (_STATEMENT_HEADROOM, 3.0, 2.0, 1.5)


@dataclasses.dataclass(frozen=True)
class DbtStop:
    """What interrupting a dbt run's statements on MotherDuck did (#1817)."""

    found: int
    interrupted: int
    lingered: float
    still_running: int = 0
    error: str | None = None

    @property
    def confirmed(self) -> bool:
        """Every statement found was stopped before the polling gave up."""

        return self.error is None and self.still_running == 0

    def describe(self) -> str:
        if self.error is not None:
            return (
                "Dex could not list dbt's statements on MotherDuck "
                f"({self.error}), so one may run on until MotherDuck notices the "
                "disconnect, about twenty seconds when checked live"
            )
        if not self.found:
            return "no dbt statement was running on MotherDuck when Dex stopped dbt"
        if self.still_running:
            return (
                f"Dex interrupted dbt's statement on MotherDuck, and "
                f"{self.still_running} was still running {self.lingered:.0f}s "
                "later, so it may still be billing"
            )
        return (
            f"Dex interrupted dbt's statement on MotherDuck "
            "(md_interrupt_server_connection) before stopping dbt, and it was "
            f"gone {self.lingered:.1f}s later"
        )


class _InstanceUptime:
    """What a wall-clock instance bills a command beyond its statements.

    A standard, jumbo, mega or giga instance stays up, billed, for its cooldown
    after the last statement, and bills at least a minute once woken. Both
    belong to the command, so no statement estimate carries them: the handshake
    quotes them once (``command_args.with_uptime``), the first billed statement
    charges them against the gate, the watchdog holds them out of every
    statement's cap, and :meth:`settle` books them as ledger lines of their own
    on every exit, a failed command included. A command that ran no billed
    statement woke nothing and owes nothing.

    One cooldown per command, stated high on purpose: two commands inside one
    cooldown window share an instance that is already up, and a read-scaling
    token cannot read the usage views that would show it.
    """

    def __init__(self, gate: Any, instance: str, cooldown_seconds: int | None) -> None:
        self._gate = gate
        self._instance = instance
        self._cooldown = cooldown_seconds
        self._tail = pricing.tail_seconds(instance, cooldown_seconds)
        self._admitted = False
        self._charged = False
        self._settled = False
        self._ran = False
        self._recorded = 0.0

    def pending(self) -> float:
        if self._settled:
            return 0.0
        return self._tail + pricing.minimum_top_up(
            self._instance, self._recorded, self._tail
        )

    def quote(self) -> float:
        return 0.0 if self._admitted or self._charged else self.pending()

    def admit(self) -> None:
        self._admitted = True

    def share(self) -> float:
        """What the first billed statement still has to charge."""

        return 0.0 if self._charged else self.pending()

    def charged(self) -> None:
        self._charged = True

    def charge_share(self) -> float:
        owed = self.share()
        self._charged = True
        return owed

    def observe(self, seconds: float, *, span: float | None = None) -> None:
        self._ran = True
        self._recorded += max(float(seconds), 0.0)

    def estimate_note(self) -> str:
        return (
            f"includes {self._tail:g} compute-seconds no statement will report: a "
            f"{self._instance} instance stays up, billed, for its cooldown after "
            "the last statement. A read-scaling token on a pulse instance bills "
            "per query instead"
        )

    def settle(self) -> tuple[float, list[str]]:
        """The cost gate's ``settle_overhead``. Books the lines itself, so the
        ledger names them, and reports nothing further for the gate to book."""

        if self._settled:
            return 0.0, []
        self._settled = True
        if not self._ran:
            return 0.0, []
        booked = pricing.bill_tail(
            self._gate, self._instance, self._cooldown, self._recorded
        )
        return 0.0, [
            f"{booked:g} compute-seconds settled beyond the statements: the "
            f"{self._instance} instance's cooldown after the last one"
        ]


def _default_connect(target: str, *, config: dict[str, Any]):
    import duckdb

    return duckdb.connect(target, read_only=True, config=config)


class MotherDuckAdapter(DuckDBAdapter):
    """A read-only, cost-gated view of one MotherDuck database."""

    name = "motherduck"
    dialect = "duckdb"
    paradigm = Paradigm.COMPUTE_TIME
    estimate_quality = EstimateQuality.APPROXIMATE
    #: DuckDB declares its metadata read free because nothing bills locally;
    #: MotherDuck bills compute time, and declares no cost for a metadata
    #: probe, so a plan reports one as unknown rather than inherit the zero
    #: (#1724).
    metadata_probe_estimate = None

    def __init__(
        self,
        *,
        target: Any,
        cost_gate: Any = None,
        connect: Callable[..., Any] | None = None,
        mirror_path: Path | None = None,
        mirror_refreshed_at: str | None = None,
        scope_origin: Any = None,
        token: Any = None,
    ) -> None:
        #: What each `explore shape` statement built here is priced at.
        self._walk_seconds: dict[str, float] = {}
        self.target = target
        #: The discovered token (``motherduck_token.MotherDuckToken``), whose
        #: value never reaches a rendering.
        self._token = token
        self.cost_gate = cost_gate
        self.scope_origin = scope_origin
        self._connect_fn = connect or _default_connect
        self._mirror_path = mirror_path
        self._mirror_refreshed_at = mirror_refreshed_at
        self._exact_rows: dict[str, int] = {}
        self._notes: dict[str, list[str]] = {}
        self._scan_bytes_memo: dict[str, int | None] = {}
        self._last_total: int | None = None
        self._precharged = False
        self._uptime: _InstanceUptime | None = None
        self._uptime_gate: Any = None
        self._dev_target: tuple[str, ...] | None = None
        super().__init__(
            pricing.connection_string(target.database, running_version() or "unknown"),
            memory_limit=target.memory_limit,
            threads=target.threads,
        )

    # --- connection --------------------------------------------------------

    def _connect(self):
        config: dict[str, Any] = {
            "memory_limit": self._memory_limit,
            "threads": self._threads,
        }
        token = self._token
        if token is not None and token.source != "environment":
            config["motherduck_token"] = token.value
        try:
            return self._connect_fn(self.path, config=config)
        except Exception as exc:
            raise MotherDuckConnectionError(
                f"could not open MotherDuck database '{self.target.database}' "
                f"read-only ({type(exc).__name__}). Check that the token in "
                "MOTHERDUCK_TOKEN can read it; a share must first be attached to "
                "the workspace under an alias (references/motherduck.md)"
            ) from None

    def _catalog(self, sql: str, params: list | None = None):
        """A catalog statement: served from synced metadata, never billed."""

        return DuckDBAdapter._run_select(self, sql, params)

    # --- the billed door -----------------------------------------------------

    @property
    def warehouse_uptime(self) -> _InstanceUptime | None:
        """This command's cooldown model, or ``None`` on a pulse instance,
        which bills per query and nothing after. Rebuilt whenever the engine
        swaps the cost gate, and installed on it, so the gate settles what the
        model owes on every exit."""

        gate = self.cost_gate
        if gate is None or self.target.instance == "pulse":
            return None
        if self._uptime is None or self._uptime_gate is not gate:
            self._uptime = _InstanceUptime(
                gate, self.target.instance, self.target.cooldown_seconds
            )
            self._uptime_gate = gate
            gate.settle_overhead = self._uptime.settle
        return self._uptime

    def _gate(self) -> Any:
        if self.cost_gate is None:
            raise CeilingRequiredError(
                "MotherDuck bills compute, and this adapter was opened with no "
                "cost gate, so nothing that scans rows runs on it"
            )
        return self.cost_gate

    def _try_charge(self, estimate: float) -> bool:
        """Optional spend inside the confirmed budget: charged, with the
        command's cooldown where no statement has charged it yet, or declined."""

        gate = self._gate()
        uptime = self.warehouse_uptime
        share = uptime.share() if uptime is not None else 0.0
        if not gate.try_charge(estimate + share):
            return False
        # The estimates fit, but an earlier statement may have run past its
        # own: with under a second of measured budget left the statement could
        # not be capped, so it is declined here rather than refused mid-profile.
        try:
            gate.statement_cap(
                unit=_UNIT,
                reserve=uptime.pending() if uptime is not None else 0.0,
                reserve_in_booking=True,
            )
        except OverCeilingError:
            gate.release_charge(estimate + share)
            return False
        if uptime is not None:
            uptime.charged()
        return True

    def _billed_run(
        self,
        sql: str,
        params: list | None = None,
        *,
        estimate: float,
        charged: bool = False,
        timeout_seconds: float | None = None,
        fetch_rows: int | None = None,
    ) -> list:
        """The single billed door: charge, cap, run, settle.

        The statement is charged against the gate before it runs (unless an
        escalation already charged it). A watchdog interrupts it when what is
        left of the confirmed budget runs out, with the cooldown held back, or
        at the caller's own timeout where that is tighter; an interrupt cancels
        the work on the server. Whatever it ran for is settled from the wall
        clock, on failure too, since the instance billed it either way.
        """

        gate = self._gate()
        uptime = self.warehouse_uptime
        headroom = 0.0
        if not charged:
            share = uptime.share() if uptime is not None else 0.0
            # As much headroom as the ceiling has room for, largest first. It
            # is this statement's alone, and is given back once it has run, so
            # the next statement of the command finds its own estimate free.
            for factor in _HEADROOM_STEPS:
                if gate.try_charge(estimate * factor + share):
                    headroom = estimate * (factor - 1.0)
                    break
            else:
                gate.charge(estimate + share)
            if uptime is not None:
                uptime.charged()
        reserve = uptime.pending() if uptime is not None else 0.0
        try:
            cap = gate.statement_cap(
                unit=_UNIT, reserve=reserve, reserve_in_booking=True
            )
        except BaseException:
            gate.release_charge(headroom)
            raise
        limit: float | None = float(cap) if cap is not None else None
        budget_bound = limit is not None
        if timeout_seconds is not None and (limit is None or timeout_seconds < limit):
            limit, budget_bound = float(timeout_seconds), False

        expired = threading.Event()

        def _interrupt() -> None:
            expired.set()
            self._conn.interrupt()

        watchdog = threading.Timer(limit, _interrupt) if limit is not None else None
        started = time.monotonic()
        if watchdog is not None:
            watchdog.start()
        try:
            cursor = self._conn.execute(sql, params or [])
            return (
                cursor.fetchall()
                if fetch_rows is None
                else cursor.fetchmany(fetch_rows)
            )
        except Exception as exc:
            if expired.is_set():
                if budget_bound:
                    raise OverCeilingError(
                        f"the statement ran for {limit:g}s, all this command "
                        "could book for it, and was interrupted on MotherDuck. "
                        "Narrow it (a tighter filter, fewer joined rows), or "
                        "raise --budget where the ceiling is what bound it",
                        cost=gate.cost(),
                    ) from None
                raise TimeoutError(
                    f"query exceeded {limit:g}s and was interrupted; narrow it "
                    "(tighter filter, fewer columns) and retry"
                ) from exc
            refusal = _refusal(exc)
            if refusal is None:
                raise
            raise refusal from exc
        finally:
            # On every way out, the caller's own interrupt included: the
            # instance ran the statement for this long whatever ended it.
            if watchdog is not None:
                watchdog.cancel()
            gate.release_charge(headroom)
            self._settle_statement(time.monotonic() - started, sql)

    def _settle_statement(self, elapsed: float, sql: str) -> None:
        self._gate().record_billed(
            pricing.billed(elapsed, self.target.instance), statement=sql
        )
        uptime = self.warehouse_uptime
        if uptime is not None:
            uptime.observe(elapsed)

    def _run_select(self, sql: str, params: list | None = None):
        """Every inherited row scan lands here: priced from the tables the
        statement reads, then run through the billed door."""

        checked = assert_select_only(sql, dialect=self.dialect)
        charged = self._precharged
        rows = self._billed_run(
            checked,
            params,
            estimate=0.0 if charged else self._statement_estimate(checked),
            charged=charged,
        )
        self._last_total = None
        labels = [d[0] for d in self._conn.description or []]
        if len(rows) == 1 and "n_total" in labels:
            self._last_total = int(rows[0][labels.index("n_total")])
        return rows

    def run_query(
        self, sql: str, *, max_rows: int, timeout_seconds: float
    ) -> QueryResult:
        """Execute one firewall-approved SELECT, bounded in rows, wall time and
        compute-seconds (the tighter of the caller's timeout and what the
        confirmed budget has left)."""

        checked = assert_select_only(sql, dialect=self.dialect)
        rows = self._billed_run(
            checked,
            estimate=self._statement_estimate(checked),
            timeout_seconds=timeout_seconds,
            fetch_rows=max_rows + 1,
        )
        description = self._conn.description or []
        return QueryResult(
            columns=[d[0] for d in description],
            types=[str(d[1]) for d in description],
            cells=[[json_safe(v) for v in row] for row in rows[:max_rows]],
            truncated=len(rows) > max_rows,
        )

    def describe_query(self, sql: str) -> list[ColumnMeta]:
        """Output columns of one SELECT, without executing it. The statement is
        only planned, but MotherDuck plans on the instance, so it is charged at
        the statement floor like any other round trip."""

        checked = assert_select_only(sql, dialect=self.dialect)
        rows = self._billed_run(
            f"DESCRIBE ({checked})",
            estimate=pricing.statement_seconds(0, self.target.instance),
        )
        return [
            ColumnMeta(
                name=str(row[0]),
                data_type=str(row[1]),
                nullable=str(row[2]).upper() == "YES",
                ordinal=ordinal,
            )
            for ordinal, row in enumerate(rows)
        ]

    # --- estimation (free; feeds the confirm handshake) ----------------------

    def profile_estimate(
        self, identifiers: list[str], *, include_blobs: set[str] | None = None
    ) -> tuple[float, dict[str, float]]:
        """Compute-seconds to profile these objects: per object, the bytes it
        scans over the instance's scan rate, times its aggregate batches. Free:
        every input is catalog metadata. The cooldown is not in it."""

        blob_paths = include_blobs or set()
        per_table: dict[str, float] = {}
        for identifier in identifiers:
            _meta, columns = self.table_metadata(identifier)
            scan_columns = [
                c
                for c in columns
                if not is_blob_type(c.data_type)
                or f"{identifier}.{c.name}".lower() in blob_paths
            ]
            batches = max((len(scan_columns) + _COLUMN_BATCH - 1) // _COLUMN_BATCH, 1)
            per_table[identifier] = batches * self._scan_seconds(identifier)
        return sum(per_table.values()), per_table

    def query_estimate(self, sql: str) -> float:
        """Compute-seconds for one statement, from the bytes of the tables it
        reads. Free."""

        return self._statement_estimate(assert_select_only(sql, dialect=self.dialect))

    def relations_estimate(self, identifiers: Sequence[str]) -> float:
        """One statement that scans each of these relations once."""

        total = sum(self._scan_bytes(identifier) or 0 for identifier in identifiers)
        return pricing.statement_seconds(total, self.target.instance)

    def _scan_seconds(self, identifier: str) -> float:
        return pricing.statement_seconds(
            self._scan_bytes(identifier), self.target.instance
        )

    def json_shape_statement(
        self, identifier: str, column: ColumnMeta, **options: Any
    ) -> json_shape.JsonShapeStatement:
        """DuckDB's own statement, at a price: the walk bills compute here."""

        statement = super().json_shape_statement(identifier, column, **options)
        meta = self._get_object(identifier)
        self._walk_seconds[statement.sql] = json_shape.walk_seconds(
            self.name,
            None if meta is None else meta.row_count,
            self._scan_bytes(identifier),
        )
        return statement

    def _statement_estimate(self, sql: str) -> float:
        if sql in self._walk_seconds:
            return self._walk_seconds[sql]
        total = 0
        for identifier in self._referenced_objects(sql):
            total += self._scan_bytes(identifier) or 0
        return pricing.statement_seconds(total, self.target.instance)

    def _referenced_objects(self, sql: str) -> set[str]:
        """The inventoried objects a statement reads, by canonical identifier.
        A name the inventory does not hold (a CTE, a table function) prices as
        nothing; the statement floor still applies."""

        try:
            import sqlglot
            from sqlglot import expressions as exp

            parsed = sqlglot.parse_one(sql, read=self.dialect)
        except Exception:
            return set()
        ctes = {cte.alias_or_name.lower() for cte in parsed.find_all(exp.CTE)}
        found: set[str] = set()
        for table in parsed.find_all(exp.Table):
            parts = [p for p in (table.catalog, table.db, table.name) if p]
            if not parts or (len(parts) == 1 and parts[0].lower() in ctes):
                continue
            meta = self._get_object(".".join(parts))
            if meta is not None:
                found.add(meta.identifier)
        return found

    def _scan_bytes(self, identifier: str, _depth: int = 0) -> int | None:
        """Bytes a scan of this object reads. A table's are its storage bytes.
        A view stores nothing, so it is priced from the tables its definition
        reads, and from every allowlisted table where that cannot be worked
        out: high, never low."""

        meta = self._get_object(identifier)
        if meta is None:
            return None
        if meta.object_type != "view":
            return meta.byte_size
        if meta.identifier in self._scan_bytes_memo:
            return self._scan_bytes_memo[meta.identifier]
        total: int | None = None
        if _depth < 8:
            try:
                rows = self._catalog(
                    "SELECT sql FROM duckdb_views() WHERE database_name = ? "
                    "AND schema_name = ? AND view_name = ?",
                    [meta.database or self.target.database, meta.schema, meta.name],
                )
            except Exception:
                rows = []
            definition = str(rows[0][0]) if rows and rows[0][0] else ""
            read = {
                other
                for other in self._referenced_objects(definition)
                if other != meta.identifier
            }
            if read:
                total = sum(self._scan_bytes(other, _depth + 1) or 0 for other in read)
        if total is None:
            total = sum(
                other.byte_size or 0
                for other in self._objects.values()
                if other.object_type != "view"
            )
        self._scan_bytes_memo[meta.identifier] = total
        return total

    # --- billed profile reads -------------------------------------------------

    def _aggregate_batch(self, identifier: str, *args: Any, **kwargs: Any):
        """The aggregate scan counts every row, so the exact count replaces the
        catalog's estimate (high after deletes) and fills a view's, which the
        catalog does not keep."""

        aggregates = super()._aggregate_batch(identifier, *args, **kwargs)
        if self._last_total is not None:
            meta = self._get_object(identifier)
            key = meta.identifier if meta is not None else identifier
            self._exact_rows[key] = self._last_total
        return aggregates

    def exact_distinct_counts(
        self, identifier: str, columns: list[str]
    ) -> dict[str, int]:
        """Exact distinct counts, spent only within the confirmed budget: when
        what is left cannot cover the extra scans, nothing runs and uniqueness
        verdicts stay approximate."""

        if not columns:
            return {}
        batches = (len(columns) + _COLUMN_BATCH - 1) // _COLUMN_BATCH
        if not self._try_charge(batches * self._scan_seconds(identifier)):
            self._note(
                identifier,
                "distinct-count escalation skipped: the remaining budget could "
                "not cover the extra scan; uniqueness verdicts stay approximate",
            )
            return {}
        return self._precharged_call(
            lambda: DuckDBAdapter.exact_distinct_counts(self, identifier, columns)
        )

    def distinct_combination_counts(
        self, identifier: str, combinations: list[list[str]]
    ) -> dict[tuple[str, ...], int]:
        """Exact distinct count per column combination, narrowed to the ones
        the remaining budget can afford (they arrive best-ranked first)."""

        if not combinations:
            return {}
        unit = self._scan_seconds(identifier)
        probed, note = affordable_combinations(
            combinations, lambda prefix: unit * len(prefix), self._try_charge
        )
        if note:
            self._note(identifier, note)
        if not probed:
            return {}
        return self._precharged_call(
            lambda: DuckDBAdapter.distinct_combination_counts(self, identifier, probed)
        )

    def value_domain_counts(
        self, identifier: str, columns: list[str], *, limit: int
    ) -> dict[str, ValueDomainSample]:
        """Top values per column, spent only within the confirmed budget."""

        if not columns:
            return {}
        if not self._try_charge(self._scan_seconds(identifier)):
            self._note(
                identifier,
                "value-domain probe skipped: the remaining budget could not "
                "cover the extra scan; no value domain reported",
            )
            return {}
        return self._precharged_call(
            lambda: DuckDBAdapter.value_domain_counts(
                self, identifier, columns, limit=limit
            )
        )

    def _precharged_call(self, call: Callable[[], Any]) -> Any:
        """Run an inherited method whose statements an escalation already
        charged, so the billed door charges none of them a second time."""

        self._precharged = True
        try:
            return call()
        finally:
            self._precharged = False

    def _note(self, identifier: str, note: str) -> None:
        meta = self._get_object(identifier)
        key = meta.identifier if meta is not None else identifier
        notes = self._notes.setdefault(key, [])
        if note not in notes:
            notes.append(note)

    def table_notes(self, identifier: str) -> list[str]:
        """Notes the run accumulated for one object (skipped escalations)."""

        meta = self._get_object(identifier)
        key = meta.identifier if meta is not None else identifier
        return list(self._notes.get(key, []))

    def _current_database(self) -> str:
        return self.target.database

    # --- scope -------------------------------------------------------------

    def _schemas(self) -> list[str]:
        """The committed schemas, plus the dev schema while a command reads it.
        An empty allowlist reads every schema, the dev one included."""

        committed = list(self.target.schemas)
        if not committed or not self._dev_target:
            return committed
        known = {schema.lower() for schema in committed}
        return [*committed, *(d for d in self._dev_target if d not in known)]

    def read_dev_target(self, scope: str | Sequence[str] | None) -> None:
        """Also read ``motherduck.dev``, the schema dbt builds into (#1816),
        or stop reading it with ``None``.

        Kept apart from ``target.schemas`` because it is not a source the user
        committed: it is dex reading its own output for one command, and it may
        not exist yet, which reads as empty. A change forgets what was listed,
        since the scope that produced it has changed.
        """

        entries = dev_target_entries(scope, str.lower)
        if entries != self._dev_target:
            self._dev_target = entries
            self._objects.clear()

    def in_scope(self, namespace: str) -> bool:
        parts = [part.lower() for part in namespace.strip().split(".") if part]
        database = self.target.database.lower()
        allowed = {schema.lower() for schema in self._schemas()}
        if not parts:
            return False
        if len(parts) == 1:
            return parts[0] == database or not allowed or parts[0] in allowed
        if parts[0] != database:
            return False
        return not allowed or parts[1] in allowed

    def listing_covered(self, namespace: str) -> bool:
        """Whether this command's listing enumerated ``namespace`` (#1661).

        The catalog read filters to ``_schemas``' allowlist, so a cached
        relation outside it is absent without being gone: the boundary the
        listing read is ``in_scope``'s, spelled the same warehouse way. A
        single-component namespace is a schema name — the parent a legacy
        ``schema.relation`` cache spelling hands — never the database: a
        schema that shares the database's name is still uncovered where the
        allowlist excluded it."""

        parts = [part.lower() for part in namespace.strip().split(".") if part]
        if not parts:
            return False
        allowed = {schema.lower() for schema in self._schemas()}
        if len(parts) == 1:
            return not allowed or parts[0] in allowed
        if parts[0] != self.target.database.lower():
            return False
        return not allowed or parts[1] in allowed

    def _schema_filter(self) -> tuple[str, list[str]]:
        hidden = ", ".join("?" for _ in pricing.HIDDEN_SCHEMAS)
        clause = f"database_name = ? AND schema_name NOT IN ({hidden})"
        params: list[str] = [self.target.database, *pricing.HIDDEN_SCHEMAS]
        schemas = self._schemas()
        if schemas:
            clause += f" AND lower(schema_name) IN ({', '.join('?' for _ in schemas)})"
            params.extend(schema.lower() for schema in schemas)
        return clause, params

    # --- catalog -----------------------------------------------------------

    def capabilities(self) -> dict[str, object]:
        version = self._catalog("SELECT version()")[0][0]
        try:
            mode = str(self._catalog("SELECT current_setting('access_mode')")[0][0])
        except Exception:
            mode = "unknown"
        extension_version = self._extension_version()
        instance = self.target.instance
        caps: dict[str, object] = {
            "connector": self.name,
            "dialect": self.dialect,
            "read_only": True,
            "session_read_only": mode.lower() == "read_only",
            "paradigm": self.paradigm.value,
            "engine_version": version,
            "extension_version": extension_version,
            "database": self.target.database,
            "schema_count": len(self._schemas()),
            "instance": instance,
            "cooldown_seconds": pricing.cooldown_for(
                instance, self.target.cooldown_seconds
            ),
            "live_reads": "priced",
            # Where the token came from and whether it can build, never its
            # value (#1818). `can_build` is null where its kind is unknown. Not
            # keyed `token`: the envelope refuses a credential-like key.
            "auth": self._token.describe() if self._token is not None else None,
            "mirror": {
                "path": self.target.mirror_relative,
                "exists": bool(self._mirror_path and self._mirror_path.is_file()),
                "refreshed_at": self._mirror_refreshed_at,
            },
            "resource_bounds": {
                "memory_limit": self._memory_limit,
                "threads": self._threads,
            },
        }
        gate = self.cost_gate
        if gate is not None:
            cost = gate.cost()
            caps["budget"] = {
                "unit": "compute-seconds",
                "ceiling_seconds": cost.ceiling,
                "session_spent_today_seconds": gate.session_spent_now(),
            }
        caps["notes"] = [
            "where the token is a read-scaling one, Dex reads a replica, which "
            "can trail the database by seconds for a new table and by a minute "
            "or more for a new schema or database"
        ]
        if instance != "pulse":
            tail = pricing.cooldown_for(instance, self.target.cooldown_seconds)
            caps["warnings"] = [
                f"motherduck.instance is {instance}, which bills wall clock: every "
                f"billed command costs at least "
                f"{pricing.WALL_CLOCK_MINIMUM_SECONDS:g} seconds plus a {tail}-second "
                "cooldown after its last statement. A read-scaling token on a pulse "
                "instance bills per query instead"
            ]
        return caps

    def _extension_version(self) -> str | None:
        """The MotherDuck extension's version. ``md_version()`` answers under
        ``saas_mode``, which blocks ``duckdb_extensions()`` (it lists the local
        extension directory); a local stand-in has neither, hence the fallback."""

        for sql in (
            "SELECT md_version()",
            "SELECT extension_version FROM duckdb_extensions() "
            "WHERE extension_name = 'motherduck'",
        ):
            try:
                rows = self._catalog(sql)
            except Exception:  # noqa: S112
                continue
            if rows and rows[0][0] is not None:
                return str(rows[0][0])
        return None

    def _check_scope_exists(self) -> None:
        """A ``--scope`` entry that names no schema of the database is refused,
        never read as an empty answer. A committed allowlist entry is the
        project's own, and may name an empty or future schema."""

        if self.scope_origin != "--scope" or not self.target.schemas:
            return
        rows = self._catalog(
            "SELECT schema_name FROM duckdb_schemas() WHERE database_name = ?",
            [self.target.database],
        )
        present = {str(name).lower() for (name,) in rows}
        missing = [s for s in self.target.schemas if s.lower() not in present]
        if missing:
            from ..connect import ScopeError

            raise ScopeError(
                f"--scope {', '.join(missing)} names no schema of "
                f"{self.target.database}; schemas: {', '.join(sorted(present))}"
            )

    def stop_dbt_statements(
        self, profile: str, target: str, *, wait_seconds: float = 60.0
    ) -> DbtStop:
        """Interrupt, on MotherDuck, the statements a dbt run of this
        ``profile`` and ``target`` is running, before Dex stops the dbt process
        at the budget (#1817).

        Stopping dbt alone does not stop its statement: checked on a live
        account (2026-12), a statement ran on for about twenty seconds after
        its client died, until MotherDuck noticed the disconnect, billing all
        of it. ``md_interrupt_server_connection`` stops one in under a second.
        dbt's statements are found by the query comment dbt prefixes every one
        with, which names the profile and the target; the listing shows only
        this account's own connections. Then polls until each is gone, for at
        most ``wait_seconds``, and reports how long any lingered: billed time
        the settlement adds. Never raises: a stop that could not be confirmed
        is reported as such."""

        marker = '/* {"app": "dbt"%'
        try:
            # Fixed, engine-built statements over MotherDuck's own functions,
            # on this adapter's connection rather than through the row-scan
            # door: they read no table and bill no scan.
            rows = self._conn.execute(
                "SELECT DISTINCT client_connection_id FROM "
                "md_active_server_connections() WHERE client_query LIKE ? "
                "AND client_query LIKE ? AND client_query LIKE ?",
                [
                    marker,
                    f'%"profile_name": "{profile}"%',
                    f'%"target_name": "{target}"%',
                ],
            ).fetchall()
        except Exception as exc:
            return DbtStop(
                found=0, interrupted=0, lingered=0.0, error=type(exc).__name__
            )
        ids = [row[0] for row in rows]
        interrupted = 0
        for connection_id in ids:
            with contextlib.suppress(Exception):
                (done,) = self._conn.execute(
                    "SELECT md_interrupt_server_connection(?)", [connection_id]
                ).fetchone()
                interrupted += bool(done)
        started = time.monotonic()
        remaining = list(ids)
        while remaining and time.monotonic() - started < wait_seconds:
            try:
                active = {
                    row[0]
                    for row in self._conn.execute(
                        "SELECT client_connection_id FROM "
                        "md_active_server_connections() WHERE client_query IS NOT NULL"
                    ).fetchall()
                }
            except Exception:
                break
            remaining = [cid for cid in remaining if cid in active]
            if remaining:
                time.sleep(0.5)
        lingered = time.monotonic() - started if ids else 0.0
        return DbtStop(
            found=len(ids),
            interrupted=interrupted,
            lingered=lingered,
            still_running=len(remaining),
        )

    def dev_schema_exists(self, schema: str) -> bool:
        """Whether ``schema`` exists in the configured database, for the dev
        target's preflight (#1819). Free: synced catalog metadata.

        A database the token cannot see is a refusal, never ``False``: dbt
        creates a missing schema on its first build, but never a database.
        """

        rows = self._catalog(
            "SELECT schema_name FROM duckdb_schemas() WHERE database_name = ?",
            [self.target.database],
        )
        if not rows:
            raise MotherDuckConnectionError(
                f"MotherDuck database '{self.target.database}' is not visible "
                "to the token in MOTHERDUCK_TOKEN"
            )
        return schema.lower() in {str(name).lower() for (name,) in rows}

    def list_objects(self, *, include_views: bool = True) -> list[ObjectMeta]:
        self._check_scope_exists()
        clause, params = self._schema_filter()
        sql = f"""
            SELECT database_name, schema_name, table_name,
                   estimated_size, column_count, 'table' AS object_type
            FROM duckdb_tables() WHERE NOT internal AND {clause}
        """  # noqa: S608
        all_params = list(params)
        if include_views:
            sql += f"""
            UNION ALL
            SELECT database_name, schema_name, view_name,
                   NULL, column_count, 'view'
            FROM duckdb_views() WHERE NOT internal AND {clause}
            """  # noqa: S608
            all_params += params
        sql += " ORDER BY schema_name, table_name"
        objects: list[ObjectMeta] = []
        for db, schema, name, est_size, col_count, obj_type in self._catalog(
            sql, all_params
        ):
            meta = ObjectMeta(
                identifier=f"{db}.{schema}.{name}",
                object_type=obj_type,
                schema=schema,
                name=name,
                database=db,
                row_count=int(est_size) if est_size is not None else None,
                byte_size=self._bytes(db, schema, name)
                if obj_type == "table"
                else None,
                column_count=int(col_count) if col_count is not None else 0,
            )
            objects.append(meta)
            self._objects[meta.identifier] = meta
        return objects

    def _bytes(self, db: str, schema: str, name: str) -> int | None:
        """Compressed bytes from the storage info, a free metadata read."""

        qualified = ".".join(_quote_ident(part) for part in (db, schema, name))
        try:
            rows = self._catalog(pricing.STORAGE_BYTES_SQL, [qualified])
        except Exception:
            return None
        if not rows or rows[0][0] is None:
            return None
        return int(rows[0][0]) * pricing.BLOCK_SIZE_BYTES

    def list_namespace_objects(self, schema: str) -> list[str]:
        rows = self._catalog(
            """
            SELECT table_name FROM duckdb_tables()
            WHERE NOT internal AND database_name = ? AND schema_name = ?
            UNION ALL
            SELECT view_name FROM duckdb_views()
            WHERE NOT internal AND database_name = ? AND schema_name = ?
            """,
            [self.target.database, schema, self.target.database, schema],
        )
        return sorted(str(name) for (name,) in rows)

    def table_columns(self, identifier: str) -> list[ColumnMeta]:
        meta = self._get_object(identifier)
        if meta is not None:
            db, schema, name = (
                meta.database or self.target.database,
                meta.schema,
                meta.name,
            )
        else:
            db, schema, name = self._split(identifier)
        rows = self._catalog(
            """
            SELECT column_name, data_type, is_nullable, column_index
            FROM duckdb_columns()
            WHERE database_name = ? AND schema_name = ? AND table_name = ?
            ORDER BY column_index
            """,
            [db, schema, name],
        )
        return [
            ColumnMeta(name=c, data_type=str(t), nullable=bool(n), ordinal=int(i))
            for c, t, n, i in rows
        ]

    def table_metadata(self, identifier: str) -> tuple[ObjectMeta, list[ColumnMeta]]:
        """Row count from ``estimated_size``, free: exact on MotherDuck except
        after deletes, which it keeps counting until the table is compacted.
        There is no billed ``COUNT(*)`` here. Once a profile's aggregate scan
        has counted the rows, that exact count is reported instead, and it is
        the only count a view ever has."""

        meta = self._get_object(identifier)
        if meta is None:
            raise LookupError(identifier)
        columns = self.table_columns(identifier)
        exact = self._exact_rows.get(meta.identifier)
        return (
            dataclasses.replace(
                meta,
                column_count=len(columns),
                row_count=exact if exact is not None else meta.row_count,
            ),
            columns,
        )

    def billed_statement_seconds(self, seconds: float) -> float:
        """What a statement dbt ran for ``seconds`` bills: on pulse at least
        one CU-second (#1817)."""

        return pricing.billed(seconds, self.target.instance)

    def size_estimate(self, byte_sizes: Sequence[int]) -> float:
        """One statement that scans tables of these byte sizes once each.
        Nothing a command of Dex's own bills on top (the cooldown, the
        one-minute minimum) is added: the run this prices is not Dex's."""

        return pricing.statement_seconds(
            sum(int(size) for size in byte_sizes), self.target.instance
        )

    def describe_estimate(
        self, estimate: float, per_table: dict[str, float] | None = None
    ) -> dict[str, object]:
        data = pricing.describe(
            pricing.Estimate(dict(per_table or {}), float(estimate)),
            instance=self.target.instance,
            compute_unit_price_usd=self.target.compute_unit_price_usd,
        )
        data["estimate_quality"] = "heuristic"
        notes = [
            "priced from each table's compressed storage bytes over a scan rate "
            "set high on purpose; when the confirmed budget runs out, Dex "
            "interrupts its own statement on MotherDuck, and in a build interrupts "
            "dbt's statement there before stopping dbt"
        ]
        uptime = self.warehouse_uptime
        if uptime is not None and uptime.pending() > 0:
            notes.append(uptime.estimate_note())
        data["notes"] = notes
        return data

    def spend_display(self) -> dict:
        """The settled spend's dollar translation, beside the compute-seconds."""

        gate = self.cost_gate
        if gate is None:
            return {}
        billed = float(gate.spend_summary().get("seconds_billed") or 0.0)
        return {
            "instance": self.target.instance,
            "usd_billed": pricing.dollars(
                billed, self.target.instance, self.target.compute_unit_price_usd
            ),
        }
