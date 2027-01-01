"""An observed source's probe, run on a values-free engine (#1729).

The source observation sensor (:mod:`.dagster.observation`) asks this module,
once per tick, what each observed source's probe reads. It answers with
:class:`ProbeReading` records: codes, counts and digests, never a value from a
table, so the sensor can decide whether new data arrived without holding one.

- **What each rung reads** is :mod:`.orchestration_probe`'s, the statement the
  plan prices. ``metadata`` reads the adapter's ``last_modified`` (catalog
  metadata, no row, no ledger row). Where a connector keeps none, a connector
  that bills nothing reads the ``scan`` statement instead and the reading says
  so (``rung: scan``, ``requested_rung: metadata``); one that bills records
  ``unchecked`` with ``metadata_unavailable`` and spends nothing.
- **Every statement goes through the query firewall and the cost gate**, the
  runner ``explore query`` uses (as :mod:`.maintain.arrival` reads its counts),
  so it is priced, booked in the ledger and held to the values-free shape. On a
  billed connector a statement runs only under the committed
  ``budget.ceiling``; with none, every source is ``unchecked`` with
  ``no_committed_budget`` before any connection opens, a ``metadata`` read
  included (it goes through no gate, but the ceiling is what admits the
  process to a billed warehouse at all). Each source's statement is its own
  command against the gate, so one source never spends another's room under
  the ceiling. The store's ``lock_scope`` is recorded, never a reason to
  refuse.
- **Never "no new data" by default.** A read that was refused, over the
  ceiling, unreachable or otherwise did not complete is ``unchecked`` with a
  ``reason`` code. The sensor reads only a completed reading as evidence.

A window's fingerprint is a digest of its rung, bound, row count and seconds
sum; a ``metadata`` reading's is a digest of its rung and modified time. Each
digest names its rung, so a version read from metadata never equals one read
from capture times. Only the digests and the row counts leave this module.

The engine's held connection is closed when :func:`observe` returns, its spend
settled, so a long-lived Dagster process holds no reservation and no DuckDB
file lock between ticks.
"""

from __future__ import annotations

import hashlib
import logging
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from enum import Enum
from typing import TYPE_CHECKING, Any, Literal

from pydantic import Field

from .envelope import Paradigm
from .maintain.diagnosis_codes import Code, Identifier, LockScope
from .maintain.observations import Value
from .orchestration_probe import (
    ROWS_CURRENT,
    ROWS_PREVIOUS,
    SECONDS_CURRENT,
    SECONDS_PREVIOUS,
    probe_read,
    window_bound,
)

if TYPE_CHECKING:
    from .engine import DexEngine

__all__ = [
    "COMMAND",
    "SCHEMA",
    "SCHEMA_RESOURCE",
    "VERSION",
    "ObservationCodes",
    "ObservationStatus",
    "ObservedSource",
    "ProbeReading",
    "Window",
    "json_schema",
    "observe",
    "schema",
]

#: The command name the probe's statements are gated and ledgered under.
COMMAND = "orchestration observe"

Rung = Literal["metadata", "pruned", "scan"]

# Why a probe did not read: stable codes the sensor writes as they are.
NO_COMMITTED_BUDGET = "no_committed_budget"
METADATA_UNAVAILABLE = "metadata_unavailable"
SOURCE_NOT_LISTED = "source_not_listed"
COLUMN_MISSING = "column_missing"
NOT_TEMPORAL = "not_temporal"
UNREACHABLE = "unreachable"
UNREADABLE = "unreadable"
METADATA_READ_BILLED = "metadata_read_billed"

_LOG = logging.getLogger(__name__)

#: Refusals a statement can end with, by exception class name, as
#: :mod:`.maintain.diagnose` maps them.
_REFUSALS: tuple[tuple[str, str], ...] = (
    ("SessionCeilingDecisionRequiredError", "session_ceiling_undecided"),
    ("ConfirmationRequiredError", "not_confirmed"),
    ("CeilingRequiredError", NO_COMMITTED_BUDGET),
    ("OverCeilingError", "over_ceiling"),
    ("BudgetExhaustedError", "over_ceiling"),
    ("SpendLockTimeoutError", "spend_lock_timeout"),
    ("LedgerUnreadableError", "ledger_unreachable"),
    ("QueryRefusedError", "refused"),
    ("NotSelectOnlyError", "refused"),
    ("ConnectorError", UNREACHABLE),
    ("WarehouseQueryError", "warehouse_error"),
)


@dataclass(frozen=True)
class ObservedSource:
    """One source to probe: its dbt ``unique_id``, the relation as the manifest
    names it (``database`` may be empty), the rung and column its schedule
    entry names, and the bound of the window the sensor fingerprinted last
    (``None`` on a first tick, or after a reset cursor)."""

    unique_id: str
    database: str | None
    schema: str
    name: str
    rung: Rung
    column: str | None
    previous_bound: int | None = None


@dataclass(frozen=True)
class Window:
    """A window's bound (whole UTC epoch seconds), the rows in it, and its
    fingerprint."""

    bound: int
    rows: int
    fingerprint: str


@dataclass(frozen=True)
class ProbeReading:
    """What one source's probe read, or why it read nothing.

    ``status`` is ``read`` or ``unchecked`` (``reason`` says why). A read
    carries ``previous`` (the window the sensor fingerprinted last, at its
    bound) and ``current`` (the window this tick starts); a ``metadata`` read
    carries one fingerprint in both and no row counts. ``rung`` is the rung
    read, ``requested_rung`` the schedule entry's."""

    unique_id: str
    status: Literal["read", "unchecked"]
    rung: Rung
    requested_rung: Rung
    reason: str | None = None
    previous: Window | None = None
    current: Window | None = None
    paradigm: str | None = None
    lock_scope: str = "unknown"


def observe(
    engine: DexEngine,
    sources: Sequence[ObservedSource],
    *,
    now: datetime | None = None,
) -> list[ProbeReading]:
    """Each source's reading, in ``sources``' order.

    Runs inside :func:`~.values_free.reduced_scope`, under the committed
    ``budget.ceiling`` on a billed connector, and closes the engine's
    connection before it returns. Never raises for a source it could not read:
    that source's reading is ``unchecked`` with its reason."""

    from .storage import lock_scope_of
    from .values_free import reduced_scope, require_allowed

    paradigm = engine.paradigm
    scope = lock_scope_of(engine.store)
    common = {
        "paradigm": paradigm.value if paradigm is not None else None,
        "lock_scope": scope.value if scope is not None else "unknown",
    }
    billed = paradigm is not None and paradigm is not Paradigm.FREE_LOCAL
    committed = engine.config.budget.ceiling
    moment = now or datetime.now(UTC)
    current_bound = window_bound(moment)

    readings: dict[int, ProbeReading] = {}
    if billed and committed is not None and _catalog_read_billed(engine):
        # Opening the connection and listing the sources is billed activity
        # there (a Serverless workgroup wakes, with its minimum), and it would
        # run before any statement is admitted: nothing opens.
        for i, source in enumerate(sources):
            readings[i] = _unchecked(source, source.rung, METADATA_READ_BILLED, common)
        return [readings[i] for i in range(len(sources))]
    if billed and committed is None:
        # Nothing opens: a metadata read needs a connection too, and the
        # committed ceiling is what admits this process to the warehouse.
        for i, source in enumerate(sources):
            readings[i] = _unchecked(source, source.rung, NO_COMMITTED_BUDGET, common)
        return [readings[i] for i in range(len(sources))]

    held_budget = engine.budget
    try:
        if billed and committed is not None:
            engine.budget = (
                committed if held_budget is None else min(held_budget, committed)
            )
        with reduced_scope(COMMAND):
            require_allowed(engine.result_mode, COMMAND)
            try:
                adapter = engine._adapter(COMMAND)
                listed = [meta.identifier for meta in adapter.list_objects()]
            except Exception as exc:
                code = _refusal_code(exc, default=UNREACHABLE)
                for i, source in enumerate(sources):
                    readings[i] = _unchecked(source, source.rung, code, common)
                return [readings[i] for i in range(len(sources))]
            pending: list[tuple[int, ObservedSource, str, Any]] = []
            for i, source in enumerate(sources):
                planned = _plan(adapter, source, listed, billed, current_bound, common)
                if isinstance(planned, ProbeReading):
                    readings[i] = planned
                else:
                    identifier, read = planned
                    pending.append((i, source, identifier, read))
            readings.update(_run(engine, adapter, pending, common))
    finally:
        engine.budget = held_budget
        try:
            engine.close()
        except Exception as exc:
            # The readings were read; a settlement that fails on the way out
            # (a spend lock that timed out) leaves the reservation to the
            # gate's own rollover and never discards them.
            _LOG.warning(
                "observe: settling the probes' spend failed (%s); the readings stand",
                type(exc).__name__,
            )
    return [readings[i] for i in range(len(sources))]


def _catalog_read_billed(engine: DexEngine) -> bool:
    """Whether opening the connection and reading the catalog bills before any
    statement is admitted: Redshift Serverless, or a Redshift deployment that
    cannot be told from the settings, decided without a connection as the
    plan's probe price decides it."""

    connector = engine.connector or engine.config.connector
    if connector != "redshift":
        return False
    from .transform.probe_cost import _redshift_compute

    compute = _redshift_compute(engine, getattr(engine.config, "redshift", None))
    return compute != "provisioned"


def _plan(
    adapter: Any,
    source: ObservedSource,
    listed: Sequence[str],
    billed: bool,
    current_bound: int,
    common: Mapping[str, Any],
) -> ProbeReading | tuple[str, Any]:
    """A finished reading (a metadata read, or a reason it cannot read), or the
    identifier and the statement read still to run."""

    from .maintain.diagnose_kinds import _match
    from .maintain.freshness import temporal_kind

    identifier = _match(listed, source.schema, source.name, source.database or None)
    if identifier is None:
        return _unchecked(source, source.rung, SOURCE_NOT_LISTED, common)
    rung: Rung = source.rung
    if rung == "metadata":
        reader = getattr(adapter, "last_modified", None)
        if callable(reader):
            try:
                modified = reader(identifier)
            except Exception as exc:
                return _unchecked(
                    source, rung, _refusal_code(exc, default=UNREADABLE), common
                )
            if modified is None:
                return _unchecked(source, rung, METADATA_UNAVAILABLE, common)
            # Milliseconds, as BigQuery keeps it: two changes in one second
            # are two readings.
            millis = round(modified.astimezone(UTC).timestamp() * 1000)
            # No window: the catalog's time is one reading, compared as it is.
            window = Window(
                bound=0,
                rows=0,
                fingerprint=_digest("metadata", millis),
            )
            return ProbeReading(
                unique_id=source.unique_id,
                status="read",
                rung="metadata",
                requested_rung="metadata",
                previous=window,
                current=window,
                **common,
            )
        if billed or not source.column:
            return _unchecked(source, rung, METADATA_UNAVAILABLE, common)
        # A connector that bills nothing keeps no last-modified time: the scan
        # costs nothing either, and reads the capture times themselves.
        rung = "scan"
    try:
        _, columns = adapter.table_metadata(identifier)
    except Exception as exc:
        return _unchecked(source, rung, _refusal_code(exc, default=UNREADABLE), common)
    live = {c.name.casefold(): c for c in columns}
    column = live.get((source.column or "").casefold())
    if column is None:
        return _unchecked(source, rung, COLUMN_MISSING, common)
    dialect = adapter.dialect
    kind = temporal_kind(dialect, column.data_type)
    if kind is None:
        return _unchecked(source, rung, NOT_TEMPORAL, common)
    previous = source.previous_bound
    if previous is None or previous > current_bound:
        previous = current_bound
    read = probe_read(
        rung,
        identifier,
        column.name,
        dialect=dialect,
        bounds=(previous, current_bound),
        kind=kind,
    )
    return identifier, read


def _run(
    engine: DexEngine,
    adapter: Any,
    pending: Sequence[tuple[int, ObservedSource, str, Any]],
    common: Mapping[str, Any],
) -> list[tuple[int, ProbeReading]]:
    """Each pending statement through the firewall and the gate, one at a
    time, so a source refused or over the ceiling never takes another's
    reading with it."""

    from .command_args import billed_handshake
    from .config import QueryLimits
    from .explore.commands import _run_statements

    def handshake(_command: str, gate: Any, estimate: float, **kwargs: Any) -> None:
        billed_handshake(COMMAND, gate, estimate, **kwargs)

    limits = QueryLimits(
        max_rows=1,
        max_cell_chars=64,
        max_payload_bytes=16 * 1024,
        timeout_seconds=engine.config.query.timeout_seconds,
    )
    out: list[tuple[int, ProbeReading]] = []
    for i, source, _identifier, read in pending:
        try:
            # Each source's read is its own command against the gate: the
            # engine rebuilds the gate per call (settling the last one), so
            # one source's on-demand profile and statement never eat into the
            # committed ceiling another source's read is admitted under.
            gated = engine._adapter(COMMAND)
            batch, _ = _run_statements(
                engine,
                [(read.statement, None)],
                adapter=gated,
                handshake=handshake,
                limits=limits,
                result_mode=engine.result_mode,
            )
        except Exception as exc:
            out.append((i, _unchecked(source, read.rung, _refusal_code(exc), common)))
            continue
        [statement] = batch
        if statement.error is not None:
            code = _refusal_code(statement.error)
            out.append((i, _unchecked(source, read.rung, code, common)))
            continue
        result = statement.result
        cells = list(result.cells[0]) if result is not None and result.cells else []
        names = list(result.columns) if result is not None else []
        values = dict(zip((n.lower() for n in names), cells, strict=False))
        counts = [
            _count(values.get(key))
            for key in (ROWS_PREVIOUS, SECONDS_PREVIOUS, ROWS_CURRENT, SECONDS_CURRENT)
        ]
        rows_p, secs_p, rows_c, secs_c = counts
        if rows_p is None or rows_c is None:
            out.append((i, _unchecked(source, read.rung, UNREADABLE, common)))
            continue
        previous_bound, current_bound = read.bounds
        out.append(
            (
                i,
                ProbeReading(
                    unique_id=source.unique_id,
                    status="read",
                    rung=read.rung,
                    requested_rung=source.rung,
                    previous=Window(
                        previous_bound,
                        rows_p,
                        _digest(read.rung, previous_bound, rows_p, secs_p or 0),
                    ),
                    current=Window(
                        current_bound,
                        rows_c,
                        _digest(read.rung, current_bound, rows_c, secs_c or 0),
                    ),
                    **common,
                ),
            )
        )
    return out


def _digest(*parts: object) -> str:
    text = "|".join(str(p) for p in parts)
    return hashlib.sha256(text.encode("utf-8")).hexdigest()[:32]


def _unchecked(
    source: ObservedSource, rung: Rung, reason: str, common: Mapping[str, Any]
) -> ProbeReading:
    return ProbeReading(
        unique_id=source.unique_id,
        status="unchecked",
        rung=rung,
        requested_rung=source.rung,
        reason=reason,
        **common,
    )


def _refusal_code(exc: BaseException, *, default: str = "unexpected_error") -> str:
    """The code a refusal or error is carried as, by its class alone: never
    its words, which a driver may fill with a value."""

    from .errors import DexError
    from .values_free import ValuesFreeError

    names = {cls.__name__ for cls in type(exc).__mro__}
    for name, code in _REFUSALS:
        if name in names:
            return code
    if isinstance(exc, ValuesFreeError):
        return "values_free_refused"
    if isinstance(exc, LookupError):
        return SOURCE_NOT_LISTED
    if isinstance(exc, DexError):
        return "refused"
    return default


def _count(value: Any) -> int | None:
    if isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value
    if isinstance(value, float) and value.is_integer():
        return int(value)
    if isinstance(value, str) and value.strip().lstrip("-").isdigit():
        return int(value.strip())
    try:
        from decimal import Decimal

        if isinstance(value, Decimal):
            return int(value)
    except (ValueError, ArithmeticError):
        return None
    return None


# --- the entry written into Dagster ------------------------------------------------
#
# What the sensor writes onto an observed source's asset, one per tick:
# `dex.dagster.observation` version 1, published as
# `schemas/dagster-observation.v1.json`. No free text, by structure: every string
# field is an enum, a literal, a code or a manifest identifier.


SCHEMA: Literal["dex.dagster.observation"] = "dex.dagster.observation"
VERSION: Literal[1] = 1

#: The file the schema ships as, in ``exmergo_dex_core.schemas``.
SCHEMA_RESOURCE = "dagster-observation.v1.json"


class ObservationStatus(str, Enum):
    """What one tick established about one source.

    ``new_data``: the window the last tick fingerprinted changed, so rows
    landed (or the catalog's modified time moved); the data version changed.
    ``no_new_data``: the same window read the same; nothing changed.
    ``baseline``: the tick read, with nothing of its own to compare against
    (a first tick, a reset cursor, a changed rung): it starts the comparison
    and changes no data version. ``unchecked``: the tick read nothing, and
    ``reason`` says why; it is never read as no new data.
    """

    NEW_DATA = "new_data"
    NO_NEW_DATA = "no_new_data"
    BASELINE = "baseline"
    UNCHECKED = "unchecked"


class ObservationCodes(Value):
    """One tick's observation of one source, as the sensor writes it."""

    model_config = Value.model_config | {"populate_by_name": True}

    schema_: Literal["dex.dagster.observation"] = Field(SCHEMA, alias="schema")
    version: Literal[1] = VERSION
    source: Identifier
    status: ObservationStatus
    #: The rung read; ``requested_rung`` the schedule entry's, where a
    #: connector with no free last-modified time read ``scan`` for it.
    rung: Rung
    requested_rung: Rung
    reason: Code | None = None
    #: Rows that landed in the compared window since the last tick, on a
    #: capture-time rung; ``None`` on a metadata read or where it cannot be
    #: counted (rows removed as well as added).
    arrived_rows: int | None = Field(default=None, ge=0)
    paradigm: Paradigm | None = None
    lock_scope: LockScope = "unknown"

    def metadata(self) -> dict[str, Any]:
        return self.model_dump(mode="json", by_alias=True)


def json_schema() -> dict[str, Any]:
    """The JSON schema of one ``dex_observation`` entry, generated from
    :class:`ObservationCodes`; a test holds the published file to it."""

    generated = ObservationCodes.model_json_schema(by_alias=True, mode="serialization")
    return {
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "$id": "https://github.com/exmergo/dex/schemas/" + SCHEMA_RESOURCE,
        **generated,
        "title": "dex_observation, dex.dagster.observation version 1",
        "description": (
            "One tick of the Dagster source observation sensor on an observed "
            "dbt source's asset. Codes, counts and manifest identifiers only: no "
            "warehouse value, no free text."
        ),
    }


def schema() -> dict[str, Any]:
    """The published JSON schema of one ``dex_observation`` entry."""

    import json
    from importlib import resources

    text = resources.files("exmergo_dex_core.schemas").joinpath(SCHEMA_RESOURCE)
    return json.loads(text.read_text(encoding="utf-8"))
