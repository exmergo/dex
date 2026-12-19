"""What watching the observed sources costs, per tick and per day (#1724).

Each ``observation`` entry of the schedule a plan leaves names a probe that
the source observation sensor (#1729, :mod:`~exmergo_dex_core.dagster.observation`)
runs every ``observation.minimum_interval``, which production pays for, on a
warehouse Dex does not run. Nothing here runs a probe. The plan that writes the
schedule says what each probe would cost before anyone applies it, in the shape
:mod:`.test_cost` gives a generated test's cost (``data.generated_tests.cost``):

- **What is priced.** The read :mod:`~exmergo_dex_core.orchestration_probe`
  builds for the entry's rung, the statement the sensor runs.
- **Two costs, kept apart.** The probe's own cost per tick, and Dex's own
  read to price it. A ``metadata`` probe needs no read to price: its cost is
  the connector's declaration on its adapter (``metadata_probe_estimate``),
  read off the class with no connection, zero only where the connector says
  its catalog read is free, and unknown where it says nothing. A ``scan``
  probe is priced from the relation's size in production's catalog, read
  from metadata alone, never a row, and only inside the source allowlist; a
  connector whose catalog read bills (Redshift Serverless) is not read
  unasked (``metadata_read_billed``). A ``pruned`` probe reads from a window
  bound that moves every day, so no connector in this release prices it
  before it runs (``rung_cost_unknown``).
- **``prod``.** ``<connector>.prod`` is what authorizes reading production's
  catalog at all, as it is for a generated test: with it unset, every probe
  is unknown (``prod_unset``).
- **Per day.** The most ticks one day holds, a day over
  ``observation.minimum_interval`` rounded up, times each source's per-tick
  estimate, summed; ``complete`` only where every source was priced. A total
  is summed within one unit only.

Commentary on a stored plan, like the generated tests' price: nothing here
refuses a plan.
"""

from __future__ import annotations

import math
from collections.abc import Callable, Iterable, Mapping
from datetime import UTC, datetime
from typing import Any

from . import test_cost

__all__ = [
    "CONNECTION_UNAVAILABLE",
    "METADATA_READ_BILLED",
    "NO_SIZE_IN_METADATA",
    "OUTSIDE_ALLOWLIST",
    "PROD_UNSET",
    "RELATION_NOT_FOUND",
    "RUNG_COST_UNKNOWN",
    "price",
    "ticks_per_day",
]

# Why a probe's estimate is unknown: stable codes a caller can branch on, the
# generated tests' own where they mean the same.
PROD_UNSET = test_cost.PROD_UNSET
RELATION_NOT_FOUND = test_cost.RELATION_NOT_FOUND
NO_SIZE_IN_METADATA = test_cost.NO_SIZE_IN_METADATA
OUTSIDE_ALLOWLIST = test_cost.OUTSIDE_ALLOWLIST
METADATA_READ_BILLED = test_cost.METADATA_READ_BILLED
CONNECTION_UNAVAILABLE = test_cost.CONNECTION_UNAVAILABLE
RUNG_COST_UNKNOWN = "rung_cost_unknown"

_DAY = 86400

_NOTE = (
    "per tick at today's size: each estimate prices one probe at what "
    "production's catalog shows now, and a table that grows costs more per "
    "scan; per_day is the most ticks one day holds (a day over "
    "orchestration.observation.minimum_interval, rounded up) times each "
    "source's per-tick estimate"
)


def ticks_per_day(interval_seconds: int) -> int:
    """The most ticks one day holds at a probe every ``interval_seconds``: a
    day over the interval, rounded up, so an interval that does not divide a
    day (``7m``) counts the day with the extra tick, and one longer than a day
    counts the day it ticks."""

    return math.ceil(_DAY / interval_seconds)


def price(
    engine: Any,
    report: dict[str, Any],
    observed: Iterable[Any],
    relations: Mapping[str, str | None],
    *,
    unresolved: frozenset[str] = frozenset(),
    adapter_factory: Callable[[], Any] | None = None,
) -> list[str]:
    """Add ``probe_cost`` to ``report`` (``data.orchestration``) and ``cost`` to
    each observed source's row, and return the warnings to relay.

    ``observed`` are the schedule's ``observation`` entries as the plan leaves
    the file; ``relations`` names each source's warehouse relation, ``None``
    where the project names none whole. ``adapter_factory`` opens the
    connection, by default the engine's own: a seam for tests."""

    entries = sorted(observed, key=lambda e: e.name)
    config = engine.config
    connector = engine.connector or config.connector
    target = getattr(config, connector, None) if connector else None
    from ..connect import prod_target_scope

    prod = prod_target_scope(connector, target) if connector else None
    declarations = _declarations(connector, config)
    paradigm = _value(getattr(declarations, "paradigm", None))
    interval = config.orchestration.observation.minimum_interval_seconds
    ticks = ticks_per_day(interval)
    basis: dict[str, Any] = {
        "prod": prod,
        "paradigm": paradigm,
        "unit": test_cost._UNITS.get(paradigm or ""),
        "read_at": None,
        "note": _NOTE,
    }
    records: dict[str, dict[str, Any]] = {}

    if not entries:
        return _finish(report, basis, records, interval, ticks, [])
    if prod is None:
        for entry in entries:
            records[entry.name] = _unknown(
                entry,
                PROD_UNSET,
                f"{connector}.prod is not set, so Dex reads no production catalog "
                "to price the probe",
            )
        warnings = [
            f"{len(entries)} observed source(s) are probed in production and are "
            f"not priced: set {connector}.prod in .dex/config.yml (Dex reads only "
            "catalog metadata to price a probe, never a row)"
        ]
        return _finish(report, basis, records, interval, ticks, warnings)

    compute = _redshift_compute(engine, target) if connector == "redshift" else None
    # A host's connection may be Serverless: a scan is not read through it.
    serverless = compute in ("serverless", "host")
    dialect = _dialect(connector)
    pending: list[tuple[Any, str]] = []
    for entry in entries:
        rung = entry.probe.rung
        relation = relations.get(entry.name)
        if entry.name in unresolved:
            from .source_placement import UNRESOLVED

            records[entry.name] = _unknown(
                entry, test_cost.PLACEMENT_CHANGED, UNRESOLVED
            )
            continue
        if relation is None:
            records[entry.name] = _unknown(
                entry,
                RELATION_NOT_FOUND,
                "the project names no whole relation for this source (a database, "
                "schema and table), so no catalog entry can be read for it",
            )
            continue
        identifier = test_cost._identifier(connector, *_three(relation))
        if rung == "metadata" and connector == "redshift" and compute is None:
            records[entry.name] = _unknown(
                entry,
                RUNG_COST_UNKNOWN,
                "the Redshift deployment could not be told from the settings "
                "(Serverless or a provisioned cluster), and a metadata read "
                "costs the 60-second minimum on one and nothing more on the other",
                identifier,
            )
            continue
        if rung == "metadata" and connector == "redshift" and compute == "host":
            records[entry.name] = _unknown(
                entry,
                RUNG_COST_UNKNOWN,
                "the connection a host supplies carries no compute facts, so the "
                "Redshift deployment is not known, and a metadata read costs the "
                "60-second minimum on Serverless and nothing more on a "
                "provisioned cluster",
                identifier,
            )
            continue
        if rung == "metadata":
            estimate = getattr(declarations, "metadata_probe_estimate", None)
            if not callable(estimate):
                records[entry.name] = _unknown(
                    entry,
                    RUNG_COST_UNKNOWN,
                    f"{connector} declares no cost for a metadata read, so a "
                    "metadata probe is not priced, and never taken as free",
                    identifier,
                )
                continue
            records[entry.name] = _estimated(
                entry, float(estimate(serverless=serverless)), basis["unit"], identifier
            )
        elif rung == "pruned":
            records[entry.name] = _unknown(
                entry,
                RUNG_COST_UNKNOWN,
                "a pruned probe reads from a window bound that moves every day, "
                "and no connector in this release prices that read before it runs",
                identifier,
            )
        else:
            pending.append((entry, identifier))

    if pending:
        _price_scans(
            engine,
            connector,
            target,
            dialect,
            serverless,
            pending,
            records,
            basis,
            adapter_factory,
        )
    warnings: list[str] = []
    unknown = sum(1 for r in records.values() if r["status"] == "unknown")
    if unknown:
        warnings.append(
            f"{unknown} of {len(records)} observed source(s) have no probe cost "
            "estimate (data.orchestration.probe_cost.sources[].reason says why); "
            "data.orchestration.probe_cost.per_day is partial"
        )
    return _finish(report, basis, records, interval, ticks, warnings)


def _price_scans(
    engine: Any,
    connector: str,
    target: Any,
    dialect: str,
    serverless: bool,
    pending: list[tuple[Any, str]],
    records: dict[str, dict[str, Any]],
    basis: dict[str, Any],
    adapter_factory: Callable[[], Any] | None,
) -> None:
    """Each ``scan`` probe priced from its relation's size in production's
    catalog: the statement the read-shape module builds, over the sizes of the
    relations that statement reads."""

    from ..orchestration_probe import probe_read

    readable: list[tuple[Any, str]] = []
    # Decided before any connection opens: a bare BigQuery dataset is
    # qualified with the project the connection resolves, read without
    # opening it, and a host-supplied credential reads no ambient ADC (#1849).
    allowlist = test_cost._Allowlist(
        connector,
        target,
        repo_root=getattr(engine, "repo_root", None),
        read_adc=getattr(engine, "connection", None) is None,
    )
    for entry, identifier in pending:
        inside, refusal = allowlist.check(identifier)
        if not inside:
            records[entry.name] = _unknown(
                entry,
                OUTSIDE_ALLOWLIST,
                "the source lies outside the source allowlist, which is a cost "
                "boundary: its catalog is not read"
                + (f"; {refusal}" if refusal else ""),
                identifier,
            )
        else:
            readable.append((entry, identifier))
    if not readable:
        return
    if serverless:
        # Decided before any connection: opening one can wake a sleeping
        # Serverless workgroup, which bills.
        _all(readable, records, METADATA_READ_BILLED, _BILLED)
        return
    try:
        adapter = (adapter_factory or (lambda: engine._adapter("transform plan")))()
    except Exception as exc:
        _all(
            readable,
            records,
            CONNECTION_UNAVAILABLE,
            f"no connection could be opened ({type(exc).__name__})",
        )
        return
    paradigm = _value(getattr(adapter, "paradigm", None))
    if paradigm:
        basis["paradigm"] = paradigm
        basis["unit"] = test_cost._UNITS.get(paradigm)
    billed = getattr(adapter, "catalog_read_billed", None)
    if callable(billed) and billed():
        _all(readable, records, METADATA_READ_BILLED, _BILLED)
        return
    estimator = getattr(adapter, "size_estimate", None)
    basis["read_at"] = datetime.now(UTC).replace(microsecond=0).isoformat()
    for entry, identifier in readable:
        try:
            read = probe_read("scan", identifier, entry.probe.column, dialect=dialect)
        except Exception as exc:
            # The type and never the words, as for every other failure here.
            records[entry.name] = _unknown(
                entry,
                test_cost.RELATION_UNNAMED,
                "the probe's statement could not be built for this relation in "
                f"{connector}'s dialect ({type(exc).__name__})",
                identifier,
            )
            continue
        sizes = [
            test_cost._size(
                adapter, test_cost.Relation(name, identifier=name, kind="source")
            )
            for name in read.reads
        ]
        missing = next((s for s in sizes if s.get("reason")), None)
        if missing is not None:
            records[entry.name] = _unknown(
                entry, missing["reason"], missing.get("detail"), identifier
            )
            continue
        if not callable(estimator):
            records[entry.name] = _unknown(
                entry,
                test_cost.NO_SIZE_ESTIMATOR,
                "this connector gives no estimate from table sizes",
                identifier,
            )
            continue
        try:
            estimate = float(estimator([s.get("bytes") or 0 for s in sizes]))
        except Exception as exc:
            records[entry.name] = _unknown(
                entry,
                test_cost.ESTIMATE_FAILED,
                f"the connector could not price it ({type(exc).__name__})",
                identifier,
            )
            continue
        records[entry.name] = _estimated(
            entry, estimate, basis["unit"], identifier, statement=read.statement
        )


_BILLED = (
    "reading this connector's catalog can bill (a Redshift Serverless workgroup "
    "wakes for it, and a connection a host supplies may be one), and a plan "
    "does not spend unasked"
)


def _all(
    entries: list[tuple[Any, str]],
    records: dict[str, dict[str, Any]],
    reason: str,
    detail: str,
) -> None:
    for entry, identifier in entries:
        records[entry.name] = _unknown(entry, reason, detail, identifier)


def _unknown(
    entry: Any, reason: str, detail: str | None, relation: str | None = None
) -> dict[str, Any]:
    out: dict[str, Any] = {
        "rung": entry.probe.rung,
        "status": "unknown",
        "reason": reason,
    }
    if detail:
        out["detail"] = detail
    if relation is not None:
        out["relation"] = relation
    return out


def _estimated(
    entry: Any,
    per_tick: float,
    unit: str | None,
    relation: str,
    *,
    statement: str | None = None,
) -> dict[str, Any]:
    out: dict[str, Any] = {
        "rung": entry.probe.rung,
        "status": "estimated",
        "per_tick": per_tick,
        "unit": unit,
        "relation": relation,
    }
    if statement is not None:
        out["statement"] = statement
    return out


def _finish(
    report: dict[str, Any],
    basis: dict[str, Any],
    records: dict[str, dict[str, Any]],
    interval: int,
    ticks: int,
    warnings: list[str],
) -> list[str]:
    for row in report.get("entries") or []:
        name = row.get("source")
        if name in records:
            row["cost"] = records[name]
    known = [r for r in records.values() if r["status"] == "estimated"]
    units = sorted({str(r["unit"]) for r in known})
    per_day: dict[str, Any] = {
        "ticks": ticks,
        "sources": len(records),
        "estimated": len(known),
        "unknown": len(records) - len(known),
        "complete": len(known) == len(records),
    }
    if len(units) > 1:
        # One figure over two units would read as a total of neither.
        per_day["estimate"] = None
        per_day["by_unit"] = {
            unit: sum(r["per_tick"] * ticks for r in known if str(r["unit"]) == unit)
            for unit in units
        }
        warnings.append(
            "the observed sources' probes are priced in more than one unit, so "
            "data.orchestration.probe_cost.per_day gives a total per unit "
            "(by_unit) and none over all"
        )
    else:
        per_day["estimate"] = (
            sum(r["per_tick"] for r in known) * ticks if known or not records else None
        )
    report["probe_cost"] = {
        "basis": basis,
        "minimum_interval_seconds": interval,
        "per_day": per_day,
        "sources": [{"source": name, **records[name]} for name in sorted(records)],
    }
    return warnings


def _redshift_compute(engine: Any, target: Any) -> str | None:
    """``serverless`` or ``provisioned``, told without a connection as
    :func:`.test_cost._redshift_serverless` tells it; ``host`` for a
    connection a host supplies, which carries no compute facts; or ``None``
    where the settings resolve no connection. Neither of the last two tells
    the deployment."""

    if getattr(engine, "connection", None) is not None:
        # A host's connection carries no compute facts: it may be Serverless,
        # so nothing is read through it, and its deployment is not known.
        return "host"
    if getattr(target, "workgroup", None):
        return "serverless"
    import os

    from ..config import RedshiftTarget
    from ..connect import resolve_redshift_connection

    try:
        _params, _method, compute = resolve_redshift_connection(
            target or RedshiftTarget(),
            os.environ,
            getattr(engine, "repo_root", None) or ".",
        )
    except Exception:
        return None
    kind = (compute or {}).get("kind")
    return kind if kind in ("serverless", "provisioned") else None


def _declarations(connector: str | None, config: Any) -> Any:
    """What ``connector`` declares, with the paradigm its configured
    deployment bills in (ClickHouse's and Trino's are the deployment's)."""

    if not connector:
        return None
    from ..adapters import adapter_declarations
    from ..connect import paradigm_for

    try:
        effective = config.model_copy(update={"connector": connector})
        return adapter_declarations(connector, paradigm_for(connector, effective))
    except Exception:
        return None


def _dialect(connector: str) -> str:
    from ..adapters import get_dialect

    return get_dialect(connector)


def _value(paradigm: Any) -> str | None:
    value = getattr(paradigm, "value", paradigm)
    return str(value) if value else None


def _three(relation: str) -> tuple[str | None, str | None, str | None]:
    """``database.schema.table`` as three parts, the first ``None`` where the
    relation names two."""

    parts = relation.split(".")
    if len(parts) >= 3:
        return ".".join(parts[:-2]), parts[-2], parts[-1]
    if len(parts) == 2:
        return None, parts[0], parts[1]
    return None, None, parts[0]
