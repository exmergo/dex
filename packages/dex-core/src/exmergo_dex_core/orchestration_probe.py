"""What an observed source's probe reads at each rung (#1724, #1729).

An ``observation`` entry of ``dex_schedule.yml`` names its probe by rung
(:data:`~.orchestration_schedule.PROBE_RUNGS`) and the column it reads, the
source's ``loaded_at_field``. This module is the one definition of what each
rung reads. The plan prices the probe from it (:mod:`.transform.probe_cost`),
and the source observation sensor (:mod:`.orchestration_observe`, #1729) runs
it, so the statement priced is the statement the sensor runs.

- ``metadata``: the relation's last-modified time in the catalog, as the
  connector keeps it (``last_modified`` on its adapter). No statement reads the
  relation's rows. What one such read costs is the connector's own declaration
  (``metadata_probe_estimate`` on its adapter).
- ``pruned``: the window statement below with ``WHERE <column> >= <lower>``,
  where ``<lower>`` is the older of the two window bounds. On a relation
  partitioned, or clustered first, on the column, the filter reads only the
  partitions at or after it. The bound moves each day, so no plan prices this
  rung from the statement (``rung_cost_unknown``).
- ``scan``: the same statement with no filter, every row's value of the one
  column.

**Counts, never a value.** The orchestrator pins values-free mode, which
refuses ``MAX`` (it returns a row's value). So the statement measures the
column in two windows, each the rows whose capture time is at or after a bound,
a whole UTC midnight: ``COUNT`` of those rows and ``SUM`` of each one's seconds
after the bound. Every output column is an allowlisted aggregate, and the pair
is a fingerprint of the window: a row that lands in it moves one of them. The
two bounds are the previous tick's and this tick's (:func:`window_bound`), so a
tick compares the window it fingerprinted last time with the same window now,
and starts the next one. A day of overlap means a load that commits late, with
a capture time a little before the last tick, is still seen.

Each statement reads the column through :func:`.maintain.freshness.epoch_sql`,
the expression ``maintain verify`` reads a freshness by, and
:func:`statement_relations` reads back the relations a statement reads, which
is what the plan prices. Pure: no connection, no Dagster import, no file read.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

from .orchestration_schedule import PROBE_RUNGS

__all__ = [
    "OUTPUTS",
    "ROWS_CURRENT",
    "ROWS_PREVIOUS",
    "RUNGS",
    "SECONDS_CURRENT",
    "SECONDS_PREVIOUS",
    "ProbeRead",
    "probe_read",
    "statement_relations",
    "window_bound",
]

#: The rungs, cheapest first: the schedule file's own list.
RUNGS = PROBE_RUNGS

#: The statement's four outputs, in order: each window's row count and the sum
#: of its rows' seconds after the window's bound.
ROWS_PREVIOUS = "dex_rows_previous"
SECONDS_PREVIOUS = "dex_seconds_previous"
ROWS_CURRENT = "dex_rows_current"
SECONDS_CURRENT = "dex_seconds_current"
OUTPUTS = (ROWS_PREVIOUS, SECONDS_PREVIOUS, ROWS_CURRENT, SECONDS_CURRENT)

#: The bound a plan prices a ``scan`` at, where no tick has chosen one: a scan
#: reads every row whatever its bounds, so its price does not depend on them.
_PRICED_BOUND = 0

_DAY = 86400


def window_bound(moment: datetime) -> int:
    """The window a tick at ``moment`` starts: the UTC midnight a day before
    ``moment``'s, in whole epoch seconds. A window holds a day and more, so a
    load whose capture time falls just before a tick is still in the window
    the next tick compares."""

    day = moment.astimezone(UTC).date() - timedelta(days=1)
    return int(datetime(day.year, day.month, day.day, tzinfo=UTC).timestamp())


@dataclass(frozen=True)
class ProbeRead:
    """One probe's read: its rung, the relation and column it reads, and the
    statement it runs (``None`` for ``metadata``, which runs no statement over
    the relation's rows). ``reads`` lists the relations the read touches;
    ``bounds`` the two windows' bounds, ``(previous, current)``."""

    rung: str
    relation: str
    column: str | None
    statement: str | None
    reads: tuple[str, ...]
    bounds: tuple[int, int] | None = None


def probe_read(
    rung: str,
    relation: str,
    column: str | None,
    *,
    dialect: str,
    bounds: tuple[int, int] | None = None,
    kind: str = "unknown",
) -> ProbeRead:
    """The read a probe at ``rung`` makes of ``relation``, in ``dialect``.

    ``bounds`` are the two windows' bounds, ``(previous, current)``, whole
    UTC epoch seconds (:func:`window_bound`); a ``pruned`` read needs them, and
    a ``scan`` read built without them (a plan pricing it) reads every row all
    the same. ``kind`` is the column's
    :func:`~.maintain.freshness.temporal_kind`, which decides how its value is
    read as seconds and how the pruning bound is typed. Raises ``ValueError``
    for a rung the schedule file does not know, a ``pruned`` or ``scan`` rung
    with no column, or a ``pruned`` rung with no bounds."""

    if rung not in RUNGS:
        raise ValueError(f"'{rung}' is not a probe rung ({', '.join(RUNGS)})")
    if rung == "metadata":
        return ProbeRead(
            rung=rung,
            relation=relation,
            column=column,
            statement=None,
            reads=(relation,),
        )
    if not column:
        raise ValueError(f"a {rung} probe reads a column, and none is named")
    if rung == "pruned" and bounds is None:
        raise ValueError("a pruned probe reads from a lower bound, and none is given")

    from .maintain.freshness import _quote, _relation, epoch_sql

    previous, current = bounds or (_PRICED_BOUND, _PRICED_BOUND)
    previous, current = int(previous), int(current)
    quoted = _quote(dialect, column)
    seconds = epoch_sql(dialect, quoted, kind)

    def window(bound: int, rows: str, total: str) -> str:
        return (
            f"COUNT(CASE WHEN {seconds} >= {bound} THEN 1 END) AS {rows}, "
            f"SUM(CASE WHEN {seconds} >= {bound} THEN {seconds} - {bound} END) "
            f"AS {total}"
        )

    # Every part is a quoted identifier, an integer or a fixed keyword: no value
    # read from a table, and nothing a caller wrote, reaches the text.
    statement = (
        f"SELECT {window(previous, ROWS_PREVIOUS, SECONDS_PREVIOUS)}, "  # noqa: S608
        f"{window(current, ROWS_CURRENT, SECONDS_CURRENT)} "
        f"FROM {_relation(dialect, relation)}"
    )
    if rung == "pruned":
        lower = _bound_literal(min(previous, current), dialect, kind)
        statement += f" WHERE {quoted} >= {lower}"
    return ProbeRead(
        rung=rung,
        relation=relation,
        column=column,
        statement=statement,
        reads=statement_relations(statement, dialect=dialect),
        bounds=(previous, current) if bounds is not None else None,
    )


def _bound_literal(bound: int, dialect: str, kind: str) -> str:
    """The pruning bound, typed as the column is, so the filter compares the
    raw column (which is what lets a partitioned relation prune) and no
    warehouse refuses comparing a date with an instant."""

    from sqlglot import exp

    moment = datetime.fromtimestamp(bound, tz=UTC)
    if kind == "date":
        text, target = moment.strftime("%Y-%m-%d"), exp.DataType.Type.DATE
    elif kind == "tz" or (kind == "unknown" and dialect == "bigquery"):
        # BigQuery's TIMESTAMP is an instant, which sqlglot spells TIMESTAMPTZ;
        # an unread type there is far more often that than a DATETIME.
        text = moment.strftime("%Y-%m-%d %H:%M:%S+00:00")
        target = exp.DataType.Type.TIMESTAMPTZ
    else:
        text, target = moment.strftime("%Y-%m-%d %H:%M:%S"), exp.DataType.Type.TIMESTAMP
    return exp.cast(exp.Literal.string(text), target).sql(dialect=dialect)


def statement_relations(statement: str, *, dialect: str) -> tuple[str, ...]:
    """The relations ``statement`` reads, dotted and unquoted, in the order it
    names them."""

    import sqlglot
    from sqlglot import exp

    parsed = sqlglot.parse_one(statement, read=dialect)
    found: dict[str, None] = {}
    for table in parsed.find_all(exp.Table):
        parts = [p for p in (table.catalog, table.db, table.name) if p]
        found[".".join(parts)] = None
    return tuple(found)
