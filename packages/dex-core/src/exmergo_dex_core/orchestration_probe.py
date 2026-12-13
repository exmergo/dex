"""What an observed source's probe reads at each rung (#1724).

An ``observation`` entry of ``dex_schedule.yml`` names its probe by rung
(:data:`~.orchestration_schedule.PROBE_RUNGS`) and the column it reads, the
source's ``loaded_at_field``. This module is the one definition of what each
rung reads. The plan prices the probe from it (:mod:`.transform.probe_cost`),
and it is defined for the source observation sensor (#1729, not built yet)
to import, so the statement priced is the statement that sensor runs.

- ``metadata``: the relation's catalog entry, as the connector keeps it. No
  statement reads the relation's rows. What one such read costs is the
  connector's own declaration (``metadata_probe_estimate`` on its adapter).
- ``pruned``: ``SELECT MAX(<column>) AS dex_loaded_at FROM <relation> WHERE
  <column> >= <since>``, where ``<since>`` is the last value the probe saw.
  On a relation partitioned, or clustered first, on the column, the filter
  reads only the partitions at or after it. The bound is the probe's own,
  passed in as a timestamp: it moves each tick, so no plan prices this rung
  from the statement (``rung_cost_unknown``), and a placeholder would be
  spelled differently in every dialect.
- ``scan``: ``SELECT MAX(<column>) AS dex_loaded_at FROM <relation>``, every
  row's value of the one column.

Each statement is built with sqlglot in the connector's dialect, and
:func:`statement_relations` reads back the relations a statement reads, which
is what the plan prices. Pure: no connection, no Dagster import, no file read.
"""

from __future__ import annotations

from dataclasses import dataclass

from .orchestration_schedule import PROBE_RUNGS

__all__ = [
    "LOADED_AT",
    "RUNGS",
    "ProbeRead",
    "probe_read",
    "statement_relations",
]

#: The rungs, cheapest first: the schedule file's own list.
RUNGS = PROBE_RUNGS

#: The name the probe's one output column is given.
LOADED_AT = "dex_loaded_at"


@dataclass(frozen=True)
class ProbeRead:
    """One probe's read: its rung, the relation and column it reads, and the
    statement it runs (``None`` for ``metadata``, which runs no statement over
    the relation's rows). ``reads`` lists the relations the read touches."""

    rung: str
    relation: str
    column: str | None
    statement: str | None
    reads: tuple[str, ...]


def probe_read(
    rung: str,
    relation: str,
    column: str | None,
    *,
    dialect: str,
    since: str | None = None,
) -> ProbeRead:
    """The read a probe at ``rung`` makes of ``relation``, in ``dialect``.

    ``since`` is a ``pruned`` statement's lower bound, a timestamp literal,
    and only a ``pruned`` read takes one. Raises ``ValueError`` for a rung the
    schedule file does not know, a ``pruned`` or ``scan`` rung with no column,
    or a ``pruned`` rung with no ``since``."""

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

    from sqlglot import exp

    table = exp.to_table(relation, dialect=dialect)
    target = exp.column(exp.to_identifier(column))
    query = exp.select(exp.Max(this=target).as_(LOADED_AT)).from_(table)
    if rung == "pruned":
        if since is None:
            raise ValueError(
                "a pruned probe reads from a lower bound, and none is given"
            )
        bound = exp.cast(exp.Literal.string(since), exp.DataType.Type.TIMESTAMP)
        query = query.where(exp.GTE(this=target.copy(), expression=bound))
    statement = query.sql(dialect=dialect)
    return ProbeRead(
        rung=rung,
        relation=relation,
        column=column,
        statement=statement,
        reads=statement_relations(statement, dialect=dialect),
    )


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
