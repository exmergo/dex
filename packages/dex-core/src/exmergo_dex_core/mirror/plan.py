"""What ``dex mirror`` will copy, what each copy costs, and the statements it
runs (#1793).

The inventory is free catalog metadata, read through the attached source:
``duckdb_tables()`` for the tables and their row counts (``estimated_size``,
exact on MotherDuck), ``duckdb_views()`` for the views it skips, and
``pragma_storage_info`` for each table's compressed bytes. Views are not
copied: a view's rows are a query over tables, and the tables are copied.

Each copy statement is built from catalog identifiers only, quoted, and its
SELECT is checked as SELECT-only before the writer runs it. Pricing uses the
download rate, since a copy is bound by moving bytes to this machine rather
than by the server's work.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from .. import motherduck_pricing as pricing
from ..guards.sql_guard import assert_select_only
from .writer import SOURCE_ALIAS


@dataclass
class MirrorTable:
    """One table the mirror copies."""

    schema: str
    name: str
    row_count: int | None
    bytes: int | None
    column_count: int

    def identifier(self, database: str) -> str:
        return f"{database}.{self.schema}.{self.name}"

    @property
    def priced_bytes(self) -> int:
        """Bytes the copy is priced on: the storage size, else a conservative
        width per value where the storage info could not be read."""

        if self.bytes is not None:
            return self.bytes
        return (self.row_count or 0) * max(1, self.column_count) * 16


@dataclass
class MirrorInventory:
    tables: list[MirrorTable] = field(default_factory=list)
    skipped: list[dict[str, str]] = field(default_factory=list)
    schemas_found: set[str] = field(default_factory=set)
    #: Every schema of the source this token can see, tables or not, by the
    #: spelling the catalog keeps, keyed lowercase.
    schemas_present: dict[str, str] = field(default_factory=dict)


def _quote(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def inventory(
    connection: Any, database: str, schemas: list[str], catalog: str = SOURCE_ALIAS
) -> MirrorInventory:
    """The allowlisted tables of the attached source, with the views skipped.

    ``catalog`` is the catalog the source's tables live under: the source's
    attach alias, or the name the workspace gives a share attached under an
    alias.
    """

    hidden = list(pricing.HIDDEN_SCHEMAS)
    where = (
        "database_name = ? AND NOT internal AND schema_name NOT IN "
        f"({', '.join('?' for _ in hidden)})"
    )
    params: list[Any] = [catalog, *hidden]
    result = MirrorInventory()
    for (name,) in connection.execute(
        "SELECT schema_name FROM duckdb_schemas() WHERE database_name = ?",
        [catalog],
    ).fetchall():
        result.schemas_present[str(name).lower()] = str(name)
    if schemas:
        where += f" AND lower(schema_name) IN ({', '.join('?' for _ in schemas)})"
        params += [schema.lower() for schema in schemas]
    rows = connection.execute(
        "SELECT schema_name, table_name, estimated_size, column_count "  # noqa: S608
        f"FROM duckdb_tables() WHERE {where} ORDER BY schema_name, table_name",
        params,
    ).fetchall()
    for schema, name, rows_estimate, column_count in rows:
        result.schemas_found.add(str(schema))
        result.tables.append(
            MirrorTable(
                schema=str(schema),
                name=str(name),
                row_count=None if rows_estimate is None else int(rows_estimate),
                bytes=_storage_bytes(connection, str(schema), str(name), catalog),
                column_count=int(column_count or 0),
            )
        )
    views = connection.execute(
        f"SELECT schema_name, view_name FROM duckdb_views() WHERE {where} "  # noqa: S608
        "ORDER BY schema_name, view_name",
        params,
    ).fetchall()
    for schema, name in views:
        result.schemas_found.add(str(schema))
        result.skipped.append(
            {
                "identifier": f"{database}.{schema}.{name}",
                "reason": "view: its rows are a query over tables, and the "
                "tables it reads are copied when they are in scope",
            }
        )
    return result


def _storage_bytes(
    connection: Any, schema: str, name: str, catalog: str = SOURCE_ALIAS
) -> int | None:
    qualified = ".".join(_quote(part) for part in (catalog, schema, name))
    try:
        row = connection.execute(pricing.STORAGE_BYTES_SQL, [qualified]).fetchone()
    except Exception:
        return None
    if row is None or row[0] is None:
        return None
    return int(row[0]) * pricing.BLOCK_SIZE_BYTES


def copy_statement(
    table: MirrorTable, local: str, catalog: str = SOURCE_ALIAS
) -> tuple[str, str]:
    """The copy for one table, and the SELECT inside it, checked SELECT-only.

    Both sides are fully qualified: the SELECT reads the attached source by
    quoted catalog identifiers, and the new table is created in the local file's
    own catalog, so a source schema that shares a name with the source alias
    cannot make either side ambiguous.
    """

    select = (
        f"SELECT * FROM {_quote(catalog)}.{_quote(table.schema)}."  # noqa: S608
        f"{_quote(table.name)}"
    )
    assert_select_only(select, dialect="duckdb")
    created = ".".join(_quote(part) for part in (local, table.schema, table.name))
    return f"CREATE TABLE {created} AS {select}", select


def price(
    tables: list[MirrorTable],
    *,
    database: str,
    instance: str,
    cooldown_seconds: int | None,
) -> pricing.Estimate:
    """The copy priced per table at the download rate, with the instance's
    cooldown and minimum lines where its size bills them."""

    return pricing.price(
        {table.identifier(database): table.priced_bytes for table in tables},
        instance=instance,
        cooldown_seconds=cooldown_seconds,
        bytes_per_second=pricing.DOWNLOAD_BYTES_PER_SECOND,
        per_statement_seconds=pricing.COPY_OVERHEAD_SECONDS,
    )
