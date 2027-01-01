"""The DuckDB adapter: first-class product connector and the eval/benchmark
engine. One implementation, three uses.

DuckDB is always opened read-only and bounded by memory/thread limits rather than
cost, because the work is free and local. This is the only adapter with real logic
today; it is what makes the whole loop buildable with no cloud accounts and
deterministic in CI.
"""

from __future__ import annotations

import threading
from collections.abc import Sequence
from pathlib import Path

from ..envelope import Paradigm
from ..errors import ConnectorError, WarehouseQueryError
from ..guards.sql_guard import assert_select_only
from . import json_shape
from .base import (
    ColumnAggregate,
    ColumnMeta,
    ObjectMeta,
    QueryResult,
    ValueDomainSample,
    distinct_combination_sql,
    is_integer_type,
    is_string_type,
    json_safe,
    key_shape_aggregate_kwargs,
    key_shape_expressions,
    shape_aggregate_kwargs,
    shape_stat_expressions,
    temporal_alignment_expressions,
    temporal_continuity_aggregate_kwargs,
    temporal_continuity_sql,
    temporal_units_for,
    type_contradiction_aggregate_kwargs,
    type_contradiction_expressions,
    warehouse_refusal,
)


def _regexp_predicate(qcol: str, pattern: str) -> str:
    # regexp_full_match ignores anchors' redundancy; the shared patterns carry
    # them for the substring-matching dialects.
    return f"regexp_full_match({qcol}, '{pattern}')"


def _date_trunc_expr(qcol: str, unit: str) -> str:
    return f"date_trunc('{unit}', {qcol})"


def _date_diff_expr(unit: str, later: str, earlier: str) -> str:
    return f"date_diff('{unit}', {earlier}, {later})"


# Conservative defaults so auto-invoked profiling cannot exhaust the machine.
# Overridable from .dex/config.yml.
DEFAULT_MEMORY_LIMIT = "2GB"
DEFAULT_THREADS = 4

# Columns are profiled in batches so a single statement against a very wide table
# does not balloon (4 expressions per column).
_COLUMN_BATCH = 50

_BIGINT_TYPE = "BIGINT"

# Nested types DuckDB cannot apply approx_count_distinct / min / max to cleanly.
_NESTED_TYPE_PREFIXES = ("STRUCT", "MAP", "LIST", "UNION")


class DuckDBReadOnlyError(ConnectorError):
    """Raised when a DuckDB path cannot be opened read-only.

    A read-only open is non-negotiable: rather than silently falling back to a
    writable connection, we fail loudly so the safety guarantee cannot erode.
    """


class DuckDBAdapter:
    """Holds a read-only DuckDB connection for the lifetime of one command.

    Opening a brand-new (nonexistent) file read-only fails in DuckDB, which is the
    correct behavior for dex: we attach to an existing analytical store, we never
    create one.
    """

    name = "duckdb"
    dialect = "duckdb"
    paradigm = Paradigm.FREE_LOCAL
    # Nothing is priced because nothing is billed. Absent rather than
    # `unknown`: no estimate was attempted, and there is none to attempt.
    estimate_quality = None

    def __init__(
        self,
        path: str | Path,
        *,
        memory_limit: str = DEFAULT_MEMORY_LIMIT,
        threads: int = DEFAULT_THREADS,
    ):
        """open a read-only duckdb connection for the command lifetime."""
        self.path = str(path)
        self._memory_limit = memory_limit
        self._threads = threads
        self._conn = self._connect()
        self._database: str | None = None
        self._objects: dict[str, ObjectMeta] = {}
        try:
            self._database = str(
                self._conn.execute("SELECT current_database()").fetchone()[0]
            )
        except Exception:
            self._database = None

    def _current_database(self) -> str:
        if self._database is None and self._conn is not None:
            self._database = str(
                self._conn.execute("SELECT current_database()").fetchone()[0]
            )
        return self._database or "memory"

    def in_scope(self, namespace: str) -> bool:
        """Whether a dotted namespace lies inside the attached DuckDB database.

        DuckDB inspects a single local file; --scope is rejected, so every
        schema in this database is within what this command looked at (#984).
        """
        token = namespace.strip().lower()
        db = self._current_database().lower()
        if "." in token:
            ns_db = token.split(".")[0]
            return ns_db == db
        return True

    def listing_covered(self, namespace: str) -> bool:
        """Whether this file's listing read covered ``namespace`` (#1661).

        The listing enumerates what the connection's scope reaches, so a
        namespace outside that scope was never read and its absence is missing
        evidence, never a drop (#984's carry-forward, #2204's scope question).
        With nothing narrowing the scope, the scope is the whole attached
        file, so the answer is the database's own boundary, spelled the way the
        catalog names it.
        """

        token = namespace.strip()
        if "." in token and token.split(".")[0] != self._current_database():
            return False
        return self.in_scope(namespace)

    def _connect(self):
        # Imported lazily so the base package import does not require the [duckdb]
        # extra; only this adapter pulls it in.
        import duckdb

        try:
            conn = duckdb.connect(
                self.path,
                read_only=True,
                config={
                    "memory_limit": self._memory_limit,
                    "threads": self._threads,
                },
            )
        except Exception as exc:  # duckdb raises various IO/Catalog errors
            raise DuckDBReadOnlyError(
                f"could not open '{self.path}' read-only: {exc}"
            ) from exc
        return conn

    def capabilities(self) -> dict[str, object]:
        # execute(), not sql(): DuckDB 2.0 removed fetchone() from relations
        # (#797), and the cursor execute() returns keeps it on every release.
        version = self._conn.execute("SELECT version()").fetchone()[0]
        return {
            "connector": self.name,
            "dialect": self.dialect,
            "read_only": True,
            "paradigm": self.paradigm.value,
            "engine_version": version,
            "resource_bounds": {
                "memory_limit": self._memory_limit,
                "threads": self._threads,
            },
        }

    # --- introspection (read-only; backs the explore engine) ----------------

    def list_objects(self, *, include_views: bool = True) -> list[ObjectMeta]:
        # One catalog round-trip, no table scans. estimated_size is DuckDB's own
        # row estimate; column_count is catalog metadata. Both are free. The
        # `_dex_mirror` schema is a mirror's own bookkeeping (#1793), never data.
        sql = """
            SELECT database_name, schema_name, table_name,
                   estimated_size, column_count, 'table' AS object_type
            FROM duckdb_tables() WHERE NOT internal AND schema_name <> '_dex_mirror'
        """
        if include_views:
            sql += """
            UNION ALL
            SELECT database_name, schema_name, view_name,
                   NULL, column_count, 'view'
            FROM duckdb_views() WHERE NOT internal AND schema_name <> '_dex_mirror'
            """
        sql += " ORDER BY schema_name, table_name"
        rows = self._run_select(sql)
        objects: list[ObjectMeta] = []
        for db, schema, name, est_size, col_count, obj_type in rows:
            meta = ObjectMeta(
                identifier=f"{db}.{schema}.{name}",
                object_type=obj_type,
                schema=schema,
                name=name,
                database=db,
                # byte_size stays None: DuckDB has no cheap per-object byte
                # size and a fabricated number would mislead ranking.
                row_count=int(est_size) if est_size is not None else None,
                byte_size=None,
                column_count=int(col_count) if col_count is not None else 0,
            )
            objects.append(meta)
            self._objects[meta.identifier] = meta
        return objects

    def _find_object_meta(self, identifier: str) -> ObjectMeta | None:
        """find inventoried object meta matching identifier or its parts."""
        if identifier in self._objects:
            return self._objects[identifier]
        for meta in self._objects.values():
            if f"{meta.schema}.{meta.name}" == identifier:
                return meta
            if meta.name == identifier:
                return meta
            db = meta.database or self._current_database()
            if (
                f"{_quote_ident(db)}.{_quote_ident(meta.schema)}."
                f"{_quote_ident(meta.name)}" == identifier
            ):
                return meta
            if f"{_quote_ident(meta.schema)}.{_quote_ident(meta.name)}" == identifier:
                return meta
            if f"{meta.schema}.{_quote_ident(meta.name)}" == identifier:
                return meta
            if f"{db}.{meta.schema}.{_quote_ident(meta.name)}" == identifier:
                return meta
            if _quote_ident(meta.name) == identifier:
                return meta
        return None

    def _get_object(self, identifier: str) -> ObjectMeta | None:
        """resolve an identifier to its catalog object meta."""
        if not self._objects:
            self.list_objects()
        meta = self._find_object_meta(identifier)
        if meta is not None:
            return meta
        self.list_objects()
        return self._find_object_meta(identifier)

    def list_namespace_objects(self, schema: str) -> list[str]:
        """Table and view names already in one schema of the attached file.
        Free: one catalog round-trip, local. A schema that does not exist
        yields no rows, i.e. nothing to collide with."""

        rows = self._run_select(
            """
            SELECT table_name FROM duckdb_tables()
            WHERE NOT internal AND schema_name = ?
            UNION ALL
            SELECT view_name FROM duckdb_views()
            WHERE NOT internal AND schema_name = ?
            """,
            [schema, schema],
        )
        return sorted(str(name) for (name,) in rows)

    def catalog_meta(self, identifier: str) -> ObjectMeta:
        """One relation's catalog entry (#1462): DuckDB's own row estimate and
        no byte size, reading no row, unlike :meth:`table_metadata`'s exact
        count. ``LookupError`` where the file holds no such relation."""

        meta = self._get_object(identifier)
        if meta is None:
            raise LookupError(identifier)
        return meta

    def size_estimate(self, byte_sizes: Sequence[int]) -> float:
        """Nothing bills on DuckDB (#1462): every statement is free."""

        return 0.0

    @staticmethod
    def metadata_probe_estimate(*, serverless: bool = False) -> float:
        """A ``metadata`` probe's read of one relation's catalog entry (#1724):
        free, since nothing bills on DuckDB."""

        return 0.0

    def table_metadata(self, identifier: str) -> tuple[ObjectMeta, list[ColumnMeta]]:
        """exact row count and column metadata for one object."""
        meta_found = self._get_object(identifier)
        if meta_found is not None:
            schema = meta_found.schema
            name = meta_found.name
            db = meta_found.database or self._current_database()
            obj_type = meta_found.object_type
            canonical_ident = meta_found.identifier
        else:
            db, schema, name = self._split(identifier)
            obj_type = "table"
            canonical_ident = identifier

        columns = self.table_columns(identifier)
        # exact row count (one cheap aggregate), unlike the estimate in inventory.
        # the only interpolation is the quoted+escaped identifier (never a value);
        # the statement is parsed and refused if not a read-only SELECT.
        (row_count,) = self._run_select(
            f"SELECT COUNT(*) FROM {self._quote(identifier)}"  # noqa: S608
        )[0]
        meta = ObjectMeta(
            identifier=canonical_ident,
            object_type=obj_type,
            schema=schema,
            name=name,
            database=db,
            row_count=int(row_count),
            byte_size=None,
            column_count=len(columns),
        )
        return meta, columns

    def table_columns(self, identifier: str) -> list[ColumnMeta]:
        """one object's columns from the catalog alone, with no row count."""
        meta = self._get_object(identifier)
        if meta is not None:
            db = meta.database or self._current_database()
            schema = meta.schema
            name = meta.name
        else:
            db, schema, name = self._split(identifier)

        col_rows = self._run_select(
            """
            SELECT column_name, data_type, is_nullable, column_index
            FROM duckdb_columns()
            WHERE database_name = ? AND schema_name = ? AND table_name = ?
            ORDER BY column_index
            """,
            [db, schema, name],
        )
        return [
            ColumnMeta(
                name=cname,
                data_type=str(dtype),
                nullable=bool(is_nullable),
                ordinal=int(idx),
            )
            for cname, dtype, is_nullable, idx in col_rows
        ]

    def column_aggregates(
        self,
        identifier: str,
        columns: list[ColumnMeta],
        *,
        safe_min_max: set[str] | None = None,
        shape_stats: set[str] | None = None,
        type_stats: set[str] | None = None,
        key_shape_stats: set[str] | None = None,
        temporal_stats: set[str] | None = None,
    ) -> list[ColumnAggregate]:
        safe = safe_min_max or set()
        shape = shape_stats or set()
        type_req = type_stats or set()
        key_shape_req = key_shape_stats or set()
        temporal_req = temporal_stats or set()
        results: list[ColumnAggregate] = []
        for start in range(0, len(columns), _COLUMN_BATCH):
            results.extend(
                self._aggregate_batch(
                    identifier,
                    columns[start : start + _COLUMN_BATCH],
                    safe,
                    shape,
                    type_req,
                    key_shape_req,
                    temporal_req,
                )
            )
        return results

    def _aggregate_batch(
        self,
        identifier: str,
        columns: list[ColumnMeta],
        safe: set[str],
        shape: set[str],
        type_req: set[str],
        key_shape_req: set[str],
        temporal_req: set[str],
    ) -> list[ColumnAggregate]:
        sql, plan = self._build_aggregate_sql(
            identifier, columns, safe, shape, type_req, key_shape_req, temporal_req
        )
        row = self._run_select(sql)[0]
        # Re-read by alias name via the cursor description so we never rely on
        # column position arithmetic.
        labels = [d[0] for d in self._conn.description]
        values = dict(zip(labels, row, strict=True))

        n_total = int(values["n_total"])
        aggregates: list[ColumnAggregate] = []
        for (
            i,
            col,
            wants_distinct,
            wants_min_max,
            wants_shape,
            wants_type,
            wants_key_shape,
            wants_temporal,
        ) in plan:
            nn = int(values[f"nn_{i}"])
            null_fraction = (1 - nn / n_total) if n_total > 0 else None
            distinct = (
                int(values[f"nd_{i}"]) if wants_distinct and n_total > 0 else None
            )
            is_unique = (
                (distinct == nn == n_total and n_total > 0)
                if distinct is not None
                else None
            )
            aggregates.append(
                ColumnAggregate(
                    name=col.name,
                    null_fraction=null_fraction,
                    distinct_count=distinct,
                    is_unique=is_unique,
                    min_value=values.get(f"mn_{i}") if wants_min_max else None,
                    max_value=values.get(f"mx_{i}") if wants_min_max else None,
                    **shape_aggregate_kwargs(values, i, wants_shape),
                    **type_contradiction_aggregate_kwargs(values, i, wants_type),
                    **key_shape_aggregate_kwargs(values, i, wants_key_shape),
                    **temporal_continuity_aggregate_kwargs(values, i, wants_temporal),
                )
            )
        return aggregates

    def exact_distinct_counts(
        self, identifier: str, columns: list[str]
    ) -> dict[str, int]:
        """Exact COUNT(DISTINCT) per named column, batched into one statement
        per _COLUMN_BATCH group (roughly one scan each)."""

        results: dict[str, int] = {}
        for start in range(0, len(columns), _COLUMN_BATCH):
            batch = columns[start : start + _COLUMN_BATCH]
            select_parts = [
                f"COUNT(DISTINCT {_quote_ident(name)}) AS d_{i}"
                for i, name in enumerate(batch)
            ]
            # Interpolated parts are quoted+escaped identifiers only; the result
            # is guarded as a read-only SELECT.
            sql = (
                f"SELECT {', '.join(select_parts)} "  # noqa: S608
                f"FROM {self._quote(identifier)}"
            )
            row = self._run_select(assert_select_only(sql, dialect=self.dialect))[0]
            labels = [d[0] for d in self._conn.description]
            values = dict(zip(labels, row, strict=True))
            for i, name in enumerate(batch):
                results[name] = int(values[f"d_{i}"])
        return results

    def distinct_combination_counts(
        self, identifier: str, combinations: list[list[str]]
    ) -> dict[tuple[str, ...], int]:
        """Exact distinct count per column combination, all in one statement
        (one scalar subquery each)."""

        if not combinations:
            return {}
        sql = distinct_combination_sql(
            self._quote(identifier), combinations, _quote_ident
        )
        row = self._run_select(assert_select_only(sql, dialect=self.dialect))[0]
        labels = [d[0] for d in self._conn.description]
        values = dict(zip(labels, row, strict=True))
        return {
            tuple(combo): int(values[f"d_{i}"]) for i, combo in enumerate(combinations)
        }

    def value_domain_counts(
        self, identifier: str, columns: list[str], *, limit: int
    ) -> dict[str, ValueDomainSample]:
        """Top ``limit`` values by frequency per column, plus each column's
        exact distinct-group count, all in one statement: two scalar
        subqueries per column (the capped frequency list as a single
        list-of-structs value, and the true distinct count so the caller can
        tell an elided domain from a complete one)."""

        if not columns:
            return {}
        table = self._quote(identifier)
        parts = []
        for i, name in enumerate(columns):
            qcol = _quote_ident(name)
            parts.append(
                "(SELECT list(struct_pack(v := v, c := c)) FROM "  # noqa: S608
                f"(SELECT {qcol} AS v, COUNT(*) AS c FROM {table} "
                f"WHERE {qcol} IS NOT NULL GROUP BY {qcol} ORDER BY c DESC, v "
                f"LIMIT {limit}) AS q_{i}) AS d_{i}"
            )
            parts.append(
                f"(SELECT COUNT(*) FROM (SELECT DISTINCT {qcol} FROM {table} "  # noqa: S608
                f"WHERE {qcol} IS NOT NULL) AS n_{i}) AS n_{i}"
            )
        sql = f"SELECT {', '.join(parts)}"
        row = self._run_select(assert_select_only(sql, dialect=self.dialect))[0]
        labels = [d[0] for d in self._conn.description]
        values = dict(zip(labels, row, strict=True))
        return {
            name: ValueDomainSample(
                values=[(entry["v"], entry["c"]) for entry in values[f"d_{i}"]],
                total_distinct=int(values[f"n_{i}"]),
            )
            for i, name in enumerate(columns)
        }

    def _build_aggregate_sql(
        self,
        identifier: str,
        columns: list[ColumnMeta],
        safe: set[str],
        shape: set[str],
        type_req: set[str],
        key_shape_req: set[str],
        temporal_req: set[str],
    ) -> tuple[str, list[tuple[int, ColumnMeta, bool, bool, bool, bool, bool, bool]]]:
        # One aggregate query for the whole batch: COUNT(*) once, plus per column a
        # non-null count, an approximate distinct, min/max only where allowed, and
        # value-shape/type-contradiction/key-shape/temporal-continuity fractions
        # only where requested. Returns the SQL and a plan mapping each column to
        # which aggregates it got, so results read back by alias unambiguously.
        # Pure: builds no connection, so it is unit-testable (SELECT-only) without
        # touching the database.
        table_sql = self._quote(identifier)
        select_parts = ["COUNT(*) AS n_total"]
        plan: list[tuple[int, ColumnMeta, bool, bool, bool, bool, bool, bool]] = []
        for i, col in enumerate(columns):
            qcol = _quote_ident(col.name)
            nested = self._is_nested(col.data_type)
            select_parts.append(f"COUNT({qcol}) AS nn_{i}")
            wants_distinct = not nested
            if wants_distinct:
                select_parts.append(f"approx_count_distinct({qcol}) AS nd_{i}")
            wants_min_max = (col.name in safe) and not nested
            if wants_min_max:
                select_parts.append(f"min({qcol}) AS mn_{i}")
                select_parts.append(f"max({qcol}) AS mx_{i}")
            wants_shape = (col.name in shape) and not nested
            if wants_shape:
                select_parts.extend(shape_stat_expressions(qcol, i, _regexp_predicate))
            wants_type = (col.name in type_req) and not nested
            if wants_type:
                select_parts.extend(
                    type_contradiction_expressions(
                        qcol,
                        i,
                        is_string=is_string_type(col.data_type),
                        is_integer=is_integer_type(col.data_type),
                        regexp_predicate=_regexp_predicate,
                        bigint_type=_BIGINT_TYPE,
                    )
                )
            wants_key_shape = (col.name in key_shape_req) and not nested
            if wants_key_shape:
                select_parts.extend(key_shape_expressions(qcol, i, _regexp_predicate))
            wants_temporal = (col.name in temporal_req) and not nested
            if wants_temporal:
                select_parts.extend(
                    temporal_alignment_expressions(qcol, i, _date_trunc_expr)
                )
                for unit in temporal_units_for(col.data_type):
                    select_parts.extend(
                        temporal_continuity_sql(
                            qcol,
                            i,
                            unit,
                            table_sql,
                            _date_trunc_expr,
                            _date_diff_expr,
                        )
                    )
            plan.append(
                (
                    i,
                    col,
                    wants_distinct,
                    wants_min_max,
                    wants_shape,
                    wants_type,
                    wants_key_shape,
                    wants_temporal,
                )
            )
        # Interpolated parts are quoted+escaped identifiers and fixed aggregate
        # keywords, never values; the result is guarded as a read-only SELECT.
        cols_sql = ", ".join(select_parts)
        sql = f"SELECT {cols_sql} FROM {table_sql}"  # noqa: S608
        return assert_select_only(sql, dialect=self.dialect), plan

    @staticmethod
    def _is_nested(data_type: str) -> bool:
        upper = data_type.upper()
        return upper.endswith("[]") or upper.startswith(_NESTED_TYPE_PREFIXES)

    @staticmethod
    def _split(identifier: str) -> tuple[str, str, str]:
        """split a three-part database.schema.name identifier from the right."""
        parts = identifier.rsplit(".", 2)
        if len(parts) != 3:
            raise ValueError(f"expected database.schema.name, got '{identifier}'")
        return parts[0], parts[1], parts[2]

    def _quote(self, identifier: str) -> str:
        """quote an identifier's catalog components for duckdb statements."""
        meta = self._get_object(identifier)
        if meta is not None:
            db = meta.database or self._current_database()
            return (
                f"{_quote_ident(db)}.{_quote_ident(meta.schema)}."
                f"{_quote_ident(meta.name)}"
            )
        return ".".join(_quote_ident(p) for p in self._split(identifier))

    def json_shape_statement(
        self,
        identifier: str,
        column: ColumnMeta,
        *,
        depth: int,
        map_parents: Sequence[str],
        key_cap: int,
        limit: int,
    ) -> json_shape.JsonShapeStatement:
        """One read of a JSON column for ``explore shape``. Always every row: the
        read is local and free, so there is nothing a sample would save."""

        return json_shape.JsonShapeStatement(
            json_shape.duckdb_statement(
                self._quote(identifier),
                _quote_ident(column.name),
                depth=depth,
                map_parents=map_parents,
                key_cap=key_cap,
                limit=limit,
            )
        )

    def describe_query(self, sql: str) -> list[ColumnMeta]:
        """Output columns of one SELECT, in order, without executing it."""

        assert_select_only(sql, dialect=self.dialect)
        try:
            rows = self._conn.execute(f"DESCRIBE ({sql})").fetchall()
        except Exception as exc:
            refusal = _refusal(exc)
            if refusal is None:
                raise
            raise refusal from exc
        columns: list[ColumnMeta] = []
        for ordinal, row in enumerate(rows):
            columns.append(
                ColumnMeta(
                    name=str(row[0]),
                    data_type=str(row[1]),
                    nullable=str(row[2]).upper() == "YES",
                    ordinal=ordinal,
                )
            )
        return columns

    def pin_utc_session(self) -> None:
        """Run this adapter's later statements in a UTC session.

        For SQL rendered by a layer that assumes one: Cube's own drivers set the
        session time zone to UTC, and a statement it renders reads a timestamp
        with no zone through that setting, so run under another zone it buckets
        rows differently. Only UTC, so nothing caller-supplied is interpolated.
        """

        # dex-built session statement, a constant; allowed on a read-only
        # connection, since it changes the session and not the database.
        self._conn.execute("SET TimeZone = 'UTC'")

    def run_query(
        self,
        sql: str,
        *,
        max_rows: int,
        timeout_seconds: float,
    ) -> QueryResult:
        """Execute one firewall-approved SELECT, bounded in rows and wall time.

        SELECT-only is re-asserted as defense in depth; the PII policy already
        ran in the firewall. The watchdog interrupts the connection if the query
        outlives its budget, so a runaway scan cannot hold the session hostage.
        """

        assert_select_only(sql, dialect=self.dialect)
        expired = threading.Event()

        def _interrupt() -> None:
            expired.set()
            self._conn.interrupt()

        watchdog = threading.Timer(timeout_seconds, _interrupt)
        watchdog.start()
        try:
            cursor = self._conn.execute(sql)
            rows = cursor.fetchmany(max_rows + 1)
        except Exception as exc:
            if expired.is_set():
                raise TimeoutError(
                    f"query exceeded {timeout_seconds:g}s and was interrupted; "
                    "narrow it (tighter filter, fewer columns) and retry"
                ) from exc
            refusal = _refusal(exc)
            if refusal is None:
                raise
            raise refusal from exc
        finally:
            watchdog.cancel()

        columns = [d[0] for d in self._conn.description]
        types = [str(d[1]) for d in self._conn.description]
        return QueryResult(
            columns=columns,
            types=types,
            cells=[[json_safe(v) for v in row] for row in rows[:max_rows]],
            truncated=len(rows) > max_rows,
        )

    def _run_select(self, sql: str, params: list | None = None):
        # Single read-only door for every query: parsed and refused if it is not a
        # SELECT, on top of the read-only connection.
        assert_select_only(sql, dialect=self.dialect)
        try:
            return self._conn.execute(sql, params or []).fetchall()
        except Exception as exc:
            refusal = _refusal(exc)
            if refusal is None:
                raise
            raise refusal from exc

    def close(self) -> None:
        if self._conn is not None:
            self._conn.close()
            self._conn = None


def _refusal(exc: Exception) -> WarehouseQueryError | None:
    """The typed refusal for a statement DuckDB itself rejected, or ``None``
    when the failure did not come from the database at all.

    The local engine is still an engine that answers with errors, and it gets
    the same treatment as the cloud connectors: a refused statement reads as
    ``execution_failure`` carrying DuckDB's own words rather than falling
    through to ``internal``. Anything that is not a ``duckdb.Error`` (an
    interrupt, an out-of-memory kill) is left alone, so the caller re-raises it
    as itself.
    """

    import duckdb

    return warehouse_refusal(str(exc)) if isinstance(exc, duckdb.Error) else None


def _quote_ident(name: str) -> str:
    """Quote one identifier component for DuckDB, doubling embedded quotes."""

    escaped = name.replace('"', '""')
    return f'"{escaped}"'
