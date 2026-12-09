"""The MotherDuck adapter (#822, stage 1): one MotherDuck database, read live
through the catalog, under the cost guard.

MotherDuck speaks DuckDB's dialect, so this subclasses the DuckDB adapter, but
it is not free: it bills compute (per query on a Pulse instance, wall clock
plus a cooldown tail on every other size). Stage 1 reads only what MotherDuck
serves from synced metadata, which never appears as an instance query: the
inventory (``duckdb_tables()``, ``duckdb_views()``), each table's columns, its
row count (``estimated_size``: exact on a table with no deletes, high on one
that has had rows deleted and not yet compacted) and its
compressed bytes (``pragma_storage_info``). Anything that scans rows (a
profile, a query, a distinct count) is refused by name until stage 2 prices
it, and the refusal names ``dex mirror``, which copies the database into a
free local file where the whole DuckDB loop runs.

The token is never handled here beyond the presence check in ``connect.py``:
the extension reads it from the environment itself. Every error is rebuilt
from the database name and a stable reason, because the extension's own text
can quote a local path under ``$HOME``.
"""

from __future__ import annotations

import dataclasses
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import Any

from .. import motherduck_pricing as pricing
from ..engine_version import running_version
from ..envelope import EstimateQuality, Paradigm
from ..errors import ConnectorError, PrerequisiteError
from .base import ColumnMeta, ObjectMeta
from .duckdb import DuckDBAdapter, _quote_ident


class MotherDuckConnectionError(ConnectorError):
    """MotherDuck could not be opened. The message names the database and a
    stable reason, never the connection string or the extension's text."""


class MotherDuckLiveReadError(PrerequisiteError):
    """A statement that scans rows on MotherDuck, which stage 1 does not price."""


_LIVE_READ_REFUSAL = (
    "reading rows on MotherDuck is not supported yet: this connector reads the "
    "catalog only (inventory, columns, row counts and sizes, all free). Run "
    "`dex mirror --confirm --budget <seconds>` to copy the allowlisted tables into "
    "a local DuckDB file, then point Dex at it with `dex config set connector "
    "duckdb duckdb.path <mirror path> --confirm`; every command then runs locally "
    "and free"
)


def _default_connect(target: str, *, config: dict[str, Any]):
    import duckdb

    return duckdb.connect(target, read_only=True, config=config)


class MotherDuckAdapter(DuckDBAdapter):
    """A read-only, catalog-only view of one MotherDuck database."""

    name = "motherduck"
    dialect = "duckdb"
    paradigm = Paradigm.COMPUTE_TIME
    estimate_quality = EstimateQuality.APPROXIMATE

    def __init__(
        self,
        *,
        target: Any,
        cost_gate: Any = None,
        connect: Callable[..., Any] | None = None,
        mirror_path: Path | None = None,
        mirror_refreshed_at: str | None = None,
        scope_origin: Any = None,
    ) -> None:
        self.target = target
        self.cost_gate = cost_gate
        self.scope_origin = scope_origin
        self._connect_fn = connect or _default_connect
        self._mirror_path = mirror_path
        self._mirror_refreshed_at = mirror_refreshed_at
        super().__init__(
            pricing.connection_string(target.database, running_version() or "unknown"),
            memory_limit=target.memory_limit,
            threads=target.threads,
        )

    # --- connection --------------------------------------------------------

    def _connect(self):
        try:
            return self._connect_fn(
                self.path,
                config={"memory_limit": self._memory_limit, "threads": self._threads},
            )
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

    def _run_select(self, sql: str, params: list | None = None):
        raise MotherDuckLiveReadError(_LIVE_READ_REFUSAL)

    def run_query(self, sql: str, *, max_rows: int, timeout_seconds: float):
        raise MotherDuckLiveReadError(_LIVE_READ_REFUSAL)

    def describe_query(self, sql: str) -> list[ColumnMeta]:
        raise MotherDuckLiveReadError(_LIVE_READ_REFUSAL)

    # Refused at pricing, not after it: a command that would ask for a budget
    # and then refuse the work it was confirmed for has asked for nothing.
    def profile_estimate(self, identifiers: Any, **_: Any) -> Any:
        raise MotherDuckLiveReadError(_LIVE_READ_REFUSAL)

    def query_estimate(self, sql: Any, **_: Any) -> Any:
        raise MotherDuckLiveReadError(_LIVE_READ_REFUSAL)

    def _current_database(self) -> str:
        return self.target.database

    # --- scope -------------------------------------------------------------

    def _schemas(self) -> list[str]:
        return list(self.target.schemas)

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
            "live_reads": "catalog_only",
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

        if self.scope_origin != "--scope" or not self._schemas():
            return
        rows = self._catalog(
            "SELECT schema_name FROM duckdb_schemas() WHERE database_name = ?",
            [self.target.database],
        )
        present = {str(name).lower() for (name,) in rows}
        missing = [s for s in self._schemas() if s.lower() not in present]
        if missing:
            from ..connect import ScopeError

            raise ScopeError(
                f"--scope {', '.join(missing)} names no schema of "
                f"{self.target.database}; schemas: {', '.join(sorted(present))}"
            )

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
        """Row count from ``estimated_size``, free, and exact on MotherDuck
        except after deletes, which it keeps counting until the table is
        compacted; there is no billed ``COUNT(*)`` here."""

        meta = self._get_object(identifier)
        if meta is None:
            raise LookupError(identifier)
        columns = self.table_columns(identifier)
        return dataclasses.replace(meta, column_count=len(columns)), columns

    def size_estimate(self, byte_sizes: Sequence[int]) -> float:
        estimate = pricing.price(
            {str(i): size for i, size in enumerate(byte_sizes)},
            instance=self.target.instance,
            cooldown_seconds=self.target.cooldown_seconds,
            bytes_per_second=(
                pricing.PULSE_SCAN_BYTES_PER_SECOND
                if self.target.instance == "pulse"
                else pricing.SCAN_BYTES_PER_SECOND
            ),
        )
        return estimate.total

    def describe_estimate(
        self, estimate: float, per_table: dict[str, float] | None = None
    ) -> dict[str, object]:
        lines = dict(per_table or {})
        return pricing.describe(
            pricing.Estimate(lines, float(estimate)),
            instance=self.target.instance,
            compute_unit_price_usd=self.target.compute_unit_price_usd,
        )
