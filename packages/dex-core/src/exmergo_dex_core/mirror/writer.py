"""The writable half of ``dex mirror`` (#1793): the second, and last, place Dex
opens a DuckDB file for writing.

Like the demo generator (``demo/warehouse.py``) it sits off the connector path
and imports no adapter and no guard: the safety-spine test pins both, and pins
that these two modules are the only writable opens in the package. Everything
it is handed was decided elsewhere: the statements are built from catalog
identifiers and checked as SELECT-only by :mod:`.plan`, the budget is enforced
by the caller's cost gate, and the ownership and path checks run in
:mod:`.commands` before anything here opens.

The source is never opened as a top-level connection. It is ``ATTACH``ed
``READ_ONLY`` from the local writable connection, so a write through it is
refused by DuckDB itself, and it never collides with the MotherDuck adapter's
own read-only connection in the same process. The copy is written to a
partial file beside the destination and swapped in with ``os.replace`` only
once it is complete, so a failure leaves the previous mirror as it was.
"""

from __future__ import annotations

import contextlib
import os
import threading
import time
import uuid
from collections.abc import Iterable, Iterator
from pathlib import Path
from typing import Any

from ..errors import DexError

#: The alias the source is attached under, inside the writer's connection.
SOURCE_ALIAS = "dex_source"
#: The schema holding the mirror's bookkeeping, hidden from every inventory.
MANIFEST_SCHEMA = "_dex_mirror"
MANIFEST_TABLE = f"{MANIFEST_SCHEMA}.manifest"


class MirrorError(DexError):
    """Base for every refusal ``dex mirror`` raises."""


class MirrorGuardError(MirrorError):
    """A refusal no flag overrides: a file Dex does not own at the path, a
    forged sidecar, a file another process holds open. Nothing is written."""


class MirrorRequestError(MirrorError):
    """A request ``dex mirror`` cannot serve: another connector, a path outside
    the repository, a scope outside the allowlist."""


class MirrorDependencyError(MirrorError):
    """The ``[motherduck]`` (or ``[duckdb]``) extra is not installed."""


class MirrorInterruptedError(MirrorError):
    """A copy outran its share of the budget and was interrupted on the server."""


def _duckdb():
    try:
        import duckdb
    except ImportError:
        raise MirrorDependencyError(
            "dex mirror needs the duckdb client: install exmergo-dex-core[motherduck]"
        ) from None
    return duckdb


def _quote_literal(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def _quote_ident(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def partial_path(destination: Path) -> Path:
    """Where the copy is written before it is swapped in: a hidden file beside
    the destination, named for this process and this run. Never reused: DuckDB
    caches an open database by its path within a process, so a second refresh
    in one process writing to the first one's path would be handed the first
    copy back."""

    stem = destination.name.removesuffix(".duckdb")
    run = uuid.uuid4().hex[:8]
    return destination.with_name(f".{stem}.partial-{os.getpid()}-{run}.duckdb")


def discard(path: Path) -> None:
    """Delete a partial copy and the write-ahead log DuckDB keeps beside it."""

    for candidate in (path, path.with_name(path.name + ".wal")):
        with contextlib.suppress(FileNotFoundError):
            candidate.unlink()


def open_partial(path: Path, *, memory_limit: str, threads: int) -> Any:
    """Open a fresh partial file for writing. A leftover partial of this same
    process id (a crash before cleanup) is the mirror's own and is removed."""

    duckdb = _duckdb()
    discard(path)
    return duckdb.connect(
        str(path), config={"memory_limit": memory_limit, "threads": threads}
    )


def attach_source(connection: Any, target: str) -> None:
    """Attach the source read-only. A write through the alias is refused by
    DuckDB, whatever the token could do."""

    connection.execute(f"ATTACH {_quote_literal(target)} AS {SOURCE_ALIAS} (READ_ONLY)")
    if target.startswith("md:"):
        # A read-scaling replica serves the last snapshot it synced; asking it
        # for the newest one narrows the lag a copy can inherit. Best effort:
        # an older extension, or a token that cannot, leaves the copy reading
        # what the replica already holds, which refreshed_at already says.
        with contextlib.suppress(Exception):
            connection.execute(f"REFRESH DATABASE {SOURCE_ALIAS}")


def local_catalog(connection: Any) -> str:
    """The partial file's own catalog name, to qualify everything created in it."""

    return str(connection.execute("SELECT current_database()").fetchone()[0])


def ensure_schemas(connection: Any, catalog: str, schemas: Iterable[str]) -> None:
    for schema in sorted(set(schemas)):
        qualified = f"{_quote_ident(catalog)}.{_quote_ident(schema)}"
        connection.execute(f"CREATE SCHEMA IF NOT EXISTS {qualified}")


def _open_no_follow(folder: Path, name: str) -> int:
    """Open (creating) ``name`` inside ``folder`` without following a symlink at
    either: on POSIX the folder is opened once without following a link and the
    file is opened relative to that handle with ``O_NOFOLLOW``, so neither a
    swapped folder nor a planted link can redirect the write. Windows has
    neither flag, and creating a symlink there needs a privilege; the caller's
    symlink check is what holds there."""

    flags = os.O_RDWR | os.O_CREAT | getattr(os, "O_NOFOLLOW", 0)
    try:
        if os.open in os.supports_dir_fd and hasattr(os, "O_DIRECTORY"):
            folder_fd = os.open(
                folder, os.O_RDONLY | os.O_DIRECTORY | getattr(os, "O_NOFOLLOW", 0)
            )
            try:
                return os.open(name, flags, 0o644, dir_fd=folder_fd)
            finally:
                os.close(folder_fd)
        return os.open(folder / name, flags, 0o644)
    except OSError:
        raise MirrorGuardError(
            f"could not open {name} to lock the mirror without following a "
            "symlink; nothing was copied"
        ) from None


@contextlib.contextmanager
def exclusive(destination: Path) -> Iterator[None]:
    """Hold an exclusive lock for one mirror, so two ``dex mirror`` runs never
    interleave their ownership checks and publication. A second run refuses
    rather than waits: it would only copy the same data again. The lock file is
    opened without following a symlink, and the lock is the store's own
    cross-platform one (``flock`` on POSIX, ``msvcrt`` on Windows)."""

    from ..storage.filesystem import _lock_descriptor, _unlock_descriptor

    name = f".{destination.name.removesuffix('.duckdb')}.lock"
    lock = destination.with_name(name)
    if lock.is_symlink():
        raise MirrorGuardError(
            f"{name} is a symlink; dex mirror locks only a regular file of its own"
        )
    descriptor = _open_no_follow(destination.parent, name)
    handle = os.fdopen(descriptor, "r+")
    try:
        if not _lock_descriptor(handle):
            raise MirrorGuardError(
                f"another dex mirror of {destination.name} is running; let it "
                "finish, then run this again if it is still needed"
            )
        try:
            yield
        finally:
            with contextlib.suppress(OSError):
                _unlock_descriptor(handle)
    finally:
        handle.close()


def copy_table(connection: Any, statement: str, cap_seconds: float | None) -> float:
    """Run one ``CREATE TABLE ... AS SELECT`` and return its wall seconds.

    ``cap_seconds`` is what the budget has left for it. A watchdog interrupts
    the connection when it runs out, which cancels the work on the server, and
    the interruption is raised as :class:`MirrorInterruptedError` with the
    seconds it ran, so the caller can bill them.
    """

    expired = threading.Event()

    def _interrupt() -> None:
        expired.set()
        connection.interrupt()

    watchdog = threading.Timer(cap_seconds, _interrupt) if cap_seconds else None
    started = time.monotonic()
    if watchdog is not None:
        watchdog.start()
    try:
        connection.execute(statement)
    except Exception as exc:
        elapsed = time.monotonic() - started
        if expired.is_set():
            error = MirrorInterruptedError(
                f"the copy ran out of budget after {elapsed:.1f}s and was interrupted"
            )
            error.seconds = elapsed  # type: ignore[attr-defined]
            raise error from None
        exc.seconds = elapsed  # type: ignore[attr-defined]
        raise
    finally:
        if watchdog is not None:
            watchdog.cancel()
    return time.monotonic() - started


def copied_rows(connection: Any, catalog: str, schema: str, name: str) -> int:
    """The rows a finished copy holds, counted in the local file, for free.
    The source's ``estimated_size`` is not this: on MotherDuck it still counts
    deleted rows until the table is compacted."""

    qualified = ".".join(_quote_ident(part) for part in (catalog, schema, name))
    sql = f"SELECT count(*) FROM {qualified}"  # noqa: S608
    return int(connection.execute(sql).fetchone()[0])


def write_manifest(connection: Any, manifest: dict[str, Any]) -> None:
    """Record what this file is: the proof of ownership a refresh checks."""

    connection.execute(f"CREATE SCHEMA IF NOT EXISTS {MANIFEST_SCHEMA}")
    connection.execute(
        f"""
        CREATE OR REPLACE TABLE {MANIFEST_TABLE} (
            mirror_id VARCHAR, source_database VARCHAR, schemas VARCHAR,
            tables VARCHAR, row_count BIGINT, refreshed_at VARCHAR,
            duckdb_version VARCHAR
        )
        """
    )
    connection.execute(
        f"INSERT INTO {MANIFEST_TABLE} VALUES (?, ?, ?, ?, ?, ?, ?)",  # noqa: S608
        [
            manifest["mirror_id"],
            manifest["source_database"],
            manifest["schemas"],
            manifest["tables"],
            manifest["row_count"],
            manifest["refreshed_at"],
            manifest["duckdb_version"],
        ],
    )


def finish(connection: Any) -> None:
    """Detach the source and fold the write-ahead log into the file."""

    try:
        connection.execute(f"DETACH {SOURCE_ALIAS}")
    finally:
        connection.execute("CHECKPOINT")
        connection.close()


def swap(partial: Path, destination: Path) -> None:
    """Put the finished copy in place in one rename."""

    os.replace(partial, destination)  # noqa: PTH105
    discard(partial)


def inspect(path: Path) -> tuple[dict[str, Any] | None, int]:
    """Read an existing mirror read-only: its manifest (None where the file
    holds none, which makes it a file Dex does not own) and how many relations
    it holds that the mirror did not copy: what dbt built there, in any schema,
    all of which a refresh drops. A file another process holds open raises
    DuckDB's own lock error to the caller."""

    import json

    duckdb = _duckdb()
    connection = duckdb.connect(str(path), read_only=True)
    try:
        try:
            row = connection.execute(
                "SELECT mirror_id, source_database, refreshed_at, tables "  # noqa: S608
                f"FROM {MANIFEST_TABLE}"
            ).fetchone()
        except duckdb.Error:
            row = None
        if row is None:
            return None, 0
        manifest = {
            "mirror_id": row[0],
            "source_database": row[1],
            "refreshed_at": row[2],
        }
        try:
            copied = {
                ".".join(str(identifier).split(".")[1:]).lower()
                for identifier in json.loads(row[3] or "[]")
            }
        except (TypeError, ValueError):
            copied = set()
        relations = connection.execute(
            """
            SELECT schema_name, table_name FROM duckdb_tables() WHERE NOT internal
            UNION ALL
            SELECT schema_name, view_name FROM duckdb_views() WHERE NOT internal
            """
        ).fetchall()
        built = sum(
            1
            for schema, name in relations
            if schema != MANIFEST_SCHEMA and f"{schema}.{name}".lower() not in copied
        )
        return manifest, built
    finally:
        connection.close()
