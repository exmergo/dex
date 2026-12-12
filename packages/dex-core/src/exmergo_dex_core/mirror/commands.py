"""``dex mirror`` (#1793): copy the allowlisted tables of a MotherDuck database
into a local DuckDB file Dex owns.

The file is the dbt dev target for MotherDuck (builds run locally and free, and
never write to MotherDuck) and a free, offline copy ``explore`` and
``maintain`` read once ``duckdb.path`` points at it. A refresh followed by
``maintain check`` makes drift in a fast-moving source a cheap loop.

The order is the guarantee, and every refusal comes before any spend or write:

1. The connector: ``motherduck``, or ``duckdb`` whose ``duckdb.path`` is this
   mirror (the refresh loop). Anything else is a request this command cannot
   serve.
2. The destination: inside the repository, symlinks resolved, named
   ``<database>.duckdb``.
3. The token, before anything opens ``md:``.
4. Ownership: a file at the destination is refreshed only when its in-file
   manifest and the sidecar name the same mirror. Any other file is refused,
   with no flag to override it, and so is a file another process holds open.
5. The price, from free catalog metadata, behind the confirm handshake.
6. The copy, into a partial file, table by table under the budget, then the
   manifest, a checkpoint, and one ``os.replace``. A failure deletes the
   partial file and leaves the previous mirror as it was.
"""

from __future__ import annotations

import argparse
import contextlib
import json
import uuid
from collections.abc import Mapping
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from pydantic import Field

from .. import envelope as env
from .. import motherduck_pricing as pricing
from ..results import BudgetExhaustedError, Result, to_envelope
from . import writer
from .plan import copy_statement, inventory, price

#: How many times its estimate one copy may run before the watchdog stops it,
#: where the ceiling leaves room for that.
_COPY_HEADROOM = 4.0

#: The file beside the mirror that names it, so a refresh can tell its own copy
#: from any other file at the path.
SIDECAR_SUFFIX = ".mirror.json"


class MirrorResult(Result):
    """What ``dex mirror`` copied, and what to run against it."""

    path: str
    database: str
    schemas: list[str] = Field(default_factory=list)
    mode: str = "created"
    mirror_id: str = ""
    refreshed_at: str = ""
    previous_refreshed_at: str | None = None
    tables: list[dict[str, Any]] = Field(default_factory=list)
    row_count: int = 0
    skipped: list[dict[str, str]] = Field(default_factory=list)
    pii_columns: list[dict[str, str]] = Field(default_factory=list)
    dropped_dev_relations: int = 0
    next_steps: list[dict[str, str]] = Field(default_factory=list)

    def data(self) -> dict[str, Any]:
        return {
            "path": self.path,
            "database": self.database,
            "schemas": self.schemas,
            "mode": self.mode,
            "mirror_id": self.mirror_id,
            "refreshed_at": self.refreshed_at,
            "previous_refreshed_at": self.previous_refreshed_at,
            "tables": self.tables,
            "object_count": len(self.tables),
            "row_count": self.row_count,
            "skipped": self.skipped,
            "pii_columns": self.pii_columns,
            "dropped_dev_relations": self.dropped_dev_relations,
            "next_steps": self.next_steps,
        }


class _Pricing:
    """What the cost handshake asks of an adapter, for a command that has none:
    the gate, the connector's name and paradigm, and its own words for an
    estimate."""

    def __init__(self, gate: Any, target: Any) -> None:
        self.cost_gate = gate
        self.name = "motherduck"
        self.paradigm = env.Paradigm.COMPUTE_TIME
        self.estimate_quality = env.EstimateQuality.APPROXIMATE
        self._target = target

    def describe_estimate(
        self, estimate: float, per_table: dict[str, float] | None = None
    ) -> dict[str, object]:
        data = pricing.describe(
            pricing.Estimate(dict(per_table or {}), float(estimate)),
            instance=self._target.instance,
            compute_unit_price_usd=self._target.compute_unit_price_usd,
        )
        data["note"] = (
            "a copy is download-bound: it is priced from the bytes it moves at "
            f"{pricing.DOWNLOAD_BYTES_PER_SECOND // 1024} KiB/s plus "
            f"{pricing.COPY_OVERHEAD_SECONDS:g}s per table, and settled from "
            "measured wall time, which on a pulse instance runs well above the "
            "compute MotherDuck bills"
        )
        return data


def _now() -> str:
    return datetime.now(UTC).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def _resolve_root(engine: Any) -> Path:
    from ..command_args import resolve_dex_root

    start = Path(engine.repo_root or ".")
    return (resolve_dex_root(start) or start).resolve()


def _target(engine: Any, root: Path):
    """The MotherDuck block this command mirrors, after the connector check."""

    config = engine.config
    connector = engine.connector or config.connector
    target = config.motherduck
    if engine.path:
        raise writer.MirrorRequestError(
            "--path does not apply to dex mirror: the mirror's location is "
            "motherduck.mirror.path (default .dex/mirror/<database>.duckdb)"
        )
    if target is None:
        raise writer.MirrorRequestError(
            "dex mirror copies a MotherDuck database: add a motherduck block to "
            ".dex/config.yml (motherduck: {database: <name>, schemas: [main]})"
        )
    if connector == "motherduck":
        return target
    if connector == "duckdb" and config.duckdb is not None:
        configured = Path(config.duckdb.path)
        configured = configured if configured.is_absolute() else root / configured
        if configured.resolve() == (root / target.mirror_relative).resolve():
            return target
    raise writer.MirrorRequestError(
        f"dex mirror refreshes a MotherDuck mirror, and the connector is "
        f"'{connector}'. It runs under connector: motherduck, or under "
        "connector: duckdb when duckdb.path is the mirror "
        f"({target.mirror_relative})"
    )


def _destination(root: Path, target: Any) -> Path:
    """The mirror's path, refused unless it resolves inside the repository."""

    destination = (root / target.mirror_relative).resolve()
    if not destination.is_relative_to(root):
        raise writer.MirrorRequestError(
            f"motherduck.mirror.path ({target.mirror_relative}) resolves outside "
            "the repository; the mirror is written inside it, symlinks included"
        )
    if destination.name != f"{target.database}.duckdb":
        raise writer.MirrorRequestError(
            f"motherduck.mirror.path resolves to {destination.name}; it must be "
            f"named {target.database}.duckdb so identifiers match the live database"
        )
    return destination


def _sidecar(destination: Path) -> Path:
    return destination.with_name(
        destination.name.removesuffix(".duckdb") + SIDECAR_SUFFIX
    )


def _read_sidecar(path: Path) -> dict[str, Any] | None:
    try:
        value = json.loads(path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        return None
    except (OSError, ValueError):
        return {}
    return value if isinstance(value, dict) else {}


def _prepare_directory(root: Path, destination: Path) -> bool:
    """Create the mirror's folder, and in Dex's own ``.dex/mirror/`` a
    ``.gitignore`` holding ``*`` before any partial file exists there, so even a
    crash leaves nothing for git to pick up. The user's own ``.gitignore`` is
    never edited. Returns whether the ignore file was written."""

    destination.parent.mkdir(parents=True, exist_ok=True)
    ignore = destination.parent / ".gitignore"
    if destination.parent != (root / ".dex" / "mirror").resolve() or ignore.exists():
        return False
    ignore.write_text("*\n", encoding="utf-8")
    return True


def _require_ignored(
    root: Path, destination: Path, rel: str, partial: Path, staged: Path
) -> bool:
    """Every file the mirror writes (the copy, its partial file and that file's
    write-ahead log, the sidecar and its staged copy, the lock) must be ignored
    by git and none may be tracked, so data can never be staged. Checked for the
    default ``.dex/mirror/`` too, where Dex writes a ``.gitignore`` of ``*`` only
    when none exists. Dex never edits the user's ignore rules, so it refuses and
    names the rule to add. Outside a git work tree there is nothing to stage."""

    import shutil
    import subprocess

    git = shutil.which("git")
    if git is None:
        return False

    def run(*args: str) -> subprocess.CompletedProcess[str]:
        return subprocess.run(  # noqa: S603
            [git, "-C", str(root), *args], capture_output=True, text=True, check=False
        )

    inside = run("rev-parse", "--is-inside-work-tree")
    if inside.returncode != 0 or inside.stdout.strip() != "true":
        return True
    stem = destination.name.removesuffix(".duckdb")
    sidecar = _sidecar(destination)
    probes = [
        destination,
        destination.with_name(destination.name + ".wal"),
        partial,
        partial.with_name(partial.name + ".wal"),
        sidecar,
        staged,
        destination.with_name(f".{stem}.lock"),
    ]
    folder = destination.parent.relative_to(root).as_posix()
    rules = (
        f"`{folder}/{stem}.duckdb*`, `{folder}/{stem}{SIDECAR_SUFFIX}` and "
        f"`{folder}/.{stem}.*`"
    )
    for probe in probes:
        if run("check-ignore", "-q", "--no-index", str(probe)).returncode != 0:
            raise writer.MirrorRequestError(
                f"{probe.relative_to(root).as_posix()}, a file dex mirror writes "
                f"for {rel}, is not ignored by git, so it could be committed with "
                f"the data in it. Add ignore rules for {rules}, or keep the default "
                "under .dex/mirror/ with its own .gitignore of '*'"
            )
    for tracked in (destination, sidecar):
        if run("ls-files", "--error-unmatch", str(tracked)).returncode == 0:
            raise writer.MirrorRequestError(
                f"{tracked.relative_to(root).as_posix()} is tracked by git, so a "
                "refresh would put copied data into a tracked file whatever the "
                "ignore rules say. Untrack it (git rm --cached) and run again"
            )
    return True


def _staged_sidecar(destination: Path) -> Path:
    """Where the ownership record is staged before its rename: one name per
    run, generated before the git check so the file checked is the file
    written."""

    sidecar = _sidecar(destination)
    return sidecar.with_name(f".{sidecar.name}.{uuid.uuid4().hex[:8]}")


def _write_sidecar(
    destination: Path, record: dict[str, Any], staged: Path | None = None
) -> None:
    """Write the ownership record atomically, never through a symlink."""

    sidecar = _sidecar(destination)
    if sidecar.is_symlink():
        raise writer.MirrorGuardError(
            f"{sidecar.name} is a symlink; dex mirror writes its ownership record "
            "only as a regular file of its own"
        )
    staged = staged or _staged_sidecar(destination)
    if staged.is_symlink():
        raise writer.MirrorGuardError(
            f"{staged.name} is a symlink; dex mirror stages its ownership record "
            "only as a regular file of its own"
        )
    try:
        staged.write_text(json.dumps(record, indent=2) + "\n", encoding="utf-8")
        staged.replace(sidecar)
    finally:
        staged.unlink(missing_ok=True)


def _locked(exc: Exception) -> bool:
    from ..transform.refactor_compare import dev_target_locked

    return dev_target_locked(str(exc))


def _ownership(
    destination: Path, target: Any, rel: str
) -> tuple[str | None, str | None, int]:
    """The existing mirror's id and refresh time, and the dev relations a
    refresh drops, or a refusal. ``(None, None, 0)`` where nothing is there."""

    if _sidecar(destination).is_symlink():
        raise writer.MirrorGuardError(
            f"{_sidecar(destination).name} is a symlink; dex mirror writes its "
            "ownership record only as a regular file of its own"
        )
    sidecar = _read_sidecar(_sidecar(destination))
    if destination.is_symlink() or (destination.exists() and not destination.is_file()):
        raise writer.MirrorGuardError(
            f"{rel} is not a regular file; dex mirror writes only a file it created"
        )
    if not destination.exists():
        return None, None, 0
    try:
        manifest, dev_count = writer.inspect(destination)
    except writer.MirrorDependencyError:
        raise
    except Exception as exc:
        if _locked(exc):
            raise writer.MirrorGuardError(
                f"{rel} is held open by another process (a dbt build, or another "
                "dex command); close it and run dex mirror again"
            ) from None
        raise writer.MirrorGuardError(
            f"{rel} exists and is not a mirror dex created; dex mirror never "
            "replaces a file it does not own. Move it, or set motherduck.mirror.path"
        ) from None
    if (
        manifest is None
        or not sidecar
        or sidecar.get("mirror_id") != manifest.get("mirror_id")
        or manifest.get("source_database") != target.database
    ):
        raise writer.MirrorGuardError(
            f"{rel} exists and is not a mirror dex created (its manifest and "
            f"{_sidecar(destination).name} do not name the same mirror of "
            f"{target.database}); dex mirror never replaces a file it does not own"
        )
    return str(manifest["mirror_id"]), manifest.get("refreshed_at"), dev_count


def _narrowed(target: Any, scopes: list[str] | None) -> list[str]:
    from ..connect import ScopeError, motherduck_scopes

    narrowed = motherduck_scopes(target, scopes)
    if not narrowed:
        return list(target.schemas)
    allowed = {s.lower() for s in target.schemas}
    outside = [s for s in narrowed if allowed and s.lower() not in allowed]
    if outside:
        raise ScopeError(
            f"scope {', '.join(repr(s) for s in outside)} is outside the committed "
            f"allowlist (motherduck.schemas: {', '.join(target.schemas)}); --scope "
            "narrows the configured scope, it never widens it"
        )
    return narrowed


def _billed(seconds: float, instance: str) -> float:
    """What one copy statement bills, from its measured wall time."""

    return pricing.billed(seconds, instance)


def _tail_seconds(target: Any) -> float:
    """What a wall-clock instance bills after the statements at the least: its
    cooldown. Held out of every copy's cap. Pulse has none."""

    return pricing.tail_seconds(target.instance, target.cooldown_seconds)


def _bill_tail(gate: Any, target: Any, spent: float) -> None:
    """Settle what a wall-clock instance bills beyond the statements: the
    cooldown tail after the last one, and the top-up to the one-minute
    minimum. Stated as ledger lines of their own, as the estimate states them,
    on success and on failure alike. A pulse instance bills neither."""

    pricing.bill_tail(gate, target.instance, target.cooldown_seconds, spent)


def _pii_columns(engine: Any, identifiers: set[str]) -> list[dict[str, str]]:
    try:
        cache = engine.store.load_cache()
    except Exception:
        return []
    if cache is None:
        return []
    wanted = {identifier.lower() for identifier in identifiers}
    flagged: list[dict[str, str]] = []
    for dataset in cache.datasets:
        if dataset.identifier.lower() not in wanted:
            continue
        for column in dataset.columns:
            if column.pii is not None:
                category = column.pii.category
                flagged.append(
                    {
                        "column": f"{dataset.identifier}.{column.name}",
                        "category": str(getattr(category, "value", category)),
                    }
                )
    return sorted(flagged, key=lambda entry: entry["column"])


def _next_steps(
    target: Any, connector: str, has_snapshot: bool
) -> list[dict[str, str]]:
    steps: list[dict[str, str]] = []
    if connector != "duckdb":
        steps.append(
            {
                "command": (
                    "dex config set connector duckdb duckdb.path "
                    f"{target.mirror_relative} --confirm"
                ),
                "shows": "every command then reads the mirror, locally and free; "
                "dex mirror still refreshes it",
            }
        )
    steps.append(
        {
            "command": "dex transform build --target dev",
            "shows": f"dbt builds into {target.dev} inside the mirror, never on "
            "MotherDuck; a refresh drops what it built, so rebuild after one",
        }
    )
    if has_snapshot:
        steps.append(
            {
                "command": "dex maintain check",
                "shows": "what changed in the source since the last snapshot, read "
                "from the refreshed mirror",
            }
        )
    return steps


def _require_workspace_database(connection: Any, database: str) -> None:
    """Fail unless the workspace exposes a database by the configured name.

    A share attached to the workspace under an alias is exposed by that
    alias, so a config naming a share alias resolves only through the
    workspace attach.
    """

    names = {
        str(row[0])
        for row in connection.execute(
            "SELECT database_name FROM duckdb_databases()"
        ).fetchall()
    }
    if database not in names:
        raise writer.MirrorRequestError(
            f"could not attach MotherDuck database '{database}' read-only: "
            f"'{database}' is not an owned database and no share is attached "
            "to the workspace under that alias"
        )


def _attach_source(connection: Any, target: str, database: str) -> str:
    """Attach the source read-only, and return the catalog its tables live under.

    A target that attaches (a path, or ``md:<db>`` for an owned database) is
    attached under :data:`writer.SOURCE_ALIAS`. A target that does not is one
    that names a share attached to the workspace under an alias: the
    workspace is attached instead, and the database is read under the name
    the workspace gives it.
    """

    try:
        writer.attach_source(connection, target)
    except Exception:
        if not target.startswith("md:"):
            raise writer.MirrorRequestError(
                f"could not attach MotherDuck database '{database}' "
                "read-only; check that the token can read it (a share must "
                "first be attached to the workspace under an alias)"
            ) from None
        try:
            writer.attach_source(connection, "md:")
        except Exception:
            raise writer.MirrorRequestError(
                "could not attach the MotherDuck workspace 'md:' read-only; "
                "check that the token can read it (a share must first be "
                "attached to the workspace under an alias)"
            ) from None
        _require_workspace_database(connection, database)
        return database
    if target == "md:":
        # The workspace is attached, but its catalogs are named as the
        # workspace names them, not under SOURCE_ALIAS.
        _require_workspace_database(connection, database)
        return database
    return writer.SOURCE_ALIAS


def _copy_and_publish(
    engine: Any,
    target: Any,
    *,
    destination: Path,
    rel: str,
    schemas: list[str],
    explicit: bool,
    attach_target: str,
    mirror_id: str,
    partial: Path,
    staged: Path,
) -> tuple[Any, list[dict[str, Any]], str, _Pricing]:
    """Copy into a partial file under the budget, then publish: the sidecar
    first (so a published database always has its ownership record), then the
    database in one rename. Settles the gate on every exit, the instance's
    cooldown and minimum included once any billed work has started."""

    from ..command_args import billed_handshake, settled_spend
    from ..connect import new_cost_gate

    gate = new_cost_gate(
        "motherduck",
        engine.config,
        engine.store,
        budget=engine.budget,
        confirmed=engine.confirmed,
        command="mirror",
    )
    gate.estimate_quality = env.EstimateQuality.APPROXIMATE
    shim = _Pricing(gate, target)
    connection = writer.open_partial(
        partial, memory_limit=target.memory_limit, threads=target.threads
    )
    tables_out: list[dict[str, Any]] = []
    billed_started = False
    try:
        source_catalog = _attach_source(connection, attach_target, target.database)
        found = inventory(connection, target.database, schemas, source_catalog)
        missing = [s for s in schemas if s.lower() not in found.schemas_present]
        if explicit and missing:
            raise writer.MirrorRequestError(
                f"--scope {', '.join(missing)} names no schema of {target.database} "
                "this token can see; nothing was copied or replaced. Schemas found: "
                f"{', '.join(sorted(found.schemas_present.values())) or 'none'}"
            )
        estimate = price(
            found.tables,
            database=target.database,
            instance=target.instance,
            cooldown_seconds=target.cooldown_seconds,
        )
        billed_handshake("mirror", shim, estimate.total, per_table=dict(estimate.lines))

        local = writer.local_catalog(connection)
        writer.ensure_schemas(connection, local, [t.schema for t in found.tables])
        tail = _tail_seconds(target)
        ceiling = gate.effective_ceiling()
        lines = [
            estimate.lines.get(t.identifier(target.database), 0.0) for t in found.tables
        ]
        charged = 0.0
        billed = 0.0
        for index, table in enumerate(found.tables):
            identifier = table.identifier(target.database)
            line = lines[index]
            # The watchdog's cap is bounded by what the command booked, so a
            # copy slower than its line is given headroom, but only what the
            # ceiling can spare after every remaining table's line and the
            # instance's tail, so no later table is starved of its own.
            extra = line * (_COPY_HEADROOM - 1)
            if ceiling is not None:
                spare = ceiling - charged - sum(lines[index:]) - tail
                extra = max(0.0, min(extra, spare))
            if not (extra and gate.try_charge(line + extra)):
                gate.charge(line)
                extra = 0.0
            charged += line + extra
            cap: float | None = gate.statement_cap(unit="compute-second", reserve=tail)
            if cap is not None and ceiling is not None:
                # The gate hands servers whole seconds, rounded up; a client
                # watchdog can honour the fraction, so it never runs past what
                # the ceiling leaves after the tail.
                cap = min(cap, max(0.001, ceiling - billed - tail))
            statement, select = copy_statement(table, local, source_catalog)
            billed_started = True
            try:
                seconds = writer.copy_table(connection, statement, cap)
            except writer.MirrorInterruptedError as exc:
                ran = float(getattr(exc, "seconds", 0.0))
                gate.record_billed(ran, job_id=identifier, statement=select)
                _bill_tail(
                    gate, target, ran + sum(float(t["seconds"]) for t in tables_out)
                )
                billed_started = False
                raise BudgetExhaustedError(
                    f"copying {identifier} outran what this command booked "
                    f"after {len(tables_out)} of {len(found.tables)} tables and "
                    "was interrupted on the server; nothing was replaced. Raise "
                    "--budget (and budget.ceiling where it binds) and run dex "
                    "mirror again",
                    spend=settled_spend(shim),
                    cost=gate.cost(),
                ) from None
            except Exception as exc:
                ran = float(getattr(exc, "seconds", 0.0))
                gate.record_billed(ran, job_id=identifier, statement=select)
                tables_out.append({"identifier": identifier, "seconds": ran})
                raise writer.MirrorRequestError(
                    f"copying {identifier} failed ({type(exc).__name__}); nothing "
                    "was replaced"
                ) from None
            gate.record_billed(
                _billed(seconds, target.instance), job_id=identifier, statement=select
            )
            billed += _billed(seconds, target.instance)
            tables_out.append(
                {
                    "identifier": identifier,
                    "row_count": writer.copied_rows(
                        connection, local, table.schema, table.name
                    ),
                    "bytes": table.bytes,
                    "seconds": round(seconds, 3),
                }
            )

        _bill_tail(gate, target, sum(float(t["seconds"]) for t in tables_out))
        billed_started = False
        refreshed_at = _now()
        import duckdb

        writer.write_manifest(
            connection,
            {
                "mirror_id": mirror_id,
                "source_database": target.database,
                "schemas": json.dumps(sorted(found.schemas_found)),
                "tables": json.dumps([t["identifier"] for t in tables_out]),
                "row_count": sum(t["row_count"] or 0 for t in tables_out),
                "refreshed_at": refreshed_at,
                "duckdb_version": duckdb.__version__,
            },
        )
        writer.finish(connection)
        connection = None
        # A writer that opened the destination after the ownership check
        # (a dbt build) would lose what it builds to the swap: look again.
        if destination.exists():
            try:
                writer.inspect(destination)
            except Exception as exc:
                if _locked(exc):
                    raise writer.MirrorGuardError(
                        f"{rel} was opened by another process during the copy; "
                        "nothing was replaced. Run dex mirror again once it closes"
                    ) from None
                raise
        record = {
            "mirror_id": mirror_id,
            "database": target.database,
            "path": rel,
            "schemas": sorted(found.schemas_found),
            "refreshed_at": refreshed_at,
        }
        # On creation the ownership record goes first, so a published database
        # always has one and a failed write leaves a retry that works. On a
        # refresh the record already names this mirror, and it is rewritten only
        # once the new copy is in place, so its refreshed_at never describes a
        # copy that was not installed.
        first = not destination.exists()
        if first:
            _write_sidecar(destination, record, staged)
        writer.swap(partial, destination)
        if not first:
            _write_sidecar(destination, record, staged)
    except BaseException:
        # Every step here is best effort and independent, so a cleanup that
        # fails (a partial file the OS will not delete) can neither skip the
        # settlement nor replace the error that brought us here.
        if connection is not None:
            with contextlib.suppress(Exception):
                connection.close()
        with contextlib.suppress(Exception):
            writer.discard(partial)
        if billed_started:
            with contextlib.suppress(Exception):
                _bill_tail(gate, target, sum(float(t["seconds"]) for t in tables_out))
        with contextlib.suppress(Exception):
            gate.settle()
            # The engine has no adapter gate to read this from, so the error
            # envelope would otherwise report no spend for work that billed.
            engine._last_spend = gate.spend_summary()
        raise
    return found, tables_out, refreshed_at, shim


def run_mirror(
    engine: Any,
    *,
    attach_target: str | None = None,
    environ: Mapping[str, str] | None = None,
) -> MirrorResult:
    """Create or refresh the mirror. ``attach_target`` replaces ``md:<db>`` (a
    test attaches a local file read-only in its place); ``environ`` replaces
    the process environment for the token check."""

    from ..command_args import stamp_spend
    from ..connect import require_motherduck_token

    root = _resolve_root(engine)
    target = _target(engine, root)
    connector = engine.connector or engine.config.connector
    destination = _destination(root, target)
    rel = destination.relative_to(root).as_posix()
    schemas = _narrowed(target, engine.scopes)

    if attach_target is None:
        require_motherduck_token(environ)
        attach_target = f"md:{target.database}"

    created_ignore = _prepare_directory(root, destination)
    partial = writer.partial_path(destination)
    staged = _staged_sidecar(destination)
    git_checked = _require_ignored(root, destination, rel, partial, staged)
    with writer.exclusive(destination):
        mirror_id, previous, dev_count = _ownership(destination, target, rel)
        mode = "refreshed" if mirror_id else "created"
        mirror_id = mirror_id or uuid.uuid4().hex
        published = _copy_and_publish(
            engine,
            target,
            destination=destination,
            rel=rel,
            schemas=schemas,
            explicit=bool(engine.scopes),
            attach_target=attach_target,
            mirror_id=mirror_id,
            partial=partial,
            staged=staged,
        )
    found, tables_out, refreshed_at, shim = published
    missing = [s for s in schemas if s.lower() not in found.schemas_present]
    empty = [
        s
        for s in schemas
        if s.lower() in found.schemas_present
        and s.lower() not in {f.lower() for f in found.schemas_found}
    ]

    identifiers = {t["identifier"] for t in tables_out}
    pii = _pii_columns(engine, identifiers)
    warnings: list[str] = []
    notes: list[str] = [
        "the source is MotherDuck's read-scaling replica where the token is a "
        "read-scaling one, which can lag the primary by tens of seconds; "
        "refreshed_at is when the copy ran, not a promise it matches the primary"
    ]
    if pii:
        warnings.append(
            f"{len(pii)} column(s) the .dex/ map flags as personal data were copied "
            "as they are into the local mirror (data.pii_columns); "
            + (
                "git ignores the file"
                if git_checked
                else "git was not found, so whether it ignores the file was not "
                "checked: keep it out of version control"
            )
            + ", and no value entered this envelope"
        )
    if missing:
        warnings.append(
            f"schema(s) {', '.join(missing)} in the allowlist are not in "
            f"{target.database} as this token sees it"
        )
    if empty:
        notes.append(
            f"schema(s) {', '.join(empty)} exist in {target.database} and hold no "
            "table to copy"
        )
    if dev_count:
        warnings.append(
            f"the refresh dropped {dev_count} relation(s) the mirror had not "
            "copied (dbt's dev builds); rebuild them with "
            "dex transform build --target dev"
        )
    if created_ignore:
        folder = destination.parent.relative_to(root).as_posix()
        notes.append(f"wrote {folder}/.gitignore ('*'), so git never sees the copy")
    try:
        has_snapshot = engine.store.load_snapshot() is not None
    except Exception:
        has_snapshot = False
    result = MirrorResult(
        path=rel,
        database=target.database,
        schemas=sorted(found.schemas_found),
        mode=mode,
        mirror_id=mirror_id,
        refreshed_at=refreshed_at,
        previous_refreshed_at=previous,
        tables=tables_out,
        row_count=sum(t["row_count"] or 0 for t in tables_out),
        skipped=found.skipped,
        pii_columns=pii,
        dropped_dev_relations=dev_count,
        next_steps=_next_steps(target, connector, has_snapshot),
        warnings=warnings,
        notes=notes,
    )
    return stamp_spend(result, shim)


def cmd_mirror(args: argparse.Namespace, engine: Any) -> env.Envelope:
    return to_envelope(engine.mirror())
