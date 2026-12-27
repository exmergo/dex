"""The commit and the configuration a baseline was taken at (#2050).

Drift is a difference between a baseline and now. Two of its causes are not drift:
the project was at another revision, or the configuration read something else (a
narrower source allowlist, another database). A baseline therefore records both, and
every command that reads it compares them with the current ones.

**The revision** is the commit checked out, and whether that commit holds the project
the baseline fingerprinted. Only the files a baseline hashes count: an edited README or
an untracked database file says nothing about it. ``profiles.yml`` is left out although
the project layer hashes it, because it is often kept out of git on purpose. It is not
the commit that stored ``snapshot.json``, which ``maintain diagnose`` reads from the
history: committing a baseline always makes a later commit.

**The configuration** is a digest of the settings that decide what a drift command
reads and how it judges it, listed here one by one. A digest of the whole file would
change with a budget. It has two parts because ``maintain snapshot --project-only``
re-reads the project and carries the warehouse side forward: the part that describes
the carried side is carried with it.

Nothing here raises: what cannot be read is ``None`` with a reason.
"""

from __future__ import annotations

import hashlib
import json
import os
import subprocess
import unicodedata
from collections.abc import Callable, Iterable
from dataclasses import dataclass, field
from pathlib import Path, PurePosixPath
from typing import TYPE_CHECKING, Any, Literal

import yaml
from pydantic import BaseModel, Field

from ..dbt_project import (
    PROFILES_FILE,
    PROJECT_FILE,
    family_paths,
    scanned_paths,
)
from ..errors import DexError
from .commit_history import GIT_TIMEOUT_SECONDS, git_env

if TYPE_CHECKING:
    from ..adapters.project import TransformLayer
    from ..engine import DexEngine

#: The version of the lists below. Raise it when a setting is added to or removed from
#: them: a digest taken under another version is then ``unchecked`` rather than read as
#: a changed configuration.
CONFIGURATION_VERSION = 1

#: The most uncommitted files a baseline names; the count covers the rest.
MAX_FILES = 25

RevisionReason = Literal[
    "not_recorded",
    "no_repo_root",
    "not_a_repository",
    "no_commit",
    "git_unavailable",
    "no_project",
    "project_files_not_read",
    "project_files_unreadable",
    "several_repositories",
    "commit_changed",
    "partly_advanced",
]
Status = Literal["same", "different", "not_recorded", "unchecked"]

#: The settings of each connector's target that decide what is read: which database,
#: and which part of it. A named connection or profile counts, since it can choose
#: another account.
TARGET_SETTINGS: dict[str, tuple[str, ...]] = {
    "duckdb": ("path",),
    "bigquery": ("project", "location", "datasets"),
    "snowflake": ("account", "connection_name", "databases"),
    "databricks": ("profile", "host", "catalogs"),
    "postgres": ("service", "host", "port", "dbname", "schemas"),
    "redshift": (
        "workgroup",
        "cluster_identifier",
        "aws_profile",
        "region",
        "host",
        "port",
        "dbname",
        "schemas",
    ),
    "clickhouse": ("host", "port", "database", "databases"),
    "trino": ("host", "port", "catalogs"),
    "motherduck": ("database", "schemas", "mirror", "read_from"),
}

#: The settings of each native semantic layer that name its files.
SEMANTIC_SETTINGS: dict[str, tuple[str, ...]] = {
    "ossie": ("files",),
    "slayer": ("base_dir", "models"),
    "cube": ("files", "data_source"),
    "databricks": ("files",),
    "snowflake": ("files",),
}

#: The ``orchestration`` settings the schedule is derived from and its history read
#: with. ``instance.token_env`` names a credential and is left out.
#: ``dagster_credit_price_usd`` only prices the estimate and does not affect checks.
ORCHESTRATION_SETTINGS: tuple[str, ...] = (
    "vendor",
    "path",
    "default_schedule",
    "deadline_lead",
    "lag_margin",
    "scheduled_checks_cron",
    "observation",
    "source_keys",
)


class Revision(BaseModel):
    """The commit checked out, and what of the project it does not hold."""

    commit: str | None = None
    #: ``None`` where it could not be read.
    uncommitted_changes: bool | None = None
    uncommitted_file_count: int | None = None
    #: Up to :data:`MAX_FILES` paths, from the repository root Dex runs at.
    uncommitted_files: list[str] = Field(default_factory=list)
    #: Why a field above is ``None``.
    reason: RevisionReason | None = None

    def partly_advanced(self) -> Revision:
        """This revision once some project files were fingerprinted again and the rest
        carried forward (#2049): no one commit is known to hold them all."""

        if self.commit is None:
            return self
        return Revision(commit=self.commit, reason="partly_advanced")


class ConfigurationStamp(BaseModel):
    """A digest of the configuration in force, in the two parts it is made of."""

    version: int = CONFIGURATION_VERSION
    #: Over both parts; ``None`` where the warehouse part is not known.
    digest: str | None = None
    #: ``None`` where a carried-forward warehouse side came from a baseline that did
    #: not record it.
    warehouse: str | None = None
    project: str | None = None

    @classmethod
    def of(cls, warehouse: str | None, project: str) -> ConfigurationStamp:
        return cls(
            warehouse=warehouse,
            project=project,
            digest=_digest([CONFIGURATION_VERSION, warehouse, project])
            if warehouse is not None
            else None,
        )

    def carrying(self, previous: ConfigurationStamp | None) -> ConfigurationStamp:
        """This stamp with the warehouse part of the baseline it carries forward."""

        carried = (
            previous.warehouse
            if previous is not None and previous.version == self.version
            else None
        )
        return ConfigurationStamp.of(carried, self.project or "")


def revision_data(revision: Revision | None) -> dict[str, Any]:
    """The revision as every payload reports it."""

    return (revision or Revision(reason="not_recorded")).model_dump(mode="json")


def configuration_data(stamp: ConfigurationStamp | None) -> dict[str, Any]:
    """The configuration as every payload reports it."""

    if stamp is None:
        return {"digest": None, "reason": "not_recorded"}
    return {
        "digest": stamp.digest,
        "reason": None if stamp.digest else "carried_part_not_recorded",
    }


def compare_revision(taken: Revision | None, current: Revision) -> dict[str, Any]:
    """The baseline's revision held to the current one.

    ``same`` only where one commit holds both projects: two trees over the same commit
    with uncommitted files can differ, so that is ``unchecked``."""

    status: Status
    why: str | None = None
    if taken is None:
        status = "not_recorded"
    elif taken.commit is None:
        status, why = "unchecked", taken.reason
    elif current.commit is None:
        status, why = "unchecked", current.reason
    elif taken.commit != current.commit:
        status = "different"
    elif taken.uncommitted_changes or current.uncommitted_changes:
        status, why = "unchecked", "uncommitted_changes"
    elif taken.uncommitted_changes is None or current.uncommitted_changes is None:
        status, why = "unchecked", taken.reason or current.reason
    else:
        status = "same"
    return {
        **revision_data(taken),
        "status": status,
        "status_reason": why,
        "current": revision_data(current),
    }


def compare_configuration(
    taken: ConfigurationStamp | None, current: ConfigurationStamp
) -> dict[str, Any]:
    """The baseline's configuration held to the current one, naming the parts that
    differ."""

    status: Status
    why: str | None = None
    differs: list[str] = []
    if taken is None:
        status = "not_recorded"
    elif taken.version != current.version:
        status, why = "unchecked", "other_digest_version"
    else:
        differs = [
            part
            for part in ("warehouse", "project")
            if getattr(taken, part) is not None
            and getattr(taken, part) != getattr(current, part)
        ]
        if differs:
            status = "different"
        elif taken.warehouse is None:
            status, why = "unchecked", "carried_part_not_recorded"
        else:
            status = "same"
    return {
        **configuration_data(taken),
        "status": status,
        "status_reason": why,
        "differs": differs,
        "current": configuration_data(current),
    }


def configuration_warnings(compared: dict[str, Any]) -> list[str]:
    """What a changed configuration does to the findings beside it."""

    differs = compared["differs"]
    if not differs:
        return []
    effects = {
        "warehouse": "the connection target, the source allowlist or "
        "`maintain.grain_min_rows` changed, so relations can read as added or dropped "
        "that nobody changed",
        "project": "the project, semantic or orchestration settings changed, so "
        "definitions can read as added, removed or changed that nobody edited",
    }
    return [
        "this baseline was taken under another configuration: "
        + "; ".join(effects[part] for part in differs)
        + ". If the current configuration is the intended one, re-run `maintain "
        "snapshot` once the state is known-good"
    ]


# --- the configuration ---------------------------------------------------------


def configuration_stamp(engine: DexEngine) -> ConfigurationStamp:
    """The configuration this engine's drift commands run under."""

    return ConfigurationStamp.of(
        _digest(_warehouse_settings(engine)), _digest(_project_settings(engine))
    )


def _digest(payload: Any) -> str:
    text = json.dumps(payload, sort_keys=True, separators=(",", ":"), default=str)
    return "sha256:" + hashlib.sha256(text.encode("utf-8")).hexdigest()


def _canonical(value: Any) -> Any:
    """Lists as sorted sets: every list covered is an allowlist or a set of files, where
    neither order nor a repeat changes what is read."""

    if isinstance(value, BaseModel):
        return value.model_dump(mode="json")
    if isinstance(value, list):
        return sorted({str(item) for item in value})
    return value


def _warehouse_settings(engine: DexEngine) -> dict[str, Any]:
    from ..connect import _SCOPE_FIELDS

    config = engine.config
    connector = engine.connector or config.connector
    target = getattr(config, connector, None)
    settings: dict[str, Any] = {
        name: _canonical(getattr(target, name, None))
        for name in TARGET_SETTINGS.get(connector, ())
    }
    # What a flag put in force for this command, in place of the committed setting.
    narrowed = engine.datasets or engine.scopes
    if narrowed and connector in _SCOPE_FIELDS:
        settings[_SCOPE_FIELDS[connector]] = _canonical(list(narrowed))
    if connector == "bigquery" and engine.project:
        settings["project"] = engine.project
    if connector == "duckdb":
        settings["path"] = _database_path(engine, settings.get("path"))
    host = settings.get("host")
    if isinstance(host, str):
        settings["host"] = host.rpartition("@")[2]  # never a userinfo part
    if engine.mirror_of is not None:
        # Served from the local mirror: the file's path says nothing of the MotherDuck
        # allowlist that decided what was copied into it.
        settings["mirror_of"] = {
            name: _canonical(getattr(config.motherduck, name, None))
            for name in TARGET_SETTINGS["motherduck"]
        }
    return {
        "connector": connector,
        "target": settings,
        "maintain.grain_min_rows": config.maintain.grain_min_rows,
    }


def _database_path(engine: DexEngine, committed: str | None) -> str | None:
    """The DuckDB file, from the repository root where it is inside it, so two
    checkouts of one repository agree."""

    root = Path(engine.repo_root or ".").resolve()
    if engine.path:
        path = Path(engine.path)  # typed in a shell, so relative to its cwd
    elif committed:
        path = root / committed
    else:
        return None
    path = path.resolve()
    return path.relative_to(root).as_posix() if path.is_relative_to(root) else str(path)


def _project_settings(engine: DexEngine) -> dict[str, Any]:
    config = engine.config
    held = engine._project_format
    vendor = _semantic_vendor(engine)
    section = getattr(config.semantic, vendor, None)
    orchestration = config.orchestration
    return {
        "project.format": getattr(held, "name", type(held).__name__)
        if held is not None
        else engine._project_name,
        "project.options": dict(engine._project_options),
        "dbt_project_dir": config.dbt_project_dir,
        "semantic.vendor": vendor,
        "semantic": {
            name: _canonical(getattr(section, name, None))
            for name in SEMANTIC_SETTINGS.get(vendor, ())
        },
        "orchestration": {
            **{
                name: _canonical(getattr(orchestration, name))
                for name in ORCHESTRATION_SETTINGS
            },
            "instance.url": orchestration.instance.url,
        }
        if orchestration.enabled
        else None,
    }


def _semantic_vendor(engine: DexEngine) -> str:
    return (getattr(engine.config.semantic, "vendor", None) or "dbt").lower()


# --- the revision --------------------------------------------------------------


@dataclass
class _Surface:
    """The files of one kind a baseline hashes, under one folder."""

    root: Path
    #: The folders and files ``git`` is asked about, from ``root``.
    pathspecs: list[str]
    #: What is on disk now, from ``root``.
    present: set[str]
    #: Whether a path ``git`` lists is one a baseline would hash, which is how a
    #: deleted file is told from one that never counted.
    counts: Callable[[str], bool] = field(repr=False)


def read_revision(
    engine: DexEngine,
    transform: TransformLayer | None = None,
    *,
    since: Revision | None = None,
) -> Revision:
    """The commit checked out where the project is, and the project files it does not
    hold as they are now.

    ``transform`` is the project layer the command already read. A dbt project's files
    are listed from its folders, so it is not needed; another format's are the ones its
    layer names, and a command that reads no layer (``volume``, ``grain``) does not load
    one for this: ``project_files_not_read``.

    ``since`` is the revision read before the project was fingerprinted. Where another
    commit was checked out in between, neither is known to hold what was read."""

    if engine.repo_root is None:
        return Revision(reason="no_repo_root")
    root = Path(engine.repo_root).resolve()
    try:
        surfaces = [
            s
            for s in (
                _project_files(engine, root, transform),
                _configured_files(engine, root),
            )
            if s
        ]
    except OSError:
        return Revision(reason="project_files_unreadable")
    base = surfaces[0].root if surfaces else root
    if not any((folder / ".git").exists() for folder in (base, *base.parents)):
        return Revision(reason="not_a_repository")
    head = _git(base, "rev-parse", "--verify", "--quiet", "HEAD^{commit}")
    if head is None or head.returncode not in (0, 1):
        return Revision(reason="git_unavailable")
    commit = head.stdout.strip() or None
    if since is not None and since.commit != commit:
        return Revision(reason="commit_changed")
    revision = Revision(commit=commit, reason=None if commit else "no_commit")
    if not _is_dbt(engine) and transform is None:
        revision.reason = revision.reason or "project_files_not_read"
        return revision
    if not surfaces:
        revision.reason = revision.reason or "no_project"
        return revision
    tops = [_top(surface.root) for surface in surfaces]
    if None in tops:
        revision.reason = revision.reason or "git_unavailable"
        return revision
    if len(set(tops)) > 1:
        # A project in a submodule, say: its commit does not hold the other files.
        revision.reason = "several_repositories"
        return revision
    found: set[str] = set()
    for surface, top in zip(surfaces, tops, strict=True):
        uncommitted = _uncommitted(surface, top or root, commit)
        if uncommitted is None:
            revision.reason = revision.reason or "git_unavailable"
            return revision
        found |= {_shown(surface.root / path, root) for path in uncommitted}
    revision.uncommitted_changes = bool(found)
    revision.uncommitted_file_count = len(found)
    revision.uncommitted_files = sorted(found)[:MAX_FILES]
    return revision


def _top(folder: Path) -> Path | None:
    """The working tree ``folder`` is in."""

    done = _git(folder, "rev-parse", "--show-toplevel")
    if done is None or done.returncode != 0:
        return None
    return Path(done.stdout.rstrip("\n")).resolve()


def _uncommitted(surface: _Surface, top: Path, commit: str | None) -> set[str] | None:
    """The surface's files ``commit`` does not hold as they are, or ``None`` where
    ``git`` could not say. An ignored file on disk is untracked, so it counts."""

    if commit is None:
        return surface.present
    tracked = _listed(surface.root, "ls-files", "-z", "--", *surface.pathspecs)
    changed = _listed(
        surface.root,
        "diff",
        "--numstat",
        "-z",
        "--no-renames",
        "--no-ext-diff",
        "--ignore-submodules=all",
        "--no-relative",
        "HEAD",
        "--",
        *surface.pathspecs,
    )
    if tracked is None or changed is None:
        return None
    # Named from the top of the working tree, since `--relative` leaves out a configured
    # folder beside the project (`macro-paths: ["../macros"]`).
    # Counts rather than names only: with the index left as it is, a file whose time
    # moved and whose content did not is still listed by name, and has no counts.
    changed = {_shown(top / row.split("\t", 2)[2], surface.root) for row in changed}
    return (surface.present - tracked) | {p for p in changed if surface.counts(p)}


def _is_dbt(engine: DexEngine) -> bool:
    held = engine._project_format
    named = getattr(held, "name", None) if held is not None else engine._project_name
    return named == "dbt"


def _project_files(
    engine: DexEngine, root: Path, transform: TransformLayer | None
) -> _Surface | None:
    """The transformation project's files, without loading it."""

    if not _is_dbt(engine):
        if transform is None or not transform.files:
            return None
        files = {_plain(path) for path in transform.files}
        return _Surface(root, sorted(files), files, files.__contains__)
    try:
        pinned = getattr(engine._project_format, "project_dir", None)
        project_dir = Path(pinned).resolve() if pinned else engine.project_dir()
        raw = yaml.safe_load((project_dir / PROJECT_FILE).read_text(encoding="utf-8"))
        scan = scanned_paths(family_paths(raw))
    except (DexError, OSError, ValueError, yaml.YAMLError, AttributeError, TypeError):
        return None
    root_files = {PROJECT_FILE, "packages.yml", "dependencies.yml"}
    folders = {PurePosixPath(folder): suffixes for folder, suffixes in scan.items()}

    def counts(path: str) -> bool:
        held = PurePosixPath(path)
        return path in root_files or (
            path != PROFILES_FILE
            and any(
                held.suffix in suffixes and held.is_relative_to(folder)
                for folder, suffixes in folders.items()
            )
        )

    present = {name for name in root_files if (project_dir / name).is_file()}
    for folder, suffixes in scan.items():
        present |= {
            _plain(path.relative_to(project_dir).as_posix())
            for path in (project_dir / folder).rglob("*")
            if path.suffix in suffixes and path.is_file()
        }
    present.discard(PROFILES_FILE)
    return _Surface(project_dir, sorted({*root_files, *scan}), present, counts)


def _configured_files(engine: DexEngine, root: Path) -> _Surface | None:
    """The files the configuration names from the repository root: a native semantic
    layer's, and the orchestration project's schedule and definitions."""

    from ..orchestration_schedule import SCHEDULE_FILE
    from .snapshot import orchestration_layer

    vendor = _semantic_vendor(engine)
    section = getattr(engine.config.semantic, vendor, None)
    base = getattr(section, "base_dir", None)
    listed = getattr(section, "models" if vendor == "slayer" else "files", None) or []
    named = {
        _plain((PurePosixPath(base) / name if base else PurePosixPath(name)).as_posix())
        for name in (listed if vendor in SEMANTIC_SETTINGS else [])
    }
    present = {name for name in named if (root / name).is_file()}
    pathspecs = set(named)
    layer = orchestration_layer(engine.config, root)
    folder = None
    if layer is not None:
        folder = PurePosixPath(engine.config.orchestration.path)
        pathspecs.add(folder.as_posix())
        present |= {_plain(p) for p in (*layer.definitions, *layer.definitions_unread)}
        if (root / layer.schedule).is_file():
            present.add(_plain(layer.schedule))
    if not pathspecs:
        return None

    def counts(path: str) -> bool:
        held = PurePosixPath(path)
        return path in named or (
            folder is not None
            and held.is_relative_to(folder)
            and (held.name == "defs.yaml" or held == folder / SCHEDULE_FILE)
        )

    return _Surface(root, sorted(pathspecs), present, counts)


def _plain(path: str) -> str:
    # macOS can hand back a name decomposed where git holds it composed.
    return unicodedata.normalize("NFC", path)


def _shown(path: Path, root: Path) -> str:
    shown = Path(os.path.relpath(path, root)).as_posix()
    # A name that is not UTF-8 could not be written to the baseline.
    return shown.encode("utf-8", "replace").decode("utf-8")


def _listed(root: Path, *args: str) -> set[str] | None:
    done = _git(root, *args)
    if done is None or done.returncode != 0:
        return None
    return {_plain(name) for name in _names(done.stdout)}


def _names(output: str) -> Iterable[str]:
    return (name for name in output.split("\0") if name)


def _git(root: Path, *args: str) -> subprocess.CompletedProcess[str] | None:
    """One read-only ``git`` call, as :class:`~.commit_history.GitHistory` runs them."""

    try:
        return subprocess.run(  # noqa: S603
            [  # noqa: S607
                "git",
                "-C",
                str(root),
                "--literal-pathspecs",
                "-c",
                "core.fsmonitor=false",
                # `git diff` rewrites the index over a stale time, even with optional
                # locks off.
                "-c",
                "diff.autoRefreshIndex=false",
                *args,
            ],
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="surrogateescape",
            timeout=GIT_TIMEOUT_SECONDS,
            check=False,
            env=git_env(),
        )
    except (OSError, subprocess.SubprocessError, ValueError):
        return None


__all__ = [
    "CONFIGURATION_VERSION",
    "ConfigurationStamp",
    "Revision",
    "compare_configuration",
    "compare_revision",
    "configuration_stamp",
    "read_revision",
]
