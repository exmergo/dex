"""Where Dex's dbt runs write artifacts, and where readers look (#862, #1014).

Dex's dbt runtime and a separately pinned project or CI runtime can share a
``target/`` directory. Incompatible dbt versions have left
``target/run/<project>/snapshots/<name>.sql`` as a directory that a later
version then opens as a file (``IsADirectoryError``).

The policy is one setting, ``transform.artifacts``:

``isolated`` (the default)
    Every dbt invocation Dex owns on the real project (the build, the compile
    that prices it, the ``dbt ls`` that selects seeds, the settlement read after
    a failed run) writes to :func:`isolated_artifact_dir`,
    ``<target-path>/dex/<runtime-key>``. The runtime key is the installed
    dbt-core version, so two Dex runs with the same runtime share partial-parse
    state while a different runtime never reads or writes them. The directory sits
    inside the project's own target path, so whatever ignores ``target/`` (git,
    ``dbt clean``, the shadow copies Dex validates in) ignores it too. The
    project's own ``target/`` is never written.

``shared``
    Dex writes the project's own target path, for a caller that needs the
    artifacts where its other tooling looks. Before writing,
    :func:`resolve_build_artifact_dir` refuses a directory another runtime left
    incompatible: a snapshot path that is a directory where dbt expects a file,
    or a manifest written by a different dbt minor version. The refusal names
    the recovery. Nothing is deleted.

Readers do not know which policy wrote last, and do not need to:
:func:`readable_artifact` returns the newest of the file in the project's
target path and the files in every per-runtime directory under it. Checking
every directory, not only the current runtime's, matters when the reader runs
without the dbt-core the build ran with (or with a different version): the
manifest the build wrote is still on disk, under the build runtime's key.
After a Dex build that is Dex's; after the user's own ``dbt parse`` it is
theirs.

:func:`shared_target_dir` resolves the project's target path the way dbt does:
``DBT_ENGINE_TARGET_PATH``, then ``DBT_TARGET_PATH``, then ``target-path`` in
``dbt_project.yml``, then ``target``. A reader that names an expected
invocation id refuses results from a different invocation. Missing artifacts
stay missing. Neither case is a successful completion.
"""

from __future__ import annotations

import contextlib
import contextvars
import dataclasses
import functools
import os
import re
from collections.abc import Iterator
from dataclasses import dataclass
from importlib import metadata
from pathlib import Path
from typing import Any, Literal

from ..errors import DexError

#: Relative path under ``target/`` where the file-vs-directory collision has been
#: observed across dbt versions (snapshot compiled SQL).
_SNAPSHOT_RUN_GLOB = "run/*/snapshots"


@dataclass(frozen=True)
class ArtifactProducer:
    """Who wrote the artifacts this evidence is about.

    Paths are relative project labels only. Absolute home directories and
    credential-bearing strings are refused rather than redacted in place, so a
    caller cannot accidentally publish them by formatting this object.
    """

    dbt_version: str | None
    adapter_version: str | None
    project: str | None
    target: str | None
    artifact_directory: str
    invocation_id: str | None

    def as_dict(self) -> dict[str, Any]:
        return {
            "dbt_version": self.dbt_version,
            "adapter_version": self.adapter_version,
            "project": self.project,
            "target": self.target,
            "artifact_directory": self.artifact_directory,
            "invocation_id": self.invocation_id,
        }


_UNSAFE_PATH = re.compile(r"(^|[/\\])(\.env|credentials|secrets)([/\\]|$)", re.I)


def artifact_directory_label(
    path: Path | str, *, project_root: Path | str
) -> tuple[str, str]:
    """Return a publishable artifact path label and the base it is relative to.

    ``project_root`` is the dbt project directory (the directory that holds
    ``dbt_project.yml``), not the repository root or the process working
    directory. When the path sits under that directory, the label is relative
    to it and the base is ``dbt_project``. When it does not, only the final
    path component is published (the full path is withheld) and the base is
    ``directory_name``. Refuse credential-like segments.
    """

    root = Path(project_root).resolve()
    raw = Path(path)
    try:
        rel = raw.resolve().relative_to(root)
        label = rel.as_posix() or "target"
        relative_to = "dbt_project"
    except ValueError:
        label = raw.name or "target"
        relative_to = "directory_name"
    if _UNSAFE_PATH.search(label) or label.startswith(".."):
        raise ValueError("artifact directory label is not publishable")
    return label, relative_to


def sanitize_artifact_directory(path: Path | str, *, project_root: Path | str) -> str:
    """Return a path label safe for public evidence.

    See :func:`artifact_directory_label` for how the label and its base are
    chosen. This wrapper returns only the label.
    """

    label, _relative_to = artifact_directory_label(path, project_root=project_root)
    return label


def artifact_producer(
    *,
    project_root: Path | str,
    target: str,
    artifact_directory: Path | str,
    metadata: dict[str, Any] | None = None,
    project_name: str | None = None,
    adapter_version: str | None = None,
) -> ArtifactProducer:
    """Build sanitized producer metadata from dbt run_results metadata + context."""

    meta = metadata or {}
    return ArtifactProducer(
        dbt_version=(str(meta["dbt_version"]) if meta.get("dbt_version") else None),
        adapter_version=(
            str(adapter_version)
            if adapter_version
            else (str(meta["adapter_version"]) if meta.get("adapter_version") else None)
        ),
        project=project_name,
        target=target,
        artifact_directory=sanitize_artifact_directory(
            artifact_directory, project_root=project_root
        ),
        invocation_id=(
            str(meta["invocation_id"]) if meta.get("invocation_id") else None
        ),
    )


@dataclass(frozen=True)
class CollisionFinding:
    """A path that one runtime left as a directory and another expects as a file."""

    path: str
    kind: str  # "directory_where_file_expected"


def find_snapshot_path_collisions(artifact_dir: Path | str) -> list[CollisionFinding]:
    """Detect snapshot compiled-SQL paths that are directories instead of files.

    Models the dbt 1.12.6 (directory) then 1.10.11 (file) collision without
    running either runtime.
    """

    root = Path(artifact_dir)
    if not root.is_dir():
        return []
    found: list[CollisionFinding] = []
    for snapshots_dir in root.glob(f"{_SNAPSHOT_RUN_GLOB}"):
        if not snapshots_dir.is_dir():
            continue
        # A compiled snapshot named ``foo.sql`` that is actually a directory.
        found.extend(
            CollisionFinding(
                path=child.as_posix(),
                kind="directory_where_file_expected",
            )
            for child in snapshots_dir.iterdir()
            if child.name.endswith(".sql") and child.is_dir()
        )
    return found


#: The folder inside the project's target path that holds Dex's per-runtime
#: artifact directories.
DEX_ARTIFACT_FOLDER = "dex"


def runtime_artifact_dir(shared: Path | str, runtime_key: str) -> Path:
    """Per-runtime artifact directory inside ``shared`` (no deletion of siblings).

    ``<shared>/dex/<key>``: dbt writes ``run/``, ``compiled/`` and its JSON
    artifacts at the top of a target path, never under ``dex/``, so another
    runtime using ``shared`` cannot collide with it.
    """

    key = re.sub(r"[^A-Za-z0-9._-]+", "_", runtime_key.strip()) or "runtime"
    return Path(shared) / DEX_ARTIFACT_FOLDER / key


class ArtifactCollisionError(DexError, ValueError):
    """Shared artifact dir has a cross-runtime file/directory collision."""


def resolve_artifact_dir(
    shared: Path | str,
    runtime_key: str,
    *,
    isolate_on_collision: bool = True,
) -> Path:
    """Choose a writable artifact directory for this runtime.

    Same-runtime reuse of ``shared`` is fine when no collision is present.
    On collision, either return an isolated directory inside it (default) or
    refuse. Never recursively deletes caller-owned artifacts.
    """

    shared_path = Path(shared)
    collisions = find_snapshot_path_collisions(shared_path)
    if not collisions:
        shared_path.mkdir(parents=True, exist_ok=True)
        return shared_path
    if not isolate_on_collision:
        names = ", ".join(c.path for c in collisions[:5])
        raise ArtifactCollisionError(
            "incompatible artifacts in shared directory "
            f"(directory where file expected: {names}); "
            "use an isolated artifact directory per runtime"
        )
    isolated = runtime_artifact_dir(shared_path, runtime_key)
    isolated.mkdir(parents=True, exist_ok=True)
    return isolated


@dataclass(frozen=True)
class ArtifactPaths:
    """The artifact files dex reads back from one directory.

    ``directory`` is that directory. ``run_results`` and ``manifest`` are the
    paths inside it, whether or not the files exist yet.
    """

    directory: Path
    run_results: Path
    manifest: Path
    semantic_manifest: Path


def artifact_paths(artifact_dir: Path | str) -> ArtifactPaths:
    """Name the JSON artifacts Dex reads inside ``artifact_dir``."""

    directory = Path(artifact_dir)
    return ArtifactPaths(
        directory=directory,
        run_results=directory / "run_results.json",
        manifest=directory / "manifest.json",
        semantic_manifest=directory / "semantic_manifest.json",
    )


def prepare_artifact_dir(
    project_root: Path | str,
    runtime_key: str,
    *,
    shared_relative: str = "target",
    isolate_on_collision: bool = True,
) -> Path:
    """Resolve the artifact directory for ``runtime_key`` in this project.

    ``shared_relative`` is the caller-owned directory, ``target`` by default.
    The choice is :func:`resolve_artifact_dir`. A clean shared directory is
    reused. A collision isolates or refuses. Files already in the shared
    directory are left where they are.
    """

    return resolve_artifact_dir(
        Path(project_root) / shared_relative,
        runtime_key,
        isolate_on_collision=isolate_on_collision,
    )


def clear_run_results(artifact_dir: Path | str) -> None:
    """Unlink ``run_results.json`` in this directory and nothing else.

    A missing file is a no-op, so a first build and a directory that was never
    written both pass. The rest of the directory, including a previous
    runtime's collision, stays.
    """

    artifact_paths(artifact_dir).run_results.unlink(missing_ok=True)


class ForeignInvocationError(DexError, ValueError):
    """``run_results.json`` belongs to a different invocation than expected."""


def assert_same_invocation(expected_id: str | None, actual_id: str | None) -> None:
    """Raise when both invocation ids are present and they differ.

    A missing artifact has no id, and a reader that did not name one is not
    checking. Neither of those is a foreign invocation. Two different ids are,
    and a successful completion must not be returned from them.
    """

    if expected_id is None or actual_id is None or expected_id == actual_id:
        return
    raise ForeignInvocationError(
        f"run results belong to invocation '{actual_id}', not '{expected_id}'"
    )


# --- the artifact policy (#1014) ---------------------------------------------

ArtifactPolicy = Literal["isolated", "shared"]
ARTIFACT_POLICIES: tuple[str, ...] = ("isolated", "shared")
DEFAULT_ARTIFACT_POLICY: ArtifactPolicy = "isolated"


#: The runtime key when the installed dbt-core version cannot be read: the build
#: then runs a ``dbt`` found on ``PATH``, whose version Dex does not know.
UNKNOWN_RUNTIME_KEY = "dbt-unknown"


@functools.lru_cache(maxsize=1)
def dbt_runtime_key() -> str:
    """``dbt-<version>`` of the dbt-core Dex runs, or :data:`UNKNOWN_RUNTIME_KEY`.

    Read from the installed distribution's metadata, so nothing is imported and
    no subprocess is spawned. The build runs the ``dbt`` beside this interpreter
    (see ``build._dbt_executable``), which is this distribution. Without one it
    falls back to a ``dbt`` on ``PATH``, and the isolated policy still isolates
    it, under ``dbt-unknown`` rather than in the shared target path.
    """

    try:
        return f"dbt-{metadata.version('dbt-core')}"
    except metadata.PackageNotFoundError:
        return UNKNOWN_RUNTIME_KEY


def shared_target_dir(project_root: Path | str) -> Path:
    """The project's own target path, resolved the way dbt resolves it.

    ``DBT_ENGINE_TARGET_PATH`` wins (dbt 1.12's spelling, read before the old
    one), then ``DBT_TARGET_PATH``, then ``target-path`` in ``dbt_project.yml``,
    then ``target``. A relative path is relative to the project, which is made
    absolute first so a caller holding a relative project path gets a path it can
    open as given. A value carrying Jinja cannot be rendered here and falls back
    to ``target``; set ``DBT_TARGET_PATH`` to the rendered path to point Dex at it.
    """

    project = Path(project_root).absolute()
    configured = (
        os.environ.get("DBT_ENGINE_TARGET_PATH")
        or os.environ.get("DBT_TARGET_PATH")
        or _yml_target_path(project)
    )
    if not configured or "{{" in configured or "{%" in configured:
        configured = "target"
    path = Path(configured).expanduser()
    return path if path.is_absolute() else project / path


def _yml_target_path(project: Path) -> str | None:
    import yaml

    try:
        document = yaml.safe_load(
            (project / "dbt_project.yml").read_text(encoding="utf-8")
        )
    except (OSError, yaml.YAMLError):
        return None
    value = document.get("target-path") if isinstance(document, dict) else None
    return value.strip() if isinstance(value, str) and value.strip() else None


def isolated_artifact_dir(
    project_root: Path | str, runtime_key: str | None = None
) -> Path | None:
    """``<target-path>/dex/<runtime-key>``, or ``None`` with no dbt runtime."""

    key = runtime_key or dbt_runtime_key()
    if key is None:
        return None
    return runtime_artifact_dir(shared_target_dir(project_root), key)


class IncompatibleArtifactsError(ArtifactCollisionError):
    """The shared target path holds artifacts this runtime must not write over."""


def resolve_build_artifact_dir(
    project_root: Path | str,
    policy: str = DEFAULT_ARTIFACT_POLICY,
    *,
    runtime_key: str | None = None,
) -> Path:
    """The directory every Dex-owned dbt invocation on this project writes to.

    ``isolated``: :func:`isolated_artifact_dir`, created if missing. ``shared``:
    the project's target path, after refusing one that holds a cross-runtime
    collision or a manifest from a different dbt minor version. The refusal
    names both ways out and deletes nothing.
    """

    if policy not in ARTIFACT_POLICIES:
        raise ValueError(
            f"transform.artifacts must be one of {', '.join(ARTIFACT_POLICIES)}, "
            f"not '{policy}'"
        )
    key = runtime_key or dbt_runtime_key()
    shared = shared_target_dir(project_root)
    if policy == "isolated":
        isolated = runtime_artifact_dir(shared, key)
        isolated.mkdir(parents=True, exist_ok=True)
        return isolated
    collisions = find_snapshot_path_collisions(shared)
    found = _foreign_manifest_version(shared, key)
    if collisions or found:
        label = sanitize_artifact_directory(shared, project_root=project_root)
        why = (
            f"a snapshot path another dbt runtime left as a directory "
            f"({collisions[0].path.rsplit('/', 1)[-1]})"
            if collisions
            else f"a manifest written by dbt {found}"
        )
        raise IncompatibleArtifactsError(
            f"transform.artifacts is 'shared', and {label}/ holds {why}, which "
            f"this runtime ({key or 'dbt'}) cannot safely write over. Dex deletes "
            f"nothing there. Either run `dbt clean` with the runtime that wrote "
            "it, or unset transform.artifacts so Dex writes to its own "
            f"{label}/{DEX_ARTIFACT_FOLDER}/ directory"
        )
    shared.mkdir(parents=True, exist_ok=True)
    return shared


def _foreign_manifest_version(shared: Path, runtime_key: str | None) -> str | None:
    """The dbt version of a manifest in ``shared`` whose minor differs from ours."""

    import json

    # An unknown version cannot be compared, so it is no reason to refuse.
    if runtime_key is None or runtime_key == UNKNOWN_RUNTIME_KEY:
        return None
    try:
        document = json.loads((shared / "manifest.json").read_text(encoding="utf-8"))
        written = str(document["metadata"]["dbt_version"])
    except (OSError, ValueError, KeyError, TypeError):
        return None
    ours = runtime_key.removeprefix("dbt-")
    return None if _minor(written) == _minor(ours) else written


def _minor(version: str) -> tuple[str, ...]:
    return tuple(version.split(".")[:2])


@dataclass(frozen=True)
class PinnedArtifacts:
    """The one directory, and the one invocation, a command's readers answer for."""

    directory: Path
    invocation_id: str | None


_PINNED: contextvars.ContextVar[PinnedArtifacts | None] = contextvars.ContextVar(
    "dex_pinned_artifacts", default=None
)


@contextlib.contextmanager
def pinned_artifacts(
    directory: Path | str, invocation_id: str | None = None
) -> Iterator[PinnedArtifacts]:
    """Bind every reader in this block to ``directory``.

    A build knows where it wrote and which invocation it ran, so what it reads
    back (the pricing pass, the ``--verify`` sweep, the decisions it reports)
    reads exactly that directory instead of the newest one on disk, which
    another dbt process could have rewritten meanwhile. ``invocation_id`` lets a
    reader of ``run_results.json`` refuse results from any other invocation (see
    :func:`pinned_invocation_id`). Standalone readers, outside any such block,
    keep the newest-artifact choice.
    """

    token = _PINNED.set(PinnedArtifacts(Path(directory), invocation_id))
    try:
        yield _PINNED.get()  # type: ignore[misc]
    finally:
        _PINNED.reset(token)


def pinned_invocation_id() -> str | None:
    """The invocation a pinned block's run results must belong to, if any."""

    pinned = _PINNED.get()
    return pinned.invocation_id if pinned is not None else None


def pinned_directory() -> Path | None:
    """The directory a pinned block's readers answer for, if any."""

    pinned = _PINNED.get()
    return pinned.directory if pinned is not None else None


def readable_artifact_candidates(project_root: Path | str, name: str) -> list[Path]:
    """Every path :func:`readable_artifact` looks in for ``name``, in order.

    The project's own target path first, then every per-runtime directory
    already under ``<target-path>/dex/``, then the current runtime's
    directory when it is not among them yet, so a "missing" message can name
    it too. Inside :func:`pinned_artifacts` the only candidate is the pinned
    directory.
    """

    pinned = _PINNED.get()
    if pinned is not None:
        return [pinned.directory / name]
    shared = shared_target_dir(project_root)
    candidates = [shared / name]
    dex_dir = shared / DEX_ARTIFACT_FOLDER
    try:
        runtime_dirs = sorted(
            (child for child in dex_dir.iterdir() if child.is_dir()),
            key=lambda child: child.name,
        )
    except OSError:
        runtime_dirs = []
    candidates.extend(directory / name for directory in runtime_dirs)
    isolated_dir = isolated_artifact_dir(project_root)
    if isolated_dir is not None and isolated_dir / name not in candidates:
        candidates.append(isolated_dir / name)
    return candidates


def artifact_search_description(project_root: Path | str, name: str) -> str:
    """The candidate paths for ``name``, named for a "missing" message.

    Paths inside the project are named relative to it, the way the project's
    own ``target/semantic_manifest.json`` always was; a candidate elsewhere
    (a pinned directory, a target path outside the project) keeps its full
    path, because a relative label would name a place that was not searched.
    """

    project = Path(project_root).absolute()
    labels = []
    for path in readable_artifact_candidates(project_root, name):
        try:
            labels.append(path.absolute().relative_to(project).as_posix())
        except ValueError:
            labels.append(path.as_posix())
    return ", ".join(labels)


def readable_artifact(project_root: Path | str, name: str) -> Path:
    """The newest ``name`` Dex or the project wrote, wherever it sits.

    Readers cannot know which policy, which tool, or which dbt runtime wrote
    last, so they read whichever candidate file was written last: the
    project's target path and every per-runtime directory under it, not only
    the current runtime's (#1859). With none present the answer is the
    project's own path, so a reader's "missing" message names the place a user
    would look; :func:`artifact_search_description` names every place that
    was looked in. Inside :func:`pinned_artifacts` the answer is always the
    pinned directory.
    """

    candidates = readable_artifact_candidates(project_root, name)
    present: list[tuple[float, Path]] = []
    for path in candidates:
        try:
            present.append((path.stat().st_mtime, path))
        except OSError:
            continue
    if not present:
        return candidates[0]
    return max(present, key=lambda pair: pair[0])[1]


def readable_artifact_dir(project_root: Path | str) -> Path:
    """The directory holding the manifest :func:`readable_artifact` would pick."""

    return readable_artifact(project_root, "manifest.json").parent


#: dbt commands that attempt to build nodes. A ``compile``, ``parse`` or ``ls``
#: writes ``run_results.json`` too (Dex prices a build with a compile), and its
#: ``success`` says a node compiled, not that its relation was rebuilt.
BUILDING_COMMANDS = frozenset({"build", "run", "seed", "snapshot", "test"})
_BUILDING_COMMANDS = BUILDING_COMMANDS


@dataclass(frozen=True)
class BuildingRun:
    """One ``run_results.json`` a building dbt command left, and where it sits.

    ``artifact`` is ``dex`` for Dex's isolated directory and ``project`` for the
    project's own target path; ``cold`` marks the ``cold/`` directory a
    ``--cold-deps`` build writes beside either. ``generated_at`` is dbt's own
    stamp, empty where the run recorded none, and ``mtime`` the file's, which
    orders runs only where the stamps tie.
    """

    directory: Path
    artifact: Literal["dex", "project"]
    cold: bool
    command: str
    invocation_id: str | None
    generated_at: str
    mtime: float
    document: dict[str, Any]
    #: ``run_results`` for a file dbt wrote; ``dex_record`` for a run rebuilt
    #: from the node record Dex keeps after each of its own builds
    #: (:mod:`.node_record`), which holds statuses only.
    source: Literal["run_results", "dex_record"] = "run_results"
    #: True for a ``run_results.json`` whose invocation Dex's node record also
    #: holds, so a run in the shared target path is known to be Dex's own.
    recorded_by_dex: bool = False

    def describe(self) -> dict[str, Any]:
        """The run's identity, for an envelope: no result row, no message."""

        return {
            "invocation_id": self.invocation_id,
            "generated_at": self.generated_at or None,
            "command": self.command,
            "artifact": self.artifact,
            "cold": self.cold,
            "source": self.source,
        }


def building_runs(
    project_root: Path | str, *, include_records: bool = False
) -> list[BuildingRun]:
    """Every run on disk that attempted to build nodes, oldest first (#1524).

    Read from the project's target path and Dex's isolated directory, each with
    the ``cold/`` directory beside it, and ordered by ``generated_at`` (the
    file's mtime where a run recorded none, or two runs tie), never by which
    directory's manifest is newer: a ``dbt parse`` rewrites a manifest without
    running anything, so a manifest's age says nothing about the run results
    beside it. A ``compile``, ``parse`` or ``ls`` is left out. Inside
    :func:`pinned_artifacts` only the pinned directory and its ``cold/`` are
    read.

    ``include_records`` adds, per directory, the runs Dex's node record
    (:mod:`.node_record`) still remembers and no file on disk holds any more:
    Dex's builds share one directory, so each one's ``run_results.json``
    replaces the last, and only the record keeps a node an earlier build
    attempted.
    """

    from .node_record import recorded_runs

    project = Path(project_root).absolute()
    shared = shared_target_dir(project)
    pinned = _PINNED.get()
    roots: list[tuple[Path, Literal["dex", "project"]]]
    if pinned is not None:
        same = _same_path(pinned.directory, shared)
        roots = [(pinned.directory, "project" if same else "dex")]
    else:
        roots = [(shared, "project")]
        isolated = isolated_artifact_dir(project)
        if isolated is not None:
            roots.append((isolated, "dex"))
    found: list[BuildingRun] = []
    for root, artifact in roots:
        for directory, cold in ((root, False), (root / "cold", True)):
            on_disk = _file_run(directory, artifact, cold)
            records = recorded_runs(directory) if include_records else []
            if on_disk is not None:
                if on_disk.invocation_id and any(
                    record["invocation_id"] == on_disk.invocation_id
                    for record in records
                ):
                    on_disk = dataclasses.replace(on_disk, recorded_by_dex=True)
                found.append(on_disk)
            for record in records:
                invocation = record["invocation_id"]
                # The file holds that run's full rows, messages included.
                if on_disk is not None and invocation == on_disk.invocation_id:
                    continue
                found.append(
                    BuildingRun(
                        directory=directory,
                        artifact=artifact,
                        cold=cold,
                        command=record["command"],
                        invocation_id=invocation,
                        generated_at=record["generated_at"],
                        mtime=record["mtime"],
                        document={
                            "metadata": {
                                "invocation_id": invocation,
                                "generated_at": record["generated_at"] or None,
                            },
                            "results": record["results"],
                        },
                        source="dex_record",
                    )
                )
    # ISO timestamps sort as text; a run with none sorts first, then by mtime.
    found.sort(key=lambda run: (run.generated_at, run.mtime))
    return found


def _file_run(
    directory: Path, artifact: Literal["dex", "project"], cold: bool
) -> BuildingRun | None:
    """The ``run_results.json`` in ``directory``, if a building command wrote it."""

    import json

    path = directory / "run_results.json"
    try:
        mtime = path.stat().st_mtime
        document = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    if not isinstance(document, dict):
        return None
    args = document.get("args")
    which = str((args if isinstance(args, dict) else {}).get("which") or "build")
    if which not in BUILDING_COMMANDS:
        return None
    raw_meta = document.get("metadata")
    meta = raw_meta if isinstance(raw_meta, dict) else {}
    invocation = meta.get("invocation_id")
    return BuildingRun(
        directory=directory,
        artifact=artifact,
        cold=cold,
        command=which,
        invocation_id=str(invocation) if invocation else None,
        generated_at=str(meta.get("generated_at") or ""),
        mtime=mtime,
        document=document,
    )


def _same_path(a: Path, b: Path) -> bool:
    try:
        return a.resolve() == b.resolve()
    except OSError:
        return a.absolute() == b.absolute()


#: The header line dbt's text log writes at the start of each invocation:
#: ``============================== 10:00:00.000 | <uuid> ===...``.
_TEXT_HEADER = re.compile(r"=+ .*\| ([0-9a-f-]{36}) =+")
_JSON_INVOCATION = re.compile(r'"invocation_id"\s*:\s*"([0-9a-f-]{36})"')


def dbt_log_files(project_root: Path | str, directory: Path) -> list[Path]:
    """The dbt logs that could record the invocation that wrote ``directory``.

    A build Dex runs in the project writes the project's log (``logs/`` under
    the project, or ``DBT_LOG_PATH``); one it runs detached, in a copy, writes
    ``logs/`` beside its artifacts. dbt rotates its log, so an older invocation
    can sit in ``dbt.log.1`` and on.
    """

    project = Path(project_root).absolute()
    paths = [directory / "logs" / "dbt.log"]
    configured = os.environ.get("DBT_LOG_PATH")
    if configured:
        base = Path(configured).expanduser()
        paths.append((base if base.is_absolute() else project / base) / "dbt.log")
    paths.append(project / "logs" / "dbt.log")
    found: list[Path] = []
    for path in paths:
        if path.is_file():
            found.append(path)
        found.extend(sorted(path.parent.glob("dbt.log.*")))
    return list(dict.fromkeys(found))


def logged_invocations(path: Path) -> set[str]:
    """Every invocation id one dbt log names, text or JSON format."""

    found: set[str] = set()
    try:
        with path.open(encoding="utf-8", errors="replace") as handle:
            for line in handle:
                if "invocation_id" in line:
                    found.update(_JSON_INVOCATION.findall(line))
                elif line.startswith("="):
                    match = _TEXT_HEADER.search(line)
                    if match:
                        found.add(match.group(1))
    except OSError:
        return set()
    return found


def run_is_logged(project_root: Path | str, run: BuildingRun) -> bool | None:
    """Whether a dbt log beside ``run`` names its invocation.

    ``None`` where there is nothing to check against (no log, or a run that
    recorded no invocation id): the run is then taken as read. ``False`` means
    the logs exist and none names it, so the run results were written somewhere
    else (copied artifacts, another checkout's target path).
    """

    if not run.invocation_id or run.source == "dex_record":
        return None
    logs = dbt_log_files(project_root, run.directory)
    if not logs:
        return None
    logged: set[str] = set()
    for path in logs:
        logged |= logged_invocations(path)
    return run.invocation_id in logged


@dataclass(frozen=True)
class NodeRun:
    """The latest run that attempted one node, read from ``run_results.json``."""

    status: str
    invocation_id: str | None
    generated_at: str | None
    #: True when that run was a ``--cold-deps`` build, whose artifacts live in
    #: ``cold/`` beside the ordinary build's.
    cold: bool
    #: dbt's own message for the attempt and the SQL it compiled, where the run
    #: recorded them: what ``transform repair`` reads a failure's types from
    #: (#1229). Warehouse text, so never put into an envelope unbounded.
    message: str | None = None
    compiled_code: str | None = None


@dataclass(frozen=True)
class LatestRuns:
    """Each node's latest building attempt, ordinary and cold builds together,
    with the manifest of the newest of those runs."""

    nodes: dict[str, NodeRun]
    manifest: Path | None


def latest_node_runs(project_root: Path | str) -> LatestRuns:
    """Each node's status from the latest run that attempted it (#1114).

    A ``--cold-deps`` build rebuilds the dev relations from a fresh install of
    the packages, but writes its artifacts to ``cold/`` beside the ordinary
    build's, so a reader of "the last build" alone keeps finding the failure the
    cold build repaired. This reads both, in the project's target path and in
    Dex's own directory, and overlays them oldest first by ``generated_at`` (the
    file's mtime where a run recorded none), so a node's latest attempt wins
    whichever kind of build made it. A run that built nothing (a compile, a
    parse) is skipped. Inside :func:`pinned_artifacts` only the pinned directory
    and its ``cold/`` are read.

    The manifest is the one beside the newest building run, so the graph a
    caller walks is the one that run built: a project override a cold build
    introduced is in it, the package model it disabled is not.
    """

    found = building_runs(project_root)
    nodes: dict[str, NodeRun] = {}
    for run in found:
        for row in run.document.get("results") or []:
            if not isinstance(row, dict) or not row.get("unique_id"):
                continue
            nodes[str(row["unique_id"])] = NodeRun(
                status=str(row.get("status") or "").lower(),
                invocation_id=run.invocation_id,
                generated_at=run.generated_at or None,
                cold=run.cold,
                message=(
                    str(row["message"]) if isinstance(row.get("message"), str) else None
                ),
                compiled_code=(
                    str(row["compiled_code"])
                    if isinstance(row.get("compiled_code"), str)
                    else None
                ),
            )
    manifest = None
    for run in reversed(found):
        if (run.directory / "manifest.json").is_file():
            manifest = run.directory / "manifest.json"
            break
    if manifest is None:
        fallback = readable_artifact(project_root, "manifest.json")
        manifest = fallback if fallback.is_file() else None
    return LatestRuns(nodes=nodes, manifest=manifest)
