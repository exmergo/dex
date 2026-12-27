"""``transform plan`` loads the code location as the plan leaves it (#1724).

Where orchestration is on, a plan that derives the schedule (it edits the dbt
project) or edits files under ``orchestration.path`` is checked by Dagster's
own loader before it is stored:

1. **The copy.** A throwaway copy of the repository as the plan leaves it: the
   dbt project, the code location at ``orchestration.path``, and
   ``.dex/config.yml`` alone from ``.dex``, at the same relative places, with
   every edit of the plan overlaid (a dbt edit at the dbt project's root, an
   ``orchestration_yml`` edit at the repository's). It leaves out what
   :func:`~.build.shadow_project` leaves out (``.git``, ``.venv``, ``.dex``,
   warehouse files, the dbt project's ``target/`` and ``logs/``), keeps
   ``dbt_packages/``, and leaves out Dagster's local state
   (``.local_defs_state``) and every ``dex_schedule.graph.json``: the load
   reads the plan, never a snapshot an earlier load left, and the comparison
   reads only the graph file this load wrote. A symbolic link or a junction
   is copied as what it points at where that is inside the repository and
   outside every folder left out, and left out otherwise, so the copy holds no
   link and nothing written into it reaches anything outside it. Apply writes
   through a link, so an edit is written at every copied path that names the
   edited file (a file link, a folder link, the file itself), and a delete
   that would leave a file link the copy holds naming nothing is refused,
   naming the link (#1839). A top folder that is itself a link out of the
   repository is refused.
2. **The load.** ``dg check defs --use-active-venv`` in the copy's code
   location, the ``dg`` beside this interpreter (never one found on ``PATH``),
   with the location's ``src`` on ``PYTHONPATH``. The child is given its own
   ``DAGSTER_HOME`` (telemetry off) and none of the variables that pin Dex's
   own process (``DEX_RESULT_MODE``, ``DEX_SESSION_CEILING_CAP``) or dbt's
   path variables. Its HTTP and gRPC proxy variables point at a closed
   loopback port (:data:`CLOSED_PROXY`), which turns away a client that
   honours them; it is no network sandbox, and a client that opens its own
   connection is not stopped. Each dbt project component in the copy is
   given ``project.install_deps: false`` (:func:`skip_package_install`), so
   the load parses the packages ``dbt_packages/`` holds and runs no
   ``dbt deps``. It runs
   under :data:`LOAD_TIMEOUT_SECONDS`, and the whole process tree is killed
   past it, or when the plan is interrupted. A file the plan edits that
   changes while the load runs refuses the plan, naming it.
3. **A load that fails** refuses the plan with the component's own reason,
   never Dagster's stack trace. The component reports a refusal by its code
   (#1838): a ``DexComponentError`` line reads ``[dex:<code> <key>=<value>
   ...]`` and the message Dex shows is the one
   :data:`~..orchestration_templates.COMPONENT_REFUSALS` holds for that code,
   with only identifier-shaped parameters filled in. Nothing else of the line
   is read, since team code in the same ``dg`` process can print one: it can
   pick one of Dex's messages, never write one. A line with no code Dex
   defines, and a failure outside the component, is refused with a short
   reason naming the file and the exception's type; its message is withheld,
   since it is the team's code and may hold anything.
4. **A load that succeeds** leaves the graph file the Dex component wrote in
   the copy. Where it names ``dex_schedule.yml`` and that file's digest as
   what the component applied, it is read as a
   :class:`~..graph_check.GraphFile` and compared, with the manifest the
   load wrote in the copy (none, and the comparison is not run), with the
   index of the copy through
   :func:`~..graph_check.compare_project`.
   Each edge one side holds and the other does not, each edge an endpoint of
   which names no node (a versioned model's bare name), each node one side
   lists alone and each kind the two disagree on is listed under
   ``data.orchestration.graph_disagreements``, as codes and identifiers. A
   ``downstream`` entry whose reaching edges (the edges out of it and out of
   every model below it, on either side) hold such an edge refuses the plan:
   it would be derived on one graph and run on the other.

Where no graph file is written (an ejected location, which writes none; the
plain ``dagster_dbt.DbtProjectComponent``; a write that failed), or it was built
from another schedule file (``schedule_mismatch``), the comparison
is reported ``not_checked`` with its reason, and never refuses.
"""

from __future__ import annotations

import contextlib
import fnmatch
import hashlib
import json
import os
import re
import shutil
import signal
import stat
import subprocess
import sys
import tempfile
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path, PurePosixPath
from typing import Any

import yaml

from ..edits import EditOp
from ..orchestration_templates import refusal_from_line
from .plans import PlanEdit, PlanError

__all__ = [
    "LOAD_TIMEOUT_SECONDS",
    "CodeLocationLoadError",
    "LoadCheck",
    "LoadOutcome",
    "check_code_location",
    "component_graph",
    "graph_disagreements",
    "post_plan_copy",
    "read_reason",
    "should_check",
]

#: Whether this host is Windows: the kill path reads this, never ``os.name``,
#: so a test can take Windows' path on any host.
WINDOWS = os.name == "nt"

#: How long the load may run before it is killed and the plan refused.
LOAD_TIMEOUT_SECONDS = 600

#: The graph file the Dex component writes beside the schedule file.
GRAPH_FILE = "dex_schedule.graph.json"
#: Dagster's local defs state folder, inside the defs module.
LOCAL_STATE_DIR = ".local_defs_state"
#: The variables that pin Dex's own process, never handed to the load.
PINNED_VARIABLES = ("DEX_RESULT_MODE", "DEX_SESSION_CEILING_CAP")
#: dbt's variables naming where it reads a project or writes artifacts and
#: logs: inherited, an absolute one would have the load's parse write into
#: the real tree, or read another project.
DBT_PATH_VARIABLES = (
    "DBT_PROJECT_DIR",
    "DBT_TARGET_PATH",
    "DBT_ENGINE_TARGET_PATH",
    "DBT_LOG_PATH",
    "DBT_ENGINE_LOG_PATH",
    "DBT_PACKAGES_INSTALL_PATH",
    "DBT_ENGINE_PACKAGES_INSTALL_PATH",
)

#: Where the load's proxy-aware HTTP and gRPC clients are sent: a loopback
#: port nothing listens on, so such a client's request fails at once. A
#: client that ignores the proxy variables is not redirected.
CLOSED_PROXY = "http://127.0.0.1:9"
LOOPBACK = "localhost,127.0.0.1,::1"
_PROXY_VARIABLES = (
    "HTTP_PROXY",
    "HTTPS_PROXY",
    "ALL_PROXY",
    "http_proxy",
    "https_proxy",
    "all_proxy",
    "grpc_proxy",
)
_NO_PROXY_VARIABLES = ("NO_PROXY", "no_proxy", "no_grpc_proxy")

#: Left out of the copy wherever they are.
_SKIPPED_NAMES = (
    ".git",
    ".venv",
    ".dex",
    "__pycache__",
    LOCAL_STATE_DIR,
    GRAPH_FILE,
    "*.duckdb",
    "*.duckdb.wal",
    "*.db",
)
#: Left out of the copy at the dbt project's root only.
_SKIPPED_AT_DBT_ROOT = ("target", "logs")

#: The longest reason a refusal carries.
_REASON_CAP = 400
#: The longest line read from the loader's output at a time.
_LINE_CAP = 1 << 20

_ANSI = re.compile(r"\x1b\[[0-9;?]*[ -/]*[@-~]|\x1b\][^\x07]*(?:\x07|\x1b\\)")
#: The component's refusal, as Dagster prints its exception: the fully
#: qualified class at the start of a line, or after a line break written
#: ``\n`` inside a repr, then the code's bracket.
#: :func:`~..orchestration_templates.refusal_from_line` reads the bracket at
#: the start of what is taken, and nothing after it.
_COMPONENT_ERROR = re.compile(
    r"(?:^|\\n)exmergo_dex_core\.orchestration_templates\.DexComponentError: "
    r"(\[dex:[^\n]{0,8192})"
)
_EXCEPTION_LINE = re.compile(
    r"^(?:[A-Za-z_][\w]*\.)*([A-Za-z_]\w*(?:Error|Exception)): "
)
_FILE_REF = re.compile(r'File "([^"]+)", line (\d+)')
_YAML_REF = re.compile(r'in "([^"]+)", line (\d+)')
#: Dagster's own component-file check: ``<path>:<line> - <message>``.
_SCHEMA_REF = re.compile(r"^(\S.*?\.ya?ml):(\d+) - ")
#: dbt's own message when the packages a project declares are not installed.
_PACKAGES_MISSING = re.compile(
    r"dbt expects (\d+) package\(s\) based on packages specified in "
    r"([\w./-]+), but found only (\d+) package\(s\) installed in ([\w./-]+)"
)
#: dbt reaching for the package hub: a `dbt deps` the load could not stop.
_PACKAGE_FETCH = re.compile(r"hub\.getdbt\.com|External connection exception")

#: The component types whose `project` the load prepares through dagster-dbt,
#: and so can be told not to install packages.
DBT_PROJECT_COMPONENTS = (
    "exmergo_dex_core.dagster.DexDbtProjectComponent",
    "dagster_dbt.DbtProjectComponent",
)


class CodeLocationLoadError(PlanError):
    """The code location does not load as the plan leaves it; the message
    says why, in the component's words where the component refused."""


@dataclass
class LoadCopy:
    """A copy of the repository as the plan leaves it."""

    root: Path
    dbt_dir: Path
    orchestration_dir: Path
    #: Links left out, each a repository-relative path, because they point
    #: outside the repository.
    skipped_links: list[str] = field(default_factory=list)


@dataclass
class LoadOutcome:
    """What one run of the loader gave: its exit code, whether it ran past
    its cap, and where its output is."""

    returncode: int | None
    timed_out: bool
    output: Path


@dataclass
class LoadCheck:
    """What the check adds to ``data.orchestration``, and its warnings.
    ``reach`` is what else each job runs, as the graph file records it, for
    the derived job's price (:func:`reach_check`); ``None`` where no check
    ran."""

    report: dict[str, Any]
    warnings: list[str] = field(default_factory=list)
    reach: Any = None


# --- when it runs -------------------------------------------------------------------


def should_check(
    engine: Any, schedule: Any, orchestration_edits: Sequence[PlanEdit]
) -> bool:
    """Whether a plan loads the code location: orchestration is on, and the
    plan derives the schedule (it edits the dbt project) or edits files under
    ``orchestration.path``. With orchestration off, no ``dg`` runs."""

    if not engine.config.orchestration.enabled:
        return False
    return schedule is not None or bool(orchestration_edits)


# --- the copy -----------------------------------------------------------------------


def _relative(path: Path, root: Path) -> str:
    return path.resolve().relative_to(root.resolve()).as_posix()


def _inside(path: Path, root: Path) -> bool:
    try:
        path.relative_to(root)
    except ValueError:
        return False
    return True


def _skipped(name: str) -> bool:
    return any(fnmatch.fnmatch(name, pattern) for pattern in _SKIPPED_NAMES)


def _is_link(path: Path) -> bool:
    """A symbolic link, or any other reparse point Windows follows (a
    junction), read without following it, on every Python supported."""

    if path.is_symlink():
        return True
    try:
        attributes = getattr(os.lstat(path), "st_file_attributes", 0)
    except OSError:
        return False
    reparse = getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0x400)
    return bool(attributes & reparse)


class _Copier:
    """Copies folders of the repository into the copy, holding no link."""

    def __init__(
        self,
        repo_root: Path,
        copy_root: Path,
        dbt_root: Path,
        artifact_folders: Iterable[str] = (),
    ) -> None:
        self.given_root = repo_root.absolute()
        self.repo_root = repo_root.resolve()
        self.copy_root = copy_root
        self.dbt_root = dbt_root.resolve()
        self.skipped_links: list[str] = []
        #: Every copied file, by the real file it holds: the plain copy, each
        #: file link's copy and each copy reached through a folder link. Apply
        #: writes through links, so an edit reaches every one of them.
        self.files: dict[Path, list[Path]] = {}
        #: Every copied folder, by the real folder it holds.
        self.folders: dict[Path, list[Path]] = {}
        #: The copies made from a file link, which a delete of the file the
        #: link names would leave pointing at nothing.
        self.linked: set[Path] = set()
        #: Each file link's copy, by the link's own directory entry (its
        #: folder resolved, its last part not followed): the copies of one
        #: link reached through folder links share it.
        self.link_entries: dict[Path, Path] = {}
        #: Copies of the links a delete of the plan removed, which a later
        #: edit's fan-out never recreates (apply's unlinked link stays gone).
        self.gone: set[Path] = set()
        #: Folders dbt writes artifacts into, left out so no manifest an earlier
        #: run wrote reaches the copy: the target path as Dex reads it (an
        #: environment override included), and each folder a manifest of this
        #: load could land in (:func:`manifest_folders`).
        self._artifacts: set[Path] = set()
        with contextlib.suppress(Exception):
            from .artifact_runtime import shared_target_dir

            self._artifacts.add(shared_target_dir(self.dbt_root).resolve())
        for folder in artifact_folders:
            with contextlib.suppress(OSError, ValueError):
                self._artifacts.add((self.dbt_root / folder).resolve())
        self._artifacts = {
            a
            for a in self._artifacts
            if a != self.dbt_root and _inside(a, self.dbt_root)
        }

    def _left_out(self, source: Path) -> bool:
        if _skipped(source.name):
            return True
        parent = source.parent.resolve()
        if parent == self.dbt_root and source.name in _SKIPPED_AT_DBT_ROOT:
            return True
        return source.resolve() in self._artifacts

    def copy(self, source: Path, destination: Path, seen: frozenset[Path]) -> None:
        """``source`` (a real folder of the repository) into ``destination``."""

        real = source.resolve()
        if real in seen:
            return
        seen = seen | {real}
        destination.mkdir(parents=True, exist_ok=True)
        self.folders.setdefault(real, []).append(destination)
        for entry in sorted(source.iterdir(), key=lambda p: p.name):
            if self._left_out(entry):
                continue
            target = destination / entry.name
            if _is_link(entry):
                self._copy_link(entry, target, seen)
            elif entry.is_dir():
                self.copy(entry, target, seen)
            elif entry.is_file():
                shutil.copy2(entry, target)
                self.files.setdefault(entry.resolve(), []).append(target)

    def aliases(self, real: Path) -> set[Path]:
        """Every path in the copy that names ``real``, a file of the
        repository that may not exist yet: each copy of it, and the same
        place under each copy of a folder above it (a folder link)."""

        found = set(self.files.get(real, ()))
        for folder in real.parents:
            for copied in self.folders.get(folder, ()):
                rest = real.relative_to(folder)
                if not any(_skipped(part) for part in rest.parts):
                    found.add(copied / rest)
        return found - self.gone

    def copies_of_link(self, entry: Path) -> set[Path]:
        """Every copy of the file link whose directory entry is ``entry``."""

        return {
            copied
            for copied, named in self.link_entries.items()
            if named == entry and copied not in self.gone
        }

    def _copy_link(self, link: Path, target: Path, seen: frozenset[Path]) -> None:
        """A link as what it points at, where that is inside the repository;
        otherwise left out and named."""

        where = link.absolute().as_posix()
        for root in (self.given_root, self.repo_root):
            with contextlib.suppress(ValueError):
                where = link.absolute().relative_to(root).as_posix()
                break
        try:
            pointed = link.resolve(strict=True)
        except (OSError, RuntimeError):
            self.skipped_links.append(where)
            return
        if not _inside(pointed, self.repo_root) or any(
            _skipped(part) for part in pointed.relative_to(self.repo_root).parts
        ):
            self.skipped_links.append(where)
            return
        if pointed.is_dir():
            self.copy(pointed, target, seen)
        elif pointed.is_file():
            shutil.copy2(pointed, target)
            self.files.setdefault(pointed, []).append(target)
            self.linked.add(target)
            entry = _entry(link)
            if entry is not None:
                self.link_entries[target] = entry


def _outer_folders(folders: Iterable[str]) -> list[str]:
    """The folders to copy: each named one, less any inside another."""

    parts = sorted({PurePosixPath(f).parts for f in folders}, key=len)
    kept: list[tuple[str, ...]] = []
    for candidate in parts:
        if not any(candidate[: len(k)] == k for k in kept):
            kept.append(candidate)
    return [PurePosixPath(*k).as_posix() if k else "." for k in kept]


def _refuse_linked_folder(repo: Path, folder: str) -> None:
    """Refuse a folder the copy starts from that is, or sits below, a link
    out of the repository: copying it would copy what is outside."""

    real = repo.resolve()
    current = repo
    for part in PurePosixPath(folder).parts:
        if part in (".", ""):
            continue
        current = current / part
        if not current.exists():
            return
        if _is_link(current) and not _inside(current.resolve(), real):
            raise PlanError(
                f"'{PurePosixPath(folder).as_posix()}' leads out of the repository "
                "through a link, so the copy the load reads cannot hold it"
            )


def _entry(path: Path) -> Path | None:
    """``path``'s directory entry: its folder resolved, its last part not
    followed, so two spellings of one link (one through a folder link) agree."""

    try:
        return path.parent.resolve() / path.name
    except (OSError, RuntimeError):
        return None


def _real_target(repo: Path, relative: str) -> Path | None:
    """The file apply's write to ``relative`` (repository-relative) lands
    in, links followed, or ``None`` where it leaves the repository or enters
    a folder the copy leaves out (apply's own checks refuse those)."""

    try:
        resolved = (repo / relative).resolve()
    except (OSError, RuntimeError):
        return None
    if not _inside(resolved, repo):
        return None
    if any(_skipped(part) for part in resolved.relative_to(repo).parts):
        return None
    return resolved


def _overlay(
    copier: _Copier,
    repo: Path,
    root: Path,
    relative: str,
    content: str | None,
    deleted: set[Path],
) -> None:
    """One edit into the copy as apply leaves it. ``relative`` is the edited
    path from the repository's root; ``deleted`` is the directory entry of
    every path the plan deletes.

    An upsert is written at the edited path and at every copied path still
    naming the same file, since apply writes through a link. A delete of a
    link removes that link, wherever the copy holds it, as apply unlinks it.
    A delete of a file removes each copy of it, and is refused where a file
    link the copy holds, and the plan does not delete, would be left naming
    nothing, which the copy cannot hold. A link a delete removed is never
    written again by a later edit's fan-out; a file a delete removed comes
    back at every path naming it when a later edit writes it."""

    # The copy holds no link, so its paths are compared as spelt under root.
    edited = root / relative
    if content is None and _is_link(repo / relative):
        entry = _entry(repo / relative)
        removed = copier.copies_of_link(entry) if entry is not None else set()
        for alias in sorted(removed | {edited}):
            _write_into(root, alias.relative_to(root).as_posix(), None)
        copier.gone |= removed | {edited}
        return
    real = _real_target(repo, relative)
    aliases = copier.aliases(real) if real is not None else set()
    if content is None:
        dangling = sorted(
            alias.relative_to(root).as_posix()
            for alias in aliases & copier.linked
            if copier.link_entries.get(alias) not in deleted
        )
        if dangling:
            raise PlanError(
                f"deleting '{relative}' would leave "
                + ("a link" if len(dangling) == 1 else "links")
                + " naming nothing ("
                + ", ".join(dangling)
                + "), which the copy the load reads cannot hold; delete or "
                "repoint "
                + ("it" if len(dangling) == 1 else "them")
                + " in the same plan"
            )
    _write_into(root, relative, content)
    for alias in sorted(aliases - {edited}):
        _write_into(root, alias.relative_to(root).as_posix(), content)
    if content is None:
        # Only the links stay gone: each one the plan deletes. A copy of the
        # file itself, under a folder link, comes back when a later edit
        # writes that file again, as apply's write recreates its one entry.
        copier.gone |= aliases & copier.linked


def _write_into(root: Path, relative: str, content: str | None) -> None:
    """One edit into the copy, refusing a path outside it. The copy holds no
    link, so a path that resolves inside it is written inside it."""

    path = (root / relative).resolve()
    if not _inside(path, root.resolve()):
        raise PlanError(f"'{relative}' resolves outside the copy the load reads")
    if content is None:
        if path.is_file():
            path.unlink()
        return
    if _is_link(path):
        path.unlink()
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as out:
        out.write(content)


@contextlib.contextmanager
def post_plan_copy(
    repo_root: Path,
    dbt_dir: Path,
    orchestration_path: str,
    dbt_edits: Sequence[PlanEdit],
    orchestration_edits: Sequence[PlanEdit],
) -> Iterator[LoadCopy]:
    """A throwaway copy of the repository as the plan leaves it, yielded."""

    repo = Path(repo_root).resolve()
    try:
        dbt_relative = _relative(Path(dbt_dir), repo)
    except ValueError:
        raise PlanError(
            "the dbt project resolves outside the repository (it, or a folder "
            "above it, is a link), so the copy the load reads cannot hold it"
        ) from None
    orchestration_relative = PurePosixPath(orchestration_path).as_posix()
    for folder in (orchestration_relative, dbt_relative):
        _refuse_linked_folder(Path(repo_root), folder)
    # A short name under the temporary folder, so a deep path inside the copy
    # stays short where the folder's own path is long.
    # A file a stopped load still holds on Windows must not turn a refusal,
    # or a stored plan, into an error naming the temporary folder.
    with tempfile.TemporaryDirectory(
        prefix="dexl-", ignore_cleanup_errors=True
    ) as held:
        root = Path(held) / "r"
        root.mkdir()
        copier = _Copier(
            repo,
            root,
            repo / dbt_relative,
            manifest_folders(repo / dbt_relative, repo / orchestration_relative),
        )
        try:
            for folder in _outer_folders([dbt_relative, orchestration_relative]):
                source = repo / folder
                if source.is_dir():
                    copier.copy(source, root / folder, frozenset())
            config = repo / ".dex" / "config.yml"
            if config.is_file():
                (root / ".dex").mkdir(exist_ok=True)
                shutil.copyfile(config, root / ".dex" / "config.yml")
        except OSError as error:
            raise PlanError(
                "the copy of the repository the code location is loaded from "
                f"could not be written ({type(error).__name__}); the plan is not "
                "stored. Free the temporary folder, or pass --no-parse to store "
                "it without the load check"
            ) from None
        dbt_copy = root / dbt_relative
        placed = [
            ((PurePosixPath(dbt_relative) / edit.path).as_posix(), edit)
            for edit in dbt_edits
        ] + [
            (PurePosixPath(edit.path).as_posix(), edit) for edit in orchestration_edits
        ]
        deleted = {
            entry
            for relative, edit in placed
            if edit.op is EditOp.DELETE
            for entry in (_entry(repo / relative),)
            if entry is not None
        }
        for relative, edit in placed:
            content = None if edit.op is EditOp.DELETE else edit.new_content
            try:
                _overlay(copier, repo, root, relative, content, deleted)
            except OSError as error:
                raise PlanError(
                    f"'{edit.path}' could not be written into the copy the "
                    f"load reads ({type(error).__name__}); the plan is not "
                    "stored"
                ) from None
        dbt_copy_root = dbt_copy.resolve()
        artifact_dirs: set[Path] = set()
        with contextlib.suppress(Exception):
            from .artifact_runtime import shared_target_dir

            artifact_dirs.add(shared_target_dir(dbt_copy).resolve())
        for folder in manifest_folders(dbt_copy, root / orchestration_relative):
            with contextlib.suppress(OSError, ValueError):
                artifact_dirs.add((dbt_copy / folder).resolve())
        written_files = {
            (root / PurePosixPath(dbt_relative) / edit.path).resolve()
            for edit in dbt_edits
            if edit.op is not EditOp.DELETE
        }
        for artifact_dir in artifact_dirs:
            if artifact_dir == dbt_copy_root or not _inside(
                artifact_dir, dbt_copy_root
            ):
                continue
            manifest_file = artifact_dir / "manifest.json"
            if (manifest_file.parent.resolve() / manifest_file.name) in written_files:
                continue
            if _is_link(manifest_file) or manifest_file.is_file():
                manifest_file.unlink()
        yield LoadCopy(
            root=root,
            dbt_dir=dbt_copy,
            orchestration_dir=root / orchestration_relative,
            skipped_links=copier.skipped_links,
        )


# --- the load -----------------------------------------------------------------------


def dg_executable() -> Path:
    """The ``dg`` installed beside this interpreter."""

    return Path(sys.executable).with_name("dg.exe" if os.name == "nt" else "dg")


def load_argv() -> list[str]:
    """The command the load runs: this environment's ``dg``, by full path,
    on the active environment."""

    return [str(dg_executable()), "check", "defs", "--use-active-venv"]


def _environment(location: Path, home: Path) -> dict[str, str]:
    """The load's environment: this process's, less Dex's own pins, with the
    location importable, its own Dagster home and no telemetry."""

    from .build import _CHILD_ENV_WITHHELD

    # Matched without case, as Windows reads environment names.
    withheld = {name.upper() for name in _CHILD_ENV_WITHHELD}
    dropped = {*PINNED_VARIABLES, *DBT_PATH_VARIABLES, *withheld}
    env = {k: v for k, v in os.environ.items() if k.upper() not in dropped}
    existing = env.get("PYTHONPATH")
    env["PYTHONPATH"] = os.pathsep.join(
        [str(location / "src"), *([existing] if existing else [])]
    )
    # The dbt and dg beside this interpreter come first (#1973): a uv tool or
    # pipx install links only `dex` onto PATH, and dagster-dbt finds dbt on PATH.
    scripts = str(Path(sys.executable).parent)
    path = env.get("PATH")
    env["PATH"] = os.pathsep.join([scripts, *([path] if path else [])])
    env["DAGSTER_HOME"] = str(home)
    env["PYTHONUTF8"] = "1"
    env["PYTHONIOENCODING"] = "utf-8"
    env["PYTHONDONTWRITEBYTECODE"] = "1"
    env["NO_COLOR"] = "1"
    env["DO_NOT_TRACK"] = "1"
    env["DBT_SEND_ANONYMOUS_USAGE_STATS"] = "False"
    # Proxy redirection, not a network sandbox: every client that honours the
    # proxy variables (requests, urllib, gRPC; dbt's `--version`, which
    # dagster-dbt calls, asks PyPI for the latest release with requests and
    # has no opt-out) is sent to a closed loopback port, loopback excepted, so
    # the code server the load starts on this host is still reached. A client
    # that opens its own socket, or connects without the proxy, is not stopped.
    for name in _PROXY_VARIABLES:
        env[name] = CLOSED_PROXY
    for name in _NO_PROXY_VARIABLES:
        env[name] = LOOPBACK
    return env


def _kill_tree(process: subprocess.Popen[bytes]) -> None:
    if WINDOWS:
        system = Path(os.environ.get("SYSTEMROOT", r"C:\Windows")) / "System32"
        try:
            with contextlib.suppress(OSError, subprocess.TimeoutExpired):
                subprocess.run(  # noqa: S603 - a fixed argv naming the child's pid
                    [
                        str(system / "taskkill.exe"),
                        "/F",
                        "/T",
                        "/PID",
                        str(process.pid),
                    ],
                    capture_output=True,
                    timeout=30,
                    check=False,
                )
        finally:
            _kill_and_reap(process)
        return
    try:
        with contextlib.suppress(OSError):
            os.killpg(process.pid, signal.SIGKILL)
    finally:
        _kill_and_reap(process)


def _kill_and_reap(process: subprocess.Popen[bytes]) -> None:
    with contextlib.suppress(OSError):
        process.kill()
    with contextlib.suppress(subprocess.TimeoutExpired):
        process.wait(timeout=30)


def run_load(location: Path, scratch: Path, *, timeout: float) -> LoadOutcome:
    """``dg check defs`` in ``location``, its output into a file under
    ``scratch``. Never raises for what the loader does."""

    home = scratch / "dagster_home"
    home.mkdir(parents=True, exist_ok=True)
    (home / "dagster.yaml").write_text("telemetry:\n  enabled: false\n", "utf-8")
    output = scratch / "load.out"
    argv = load_argv()
    options: dict[str, Any] = {}
    if os.name == "nt":
        options["creationflags"] = subprocess.CREATE_NEW_PROCESS_GROUP
    else:
        options["start_new_session"] = True
    with output.open("wb") as sink:
        try:
            process = subprocess.Popen(  # noqa: S603 - a fixed argv, this venv's dg
                argv,
                cwd=location,
                env=_environment(location, home),
                stdin=subprocess.DEVNULL,
                stdout=sink,
                stderr=subprocess.STDOUT,
                **options,
            )
        except OSError as error:
            sink.write(f"dg could not be started ({type(error).__name__})\n".encode())
            return LoadOutcome(returncode=-1, timed_out=False, output=output)
        try:
            returncode = process.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            _kill_tree(process)
            return LoadOutcome(returncode=None, timed_out=True, output=output)
        except BaseException:
            # Interrupted (Ctrl-C, a signal): on POSIX the load sits in a
            # session of its own, so nothing else stops it before the copy
            # it reads is removed.
            _kill_tree(process)
            raise
        if os.name != "nt":
            # A code server or dbt the load left running holds the copy open.
            with contextlib.suppress(OSError):
                os.killpg(process.pid, signal.SIGKILL)
    return LoadOutcome(returncode=returncode, timed_out=False, output=output)


# --- the reason ---------------------------------------------------------------------


def _lines(path: Path) -> Iterator[str]:
    """The loader's output, line by line, decoded and without colour codes;
    a very long line is read in parts."""

    with path.open("rb") as stream:
        while True:
            chunk = stream.readline(_LINE_CAP)
            if not chunk:
                return
            yield _ANSI.sub("", chunk.decode("utf-8", errors="replace")).rstrip("\r\n")


def _short(text: str) -> str:
    text = " ".join(text.split())
    return text if len(text) <= _REASON_CAP else text[: _REASON_CAP - 3] + "..."


def _within(raw: str, copy_root: Path) -> str | None:
    """``raw`` (a path the loader printed) relative to the copy, or None
    where it is not inside it."""

    candidate = raw.replace("\\\\", "\\")
    for root in {str(copy_root), str(copy_root.resolve())}:
        for spelled in (root, root.replace("\\", "/")):
            folded = candidate.replace("\\", "/")
            prefix = spelled.replace("\\", "/").rstrip("/") + "/"
            if os.name == "nt":
                if folded.lower().startswith(prefix.lower()):
                    return folded[len(prefix) :]
            elif folded.startswith(prefix):
                return folded[len(prefix) :]
    return None


def _scrub(text: str, copy_root: Path) -> str:
    """The copy's own path taken out of a message, so it reads from the
    repository's root: ``<copy>/x`` as ``x``, the copy alone as ``.``."""

    spellings: set[str] = set()
    for root in (str(copy_root), str(copy_root.resolve())):
        spellings.update({root, root.replace("\\", "/"), root.replace("\\", "\\\\")})
    for spelled in sorted(spellings, key=len, reverse=True):
        separator = r"(?:\\\\|\\|/)"
        text = re.sub(re.escape(spelled) + separator, "", text, flags=re.IGNORECASE)
        text = re.sub(re.escape(spelled), ".", text, flags=re.IGNORECASE)
    return text


def read_reason(output: Path, copy_root: Path) -> str:
    """Why the load failed, short: the component's own refusal where it
    refused; else the last exception's type and the last file of the
    repository the failure names; else the exit, said plainly."""

    component: str | None = None
    exception: str | None = None
    where: str | None = None
    packages: str | None = None
    fetched = False
    for line in _lines(output):
        missing = _PACKAGES_MISSING.search(line)
        if missing:
            # The counts only: they match digits. Any other text of the line
            # may come from the code location's own files, so none is copied.
            declared, _file, found, _folder = missing.groups()
            packages = (
                f"dbt expects {declared} declared package(s) and finds {found} "
                "installed; the load runs no `dbt deps`, so install them first "
                "(`dex transform deps`), then plan again"
            )
        if _PACKAGE_FETCH.search(line):
            fetched = True
        for found in _COMPONENT_ERROR.finditer(line):
            # Dex's message for the code, or nothing: the line's own text never
            # reaches the reason, whoever printed it.
            message = refusal_from_line(found.group(1))
            if message is not None:
                component = message
        stripped = line.strip()
        matched = _EXCEPTION_LINE.match(stripped)
        if matched:
            exception = matched.group(1)
        for pattern in (_FILE_REF, _YAML_REF):
            for ref in pattern.finditer(line):
                inside = _within(ref.group(1), copy_root)
                if inside is not None:
                    where = f"{inside} line {ref.group(2)}"
        schema = _SCHEMA_REF.match(stripped)
        if schema:
            inside = _within(schema.group(1), copy_root)
            if inside is not None:
                where = f"{inside} line {schema.group(2)}"
                exception = exception or "a component file Dagster's check refuses"
    if component is not None:
        return _short(_scrub(component, copy_root))
    if packages is not None:
        return _short(packages)
    if fetched:
        return _short(
            "dbt tried to fetch packages (`dbt deps`) during the load, which runs "
            "with its proxies closed; a dbt project component is loaded with "
            "`install_deps: false`, so this comes from code that prepares the "
            "project itself, such as an ejected module: give its DbtProject "
            "install_deps=False, and install packages with `dex transform deps`"
        )
    if where is not None:
        kind = exception or "an error"
        return _short(
            f"{kind} at {where}; its message is withheld, since it comes from the "
            "code location's own files: run `dg check defs` there to read it"
        )
    if exception is not None:
        return _short(
            f"{exception} while loading; its message is withheld: run `dg check "
            "defs` in the code location to read it"
        )
    if any(line.startswith("dg could not be started") for line in _lines(output)):
        return "the dg beside this interpreter could not be started"
    return "dg check defs failed and printed no reason Dex reads"


# --- the graph comparison -----------------------------------------------------------

_DBT_KINDS = {"model": "model", "seed": "seed", "snapshot": "snapshot"}


def component_graph(document: Mapping[str, Any]) -> Any:
    """The graph file the Dex component writes, as a
    :class:`~..graph_check.GraphFile`: each dbt asset and source by its dbt
    unique id, its dependencies translated from asset keys to the unique ids
    behind them. A dependency on a key no dbt node carries is kept as
    written, so the check names it (a versioned model's bare name, an
    asset nothing builds). Raises :class:`~..graph_check.GraphFileError`
    for a document that is not the component's."""

    from ..graph_check import GraphFile, GraphFileError, GraphNode

    if not isinstance(document, Mapping) or document.get("version") != 1:
        raise GraphFileError("not a graph file the Dex component writes (version 1)")
    assets = document.get("assets")
    sources = document.get("sources")
    if not isinstance(assets, list) or not isinstance(sources, list):
        raise GraphFileError("the component's graph file holds no assets and sources")
    schedule = document.get("schedule")
    if schedule is not None and not isinstance(schedule, Mapping):
        raise GraphFileError("the component's graph file's 'schedule' is not a mapping")
    by_key: dict[str, str] = {}
    for item in [*assets, *sources]:
        if (
            isinstance(item, Mapping)
            and isinstance(item.get("key"), str)
            and isinstance(item.get("unique_id"), str)
        ):
            by_key[item["key"]] = item["unique_id"]
    nodes: list[Any] = [
        GraphNode(item["unique_id"], "source", ())
        for item in sources
        if isinstance(item, Mapping) and isinstance(item.get("unique_id"), str)
    ]
    for item in assets:
        if not isinstance(item, Mapping):
            continue
        unique_id = item.get("unique_id")
        if not isinstance(unique_id, str):
            continue
        kind = _DBT_KINDS.get(unique_id.split(".", 1)[0])
        if kind is None:
            continue
        deps = item.get("deps") or []
        if not isinstance(deps, list):
            raise GraphFileError("an asset's 'deps' in the graph file is not a list")
        nodes.append(
            GraphNode(
                unique_id,
                kind,
                tuple(by_key.get(d, d) for d in deps if isinstance(d, str) and d),
            )
        )
    return GraphFile(
        project=None,
        writer="exmergo_dex_core.dagster.DexDbtProjectComponent",
        generated_at=str((schedule or {}).get("sha256") or "load"),
        nodes=tuple(nodes),
    )


def graph_disagreements(found: Any) -> list[dict[str, Any]]:
    """Each disagreement of a :class:`~..graph_check.GraphCheck`, as codes and
    identifiers only."""

    rows: list[dict[str, Any]] = []
    for code, listed in (
        ("only_in_index", found.only_in_index),
        ("only_in_graph", found.only_in_graph),
    ):
        rows.extend({"code": code, **row} for row in listed)
    rows.extend(
        {
            "code": "unresolved",
            "side": "index" if row.get("side") == "index" else "graph",
            "parent": row.get("parent"),
            "child": row.get("child"),
            "endpoint": row.get("endpoint"),
            "reason_code": row.get("reason_code"),
        }
        for row in found.unresolved
    )
    for code, listed in (
        ("node_only_in_index", found.nodes_only_in_index),
        ("node_only_in_graph", found.nodes_only_in_graph),
    ):
        rows.extend({"code": code, **row} for row in listed)
    rows.extend({"code": "kind_differs", **row} for row in found.kind_differs)
    return rows


def _edges(side: Any) -> dict[str, set[str]]:
    children: dict[str, set[str]] = {}
    for parent, child, _kind in side.edges:
        children.setdefault(parent.lower(), set()).add(child.lower())
    return children


def _below(start: str, children: Mapping[str, set[str]]) -> set[str]:
    found: set[str] = set()
    stack = [start]
    while stack:
        node = stack.pop()
        for child in children.get(node, ()):
            if child not in found:
                found.add(child)
                stack.append(child)
    return found


def _downstream_entries(schedule_text: str | None) -> list[str]:
    if schedule_text is None:
        return []
    from ..orchestration_schedule import ScheduleFileError, load_schedule

    try:
        loaded = load_schedule(schedule_text)
    except ScheduleFileError:
        return []
    return [
        entry.name
        for entry in loaded.entries
        if entry.kind == "model" and entry.trigger == "downstream"
    ]


def _refused_by(
    entries: Sequence[str],
    rows: Sequence[Mapping[str, Any]],
    index_side: Any,
    graph_side: Any,
    ids: Any,
) -> list[tuple[str, Mapping[str, Any]]]:
    """Each ``downstream`` entry with a disagreement among its reaching edges:
    the edges out of it and out of each model below it, on either side."""

    from ..node_ids import base_of

    children: dict[str, set[str]] = {}
    for side in (index_side, graph_side):
        for parent, kids in _edges(side).items():
            children.setdefault(parent, set()).update(kids)
    refused: list[tuple[str, Mapping[str, Any]]] = []
    for name in entries:
        # A bare versioned base is its latest version, as the component applies
        # an entry naming it.
        resolved = ids.for_edge(name)
        label = (resolved.label or name).lower()
        reach = {label} | _below(label, children)
        bases = {base_of(node) for node in reach}
        for row in rows:
            if row["code"] not in ("only_in_index", "only_in_graph", "unresolved"):
                continue
            # dbt builds no disabled model, so an edge into one runs nothing.
            if row.get("reason") == "child_disabled":
                continue
            parent = str(row.get("parent") or "").lower()
            bare = row.get("reason_code") == "bare_name" and parent in bases
            if parent in reach or bare:
                refused.append((name, row))
                break
    return refused


def _describe(row: Mapping[str, Any]) -> str:
    if row["code"] == "unresolved":
        return (
            f"the {row.get('side')} side's edge {row.get('parent')} -> "
            f"{row.get('child')} names no node ({row.get('reason_code')})"
        )
    side = "derivation's" if row["code"] == "only_in_index" else "component's"
    return f"the edge {row.get('parent')} -> {row.get('child')} is on the {side} only"


def _not_checked(reason: str, why: str) -> LoadCheck:
    from .orchestration_jobs_plan import JobReach

    return LoadCheck(
        report={
            "graph_check": {"status": "not_checked", "reason_code": reason},
            "held_out_check": {"status": "not_checked", "reason_code": reason},
            "job_reach": {"status": "not_checked", "reason_code": reason},
        },
        warnings=[
            f"the derivation's graph was not compared with the component's: {why}"
        ],
        reach=JobReach.unread(reason, why),
    )


# --- what else a job's dbt build runs (#1887) ------------------------------------


def reach_check(document: Mapping[str, Any]) -> LoadCheck:
    """The other tests each job runs beside its own checks, as the component
    recorded them in its graph file (``scheduled_checks.jobs[].reached``):
    dbt reads the name each check is selected by as a prefix, and adds every
    test of a model it reaches, so a test or a folder sharing a check's name
    runs in the job too, and one of the job's own checks another op's build
    reaches runs again there (#1976), listed among its tests here alike.
    Named for every job here; the derived job's price
    counts them (:func:`.orchestration_jobs_plan.price_jobs`). A graph file
    whose jobs are not a list, or a job record with no ``reached`` key, reads
    ``no_reach_recorded``, and the reach is then unread for every job. A job
    whose ``reached`` is ``null`` (dbt could not read the selection its checks
    run by) is unread alone, listed under ``unread``."""

    from .orchestration_jobs_plan import JobReach

    split = document.get("scheduled_checks")
    jobs = split.get("jobs") if isinstance(split, Mapping) else None
    records = (
        [j for j in jobs if isinstance(j, Mapping)] if isinstance(jobs, list) else None
    )
    if records is None or any(
        not isinstance(j.get("name"), str)
        or "reached" not in j
        or not isinstance(j["reached"], list | None)
        for j in records
    ):
        why = (
            "the component's graph file does not record what else each job "
            "runs beside its own checks"
        )
        return LoadCheck(
            report={
                "job_reach": {
                    "status": "not_checked",
                    "reason_code": "no_reach_recorded",
                }
            },
            reach=JobReach.unread("no_reach_recorded", why),
        )
    reach: dict[str, list[Mapping[str, Any]] | None] = {
        str(j["name"]): (
            None
            if j["reached"] is None
            else [r for r in j["reached"] if isinstance(r, Mapping)]
        )
        for j in records
    }
    named = [
        {
            "name": name,
            "tests": sorted(str(r.get("unique_id")) for r in found),
        }
        for name, found in sorted(reach.items())
        if found
    ]
    report: dict[str, Any] = {
        "status": "noted" if named else "clean",
        "jobs": named,
    }
    unread = sorted(name for name, found in reach.items() if found is None)
    if unread:
        report["unread"] = unread
    return LoadCheck(report={"job_reach": report}, reach=JobReach(jobs=reach))


# --- where dbt's tag reading and the held-out rule disagree (#1886) ----------------

#: Whether dbt's ``tag:`` method folds case on this host, as its ``fnmatch``
#: does on Windows: a case variant is noted here only then.
CASE_FOLDS = os.name == "nt"

#: What each case does once the plan lands where the tag exclude is in force,
#: and its fix, for a refusal or a note.
_CASE_TEXT = {
    "both_cadences": (
        "carries both dex_scheduled and dex_every_run, so the tag exclude leaves "
        "it out of each materialization and no job holds it; drop one of the two"
    ),
    "not_a_check": (
        "is not an asset check ({test_kind}) and carries a held-out tag, so the "
        "tag exclude leaves it out of the dbt build that runs it and no job can "
        "reach it; drop the tag"
    ),
    "marker_without_tag": (
        "carries the meta.dex.monitor marker without the dex_monitor tag, so it "
        "runs in each materialization; add the dex_monitor tag"
    ),
    "tag_in_config_only": (
        "carries a held-out tag in config.tags alone, which dbt's tag: method "
        "does not read, so it runs in each materialization"
    ),
    "tagged_node": (
        "carries a held-out tag, so its component keeps one exclude selector per "
        "held-out test, which dagster-dbt folds into a YAML selector above 200 "
        "resources, where dbt matches nothing with it; a node's tags never reach "
        "its tests, so remove the tag"
    ),
    "tagged_parent": (
        "carries a held-out tag and a test the component runs reads it, so the "
        "component keeps one exclude selector per held-out test, which fails "
        "above 200 resources; remove the tag"
    ),
    "case_variant": (
        "carries a tag matching a held-out tag only by case, which dbt's tag: "
        "method matches on Windows: excluded there though Dex does not hold it out"
    ),
}
#: The same where the tag exclude is not in force: the component keeps one
#: selector per held-out test, or excludes nothing (no check carries a
#: held-out tag). The node kinds only arise there, and read as above.
_CASE_TEXT_KEPT = {
    "both_cadences": (
        "carries both dex_scheduled and dex_every_run: dex_every_run keeps it in "
        "each materialization while the component excludes by one selector per "
        "test, but the tag exclude would leave it running nowhere; drop one of "
        "the two"
    ),
    "not_a_check": (
        "is not an asset check ({test_kind}) and carries a held-out tag: no tag "
        "exclude is in force, so it runs where dbt runs it, but the tag exclude "
        "would leave it running nowhere; drop the tag"
    ),
    "marker_without_tag": (
        "carries the meta.dex.monitor marker without the dex_monitor tag: its own "
        "selector excludes it while the component excludes by one selector per "
        "test, but no dbt tag criterion reaches the marker; add the dex_monitor "
        "tag"
    ),
    "tag_in_config_only": (
        "carries a held-out tag in config.tags alone: its own selector excludes "
        "it while the component excludes by one selector per test, but dbt's "
        "tag: method reads the node tags alone"
    ),
    "case_variant": (
        "carries a tag matching a held-out tag only by case, which dbt's tag: "
        "method matches on Windows: Dex does not hold it out, and no tag exclude "
        "is in force, so it runs where dbt runs it"
    ),
}
_CASE_TEXT_NODE = {
    "case_variant": (
        "carries a tag matching a held-out tag only by case, which dbt's tag: "
        "method matches on Windows, so the tag exclude would drop it and its "
        "tests: the component uses per-test exclude selectors where possible "
        "instead, which fails above 200 resources; remove the tag"
    ),
}


def _tag_in_force(split: Mapping[str, Any]) -> bool:
    """Whether the graph file records the tag exclude as the one in force: the
    ``tag`` form excluding something, rather than one selector per test, or
    nothing."""

    exclude = split.get("exclude")
    if not isinstance(exclude, Mapping):
        return True
    return exclude.get("form") == "tag" and bool(exclude.get("items"))


def _case_line(case: Mapping[str, Any], tag_in_force: bool = True) -> str:
    kind = str(case.get("kind"))
    texts = _CASE_TEXT if tag_in_force else {**_CASE_TEXT, **_CASE_TEXT_KEPT}
    if kind == "case_variant" and case.get("node"):
        texts = _CASE_TEXT_NODE
    text = texts.get(kind, kind)
    return f"{case.get('unique_id')} {text.format(test_kind=case.get('test_kind'))}"


#: The held-out cases of the code location as it stood before the plan, or
#: ``None`` with the reason code they could not be had for.
PrePlanCases = tuple[list[Mapping[str, Any]] | None, str | None]

_BEFORE_WHY = {
    "pre_plan_not_loadable": (
        "the code location before the plan holds no Dex component a load reads "
        "(no Dagster project, no Dex component, or an ejected location)"
    ),
    "pre_plan_load_failed": "the code location before the plan does not load",
    "pre_plan_graph_unread": (
        "the load of the code location before the plan wrote no graph file "
        "recording held-out cases"
    ),
}


def pre_plan_cases(
    repo_root: Path, dbt_dir: Path, path: str, schedule_path: str
) -> PrePlanCases:
    """The held-out cases the Dex component records when the code location
    loads as it stood before the plan: a second ``dg check defs``, on a
    throwaway copy with no edit overlaid, so dbt parses on the component's own
    target and settings, exactly as the load of the plan's copy did."""

    from ..orchestration_templates import DEX_COMPONENT_TYPE
    from .orchestration_eject import read_marker

    with post_plan_copy(repo_root, dbt_dir, path, (), ()) as copy:
        location = copy.orchestration_dir
        if (
            not _is_dg_project(location)
            or read_marker(location) is not None
            or not _holds_component(location, DEX_COMPONENT_TYPE)
        ):
            return None, "pre_plan_not_loadable"
        skip_package_install(location)
        scratch = copy.root.parent / "s"
        scratch.mkdir()
        outcome = run_load(location, scratch, timeout=LOAD_TIMEOUT_SECONDS)
        if outcome.timed_out or outcome.returncode != 0:
            return None, "pre_plan_load_failed"
        graph_path = copy.root / PurePosixPath(schedule_path).parent / GRAPH_FILE
        try:
            document = json.loads(graph_path.read_text(encoding="utf-8"))
        except (OSError, UnicodeDecodeError, ValueError):
            return None, "pre_plan_graph_unread"
        split = (
            document.get("scheduled_checks") if isinstance(document, Mapping) else None
        )
        cases = split.get("cases") if isinstance(split, Mapping) else None
        if not isinstance(cases, list):
            return None, "pre_plan_graph_unread"
        return [case for case in cases if isinstance(case, Mapping)], None


def held_out_check(
    document: Mapping[str, Any],
    cases_before: Callable[[], PrePlanCases] | None = None,
    *,
    case_folds: bool | None = None,
) -> LoadCheck:
    """The cases the component recorded in its graph file
    (``scheduled_checks.cases``) read against the code location as it stood
    before the plan (#1886).

    A refusable case the code location did not have before the plan is one
    the plan's edits make, and refuses it, naming each unique id: a case is
    new where its unique id and kind are not among ``cases_before()`` (a
    second load, of the code location with no edit overlaid). Every other
    case is a note. ``cases_before`` is called only where a refusable case is
    recorded. A case variant is a note on Windows alone, and never refuses.
    Where the code location before the plan cannot be judged, each case is
    noted and ``before`` says why. Notes and refusals say what each case does
    under the exclude the component recorded as in force."""

    folds = CASE_FOLDS if case_folds is None else case_folds
    split = document.get("scheduled_checks")
    cases = split.get("cases") if isinstance(split, Mapping) else None
    if not isinstance(split, Mapping) or not isinstance(cases, list):
        return LoadCheck(
            report={
                "held_out_check": {
                    "status": "not_checked",
                    "reason_code": "no_cases_recorded",
                }
            },
            warnings=[
                "the component's graph file records no held-out cases, so the plan "
                "did not check where dbt's tag selection and Dex's held-out rule "
                "disagree"
            ],
        )
    in_force = _tag_in_force(split)
    recorded = [
        case
        for case in cases
        if isinstance(case, Mapping)
        and isinstance(case.get("unique_id"), str)
        and (case.get("kind") != "case_variant" or folds)
    ]
    refusable = [
        c for c in recorded if c.get("refusable") and c.get("kind") != "case_variant"
    ]
    before: dict[str, Any] = {"status": "not_needed"}
    new: list[Mapping[str, Any]] = []
    if refusable:
        found: list[Mapping[str, Any]] | None
        if cases_before is None:
            found, reason = None, "pre_plan_not_loadable"
        else:
            found, reason = cases_before()
        if found is None:
            before = {"status": "not_compared", "reason_code": reason}
        else:
            standing = {(case.get("unique_id"), case.get("kind")) for case in found}
            new = [
                c for c in refusable if (c["unique_id"], c.get("kind")) not in standing
            ]
            before = {"status": "compared"}
    if new:
        raise CodeLocationLoadError(
            "the plan's edits make a test that dbt's tag selection and Dex's "
            "held-out rule read apart, one the code location before the plan "
            "did not have: "
            + "; ".join(_case_line(case, in_force) for case in new)
            + ". Fix it, then plan again"
        )
    exclude = split.get("exclude")
    form = exclude.get("form") if isinstance(exclude, Mapping) else None
    report = {
        "held_out_check": {
            "status": "noted" if recorded else "clean",
            "exclude": form if form in ("tag", "per_test") else None,
            "cases": [
                {"unique_id": case["unique_id"], "kind": case.get("kind")}
                for case in recorded
            ],
            "before": before,
        }
    }
    warnings = [
        f"{_case_line(case, in_force)} (it stands in the project, so the plan "
        "goes ahead)"
        for case in recorded
    ]
    if before["status"] == "not_compared":
        why = _BEFORE_WHY.get(str(before.get("reason_code")), "")
        warnings.append(
            f"no held-out case was told new from standing ({why}), so each is "
            "noted and none refused; see data.orchestration.held_out_check.before"
        )
    return LoadCheck(report=report, warnings=warnings)


def _compare(
    copy: LoadCopy,
    schedule_path: str,
    cases_before: Callable[[], PrePlanCases] | None = None,
    *,
    not_before_ns: int | None = None,
) -> LoadCheck:
    """The comparison after a load that succeeded, or why it was not run, and
    the held-out cases the graph file records read against the plan
    (:func:`held_out_check`)."""

    from .. import graph_check
    from ..dbt_project import load as load_project
    from ..node_ids import NodeIds
    from ..orchestration_templates import DEX_COMPONENT_TYPE
    from ..references import ReferenceIndex
    from .orchestration_eject import read_marker

    location = copy.orchestration_dir
    if read_marker(location) is not None:
        return _not_checked(
            "ejected",
            "the location is ejected, and an ejected location writes no graph file",
        )
    if not _holds_component(location, DEX_COMPONENT_TYPE):
        return _not_checked(
            "no_dex_component",
            "no defs.yaml loads the Dex component (a plain "
            "dagster_dbt.DbtProjectComponent writes no graph file)",
        )
    graph_path = copy.root / PurePosixPath(schedule_path).parent / GRAPH_FILE
    if not graph_path.is_file():
        return _not_checked(
            "graph_not_written",
            f"the load wrote no {GRAPH_FILE} beside {schedule_path} (a write that "
            "failed, or a component whose schedule is elsewhere)",
        )
    try:
        document = json.loads(graph_path.read_text(encoding="utf-8"))
        graph = component_graph(document)
    except (OSError, UnicodeDecodeError, ValueError):
        return _not_checked(
            "graph_unreadable", f"the {GRAPH_FILE} the load wrote does not read"
        )
    schedule_file = copy.root / schedule_path
    if not _built_from(document, schedule_file):
        return _not_checked(
            "schedule_mismatch",
            f"the {GRAPH_FILE} the load wrote was built from a schedule other than "
            f"{schedule_path} (the component names another file), so its "
            "downstream entries are not the ones read here",
        )
    # Refuses where the plan's edits make a case, before any comparison.
    held = held_out_check(document, cases_before)
    # What else each job runs, for the plan's report and the job's price.
    reach = reach_check(document)
    held.report.update(reach.report)
    held.reach = reach.reach

    manifest, reason, why = _copy_manifest(
        copy.dbt_dir, copy.orchestration_dir, not_before_ns=not_before_ns
    )
    if manifest is None:
        # A disabled model is known from the manifest alone: comparing with
        # none would read an edge into it as one the graphs disagree on.
        skipped = _not_checked(str(reason), str(why))
        skipped.report.update(held.report)
        skipped.warnings.extend(held.warnings)
        skipped.reach = held.reach
        return skipped
    view = load_project(copy.dbt_dir, read_manifest=False)
    found = graph_check.compare_project(view, manifest=manifest, graph=graph)
    rows = graph_disagreements(found)

    files = {path: source.content for path, source in view.files.items()}
    ids = NodeIds.from_files(files, view.model_paths, package=view.project_name)
    if manifest is not None:
        ids = ids.merge(NodeIds.from_manifest(manifest))
    index_side = graph_check.from_index(ReferenceIndex(view))
    graph_side = graph_check.from_graph_file(graph, ids)
    try:
        text = schedule_file.read_text(encoding="utf-8")
    except (OSError, UnicodeDecodeError):
        text = None
    refused = _refused_by(_downstream_entries(text), rows, index_side, graph_side, ids)
    if refused:
        raise CodeLocationLoadError(
            "the derived schedule would run on a graph other than the one it was "
            "derived on: "
            + "; ".join(
                f"the downstream entry for model {name} is reached through an edge "
                f"one graph holds and the other does not ({_describe(row)})"
                for name, row in refused
            )
            + ". Fix the ref() or the version the edge names, then plan again"
        )
    report: dict[str, Any] = {
        "graph_check": {
            "status": "agree" if found.agrees else "disagree",
            "counts": found.counts(),
        },
        "graph_disagreements": rows,
    }
    if found.limits:
        report["graph_check"]["limits"] = list(found.limits)
    report.update(held.report)
    warnings: list[str] = list(held.warnings)
    if rows:
        warnings.append(
            f"the component's graph and the derivation's disagree on {len(rows)} "
            "entr" + ("y" if len(rows) == 1 else "ies") + ", none reaching a "
            "downstream entry; listed under data.orchestration.graph_disagreements"
        )
    return LoadCheck(report=report, warnings=warnings, reach=held.reach)


def _component_target_paths(location: Path) -> list[str]:
    """Each ``project.target_path`` a Dex component of ``location`` names: the
    folder its dbt parse writes the manifest into, relative to the dbt project."""

    from ..orchestration_templates import DEX_COMPONENT_TYPE

    found: list[str] = []
    for document in _component_documents(location, DEX_COMPONENT_TYPE):
        attributes = document.get("attributes")
        project = attributes.get("project") if isinstance(attributes, Mapping) else None
        named = project.get("target_path") if isinstance(project, Mapping) else None
        if isinstance(named, str) and named.strip() and named.strip() not in found:
            found.append(named.strip())
    return found


def manifest_folders(dbt_dir: Path, location: Path) -> list[str]:
    """Where the load's dbt parse writes its manifest, relative to the dbt
    project: each ``project.target_path`` a Dex component names, else
    ``target``. dagster-dbt's ``DbtProject`` defaults ``target_path`` to
    ``target`` and passes it to the parse as ``DBT_TARGET_PATH``, which
    overrides ``dbt_project.yml``'s ``target-path``, so that setting never
    decides where the load writes."""

    named = _component_target_paths(location)
    if named:
        return named
    return ["target"]


def _copy_manifest(
    dbt_dir: Path, location: Path, *, not_before_ns: int | None = None
) -> tuple[dict[str, Any] | None, str | None, str | None]:
    """The manifest this load wrote inside the copy, or ``None`` with a reason
    code and why. The folders it can be written to are left out of the copy,
    and post-plan target folders are cleared before the load, so a manifest
    found there and not predating the load is this load's."""

    folders = manifest_folders(dbt_dir, location)
    if len(folders) > 1:
        return (
            None,
            "manifest_ambiguous",
            (
                "the Dex components name more than one project.target_path, so the "
                "manifest the comparison would read is not one"
            ),
        )
    folder = Path(folders[0]).expanduser()
    root = dbt_dir.resolve()
    path = (dbt_dir / folder / "manifest.json").resolve()
    if folder.is_absolute() or not _inside(path, root):
        return (
            None,
            "manifest_outside_copy",
            (
                f"the manifest's folder ({folders[0]}) is outside the copy the load "
                "ran in, so no manifest there is this load's"
            ),
        )
    try:
        file_stat = path.stat()
    except OSError:
        return (
            None,
            "manifest_not_written",
            (f"the load wrote no manifest the comparison can read in {folders[0]}"),
        )
    if not_before_ns is not None and file_stat.st_mtime_ns < not_before_ns:
        return (
            None,
            "manifest_not_written",
            (f"the load wrote no manifest the comparison can read in {folders[0]}"),
        )
    try:
        loaded = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, ValueError):
        loaded = None
    if not isinstance(loaded, dict):
        return (
            None,
            "manifest_not_written",
            (f"the load wrote no manifest the comparison can read in {folders[0]}"),
        )
    return loaded, None, None


def _built_from(document: Mapping[str, Any], schedule_file: Path) -> bool:
    """Whether the graph file names ``schedule_file`` as what the component
    applied: the same file name, and the digest of its bytes."""

    recorded = document.get("schedule")
    if not isinstance(recorded, Mapping):
        return False
    try:
        digest = hashlib.sha256(schedule_file.read_bytes()).hexdigest()
    except OSError:
        return False
    return (
        recorded.get("file") == schedule_file.name and recorded.get("sha256") == digest
    )


#: The files a Dagster component is defined in.
COMPONENT_FILES = ("defs.yaml", "defs.yml", "component.yaml")


def _component_files(location: Path) -> list[Path]:
    found: list[Path] = []
    wanted = set(COMPONENT_FILES)
    for dirpath, dirnames, filenames in os.walk(location):
        dirnames[:] = sorted(d for d in dirnames if not _skipped(d))
        base = Path(dirpath)
        found.extend(base / name for name in filenames if name in wanted)
    return sorted(found)


def skip_package_install(location: Path) -> list[str]:
    """Give each dbt project component under ``location`` (in the copy)
    ``project.install_deps: false``, so its load parses the packages
    ``dbt_packages/`` holds and fetches none. Returns the files changed,
    relative to ``location``. A file that does not read is left as it is,
    for the load to refuse."""

    changed: list[str] = []
    if not location.is_dir():
        return changed
    for path in _component_files(location):
        try:
            documents = list(yaml.safe_load_all(path.read_text(encoding="utf-8")))
        except (OSError, UnicodeDecodeError, yaml.YAMLError):
            continue
        touched = False
        for document in documents:
            if not isinstance(document, dict):
                continue
            if document.get("type") not in DBT_PROJECT_COMPONENTS:
                continue
            attributes = document.get("attributes")
            if not isinstance(attributes, dict):
                continue
            project = attributes.get("project")
            if isinstance(project, str):
                attributes["project"] = {"project_dir": project, "install_deps": False}
                touched = True
            elif isinstance(project, dict) and project.get("install_deps") is not False:
                project["install_deps"] = False
                touched = True
        if touched:
            path.write_text(
                yaml.safe_dump_all(documents, sort_keys=False),
                encoding="utf-8",
            )
            changed.append(path.relative_to(location).as_posix())
    return changed


def _is_dg_project(location: Path) -> bool:
    """Whether ``location`` is a project ``dg`` loads: a ``dg.toml``, or a
    ``pyproject.toml`` holding a ``[tool.dg]`` table."""

    import tomllib

    if (location / "dg.toml").is_file():
        return True
    pyproject = location / "pyproject.toml"
    if not pyproject.is_file():
        return False
    try:
        document = tomllib.loads(pyproject.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, tomllib.TOMLDecodeError):
        return False
    tool = document.get("tool")
    return isinstance(tool, dict) and isinstance(tool.get("dg"), dict)


def _component_documents(
    location: Path, component_type: str
) -> list[Mapping[str, Any]]:
    """Every component document of ``component_type`` under ``location``."""

    found: list[Mapping[str, Any]] = []
    if not location.is_dir():
        return found
    for path in _component_files(location):
        try:
            documents = list(yaml.safe_load_all(path.read_text(encoding="utf-8")))
        except (OSError, UnicodeDecodeError, yaml.YAMLError):
            continue
        found.extend(
            d
            for d in documents
            if isinstance(d, Mapping) and d.get("type") == component_type
        )
    return found


def _holds_component(location: Path, component_type: str) -> bool:
    return bool(_component_documents(location, component_type))


# --- the check ----------------------------------------------------------------------


def _edited_digests(
    repo_root: Path,
    dbt_dir: Path,
    dbt_edits: Sequence[PlanEdit],
    orchestration_edits: Sequence[PlanEdit],
) -> dict[str, str | None]:
    """Each file the plan edits, by its repository-relative path: the digest
    of its bytes, or ``None`` where it is absent."""

    repo = Path(repo_root)
    out: dict[str, str | None] = {}
    places = [(Path(dbt_dir) / e.path, e.path) for e in dbt_edits]
    places += [(repo / e.path, e.path) for e in orchestration_edits]
    for place, edited in places:
        try:
            name = place.absolute().relative_to(repo.absolute()).as_posix()
        except ValueError:
            name = edited
        try:
            out[name] = hashlib.sha256(place.read_bytes()).hexdigest()
        except OSError:
            out[name] = None
    return out


def _refuse_moved(was: Mapping[str, str | None], now: Mapping[str, str | None]) -> None:
    """Refuses the plan where a file it edits changed between two digest
    reads around a load (#1825): the plan would pin the new text, though the
    load read the earlier one."""

    moved = sorted(name for name in was if was[name] != now.get(name))
    if moved:
        raise CodeLocationLoadError(
            f"{', '.join(moved)} changed while the code location was loading, "
            "so the load read an earlier text than the plan would pin; the plan "
            "is not stored. Plan again"
        )


def _require_dagster(path: str) -> None:
    from ..dagster_dependency import (
        INSTALL_COMMAND,
        DagsterDependencyError,
        missing_distributions,
    )

    missing = missing_distributions()
    if missing or not dg_executable().is_file():
        named = ", ".join(missing) if missing else f"dg ({dg_executable().name})"
        raise DagsterDependencyError(
            f"transform plan loads the code location at {path} with `dg check "
            f"defs`, and this install lacks the [dagster] extra ({named}): install "
            f'"exmergo-dex-core[dagster]" (for uv tools, run `{INSTALL_COMMAND}` '
            "with your existing extras), or pass --no-parse to store the plan "
            "without the load check"
        )


def check_code_location(
    engine: Any,
    dbt_edits: Sequence[PlanEdit],
    orchestration_edits: Sequence[PlanEdit],
    *,
    no_parse: bool,
) -> LoadCheck:
    """Load the code location as the plan leaves it, and compare the graphs.

    Raises :class:`CodeLocationLoadError` where the load fails or a
    ``downstream`` entry's reaching edges disagree, and
    :class:`~..dagster_dependency.DagsterDependencyError` where the
    ``[dagster]`` extra is missing."""

    from .orchestration_edits import SCHEDULE_FILE
    from .orchestration_jobs_plan import JobReach

    path = engine.config.orchestration.path
    if no_parse:
        return LoadCheck(
            report={
                "load": {"status": "not_run", "reason_code": "no_parse"},
                "graph_check": {"status": "not_checked", "reason_code": "no_parse"},
                "held_out_check": {
                    "status": "not_checked",
                    "reason_code": "no_parse",
                },
                "job_reach": {"status": "not_checked", "reason_code": "no_parse"},
            },
            warnings=[
                "dg check defs not run: the plan was stored with no_parse, so the "
                f"code location at {path} was not loaded as the plan leaves it, and "
                "the derivation's graph was not compared with the component's"
            ],
            reach=JobReach.unread(
                "no_parse",
                "the plan was stored with no_parse, so the code location was not "
                "loaded",
            ),
        )
    _require_dagster(path)
    repo_root = Path(engine.require_repo_root("loading the code location"))
    dbt_dir = Path(engine.project_dir())
    # The window the load opens: a file the plan edits that changes between
    # the copy and the end of the load would be pinned by `_make_plan` as it
    # then reads, though the load read the earlier text. The gap from the
    # plan's first read to the copy is older than this check (#1825).
    before = _edited_digests(repo_root, dbt_dir, dbt_edits, orchestration_edits)
    schedule_path = f"{path}/{SCHEDULE_FILE}"
    with post_plan_copy(
        repo_root, dbt_dir, path, dbt_edits, orchestration_edits
    ) as copy:
        if not _is_dg_project(copy.orchestration_dir):
            raise CodeLocationLoadError(
                f"there is no Dagster project at {path} (orchestration.path) to "
                "load: no pyproject.toml with a [tool.dg] table, and no dg.toml. "
                "`dex transform init --orchestrator dagster` writes one"
            )
        # dagster-dbt runs `dbt deps` at every load where packages are
        # declared, and the load is offline: the copy's components prepare
        # from the packages the tree has installed in `dbt_packages/`.
        without_deps = skip_package_install(copy.orchestration_dir)
        scratch = copy.root.parent / "s"
        scratch.mkdir()
        marker = scratch / ".load_started"
        marker.write_bytes(b"")
        started_ns = marker.stat().st_mtime_ns
        marker.unlink()
        outcome = run_load(
            copy.orchestration_dir, scratch, timeout=LOAD_TIMEOUT_SECONDS
        )
        after = _edited_digests(repo_root, dbt_dir, dbt_edits, orchestration_edits)
        _refuse_moved(before, after)
        if outcome.timed_out:
            raise CodeLocationLoadError(
                f"the code location at {path} did not load within the "
                f"{LOAD_TIMEOUT_SECONDS:g}s cap `dg check defs` runs under, and was "
                "stopped; the plan is not stored"
            )
        if outcome.returncode != 0:
            reason = read_reason(outcome.output, copy.root)
            raise CodeLocationLoadError(
                f"the code location at {path} does not load as the plan leaves it: "
                f"{reason}"
            )
        compared = _compare(
            copy,
            schedule_path,
            cases_before=lambda: pre_plan_cases(
                repo_root, dbt_dir, path, schedule_path
            ),
            not_before_ns=started_ns,
        )
        # The second load (`pre_plan_cases`, run where the graph records a
        # refusable case) opens the same window again: a save during it is
        # read here, against the digests the first load left.
        _refuse_moved(
            after, _edited_digests(repo_root, dbt_dir, dbt_edits, orchestration_edits)
        )
        report = {"load": {"status": "loaded", "command": "dg check defs"}}
        if without_deps:
            report["load"]["dbt_deps"] = "not_run"
        report.update(compared.report)
        warnings = list(compared.warnings)
        if copy.skipped_links:
            report["load"]["skipped_links"] = sorted(copy.skipped_links)
            warnings.append(
                "the load's copy left out links pointing outside the repository: "
                + ", ".join(sorted(copy.skipped_links))
            )
        return LoadCheck(report=report, warnings=warnings, reach=compared.reach)


def attach(result: Any, check: LoadCheck | None) -> Any:
    """The check's report under ``data.orchestration``, and its warnings."""

    if check is None:
        return result
    merged = dict(result.orchestration or {})
    merged.update(check.report)
    result.orchestration = merged
    result.warnings.extend(check.warnings)
    return result
