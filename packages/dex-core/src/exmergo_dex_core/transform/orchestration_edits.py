"""The `orchestration_yml` edit kind: where it may write, and what it holds (#1721).

An orchestration project (``orchestration.path`` in ``.dex/config.yml``) sits
beside the dbt project, not inside it, so its edits cannot be placed by the dbt
project's path families. This module is their containment instead, and every
route that writes a plan (``transform apply``, ``apply --plan-file``) asks it,
as the planner does:

- A path is written from the repository root, ``orchestration/dex_schedule.yml``
  for the default ``path``, so a plan carrying it reads the same in every
  checkout.
- Two shapes of file, and only YAML: ``dex_schedule.yml`` at the orchestration
  project's root, and a ``defs.yaml`` under ``src/<name>/defs/``, at any depth
  there. Any other path, any Python file, and any path that reaches its file
  through a symbolic link is refused, and so is a path naming an existing
  folder or file in another spelling than its folder lists (#1942), which a
  disk that ignores case or Unicode normalisation would write into.
- A ``dex_schedule.yml`` is a generated declaration that nothing renders, so a
  ``{{`` in it refuses the plan, naming the line. Each file must be YAML whose
  documents are mappings.

Orchestration off (``orchestration.vendor`` unset) is no surface at all, and an
``orchestration_yml`` edit is refused naming the setting.

What a ``defs.yaml`` holds is not refused here: ``transform classify`` reads it
by allowlist (:mod:`exmergo_dex_core.orchestration_templates`), and the Dex
component refuses to load what that rule refuses.
"""

from __future__ import annotations

import contextlib
import os
import re
import secrets
import shutil
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path, PurePosixPath
from typing import Any

import yaml

from ..dbt_project import write_project_file
from ..diffs import file_diff
from ..edits import ApplyResult, Conflict, EditOp, content_hash
from .orchestration_load_check import _is_link
from .plans import EditKind, PlanError

__all__ = [
    "SCHEDULE_FILE",
    "OrchestrationSurface",
    "admit_orchestration_edit",
    "orchestration_surface",
]

#: The schedule file, at the orchestration project's root.
SCHEDULE_FILE = "dex_schedule.yml"

#: A ``defs.yaml`` under ``src/<name>/defs/``, at any depth below ``defs/``.
_DEFS_YAML = re.compile(
    r"src/[A-Za-z_][A-Za-z0-9_]*/defs(?:/[A-Za-z0-9_][A-Za-z0-9_.\-]*)*/defs\.yaml"
)


#: The names Windows reserves for devices, with or without an extension
#: (``CON``, ``nul``, ``com1.d``), in any case.
_WINDOWS_DEVICES = frozenset(
    {"CON", "PRN", "AUX", "NUL"}
    | {f"{port}{n}" for port in ("COM", "LPT") for n in range(10)}
)


def _windows_cannot_hold(part: str) -> bool:
    """Whether Windows reads the path segment ``part`` as something other
    than a folder or file of that name: a device, or a name ending in a dot,
    which it drops."""

    return part.endswith(".") or part.split(".", 1)[0].upper() in _WINDOWS_DEVICES


def _aliased_part(root: Path, parts: tuple[str, ...]) -> int | None:
    """The index of the first of ``parts``, walked down from ``root``, that
    names an existing folder or file its folder lists under another spelling,
    or None where every part that exists is listed exactly as written (#1942).

    A disk that ignores case (macOS and Windows by default, a casefolded
    folder on Linux) opens ``Y`` as the ``y`` it holds, and one that ignores
    Unicode normalisation (macOS, a casefolded folder on Linux) opens a
    composed accent as the decomposed one it holds. ``Path.resolve()`` keeps
    the requested spelling on macOS and Linux, so only the folder's own
    listing tells the two names apart there. A part that does not exist yet
    is a name of its own on every disk, and nothing below it exists.

    A part that is a symbolic link or a junction ends the walk unlisted,
    and None is returned: it may lead out of the repository, and the
    caller's link check refuses it whatever the folder there holds (#1970).
    One that loops, or cannot be read, is refused as a folder that cannot
    be listed.

    A folder that exists and cannot be listed is refused: what it holds
    cannot be told apart from an alias. On a Mac OS Extended (HFS+) volume,
    which stores every name decomposed, a part written with a composed
    accent is refused even where it was created with one, since the folder
    lists it decomposed; APFS, macOS's default, keeps the spelling given."""

    folder = root
    for index, part in enumerate(parts):
        try:
            if index and _is_link(folder):
                # Followed only to find it loops or cannot be read; a link
                # that leads anywhere is the caller's to refuse.
                folder.stat()
                return None
            listed = {entry.name for entry in folder.iterdir()}
        except (FileNotFoundError, NotADirectoryError):
            # Not a folder, or a link to nothing: what it holds is refused by
            # the caller, and there is no name below it to alias.
            return None
        except OSError:
            raise PlanError(
                f"'{folder.relative_to(root).as_posix()}' cannot be listed, so "
                "an orchestration_yml edit cannot tell a name in it from one "
                "the disk reads as another; make it readable"
            ) from None
        if part not in listed:
            if not os.path.lexists(folder / part):
                return None
            return index
        folder = folder / part
    return None


@dataclass(frozen=True)
class CurrentFile:
    """A file as it reads on disk, in the shape the planner pins against."""

    content: str
    sha256: str


@dataclass(frozen=True)
class OrchestrationSurface:
    """The orchestration project an ``orchestration_yml`` edit may write into:
    ``path`` under ``repo_root``, as ``orchestration.path`` names it."""

    repo_root: Path
    path: str

    @property
    def base(self) -> Path:
        return self.repo_root / self.path

    def contained(self, rel_path: str) -> Path:
        """The file ``rel_path`` names, or a refusal saying why it may not be
        written. ``rel_path`` is written from the repository root."""

        if "\\" in rel_path or rel_path.startswith("/") or Path(rel_path).is_absolute():
            raise PlanError(
                f"an orchestration_yml edit's path is written from the repository "
                f"root with forward slashes, got '{rel_path}'"
            )
        parts = tuple(rel_path.split("/"))
        if any(part in ("", ".", "..") for part in parts):
            raise PlanError(
                "an orchestration_yml edit's path holds no '.', '..' or empty "
                f"segment, got '{rel_path}'"
            )
        prefix = PurePosixPath(self.path).parts
        if tuple(parts[: len(prefix)]) != prefix or len(parts) == len(prefix):
            raise PlanError(
                f"an orchestration_yml edit must live under orchestration.path "
                f"('{self.path}'), got '{rel_path}'"
            )
        inner = "/".join(parts[len(prefix) :])
        if inner != SCHEDULE_FILE and not _DEFS_YAML.fullmatch(inner):
            raise PlanError(
                f"'{rel_path}' is not a file an orchestration_yml edit writes: it "
                f"writes {self.path}/{SCHEDULE_FILE} and a defs.yaml under "
                f"{self.path}/src/<name>/defs/, and no other file, Python included"
            )
        # Every segment, orchestration.path's own included: a configured root
        # spelled `orch.` names another folder on Windows too.
        unportable = next((part for part in parts if _windows_cannot_hold(part)), None)
        if unportable is not None:
            # Refused on every platform: a plan applies in any checkout, and a
            # folder named for a device, or ending in a dot, is not a folder
            # on Windows (`CON` is the console, `y.` is `y`).
            raise PlanError(
                f"'{rel_path}' holds '{unportable}', a name Windows reserves for "
                "a device or cannot hold as written; an orchestration_yml edit's "
                "path names the same file on every platform"
            )
        aliased = _aliased_part(self.repo_root, parts)
        if aliased is not None and aliased < len(prefix):
            raise PlanError(
                f"orchestration.path ('{self.path}') names '{parts[aliased]}', "
                "which the disk opens as an entry its folder lists under another "
                "spelling: spelled in another case than on disk, or in another "
                "Unicode normalisation. Spell orchestration.path in "
                ".dex/config.yml as the folder above it lists it"
            )
        if aliased is not None:
            raise PlanError(
                f"'{rel_path}' names '{parts[aliased]}', which the disk opens as "
                "an entry its folder lists under another spelling: spelled in "
                "another case than on disk, or in another Unicode normalisation. "
                "An orchestration_yml edit writes the file at its own path, never "
                "into one that a disk reads as the same name"
            )
        # The checks below follow links and junctions. Their case clause is a
        # backstop now: Windows' resolve() still spells an existing folder as
        # it is on disk, should one appear between the listing and here.
        lexical = self.base.joinpath(*parts[len(prefix) :])
        unresolved = (
            f"'{rel_path}' cannot be resolved: a symbolic link or a junction "
            "on the way loops or cannot be read. An orchestration_yml edit "
            "writes through no link"
        )
        try:
            base = self.base.resolve()
            repo = self.repo_root.resolve()
        except (OSError, RuntimeError):
            # A link loop: RuntimeError on Python 3.11, OSError after it.
            raise PlanError(unresolved) from None
        spelled = repo.joinpath(*PurePosixPath(self.path).parts)
        # Compared by parts, which compare case-sensitively everywhere: a
        # Windows `Path` compares without case, and there `resolve()` spells
        # an existing folder as it is on disk.
        if base.parts != spelled.parts and base != repo and repo in base.parents:
            raise PlanError(
                f"orchestration.path ('{self.path}') does not resolve to its own "
                "path: a symbolic link or a junction at it or a folder above it, "
                "or a folder spelled in another case than on disk. An "
                "orchestration_yml edit writes through no link"
            )
        if base == repo or repo not in base.parents:
            raise PlanError(
                f"orchestration.path ('{self.path}') resolves outside the "
                "repository, through a symbolic link or a junction; an "
                "orchestration_yml edit writes inside the repository only"
            )
        try:
            # Below the root checks: a root that links out is refused as one,
            # whatever the folder there holds.
            resolved = lexical.resolve()
        except (OSError, RuntimeError):
            raise PlanError(unresolved) from None
        try:
            reached = resolved.relative_to(base).as_posix()
        except ValueError:
            reached = None
        if reached != inner:
            raise PlanError(
                f"'{rel_path}' does not resolve to its own path"
                + ("" if reached is not None else ", out of orchestration.path")
                + ": a symbolic link or a junction on the way, or a folder "
                "spelled in another case than on disk. An orchestration_yml "
                "edit writes the file at its own path"
            )
        return lexical

    def read(self, rel_path: str) -> CurrentFile | None:
        """``rel_path``'s current content, or None where there is nothing at
        it. Something there that is not a file, or a file where a folder on
        the way should be, is refused: a write would fail there, after the
        rest of the plan was written."""

        target = self.contained(rel_path)
        if not target.is_file():
            base = self.base
            blocked = next(
                (
                    at
                    for at in (target, *target.parents)
                    if (at == base or base in at.parents)
                    and at.exists()
                    and not (at.is_dir() if at != target else at.is_file())
                ),
                None,
            )
            if blocked is not None:
                where = (
                    "is not a file"
                    if blocked == target
                    else f"needs the folder '{blocked.relative_to(base).as_posix()}', "
                    "which is not a folder"
                )
                raise PlanError(
                    f"'{rel_path}' {where}; an orchestration_yml edit writes a file "
                    "at its own path"
                )
            return None
        try:
            content = target.read_text(encoding="utf-8")
        except UnicodeDecodeError:
            raise PlanError(f"'{rel_path}' is not UTF-8 text") from None
        return CurrentFile(content=content, sha256=content_hash(content))


def orchestration_surface(
    config: Any, repo_root: Path | str
) -> OrchestrationSurface | None:
    """The surface ``config`` names, or None where orchestration is off."""

    orchestration = getattr(config, "orchestration", None)
    if orchestration is None or not getattr(orchestration, "vendor", None):
        return None
    return OrchestrationSurface(repo_root=Path(repo_root), path=orchestration.path)


def require_surface(surface: OrchestrationSurface | None) -> OrchestrationSurface:
    if surface is None:
        raise PlanError(
            "an orchestration_yml edit writes into the orchestration project, and "
            "orchestration is off here: set orchestration.vendor (and, if it is "
            "not 'orchestration', orchestration.path) in .dex/config.yml"
        )
    return surface


def admit_orchestration_edit(edit: Any, surface: OrchestrationSurface | None) -> None:
    """Every check that can refuse one ``orchestration_yml`` edit at plan time:
    where it writes, then, for an upsert, whether its content is what the file
    promises. Writes nothing."""

    if edit.kind is not EditKind.ORCHESTRATION_YML:  # pragma: no cover - caller's job
        raise PlanError(f"'{edit.path}' is not an orchestration_yml edit")
    surface = require_surface(surface)
    surface.contained(edit.path)
    if edit.new_content is None:
        return
    name = PurePosixPath(edit.path).name
    if name == SCHEDULE_FILE:
        for number, line in enumerate(edit.new_content.splitlines(), start=1):
            if "{{" in line:
                raise PlanError(
                    f"{edit.path}: line {number} holds '{{{{'; the schedule file is "
                    "a declaration nothing renders, so it holds no template"
                )
    from ..orchestration_templates import (
        MAX_EXPANDED_VALUES,
        MAX_NESTING_DEPTH,
        load_documents,
    )

    try:
        # Bounded before anything is built: a chain of merge keys costs
        # exponential work to construct, and a deep nest exhausts the parser.
        loaded = load_documents(edit.new_content)
    except yaml.YAMLError as error:
        mark = getattr(error, "problem_mark", None)
        where = f"line {mark.line + 1}: " if mark is not None else ""
        raise PlanError(f"{edit.path}: {where}not YAML") from None
    reasons = {
        "alias_cycle": "a value contains itself through a YAML alias",
        "too_large": f"YAML aliases expand it past {MAX_EXPANDED_VALUES} values",
        "too_deep": f"it nests deeper than {MAX_NESTING_DEPTH} levels",
    }
    for _document, unbounded in loaded:
        if unbounded is not None:
            # Dagster's own parse of a defs.yaml expands every alias before
            # any component code runs, so the plan is where Dex can refuse.
            raise PlanError(
                f"{edit.path}: {reasons[unbounded.code]}; an orchestration "
                "file is a tree, and far smaller"
            )
    documents = [document for document, _ in loaded]
    if not documents or not all(isinstance(d, dict) for d in documents):
        raise PlanError(f"{edit.path}: each document is a YAML mapping")
    refuse_shown_credentials(edit.path, edit.new_content, "the proposed content")


def refuse_shown_credentials(rel_path: str, content: str | None, side: str) -> None:
    """Refuse an orchestration file whose store options hold a credential
    before either side of it reaches a diff, naming where and never what (#1721).

    The rule is the one the Dex component refuses to load by
    (:func:`~exmergo_dex_core.orchestration_templates.store_credential_problem`),
    so a store that reads its secret from an ``*_env`` variable is shown as
    usual. ``side`` says which side holds it. Text that is not YAML, or whose
    YAML is past the expansion bounds, holds no store this can read, and
    planning refuses the proposed side of it on its own."""

    if content is None:
        return
    from ..orchestration_templates import load_documents, store_options_problem

    try:
        loaded = load_documents(content)
    except yaml.YAMLError:
        return
    for document, _unbounded in loaded:
        problem = store_options_problem(document)
        if problem is not None:
            raise PlanError(
                f"{rel_path}: {side} holds a credential: {problem}. Nothing "
                "showing it enters the plan's diff"
            )


def write_with_orchestration(
    edits: list[Any],
    surface: OrchestrationSurface | None,
    *,
    confirmed: bool,
    write_rest: Callable[[list[Any]], ApplyResult],
    rest_conflicts: Callable[[list[Any]], ApplyResult] | None = None,
) -> ApplyResult:
    """Write a plan whose edits may include ``orchestration_yml`` ones.

    The orchestration files are staged first, with the hash check every writer
    makes: a file edited since planning is a conflict, an edit already on disk
    is a no-op, and a delete of a file already gone is one too. A conflict on
    either side, unconfirmed, writes nothing on either. ``write_rest`` writes
    the other edits, as the plan's own writer does, and ``rest_conflicts``
    reads, without writing, the conflicts and diffs it would report: an
    unconfirmed conflict here lists both sides', so a confirmation never
    covers a conflict nobody was shown.

    Neither side shows a file whose store options hold a credential: the file
    as it reads now is held to the rule the plan held it to.

    The orchestration files are written beside their paths, and deleted ones
    moved aside, before ``write_rest`` writes anything, and moved into place
    after it: a folder that refuses the write refuses the whole plan with
    nothing written, and a conflict ``write_rest`` reports undoes the staging.
    """

    ours = [e for e in edits if getattr(e, "kind", None) is EditKind.ORCHESTRATION_YML]
    rest = [
        e for e in edits if getattr(e, "kind", None) is not EditKind.ORCHESTRATION_YML
    ]
    if not ours:
        return write_rest(rest)
    surface = require_surface(surface)

    staged: list[tuple[Path, Any]] = []
    conflicts: list[Conflict] = []
    diffs: list[dict[str, Any]] = []
    for edit in ours:
        target = surface.contained(edit.path)
        found = surface.read(edit.path)
        current = None if found is None else found.content
        if edit.op is EditOp.DELETE and current is None:
            continue
        if edit.op is EditOp.UPSERT and current == edit.new_content:
            continue
        found_hash = None if found is None else found.sha256
        if found_hash != edit.old_content_hash:
            conflicts.append(
                Conflict(
                    path=edit.path,
                    expected_sha256=edit.old_content_hash,
                    found_sha256=found_hash,
                )
            )
        # The file as it reads now may have gained a credential since the plan
        # was made, and this diff shows it.
        refuse_shown_credentials(edit.path, current, "the file on disk")
        diffs.append(file_diff(edit.path, current, edit.new_content))
        staged.append((target, edit))

    if conflicts and not confirmed:
        theirs = rest_conflicts(rest) if rest and rest_conflicts else ApplyResult()
        return ApplyResult(
            written=[],
            diffs=[*theirs.diffs, *diffs],
            conflicts=[*theirs.conflicts, *conflicts],
        )
    # Staged on disk before the other side writes anything: each new content
    # written beside its file, each deleted file moved aside. A folder that
    # cannot be written, or a file in a folder's place, fails here, with the
    # dbt project untouched; what remains after the dbt write is a rename in a
    # folder already written to.
    prepared = _prepare(staged)
    try:
        result = write_rest(rest) if rest else ApplyResult()
    except BaseException:
        prepared.undo()
        raise
    if result.conflicts and not result.written:
        prepared.undo()
        return ApplyResult(
            written=[],
            diffs=[*result.diffs, *diffs],
            conflicts=[*result.conflicts, *conflicts],
        )
    written = list(result.written)
    written.extend(prepared.commit())
    return ApplyResult(
        written=written,
        diffs=[*result.diffs, *diffs],
        conflicts=[*result.conflicts, *conflicts],
    )


def dbt_conflicts(edits: list[Any], project: Path) -> ApplyResult:
    """The conflicts and diffs ``dbt_project.write_edits`` would report for
    ``edits``, read without writing anything: each file re-hashed against the
    hash the plan pinned, an edit already on disk and a delete of a file
    already gone left out. Nothing is returned for a path the dbt project
    does not contain, which ``write_edits`` refuses on its own."""

    from ..dbt_project import (
        DbtProjectError,
        case_only_renames,
        contained_path,
        load,
        stage_action,
    )

    if not edits:
        return ApplyResult()
    try:
        view = load(project, read_manifest=False)
    except DbtProjectError:
        return ApplyResult()
    # The writer's own rule, case-only renames included: their create reads the
    # renamed file on a case-insensitive disk, which is no conflict (#981).
    renames = case_only_renames(edits)
    conflicts: list[Conflict] = []
    diffs: list[dict[str, Any]] = []
    for edit in edits:
        try:
            target = contained_path(project, edit.path, view)
        except DbtProjectError:
            continue
        current = target.read_text(encoding="utf-8") if target.is_file() else None
        if stage_action(edit, current, renames) == "conflict":
            found = None if current is None else content_hash(current)
            conflicts.append(
                Conflict(
                    path=edit.path,
                    expected_sha256=edit.old_content_hash,
                    found_sha256=found,
                )
            )
            diffs.append(file_diff(edit.path, current, edit.new_content))
    return ApplyResult(conflicts=conflicts, diffs=diffs)


@dataclass
class _Prepared:
    """Orchestration writes staged on disk, to commit once the rest of the
    plan is written, or to undo where it is not."""

    #: (target, edit, aside): an upsert's new content written at ``aside``, or
    #: a deleted file moved to ``aside``.
    files: list[tuple[Path, Any, Path]]
    #: The folders made for them, outermost first.
    folders: list[Path]

    def undo(self) -> None:
        """Put every staged file back as it was, best effort."""

        for target, edit, aside in reversed(self.files):
            with contextlib.suppress(OSError):
                if edit.op is EditOp.DELETE:
                    aside.replace(target)
                else:
                    aside.unlink(missing_ok=True)
        for folder in reversed(self.folders):
            with contextlib.suppress(OSError):
                folder.rmdir()
        self.files, self.folders = [], []

    def commit(self) -> list[str]:
        """Move each staged file into place; the paths written."""

        written: list[str] = []
        for index, (target, edit, aside) in enumerate(self.files):
            if edit.op is EditOp.DELETE:
                # Moved aside already: the file is gone from its path.
                with contextlib.suppress(OSError):
                    aside.unlink(missing_ok=True)
            else:
                try:
                    aside.replace(target)
                except OSError:
                    _Prepared(files=self.files[index:], folders=[]).undo()
                    raise
            written.append(edit.path)
        return written


def _aside(target: Path) -> Path:
    return target.with_name(f".{target.name}.dex-{secrets.token_hex(4)}.tmp")


def _prepare(staged: list[tuple[Path, Any]]) -> _Prepared:
    """Stage ``staged`` beside the files it writes, or raise with nothing of it
    left on disk."""

    prepared = _Prepared(files=[], folders=[])
    try:
        for target, edit in staged:
            aside = _aside(target)
            if edit.op is EditOp.DELETE:
                target.replace(aside)
                prepared.files.append((target, edit, aside))
            else:
                missing: list[Path] = []
                folder = target.parent
                while not folder.exists():
                    missing.append(folder)
                    folder = folder.parent
                for folder in reversed(missing):
                    folder.mkdir()
                    prepared.folders.append(folder)
                prepared.files.append((target, edit, aside))
                write_project_file(aside, edit.new_content)
                if target.is_file():
                    shutil.copymode(target, aside)
    except BaseException:
        prepared.undo()
        raise
    return prepared
