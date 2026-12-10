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
  through a symbolic link is refused.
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

import re
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path, PurePosixPath
from typing import Any

import yaml

from ..dbt_project import write_project_file
from ..diffs import file_diff
from ..edits import ApplyResult, Conflict, EditOp, content_hash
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
        unportable = next(
            (part for part in parts[len(prefix) :] if _windows_cannot_hold(part)),
            None,
        )
        if unportable is not None:
            # Refused on every platform: a plan applies in any checkout, and a
            # folder named for a device, or ending in a dot, is not a folder
            # on Windows (`CON` is the console, `y.` is `y`).
            raise PlanError(
                f"'{rel_path}' holds '{unportable}', a name Windows reserves for "
                "a device or cannot hold as written; an orchestration_yml edit's "
                "path names the same file on every platform"
            )
        lexical = self.base.joinpath(*parts[len(prefix) :])
        base = self.base.resolve()
        repo = self.repo_root.resolve()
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
        resolved = lexical.resolve()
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
        """``rel_path``'s current content, or None where there is no file."""

        target = self.contained(rel_path)
        if not target.is_file():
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
    try:
        documents = list(yaml.safe_load_all(edit.new_content))
    except yaml.YAMLError as error:
        mark = getattr(error, "problem_mark", None)
        where = f"line {mark.line + 1}: " if mark is not None else ""
        raise PlanError(f"{edit.path}: {where}not YAML") from None
    if not documents or not all(isinstance(d, dict) for d in documents):
        raise PlanError(f"{edit.path}: each document is a YAML mapping")
    from ..orchestration_templates import (
        MAX_EXPANDED_VALUES,
        MAX_NESTING_DEPTH,
        expansion_problem,
    )

    reasons = {
        "alias_cycle": "a value contains itself through a YAML alias",
        "too_large": f"YAML aliases expand it past {MAX_EXPANDED_VALUES} values",
        "too_deep": f"it nests deeper than {MAX_NESTING_DEPTH} levels",
    }
    for document in documents:
        unbounded = expansion_problem(document)
        if unbounded is not None:
            # Dagster's own parse of a defs.yaml expands every alias before
            # any component code runs, so the plan is where Dex can refuse.
            raise PlanError(
                f"{edit.path}: {reasons[unbounded.code]}; an orchestration "
                "file is a tree, and far smaller"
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
        diffs.append(file_diff(edit.path, current, edit.new_content))
        staged.append((target, edit))

    if conflicts and not confirmed:
        theirs = rest_conflicts(rest) if rest and rest_conflicts else ApplyResult()
        return ApplyResult(
            written=[],
            diffs=[*theirs.diffs, *diffs],
            conflicts=[*theirs.conflicts, *conflicts],
        )
    result = write_rest(rest) if rest else ApplyResult()
    if result.conflicts and not result.written:
        return ApplyResult(
            written=[],
            diffs=[*result.diffs, *diffs],
            conflicts=[*result.conflicts, *conflicts],
        )
    written = list(result.written)
    for target, edit in staged:
        if edit.op is EditOp.DELETE:
            target.unlink(missing_ok=True)
        else:
            write_project_file(target, edit.new_content)
        written.append(edit.path)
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

    from ..dbt_project import DbtProjectError, contained_path, load

    if not edits:
        return ApplyResult()
    try:
        view = load(project)
    except DbtProjectError:
        return ApplyResult()
    conflicts: list[Conflict] = []
    diffs: list[dict[str, Any]] = []
    for edit in edits:
        try:
            target = contained_path(project, edit.path, view)
        except DbtProjectError:
            continue
        current = target.read_text(encoding="utf-8") if target.is_file() else None
        if edit.op is EditOp.DELETE and current is None:
            continue
        if edit.op is EditOp.UPSERT and current == edit.new_content:
            continue
        found = None if current is None else content_hash(current)
        if found != edit.old_content_hash:
            conflicts.append(
                Conflict(
                    path=edit.path,
                    expected_sha256=edit.old_content_hash,
                    found_sha256=found,
                )
            )
            diffs.append(file_diff(edit.path, current, edit.new_content))
    return ApplyResult(conflicts=conflicts, diffs=diffs)
