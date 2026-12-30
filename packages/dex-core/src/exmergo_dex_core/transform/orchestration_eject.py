"""``transform orchestration eject``: the Dex component, written out as Python (#1751).

Some teams need run logic the Dex component cannot express. The eject is the
one-time way out: one stored plan that replaces the component's ``defs.yaml``
with a Python module the team owns (``@dbt_assets`` with a translator reading
``dex_schedule.yml``) and marks the orchestration project as ejected. After
apply, Python edits are the team's own; Dex never writes the module again, and
``dex_schedule.yml`` stays Dex's to derive, read by the module at load through
:func:`exmergo_dex_core.orchestration_schedule.read_schedule`.

The plan is its own edit target, ``orchestration``, beside the transformation
project and the semantic layer, and its edits its own kind,
``orchestration_eject``, which no other route admits: Python is refused
everywhere else an orchestration file is authored, so the one route that writes
it is the one that generates it. Its surface is exactly the three files it
names: the component's ``defs.yaml`` (deleted), the module beside it, and the
marker at the orchestration project's root.

What the module carries is what the component applies to the assets: each
entry's condition and freshness policy, every dbt test's check blocking on
``error`` severity (a held-out test's never), the refusal of Dex's dev
target, the commit stamp and the
run named to dbt, and the concurrency pool dbt runs under, its limit checked
before dbt starts (#1753). What it does not carry is named in the plan's ``data.eject``
and in the marker: the diagnosis and observation sensors, the Dex verify asset
checks, the graph file, the values-free engine
and its pins, the template rule, and anything the component's file set that
the eject cannot write as the same Python (that is refused instead, naming the
attribute).

Reads files only: no Dagster import, no dbt, no connection.
"""

from __future__ import annotations

import argparse
import json
import re
from collections.abc import Iterator, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path, PurePosixPath
from typing import TYPE_CHECKING, Any, cast

import yaml
from pydantic import Field

from .. import envelope as env
from ..config import POOL_NAME
from ..edits import (
    ApplyResult,
    Conflict,
    EditOp,
    EditView,
    SemanticDocumentView,
    SemanticEditValidation,
    SemanticSourceFile,
    content_hash,
)
from ..errors import DexError
from ..orchestration_pool import PoolPolicy, pool_policy
from ..orchestration_templates import (
    DEX_COMPONENT_TYPE,
    attribute_problems,
    component_file_problems,
)
from ..results import to_envelope
from . import plans as plans_mod
from .plans import EditKind, PlanEdit
from .results import PlanResult

if TYPE_CHECKING:
    from ..engine import DexEngine

__all__ = [
    "EJECTED_MODULE",
    "EJECT_ACTIONS",
    "MARKER_FILE",
    "EjectError",
    "EjectResult",
    "OrchestrationEjectTarget",
    "cmd_orchestration",
    "eject",
    "read_marker",
    "render_module",
]

#: The actions ``transform orchestration`` takes. Only ``eject`` so far.
EJECT_ACTIONS = ("eject",)
#: The module the eject writes beside the component's ``defs.yaml``.
EJECTED_MODULE = "dex_dbt_assets.py"
#: The marker the eject writes at the orchestration project's root.
MARKER_FILE = "dex_ejected.yml"
MARKER_VERSION = 1

#: The component's attributes the eject writes as the same Python. Anything
#: else is refused, naming it, rather than dropped.
_ATTRIBUTES = (
    "project",
    "schedule",
    "target",
    "store",
    "dbt_executable",
    "select",
    "exclude",
    "selector",
    "group_by_folder",
    "translation_settings",
    "op",
)
#: ``project``'s keys the eject passes to ``DbtProject``, as the component
#: passes them: only ``project_dir`` is resolved from the component's folder.
_PROJECT_KEYS = (
    "project_dir",
    "target",
    "profiles_dir",
    "profile",
    "target_path",
    "install_deps",
)

#: What the component does that the module does not, each with why. Listed in
#: the plan and in the marker, so a reader of either learns it.
NOT_CARRIED: tuple[dict[str, str], ...] = (
    {
        "feature": "diagnosis_sensor",
        "reason": "the dex_diagnose_<project> sensor needs a values-free engine "
        "built by the component; run `dex maintain diagnose` instead",
    },
    {
        "feature": "observation_sensor",
        "reason": "the dex_observe_<project> sensor and its observable source "
        "assets need a values-free engine built by the component; a model on "
        "cron that reads an observed source still waits for that source to be "
        "observed changing after the model's last build, so define it as an "
        "observable source asset under the same key (Dagster reads no observation "
        "on a key nothing defines) and run a sensor or job that observes it, "
        "reporting a new data version when rows land; a source nothing observes "
        "that way leaves its consumer waiting, so set its schedule entry to "
        "trigger: none instead",
    },
    {
        "feature": "verify_checks",
        "reason": "the dex_verify_<project> and dex_verify_scheduled_<project> "
        "asset checks need a values-free engine built by the component; run "
        "`dex maintain verify` instead",
    },
    {
        "feature": "graph_file",
        "reason": "dex_schedule.graph.json is written by the component at load; "
        "the module writes none, so a plan cannot read what it applied",
    },
    {
        "feature": "values_free_engine",
        "reason": "the module makes no Dex call, so it builds no engine and "
        "pins neither DEX_RESULT_MODE nor DEX_SESSION_CEILING_CAP",
    },
    {
        "feature": "template_rule",
        "reason": "Python reads what it likes; the defs.yaml template allowlist "
        "no longer applies to this component",
    },
)

#: The component file a folder may hold.
_DEFS_FILES = ("defs.yaml", "defs.yml")
#: Folders a search for component files never enters.
_SKIPPED = frozenset({".venv", "venv", "node_modules", "__pycache__", "dbt_packages"})
#: A template the shared rule allows, read for its parts.
_TEMPLATE = re.compile(r"\{\{\s*(context\.project_root|env\.([A-Za-z0-9_]+))\s*\}\}")
#: Where the copied code sits in :mod:`exmergo_dex_core.dagster.ejected`.
_BODY_BEGINS = "# ejected: begins\n"
_BODY_ENDS = "# ejected: ends\n"


class EjectError(DexError):
    """The component cannot be ejected as it stands: a refusal naming why."""

    def __init__(self, message: str, code: str) -> None:
        super().__init__(message)
        self.code = code


class EjectResult(PlanResult):
    """A stored eject plan. ``eject`` leads the payload after the plan's
    identity: the component, the files, what the module carries and what it
    does not."""

    eject: dict[str, Any] = Field(default_factory=dict)

    def data(self) -> dict[str, Any]:
        payload = super().data()
        head: dict[str, Any] = {
            k: payload.pop(k) for k in ("plan_id", "intent") if k in payload
        }
        return {**head, "eject": self.eject, **payload}


# the edit target


@dataclass
class OrchestrationEjectTarget:
    """The eject's write surface: exactly the files one eject names, keyed
    relative to the orchestration project.

    Implements the document-target protocol a semantic layer implements
    (:class:`~exmergo_dex_core.edits.SemanticEditTarget`), so the plan store
    pins, diffs and applies these edits the way it does a semantic document's:
    hash-checked, and all or nothing.
    """

    root: Path
    paths: tuple[str, ...]
    _view: SemanticDocumentView | None = field(default=None, repr=False)

    def semantic_edit_view(self) -> EditView:
        if self._view is None:
            files: dict[str, SemanticSourceFile] = {}
            for name in self.paths:
                target = self._target(name)
                if not target.is_file():
                    continue
                try:
                    content = target.read_text(encoding="utf-8")
                except (OSError, UnicodeDecodeError) as error:
                    raise EjectError(
                        f"could not read '{name}' in the orchestration project "
                        f"({type(error).__name__})",
                        "unreadable",
                    ) from None
                files[name] = SemanticSourceFile(
                    path=name, content=content, sha256=content_hash(content)
                )
            self._view = SemanticDocumentView(root=str(self.root), files=files)
        return cast("EditView", self._view)

    def pinned_hash(self, name: str) -> str | None:
        """The hash the plan store pins ``name`` to, from the same cached read."""

        view = cast("SemanticDocumentView", self.semantic_edit_view())
        found = view.files.get(name)
        return found.sha256 if found is not None else None

    def semantic_editing_surface(self) -> list[str]:
        return list(self.paths)

    def validate_semantic_edits(
        self, edits: Any, mode: str, *, cache: Any = None
    ) -> SemanticEditValidation:
        return SemanticEditValidation()

    def write_semantic_edits(
        self, edits: Any, *, confirmed: bool = False
    ) -> ApplyResult:
        """Write the plan's files, or none: a file changed since planning is a
        conflict, never an overwrite, unless confirmed."""

        from ..diffs import file_diff

        conflicts: list[Conflict] = []
        diffs: list[dict[str, Any]] = []
        staged: list[tuple[Path, Any]] = []
        for edit in edits:
            if edit.path not in self.paths:
                raise EjectError(
                    f"'{edit.path}' is not one of the files this eject writes",
                    "outside_surface",
                )
            target = self._target(edit.path)
            current = target.read_text(encoding="utf-8") if target.is_file() else None
            new = None if edit.op is EditOp.DELETE else edit.new_content
            if current == new:
                continue
            found = content_hash(current) if current is not None else None
            if found != edit.old_content_hash:
                conflicts.append(
                    Conflict(
                        path=edit.path,
                        expected_sha256=edit.old_content_hash,
                        found_sha256=found,
                    )
                )
            diffs.append(file_diff(edit.path, current, new))
            staged.append((target, edit))
        if conflicts and not confirmed:
            return ApplyResult(written=[], diffs=diffs, conflicts=conflicts)
        # Writes before deletions, and every file as it was put back if one
        # step fails: a failed apply leaves the component as it found it.
        staged.sort(key=lambda item: item[1].op is EditOp.DELETE)
        done: list[tuple[Path, bytes | None]] = []
        written: list[str] = []
        try:
            for target, edit in staged:
                before = target.read_bytes() if target.is_file() else None
                if edit.op is EditOp.DELETE:
                    # Read again at the step itself: a defs.yaml edited after
                    # the check above is a conflict, never a deletion.
                    # Read as the check above read it, newlines translated.
                    found = (
                        content_hash(target.read_text(encoding="utf-8"))
                        if before is not None
                        else None
                    )
                    if not confirmed and found != edit.old_content_hash:
                        raise EjectError(
                            f"{edit.path} changed while the eject was applied; "
                            "every file was put back, so plan the eject again",
                            "component_changed",
                        )
                    target.unlink(missing_ok=True)
                else:
                    _publish(target, edit.new_content)
                done.append((target, before))
                written.append(edit.path)
        except (OSError, UnicodeDecodeError, EjectError):
            for target, before in reversed(done):
                if before is None:
                    target.unlink(missing_ok=True)
                else:
                    _publish(target, before)
            raise
        return ApplyResult(written=written, diffs=diffs, conflicts=conflicts)

    def _target(self, name: str) -> Path:
        """Where ``name`` is on disk, resolved: a symlink anywhere on the way
        that leads out of the orchestration project is refused, so a write never
        lands outside it."""

        current = self.root
        for part in PurePosixPath(name).parts:
            current = current / part
            if current.is_symlink():
                raise EjectError(
                    f"'{name}' passes through a link ({part}); the eject writes and "
                    "deletes only real files, never what a link leads to",
                    "linked_path",
                )
        root = self.root.resolve()
        resolved = (root / PurePosixPath(name)).resolve()
        if not resolved.is_relative_to(root):
            raise EjectError(
                f"'{name}' resolves outside the orchestration project, through a "
                "symlink; the eject writes only inside it",
                "outside_project",
            )
        return resolved


def _publish(target: Path, content: str | bytes) -> None:
    """``content`` at ``target`` whole or not at all: written to a sibling
    first and moved over it, so a failed write leaves no partial file."""

    target.parent.mkdir(parents=True, exist_ok=True)
    staging = target.with_name(f".{target.name}.dex-eject")
    try:
        if isinstance(content, bytes):
            staging.write_bytes(content)
        else:
            staging.write_text(content, encoding="utf-8", newline="\n")
        staging.replace(target)
    finally:
        staging.unlink(missing_ok=True)


def target_for(engine: DexEngine, plan: Any) -> OrchestrationEjectTarget:
    """The surface a stored eject plan applies to: its own edits' paths under
    the orchestration project it recorded."""

    repo_root = Path(engine.require_repo_root("applying an eject plan"))
    root = repo_root / plan.project_dir
    # Checked again at apply, whatever the plan recorded: confirmation accepts a
    # human edit, never a write outside the checkout.
    resolved = root.resolve()
    if not resolved.is_relative_to(repo_root.resolve()) or not resolved.is_dir():
        raise EjectError(
            f"the orchestration project this plan ejects ({plan.project_dir}) no "
            "longer resolves to a folder inside this checkout",
            "outside_project",
        )
    return OrchestrationEjectTarget(
        root=root, paths=tuple(edit.path for edit in plan.edits)
    )


# the marker


def read_marker(orchestration_dir: Path) -> dict[str, Any] | None:
    """The eject marker an orchestration project holds, or ``None`` where it
    was never ejected. A marker that does not read as one is still a marker:
    the project was ejected, and what wrote it is unknown."""

    path = orchestration_dir / MARKER_FILE
    if not path.is_file():
        return None
    try:
        loaded = yaml.safe_load(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, yaml.YAMLError):
        return {"version": None}
    return loaded if isinstance(loaded, dict) else {"version": None}


def _marker_text(
    component: str,
    module: str,
    schedule: str,
    engine_version: str,
    carried: Sequence[str],
) -> str:
    document = {
        "version": MARKER_VERSION,
        "ejected_from": DEX_COMPONENT_TYPE,
        "component": component,
        "module": module,
        "schedule": schedule,
        "engine_version": engine_version,
        "carried": list(carried),
        "not_carried": [item["feature"] for item in NOT_CARRIED],
    }
    return (
        "# Written by `dex transform orchestration eject`. The module it names is\n"
        "# the team's own: Dex no longer writes it. dex_schedule.yml stays Dex's.\n"
        + yaml.safe_dump(document, sort_keys=False)
    )


# finding and reading the component


@dataclass(frozen=True)
class _Component:
    folder: str  # relative to the orchestration project, POSIX
    defs: str  # the component file, relative to the orchestration project
    text: str
    attributes: Mapping[str, Any]
    #: Why the file cannot be ejected, raised only if it is the one chosen.
    problem: EjectError | None = None


def _walk(root: Path) -> Iterator[Path]:
    for path in sorted(root.iterdir()):
        if path.is_dir() and not path.is_symlink():
            if path.name in _SKIPPED or path.name.startswith("."):
                continue
            yield from _walk(path)
        elif path.name in _DEFS_FILES:
            yield path


def _components(orchestration_dir: Path) -> list[_Component]:
    found: list[_Component] = []
    for path in _walk(orchestration_dir):
        try:
            text = path.read_text(encoding="utf-8")
            documents = [d for d in yaml.safe_load_all(text) if isinstance(d, Mapping)]
        except (OSError, UnicodeDecodeError, yaml.YAMLError):
            continue
        ours = [d for d in documents if d.get("type") == DEX_COMPONENT_TYPE]
        if not ours:
            continue
        relative = path.relative_to(orchestration_dir).as_posix()
        found.append(_read_component(relative, text, documents, ours[0]))
    return found


def _read_component(
    relative: str,
    text: str,
    documents: Sequence[Mapping[str, Any]],
    ours: Mapping[str, Any],
) -> _Component:
    """The component at ``relative``, carrying the reason it cannot be ejected
    rather than raising it, so another component's flaw never blocks this one."""

    folder = PurePosixPath(relative).parent.as_posix()
    try:
        if len(documents) > 1:
            raise EjectError(
                f"{relative} holds {len(documents)} component documents; the eject "
                "replaces the whole file, so the Dex component has to be its only "
                "document",
                "several_documents",
            )
        attributes = ours.get("attributes") or {}
        if not isinstance(attributes, Mapping):
            raise EjectError(
                f"{relative}: `attributes` is not a mapping", "unreadable_component"
            )
        for problem in component_file_problems(ours, first=True):
            raise EjectError(
                f"{relative}: the component file holds `{problem.where}`, which the "
                "Dex component refuses to load; the eject writes only a file that "
                "loads",
                f"template_{problem.code}",
            )
    except EjectError as error:
        return _Component(
            folder=folder, defs=relative, text=text, attributes={}, problem=error
        )
    return _Component(folder=folder, defs=relative, text=text, attributes=attributes)


def _choose(found: list[_Component], named: str | None, where: Path) -> _Component:
    if named is not None:
        wanted = PurePosixPath(named.replace("\\", "/").strip("/")).as_posix()
        for component in found:
            if wanted in (component.folder, component.defs):
                return _usable(component)
        listed = ", ".join(c.folder for c in found) or "none"
        raise EjectError(
            f"--component '{named}' names no Dex component under {where.name}; "
            f"components found: {listed}",
            "component_not_found",
        )
    if not found:
        raise EjectError(
            f"no defs.yaml under the orchestration project ({where.name}) names "
            f"{DEX_COMPONENT_TYPE}; there is no Dex component to eject",
            "no_component",
        )
    if len(found) > 1:
        raise EjectError(
            "the orchestration project holds more than one Dex component ("
            + ", ".join(c.folder for c in found)
            + "); name the one to eject with `--component <folder>`",
            "several_components",
        )
    return _usable(found[0])


def _usable(component: _Component) -> _Component:
    if component.problem is not None:
        raise component.problem
    return component


# rendering


@dataclass(frozen=True)
class _Rendering:
    """The expressions the wiring section is written from."""

    project_dir: str
    schedule: str
    target: str
    project_kwargs: list[tuple[str, str]]
    dbt_executable: str | None
    selection: list[tuple[str, str]]
    group_by_folder: bool
    code_references: bool
    op_pool: str | None
    reads: list[str]  # environment variables the module reads
    notes: list[str]


def _expression(value: Any, attribute: str, reads: list[str]) -> str:
    """A string attribute as the Python that gives the same value Dagster's
    template resolution gives: ``{{ context.project_root }}`` is the project's
    root, ``{{ env.NAME }}`` the variable (``None`` where it is unset and the
    whole value; refused at load where it is unset and part of a value)."""

    if not isinstance(value, str):
        raise EjectError(
            f"attribute `{attribute}` is not text; the eject writes text attributes "
            "only",
            "unsupported_value",
        )
    for problem in attribute_problems({attribute: value}, first=True):
        raise EjectError(
            f"attribute `{problem.where}` holds a template the Dex component "
            "refuses; the eject writes only a file that loads",
            f"template_{problem.code}",
        )
    whole = _TEMPLATE.fullmatch(value.strip())
    if whole and whole.group(2):
        reads.append(whole.group(2))
        return f"os.environ.get({whole.group(2)!r})"
    parts: list[str] = []
    position = 0
    for match in _TEMPLATE.finditer(value):
        if match.start() > position:
            parts.append(repr(value[position : match.start()]))
        if match.group(2):
            reads.append(match.group(2))
            parts.append(f"_required_env({match.group(2)!r})")
        else:
            parts.append("str(PROJECT_ROOT)")
        position = match.end()
    if position < len(value):
        parts.append(repr(value[position:]))
    if not parts:
        return repr("")
    if len(parts) == 1:
        return parts[0]
    return '"".join((' + ", ".join(parts) + "))"


def _render_attributes(
    attributes: Mapping[str, Any], config_dbt_target: str | None
) -> _Rendering:
    unknown = sorted(str(k) for k in attributes if k not in _ATTRIBUTES)
    if unknown:
        raise EjectError(
            "the component sets "
            + ", ".join(f"`{k}`" for k in unknown)
            + ", which the eject cannot write as the same Python; remove "
            + ("it" if len(unknown) == 1 else "them")
            + " from defs.yaml, eject, then write the equivalent in the module",
            "unsupported_attribute",
        )
    reads: list[str] = []
    notes: list[str] = []
    project = attributes.get("project")
    if isinstance(project, str):
        project = {"project_dir": project}
    if not isinstance(project, Mapping) or "project_dir" not in project:
        raise EjectError(
            "attribute `project` names the dbt project's folder (a path, or "
            "{project_dir: ...}); a remote project cannot be ejected",
            "unsupported_project",
        )
    unknown = sorted(str(k) for k in project if k not in _PROJECT_KEYS)
    if unknown:
        raise EjectError(
            "attribute `project` sets "
            + ", ".join(f"`{k}`" for k in unknown)
            + ", which the eject cannot write as the same Python",
            "unsupported_attribute",
        )
    named = attributes.get("target")
    inner = project.get("target")
    if named is not None and inner is not None and named != inner:
        raise EjectError(
            "the dbt target is named twice, as `target` and as `project.target`, "
            "and they differ; name it once",
            "target_twice",
        )
    target_value = named if named is not None else inner
    if target_value is None:
        raise EjectError(
            "no dbt target is named; the Dex component refuses to load without one, "
            "since a target left to the profile's default may be the dev target",
            "no_target",
        )
    dev = {"dev", *([config_dbt_target] if config_dbt_target else [])}
    if isinstance(target_value, str) and target_value.lower() in {
        d.lower() for d in dev
    }:
        raise EjectError(
            f"the dbt target '{target_value}' is the dev target Dex builds into; the "
            "Dex component refuses to load on it, so there is nothing to eject",
            "dev_target",
        )
    schedule = attributes.get("schedule")
    if schedule is None:
        raise EjectError(
            "attribute `schedule` names no dex_schedule.yml; the Dex component "
            "refuses to load without one",
            "no_schedule",
        )
    project_kwargs = [
        (key, _expression(project[key], f"project.{key}", reads))
        for key in ("profiles_dir", "profile", "target_path")
        if project.get(key) is not None
    ]
    install_deps = project.get("install_deps")
    if install_deps is not None:
        if not isinstance(install_deps, bool):
            raise EjectError(
                "attribute `project.install_deps` is not true or false, which the "
                "eject cannot write as the same Python",
                "unsupported_attribute",
            )
        project_kwargs.append(("install_deps", repr(install_deps)))
    executable = attributes.get("dbt_executable")
    executable_expression = None
    if executable is not None:
        rendered = _expression(executable, "dbt_executable", reads)
        # A bare name is looked up on PATH; a path is resolved from the
        # component's folder, as the component resolves it.
        executable_expression = (
            rendered
            if isinstance(executable, str)
            and "/" not in executable
            and "\\" not in executable
            and "{{" not in executable
            else f"os.fspath(HERE / os.path.expanduser({rendered}))"
        )
    selection = [
        (key, _expression(attributes[key], key, reads))
        for key in ("select", "exclude", "selector")
        if attributes.get(key) is not None
    ]
    group_by_folder = attributes.get("group_by_folder", False)
    if not isinstance(group_by_folder, bool):
        raise EjectError(
            "attribute `group_by_folder` is not true or false, which the eject "
            "cannot write as the same Python",
            "unsupported_attribute",
        )
    code_references = True
    settings = attributes.get("translation_settings")
    if settings is not None:
        if (
            not isinstance(settings, Mapping)
            or set(settings) - {"enable_code_references"}
            or not isinstance(settings.get("enable_code_references", True), bool)
        ):
            raise EjectError(
                "attribute `translation_settings` sets more than "
                "`enable_code_references: true|false`, which the eject cannot "
                "write as the same Python",
                "unsupported_attribute",
            )
        code_references = settings.get("enable_code_references", True)
    op = attributes.get("op")
    op_pool = None
    if op is not None:
        if not isinstance(op, Mapping) or set(op) - {"pool"}:
            raise EjectError(
                "attribute `op` sets more than `pool`, which the eject cannot "
                "write as the same Python; remove the rest from defs.yaml, eject, "
                "then write the equivalent in the module",
                "unsupported_attribute",
            )
        op_pool = op.get("pool")
        if op_pool is not None and not (
            isinstance(op_pool, str) and POOL_NAME.fullmatch(op_pool)
        ):
            raise EjectError(
                "attribute `op.pool` is not a pool's name written as one word, "
                "which the eject cannot write as the same Python",
                "unsupported_attribute",
            )
    if attributes.get("store") is not None:
        notes.append(
            "`store` is not carried: the module makes no Dex call, so it opens no "
            "Dex store"
        )
    return _Rendering(
        project_dir=_expression(project["project_dir"], "project.project_dir", reads),
        schedule=_expression(schedule, "schedule", reads),
        target=_expression(target_value, "target", reads),
        project_kwargs=project_kwargs,
        dbt_executable=executable_expression,
        selection=selection,
        group_by_folder=group_by_folder,
        code_references=code_references,
        op_pool=op_pool,
        reads=sorted(set(reads)),
        notes=notes,
    )


def _body() -> str:
    """The copied code, read from :mod:`exmergo_dex_core.dagster.ejected`'s
    file without importing it (which would need Dagster)."""

    from importlib import resources

    text = (
        # Through the engine's own package: importing exmergo_dex_core.dagster
        # would import Dagster, which the eject never needs.
        resources.files("exmergo_dex_core")
        .joinpath("dagster", "ejected.py")
        .read_text(encoding="utf-8")
    ).replace("\r\n", "\n")
    begins = text.index(_BODY_BEGINS) + len(_BODY_BEGINS)
    return text[begins : text.index(_BODY_ENDS)].rstrip() + "\n"


def _parent(name: str, depth: int) -> str:
    return name if depth <= 0 else f"{name}.parents[{depth - 1}]"


def render_module(
    rendering: _Rendering,
    *,
    source_keys: Mapping[str, Sequence[str]] | None = None,
    pool: PoolPolicy,
    component: str,
    depth_to_project: int,
    depth_to_repository: int,
    dev_targets: Sequence[str],
    engine_version: str,
) -> str:
    """The whole ejected module: a header, the copied code, and the wiring for
    this one component."""

    project_kwargs = "".join(
        f"    {key}={value},\n" for key, value in rendering.project_kwargs
    )
    if rendering.dbt_executable is not None:
        project_kwargs += f"    dbt_executable={rendering.dbt_executable},\n"
    selection = (
        "{" + ", ".join(f"{json.dumps(k)}: {v}" for k, v in rendering.selection) + "}"
    )
    dev = ", ".join(repr(name.lower()) for name in sorted(set(dev_targets)))
    reads = (
        "It reads " + ", ".join(rendering.reads) + " from the environment.\n"
        if rendering.reads
        else ""
    )
    header = f'''"""The dbt assets of {component}, with dex_schedule.yml applied.

Ejected from {DEX_COMPONENT_TYPE} by `dex transform
orchestration eject` (dex {engine_version}). This file is yours: Dex never writes
it again. dex_schedule.yml stays Dex's, and ScheduleTranslator applies it at
load through Dex's reader, as the component did.
{reads}
Not carried from the component (see dex_ejected.yml): the dex_diagnose_<project>
and dex_observe_<project> sensors, the Dex verify asset checks, the graph file
dex_schedule.graph.json, the values-free engine and its pins, and the defs.yaml
template rule.

A deployment needs the manifest: run `dagster-dbt project prepare-and-package`
(or `dbt parse --target <target>`) where it is built. `dg dev` prepares it.
"""

'''
    grouping = (", group_by_folder=True" if rendering.group_by_folder else "") + (
        "" if rendering.code_references else ", code_references=False"
    )
    if source_keys:
        # `orchestration.source_keys` as it stood at eject (#1747): the module
        # reads no `.dex/config.yml`, so the mapping is written into it.
        mapping = ", ".join(
            f"{json.dumps(name)}: {json.dumps(list(parts))}"
            for name, parts in sorted(source_keys.items())
        )
        grouping += f", source_keys={{{mapping}}}"
    wiring = f"""

# this component, written by the eject

HERE = Path(__file__).resolve().parent
#: The Dagster project's root, `{{{{ context.project_root }}}}` in the defs.yaml.
PROJECT_ROOT = {_parent("HERE", depth_to_project)}
#: The repository, whose HEAD is the commit a run is stamped with.
REPOSITORY = {_parent("HERE", depth_to_repository)}
#: The targets Dex built into when this was ejected. A deployment never runs on
#: them, nor on the dev target .dex/config.yml names when the module loads.
EJECTED_DEV_TARGETS = frozenset({{{dev}}})


def _required_env(name: str) -> str:
    value = os.environ.get(name)
    if value is None:
        raise ValueError(f"{{name}} is not set, and this component reads it")
    return value


SCHEDULE_PATH = HERE / {rendering.schedule}
#: The concurrency pool the dbt assets join, as the connector, the component and
#: `orchestration.pool` gave it when this was ejected (a limit of None checks
#: nothing). The limit is held on the Dagster instance: where one is given and
#: the instance does not hold it, a run is refused before dbt starts.
POOL = PoolPolicy(
    name={json.dumps(pool.name)},
    limit={pool.limit!r},
    name_from={json.dumps(pool.name_from)},
    limit_from={json.dumps(pool.limit_from) if pool.limit_from else None},
)
#: The component's dbt selection attributes, as its defs.yaml wrote them.
SELECTION: dict[str, Any] = {selection}
DBT_PROJECT_DIR = HERE / {rendering.project_dir}
DBT_PROJECT = DbtProject(
    project_dir=DBT_PROJECT_DIR,
    target=refuse_dev_target(
        {rendering.target}, dev_targets_of(DBT_PROJECT_DIR, EJECTED_DEV_TARGETS)
    ),
{project_kwargs})
DBT_PROJECT.prepare_if_dev()


@dg.definitions
def defs() -> dg.Definitions:
    from dagster_dbt import dbt_assets

    import json

    from exmergo_dex_core.orchestration_schedule import read_schedule

    schedule = read_schedule(SCHEDULE_PATH)
    manifest = json.loads(DBT_PROJECT.manifest_path.read_text(encoding="utf-8"))
    selected = selected_ids(SELECTION, DBT_PROJECT, manifest)
    translator = ScheduleTranslator(schedule, selected=selected{grouping})
    commit = commit_of(REPOSITORY)
    #: Where each held-out test runs, read once the assets are built (#1725).
    held: list[Placement] = []

    # Each model a `partitions` entry names is its own dbt assets, partitioned
    # and backfilled in a single run (#1738); the rest are built as before.
    groups = partition_groups(schedule, manifest, selected)
    refuse_partitions_with_selector(SELECTION.get("selector"), groups)
    base = dict(SELECTION)
    if groups:
        base["exclude"] = without_partitioned(SELECTION.get("exclude"), groups)

    @dbt_assets(
        manifest=DBT_PROJECT.manifest_path,
        project=DBT_PROJECT,
        dagster_dbt_translator=translator,
        name=DBT_PROJECT.name,
        pool=POOL.name,
        **base,
    )
    def dbt_project_assets(
        context: dg.AssetExecutionContext, dbt: DbtCliResource
    ) -> Iterator[Any]:
        yield from run_dbt(context, dbt, commit, held[0] if held else None, POOL)

    def run_partitioned(context: dg.AssetExecutionContext) -> Iterator[Any]:
        dbt = DbtCliResource(project_dir=DBT_PROJECT)
        yield from run_dbt(context, dbt, commit, held[0] if held else None, POOL)

    assets = [
        dbt_project_assets,
        *(
            partitioned_dbt_assets(
                group,
                manifest=DBT_PROJECT.manifest_path,
                project=DBT_PROJECT,
                translator=translator,
                name=DBT_PROJECT.name,
                exclude=SELECTION.get("exclude"),
                run=run_partitioned,
                dbt=lambda: DbtCliResource(project_dir=DBT_PROJECT),
                build_args=lambda context: with_window(["build"], window_vars(context)),
                pool=POOL.name,
                held=lambda context: pool_held(context, POOL),
            )
            for group in groups
        ),
    ]
    held.append(placement(dg.Definitions(assets=assets), manifest))
    jobs = [
        job
        for job in build_jobs(schedule, manifest, held[0], project=DBT_PROJECT)
        if job.built
    ]
    return dg.Definitions(
        assets=assets,
        jobs=[job.definition for job in jobs],
        schedules=[job.schedule for job in jobs],
        resources={{"dbt": DbtCliResource(project_dir=DBT_PROJECT)}},
    )
"""
    return header + _body() + wiring


# the plan


def _project_root(defs_folder: Path, orchestration_dir: Path) -> Path:
    """The Dagster project ``{{ context.project_root }}`` names: the nearest
    folder at or above the component holding ``pyproject.toml`` or
    ``dg.toml``, never above the orchestration project."""

    for folder in (defs_folder, *defs_folder.parents):
        if (folder / "pyproject.toml").is_file() or (folder / "dg.toml").is_file():
            return folder
        if folder == orchestration_dir:
            break
    return orchestration_dir


def eject(engine: DexEngine, *, component: str | None = None) -> EjectResult:
    """Store the eject plan for the orchestration project's Dex component."""

    from .. import __version__

    repo_root = Path(engine.require_repo_root("ejecting the orchestration project"))
    config = engine.config
    orchestration_dir = (repo_root / config.orchestration.path).resolve()
    if not orchestration_dir.is_dir():
        raise EjectError(
            f"no orchestration project at {config.orchestration.path} "
            "(`orchestration.path` in .dex/config.yml)",
            "no_orchestration_project",
        )
    marker = read_marker(orchestration_dir)
    if marker is not None:
        raise EjectError(
            f"the orchestration project is already ejected ({MARKER_FILE}"
            + (
                f" names {marker['component']}"
                if isinstance(marker.get("component"), str)
                else ""
            )
            + "); its Python is the team's own, and Dex does not eject twice",
            "already_ejected",
        )
    chosen = _choose(_components(orchestration_dir), component, orchestration_dir)
    rendering = _render_attributes(chosen.attributes, config.dbt_target)
    defs_folder = orchestration_dir / chosen.folder
    project_root = _project_root(defs_folder, orchestration_dir)
    depth_to_project = len(defs_folder.relative_to(project_root).parts)
    depth_to_repository = len(
        defs_folder.resolve().relative_to(repo_root.resolve()).parts
    )
    module_path = (PurePosixPath(chosen.folder) / EJECTED_MODULE).as_posix()
    if (orchestration_dir / module_path).exists():
        raise EjectError(
            f"{module_path} already exists; the eject writes a new module and "
            "never replaces one",
            "module_exists",
        )
    version = __version__
    # The schedule as the component names it, a template included.
    schedule = str(chosen.attributes.get("schedule"))
    module = render_module(
        rendering,
        source_keys=config.orchestration.source_keys,
        pool=pool_policy(rendering.op_pool, config),
        component=chosen.folder,
        depth_to_project=depth_to_project,
        depth_to_repository=depth_to_repository,
        dev_targets=["dev", *([config.dbt_target] if config.dbt_target else [])],
        engine_version=version,
    )
    # Checked as Python before it is stored; compiled, never run.
    compile(module, module_path, "exec")
    carried = [
        "automation_conditions",
        "freshness_policies",
        "blocking_checks",
        "owners_and_groups",
        "dev_target_refusal",
        "commit_stamp",
        "job_environment",
        "concurrency_pool",
        *(["source_keys"] if config.orchestration.source_keys else []),
    ]
    edits = [
        PlanEdit(path=chosen.defs, op=EditOp.DELETE, kind=EditKind.ORCHESTRATION_EJECT),
        PlanEdit(
            path=module_path,
            op=EditOp.UPSERT,
            kind=EditKind.ORCHESTRATION_EJECT,
            new_content=module,
        ),
        PlanEdit(
            path=MARKER_FILE,
            op=EditOp.UPSERT,
            kind=EditKind.ORCHESTRATION_EJECT,
            new_content=_marker_text(
                chosen.folder, module_path, schedule, version, carried
            ),
        ),
    ]
    target = OrchestrationEjectTarget(
        root=orchestration_dir, paths=tuple(e.path for e in edits)
    )
    # The deletion is pinned to the file as the plan store reads it; the module
    # was rendered from the read above. They must be the same text.
    if target.pinned_hash(chosen.defs) != content_hash(chosen.text):
        raise EjectError(
            f"{chosen.defs} changed while the eject read it; run the eject again",
            "component_changed",
        )
    # Both files the eject creates are absent in the same read the plan pins.
    for created in (module_path, MARKER_FILE):
        if target.pinned_hash(created) is not None:
            raise EjectError(
                f"{created} appeared while the eject read the project; the eject "
                "creates it and never replaces one",
                "module_exists" if created == module_path else "already_ejected",
            )
    store = engine.require_full_store("storing an eject plan")
    stored, diffs, warnings = plans_mod.plan(
        f"eject the Dex component {chosen.folder} to Python @dbt_assets",
        edits,
        repo_root=repo_root,
        store=store,
        semantic_layer=target,
        edit_target="orchestration",
    )
    return EjectResult(
        plan_id=stored.plan_id,
        intent=stored.intent,
        paths=[edit.path for edit in stored.edits],
        plan_path=store.plan_locator(stored.plan_id),
        diffs=diffs,
        warnings=warnings,
        notes=rendering.notes,
        eject={
            "component": chosen.folder,
            "removed": chosen.defs,
            "module": module_path,
            "marker": MARKER_FILE,
            "schedule": schedule,
            "environment": rendering.reads,
            "carried": carried,
            "not_carried": [dict(item) for item in NOT_CARRIED],
        },
    )


def cmd_orchestration(args: argparse.Namespace, engine: DexEngine) -> env.Envelope:
    action = getattr(args, "action", None)
    if action not in EJECT_ACTIONS:
        return env.error_for(
            ValueError(
                "transform orchestration takes an action: "
                + ", ".join(EJECT_ACTIONS)
                + (f"; got '{action}'" if action else "")
            )
        )
    try:
        result = engine.orchestration(
            action, component=getattr(args, "component", None)
        )
    except EjectError as error:
        return env.error_for(error, data={"code": error.code})
    except (DexError, ValueError) as error:
        return env.error_for(error)
    return to_envelope(result, hints={"next": f"dex transform apply {result.plan_id}"})
