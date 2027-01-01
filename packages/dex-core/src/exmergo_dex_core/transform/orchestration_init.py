"""The orchestration project ``transform init --orchestrator dagster`` writes (#1722).

A Dagster Components project beside the dbt project, whose one component is the
Dex dbt component (:mod:`exmergo_dex_core.dagster.component`), in one command
and as create diffs:

- ``<path>/pyproject.toml``, a ``dg`` project naming its package;
- ``<path>/src/<package>/__init__.py`` and ``definitions.py``, the module ``dg
  dev`` loads, and ``defs/__init__.py``;
- ``<path>/src/<package>/defs/<component>/defs.yaml``, the Dex component over
  the dbt project;
- ``<path>/dex_schedule.yml``, a schedule with no entries yet: the next
  ``transform plan`` that edits the dbt project derives them from the
  declarations (#1723).

``<path>`` is ``orchestration.path`` (``orchestration`` unless the committed
config names another folder). Nothing here writes ``.dex/config.yml``: the
``orchestration.vendor`` and ``orchestration.path`` it needs are proposed as the
``dex config set`` that writes them, and a key the file already writes is
reported as written and never proposed again.

An existing ``dg`` project at ``<path>`` is adopted only where the committed
config names that folder as ``orchestration.path``; then the component's
``defs.yaml`` is the one file written. Without that, the scaffold is refused,
naming the adoption route, since a plain scaffold would write a second project
over the first.

Nothing that exists is overwritten. A file of the scaffold already on disk (a
partial earlier scaffold) is kept and reported as found; a component file
Dagster would also read in the component's folder (``defs.yaml``, ``defs.yml``,
``component.yaml``) is a refusal, since two would be ambiguous and the one
there is not this command's to replace. Every path is checked to stay inside
the repository, links followed, before anything is written, and a write that
fails part way removes what it wrote.

The files are written with LF line endings, and every path in them is written
with forward slashes, on Windows too.
"""

from __future__ import annotations

import contextlib
import errno
import keyword
import os
import shlex
import sys
import tomllib
import unicodedata
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import yaml

from ..config_document import CONFIG_RELPATH
from ..diffs import file_diff
from ..errors import RequestError
from ..orchestration_schedule import SCHEDULE_FILE
from ..orchestration_templates import DEX_COMPONENT_TYPE
from .interrupts import note_second_interrupt, run_rollback_steps

#: The orchestrators ``--orchestrator`` takes, spelled exactly.
ORCHESTRATORS = ("dagster",)

#: The files Dagster reads a component from, in the order it looks for them. A
#: component folder holding any of them is not this command's to write.
COMPONENT_FILES = ("defs.yaml", "defs.yml", "component.yaml")

#: The files that make a folder a ``dg`` project, in the order ``dg`` reads
#: them: where a folder holds a ``dg.toml``, ``dg`` ignores the ``[tool.dg]`` of
#: its ``pyproject.toml``.
PROJECT_FILES = ("dg.toml", "pyproject.toml")

#: Where a scaffolded package's name is taken when the dbt project's name gives
#: nothing usable.
FALLBACK_PACKAGE = "orchestration"

#: The suffix a package name takes when it is a keyword or would shadow a module
#: the code location imports.
RENAMED_SUFFIX = "_orchestration"

#: Modules a code location imports, which a package of the same name would
#: shadow on ``sys.path``: the ``[dagster]`` extra's, dbt's and Dex's own. The
#: standard library and every installed distribution's modules are added to
#: these when a name is checked.
CODE_LOCATION_MODULES = frozenset(
    {
        "dagster",
        "dagster_dbt",
        "dagster_dg_cli",
        "dagster_dg_core",
        "dagster_graphql",
        "dagster_pipes",
        "dagster_shared",
        "dagster_webserver",
        "dbt",
        "duckdb",
        "exmergo_dex_core",
        "pydantic",
        "yaml",
    }
)

#: The schedule file the scaffold writes: version 1, nothing scheduled yet.
EMPTY_SCHEDULE = (
    "# Written by dex transform init, with nothing scheduled yet. The next\n"
    "# transform plan derives the entries from the declarations; an entry\n"
    "# edited by hand stands.\n"
    "version: 1\n"
    "entries: []\n"
    "jobs: []\n"
)

#: The dbt target a deployment names in the environment, where the committed
#: config names no production target.
TARGET_FROM_ENVIRONMENT = "{{ env.DBT_TARGET }}"


def check_orchestrator(value: Any) -> str:
    """``value`` when it is an orchestrator this command scaffolds, else a
    refusal naming the ones it does."""

    if isinstance(value, str) and value in ORCHESTRATORS:
        return value
    shown = "an empty value" if not value else f"'{value}'"
    raise RequestError(
        f"--orchestrator takes {', '.join(ORCHESTRATORS)}; {shown} is not an "
        "orchestrator transform init scaffolds"
    )


def _shadowed(name: str) -> bool:
    """Whether a package called ``name`` would shadow a module the code
    location imports, or one from the standard library."""

    if name in CODE_LOCATION_MODULES or name in sys.stdlib_module_names:
        return True
    try:
        from importlib.metadata import packages_distributions

        return name in packages_distributions()
    except Exception:  # pragma: no cover - metadata unreadable
        return False


def package_name(dbt_name: str) -> tuple[str, str | None]:
    """The Python package name for a dbt project called ``dbt_name``, and why it
    differs from the name as written, or None where it does not.

    The package is a valid identifier, ASCII, lower case, that is not a keyword
    and shadows no module the code location imports. ``reason`` is one of
    ``respelled`` (characters an identifier cannot hold), ``leading_digit``,
    ``keyword``, ``shadows_module`` and ``empty``.
    """

    folded = unicodedata.normalize("NFKD", dbt_name or "")
    ascii_only = folded.encode("ascii", "ignore").decode("ascii").lower()
    name = "".join(c if c.isalnum() or c == "_" else "_" for c in ascii_only)
    name = "_".join(part for part in name.split("_") if part)
    reason: str | None = None if name == (dbt_name or "") else "respelled"
    if not name:
        return FALLBACK_PACKAGE, "empty"
    if name[0].isdigit():
        return f"{FALLBACK_PACKAGE}_{name}", "leading_digit"
    if keyword.iskeyword(name):
        return f"{name}{RENAMED_SUFFIX}", "keyword"
    if _shadowed(name):
        return f"{name}{RENAMED_SUFFIX}", "shadows_module"
    return name, reason


def dbt_project_name(project_dir: Path) -> str:
    """The ``name`` an existing dbt project declares."""

    try:
        document = yaml.safe_load(
            (project_dir / "dbt_project.yml").read_text(encoding="utf-8")
        )
    except (OSError, yaml.YAMLError) as exc:
        raise RequestError(
            "the dbt project's dbt_project.yml cannot be read; repair it and run "
            "transform init --orchestrator dagster again"
        ) from exc
    name = document.get("name") if isinstance(document, dict) else None
    if not isinstance(name, str) or not name.strip():
        raise RequestError(
            "the dbt project's dbt_project.yml names no project (`name:`); name it "
            "and run transform init --orchestrator dagster again"
        )
    return name.strip()


@dataclass
class OrchestrationScaffold:
    """What the scaffold writes, keeps and proposes. Pure until :func:`write`."""

    path: str
    mode: str
    package: str
    component: str
    target: dict[str, str]
    files: dict[str, str] = field(default_factory=dict)
    found: list[str] = field(default_factory=list)
    schedule: str = "created"
    renamed: dict[str, str] | None = None
    proposals: dict[str, str] = field(default_factory=dict)
    written: dict[str, Any] = field(default_factory=dict)
    warnings: list[str] = field(default_factory=list)
    #: The proposed keys are for a person to add: ``dex config set`` refuses
    #: to edit this config (it holds an anchor or alias, or is a link).
    by_hand: bool = False
    #: The component's ``defs.yaml``, repository-relative.
    component_file: str = ""

    @property
    def command(self) -> str | None:
        """The one ``dex config set`` that writes every proposed key."""

        if not self.proposals or self.by_hand:
            return None
        pairs = " ".join(
            f"{key} {shlex.quote(value)}" for key, value in self.proposals.items()
        )
        return f"dex config set {pairs}"

    def diffs(self) -> list[dict[str, Any]]:
        return [file_diff(rel, None, text) for rel, text in self.files.items()]

    def report(self) -> dict[str, Any]:
        return {
            "vendor": "dagster",
            "mode": self.mode,
            "path": self.path,
            "package": self.package,
            "package_renamed": self.renamed,
            "component": self.component_file,
            "target": self.target,
            "schedule": self.schedule,
            "created": list(self.files),
            "found": list(self.found),
            "config": {
                "written": dict(self.written),
                "proposed": dict(self.proposals),
                "command": self.command,
                "by_hand": self.by_hand,
            },
        }


# --- where it writes ---------------------------------------------------------------


def _inside(root: Path, rel: str) -> Path:
    """``root / rel``, refused where it leads outside the repository, to its
    root, or into ``.dex/`` or ``.git/``, links followed."""

    from ..storage import DEX_DIR

    resolved_root = root.resolve()
    target = (root / rel).resolve()
    # Named by its cause: a link where the path as written stays inside.
    written = Path(os.path.normpath(resolved_root / rel))
    how = " through a symbolic link" if written != target else ""
    if target == resolved_root or resolved_root not in target.parents:
        raise RequestError(
            f"{rel} leads outside the repository{how}; the orchestration "
            "project is written inside the repository only"
        )
    first = target.relative_to(resolved_root).parts[0].casefold()
    if first in (DEX_DIR.casefold(), ".git"):
        raise RequestError(
            f"{rel} leads inside {first}/{how}, which holds dex's or git's "
            "own state; name a folder of the repository's own"
        )
    return target


def _relative_posix(source: Path, destination: Path) -> str:
    """``destination`` relative to ``source``, with forward slashes."""

    return Path(os.path.relpath(destination, source)).as_posix()


def _target(config: Any) -> dict[str, str]:
    """The dbt target the component names: the committed production target, or
    the deployment's ``DBT_TARGET`` where none is committed."""

    prod = getattr(config, "dbt_prod_target", None)
    if isinstance(prod, str) and prod.strip():
        return {"value": prod.strip(), "source": "dbt_prod_target"}
    return {"value": TARGET_FROM_ENVIRONMENT, "source": "environment"}


def _defs_yaml(project: str, target: str) -> str:
    """The Dex component's ``defs.yaml``: one document, no tag, no anchor, the
    allowlisted type, and only the templates the component admits."""

    document = {
        "type": DEX_COMPONENT_TYPE,
        "attributes": {
            "project": f"{{{{ context.project_root }}}}/{project}",
            "schedule": f"{{{{ context.project_root }}}}/{SCHEDULE_FILE}",
            "target": target,
        },
    }
    return yaml.safe_dump(document, sort_keys=False, allow_unicode=False)


def _pyproject(package: str, requirement: str) -> str:
    distribution = package.replace("_", "-")
    return (
        "[project]\n"
        f'name = "{distribution}"\n'
        'version = "0.0.0"\n'
        'requires-python = ">=3.11"\n'
        f"dependencies = [{_toml_string(requirement)}]\n"
        "\n"
        "[tool.dg]\n"
        'directory_type = "project"\n'
        "\n"
        "[tool.dg.project]\n"
        f'root_module = "{package}"\n'
    )


def _toml_string(value: str) -> str:
    return '"' + value.replace("\\", "\\\\").replace('"', '\\"') + '"'


_DEFINITIONS = (
    "from pathlib import Path\n"
    "\n"
    "import dagster as dg\n"
    "\n"
    "\n"
    "@dg.definitions\n"
    "def defs() -> dg.Definitions:\n"
    "    return dg.load_from_defs_folder(path_within_project=Path(__file__).parent)\n"
)


def requirement(connector: str | None, version: str | None) -> str:
    """The code location's one dependency: the engine with the ``[dagster]``
    extra and the connector's, pinned to the running release where it is one."""

    extras = ["dagster"] + ([connector] if connector else [])
    pin = f"=={version}" if version else ""
    return f"exmergo-dex-core[{','.join(extras)}]{pin}"


def released_version() -> str | None:
    """The running engine's version, where it is a release a registry serves:
    a development or local build has none."""

    from ..engine_version import running_version

    version = running_version()
    if version is None:
        return None
    try:
        from packaging.version import InvalidVersion, Version

        parsed = Version(version)
    except (ImportError, InvalidVersion):
        return None
    if parsed.is_devrelease or parsed.local is not None or parsed.is_prerelease:
        return None
    return str(parsed)


def _component_folder_refusal(root: Path, folder: str) -> None:
    for name in COMPONENT_FILES:
        rel = f"{folder}/{name}"
        if (root / rel).exists():
            raise RequestError(
                f"{rel} already exists, and Dagster reads a component from it; "
                "transform init never overwrites a component file. Move it aside, "
                "or name another orchestration.path"
            )


def _dbt_path_families(
    root: Path, dbt_project_dir: str, dbt_project_text: str | None
) -> list[tuple[str, list[str]]] | None:
    """The dbt project's path families, read by the rule ``transform plan``
    holds an ``orchestration_yml`` edit to: from ``dbt_project_text`` where
    the project is about to be written, else from its ``dbt_project.yml`` on
    disk. ``None`` where neither can be read."""

    from ..dbt_project import PROJECT_FILE
    from .plans import path_families_in

    if dbt_project_text is None:
        try:
            dbt_project_text = (root / dbt_project_dir / PROJECT_FILE).read_text(
                encoding="utf-8"
            )
        except (OSError, UnicodeDecodeError):
            return None
    return path_families_in(dbt_project_text)


def _dbt_paths_refusal(
    name: str,
    location: Path,
    project: Path,
    families: list[tuple[str, list[str]]] | None,
) -> None:
    """Refuse ``location`` (``name`` as it is reported) at or under one of the
    dbt project's paths: dbt reads any YAML there, and ``transform plan``
    refuses an ``orchestration_yml`` edit there."""

    from .plans import overlapping_path_family

    if not families:
        return
    overlap = overlapping_path_family(location, project, families)
    if overlap is not None:
        family, configured = overlap
        raise RequestError(
            f"{name} is inside the dbt project's {family} paths ({configured}), "
            "which dbt reads, and transform plan refuses an orchestration_yml "
            "edit there; orchestration.path must not overlap the dbt project's "
            "paths: name a folder outside them, such as the default "
            "`orchestration`"
        )


def _dg_project(root: Path, path: str, name: str) -> dict[str, Any]:
    """The ``dg`` project config in ``path/name`` (``root_module`` and
    ``defs_module``), refused where the file is not a ``dg`` project's."""

    location = root / path / name
    try:
        document = tomllib.loads(location.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, tomllib.TOMLDecodeError) as exc:
        raise RequestError(f"{path}/{name} cannot be read as TOML") from exc
    if name == "dg.toml":
        dg = document
    else:
        # `tool = []` is valid TOML: only a table holds a `dg` table.
        tool = document.get("tool", {})
        dg = tool.get("dg", {}) if isinstance(tool, dict) else None
    project = dg.get("project") if isinstance(dg, dict) else None
    if (
        not isinstance(dg, dict)
        or dg.get("directory_type") != "project"
        or not isinstance(project, dict)
        or not isinstance(project.get("root_module"), str)
        or not isinstance(project.get("defs_module", ""), str)
    ):
        raise RequestError(
            f"{path}/{name} is not a dg project (no `directory_type = "
            '"project"` with a string `root_module`, and a string `defs_module` '
            "where one is set), and transform init neither "
            "scaffolds over it nor adopts it, since adoption adds a component "
            "to a Dagster Components project; name another folder as "
            "orchestration.path"
        )
    return {
        "root_module": project["root_module"],
        "defs_module": project.get("defs_module"),
    }


def project_file(root: Path, path: str) -> str | None:
    """The file that makes ``path`` a project, the one ``dg`` would read, or
    ``None`` where it holds neither."""

    return next(
        (name for name in PROJECT_FILES if (Path(root) / path / name).is_file()),
        None,
    )


def is_dg_project(root: Path, path: str, name: str) -> bool:
    """Whether ``path/name`` is a ``dg`` project's file, which adoption takes,
    rather than another Python project's."""

    try:
        _dg_project(Path(root), path, name)
    except RequestError:
        return False
    return True


def _defs_folder(root: Path, path: str, project: dict[str, Any]) -> str:
    """Where Dagster loads the adopted project's components from, as ``dg``
    finds it: ``src/`` where the project has one, the defs module named, else
    ``<root_module>.defs``, or ``<root_module>.definitions`` where only that
    exists."""

    base = f"{path}/src" if (root / path / "src").is_dir() else path
    root_module = project["root_module"]
    module = project["defs_module"] or f"{root_module}.defs"
    folder = f"{base}/{module.replace('.', '/')}"
    if not project["defs_module"] and not (
        (root / folder).exists() or (root / f"{folder}.py").exists()
    ):
        alternative = f"{base}/{root_module.replace('.', '/')}/definitions"
        if (root / alternative).exists() or (root / f"{alternative}.py").exists():
            folder = alternative
    if (root / f"{folder}.py").exists():
        raise RequestError(
            f"{folder}.py is the project's defs module, a file rather than a "
            "folder; adoption adds a component folder beside the others"
        )
    return folder


def _orchestration_written(config: Any) -> dict[str, Any]:
    """The ``orchestration.vendor`` and ``orchestration.path`` the committed
    config writes, as it reads them."""

    if "orchestration" not in config.model_fields_set:
        return {}
    block = config.orchestration
    written: dict[str, Any] = {}
    for key in ("vendor", "path"):
        if key in block.model_fields_set:
            written[f"orchestration.{key}"] = getattr(block, key)
    return written


def prepare(
    root: Path,
    config: Any,
    *,
    dbt_project_dir: str,
    dbt_name: str,
    connector: str | None,
    version: str | None = None,
    dbt_project_text: str | None = None,
) -> OrchestrationScaffold:
    """Render the orchestration project for the dbt project at
    ``dbt_project_dir``, or the component an adopted project gains. Writes
    nothing; refuses what it cannot write without overwriting or leaving the
    repository, or where the dbt project would read it.

    ``dbt_project_text`` is the ``dbt_project.yml`` about to be written beside
    it, for a dbt project that does not exist yet; without it, the project's
    paths are read from disk."""

    root = Path(root)
    path = config.orchestration.path
    written = _orchestration_written(config)
    location = _inside(root, path)
    if location.exists() and not location.is_dir():
        raise RequestError(
            f"{path} is a file; orchestration.path names the folder the "
            "orchestration project lives in"
        )
    dbt_project = root / dbt_project_dir
    families = _dbt_path_families(root, dbt_project_dir, dbt_project_text)
    _dbt_paths_refusal(path, location, dbt_project, families)
    package, renamed_reason = package_name(dbt_name)
    component = package
    target = _target(config)
    project_rel = _relative_posix(root / path, root / dbt_project_dir)
    marker = project_file(root, path)
    scaffold = OrchestrationScaffold(
        path=path,
        mode="scaffold",
        package=package,
        component=component,
        target=target,
        written=written,
        renamed=(
            {"from": dbt_name, "reason": renamed_reason} if renamed_reason else None
        ),
    )
    if marker is not None:
        # A project file that is not a dg project's is refused as that, committed
        # or not: it is not a Dagster project to adopt.
        existing = _dg_project(root, path, marker)
        if "orchestration.path" not in written:
            raise RequestError(
                f"a Dagster project already exists at {path} ({path}/{marker}), and "
                "transform init never scaffolds over one. To add the Dex component "
                "to it, adopt it: commit its folder as orchestration.path (`dex "
                f"config set orchestration.path {shlex.quote(path)}`), then run "
                "`dex transform init --orchestrator dagster` again, which writes "
                "the component's defs.yaml and nothing else"
            )
        scaffold.mode = "adopt"
        scaffold.package = existing["root_module"]
        folder = f"{_defs_folder(root, path, existing)}/{component}"
        _component_folder_refusal(root, folder)
        scaffold.component_file = f"{folder}/defs.yaml"
        scaffold.files[scaffold.component_file] = _defs_yaml(
            project_rel, target["value"]
        )
        if not (root / path / SCHEDULE_FILE).exists():
            scaffold.schedule = "absent"
            scaffold.warnings.append(
                f"{path}/{SCHEDULE_FILE} does not exist, and the Dex component "
                "refuses to load until it does; adoption writes the component's "
                "defs.yaml and nothing else, so create the schedule file (it may "
                "hold `version: 1` and no entries)"
            )
        else:
            scaffold.schedule = "kept"
            scaffold.found.append(f"{path}/{SCHEDULE_FILE}")
    else:
        src = f"{path}/src/{package}"
        folder = f"{src}/defs/{component}"
        _component_folder_refusal(root, folder)
        scaffold.component_file = f"{folder}/defs.yaml"
        planned = {
            f"{path}/pyproject.toml": _pyproject(
                package, requirement(connector, version)
            ),
            f"{src}/__init__.py": "",
            f"{src}/definitions.py": _DEFINITIONS,
            f"{src}/defs/__init__.py": "",
            f"{folder}/defs.yaml": _defs_yaml(project_rel, target["value"]),
            f"{path}/{SCHEDULE_FILE}": EMPTY_SCHEDULE,
        }
        for rel, text in planned.items():
            if (root / rel).exists():
                scaffold.found.append(rel)
            else:
                scaffold.files[rel] = text
        if f"{path}/{SCHEDULE_FILE}" in scaffold.found:
            scaffold.schedule = "kept"
        if not version:
            scaffold.warnings.append(
                "this engine is not a release a registry serves, so "
                f"{path}/pyproject.toml names exmergo-dex-core without a version; "
                "pin the release the code location should run"
            )
        if not connector:
            scaffold.warnings.append(
                "no connector is committed, so the code location's dependency "
                "names only the [dagster] extra; add the extra of the warehouse "
                "dbt builds in"
            )
    for rel in scaffold.files:
        _inside(root, rel)
        # A dbt path can sit inside orchestration.path too (`model-paths:
        # [src]` with the project's own folder as orchestration.path).
        _dbt_paths_refusal(rel, root / rel, dbt_project, families)
    if target["source"] == "environment":
        scaffold.warnings.append(
            "no dbt_prod_target is committed, so the component names its target "
            "as {{ env.DBT_TARGET }}: a deployment sets DBT_TARGET to its "
            "production target, and a load where it is unset refuses"
        )
    scaffold.proposals = {
        key: value
        for key, value in (
            ("orchestration.vendor", "dagster"),
            ("orchestration.path", path),
        )
        if key not in written
    }
    if scaffold.proposals and _anchored_config(root):
        # `dex config set` refuses a file with an anchor or alias, since one
        # edit could change a value in two places: a command it would refuse is
        # not proposed.
        scaffold.by_hand = True
        scaffold.warnings.append(
            ".dex/config.yml uses a YAML anchor or alias, which dex config set "
            "does not edit; add "
            + " and ".join(f"{k}: {v}" for k, v in scaffold.proposals.items())
            + " to it by hand"
        )
    elif scaffold.proposals and (root / CONFIG_RELPATH).is_symlink():
        # Refused there too, for the same reason not proposed.
        scaffold.by_hand = True
        scaffold.warnings.append(
            ".dex/config.yml is a symbolic link, which dex config set does not "
            "write through or replace; add "
            + " and ".join(f"{k}: {v}" for k, v in scaffold.proposals.items())
            + " by hand to the file it points to"
        )
    return scaffold


def _anchored_config(root: Path) -> bool:
    from ..yaml_spans import uses_anchors_or_aliases

    location = root / ".dex" / "config.yml"
    if not location.is_file():
        return False
    return uses_anchors_or_aliases(location.read_bytes().decode("utf-8", "replace"))


def write(root: Path, scaffold: OrchestrationScaffold) -> tuple[list[Path], list[Path]]:
    """Write every file the scaffold creates, LF line endings, or none: a write
    that fails or is interrupted part way removes the files and folders it made
    before raising.

    Returns the files and folders it made, so a caller whose own write fails
    afterwards can take them back with :func:`rollback`."""

    root = Path(root)
    made_files: list[Path] = []
    made_dirs: list[Path] = []
    try:
        for rel, text in scaffold.files.items():
            destination = root / rel
            missing = []
            parent = destination.parent
            while not parent.exists():
                missing.append(parent)
                parent = parent.parent
            for directory in reversed(missing):
                # Recorded before it is made: an interrupt between the two
                # would otherwise leave a folder the rollback does not know
                # it made (#1823). A folder another process made in the
                # meantime is not this init's to remove, so its record is
                # dropped and the write goes on into it.
                made_dirs.append(directory)
                try:
                    directory.mkdir()
                except FileExistsError:
                    made_dirs.remove(directory)
            # Recorded before it is created, for the same reason. A file
            # already there is refused as before, and kept: its record is
            # dropped, so the rollback never removes what this init did not
            # make.
            made_files.append(destination)
            try:
                with destination.open("x", encoding="utf-8", newline="\n") as handle:
                    handle.write(text)
            except FileExistsError:
                made_files.remove(destination)
                raise
    except BaseException as exc:
        # An interruption (Ctrl-C) takes the files back too, and is raised as
        # it came; only a failure of the file system becomes a refusal. A
        # second interrupt during the rollback is held off until it
        # finishes, and noted on the error raised (#1823).
        held = rollback(made_files, made_dirs)
        if not isinstance(exc, OSError):
            if held:
                note_second_interrupt(exc)
            raise
        refusal = RequestError(
            f"the orchestration project could not be written ({type(exc).__name__}"
            f"{': a path is too long' if _too_long(exc) else ''}); nothing of it "
            "was kept"
        )
        if held:
            note_second_interrupt(refusal)
        raise refusal from exc
    return made_files, made_dirs


def rollback(files: list[Path], directories: list[Path]) -> bool:
    """Remove what a failed write made, newest first, holding off a second
    interrupt until the removal finishes (#1823). Returns whether another
    interrupt arrived while it ran, for the caller to note on the error it
    raises. A record can name a file or folder an interrupt stopped before
    it was made, so a missing entry is left as it is, and a folder is
    removed only where it is still there and empty."""

    steps = [lambda path=path: _remove_made_file(path) for path in reversed(files)]
    steps += [
        lambda path=path: _remove_made_dir(path) for path in reversed(directories)
    ]
    return run_rollback_steps(steps)


def _remove_made_file(path: Path) -> None:
    # This write makes no link, so one at the path is another's.
    if path.is_symlink():
        return
    with contextlib.suppress(OSError):
        path.unlink(missing_ok=True)


def _remove_made_dir(path: Path) -> None:
    with contextlib.suppress(OSError):
        path.rmdir()


def _too_long(exc: OSError) -> bool:
    return exc.errno == errno.ENAMETOOLONG or getattr(exc, "winerror", None) in (
        3,
        206,
    )
