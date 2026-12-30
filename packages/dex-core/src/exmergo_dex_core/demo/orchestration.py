"""The demo's orchestration project: the dbt project, run by Dagster (#1741).

``dex demo`` writes a Dagster Components project beside the demo's dbt project,
so ``dex demo`` then ``dg dev`` runs the dbt project under Dagster, offline:

- ``demo_project/orchestration/``, the project ``transform init --orchestrator
  dagster`` scaffolds (:mod:`~exmergo_dex_core.transform.orchestration_init`):
  a ``dg`` project whose one component is the Dex dbt component, and its
  ``dex_schedule.yml``. The schedule is derived here, from the declarations the
  demo's dbt project carries, by the derivation ``transform plan`` runs
  (:mod:`~exmergo_dex_core.orchestration_derivation`), on the demo's one clock.
  It holds ``fct_landed_shipments``' 07:00 deadline and an observation entry for the
  ``shipments`` source, which has a ``loaded_at_field``. A test holds the file
  equal to what ``transform plan`` derives for the same tree.
- ``demo_project/dagster_home/dagster.yaml``: the ``DAGSTER_HOME`` the printed
  ``dg dev`` names, so the run history ``maintain incidents`` reads, once
  ``orchestration.instance.url`` names the instance, persists
  between runs. Its telemetry is off.

Where it differs from the scaffold, each difference is what ``dg dev`` needs to
load and run with no network:

- **The target.** A deployment load refuses the dev target Dex builds into, and
  the scaffold leaves the target to an unset ``{{ env.DBT_TARGET }}``. The
  component names ``target: prod``, an output of the project's own profile
  (below) in a schema of its own, ``prod``, of the same DuckDB file, so a
  Dagster run never writes where Dex's dev builds do.
- **The profile.** dagster-dbt runs dbt from a copy of the dbt project in the
  component's state folder, where the dbt project's relative path would name a
  new, empty file. The orchestration project carries its own ``profiles.yml``
  (``project.profiles_dir``), naming the warehouse by the absolute path it has
  when the demo writes it. The dbt project's own profile is untouched.
- **No package install.** ``project.install_deps: false``: dagster-dbt would
  otherwise run ``dbt deps`` at every load, which reaches the dbt package hub
  for Elementary. The recorded release in ``dbt_packages/`` parses as an
  installed package with no models.
- **The seeded artifacts kept.** ``project.target_path: target/dagster``: the
  ``dbt parse`` dagster-dbt runs at load writes there, not over the build the
  demo seeds in ``target/``.
- **No telemetry.** ``[tool.dg.cli.telemetry]`` and ``dagster.yaml`` turn
  Dagster's off, since a run with the network cut has nowhere to send it.

Pure until :func:`write_orchestration`: :func:`build_orchestration` renders the
files, and :func:`orchestration_digest` covers them, pinned by a test at a fixed
generation time and root as :func:`~.project.project_digest` is. No Dagster
import: whether the ``[dagster]`` extra is installed is read by
:func:`~exmergo_dex_core.dagster_dependency.missing_distributions`, which only
asks the installed metadata.
"""

from __future__ import annotations

import posixpath
import shlex
import shutil
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path, PurePath

import yaml

from .. import orchestration_derivation as od
from ..config import OrchestrationConfig
from ..orchestration_schedule import SCHEDULE_FILE
from ..orchestration_templates import DEX_COMPONENT_TYPE
from .project import (
    DEMO_DIR,
    MART_DEADLINE,
    MART_DEADLINE_COLUMN,
    MART_MODEL,
    MART_TIMEZONE,
    PROJECT_DIR,
    PROJECT_NAME,
    SHIPMENTS_LAG_SECONDS,
    project_models,
    project_sources,
)

#: The orchestration project, beside the dbt project under the demo's folder.
ORCHESTRATION_DIR = f"{DEMO_DIR}/orchestration"
#: The ``DAGSTER_HOME`` the printed ``dg dev`` sets: run history persists here.
DAGSTER_HOME_DIR = f"{DEMO_DIR}/dagster_home"
#: The code location's Python package, and the component's folder under
#: ``defs/``. The package is the demo's own name, so it shadows no module a
#: user may have installed (the scaffold renames a shadowing one; the demo's
#: files are pinned, so it names one that needs no renaming).
PACKAGE = "dex_demo"
COMPONENT = PROJECT_NAME
#: The dbt target a Dagster run builds into, and the schema it writes in the
#: same DuckDB file: never the dev target, which a deployment load refuses.
DEPLOY_TARGET = "prod"
DEPLOY_SCHEMA = "prod"
#: The folder under the dbt project where the parse dagster-dbt runs at load
#: writes its manifest, apart from the build the demo seeds in ``target/``.
DAGSTER_TARGET_PATH = "target/dagster"
#: The run-history API ``dg dev`` serves, which ``maintain incidents`` reads
#: once ``orchestration.instance.url`` names it (a next step, never written).
INSTANCE_URL = "http://localhost:3000/graphql"

#: The definitions module ``dg dev`` loads, as the scaffold writes it.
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

_DAGSTER_YAML = (
    "# The Dagster instance `dg dev` runs with, when DAGSTER_HOME names this\n"
    "# folder (dex demo prints that command): its run history stays here, where\n"
    "# dex maintain incidents reads it. Telemetry is off.\n"
    "telemetry:\n"
    "  enabled: false\n"
    "# The demo's DuckDB file takes one writer, so each pool lets one step run at\n"
    "# a time. The Dex component runs no dbt on an instance that does not hold\n"
    "# its pool (dex/duckdb) to that limit.\n"
    "concurrency:\n"
    "  pools:\n"
    "    default_limit: 1\n"
)


@dataclass(frozen=True)
class DemoOrchestration:
    """The orchestration files, each a path under the demo's root and its text,
    and the derivation the schedule file holds."""

    files: tuple[tuple[str, str], ...]
    derivation: od.Derivation


def _toml_string(value: str) -> str:
    return '"' + value.replace("\\", "\\\\").replace('"', '\\"') + '"'


def _pyproject(version: str | None) -> str:
    """A ``dg`` project naming its package, its one dependency the engine with
    the ``[dagster]`` and ``[duckdb]`` extras, and ``dg``'s telemetry off."""

    from ..transform.orchestration_init import requirement

    return (
        "[project]\n"
        f'name = "{PACKAGE.replace("_", "-")}"\n'
        'version = "0.0.0"\n'
        'requires-python = ">=3.11"\n'
        f"dependencies = [{_toml_string(requirement('duckdb', version))}]\n"
        "\n"
        "[tool.dg]\n"
        'directory_type = "project"\n'
        "\n"
        "[tool.dg.project]\n"
        f'root_module = "{PACKAGE}"\n'
        "\n"
        "[tool.dg.cli.telemetry]\n"
        "enabled = false\n"
    )


def _defs_yaml() -> str:
    """The Dex component over the demo's dbt project, with the four settings
    that let ``dg dev`` load and run it offline (the module doc says why)."""

    root = "{{ context.project_root }}"
    project_rel = posixpath.relpath(PROJECT_DIR, ORCHESTRATION_DIR)
    document = {
        "type": DEX_COMPONENT_TYPE,
        "attributes": {
            "project": {
                "project_dir": f"{root}/{project_rel}",
                "profiles_dir": root,
                "target_path": DAGSTER_TARGET_PATH,
                "install_deps": False,
            },
            "schedule": f"{root}/{SCHEDULE_FILE}",
            "target": DEPLOY_TARGET,
        },
    }
    return yaml.safe_dump(document, sort_keys=False, allow_unicode=False)


def _profiles(warehouse: Path) -> str:
    """The profile a Dagster run reads: the ``prod`` output, in a schema of its
    own, of the warehouse named by its absolute path."""

    return (
        "# The profile Dagster runs dbt with. It names the warehouse by its\n"
        "# absolute path, since dagster-dbt runs dbt from a copy of the project.\n"
        "# Moved with the demo, it still names the old place: edit the path.\n"
        + yaml.safe_dump(
            {
                PROJECT_NAME: {
                    "target": DEPLOY_TARGET,
                    "outputs": {
                        DEPLOY_TARGET: {
                            "type": "duckdb",
                            "path": warehouse.as_posix(),
                            "schema": DEPLOY_SCHEMA,
                        }
                    },
                }
            },
            sort_keys=False,
            allow_unicode=True,
        )
    )


def project_graph() -> od.ProjectGraph:
    """The demo's dbt project as the derivation reads it: its models, what
    each declares, its sources and their ``loaded_at_field``, and each node's
    children. Read from the project module's own tables, not from the files,
    so it cannot see more than the demo wrote; a test holds what it gives
    equal to what ``transform plan`` derives from the files."""

    hour, minute = (int(part) for part in MART_DEADLINE.split(":"))
    declared: dict[str, tuple[od.Declared, ...]] = {
        "stg_shipments": (
            od.Declared(
                kind="lag",
                column="shipped_at",
                basis="business",
                lag_seconds=SHIPMENTS_LAG_SECONDS,
            ),
        ),
        MART_MODEL: (
            od.Declared(
                kind="deadline",
                column=MART_DEADLINE_COLUMN,
                basis="capture",
                deadline=(hour, minute),
                timezone=MART_TIMEZONE,
            ),
        ),
    }
    models: dict[str, od.ModelNode] = {}
    children: dict[str, set[str]] = {}
    for name, parents in project_models():
        models[name] = od.ModelNode(name=name, declared=declared.get(name, ()))
        for parent in parents:
            children.setdefault(parent, set()).add(name)
    sources = {
        name: od.SourceNode(name=name, loaded_at_field=loaded_at)
        for name, loaded_at in project_sources()
    }
    return od.ProjectGraph(
        models=models,
        sources=sources,
        children={k: frozenset(v) for k, v in children.items()},
    )


def schedule_text(now: datetime) -> tuple[str, od.Derivation]:
    """``dex_schedule.yml`` as ``transform plan`` writes a fresh one for the
    demo's project: the derived entries, then the job of held-out checks the
    demo's settings give. ``now`` is the moment the coming year starts from:
    the demo's one clock."""

    from types import SimpleNamespace

    from ..transform.orchestration_jobs_plan import derived_job, jobs_block

    settings = demo_orchestration_config()
    derivation = od.derive(
        project_graph(),
        od.Settings(
            lead_seconds=settings.deadline_lead_seconds,
            lag_margin_seconds=settings.lag_margin_seconds,
            default_cron=settings.default_schedule.cron,
            default_tz=settings.default_schedule.tz,
            now=now,
            partition_metadata=False,
        ),
    )
    # `derived_job` reads the settings off an engine's config, and nothing else.
    job = derived_job(SimpleNamespace(config=SimpleNamespace(orchestration=settings)))
    return derivation.text() + jobs_block(job), derivation


def demo_orchestration_config() -> OrchestrationConfig:
    """The ``orchestration:`` block the demo writes: where the project is, and
    nothing else. No ``vendor``: with it set, every later ``transform plan``
    would derive the schedule and load the code location. No ``instance.url``:
    with it set, every ``maintain incidents`` asks that address for run
    history, whether ``dg dev`` runs or not. The next steps name both settings,
    for the user to write."""

    return OrchestrationConfig(path=ORCHESTRATION_DIR)


def build_orchestration(
    warehouse: Path, now: datetime, version: str | None
) -> DemoOrchestration:
    """The orchestration files for the warehouse at ``warehouse`` (absolute),
    with the schedule derived at ``now``. ``version`` pins the code location's
    dependency where the engine is a release. Pure: no I/O."""

    schedule, derivation = schedule_text(now)
    src = f"{ORCHESTRATION_DIR}/src/{PACKAGE}"
    files = (
        (f"{ORCHESTRATION_DIR}/pyproject.toml", _pyproject(version)),
        (f"{src}/__init__.py", ""),
        (f"{src}/definitions.py", _DEFINITIONS),
        (f"{src}/defs/__init__.py", ""),
        (f"{src}/defs/{COMPONENT}/defs.yaml", _defs_yaml()),
        (f"{ORCHESTRATION_DIR}/profiles.yml", _profiles(warehouse)),
        (f"{ORCHESTRATION_DIR}/{SCHEDULE_FILE}", schedule),
        (f"{DAGSTER_HOME_DIR}/dagster.yaml", _DAGSTER_YAML),
    )
    return DemoOrchestration(files=files, derivation=derivation)


def orchestration_digest(orchestration: DemoOrchestration) -> str:
    """A sha256 over every file's path and text, in order."""

    import hashlib

    digest = hashlib.sha256()
    for path, text in orchestration.files:
        digest.update(path.encode("utf-8") + b"\x00" + text.encode("utf-8") + b"\x00")
    return digest.hexdigest()


def write_orchestration(
    root: Path, orchestration: DemoOrchestration
) -> tuple[list[Path], list[Path]]:
    """Write every file under ``root``, create-only and with LF line endings,
    or none: a write that fails or is interrupted part way removes the files
    and folders it made before raising. Returns what it made, for a caller
    whose own step fails afterwards to take back.

    The two folders it owns, ``orchestration/`` and ``dagster_home/`` under the
    demo's folder, are each claimed with an exclusive ``mkdir`` before anything
    is written: one that already exists (another run made it since the demo
    checked) is refused, never written into. Every folder below them is created
    exclusively too. A path the rollback could not remove is named in a note
    on the error raised, which stays the original one."""

    from .warehouse import DemoTargetExistsError

    made_files: list[Path] = []
    made_dirs: list[Path] = []
    owned = sorted(
        {
            root.joinpath(*Path(relative).parts[:2])
            for relative, _ in orchestration.files
        }
    )
    try:
        for folder in owned:
            try:
                folder.mkdir()
            except FileExistsError:
                raise DemoTargetExistsError(
                    f"'{folder.as_posix()}' appeared while dex demo ran, so another "
                    "run is likely writing to this directory. It was left as it "
                    "is, and nothing this run made was kept"
                ) from None
            made_dirs.append(folder)
        for relative, text in orchestration.files:
            destination = root / relative
            missing: list[Path] = []
            parent = destination.parent
            while not parent.exists():
                missing.append(parent)
                parent = parent.parent
            for directory in reversed(missing):
                directory.mkdir()
                made_dirs.append(directory)
            with destination.open("x", encoding="utf-8", newline="\n") as handle:
                made_files.append(destination)
                handle.write(text)
    except BaseException as error:
        left = rollback(made_files, made_dirs)
        if left:
            error.add_note(
                "dex demo could not remove what it had written: "
                + ", ".join(path.as_posix() for path in left)
            )
        raise
    return made_files, made_dirs


def rollback(files: list[Path], directories: list[Path]) -> list[Path]:
    """Remove what a write made, newest first, and return each path that could
    not be removed: every other path is still tried."""

    left: list[Path] = []
    for path in reversed(files):
        try:
            path.unlink()
        except FileNotFoundError:
            pass
        except OSError:
            left.append(path)
    for path in reversed(directories):
        try:
            path.rmdir()
        except FileNotFoundError:
            pass
        except OSError:
            left.append(path)
    return left


def _dg(install_pending: bool = False) -> Path:
    """The ``dg`` the printed command runs: the one beside this interpreter,
    else the one on ``PATH`` (a ``pip install --user`` puts its scripts apart
    from the interpreter). With neither, where the install would put it."""

    from ..transform.orchestration_load_check import dg_executable

    beside = dg_executable()
    if install_pending or beside.is_file():
        return beside
    found = shutil.which("dg")
    return Path(found) if found else beside


def _path_entry(folder: PurePath) -> str:
    """``folder`` as an entry of a POSIX shell's ``PATH``, where a drive's colon
    would split it: ``C:/x`` is ``/c/x``, as Git Bash spells it."""

    spelled = folder.as_posix()
    if folder.drive.endswith(":"):
        return f"/{folder.drive[0].lower()}{spelled[len(folder.drive) :]}"
    return spelled


def dg_dev_command(
    location: PurePath, home: Path, *, install_pending: bool = False
) -> str:
    """The command that runs the orchestration project under ``dg dev``, as
    typed into any shell (#1897). ``uv tool install`` exposes ``dex`` alone, so
    ``dg`` is named by its full path, and its folder comes first on ``PATH``
    for this one command, which is where dagster-dbt finds ``dbt``.
    ``DAGSTER_HOME`` is the demo's (absolute, as Dagster requires), and
    ``--target-path`` names the project from where the command is typed."""

    dg = _dg(install_pending)
    return (
        f'PATH={shlex.quote(_path_entry(dg.parent))}:"$PATH" '
        f"DAGSTER_HOME={shlex.quote(home.as_posix())} "
        f"{shlex.quote(dg.as_posix())} dev "
        f"--target-path {shlex.quote(location.as_posix())}"
    )


def extra_missing() -> list[str]:
    """The ``[dagster]`` distributions this environment lacks."""

    from ..dagster_dependency import missing_distributions

    return missing_distributions()


__all__ = [
    "COMPONENT",
    "DAGSTER_HOME_DIR",
    "DAGSTER_TARGET_PATH",
    "DEPLOY_SCHEMA",
    "DEPLOY_TARGET",
    "INSTANCE_URL",
    "ORCHESTRATION_DIR",
    "PACKAGE",
    "DemoOrchestration",
    "build_orchestration",
    "demo_orchestration_config",
    "dg_dev_command",
    "extra_missing",
    "orchestration_digest",
    "project_graph",
    "rollback",
    "schedule_text",
    "write_orchestration",
]
