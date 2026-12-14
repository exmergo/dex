"""Which builds go through Dagster, and what they select and report (#1726).

``transform build --for-plan <id>`` (or ``--for-plan-file``) on a plan that
touched orchestration materializes the plan's selection through Dagster, in the
component's ``dev_build`` mode, on the dev target. This module holds every part
of that which needs no Dagster, so a refusal it raises comes before Dagster is
imported; :mod:`exmergo_dex_core.dagster.dev_build` loads and runs.

**Which plans.** A plan takes the Dagster path when ``orchestration.vendor`` is
set and the plan holds an ``orchestration_yml`` edit (it writes a file under
``orchestration.path``: the schedule, or a component's ``defs.yaml``). Every
other build, a plan with orchestration off or one that touched no orchestration
file included, runs as it always has.

**What is checked before anything is built**, after ``assert_dev_target``:
the ``[dagster]`` extra is installed; ``orchestration.path`` holds a ``dg``
project that is not ejected; it holds the Dex component and no plain
``dagster_dbt.DbtProjectComponent`` (which would run dbt on its own target);
and ``--cold-deps`` is not asked for, since the component builds the dbt project
its ``defs.yaml`` names, never a reinstalled copy.

**The selection.** The models the plan edits (each model file it writes, by
the label :func:`~.evidence.required_nodes` gives it), with each model whose
``dex_schedule.yml`` entry the plan adds or changes, read against the schedule
as it stood before the plan (recorded at apply, else the file on disk or git's
``HEAD`` blob that hashes to the plan's preimage; where none reads, every model
entry the plan's schedule holds counts, and a note says so). Narrowed to what
``dbt ls`` lists on the dev target for ``--select`` (the project's own default
selection without it). A ``--select`` that leaves nothing of the selection is
refused, never built as everything; one naming models outside it is narrowed,
and said.

**The run.** :func:`OrchestratedBuild.runner` is the runner ``transform build``
hands its engine. Every dbt command but ``build`` (deps, the seed check, the
compile ``guards.approved_functions`` asks for) runs as it does for any build.
``build`` becomes: ``dbt ls`` on the dev target into the build's artifact
directory (which parses the project there), then the Dagster load and run. The
run's dbt writes its ``run_results.json`` and its manifest into that directory
and its structured events are the command's output, so the build's summary,
evidence, verification and completion read that run exactly as they read a
plain build.
"""

from __future__ import annotations

import contextlib
import json
import subprocess
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import yaml

from ..errors import DexError, RequestError
from .plans import EditKind, EditOp

__all__ = [
    "MODE",
    "DevBuildLoadError",
    "OrchestratedBuild",
    "OrchestrationBuildError",
    "completion_input",
    "prepare",
    "schedule_preimages",
    "takes_dagster_path",
]

#: The mode ``data.completion.orchestration`` says the build ran in.
MODE = "dev_build"
#: The schedule file the selection reads.
SCHEDULE_FILE = "dex_schedule.yml"
#: The component types a code location may hold.
_DEX_COMPONENT = "exmergo_dex_core.dagster.DexDbtProjectComponent"
_PLAIN_COMPONENT = "dagster_dbt.DbtProjectComponent"
#: The resource types a build materializes, as ``dbt ls`` names them.
_BUILDABLE = ("model", "seed", "snapshot")
#: How long the run's dbt may take before it is stopped: the plain build's cap.
DEFAULT_TIMEOUT_SECONDS = 600.0


class OrchestrationBuildError(RequestError):
    """A build through Dagster refused before anything was built."""


class DevBuildLoadError(DexError):
    """The code location did not load in ``dev_build``: the component's own
    refusal, or the type and place of what a project file raised, with no
    traceback. Raised by :mod:`exmergo_dex_core.dagster.dev_build`; defined
    here, where nothing imports Dagster, so a caller can catch it on any
    install."""


# --- which plans -------------------------------------------------------------------


def _plan_edits(
    engine: Any, for_plan: str | None, for_plan_document: Any
) -> list[Any] | None:
    if for_plan:
        return list(
            engine.require_full_store("reading a plan").load_plan(for_plan).edits
        )
    if for_plan_document is not None:
        from .portable import verify_plan_document

        return [e.as_edit() for e in verify_plan_document(for_plan_document).edits]
    return None


def takes_dagster_path(config: Any, edits: Sequence[Any] | None) -> bool:
    """Whether a build for a plan with ``edits`` goes through Dagster."""

    orchestration = getattr(config, "orchestration", None)
    if not edits or not getattr(orchestration, "enabled", False):
        return False
    return any(getattr(e, "kind", None) is EditKind.ORCHESTRATION_YML for e in edits)


# --- the schedule's changes --------------------------------------------------------


def _is_schedule(edit: Any) -> bool:
    return (
        getattr(edit, "kind", None) is EditKind.ORCHESTRATION_YML
        and Path(edit.path).name == SCHEDULE_FILE
    )


def schedule_preimages(edits: Iterable[Any], repo_root: Path) -> dict[str, str]:
    """Each ``dex_schedule.yml`` a plan writes, as it reads before the write.

    Recorded by ``transform apply`` beside the model files' preimages, so a build
    through Dagster reads which entries the plan added or changed. Best effort:
    an unreadable file is left out, and the build says so.
    """

    found: dict[str, str] = {}
    for edit in edits:
        if not _is_schedule(edit):
            continue
        path = Path(repo_root) / edit.path
        with contextlib.suppress(OSError, UnicodeDecodeError):
            if path.is_file():
                found[edit.path] = path.read_text(encoding="utf-8")
    return found


def _git_head(repo_root: Path, path: str) -> str | None:
    try:
        done = subprocess.run(  # noqa: S603 - a fixed git argv
            ["git", "-C", str(repo_root), "show", f"HEAD:{path}"],  # noqa: S607
            capture_output=True,
            timeout=30,
            check=False,
        )
    except (OSError, subprocess.SubprocessError):
        return None
    if done.returncode != 0:
        return None
    try:
        # As Dex reads a file: universal newlines, so a blob git stored with
        # CRLF hashes as the same text read from disk.
        return done.stdout.decode("utf-8").replace("\r\n", "\n")
    except UnicodeDecodeError:
        return None


def _entries(text: str) -> dict[str, tuple[Any, ...]]:
    """The model entries of a schedule's text, each reduced to what it applies."""

    from ..orchestration_schedule import load_schedule

    loaded = load_schedule(text)
    return {
        entry.name: (
            entry.trigger,
            entry.cron,
            entry.tz,
            entry.freshness,
            entry.probe,
        )
        for entry in loaded.models()
    }


def schedule_changes(
    edits: Sequence[Any],
    recorded: Mapping[str, str] | None,
    repo_root: Path | None,
) -> tuple[list[str], list[str]]:
    """The models whose schedule entry the plan adds or changes, and notes.

    Read against the schedule before the plan: what apply recorded, else the
    file on disk (an unapplied plan) or the ``HEAD`` blob, where either hashes
    to the plan's preimage. A plan that creates the file adds every entry it
    holds. Where the earlier file cannot be read, every
    model entry the plan's file holds counts, and a note says so.
    """

    from ..edits import content_hash

    models: list[str] = []
    notes: list[str] = []
    for edit in edits:
        if not _is_schedule(edit) or edit.op is EditOp.DELETE:
            continue
        try:
            after = _entries(edit.new_content or "")
        except Exception:
            notes.append(
                f"{edit.path}: the plan's schedule does not read as a schedule, so "
                "no entry of it is selected"
            )
            continue
        expected = edit.old_content_hash
        before: dict[str, tuple[Any, ...]] | None = {} if expected is None else None
        if before is None:
            text = (recorded or {}).get(edit.path)
            if text is None and repo_root is not None:
                # An unapplied plan: the file on disk is still the one it read.
                on_disk = None
                with contextlib.suppress(OSError, UnicodeDecodeError):
                    on_disk = (Path(repo_root) / edit.path).read_text(encoding="utf-8")
                if on_disk is not None and content_hash(on_disk) == expected:
                    text = on_disk
            if text is None and repo_root is not None:
                head = _git_head(repo_root, edit.path)
                if head is not None and content_hash(head) == expected:
                    text = head
            if text is not None:
                with contextlib.suppress(Exception):
                    before = _entries(text)
        if before is None:
            notes.append(
                f"{edit.path}: the schedule as it stood before the plan could not be "
                "read, so every model entry the plan's schedule holds is selected"
            )
            before = {}
        models.extend(
            name for name, applied in after.items() if before.get(name) != applied
        )
    return list(dict.fromkeys(models)), notes


# --- the static checks -------------------------------------------------------------


def _component_types(orchestration_dir: Path) -> list[str]:
    from .orchestration_load_check import _component_files

    found: list[str] = []
    if not orchestration_dir.is_dir():
        return found
    for path in _component_files(orchestration_dir):
        try:
            documents = list(yaml.safe_load_all(path.read_text(encoding="utf-8")))
        except (OSError, UnicodeDecodeError, yaml.YAMLError):
            continue
        found.extend(
            str(d.get("type"))
            for d in documents
            if isinstance(d, Mapping) and d.get("type")
        )
    return found


def _check_location(orchestration_dir: Path, path: str) -> None:
    from .orchestration_eject import MARKER_FILE, read_marker
    from .orchestration_load_check import _is_dg_project

    if not _is_dg_project(orchestration_dir):
        raise OrchestrationBuildError(
            f"there is no Dagster project at {path} (orchestration.path) to build "
            "through: no pyproject.toml with a [tool.dg] table, and no dg.toml"
        )
    if read_marker(orchestration_dir) is not None:
        raise OrchestrationBuildError(
            f"the orchestration project at {path} is ejected ({MARKER_FILE}): its "
            "Python module has no dev_build mode, so Dex cannot load it on the dev "
            "target; build without --for-plan, or put the Dex component back"
        )
    types = _component_types(orchestration_dir)
    if _PLAIN_COMPONENT in types:
        raise OrchestrationBuildError(
            f"the orchestration project at {path} holds a plain "
            f"{_PLAIN_COMPONENT}, which runs dbt on the target its defs.yaml names "
            "and has no dev_build mode; only the Dex component is built through "
            "Dagster"
        )
    if _DEX_COMPONENT not in types:
        raise OrchestrationBuildError(
            f"the orchestration project at {path} holds no {_DEX_COMPONENT}, so "
            "there is no component to load in dev_build"
        )


# --- the build ---------------------------------------------------------------------


def _flag(argv: Sequence[str], name: str) -> str | None:
    if name in argv:
        index = list(argv).index(name)
        if index + 1 < len(argv):
            return argv[index + 1]
    return None


def _listed(stdout: str) -> set[str]:
    """The unique ids ``dbt ls --output json`` printed: under ``--log-format
    json`` each is a PrintEvent whose message is the node's own JSON."""

    listed: set[str] = set()
    for line in (stdout or "").splitlines():
        with contextlib.suppress(ValueError, TypeError, KeyError, AttributeError):
            event = json.loads(line)
            if event["info"]["name"] == "PrintEvent":
                listed.add(json.loads(event["data"]["msg"])["unique_id"])
    return listed


def _listing(dbt: str, flags: Sequence[str], select: str | None) -> list[str]:
    """``dbt ls`` of the buildable nodes ``select`` names, as unique ids."""

    argv = [dbt, "ls", "--quiet"]
    for kind in _BUILDABLE:
        argv += ["--resource-type", kind]
    argv += ["--output", "json", "--output-keys", "unique_id", *flags]
    if select:
        argv += ["--select", select]
    return argv


def _by_label(manifest: Mapping[str, Any]) -> dict[str, str]:
    """Each buildable node's unique id by every name a plan may give it: its
    label (``dim_customers.v2``), and a versioned model's bare name for the
    version an unversioned ``ref()`` resolves to."""

    from ..node_ids import manifest_node_label

    found: dict[str, str] = {}
    for unique_id, node in (manifest.get("nodes") or {}).items():
        if not isinstance(node, Mapping) or node.get("resource_type") not in _BUILDABLE:
            continue
        found.setdefault(manifest_node_label(unique_id, node), unique_id)
        version = node.get("version")
        if version is not None and str(version) == str(node.get("latest_version")):
            found.setdefault(str(node.get("name")), unique_id)
    return found


@dataclass
class OrchestratedBuild:
    """A build that goes through Dagster: what it selects, and what it did."""

    orchestration_dir: Path
    orchestration_path: str
    project_dir: Path
    #: The labels of the models the plan edits, and of the models whose
    #: schedule entry it adds or changes.
    edited: list[str]
    scheduled: list[str]
    notes: list[str] = field(default_factory=list)
    timeout: float = DEFAULT_TIMEOUT_SECONDS
    #: Filled in by the run.
    selected: list[str] = field(default_factory=list)
    labels: dict[str, str] = field(default_factory=dict)
    run: Any = None
    loaded: bool = False
    preselected: bool = False

    def runner(
        self,
        *,
        connector: str | None,
        paradigm: Any,
        ceiling: float | None,
        cwd: Path,
    ) -> Callable[[list[str]], subprocess.CompletedProcess]:
        """The runner the build's engine runs dbt with: ``build`` through
        Dagster, every other command as any build runs it."""

        from .build import (
            _DBT_TIMEOUT_SECONDS,
            _build_env,
            _child_environ,
            _default_runner,
        )

        environ = _build_env(connector, paradigm, ceiling) or _child_environ()
        default = _default_runner(_DBT_TIMEOUT_SECONDS, Path(cwd), env=environ)

        def run(argv: list[str]) -> subprocess.CompletedProcess:
            if len(argv) < 2 or argv[1] != "build":
                return default(argv)
            return self._build(argv, default, environ)

        return run

    def select_from(
        self, listed: set[str], manifest: Mapping[str, Any], select: str | None
    ) -> None:
        """The plan's selection, narrowed to ``listed`` (what ``dbt ls``
        listed for ``--select``), with its notes; refuses a ``--select`` that
        leaves nothing of it."""

        from ..node_ids import manifest_node_label

        by_label = _by_label(manifest)
        wanted = list(dict.fromkeys([*self.edited, *self.scheduled]))
        unknown = [name for name in wanted if name not in by_label]
        if unknown:
            self.notes.append(
                "not in the dev target's manifest, so not selected: "
                + ", ".join(sorted(unknown)[:5])
                + (f" and {len(unknown) - 5} more" if len(unknown) > 5 else "")
            )
        planned = [by_label[name] for name in wanted if name in by_label]
        selected = [u for u in planned if u in listed]
        outside = [u for u in planned if u not in listed]
        if select and planned and not selected:
            raise OrchestrationBuildError(
                f"--select {select!r} names none of the plan's selection "
                f"({len(planned)} model(s)); nothing is built, and a build through "
                "Dagster never builds everything in its place"
            )
        if outside:
            self.notes.append(
                f"{len(outside)} model(s) of the plan's selection are outside "
                + (f"--select {select!r}" if select else "dbt's default selection")
                + " and were not built"
            )
        if select:
            beyond = len(listed - set(planned))
            if beyond:
                self.notes.append(
                    f"--select {select!r} also names {beyond} node(s) outside the "
                    "plan's selection; a build through Dagster builds the plan's "
                    "selection only"
                )
        self.selected = selected
        nodes = manifest.get("nodes") or {}
        # dbt's own label, as the rest of data.completion names a node: a
        # versioned model by `name.vN`, never the bare name that also finds it.
        self.labels = {u: manifest_node_label(u, nodes.get(u)) for u in planned}

    def preselect(
        self, *, target: str, select: str | None, timeout: float = 300.0
    ) -> None:
        """The selection, read before any dbt step of the build runs: a free
        ``dbt ls`` on the dev target into a throwaway folder. Where it cannot
        run, the build reads the selection from its own ``dbt ls`` instead."""

        import tempfile

        from .build import _child_environ, _dbt_executable, profiles_dir

        project = Path(self.project_dir).resolve()
        with tempfile.TemporaryDirectory(prefix="dex-select-") as scratch:
            flags = [
                "--target",
                target,
                "--project-dir",
                str(project),
                "--profiles-dir",
                str(profiles_dir(project).resolve()),
                "--log-format",
                "json",
                "--target-path",
                scratch,
            ]
            try:
                done = subprocess.run(  # noqa: S603 - an engine-built dbt argv
                    _listing(_dbt_executable(), flags, select),
                    capture_output=True,
                    text=True,
                    timeout=timeout,
                    check=False,
                    cwd=str(project),
                    env=_child_environ(),
                )
            except (OSError, subprocess.SubprocessError):
                return
            if done.returncode != 0:
                return
            manifest: Mapping[str, Any] = {}
            with contextlib.suppress(OSError, ValueError):
                manifest = json.loads(
                    (Path(scratch) / "manifest.json").read_text(encoding="utf-8")
                )
        if not manifest:
            return
        self.select_from(_listed(done.stdout), manifest, select)
        self.preselected = True

    def _build(
        self,
        argv: list[str],
        default: Callable[[list[str]], subprocess.CompletedProcess],
        environ: Mapping[str, str],
    ) -> subprocess.CompletedProcess:
        from .artifact_runtime import artifact_paths, clear_run_results

        target = _flag(argv, "--target")
        artifacts = _flag(argv, "--target-path")
        profiles = _flag(argv, "--profiles-dir")
        project = _flag(argv, "--project-dir")
        select = _flag(argv, "--select")
        if not (target and artifacts and profiles and project):
            raise OrchestrationBuildError(
                "the build's dbt command lacks a target, a target path, a profiles "
                "folder or a project; nothing was built"
            )
        flags = [
            "--target",
            target,
            "--project-dir",
            project,
            "--profiles-dir",
            profiles,
            "--log-format",
            "json",
            "--target-path",
            artifacts,
        ]
        listed_run = default(_listing(argv[0], flags, select))
        if listed_run.returncode != 0:
            # The project does not parse on the dev target: the build fails as
            # a plain build fails, with dbt's own words.
            return listed_run
        if not self.preselected:
            manifest: Mapping[str, Any] = {}
            with contextlib.suppress(OSError, ValueError):
                manifest = json.loads(
                    artifact_paths(artifacts).manifest.read_text(encoding="utf-8")
                )
            self.select_from(_listed(listed_run.stdout), manifest, select)
        selected = self.selected
        clear_run_results(artifacts)

        from ..dagster.component import DevBuild
        from ..dagster.dev_build import RunTrace, run_dev_build

        trace = RunTrace()
        build = DevBuild(
            target=target,
            target_path=Path(artifacts),
            profiles_dir=Path(profiles),
            project_dir=Path(project),
            dbt_executable=argv[0],
            environ=dict(environ),
            cli_args=("--full-refresh",) if "--full-refresh" in argv else (),
            trace=trace,
        )
        self.run = run_dev_build(
            self.orchestration_dir, build, selected, timeout=self.timeout
        )
        self.loaded = True
        stdout = "\n".join(json.dumps(event) for event in trace.events)
        if trace.returncodes:
            returncode = trace.returncodes[-1]
        else:
            returncode = 0 if self.run.success else 1
        if not self.run.success and returncode == 0:
            # dbt exited 0 and the run failed after it: the build fails with
            # the run, whatever dbt's own code says.
            returncode = 1
            if not (self.run.interrupted or self.run.timed_out):
                self.notes.append("the Dagster run failed after dbt exited 0")
        if self.run.interrupted or self.run.timed_out:
            returncode = returncode or 1
            self.notes.append(
                "the build was interrupted"
                if self.run.interrupted
                else f"the run's dbt was stopped at the build's {self.timeout:g}s cap"
            )
        dbt_argv = [argv[0], "build", *flags]
        return subprocess.CompletedProcess(dbt_argv, returncode, stdout, "")


def prepare(
    engine: Any,
    *,
    target: str | None,
    for_plan: str | None,
    for_plan_document: Any,
    cold_deps: bool,
    select: str | None = None,
) -> OrchestratedBuild | None:
    """The build through Dagster this command is, or ``None`` for a plain one.

    Refuses, before anything is built and before Dagster is imported: a target
    ``assert_dev_target`` refuses, ``--cold-deps``, a missing ``[dagster]``
    extra, and a code location that is not the Dex component's.
    """

    from ..dagster_dependency import ensure_available
    from .build import assert_dev_target
    from .evidence import required_nodes

    if not for_plan and for_plan_document is None:
        # No plan named: nothing says the build is for an orchestration change.
        return None
    config = engine.config
    edits = None
    with contextlib.suppress(Exception):
        edits = _plan_edits(engine, for_plan, for_plan_document)
    if edits is None or not takes_dagster_path(config, edits):
        return None
    assert_dev_target(
        target or config.dbt_target or "dev",
        config.dbt_target,
        prod=getattr(config, "dbt_prod_target", None),
    )
    if cold_deps:
        raise OrchestrationBuildError(
            "--cold-deps is refused on a build that goes through Dagster: the "
            "component builds the dbt project its defs.yaml names, never a "
            "reinstalled copy; build the plan without --cold-deps, and prove a "
            "reinstall with a plain build"
        )
    ensure_available()
    repo_root = Path(engine.require_repo_root("building through Dagster"))
    path = config.orchestration.path
    orchestration_dir = repo_root / path
    _check_location(orchestration_dir, path)
    project = Path(engine.project_dir())
    required, _basis, _undetermined = required_nodes(list(edits), project)
    edited = [name for name in required if required.kinds.get(name, "model") == "model"]
    recorded = None
    if for_plan:
        with contextlib.suppress(Exception):
            recorded = (
                engine.require_full_store("reading a plan")
                .load_plan(for_plan)
                .baseline_sources
            )
    scheduled, notes = schedule_changes(list(edits), recorded, repo_root)
    orchestrated = OrchestratedBuild(
        orchestration_dir=orchestration_dir,
        orchestration_path=path,
        project_dir=project,
        edited=edited,
        scheduled=scheduled,
        notes=notes,
        timeout=DEFAULT_TIMEOUT_SECONDS,
    )
    # Ahead of every dbt step the build runs (deps, a stale seed's reload, the
    # compile), so a `--select` naming none of the plan refuses with nothing
    # built.
    orchestrated.preselect(target=target or config.dbt_target or "dev", select=select)
    return orchestrated


# --- what data.completion says ------------------------------------------------------


def completion_input(
    orchestrated: OrchestratedBuild | None, evidence: Any
) -> dict[str, Any] | None:
    """The ``orchestration`` record ``data.completion`` carries, read from
    Dagster's events and the run's own ``run_results.json`` together.

    Each selected model is ``built`` (materialized, and dbt says ``success``),
    ``skipped``, ``failed``, ``not_run``, ``not_an_asset`` (no asset stands for
    it: an ephemeral model), or ``disagrees`` (Dagster and dbt tell it apart).
    """

    from .evidence import FAILED_STATUSES, SKIPPED_STATUSES

    if orchestrated is None:
        return None
    run = orchestrated.run
    statuses: dict[str, str] = {}
    labels = dict(orchestrated.labels)
    for node in getattr(evidence, "nodes", None) or ():
        statuses[node.unique_id] = str(node.status).lower()
        labels.setdefault(node.unique_id, node.name)
    if run is None:
        return {
            "mode": "unproven",
            "run": "not_run",
            "selected": len(orchestrated.selected),
            "materialized": 0,
            "agrees": True,
            "models": [],
        }
    materialized = set(run.materialized)
    not_assets = set(run.not_assets)
    checks_by_model: dict[str, list[Any]] = {}
    for check in run.checks:
        checks_by_model.setdefault(check.asset, []).append(check)
    models: list[dict[str, Any]] = []
    for unique_id in orchestrated.selected:
        status = statuses.get(unique_id)
        made = unique_id in materialized
        if unique_id in not_assets:
            verdict = "not_an_asset"
        elif made and status == "success":
            verdict = "built"
        elif not made and status in SKIPPED_STATUSES:
            verdict = "skipped"
        elif not made and status in FAILED_STATUSES:
            verdict = "failed"
        elif not made and status is None:
            verdict = "not_run"
        else:
            verdict = "disagrees"
        checks = checks_by_model.get(unique_id, [])
        models.append(
            {
                "model": labels.get(unique_id, unique_id),
                "status": verdict,
                "checks_passed": sum(1 for c in checks if c.passed),
                "blocking_failed": sorted(
                    labels.get(c.unique_id or "", c.test or "")
                    for c in checks
                    if not c.passed and c.blocking
                ),
            }
        )
    # Every materialization is a built model: one the selection did not ask
    # for, or one dbt did not build, is a disagreement too.
    models.extend(
        {
            "model": labels.get(unique_id, unique_id),
            "status": "disagrees",
            "checks_passed": 0,
            "blocking_failed": [],
        }
        for unique_id in sorted(materialized - set(orchestrated.selected))
    )
    if run.interrupted:
        state = "interrupted"
    elif run.timed_out:
        state = "timed_out"
    elif run.run_id is None:
        state = "not_run"
    else:
        state = "succeeded" if run.success else "failed"
    # The mode as the materializations carry it: one that carries another,
    # or none, is a run Dex cannot say was its dev build.
    stamped = set(getattr(run, "modes", ()) or ()) <= {MODE}
    if not stamped:
        for model in models:
            if model["status"] == "built":
                model["status"] = "disagrees"
    modes = set(getattr(run, "modes", ()) or ())
    if modes:
        mode = MODE if stamped else "mixed"
    else:
        # Nothing materialized: the mode is the one the stored run carries,
        # else nothing proves it.
        mode = MODE if getattr(run, "run_mode", None) == MODE else "unproven"
    out = {
        "mode": mode,
        "run": state,
        "selected": len(orchestrated.selected),
        "materialized": len(materialized),
        "agrees": stamped and not any(m["status"] == "disagrees" for m in models),
        "models": models,
    }
    # A model a `partitions` entry names is built unpartitioned in dev_build,
    # as plain `dbt build` builds it (#1738): its windowed run is unproven.
    unexercised = getattr(run, "partitions_not_exercised", ()) or ()
    if unexercised:
        out["partitions_not_exercised"] = sorted(
            labels.get(unique_id, unique_id) for unique_id in unexercised
        )
    return out
