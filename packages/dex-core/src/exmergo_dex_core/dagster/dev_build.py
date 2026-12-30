"""Materialize a plan's selection through Dagster, on the dev target (#1726).

``transform build --for-plan`` on a plan that touched orchestration reaches
here (:mod:`exmergo_dex_core.transform.orchestration_build` decides which plans
do, and holds everything that needs no Dagster). Three steps, each in Dex's
own process:

- :func:`load` constructs the code location the way ``dg`` does
  (``ComponentTree.for_project``, then ``build_defs``) inside
  :func:`~.component._dev_build_load`, which selects the component's
  ``dev_build`` mode for that load only. The component then sets Dex's dev
  target, reads the manifest Dex parsed into the build's artifact directory
  and writes no defs state and no graph file. Nothing is refreshed: the state
  a deployment load left is never read.
- :func:`materialize` runs the selected assets with the implicit global asset
  job on an ephemeral instance (``DagsterInstance.ephemeral()``), so nothing is
  written under ``DAGSTER_HOME``, and reads back what Dagster did: each
  ``ASSET_MATERIALIZATION``, each ``ASSET_CHECK_EVALUATION``, and whether the
  run was interrupted or timed out.
- :func:`execute_dev_build` is what the component's ``execute`` runs under
  ``dev_build``: dbt ``build`` with the build's own flags, its artifacts in the
  build's directory, and Dex's own child environment, with each materialization
  stamped ``dex/load_mode: dev_build``.

Only codes, counts and manifest identifiers leave: the run's dbt events are
kept as dbt wrote them for the build's own summary (which redacts them as it
does a plain build's), and nothing here reads a row.
"""

from __future__ import annotations

import contextlib
import importlib
import io
import logging
import os
import subprocess
import sys
import threading
from collections.abc import Callable, Iterator, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from ..errors import DexError
from ..orchestration_pool import dbt_started
from ..orchestration_templates import DexComponentError
from ..transform.orchestration_build import DevBuildLoadError
from .component import (
    DEV_BUILD,
    LOAD_MODE_METADATA_KEY,
    DevBuild,
    _dev_build_load,
)
from .ejected import materialization_args

__all__ = [
    "CheckRecord",
    "DevBuildLoadError",
    "DevBuildRun",
    "RunTrace",
    "execute_dev_build",
    "run_dev_build",
]

#: The dbt command a dev build runs: the one ``transform build`` runs.
_DBT_COMMAND = "build"
#: The run's console logger, held above everything it logs.
_QUIET = {"log_level": "CRITICAL"}


@dataclass
class RunTrace:
    """What the run's dbt did, filled in while it runs.

    ``events`` are dbt's own structured log events, as it printed them; the
    build's summary reads them as it reads a plain build's stdout.
    ``processes`` are the dbt processes the run started, so none outlives the
    build.
    """

    events: list[Mapping[str, Any]] = field(default_factory=list)
    processes: list[subprocess.Popen] = field(default_factory=list)
    returncodes: list[int] = field(default_factory=list)
    invoked: int = 0
    #: Set once the build's cap has passed: a dbt the run starts after it
    #: is stopped as it starts.
    expired: threading.Event = field(default_factory=threading.Event)
    #: The unique ids of the models a ``partitions`` entry names (#1738),
    #: which the component built unpartitioned in ``dev_build``.
    partitions_not_exercised: list[str] = field(default_factory=list)
    #: What the build's ``on_expire`` hook reported when the cap passed: the
    #: connector stopping dbt's statement on the warehouse (#1817).
    stop: Any = None


@dataclass(frozen=True)
class CheckRecord:
    """One asset check's evaluation: the dbt test it ran, by manifest id."""

    asset: str
    unique_id: str | None
    test: str | None
    passed: bool
    blocking: bool


@dataclass(frozen=True)
class DevBuildRun:
    """What one dev build's run did, read from Dagster's events."""

    run_id: str | None
    success: bool
    #: The dbt unique id of each asset the run materialized.
    materialized: tuple[str, ...]
    checks: tuple[CheckRecord, ...]
    #: The selected unique ids no asset in the code location stands for (an
    #: ephemeral model), so nothing was asked to materialize them.
    not_assets: tuple[str, ...]
    #: The load mode each materialization carries (``dex/load_mode``), read
    #: back from the run's events.
    modes: tuple[str, ...] = ()
    #: The run's own ``dex/load_mode`` tag, read back from the instance.
    run_mode: str | None = None
    interrupted: bool = False
    timed_out: bool = False
    #: The models a ``partitions`` entry names, built unpartitioned (#1738).
    partitions_not_exercised: tuple[str, ...] = ()


# --- the load ------------------------------------------------------------------------


def _flush_stdout() -> None:
    """Write out what Python and the C library each still hold for stdout, as
    far as each can: a failed flush loses held text, never the load's outcome."""

    with contextlib.suppress(AttributeError, OSError, ValueError):
        sys.__stdout__.flush()
    with contextlib.suppress(ImportError, AttributeError, OSError):
        import ctypes

        ctypes.CDLL("ucrtbase" if os.name == "nt" else None).fflush(None)


@contextlib.contextmanager
def _stdout_to(stream: Any) -> Iterator[None]:
    """What the process writes to its stdout goes to ``stream`` meanwhile: the
    CLI's stdout is its one JSON envelope (#1876).

    ``sys.stdout`` is redirected, and so is every logging handler already bound
    to it: dbt's event logger holds the stdout it was set up with, so its
    warnings (a selector that matches nothing, read while the component builds
    its jobs) would pass a redirect of ``sys.stdout`` alone. Each handler gets
    its stream back on the way out.

    Where ``stream`` has a file descriptor (stderr, for the load), stdout's
    descriptor is pointed at it too, and restored after: a child process and
    native code write there, past ``sys.stdout``."""

    stdout = sys.stdout
    moved: list[tuple[logging.StreamHandler, Any]] = []
    loggers = [logging.getLogger()] + [
        found
        for found in list(logging.Logger.manager.loggerDict.values())
        if isinstance(found, logging.Logger)
    ]
    for logger in loggers:
        for handler in list(logger.handlers):
            if not isinstance(handler, logging.StreamHandler) or isinstance(
                handler, logging.FileHandler
            ):
                continue
            if handler.stream is stdout or handler.stream is sys.__stdout__:
                moved.append((handler, handler.stream))
                handler.setStream(stream)
    try:
        with contextlib.ExitStack() as restore:
            try:
                out, to = sys.__stdout__.fileno(), stream.fileno()
            except (AttributeError, OSError, ValueError):
                # A side with no descriptor (stdout closed, an in-memory
                # sink): ``sys.stdout`` alone moves.
                pass
            else:
                # Flushed on both sides: what was held before belongs on
                # stdout, and what is still held at the end on ``stream``.
                _flush_stdout()
                saved = os.dup(out)
                restore.callback(os.close, saved)
                restore.callback(os.dup2, saved, out)
                restore.callback(_flush_stdout)
                os.dup2(to, out)
            restore.enter_context(contextlib.redirect_stdout(stream))
            yield
    finally:
        for handler, previous in moved:
            handler.setStream(previous)


@contextlib.contextmanager
def _importable(orchestration_dir: Path, root_module: str | None) -> Iterator[None]:
    """The project's ``src`` importable for the load, and its modules forgotten
    after it, so a later load imports the files as they then are.

    The import writes no bytecode: the project is the person's tree, and a dev
    build writes nothing there but its artifact directory (#1742), where an
    import would otherwise leave a ``__pycache__`` beside each module."""

    src = str(orchestration_dir / "src")
    before = set(sys.modules)
    wrote_bytecode = sys.dont_write_bytecode
    sys.dont_write_bytecode = True
    sys.path.insert(0, src)
    try:
        yield
    finally:
        sys.dont_write_bytecode = wrote_bytecode
        if src in sys.path:
            sys.path.remove(src)
        root = Path(src).resolve()
        for name in [m for m in sys.modules if m not in before]:
            if (root_module and name.split(".")[0] == root_module) or _under(
                sys.modules.get(name), root
            ):
                del sys.modules[name]
        importlib.invalidate_caches()


def _under(module: Any, root: Path) -> bool:
    """Whether ``module`` was imported from a file under ``root``."""

    found = getattr(module, "__file__", None)
    if not found:
        return False
    try:
        return Path(found).resolve().is_relative_to(root)
    except (OSError, ValueError):
        return False


def _root_module(orchestration_dir: Path) -> str | None:
    import tomllib

    try:
        document = tomllib.loads(
            (orchestration_dir / "pyproject.toml").read_text(encoding="utf-8")
        )
        name = document["tool"]["dg"]["project"]["root_module"]
    except (OSError, KeyError, TypeError, tomllib.TOMLDecodeError):
        return None
    return name if isinstance(name, str) else None


def _chain(error: BaseException) -> list[BaseException]:
    """``error`` and every error it was raised from, outermost first."""

    chain: list[BaseException] = []
    seen: BaseException | None = error
    while seen is not None and seen not in chain:
        chain.append(seen)
        seen = seen.__cause__ or seen.__context__
    return chain


def _reason(error: BaseException, orchestration_dir: Path) -> str:
    """What was wrong, without a traceback.

    A component tree wraps the component's own refusal in errors that only say
    where, so the chain is read for it: a Dex refusal is taken as it stands,
    Dagster's own duplicate-key refusal is named by its key, and anything else
    is its type and the last file of the project it was raised from, its
    message withheld. A project file raising text that reads like either is a
    project file: only where the error was raised decides (#1876)."""

    chain = _chain(error)
    for found in chain:
        # Dex's own refusal, raised in Dex's code: a project file raising one
        # of Dex's error types is a project file, and its words are withheld.
        if isinstance(found, DexError) and _raised_by_dex(found):
            # The component's refusal is read here in-process, so its message
            # is said as it stands, without the code's bracket (#1838).
            return getattr(found, "message", None) or str(found)
    duplicated = _dagster_duplicate_key(chain)
    if duplicated is not None:
        return f"duplicate asset key {duplicated}"
    kind = type(chain[-1]).__name__
    where = _raised_in(chain, orchestration_dir)
    # As the plan's load check reads a team's file (#1724): its message may
    # carry anything the file holds, so only its type and place are said.
    withheld = (
        "its message is withheld, since it comes from the code location's own "
        "files: run `dg check defs` there to read it"
    )
    return f"{kind} at {where}; {withheld}" if where else f"{kind}; {withheld}"


#: The installed engine's own folder: a frame there is Dex's code.
_DEX_ROOT = Path(__file__).resolve().parents[1]


def _last_frame_under(error: BaseException, root: Path) -> bool:
    """Whether ``error`` was raised from a frame in a file under ``root``."""

    import traceback

    frames = traceback.extract_tb(error.__traceback__)
    if not frames:
        return False
    try:
        return Path(frames[-1].filename).resolve().is_relative_to(root)
    except (OSError, ValueError):
        return False


def _raised_by_dex(error: BaseException) -> bool:
    """Whether ``error`` was raised from a frame in Dex's own package."""

    return _last_frame_under(error, _DEX_ROOT)


def _raised_by_dagster(error: BaseException) -> bool:
    """Whether ``error`` was raised from a frame in the installed Dagster: a
    project folder may hold the virtual environment Dagster is installed in,
    so Dagster is told by its own package, not by being outside the project."""

    import dagster

    return _last_frame_under(error, Path(dagster.__file__).resolve().parent)


def _raised_in(chain: Sequence[BaseException], orchestration_dir: Path) -> str | None:
    """The last frame inside the orchestration project any error in ``chain``
    passed through, as ``<path relative to the project>:<line>``."""

    import traceback

    root = orchestration_dir.resolve()
    for error in reversed(chain):
        found = None
        for frame in traceback.extract_tb(error.__traceback__):
            try:
                path = Path(frame.filename).resolve()
            except (OSError, ValueError):
                continue
            if path.is_relative_to(root):
                found = f"{path.relative_to(root).as_posix()} line {frame.lineno}"
        if found is not None:
            return found
    return None


def load(orchestration_dir: Path, build: DevBuild) -> Any:
    """The code location's definitions, loaded in ``dev_build``.

    Raises :class:`DevBuildLoadError` for anything that stops the load: a
    component refusal (its own message), a team's defs file that raises (its
    type and place), two assets over one key (Dagster's own refusal, with the
    files defining the key). What the code location prints while it loads goes
    to stderr: the CLI's stdout is its one JSON envelope (#1876).
    """

    import dagster as dg
    from dagster.components.core.component_tree import ComponentTree

    reason: str | None = None
    tree = None
    with (
        _stdout_to(sys.stderr),
        _importable(orchestration_dir, _root_module(orchestration_dir)),
        _dev_build_load(build),
    ):
        try:
            tree = ComponentTree.for_project(orchestration_dir)
            definitions = tree.build_defs()
            dg.Definitions.validate_loadable(definitions)
        except Exception as error:
            reason = _reason(error, orchestration_dir)
            # The definers are looked up under the gate that names the key.
            duplicated = _dagster_duplicate_key(_chain(error))
            if duplicated is not None and tree is not None:
                definers = _definers(tree, orchestration_dir, duplicated)
                if definers:
                    reason = f"{reason} (defined in {', '.join(definers)})"
        else:
            reason = _foreign_dbt_component(tree, build)
    if reason is not None:
        raise DevBuildLoadError(
            f"the code location did not load in dev_build: {reason}"
        )
    return definitions


def _dagster_duplicate_key(chain: Sequence[BaseException]) -> str | None:
    """The asset key Dagster's own duplicate-key refusal names, as Dagster
    wrote it: only a ``DagsterInvalidDefinitionError`` raised in Dagster's
    code is read, so a project file raising the same words names nothing. The
    words must be its whole message: Dagster also quotes a name it refuses, and
    that name is the project's."""

    import re

    from dagster import DagsterInvalidDefinitionError

    for error in chain:
        if not isinstance(error, DagsterInvalidDefinitionError):
            continue
        if not _raised_by_dagster(error):
            continue
        found = re.fullmatch(
            r"Duplicate asset key: (AssetKey\(\[[^\]]*\]\))", str(error)
        )
        if found:
            return found.group(1)
    return None


def _definers(tree: Any, orchestration_dir: Path, key: str) -> list[str]:
    """Each entry of the defs folder that defines ``key`` when built alone,
    followed down to the file (or the component's folder) that does, relative
    to the project: what a duplicate key names."""

    try:
        defs_dir = Path(tree.defs_module_path)
    except Exception:
        return []
    root = orchestration_dir.resolve()
    found: list[str] = []
    pending = [defs_dir]
    while pending:
        folder = pending.pop()
        for child in sorted(folder.iterdir()):
            if child.name.startswith(("_", ".")) or child.suffix not in {"", ".py"}:
                continue
            if not _defines(tree, child, key):
                continue
            leaf = child.is_file() or any(
                (child / name).is_file()
                for name in ("defs.yaml", "defs.yml", "component.yaml")
            )
            if not leaf:
                pending.append(child)
                continue
            with contextlib.suppress(ValueError):
                found.append(child.resolve().relative_to(root).as_posix())
    return sorted(found)


def _defines(tree: Any, path: Path, key: str) -> bool:
    import dagster as dg

    built = None
    with contextlib.suppress(Exception):
        built = tree.build_defs_at_path(path)
    if not isinstance(built, dg.Definitions):
        return False
    return key in {repr(k) for k in built.resolve_all_asset_keys()}


def _foreign_dbt_component(tree: Any, build: DevBuild) -> str | None:
    """A dbt component this load did not set on the dev target, if any: a
    plain ``DbtProjectComponent`` runs dbt on its own target, so the build
    refuses to run beside one."""

    from dagster_dbt import DbtProjectComponent

    for component in tree.get_all_components(of_type=DbtProjectComponent):
        if getattr(component, "_dev_build", None) is not build:
            return (
                f"it holds a {type(component).__name__} that is not the Dex "
                "component loaded for this build, which would run dbt on its own "
                "target"
            )
    return None


# --- the run ---------------------------------------------------------------------


def _unique_ids(definitions: Any) -> tuple[dict[str, Any], dict[Any, str]]:
    """Each dbt asset's key by unique id, and each check's test by check key."""

    import dagster as dg
    from dagster_dbt.asset_utils import DAGSTER_DBT_UNIQUE_ID_METADATA_KEY

    keys: dict[str, Any] = {}
    tests: dict[Any, str] = {}
    for assets_def in definitions.assets or ():
        if not isinstance(assets_def, dg.AssetsDefinition):
            continue
        for spec in assets_def.specs:
            unique_id = spec.metadata.get(DAGSTER_DBT_UNIQUE_ID_METADATA_KEY)
            if isinstance(unique_id, str):
                keys[unique_id] = spec.key
        for check in assets_def.check_specs:
            test = check.metadata.get(DAGSTER_DBT_UNIQUE_ID_METADATA_KEY)
            if isinstance(test, str):
                tests[check.key] = test
    return keys, tests


def _kill(process: subprocess.Popen) -> None:
    """Stop a dbt process the run started, and its children where the
    platform keeps them apart (a Windows launcher starts Python beneath it)."""

    if process.poll() is not None:
        return
    if os.name == "nt":
        system = Path(os.environ.get("SYSTEMROOT", r"C:\Windows")) / "System32"
        with contextlib.suppress(OSError, subprocess.TimeoutExpired):
            subprocess.run(  # noqa: S603 - a fixed argv naming the child's pid
                [str(system / "taskkill.exe"), "/F", "/T", "/PID", str(process.pid)],
                capture_output=True,
                timeout=30,
                check=False,
            )
    with contextlib.suppress(OSError):
        process.kill()
    with contextlib.suppress(subprocess.TimeoutExpired, OSError):
        process.wait(timeout=30)


def materialize(
    definitions: Any,
    unique_ids: Sequence[str],
    trace: RunTrace,
    *,
    timeout: float,
    on_expire: Callable[[], Any] | None = None,
) -> DevBuildRun:
    """Run the assets standing for ``unique_ids`` on an ephemeral instance.

    A dbt process still running at ``timeout`` seconds is stopped, after
    ``on_expire`` has had its chance to stop dbt's statement on the warehouse
    (what it returns is kept on ``trace.stop``), and the run reads as timed
    out; one interrupted (Ctrl-C) is stopped and the run
    reads as interrupted. Every dbt process the run started is stopped on the
    way out, whatever happened.
    """

    import dagster as dg

    keys, tests = _unique_ids(definitions)
    selected = [keys[u] for u in unique_ids if u in keys]
    not_assets = tuple(u for u in unique_ids if u not in keys)
    if not selected:
        return DevBuildRun(
            run_id=None,
            success=True,
            materialized=(),
            checks=(),
            not_assets=not_assets,
        )
    by_key = {key: unique_id for unique_id, key in keys.items()}

    def _expire() -> None:
        trace.expired.set()
        try:
            if on_expire is not None:
                with contextlib.suppress(Exception):
                    trace.stop = on_expire()
        finally:
            for process in list(trace.processes):
                _kill(process)

    watchdog = threading.Timer(timeout, _expire)
    watchdog.daemon = True
    interrupted = False
    result = None
    # dagster-dbt echoes every dbt event to stdout, and the CLI's stdout is
    # one JSON envelope; the events themselves are kept in the trace.
    sink = io.StringIO()
    watchdog.start()
    try:
        with (
            dg.DagsterInstance.ephemeral() as instance,
            _stdout_to(sink),
        ):
            job = definitions.resolve_implicit_global_asset_job_def().get_subset(
                asset_selection=set(selected),
                asset_check_selection={
                    key for key in tests if key.asset_key in set(selected)
                },
            )
            result = job.execute_in_process(
                instance=instance,
                raise_on_error=False,
                tags={LOAD_MODE_METADATA_KEY: DEV_BUILD},
                # Dagster's console logger would print dbt's own error text;
                # the build reports dbt's messages redacted, as it always has.
                run_config={"loggers": {"console": {"config": _QUIET}}},
            )
    except KeyboardInterrupt:
        interrupted = True
    finally:
        watchdog.cancel()
        for process in list(trace.processes):
            _kill(process)
    if result is None:
        return DevBuildRun(
            run_id=None,
            success=False,
            materialized=(),
            checks=(),
            not_assets=not_assets,
            interrupted=interrupted,
            timed_out=trace.expired.is_set(),
        )
    events = list(result.get_asset_materialization_events())
    materialized = sorted(
        {by_key[event.asset_key] for event in events if event.asset_key in by_key}
    )
    # The mode each materialization carries, as Dagster stored it: a code, or
    # `unstamped` for one that carries none.
    modes = sorted({_mode_of(event) for event in events})
    checks = tuple(
        CheckRecord(
            asset=by_key.get(
                evaluation.asset_key, evaluation.asset_key.to_user_string()
            ),
            unique_id=tests.get(evaluation.asset_check_key),
            test=evaluation.check_name,
            passed=bool(evaluation.passed),
            blocking=bool(evaluation.blocking),
        )
        for evaluation in result.get_asset_check_evaluations()
    )
    return DevBuildRun(
        # Only the models this run selected: the component fills the trace
        # from every partitioned model it loaded.
        partitions_not_exercised=tuple(
            sorted(set(trace.partitions_not_exercised) & set(unique_ids))
        ),
        run_id=result.run_id,
        success=bool(result.success),
        materialized=tuple(materialized),
        checks=checks,
        not_assets=not_assets,
        modes=tuple(modes),
        run_mode=_run_mode(result),
        interrupted=interrupted or _was_interrupted(result),
        timed_out=trace.expired.is_set(),
    )


def _run_mode(result: Any) -> str | None:
    """The ``dex/load_mode`` tag of the run as the instance stored it."""

    try:
        value = result.dagster_run.tags.get(LOAD_MODE_METADATA_KEY)
    except AttributeError:
        return None
    return value if isinstance(value, str) and value else None


def _mode_of(event: Any) -> str:
    """The ``dex/load_mode`` a stored materialization carries, as text."""

    try:
        value = event.materialization.metadata.get(LOAD_MODE_METADATA_KEY)
    except AttributeError:
        return "unstamped"
    text = getattr(value, "value", value)
    return text if isinstance(text, str) and text else "unstamped"


def _was_interrupted(result: Any) -> bool:
    """Whether a step failed on an interrupt rather than on dbt."""

    for event in result.get_step_failure_events():
        # The interrupt may sit behind another error: on Windows, dagster-dbt's
        # forwarding of SIGINT to dbt raises inside its interrupt handler.
        pending = [getattr(event.event_specific_data, "error", None)]
        seen = 0
        while pending and seen < 20:
            error = pending.pop()
            seen += 1
            if error is None:
                continue
            name = getattr(error, "cls_name", "") or ""
            if "Interrupted" in name or name == "KeyboardInterrupt":
                return True
            pending += [getattr(error, "cause", None), getattr(error, "context", None)]
    return False


def run_dev_build(
    orchestration_dir: Path,
    build: DevBuild,
    unique_ids: Sequence[str],
    *,
    timeout: float,
    on_expire: Callable[[], Any] | None = None,
) -> DevBuildRun:
    """Load the code location in ``dev_build`` and materialize ``unique_ids``."""

    from ..dagster_dependency import ensure_available

    ensure_available()
    definitions = load(orchestration_dir, build)
    return materialize(
        definitions, unique_ids, build.trace, timeout=timeout, on_expire=on_expire
    )


# --- what the component runs ------------------------------------------------------


@contextlib.contextmanager
def _environ_as(environ: Mapping[str, str]) -> Iterator[None]:
    """The process environment exactly ``environ`` while dagster-dbt starts
    dbt, which hands dbt a copy of the process's environment; restored at
    once, before any of dbt's output is read."""

    saved = dict(os.environ)
    os.environ.clear()
    os.environ.update(environ)
    try:
        yield
    finally:
        os.environ.clear()
        os.environ.update(saved)


#: The two variables the component sets for Elementary (#1732), kept for the
#: dbt a dev build starts.
_JOB_VARIABLES = ("ORCHESTRATOR", "JOB_RUN_ID")


def execute_dev_build(
    component: Any, context: Any, dbt: Any, build: DevBuild
) -> Iterator[Any]:
    """dbt ``build`` for the selected assets, as ``transform build`` runs it.

    The command is ``build`` with the build's own flags (the component's
    ``cli_args`` are the deployment's), the artifacts go to the build's
    directory, and dbt starts with the environment Dex's own dbt child gets
    (the variables Dex withholds left out, its usage tracking off, its
    per-statement caps set). Each materialization carries the mode as
    ``dex/load_mode: dev_build``.

    The held-out tests are excluded as in every materialization
    (:func:`~.ejected.materialization_args`, #1725): a ``dex_scheduled`` test
    or a monitor runs only in its job, so its failure never fails the build.
    """

    import dagster as dg
    from dagster_dbt.core.dbt_event_iterator import DbtEventIterator

    trace: RunTrace = build.trace
    environ = dict(build.environ)
    for name in _JOB_VARIABLES:
        if name in os.environ:
            environ[name] = os.environ[name]
    if trace.expired.is_set():
        # The cap passed before this step reached dbt (a wait for the pool, an
        # earlier step): it does not start.
        raise DexComponentError("build_timed_out")
    with _environ_as(environ):
        invocation = dbt.cli(
            [
                _DBT_COMMAND,
                *build.cli_args,
                *materialization_args(context, getattr(component, "_placement", None)),
            ],
            context=context,
            target_path=Path(build.target_path),
        )
    trace.invoked += 1
    trace.processes.append(invocation.process)
    dbt_started(context, getattr(component, "_pool", None), invocation.process)
    if trace.expired.is_set():
        # The cap passed while Dagster was starting dbt: it does not run.
        _kill(invocation.process)

    def events() -> Iterator[Any]:
        for event in invocation.stream_raw_events():
            trace.events.append(event.raw_event)
            yield from event.to_default_asset_events(
                manifest=invocation.manifest,
                dagster_dbt_translator=invocation.dagster_dbt_translator,
                context=invocation.context,
                target_path=invocation.target_path,
                project=invocation.project,
            )

    # `include_metadata` (row counts, column metadata) is the deployment's:
    # each is a warehouse statement the build's preflight did not price, so a
    # dev build runs none of them.
    iterator: Any = DbtEventIterator(events(), invocation)
    try:
        for event in iterator:
            if isinstance(event, (dg.Output, dg.AssetMaterialization)):
                event = event.with_metadata(
                    {**(event.metadata or {}), LOAD_MODE_METADATA_KEY: DEV_BUILD}
                )
            yield event
    finally:
        code = invocation.process.poll()
        if code is not None:
            trace.returncodes.append(code)
