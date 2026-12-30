"""The Dex dbt component: the dbt assets, with ``dex_schedule.yml`` applied (#1720).

``DexDbtProjectComponent`` is ``dagster_dbt.DbtProjectComponent`` plus the
schedule file. It is the one piece of code a Dex orchestration project runs,
configured in ``defs.yaml``::

    type: exmergo_dex_core.dagster.DexDbtProjectComponent
    attributes:
      project: "{{ context.project_root }}/../dbt"
      schedule: "{{ context.project_root }}/dex_schedule.yml"
      target: "{{ env.DBT_TARGET }}"
      store: {backend: filesystem}

What it applies, per entry the schedule file holds
(:mod:`exmergo_dex_core.orchestration_schedule`):

- ``on_cron``: ``AutomationCondition.on_cron(cron, cron_timezone=tz) &
  AutomationCondition.all_deps_blocking_checks_passed()``, which ignores every
  dbt source no ``observation`` entry names. Nothing materializes
  or observes such a source, so it is never newly updated, and
  ``all_deps_updated_since_cron`` would never be true for the model reading it.
  The keys ignored are recorded in the graph file. An observed source, and a
  parent on another cron that waits on one, are read against the model's own
  last build instead of the tick (:func:`~.ejected.cron_inputs`, #1957): what
  landed before the tick is built at the tick, and with nothing new the model
  still waits. A parent on another cron that waits on no observed source has
  to be built since its own latest tick: a build before a tick it missed does
  not count.
- ``downstream``: ``AutomationCondition.any_downstream_conditions()``.
- ``none``: no condition.
- ``freshness``: ``FreshnessPolicy.cron`` for ``materialized_by``, in the
  entry's zone, and ``FreshnessPolicy.time_window`` for ``materialized_within``.
- every dbt test's check the materialization runs is blocking exactly when
  the test's severity reads as ``error``
  (:func:`~exmergo_dex_core.check_cadence.blocks`, the rule ``dbt_tests``
  reads a severity by), so the ``all_deps_blocking_checks_passed()`` in a
  child's ``on_cron`` stops the child after the test fails, and a ``warn``
  test never does; a held-out test (a monitor by either mark, or a
  ``dex_scheduled`` test) never blocks, whatever its severity, since its
  latest result never targets the parent's latest materialization once the
  parent rebuilds; its failure is a failed check in the job's run (#1725).

Per ``jobs:`` entry (#1725, :mod:`.ejected`): a Dagster job of the
held-out checks its ``select`` reaches (``dex_scheduled`` tests and monitors,
:mod:`~exmergo_dex_core.check_cadence`) and a schedule running it on the
entry's cron in its zone. A materializing run excludes every held-out test
from its ``dbt build``, so a held-out test runs only in a job, and a job runs
checks alone, so it never materializes a model.

On every node, entry or not (#1752): ``meta.owner`` (an email or
``team:<name>``, or a list) becomes its owners, and with ``group_by_folder:
true`` its folder under the model paths becomes its group
(:class:`~.ejected.Ownership`). An owner or folder Dagster cannot take is
logged and left out, never a refusal.

Each asset's code reference (on unless ``translation_settings`` sets
``enable_code_references: false``) names its model's file in the repository,
under the ``project_dir`` the ``defs.yaml`` names, rather than in the copy of
the dbt project Dagster keeps as the component's state (#1754).

The component file holds ``type`` and ``attributes`` only: ``post_processing``
and ``template_vars_module`` refuse to load, since either could apply something
beside the schedule. An ``{{ env.NAME }}`` template may stand only in
``target``, ``project`` or ``schedule``.

At load it writes the graph it built beside the schedule file
(:data:`GRAPH_FILE`): each asset key, its dependency keys, and its entry as
the schedule file wrote it, so a plan can read what was applied with no Dagster
import and no connection.

What it never does: derive anything at load, call a Dex write verb, or read a
value. It reads the manifest dbt wrote and the two files it is pointed at.

Beside the assets it registers one sensor, ``dex_diagnose_<dbt project>``
(:mod:`.sensor`, #1730), running by default: each failing dbt test's incident
is diagnosed with the engine's values-free
:meth:`~exmergo_dex_core.engine.DexEngine.diagnose_codes` and its cause written
onto the check's asset as a ``dex_diagnosis`` entry of codes and identifiers.
Beside it, where the schedule observes a source and
``orchestration.observation.enabled`` is on, an observable source asset under
each observed source's key and a second sensor, ``dex_observe_<dbt project>``
(:mod:`.observation`, #1729), ticking every
``orchestration.observation.minimum_interval``: each source's probe is run with
the engine's values-free
:meth:`~exmergo_dex_core.engine.DexEngine.observe_codes`, and a window whose
rows changed gives the source a new data version, which is what a consumer's
condition reads as new data. With observation off, no source is observed and
every consumer ignores its sources, as it does an unobserved one.

Those are the Dex reads the process makes, and only their reduction to codes
and counts leaves it.
"""

# No `from __future__ import annotations`: Dagster reads the dataclass fields'
# annotations at runtime to build the attributes model.

import json
import logging
import math
import os
import subprocess
import threading
from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, replace
from datetime import timedelta
from functools import cached_property
from pathlib import Path
from typing import TYPE_CHECKING, Annotated, Any

import dagster as dg
import yaml
from dagster.components.resolved.context import ResolutionContext
from dagster.components.resolved.model import Resolver
from dagster_dbt import DagsterDbtTranslator, DbtProject, DbtProjectComponent
from dagster_dbt.asset_utils import DAGSTER_DBT_UNIQUE_ID_METADATA_KEY
from dagster_dbt.components.dbt_project.component import DbtProjectComponentTranslator
from dagster_dbt.dbt_manifest import validate_manifest
from dagster_dbt.dbt_project_manager import DbtProjectArgsManager

from ..check_cadence import SCHEDULED_CHECKS_JOB, blocks
from ..config import CONFIG_FILE, DEX_DIR, DexConfig, load_config
from ..connect import writer_limit
from ..errors import DexError
from ..orchestration_schedule import (
    ScheduleEntry,
    ScheduleFile,
    read_schedule,
)
from ..orchestration_templates import (
    DexComponentError,
    DexPoolError,
    TemplateProblem,
    attribute_problems,
    component_file_problems,
    store_backend_problem,
    store_credential_refusal,
)
from ..session_cap import (
    SESSION_CEILING_CAP_ENV,
    format_magnitude,
    parse_session_ceiling_cap,
)
from ..values_free import ResultMode
from ..verify_claims import Cadence, verify_claims
from . import observation
from .ejected import (
    CronInputs,
    Ownership,
    PartitionGroup,
    Placement,
    _condition,
    build_jobs,
    cron_inputs,
    materialization_args,
    partition_groups,
    partitioned_dbt_assets,
    placement,
    refresh_args,
    refuse_partitions_with_selector,
    selected_ids,
    window_vars,
    with_window,
    without_partitioned,
)
from .reader import CheckTarget
from .sensor import Diagnoser, diagnosis_sensor, sensor_name
from .verify_checks import PlacedClaim, invocation_directory, place, verify_checks

if TYPE_CHECKING:
    from pydantic import BaseModel

    from ..engine import DexEngine

__all__ = [
    "COMMIT_TAG",
    "DEPLOYMENT",
    "DEV_BUILD",
    "GRAPH_FILE",
    "LOAD_MODE_METADATA_KEY",
    "DevBuild",
    "DexComponentError",
    "DexDbtProjectComponent",
]

#: The load modes. ``deployment`` is the default for every load; ``dev_build``
#: is selected only by Dex's own build, in-process.
DEPLOYMENT = "deployment"
DEV_BUILD = "dev_build"

#: The graph file the component writes beside ``dex_schedule.yml``.
GRAPH_FILE = "dex_schedule.graph.json"
GRAPH_VERSION = 1

#: The run tag the component stamps with the commit it runs (#1732), one of the
#: two the run-history reader reads (``dagster/git-sha`` is Dagster+'s).
COMMIT_TAG = "dex/git-sha"
#: Where Dagster+ puts the commit a deployment was built from.
CLOUD_GIT_SHA_ENV = "DAGSTER_CLOUD_GIT_SHA"
#: What dbt is told of the run executing it, so Elementary records the run as
#: ``orchestrator: dagster`` and its id as ``job_run_id`` (#1732). Each is the
#: first name Elementary reads for its field.
ORCHESTRATOR_ENV = "ORCHESTRATOR"
JOB_RUN_ID_ENV = "JOB_RUN_ID"

_LOG = logging.getLogger(__name__)

#: The pool a project's dbt runs join where neither the component's ``op.pool``
#: nor ``orchestration.pool.name`` names one (#1753).
POOL_PREFIX = "dex/"


@dataclass(frozen=True)
class PoolPolicy:
    """The concurrency pool the dbt assets join, and the most runs of it that
    may run dbt at once (``None``: the instance decides, Dex checks nothing).

    ``name_from`` says where the name came from (``op``, ``config`` or
    ``connector``) and ``limit_from`` the limit (``connector``, ``config`` or
    ``None``)."""

    name: str
    limit: int | None
    name_from: str
    limit_from: str | None

    def as_graph(self) -> dict[str, Any]:
        return {
            "name": self.name,
            "limit": self.limit,
            "name_from": self.name_from,
            "limit_from": self.limit_from,
        }


def pool_policy(op_pool: str | None, config: DexConfig) -> PoolPolicy:
    """The pool derived from the connector (#1753): ``op.pool`` where the
    component sets one, else ``orchestration.pool.name``, else
    ``dex/<connector>``; held to the connector's writer limit (one on DuckDB),
    else to ``orchestration.pool.limit``, else to nothing."""

    configured = config.orchestration.pool
    if op_pool:
        name, name_from = op_pool, "op"
    elif configured.name:
        name, name_from = configured.name, "config"
    else:
        name, name_from = f"{POOL_PREFIX}{config.connector}", "connector"
    writers = writer_limit(config.connector)
    limit: int | None
    capped = configured.limit is not None and writers is not None
    if writers is not None and not (capped and configured.limit < writers):
        limit, limit_from = writers, "connector"
    elif configured.limit is not None:
        limit, limit_from = configured.limit, "config"
    else:
        limit, limit_from = None, None
    return PoolPolicy(name, limit, name_from, limit_from)


# One process-wide semaphore per pool name, for an instance whose storage
# holds no pool limits (an ephemeral instance, which lives in one process):
# there the runs that could overlap are this process's own.
_PROCESS_POOLS: dict[str, tuple[int, threading.BoundedSemaphore]] = {}
_PROCESS_POOLS_GUARD = threading.Lock()


def _process_pool(name: str, limit: int) -> threading.BoundedSemaphore:
    """The process's semaphore for the pool ``name``, shared by every
    component naming it. Two components naming one pool with different limits
    are refused rather than given two semaphores, which would let both run."""

    with _PROCESS_POOLS_GUARD:
        held = _PROCESS_POOLS.setdefault(
            name, (limit, threading.BoundedSemaphore(limit))
        )
    if held[0] != limit:
        raise DexPoolError("pool_limits_differ", pool=name, held=held[0], limit=limit)
    return held[1]


#: Where dagster-dbt puts an asset's code references.
_CODE_REFERENCES = "dagster/code_references"

#: The cached properties ``DbtProjectComponent`` builds from ``project``: its
#: project manager and the project it returns. A run's dbt resource and the
#: definitions are built from the first.
_PROJECT_CACHES = ("_project_manager", "dbt_project")

#: The environment variable that pins values-free mode for every Dex call.
RESULT_MODE_ENV = "DEX_RESULT_MODE"

#: Held per context, never read from the environment or the attributes. A load
#: in a thread or a process Dex did not start sees the default.
_LOAD_MODE: ContextVar[str] = ContextVar(
    "exmergo_dex_core.dagster.load_mode", default=DEPLOYMENT
)


@dataclass(frozen=True)
class DevBuild:
    """What Dex's own build hands a ``dev_build`` load (#1726).

    ``target`` is the dev target :func:`~..transform.build.assert_dev_target`
    passed, which the load sets as the component's dbt target for that load
    only. ``target_path`` is the build's artifact directory, where Dex parsed
    the project on that target before the load: the definitions read that
    manifest, and the run's dbt writes its artifacts there, never into the
    project's ``target/`` or the component's defs state. ``profiles_dir``,
    ``project_dir`` and ``dbt_executable`` are what a plain ``transform build``
    passes dbt. ``environ`` is the whole environment Dex's own dbt child gets,
    which the dbt that Dagster starts gets too. ``cli_args`` are the build's own
    dbt flags (``--full-refresh``). ``trace`` collects what the run's dbt did.
    """

    target: str
    target_path: Path
    profiles_dir: Path
    project_dir: Path
    dbt_executable: str
    environ: Mapping[str, str]
    cli_args: tuple[str, ...] = ()
    trace: Any = None


_DEV_BUILD: ContextVar["DevBuild | None"] = ContextVar(
    "exmergo_dex_core.dagster.dev_build", default=None
)


@contextmanager
def _dev_build_load(build: DevBuild | None = None) -> Iterator[None]:
    """Load the component in ``dev_build`` mode, for the length of the block.

    Dex's own build (#1726) is the one caller: it constructs the code location
    in its own process, on the dev target, to materialize through Dagster. The
    mode is held in a context variable, so a ``dg`` command, a daemon or a code
    server, which never enters this block, loads in ``deployment``. ``build``
    is the build's request (:class:`DevBuild`); without one the load still sets
    Dex's dev target (``dbt_target``, else ``dev``) and leaves the rest of the
    component's attributes as they are.
    """

    token = _LOAD_MODE.set(DEV_BUILD)
    held = _DEV_BUILD.set(build)
    try:
        yield
    finally:
        _DEV_BUILD.reset(held)
        _LOAD_MODE.reset(token)


def load_mode() -> str:
    """The mode a load in this context runs in."""

    return _LOAD_MODE.get()


#: The metadata key a ``dev_build`` run stamps on each materialization, with
#: the mode as its value: a code, never free text.
LOAD_MODE_METADATA_KEY = "dex/load_mode"


# --- templates ---------------------------------------------------------------------
#
# The rule itself is :mod:`exmergo_dex_core.orchestration_templates`, which
# `transform classify` reads too (#1721): one rule, so the component and the
# classifier cannot disagree. Here it is only turned into refusals.

#: The name a refusal gives the component file where none was read.
_DEFAULT_COMPONENT_FILE = "defs.yaml"


def _refuse(problem: TemplateProblem, file: str = _DEFAULT_COMPONENT_FILE) -> None:
    raise DexComponentError(problem.code, where=problem.where, file=file)


def _component_file(context: Any) -> tuple[str, list[dict[str, Any]]]:
    """The name and documents of the component file the component is loaded
    from, or none where it is constructed some other way.

    The file is the one Dagster loads, found by Dagster's own lookup: it
    reads ``defs.yaml``, ``defs.yml`` or the deprecated ``component.yaml``,
    whichever it finds first, so a refusal here reads the same file.
    """

    try:
        path = Path(context.path)
    except Exception:  # a load with no component file behind it
        return _DEFAULT_COMPONENT_FILE, []
    if path.is_dir():
        found = _find_component_file(path)
        if found is None:
            return _DEFAULT_COMPONENT_FILE, []
        path = found
    if not path.is_file():
        return _DEFAULT_COMPONENT_FILE, []
    try:
        documents = list(yaml.safe_load_all(path.read_text(encoding="utf-8")))
    except (OSError, yaml.YAMLError):
        # Dagster reads the same file, and refuses it in its own words.
        return path.name, []
    return path.name, [d for d in documents if isinstance(d, dict)]


#: The names Dagster reads a component file by, in the order it looks.
_COMPONENT_FILE_NAMES = ("defs.yaml", "defs.yml", "component.yaml")


def _find_component_file(folder: Path) -> Path | None:
    """The component file Dagster loads from ``folder``: through Dagster's own
    lookup where this Dagster has it, else the first of the names it reads,
    in its order."""

    try:
        from dagster.components.core.defs_module import find_defs_or_component_yaml
    except ImportError:  # an internal module a later Dagster may move
        for name in _COMPONENT_FILE_NAMES:
            if (folder / name).exists():
                return folder / name
        return None
    return find_defs_or_component_yaml(folder)


def _refuse_component_file(documents: list[dict[str, Any]], file: str) -> None:
    """Refuse the first thing the shared rule refuses in the component file:
    a ``post_processing`` or ``template_vars_module``, then a template."""

    for document in documents:
        for problem in component_file_problems(document, first=True):
            _refuse(problem, file)


def _refuse_templates(attributes: Any, file: str) -> None:
    """Every template in the component file's attributes is one the shared
    rule allows. Checked before Dagster renders anything, and no refusal
    repeats the text it refused."""

    raw = attributes.model_dump() if hasattr(attributes, "model_dump") else attributes
    for problem in attribute_problems(raw, first=True):
        _refuse(problem, file)


# --- the store -----------------------------------------------------------------------


def _store_options(store: Mapping[str, Any]) -> tuple[str, dict[str, Any]]:
    """The backend ``store`` names and the options it passes, refusing anything
    credential-like without repeating it. ``dsn_env`` (any ``*_env``) names a
    variable, read where the backend runs, never here."""

    if not isinstance(store, Mapping):
        raise DexComponentError("store_not_mapping")
    backend = store.get("backend")
    if not isinstance(backend, str) or not backend.strip():
        raise DexComponentError("store_backend_unnamed")
    if store_backend_problem(backend) is not None:
        raise DexComponentError("store_backend_not_a_name")
    options = {str(k): v for k, v in store.items() if k != "backend"}
    _refuse_store_credentials(options, "store")
    return backend.strip(), options


def _refuse_store_credentials(value: Any, where: str) -> None:
    """Refuse a credential anywhere in the store's options, by the rule a plan
    also holds an orchestration file to before showing it in a diff (#1721)."""

    problem = store_credential_refusal(value, where)
    if problem is not None:
        code, params = problem
        raise DexComponentError(code, **params)


# --- the component -------------------------------------------------------------------


def _resolve_relative(context: ResolutionContext, model: str | None) -> str | None:
    value = None if model is None else context.resolve_value(model, as_type=str)
    if value is None:
        return None
    return os.fspath(context.resolve_source_relative_path(value))


@dataclass(frozen=True)
class _Applied:
    """What one entry applies to one asset."""

    entry: ScheduleEntry
    unique_id: str
    condition: dg.AutomationCondition | None
    policy: Any
    ignored: tuple[dg.AssetKey, ...]


@dataclass
class DexDbtProjectComponent(DbtProjectComponent):
    """The dbt project's assets, with ``dex_schedule.yml`` applied.

    ``schedule`` is the schedule file; ``target`` the dbt target, which a
    deployment usually sets as ``{{ env.DBT_TARGET }}``; ``store`` the Dex store
    any Dex call in this process uses (``{backend: <name>, <option>: ...}``,
    the repository's ``cache.backend`` where it is left out).
    """

    schedule: Annotated[
        str | None,
        Resolver(
            _resolve_relative,
            model_field_type=str | None,
            description=(
                "The dex_schedule.yml to apply. A relative path is resolved from "
                "the folder holding this defs.yaml."
            ),
            examples=["{{ context.project_root }}/dex_schedule.yml"],
        ),
    ] = None
    target: Annotated[
        str | None,
        Resolver.default(
            description=(
                "The dbt target. A deployment never names the dev target Dex builds "
                "into."
            ),
            examples=["{{ env.DBT_TARGET }}"],
        ),
    ] = None
    store: Annotated[
        dict[str, Any] | None,
        Resolver.default(
            description=(
                "The Dex store any Dex call in this process uses: a backend's name "
                "and its non-secret options. A secret is named by an option ending "
                "in _env and read where the backend runs."
            ),
            examples=[{"backend": "postgres", "dsn_env": "DEX_STORE_DSN"}],
        ),
    ] = None
    group_by_folder: Annotated[
        bool,
        Resolver.default(
            description=(
                "Group each model, seed and snapshot by its folder under the dbt "
                "paths (staging, marts, ...), where no meta.dagster.group or dbt "
                "group names one."
            ),
            examples=[True],
        ),
    ] = False

    # --- loading ---------------------------------------------------------------------

    @classmethod
    def load(
        cls, attributes: "BaseModel | None", context: dg.ComponentLoadContext
    ) -> "DexDbtProjectComponent":
        # The whole component file, not only the attributes Dagster hands over:
        # `post_processing` is resolved by Dagster itself, with the same scope.
        file, documents = _component_file(context)
        _refuse_component_file(documents, file)
        _refuse_templates(attributes, file)
        component = super().load(attributes, context)
        component._prepare(load_mode())
        return component

    def _prepare(self, mode: str) -> None:
        """Everything checked or set before any state is built: the target and
        the mode, the schedule file's structure, the engine and its pins."""

        manager = self.project
        if not isinstance(manager, DbtProjectArgsManager):
            raise DexComponentError("project_not_named")
        named = manager.args.target
        if self.target is not None and named is not None and named != self.target:
            raise DexComponentError("target_named_twice")
        target = self.target or named
        if not target:
            raise DexComponentError("target_unnamed")
        project_dir = Path(manager.args.project_dir)
        root = _repository_root(project_dir)
        config = load_config(root)
        if config is None:  # pragma: no cover - _repository_root found the file
            raise DexComponentError("config_missing", detail=str(root))
        build = _DEV_BUILD.get() if mode == DEV_BUILD else None
        args = manager.args
        if mode == DEV_BUILD:
            # The dev target for this load only (#1726): whatever `defs.yaml`
            # names is the deployment's, and `_check_mode` holds this one to
            # the guard every build passes.
            target = build.target if build is not None else config.dbt_target or "dev"
            if build is not None:
                args = _dev_build_args(args, build)
                self.dbt_executable = build.dbt_executable
        _check_mode(mode, target, config)
        if self.schedule is None:
            raise DexComponentError("schedule_unnamed")
        self._schedule_file = read_schedule(self.schedule)
        self._config = config
        self._pool = pool_policy(self.op.pool if self.op is not None else None, config)
        self._root = root
        self._mode = mode
        self._dev_build = build
        self.project = DbtProjectArgsManager(replace(args, target=target))
        # DbtProjectComponent builds its project manager, and the project that
        # manager returns, from `project` the first time either is read, and
        # caches both; Dagster reads the manager before this runs, for the
        # state key. The definitions and every run take the project from that
        # cache, so it is dropped here and rebuilt from the project carrying
        # the target checked above.
        for cached in _PROJECT_CACHES:
            self.__dict__.pop(cached, None)
        self.engine = self._build_engine(config, root, mode)

    def _build_engine(self, config: DexConfig, root: Path, mode: str) -> "DexEngine":
        """The engine any Dex call this process makes goes through: values-free,
        under the committed daily ceiling, on the store the attributes name.

        In ``deployment`` the same two pins are set as the process's environment
        (:func:`_pin_process_cap` says which cap), which the ``dex`` CLI reads;
        a library caller building its own engine passes both itself, since
        ``DexEngine`` reads neither variable. In ``dev_build`` the process is Dex's
        own build, whose engine its host already chose, so the process is left as
        it is.
        """

        from ..engine import DexEngine
        from ..storage.base import StoreContext
        from ..storage.resolver import build_store, resolve_store_factory

        if self.store is None:
            backend, options = config.cache.backend, dict(config.cache.options)
        else:
            backend, options = _store_options(self.store)
        # Resolved first, so a refusal names the backend only once the name is
        # known to select one: the repository's cache.backend is not checked as
        # the attribute is, and a credential such as `user:secret` reads as
        # module:attribute, `user` being any module that imports.
        unresolved: str | None = None
        try:
            resolve_store_factory(backend)
        except Exception as error:
            unresolved = type(error).__name__
        if unresolved is not None:
            # The name is not passed: a credential may be written there.
            raise DexComponentError("store_backend_unresolved", type=unresolved)
        refused: str | None = None
        try:
            store = build_store(
                backend, StoreContext(repo_root=str(root), options=options)
            )
        except Exception as error:
            refused = type(error).__name__
        if refused is not None:
            # A backend's own message may repeat an option it was handed. Raised
            # outside the handler, so the error does not even sit behind this one
            # as its context, where anything walking the chain would print it.
            raise DexComponentError(
                "store_backend_refused", backend=backend, type=refused
            )
        cap = _session_cap(config)
        if mode == DEPLOYMENT:
            os.environ[RESULT_MODE_ENV] = ResultMode.VALUES_FREE.value
            _pin_process_cap(cap)
        self.session_ceiling_cap = cap
        return DexEngine(
            config=config,
            store=store,
            repo_root=root,
            result_mode=ResultMode.VALUES_FREE,
            session_ceiling_cap=cap,
        )

    # --- running dbt ------------------------------------------------------------------

    def execute(self, context: dg.AssetExecutionContext, dbt: Any) -> Iterator:
        """Run dbt as Dagster does, with the run's commit stamped on it and the
        run named to dbt (#1732).

        The run carries :data:`COMMIT_TAG` (where it does not already): the
        commit Dagster+ built the deployment from, else the repository's
        ``HEAD``, else none. dbt runs with ``ORCHESTRATOR=dagster`` and
        ``JOB_RUN_ID=<run id>``, which Elementary records on the invocation, so
        ``maintain incidents`` reads Elementary's row for the run and Dagster's
        commit beside it.
        """

        self._stamp_commit(context)
        with self._pool_held(context), _job_environment(context.run_id):
            build = getattr(self, "_dev_build", None)
            if build is not None:
                # Dex's own build (#1726): dbt runs as `transform build` runs
                # it, its artifacts in the build's directory.
                from .dev_build import execute_dev_build

                yield from execute_dev_build(self, context, dbt, build)
                return
            yield from super().execute(context, dbt)

    # --- the concurrency pool ---------------------------------------------------------

    def _get_op_spec(self, project: DbtProject) -> Any:
        """The stock op, in the pool derived from the connector (#1753)."""

        spec = super()._get_op_spec(project)
        pool = getattr(self, "_pool", None)
        if pool is None or spec.pool == pool.name:
            return spec
        return spec.model_copy(update={"pool": pool.name})

    @contextmanager
    def _pool_held(self, context: dg.AssetExecutionContext) -> Iterator[None]:
        """dbt starts only once the pool's limit is known to hold (#1753).

        Dagster claims the pool's slot before the step starts, from the limit
        the instance holds; Dex checks that limit here, before dbt starts. An
        instance holding no limit for the pool, or a larger one than the
        connector or the project allows, refuses the run, naming the command
        that sets it. Under op granularity (Dagster's default) the run must
        also hold one of the pool's slots, which is the claim itself. On an
        instance whose storage keeps no pool limits (an ephemeral instance, in
        one process), the runs that could overlap are this process's, and a
        process-wide semaphore of the same size holds them apart.

        The pool complements the store's spend lock and never replaces it: a
        CLI run, or a run outside the pool, still takes the store's lock.
        """

        pool = getattr(self, "_pool", None)
        if pool is None or pool.limit is None:
            yield
            return
        instance = context.instance
        storage = instance.event_log_storage
        if not storage.supports_global_concurrency_limits:
            semaphore = _process_pool(pool.name, pool.limit)
            with semaphore:
                yield
            return
        info = storage.get_concurrency_info(pool.name)
        held = info.limit
        if held is None or held > pool.limit:
            current = "no limit" if held is None else f"a limit of {held}"
            raise DexPoolError(
                "pool_limit_not_held",
                detail=f"it holds {current}"
                + (
                    "; a DuckDB file takes one writer"
                    if pool.limit_from == "connector"
                    else ""
                ),
                pool=pool.name,
                limit=pool.limit,
                basis="connector" if pool.limit_from == "connector" else "config",
            )
        granularity = getattr(
            instance.get_concurrency_config().pool_config, "pool_granularity", None
        )
        if getattr(granularity, "value", granularity) != "run" and (
            context.run_id not in info.active_run_ids
        ):
            raise DexPoolError("pool_slot_not_held", pool=pool.name)
        yield

    def get_cli_args(self, context: dg.AssetExecutionContext) -> list[str]:
        """The dbt arguments, with the held-out tests excluded from a run that
        materializes (#1725): they run only in a ``jobs:`` entry's job; a
        ``dbt build`` of checks alone restricted to tests (#1887); a
        partitioned run's window as the vars ``min_date`` and ``max_date``
        (#1738); and ``--full-refresh`` where a partitioned run's config sets
        ``full_refresh`` (#1740)."""

        args = super().get_cli_args(context)
        added = materialization_args(context, getattr(self, "_placement", None))
        if not context.selected_asset_keys and (
            args[:1] != ["build"]
            or any(str(arg).startswith("--resource-type") for arg in args)
        ):
            # `dbt run` refuses --resource-type, and dbt adds one to another,
            # so the component's own stands rather than being widened.
            added = []
        return with_window(
            [*args, *added, *refresh_args(context)],
            window_vars(context),
        )

    def _stamp_commit(self, context: dg.AssetExecutionContext) -> None:
        if COMMIT_TAG in context.run.tags:
            return
        commit = self._commit()
        if commit is None:
            return
        try:
            context.instance.add_run_tags(context.run_id, {COMMIT_TAG: commit})
        except Exception as error:
            # The run's context, never its work: a refused tag leaves the run
            # going, and the reader reads its commit as unknown.
            _LOG.warning("the run's commit was not tagged (%s)", type(error).__name__)

    def _commit(self) -> str | None:
        """The commit this deployment runs, read once: Dagster+'s
        ``DAGSTER_CLOUD_GIT_SHA``, else ``git rev-parse HEAD`` in the
        repository, as a hexadecimal object name or nothing."""

        from ..maintain.observations import normalize_commit

        if hasattr(self, "_held_commit"):
            return self._held_commit
        commit = normalize_commit(os.environ.get(CLOUD_GIT_SHA_ENV))
        if commit is None:
            try:
                done = subprocess.run(  # noqa: S603 (a fixed git argv)
                    ["git", "-C", str(self._root), "rev-parse", "HEAD"],  # noqa: S607
                    capture_output=True,
                    text=True,
                    timeout=10,
                    check=False,
                )
            except (OSError, subprocess.SubprocessError):
                done = None
            if done is not None and done.returncode == 0:
                commit = normalize_commit(done.stdout)
        self._held_commit = commit
        return commit

    # --- what the schedule applies -------------------------------------------------

    @property
    def schedule_file(self) -> ScheduleFile:
        return self._schedule_file

    @property
    def _observation_enabled(self) -> bool:
        config = getattr(self, "_config", None)
        return config is None or config.orchestration.observation.enabled

    @property
    def graph_path(self) -> Path:
        return Path(self.schedule).with_name(GRAPH_FILE)

    def _applied_for(
        self, manifest: Mapping[str, Any], project: DbtProject | None
    ) -> dict[str, _Applied]:
        cached = getattr(self, "_applied", None)
        if cached is None:
            cached = self._apply(manifest, project)
            self._applied = cached
        return cached

    def _index_for(self, manifest: Mapping[str, Any]) -> "_ManifestIndex":
        index = getattr(self, "_index", None)
        return index if index is not None else _ManifestIndex.of(manifest)

    def _source_key(
        self, manifest: Mapping[str, Any], unique_id: str, project: DbtProject | None
    ) -> dg.AssetKey:
        """A source's key as the models' dependencies carry it: through the
        component's translator, so a ``translation`` that changes keys (a
        ``key_prefix``) changes this one too, and a mapped source's key is the
        key of the asset that loads it (#1747)."""

        return self.translator.get_asset_spec(manifest, unique_id, project).key

    def _mapped_sources(self, manifest: Mapping[str, Any]) -> dict[str, dg.AssetKey]:
        """Each source ``orchestration.source_keys`` maps, by ``unique_id``, with
        the key of the asset that loads it (#1747). Refuses a mapping naming a
        source the manifest lacks, or disagreeing with the source's own
        ``meta.dagster.asset_key``."""

        cached = getattr(self, "_source_keys_resolved", None)
        if cached is not None:
            return cached
        from ..orchestration_source_keys import SourceKeyError, resolve

        config = getattr(self, "_config", None)
        mapping = config.orchestration.source_keys if config is not None else {}
        try:
            resolved = resolve(manifest, mapping)
        except SourceKeyError as error:
            raise DexComponentError(
                "source_key_refused", detail=str(error), name=error.source
            ) from error
        keys = {uid: dg.AssetKey(list(parts)) for uid, parts in resolved.items()}
        self._source_keys_resolved = keys
        return keys

    def _apply(
        self, manifest: Mapping[str, Any], project: DbtProject | None
    ) -> dict[str, _Applied]:
        """Each entry resolved to its manifest node, and what it applies there.
        Refuses an entry naming a model or source the manifest does not have, and
        any policy Dagster's own validation refuses, naming the entry."""

        schedule = self._schedule_file
        index = self._index = _ManifestIndex.of(manifest)
        observed: set[str] = set()
        enabled = self._observation_enabled
        self._observed_entries = []
        for entry in schedule.sources():
            unique_id = _source_unique_id(index, entry)
            # `orchestration.observation.enabled: false` turns every
            # observation off (#1729): nothing observes such a source, so its
            # consumers ignore it and keep their cron, as for a source the
            # schedule does not observe.
            if entry.trigger == "observation" and enabled:
                observed.add(unique_id)
                self._observed_entries.append((entry, unique_id))
        # Every unobserved source, not only a model's own parents: a downstream
        # entry's any_downstream_conditions() evaluates this condition against
        # the upstream model's parents, which may read a source this model does
        # not.
        unobserved = {
            unique_id: self._source_key(manifest, unique_id, project)
            for unique_id in manifest.get("sources", {})
            if unique_id not in observed
        }
        self._unobserved = tuple(
            sorted(unobserved.values(), key=lambda key: key.to_user_string())
        )
        selection = (
            dg.AssetSelection.assets(*self._unobserved) if self._unobserved else None
        )

        named: dict[str, ScheduleEntry] = {}
        for entry in schedule.models():
            unique_id = _model_unique_id(index, entry)
            if unique_id in named:
                # `orders` and `orders.v2` with v2 the latest: one model, two
                # entries, and the second would replace the first unseen.
                first = named[unique_id]
                raise DexComponentError(
                    "schedule_duplicate_model",
                    first_name=first.name,
                    first_line=first.line,
                    name=entry.name,
                    line=entry.line,
                    unique_id=unique_id,
                )
            named[unique_id] = entry
        inputs = self._cron_inputs(manifest, project, named, observed)

        applied: dict[str, _Applied] = {}
        for unique_id, entry in named.items():
            parents = (
                manifest["nodes"][unique_id].get("depends_on", {}).get("nodes", [])
            )
            ignored = (
                tuple(
                    sorted(
                        {unobserved[p] for p in parents if p in unobserved},
                        key=lambda key: key.to_user_string(),
                    )
                )
                if entry.trigger == "on_cron"
                else ()
            )
            applied[unique_id] = _Applied(
                entry=entry,
                unique_id=unique_id,
                condition=_condition(entry, selection, inputs.get(unique_id)),
                policy=_policy(entry),
                ignored=ignored,
            )
        return applied

    def _cron_inputs(
        self,
        manifest: Mapping[str, Any],
        project: DbtProject | None,
        named: Mapping[str, ScheduleEntry],
        observed: set[str],
    ) -> dict[str, CronInputs]:
        """What each ``on_cron`` model's condition reads against its own last
        build (#1957), with every key read through the component's translator."""

        if not any(entry.trigger == "on_cron" for entry in named.values()):
            return {}
        # A model's spec reads what is applied to it: nothing is, while the
        # keys are read.
        held = getattr(self, "_applied", None)
        self._applied = {}
        try:
            return cron_inputs(
                manifest,
                named,
                observed=observed,
                selected=self._selected_ids(manifest, project),
                key=lambda unique_id: (
                    self.translator.get_asset_spec(manifest, unique_id, project).key
                ),
            )
        finally:
            self._applied = held

    def _selected_ids(
        self, manifest: Mapping[str, Any], project: DbtProject | None
    ) -> set[str]:
        """The nodes the component's dbt selection reaches, read once per
        manifest."""

        held = getattr(self, "_selection_read", None)
        if held is None or held[0] is not manifest:
            selection = {
                "select": self.select,
                "exclude": self.exclude,
                "selector": self.selector,
            }
            held = (manifest, selected_ids(selection, project, manifest))
            self._selection_read = held
        return held[1]

    def get_asset_spec(
        self, manifest: Mapping[str, Any], unique_id: str, project: DbtProject | None
    ) -> dg.AssetSpec:
        spec = super().get_asset_spec(manifest, unique_id, project)
        props = (manifest.get("nodes") or {}).get(unique_id) or (
            manifest.get("sources") or {}
        ).get(unique_id)
        if props is not None:
            spec = self._ownership.apply(spec, props)
        spec = self._repository_references(spec, project)
        if unique_id in manifest.get("sources", {}):
            # No entry applies anything to a source, and the schedule's own
            # source keys are read through here (_source_key), so a source never
            # reaches the entries. A mapped source takes the key of the asset
            # that loads it, exactly, with no `translation` prefix (#1747).
            mapped = self._mapped_sources(manifest).get(unique_id)
            return spec if mapped is None else spec.replace_attributes(key=mapped)
        found = self._applied_for(manifest, project).get(unique_id)
        if found is None:
            return spec
        return spec.replace_attributes(
            automation_condition=found.condition, freshness_policy=found.policy
        )

    def _repository_references(
        self, spec: dg.AssetSpec, project: DbtProject | None
    ) -> dg.AssetSpec:
        """Each code reference into the state copy of the dbt project, pointed
        at the same file under the ``project_dir`` the ``defs.yaml`` names."""

        manager = self._project_manager
        value = spec.metadata.get(_CODE_REFERENCES)
        if (
            project is None
            or not isinstance(manager, DbtProjectArgsManager)
            or not isinstance(value, dg.CodeReferencesMetadataValue)
        ):
            return spec
        copy = Path(project.project_dir).resolve()
        repository = Path(manager.args.project_dir).resolve()
        if copy == repository:
            return spec
        references: list[Any] = []
        for reference in value.code_references:
            if isinstance(reference, dg.LocalFileCodeReference):
                path = Path(reference.file_path)
                if path.is_relative_to(copy):
                    reference = dg.LocalFileCodeReference(
                        file_path=os.fspath(repository / path.relative_to(copy)),
                        line_number=reference.line_number,
                        label=reference.label,
                    )
            references.append(reference)
        return spec.replace_attributes(
            metadata={
                **spec.metadata,
                _CODE_REFERENCES: dg.CodeReferencesMetadataValue(
                    code_references=references
                ),
            }
        )

    @cached_property
    def translator(self) -> DagsterDbtTranslator:
        return _SourceKeyTranslator(self, self.translation_settings)

    @cached_property
    def _ownership(self) -> Ownership:
        return Ownership(group_by_folder=self.group_by_folder)

    def get_asset_check_spec(
        self,
        asset_spec: dg.AssetSpec,
        manifest: Mapping[str, Any],
        unique_id: str,
        project: DbtProject | None,
    ) -> dg.AssetCheckSpec | None:
        spec = super().get_asset_check_spec(asset_spec, manifest, unique_id, project)
        if spec is None:
            return None
        test = manifest.get("nodes", {}).get(unique_id, {})
        return spec._replace(blocking=blocks(test))

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        if getattr(self, "_dev_build", None) is not None:
            # Dex's own build reads the manifest it parsed on the dev target
            # into its artifact directory, never the defs state a deployment
            # load left, and writes no state (#1726).
            return self.build_defs_from_state(context, state_path=None)
        return super().build_defs(context)

    def build_defs_from_state(
        self, context: dg.ComponentLoadContext, state_path: Path | None
    ) -> dg.Definitions:
        project = self._project_manager.get_project(state_path)
        manifest = validate_manifest(project.manifest_path)
        # Resolved here, not only where a source's spec is built, so a mapping
        # naming a source a model-only project lacks is refused too (#1747).
        self._mapped_sources(manifest)
        self._applied = self._apply(manifest, project)
        definitions = self._partitioned_defs(context, state_path, project, manifest)
        self._placement: Placement = placement(definitions, manifest)
        # Dex verify's claims as checks on each model's asset (#1728). Not in
        # Dex's own build, which verifies with `transform build --verify`.
        self._verify_placed: list[PlacedClaim] = (
            []
            if getattr(self, "_dev_build", None) is not None
            else self._verify_claims(definitions, manifest)
        )
        verify_defs = verify_checks(
            self._verify_placed,
            self._verify_engine,
            project=(manifest.get("metadata") or {}).get("project_name"),
            artifacts=self._verify_artifacts(project),
        )
        scheduled_keys = [
            p.key for p in self._verify_placed if p.claim.cadence is Cadence.SCHEDULED
        ]
        self._jobs_built = build_jobs(
            self._schedule_file,
            manifest,
            self._placement,
            project=project,
            extra_checks={SCHEDULED_CHECKS_JOB: scheduled_keys},
        )
        if scheduled_keys and not any(
            job.job.name == SCHEDULED_CHECKS_JOB and job.built
            for job in self._jobs_built
        ):
            _LOG.warning(
                "%d scheduled Dex verify check(s) run nowhere: %s has no built "
                "%s job; the graph file lists them under "
                "dex_checks.unscheduled",
                len(scheduled_keys),
                Path(self.schedule).name,
                SCHEDULED_CHECKS_JOB,
            )
        unscheduled = set(self._placement.held_out) - {
            test for job in self._jobs_built for test in job.tests
        }
        if unscheduled:
            _LOG.warning(
                "%d held-out test(s) are reached by no job in %s, so they run "
                "nowhere; the graph file lists them under "
                "scheduled_checks.unscheduled",
                len(unscheduled),
                Path(self.schedule).name,
            )
        if getattr(self, "_mode", DEPLOYMENT) != DEV_BUILD:
            # The graph is the deployment's, read by a plan; a dev_build load
            # parsed on another target, so it leaves the file as it was.
            self._write_graph(definitions, manifest, project)
        diagnoser = Diagnoser(
            engine=self._diagnosis_engine,
            manifest=manifest,
            targets=_check_targets(definitions, manifest),
        )
        project_name = (manifest.get("metadata") or {}).get("project_name")
        name = sensor_name(project_name)
        built = [job for job in self._jobs_built if job.built]
        sensors = [diagnosis_sensor(diagnoser, name=name)]
        observed_assets = []
        observer = self._observer(manifest, project)
        if observer is not None:
            # Beside the dbt assets: each observed source under its own key, so
            # Dagster reads it by data version, and the sensor that observes
            # them (#1729).
            observed_assets = observation.observable_assets(observer)
            sensors.append(
                observation.observation_sensor(
                    observer,
                    name=observation.sensor_name(project_name),
                    minimum_interval=(
                        self._config.orchestration.observation.minimum_interval_seconds
                    ),
                )
            )
        return dg.Definitions.merge(
            definitions,
            dg.Definitions(
                assets=observed_assets,
                asset_checks=list(verify_defs.values()),
                sensors=sensors,
                jobs=[job.definition for job in built],
                schedules=[job.schedule for job in built],
            ),
        )

    def _partitioned_defs(
        self,
        context: dg.ComponentLoadContext,
        state_path: Path | None,
        project: DbtProject,
        manifest: Mapping[str, Any],
    ) -> dg.Definitions:
        """dagster-dbt's assets, with each model a ``partitions`` entry names
        built apart (#1738): one dbt assets per grain and start, partitioned
        in UTC and backfilled in a single run, the rest as dagster-dbt builds
        them.

        Dex's own build (``dev_build``) runs one selection in one run, which
        Dagster refuses across partitioned and unpartitioned assets, so it
        builds every model unpartitioned, as plain ``dbt build`` does, and
        names the models whose partitions it did not exercise."""

        from dagster_dbt.components.dbt_component_utils import (
            _set_resolution_context,
        )
        from dagster_dbt.core.resource import DbtCliResource

        groups = partition_groups(
            self._schedule_file, manifest, self._selected_ids(manifest, project)
        )
        self._partition_groups: tuple[PartitionGroup, ...] = ()
        self._partitions_not_exercised: tuple[str, ...] = ()
        if not groups:
            return super().build_defs_from_state(context, state_path)
        if getattr(self, "_mode", DEPLOYMENT) == DEV_BUILD:
            self._partitions_not_exercised = tuple(
                sorted(u for group in groups for u in group.unique_ids)
            )
            build = getattr(self, "_dev_build", None)
            if build is not None and hasattr(build.trace, "partitions_not_exercised"):
                build.trace.partitions_not_exercised.extend(
                    self._partitions_not_exercised
                )
            return super().build_defs_from_state(context, state_path)
        refuse_partitions_with_selector(self.selector, groups)
        self._partition_groups = groups
        exclude = self.exclude
        self.exclude = without_partitioned(exclude, groups)
        try:
            definitions = super().build_defs_from_state(context, state_path)
        finally:
            self.exclude = exclude
        res_ctx = context.resolution_context

        def run(run_context: dg.AssetExecutionContext) -> Iterator[Any]:
            with _set_resolution_context(res_ctx):
                yield from self.execute(
                    context=run_context, dbt=DbtCliResource(project)
                )

        def build_args(run_context: dg.AssetExecutionContext) -> list[str]:
            # The run's own dbt arguments, whose --vars, --profile, --target
            # and --profiles-dir the relation read passes (#1740), resolved
            # as the run resolves them.
            with _set_resolution_context(res_ctx):
                return self.get_cli_args(run_context)

        op_spec = self._get_op_spec(project)
        partitioned = [
            partitioned_dbt_assets(
                group,
                manifest=manifest,
                project=project,
                translator=self.translator,
                name=op_spec.name,
                exclude=exclude,
                run=run,
                # The relation check's `dbt run-operation` (#1740), on the
                # project and target the run builds with.
                dbt=lambda: DbtCliResource(project),
                build_args=build_args,
                pool=op_spec.pool,
                # The component's own op tags, never the base assets' dbt
                # selection tags: the group selects its own models.
                op_tags=(self.op.tags if self.op is not None else None),
            )
            for group in groups
        ]
        return dg.Definitions.merge(definitions, dg.Definitions(assets=partitioned))

    def _observer(
        self, manifest: Mapping[str, Any], project: DbtProject | None
    ) -> observation.Observer | None:
        """What the observation sensor observes, or ``None`` where nothing is
        observed (no ``observation`` entry, or observation turned off)."""

        entries = getattr(self, "_observed_entries", [])
        if not entries:
            return None
        unique_ids = {entry.label: unique_id for entry, unique_id in entries}
        keys = {
            unique_id: self._source_key(manifest, unique_id, project)
            for _, unique_id in entries
        }
        return observation.Observer(
            engine=self._observation_engine,
            assets=observation.observed_assets(
                [entry for entry, _ in entries],
                manifest,
                unique_ids,
                keys,
                # A mapped source's key is the ingestion asset's, which that
                # asset defines: Dex defines none of its own there, and still
                # probes the source (#1747).
                external=frozenset(self._mapped_sources(manifest)),
            ),
        )

    def _verify_claims(
        self, definitions: dg.Definitions, manifest: Mapping[str, Any]
    ) -> list[PlacedClaim]:
        """Each claim Dex verify checks on a model, on the key the dbt assets
        give that model (#1728), so a ``translation`` that prefixes keys
        prefixes these checks too."""

        keys: dict[str, dg.AssetKey] = {}
        for assets_def in definitions.assets or ():
            if not isinstance(assets_def, dg.AssetsDefinition):
                continue
            for spec in assets_def.specs:
                unique_id = spec.metadata.get(DAGSTER_DBT_UNIQUE_ID_METADATA_KEY)
                if isinstance(unique_id, str):
                    keys[unique_id] = spec.key
        return place(verify_claims(manifest), keys)

    def _verify_artifacts(self, project: DbtProject | None) -> Any:
        """Where a check reads the dbt artifacts it judges (#1728): the
        directory the run's own dbt invocation wrote, for the checks after a
        materialization; the newest any run wrote, for the scheduled job, which
        runs no dbt; else the manifest the component loaded."""

        if project is None:
            return lambda _context, _cadence: None
        root = Path(project.project_dir) / os.environ.get("DBT_TARGET_PATH", "target")
        loaded = Path(project.manifest_path).parent

        def artifacts(context: Any, cadence: Cadence) -> Path | None:
            run_id = getattr(context, "run_id", None)
            if cadence is Cadence.MATERIALIZATION and run_id:
                found = invocation_directory(root, run_id)
                if found is not None:
                    return found
            return invocation_directory(root, None) or loaded

        return artifacts

    def _verify_engine(self) -> "DexEngine":
        """The engine the Dex verify checks run on: its own, built once, as the
        sensors' are, since a check step may run beside them on another thread.
        Values-free, on the same store and under the same pins, and confirmed:
        nobody is present to confirm in a run, and ``verify_codes`` admits a
        paid class on a billed connector only under the committed
        ``budget.ceiling``."""

        from ..engine import DexEngine

        held = getattr(self, "_verifying_engine", None)
        if held is None:
            held = DexEngine(
                config=self._config,
                store=self.engine.store,
                repo_root=self._root,
                result_mode=ResultMode.VALUES_FREE,
                session_ceiling_cap=self.session_ceiling_cap,
                confirmed=True,
            )
            self._verifying_engine = held
        return held

    def _diagnosis_engine(self) -> "DexEngine":
        """The engine the diagnosis sensor diagnoses with.

        The component's own engine on a connector that bills nothing. On a billed
        one, the same engine confirmed, built once: nobody is present to confirm
        in a sensor, and ``diagnose_codes`` admits spend only under the committed
        ``budget.ceiling``, refusing with ``no_committed_budget`` before any read
        where there is none.
        """

        from ..engine import DexEngine
        from ..envelope import Paradigm

        if self.engine.paradigm in (None, Paradigm.FREE_LOCAL):
            return self.engine
        held = getattr(self, "_confirmed_engine", None)
        if held is None:
            held = DexEngine(
                config=self._config,
                store=self.engine.store,
                repo_root=self._root,
                result_mode=ResultMode.VALUES_FREE,
                session_ceiling_cap=self.session_ceiling_cap,
                confirmed=True,
            )
            self._confirmed_engine = held
        return held

    def _observation_engine(self) -> "DexEngine":
        """The engine the observation sensor reads with: its own, built once,
        apart from the diagnosis sensor's, since the daemon may evaluate the two
        sensors on different threads and an engine holds one connection and one
        budget. Values-free, on the same store and under the same pins, and
        confirmed: nobody is present to confirm in a sensor, and
        ``observe_codes`` admits spend on a billed connector only under the
        committed ``budget.ceiling``.
        """

        from ..engine import DexEngine

        held = getattr(self, "_observing_engine", None)
        if held is None:
            held = DexEngine(
                config=self._config,
                store=self.engine.store,
                repo_root=self._root,
                result_mode=ResultMode.VALUES_FREE,
                session_ceiling_cap=self.session_ceiling_cap,
                confirmed=True,
            )
            self._observing_engine = held
        return held

    # --- the graph file ---------------------------------------------------------------

    def graph(
        self,
        definitions: dg.Definitions,
        manifest: Mapping[str, Any],
        project: DbtProject | None,
    ) -> dict[str, Any]:
        """The graph this component built, reduced: keys, dependency keys, and
        each entry's text as the schedule file wrote it."""

        applied = self._applied_for(manifest, project)
        sources_by_id = {
            _source_unique_id(self._index_for(manifest), entry): entry
            for entry in self._schedule_file.sources()
        }
        assets: list[dict[str, Any]] = []
        for assets_def in definitions.assets or ():
            if not isinstance(assets_def, dg.AssetsDefinition):
                continue
            checks: dict[dg.AssetKey, list[dict[str, Any]]] = {}
            for check in assets_def.check_specs:
                test = check.metadata.get(DAGSTER_DBT_UNIQUE_ID_METADATA_KEY)
                checks.setdefault(check.asset_key, []).append(
                    {
                        "name": check.name,
                        "blocking": check.blocking,
                        # The dbt test the check runs, so the run-history
                        # reader maps a check to its test by id (#1732).
                        "unique_id": test if isinstance(test, str) else None,
                    }
                )
            for spec in assets_def.specs:
                unique_id = spec.metadata.get(DAGSTER_DBT_UNIQUE_ID_METADATA_KEY)
                found = applied.get(unique_id) if unique_id else None
                assets.append(
                    {
                        "key": spec.key.to_user_string(),
                        "unique_id": unique_id,
                        "deps": sorted(
                            dep.asset_key.to_user_string() for dep in spec.deps
                        ),
                        "entry": None if found is None else found.entry.text,
                        "ignored_deps": (
                            []
                            if found is None
                            else [key.to_user_string() for key in found.ignored]
                        ),
                        "checks": sorted(
                            checks.get(spec.key, []), key=lambda c: c["name"]
                        ),
                    }
                )
        observed_ids = {u for _, u in getattr(self, "_observed_entries", [])}
        sources = [
            {
                "key": self._source_key(manifest, unique_id, project).to_user_string(),
                "unique_id": unique_id,
                "entry": (
                    sources_by_id[unique_id].text
                    if unique_id in sources_by_id
                    else None
                ),
                # Whether the observation sensor probes it (#1729): an
                # `observation` entry with observation turned on.
                "observed": unique_id in observed_ids,
            }
            for unique_id in manifest.get("sources", {})
        ]
        return {
            "version": GRAPH_VERSION,
            "schedule": {
                "file": Path(self.schedule).name,
                "sha256": self._schedule_file.sha256,
            },
            "ignored_sources": [key.to_user_string() for key in self._unobserved],
            "assets": sorted(assets, key=lambda a: a["key"]),
            "sources": sorted(sources, key=lambda s: s["key"]),
            "jobs": [job.text for job in self._schedule_file.jobs],
            # The concurrency pool the dbt assets join (#1753).
            "pool": self._pool.as_graph(),
            # Where each held-out test runs, and what each job holds (#1725).
            "scheduled_checks": self._scheduled_checks_record(manifest),
            # Dex verify's checks on each model, keyed by claim (#1728).
            "dex_checks": self._dex_checks_record(),
        }

    def _dex_checks_record(self) -> dict[str, Any]:
        placed: list[PlacedClaim] = getattr(self, "_verify_placed", [])
        jobs = getattr(self, "_jobs_built", [])
        in_jobs = {
            key: sorted(j.job.name for j in jobs if key in j.checks)
            for key in (p.key for p in placed)
        }
        checks = [
            {
                "asset": p.key.asset_key.to_user_string(),
                "check": p.key.name,
                "model": p.claim.model,
                "kind": p.claim.kind.value,
                "column": p.claim.column,
                "claim": p.claim.claim,
                "cadence": p.claim.cadence.value,
                "in_jobs": in_jobs[p.key],
            }
            for p in placed
        ]
        return {
            "checks": sorted(checks, key=lambda c: (c["asset"], c["check"])),
            # A scheduled check no job holds runs nowhere: said, never silent.
            "unscheduled": sorted(
                c["check"]
                for c in checks
                if c["cadence"] == Cadence.SCHEDULED.value and not c["in_jobs"]
            ),
        }

    def _scheduled_checks_record(self, manifest: Mapping[str, Any]) -> dict[str, Any]:
        where: Placement | None = getattr(self, "_placement", None)
        if where is None:
            return {"held_out": [], "not_checks": [], "jobs": []}
        jobs = getattr(self, "_jobs_built", [])
        reached = {test for job in jobs for test in job.tests}
        return {
            "held_out": [
                {
                    "unique_id": unique_id,
                    "check": key.to_user_string(),
                    "in_jobs": sorted(j.job.name for j in jobs if unique_id in j.tests),
                }
                for unique_id, key in where.held_out.items()
            ],
            # A held-out test no job reaches runs nowhere: said, never silent.
            "unscheduled": sorted(set(where.held_out) - reached),
            "not_checks": list(where.not_checks),
            "jobs": [job.record() for job in jobs],
            # How a materializing run excludes the held-out tests, and each
            # place dbt's tag reading and Dex's rule disagree, for the plan's
            # load check (#1886).
            "exclude": {"form": where.form, "items": list(where.exclude)},
            "cases": [dict(case) for case in where.cases],
        }

    def _write_graph(
        self,
        definitions: dg.Definitions,
        manifest: Mapping[str, Any],
        project: DbtProject | None,
    ) -> None:
        text = json.dumps(self.graph(definitions, manifest, project), indent=2) + "\n"
        path = self.graph_path
        try:
            if _reads_as(path, text):
                return
            _replace_whole(path, text)
        except OSError as error:
            # A deployed code location may run on a read-only file system. The
            # graph is for a plan, which reads it where it was written, so failing
            # to write it never stops the code location loading.
            _LOG.warning(
                "the Dex component could not write %s (%s); the code location "
                "loads, and a plan reads the last graph written",
                path.name,
                type(error).__name__,
            )


# --- helpers -------------------------------------------------------------------------


def _reads_as(path: Path, text: str) -> bool:
    """Whether the graph on disk is already ``text``. A file that is not
    UTF-8 is not, and is replaced like any stale graph."""

    if not path.is_file():
        return False
    try:
        return path.read_bytes().decode("utf-8") == text
    except UnicodeDecodeError:
        return False


def _replace_whole(path: Path, text: str) -> None:
    """Write ``text`` beside ``path`` and move it into place once complete,
    so a write cut short (a full disk) leaves the last graph as it was
    rather than a truncated one. The partial file is removed on failure."""

    import tempfile

    handle, partial = tempfile.mkstemp(
        prefix=f".{path.name}.", suffix=".partial", dir=path.parent
    )
    try:
        with os.fdopen(handle, "w", encoding="utf-8", newline="\n") as out:
            out.write(text)
        Path(partial).replace(path)
    except BaseException:
        Path(partial).unlink(missing_ok=True)
        raise


@contextmanager
def _job_environment(run_id: str) -> Iterator[None]:
    """``ORCHESTRATOR`` and ``JOB_RUN_ID`` set for the dbt this step starts,
    and restored after: dagster-dbt hands dbt a copy of the process's
    environment when it starts it."""

    held = {name: os.environ.get(name) for name in (ORCHESTRATOR_ENV, JOB_RUN_ID_ENV)}
    os.environ[ORCHESTRATOR_ENV] = "dagster"
    os.environ[JOB_RUN_ID_ENV] = run_id
    try:
        yield
    finally:
        for name, value in held.items():
            if value is None:
                os.environ.pop(name, None)
            else:
                os.environ[name] = value


def _repository_root(project_dir: Path) -> Path:
    """The nearest folder at or above the dbt project holding ``.dex/config.yml``."""

    for folder in (project_dir.resolve(), *project_dir.resolve().parents):
        if (folder / DEX_DIR / CONFIG_FILE).is_file():
            return folder
    raise DexComponentError("config_missing")


def _dev_build_args(args: Any, build: DevBuild) -> Any:
    """The component's project arguments as Dex's own build runs dbt (#1726).

    The dbt project must be the one Dex builds; the profiles folder is the one
    ``transform build`` passes dbt; the artifacts go to the build's directory;
    no package is installed (``transform build`` installs, or refuses to,
    before this load); and no packaged copy or second profile is read, so the
    run builds into the warehouse a plain build reaches.
    """

    named = Path(args.project_dir).resolve()
    if named != Path(build.project_dir).resolve():
        raise DexComponentError("dev_build_other_project")
    return replace(
        args,
        target_path=os.fspath(build.target_path),
        profiles_dir=os.fspath(build.profiles_dir),
        install_deps=False,
        packaged_project_dir=None,
        profile=None,
    )


def _dev_targets(config: DexConfig) -> set[str]:
    """The targets Dex builds into: ``dev``, and ``dbt_target`` where set."""

    return {"dev", *([config.dbt_target] if config.dbt_target else [])}


def _check_targets(
    definitions: dg.Definitions, manifest: Mapping[str, Any]
) -> dict[dg.AssetCheckKey, CheckTarget]:
    """Each dbt test's check, by key: the test's ``unique_id`` from the check
    spec's own metadata, the tested model's selector name, and the claim Dex
    rendered on the test, if any."""

    from ..maintain.incident_sources import bounded_claims

    nodes = manifest.get("nodes", {})
    # The claims as the incident read keys subjects by them, so the incident the
    # sensor looks for before diagnosing is the one the diagnosis names.
    claims, _over_long = bounded_claims(manifest)
    models: dict[dg.AssetKey, str] = {}
    for assets_def in definitions.assets or ():
        if not isinstance(assets_def, dg.AssetsDefinition):
            continue
        for spec in assets_def.specs:
            unique_id = spec.metadata.get(DAGSTER_DBT_UNIQUE_ID_METADATA_KEY)
            node = nodes.get(unique_id) if isinstance(unique_id, str) else None
            if isinstance(node, Mapping) and isinstance(node.get("name"), str):
                models[spec.key] = node["name"]
    targets: dict[dg.AssetCheckKey, CheckTarget] = {}
    for assets_def in definitions.assets or ():
        if not isinstance(assets_def, dg.AssetsDefinition):
            continue
        for check in assets_def.check_specs:
            test = check.metadata.get(DAGSTER_DBT_UNIQUE_ID_METADATA_KEY)
            if not isinstance(test, str) or test not in nodes:
                continue
            targets[check.key] = CheckTarget(
                key=check.key,
                test=test,
                model=models.get(check.asset_key),
                claim=claims.get(test) or None,
            )
    return targets


def _check_mode(mode: str, target: str, config: DexConfig) -> None:
    from ..transform.build import assert_dev_target

    dev = {name.lower() for name in _dev_targets(config)}
    if mode == DEV_BUILD:
        try:
            assert_dev_target(target, config.dbt_target, prod=config.dbt_prod_target)
        except DexError as error:
            raise DexComponentError(
                "dev_build_not_dev_target", detail=str(error)
            ) from None
        return
    if mode != DEPLOYMENT:  # pragma: no cover - the context variable holds two values
        raise DexComponentError("unknown_load_mode", mode=mode)
    if target.lower() in dev:
        raise DexComponentError(
            "target_is_dev", target=target, dev_target=config.dbt_target or "dev"
        )


#: What this process's deployment loads have done to the cap variable: the
#: value the host set (``host``), the value a load last wrote (``wrote``),
#: and the cap of each repository a load pinned (``caps``). Held so a load
#: never reads back, as the host's pin, a value an earlier load wrote.
_PROCESS_CAP: dict[str, Any] = {"host": None, "wrote": None, "caps": []}


def _host_pin() -> float | None:
    """The cap the host pinned for the process, never one a load wrote.

    A variable that no longer holds what a load last wrote was set by the
    host (or by nobody yet), so it is read as the host's, and the loads
    before it are forgotten. A host that sets it to the value it already
    holds changes nothing this can read, so a host pins its own cap before
    the first deployment load, or passes it to the engine it builds.
    """

    current = os.environ.get(SESSION_CEILING_CAP_ENV)
    if current != _PROCESS_CAP["wrote"]:
        _PROCESS_CAP.update(host=current, wrote=None, caps=[])
    pinned = parse_session_ceiling_cap(_PROCESS_CAP["host"], source="environment")
    return None if pinned is None else pinned.value


def _session_cap(config: DexConfig) -> float | None:
    """This repository's cap: its committed daily ceiling, lowered by any
    cap the host pinned, and never by another repository loaded before it."""

    candidates = [
        value
        for value in (config.budget.session_ceiling, _host_pin())
        if value is not None and math.isfinite(value) and value > 0
    ]
    return min(candidates) if candidates else None


def _pin_process_cap(cap: float | None) -> None:
    """Pin the cap an engine built elsewhere in this process inherits.

    The rule: the lowest cap of every repository a deployment load in this
    process pinned, and never above the host's own. A process that loads two
    repositories leaves the stricter bound on whatever else it runs, while
    each component's own engine keeps its own repository's cap.
    """

    if cap is None:
        return
    _host_pin()
    _PROCESS_CAP["caps"].append(cap)
    value = format_magnitude(min(_PROCESS_CAP["caps"]))
    os.environ[SESSION_CEILING_CAP_ENV] = value
    _PROCESS_CAP["wrote"] = value


class _SourceKeyTranslator(DbtProjectComponentTranslator):
    """The component's translator, giving a mapped source its ingestion key
    wherever dagster-dbt asks for a key alone: the observations it emits on a
    test's parents when the test ran outside the check selection read
    ``get_asset_key``, which never reaches ``get_asset_spec`` (#1747)."""

    def get_asset_key(self, dbt_resource_props: Mapping[str, Any]) -> dg.AssetKey:
        mapped = getattr(self.component, "_source_keys_resolved", None) or {}
        key = mapped.get(str(dbt_resource_props.get("unique_id")))
        return key if key is not None else super().get_asset_key(dbt_resource_props)


@dataclass(frozen=True)
class _ManifestIndex:
    """The manifest's models by name and sources by (source, table), read
    once per definitions build rather than once per entry. Each bucket keeps
    every match, so version selection and the ambiguity refusals still see
    them all."""

    models: Mapping[str, list[tuple[str, Mapping[str, Any]]]]
    sources: Mapping[tuple[str, str], list[str]]

    @classmethod
    def of(cls, manifest: Mapping[str, Any]) -> "_ManifestIndex":
        models: dict[str, list[tuple[str, Mapping[str, Any]]]] = {}
        for unique_id, node in manifest.get("nodes", {}).items():
            if node.get("resource_type") == "model":
                models.setdefault(node.get("name"), []).append((unique_id, node))
        sources: dict[tuple[str, str], list[str]] = {}
        for unique_id, node in manifest.get("sources", {}).items():
            key = (node.get("source_name"), node.get("name"))
            sources.setdefault(key, []).append(unique_id)
        return cls(models=models, sources=sources)


def _model_unique_id(index: _ManifestIndex, entry: ScheduleEntry) -> str:
    """The manifest node ``entry`` names: a model by name, a version by its label
    (``dim_customers.v2``, ``orders.v1.1``, read as :mod:`..node_ids` reads a
    label), and a versioned model's bare name as the version an unversioned
    ``ref()`` resolves to."""

    from ..node_ids import parse_label

    base, label = parse_label(entry.name)
    found = list(index.models.get(base, []))
    if label:
        found = [(u, n) for u, n in found if str(n.get("version")) == label]
    elif any(n.get("version") is not None for _, n in found):
        found = [
            (u, n)
            for u, n in found
            if n.get("version") is not None
            and str(n.get("version")) == str(n.get("latest_version"))
        ]
    if not found:
        raise DexComponentError(
            "schedule_unknown_model", name=entry.name, line=entry.line
        )
    if len(found) > 1:
        raise DexComponentError(
            "schedule_ambiguous_model",
            name=entry.name,
            line=entry.line,
            ids=",".join(sorted(u for u, _ in found)),
        )
    return found[0][0]


def _source_unique_id(index: _ManifestIndex, entry: ScheduleEntry) -> str:
    source_name, _, table = entry.name.partition(".")
    found = index.sources.get((source_name, table), [])
    if len(found) != 1:
        raise DexComponentError(
            "schedule_ambiguous_source" if found else "schedule_unknown_source",
            name=entry.name,
            line=entry.line,
        )
    return found[0]


def _policy(entry: ScheduleEntry) -> Any:
    """The entry's freshness policy, or a refusal naming the entry where
    Dagster's own validation refuses it."""

    freshness = entry.freshness
    if freshness is None:
        return None
    try:
        if freshness.kind == "materialized_by":
            return dg.FreshnessPolicy.cron(
                deadline_cron=freshness.deadline_cron,
                lower_bound_delta=timedelta(seconds=freshness.lower_bound_delta or 0),
                timezone=entry.tz or "UTC",
            )
        return dg.FreshnessPolicy.time_window(
            fail_window=timedelta(seconds=freshness.fail_window or 0),
            warn_window=(
                None
                if freshness.warn_window is None
                else timedelta(seconds=freshness.warn_window)
            ),
        )
    except Exception as error:  # Dagster's CheckError, among others
        raise DexComponentError(
            "freshness_refused",
            detail=str(error),
            kind=entry.kind,
            name=entry.name,
            line=entry.line,
        ) from None
