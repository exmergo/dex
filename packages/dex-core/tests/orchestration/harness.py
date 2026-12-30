"""Load the fixture's Dagster definitions and materialize them, in-process (#1719).

Three steps, each the one a later item asserts on:

- :func:`load_definitions` imports the Dagster project the fixture's
  ``.dex/config.yml`` names, refreshes the dbt component's defs state (``dbt
  parse``, which ``dg dev`` does on its own and a plain load does not), builds
  the definitions and checks they load. Any failure is a :class:`FixtureLoadError`.
- :func:`materialize` runs a selection of assets on an ephemeral instance and
  reads back what was materialized and every asset check evaluation.
- :func:`row_count` and :func:`query` read the warehouse read-only, to check a
  materialization against the rows.
- :func:`persistent_instance` and :func:`serve_instance` keep a run history and
  serve it over Dagster's GraphQL API (``dagster-webserver``), for the run-history
  reader (#1731): :func:`materialize` writes into the one, and the other is what
  ``orchestration.instance.url`` names.

Nothing here imports Dagster at module level, so the offline tests in this
folder collect on an install without the ``[dagster]`` extra.
"""

from __future__ import annotations

import asyncio
import importlib
import os
import socket
import subprocess
import sys
import time
import urllib.error
import urllib.request
from collections.abc import Iterator, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any

from .fixture import ROOT_MODULE, OrchestrationFixture

if TYPE_CHECKING:
    import dagster as dg


class FixtureLoadError(RuntimeError):
    """The fixture's Dagster project did not load."""


@dataclass(frozen=True)
class CheckEvaluation:
    """One asset check's outcome: a dbt test, for the dbt component."""

    asset: str
    check: str
    passed: bool
    severity: str
    #: Whether Dagster held the check as blocking when it evaluated (#1725).
    blocking: bool | None = None
    #: The ``dex_verify`` entry a Dex verify check wrote (#1728), else ``None``.
    dex_verify: Any = None


@dataclass(frozen=True)
class Materialization:
    """What one in-process run did."""

    run_id: str
    success: bool
    materialized: tuple[str, ...]
    checks: tuple[CheckEvaluation, ...]

    def check(self, name: str) -> CheckEvaluation:
        (found,) = (c for c in self.checks if c.check == name)
        return found


@contextmanager
def _importable(fixture: OrchestrationFixture) -> Iterator[None]:
    """Put the Dagster project's ``src`` on ``sys.path`` and forget its modules
    afterwards, so the next load (of another variant, at the same module name)
    imports its own files."""

    src = str(fixture.orchestration_dir / "src")
    root_module = _root_module(fixture)
    sys.path.insert(0, src)
    try:
        yield
    finally:
        if src in sys.path:
            sys.path.remove(src)
        for name in [m for m in sys.modules if m.split(".")[0] == root_module]:
            del sys.modules[name]
        importlib.invalidate_caches()


def _root_module(fixture: OrchestrationFixture) -> str:
    """The package the Dagster project names (``[tool.dg.project]``), so a
    project ``transform init`` wrote is forgotten as the fixture's is."""

    import tomllib

    try:
        document = tomllib.loads(
            (fixture.orchestration_dir / "pyproject.toml").read_text(encoding="utf-8")
        )
        name = document["tool"]["dg"]["project"]["root_module"]
    except (OSError, KeyError, TypeError, tomllib.TOMLDecodeError):
        return ROOT_MODULE
    return name if isinstance(name, str) else ROOT_MODULE


def _chain(error: BaseException) -> list[BaseException]:
    """The error and every error behind it, outermost first: a component tree
    wraps the error that says what was wrong (a misspelled attribute, a dbt
    project that does not parse) in one that only says where."""

    found: list[BaseException] = []
    while error is not None and error not in found:
        found.append(error)
        error = error.__cause__ or error.__context__
    return found


def load_definitions(
    fixture: OrchestrationFixture, *, refresh: bool = True
) -> dg.Definitions:
    """The fixture's definitions, refreshed and checked to load.

    ``refresh=False`` builds them from the state an earlier load of the same
    fixture stored, without parsing the dbt project again: for a second load
    whose dbt project has not changed since (#1725).

    Raises :class:`FixtureLoadError` (with the cause chained) for anything that
    stops the code location loading: a ``defs.yaml`` Dagster refuses, a dbt
    project that does not parse, definitions that do not validate.
    """

    from exmergo_dex_core.dagster_dependency import ensure_available

    ensure_available()
    import dagster as dg
    from dagster.components.component.state_backed_component import StateBackedComponent
    from dagster.components.core.component_tree import ComponentTree

    try:
        with _importable(fixture):
            tree = ComponentTree.for_project(fixture.orchestration_dir)
            for component in tree.get_all_components(of_type=StateBackedComponent):
                if refresh:
                    asyncio.run(component.refresh_state(fixture.orchestration_dir))
            definitions = tree.build_defs()
            dg.Definitions.validate_loadable(definitions)
    except Exception as error:
        raise FixtureLoadError(
            f"the {fixture.variant} fixture's Dagster project did not load: "
            + "; ".join(f"{type(e).__name__}: {e}" for e in _chain(error))
        ) from error
    return definitions


def asset_names(definitions: dg.Definitions) -> set[str]:
    return {key.to_user_string() for key in definitions.resolve_all_asset_keys()}


def materialize(
    definitions: dg.Definitions,
    select: Sequence[str],
    instance: dg.DagsterInstance | None = None,
) -> Materialization:
    """Materialize the assets named in ``select``, on ``instance`` where one is
    given (a :func:`persistent_instance`, whose history is kept), else on an
    ephemeral instance.

    A failing step does not raise: the run's ``success`` says so, and the checks
    say which test failed.
    """

    import dagster as dg

    if instance is None:
        with dg.DagsterInstance.ephemeral() as ephemeral:
            return materialize(definitions, select, ephemeral)
    job = definitions.resolve_implicit_global_asset_job_def()
    result = job.execute_in_process(
        instance=instance,
        asset_selection=[dg.AssetKey.from_user_string(name) for name in select],
        raise_on_error=False,
    )
    return Materialization(
        run_id=result.run_id,
        success=result.success,
        materialized=tuple(
            sorted(
                event.asset_key.to_user_string()
                for event in result.get_asset_materialization_events()
                if event.asset_key is not None
            )
        ),
        checks=tuple(
            CheckEvaluation(
                asset=evaluation.asset_key.to_user_string(),
                check=evaluation.check_name,
                passed=evaluation.passed,
                severity=evaluation.severity.value,
                blocking=getattr(evaluation, "blocking", None),
                dex_verify=_dex_verify(evaluation),
            )
            for evaluation in result.get_asset_check_evaluations()
        ),
    )


#: The pool limits an operator sets for the fixture (#1753): the DuckDB
#: warehouse takes one writer, and the Dex component refuses to run dbt where
#: the instance holds no such limit for ``dex/duckdb``.
DUCKDB_POOLS: Mapping[str, int] = {"dex/duckdb": 1}


def _dex_verify(evaluation: Any) -> Any:
    value = (evaluation.metadata or {}).get("dex_verify")
    return getattr(value, "data", value)


def _result(result: Any) -> Materialization:
    return Materialization(
        run_id=result.run_id,
        success=result.success,
        materialized=tuple(
            sorted(
                event.asset_key.to_user_string()
                for event in result.get_asset_materialization_events()
                if event.asset_key is not None
            )
        ),
        checks=tuple(
            CheckEvaluation(
                asset=evaluation.asset_key.to_user_string(),
                check=evaluation.check_name,
                passed=evaluation.passed,
                severity=evaluation.severity.value,
                blocking=getattr(evaluation, "blocking", None),
                dex_verify=_dex_verify(evaluation),
            )
            for evaluation in result.get_asset_check_evaluations()
        ),
    )


def run_job(
    definitions: dg.Definitions,
    name: str,
    instance: dg.DagsterInstance | None = None,
) -> Materialization:
    """Run the job ``name`` the definitions hold (#1725), on ``instance`` where
    one is given, else on an ephemeral instance. A failing step does not raise."""

    import dagster as dg

    if instance is None:
        with dg.DagsterInstance.ephemeral() as ephemeral:
            return run_job(definitions, name, ephemeral)
    job = definitions.resolve_job_def(name)
    return _result(job.execute_in_process(instance=instance, raise_on_error=False))


def run_results(root: Path) -> dict[Path, float]:
    """Every ``run_results.json`` under ``root`` (the fixture, its component's
    state copy of the dbt project included), with when it was written."""

    return {path: path.stat().st_mtime for path in root.rglob("run_results.json")}


def nodes_run(root: Path, before: dict[Path, float]) -> dict[str, str]:
    """Each node dbt's own ``run_results.json`` lists for the invocations written
    under ``root`` since ``before`` (:func:`run_results`), with its status: what
    dbt ran, read from dbt, never from Dex's objects (#1725)."""

    import json

    found: dict[str, str] = {}
    for path, written in run_results(root).items():
        if before.get(path) == written:
            continue
        document = json.loads(path.read_text(encoding="utf-8"))
        for result in document.get("results") or []:
            found[str(result.get("unique_id"))] = str(result.get("status"))
    return found


@contextmanager
def persistent_instance(
    home: Path, pools: Mapping[str, int] = DUCKDB_POOLS
) -> Iterator[dg.DagsterInstance]:
    """A Dagster instance whose run history is kept under ``home``: the same
    storage a ``dagster-webserver`` started with ``DAGSTER_HOME=home`` reads.
    ``pools`` are the concurrency limits set on it, as
    ``dagster instance concurrency set`` sets them."""

    import dagster as dg

    home.mkdir(parents=True, exist_ok=True)
    with dg.DagsterInstance.local_temp(tempdir=str(home)) as instance:
        for pool, limit in pools.items():
            instance.event_log_storage.set_concurrency_slots(pool, limit)
        yield instance


#: How long ``dagster-webserver`` has to answer before the harness gives up.
SERVE_TIMEOUT_SECONDS = 120.0


@dataclass
class ServedInstance:
    """A ``dagster-webserver`` serving one instance's history on localhost."""

    url: str
    process: subprocess.Popen[bytes]
    log: Path

    def stop(self) -> None:
        """Stop the server, so its URL names an instance that is not running."""

        if self.process.poll() is None:
            self.process.terminate()
            try:
                self.process.wait(timeout=30)
            except subprocess.TimeoutExpired:
                self.process.kill()
                self.process.wait(timeout=30)


def _free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def _answers(base: str) -> bool:
    try:
        with urllib.request.urlopen(f"{base}/server_info", timeout=2) as response:  # noqa: S310
            return response.status == 200
    except (urllib.error.URLError, OSError):
        return False


@contextmanager
def serve_instance(home: Path) -> Iterator[ServedInstance]:
    """Serve the instance kept under ``home`` over GraphQL, with no code
    location (``--empty-workspace``): run history lives in the instance's
    storage, not in a workspace. Stopped on exit."""

    from exmergo_dex_core.dagster_dependency import ensure_available

    ensure_available()
    home.mkdir(parents=True, exist_ok=True)
    port = _free_port()
    base = f"http://127.0.0.1:{port}"
    log = home / "webserver.log"
    with log.open("wb") as sink:
        process = subprocess.Popen(  # noqa: S603
            [
                sys.executable,
                "-m",
                "dagster_webserver",
                "--empty-workspace",
                "-h",
                "127.0.0.1",
                "-p",
                str(port),
            ],
            cwd=home,
            env={**os.environ, "DAGSTER_HOME": str(home)},
            stdout=sink,
            stderr=subprocess.STDOUT,
        )
    served = ServedInstance(url=f"{base}/graphql", process=process, log=log)
    try:
        deadline = time.monotonic() + SERVE_TIMEOUT_SECONDS
        while not _answers(base):
            if process.poll() is not None or time.monotonic() > deadline:
                tail = log.read_text(encoding="utf-8", errors="replace")[-2000:]
                raise FixtureLoadError(f"dagster-webserver did not start: {tail}")
            time.sleep(0.5)
        yield served
    finally:
        served.stop()


def query(fixture: OrchestrationFixture, sql: str) -> list[tuple[Any, ...]]:
    """Rows from the fixture's warehouse, opened read-only."""

    import duckdb

    with duckdb.connect(str(fixture.warehouse), read_only=True) as connection:
        return connection.execute(sql).fetchall()


def row_count(fixture: OrchestrationFixture, relation: str) -> int:
    ((count,),) = query(fixture, f"select count(*) from {relation}")  # noqa: S608
    return int(count)


def on_cron_reading(
    cron: str,
    tz: str,
    model: str,
    *,
    source: str | None = None,
    parent: tuple[str, str, str] | None = None,
    deadline: str | None = None,
) -> Any:
    """The condition of an ``on_cron`` model that reads the observed ``source``,
    or a ``parent`` (its key, cron and zone) that waits on one (#1957), before
    the unobserved sources are ignored. It comes from the shared rule itself, so
    a test of the component holds that the rule got these inputs; what the rule
    requests is held in ``test_cron_inputs_contract.py``."""

    import dagster as dg

    from exmergo_dex_core.dagster.ejected import CronInputs, CronParent, _condition
    from exmergo_dex_core.orchestration_schedule import load_schedule

    text = (
        f"version: 1\nentries:\n  - model: {model}\n    trigger: on_cron\n"
        f'    cron: "{cron}"\n    tz: {tz}\n'
    )
    if deadline is not None:
        text += (
            "    freshness:\n      kind: materialized_by\n"
            f'      deadline_cron: "{deadline}"\n      lower_bound_delta: 2h\n'
        )
    (entry,) = load_schedule(text).models()
    key = dg.AssetKey.from_user_string
    return _condition(
        entry,
        None,
        CronInputs(
            model=key(model),
            sources=() if source is None else (key(source),),
            parents=(
                ()
                if parent is None
                else (CronParent(key(parent[0]), parent[1], parent[2], waits=True),)
            ),
        ),
    )
