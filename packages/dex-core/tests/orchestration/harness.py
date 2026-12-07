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

Nothing here imports Dagster at module level, so the offline tests in this
folder collect on an install without the ``[dagster]`` extra.
"""

from __future__ import annotations

import asyncio
import importlib
import sys
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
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


@dataclass(frozen=True)
class Materialization:
    """What one in-process run did."""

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
    sys.path.insert(0, src)
    try:
        yield
    finally:
        if src in sys.path:
            sys.path.remove(src)
        for name in [m for m in sys.modules if m.split(".")[0] == ROOT_MODULE]:
            del sys.modules[name]
        importlib.invalidate_caches()


def _chain(error: BaseException) -> list[BaseException]:
    """The error and every error behind it, outermost first: a component tree
    wraps the error that says what was wrong (a misspelled attribute, a dbt
    project that does not parse) in one that only says where."""

    found: list[BaseException] = []
    while error is not None and error not in found:
        found.append(error)
        error = error.__cause__ or error.__context__
    return found


def load_definitions(fixture: OrchestrationFixture) -> dg.Definitions:
    """The fixture's definitions, refreshed and checked to load.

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


def materialize(definitions: dg.Definitions, select: Sequence[str]) -> Materialization:
    """Materialize the assets named in ``select`` on an ephemeral instance.

    A failing step does not raise: the run's ``success`` says so, and the checks
    say which test failed.
    """

    import dagster as dg

    job = definitions.resolve_implicit_global_asset_job_def()
    with dg.DagsterInstance.ephemeral() as instance:
        result = job.execute_in_process(
            instance=instance,
            asset_selection=[dg.AssetKey.from_user_string(name) for name in select],
            raise_on_error=False,
        )
        return Materialization(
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
                )
                for evaluation in result.get_asset_check_evaluations()
            ),
        )


def query(fixture: OrchestrationFixture, sql: str) -> list[tuple[Any, ...]]:
    """Rows from the fixture's warehouse, opened read-only."""

    import duckdb

    with duckdb.connect(str(fixture.warehouse), read_only=True) as connection:
        return connection.execute(sql).fetchall()


def row_count(fixture: OrchestrationFixture, relation: str) -> int:
    ((count,),) = query(fixture, f"select count(*) from {relation}")  # noqa: S608
    return int(count)
