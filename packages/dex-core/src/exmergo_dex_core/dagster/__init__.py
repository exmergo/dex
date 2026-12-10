"""The Dagster runtime for dex (`orchestration.vendor: dagster`, #1716).

The one package in the engine that may import Dagster (`dagster`, `dagster_dbt`,
`dagster_graphql`, `dagster_dg_*`); a packaging test scans the source to hold
that true. Importing it on an install without the `[dagster]` extra refuses with
:class:`~exmergo_dex_core.dagster_dependency.DagsterDependencyError`, naming the
install, rather than failing on an ImportError partway through a submodule. The
check runs first, before anything here imports Dagster.

The dbt project component, :class:`DexDbtProjectComponent` (#1720), applies a
``dex_schedule.yml`` to the dbt assets; ``defs.yaml`` names it as
``exmergo_dex_core.dagster.DexDbtProjectComponent``.
"""

from __future__ import annotations

from ..dagster_dependency import ensure_available

ensure_available()

from .component import (  # noqa: E402 - the extra is checked before Dagster is imported
    DEPLOYMENT,
    DEV_BUILD,
    GRAPH_FILE,
    DexComponentError,
    DexDbtProjectComponent,
    DexPoolError,
    PoolPolicy,
)

__all__ = [
    "DEPLOYMENT",
    "DEV_BUILD",
    "GRAPH_FILE",
    "DexComponentError",
    "DexDbtProjectComponent",
    "DexPoolError",
    "PoolPolicy",
]
