"""The Dagster runtime for dex (`orchestration.vendor: dagster`, #1716).

The one package in the engine that may import Dagster (`dagster`, `dagster_dbt`,
`dagster_graphql`, `dagster_dg_*`); a packaging test scans the source to hold
that true. Importing it on an install without the `[dagster]` extra refuses with
:class:`~exmergo_dex_core.dagster_dependency.DagsterDependencyError`, naming the
install, rather than failing on an ImportError partway through a submodule. The
check runs first, before anything here imports Dagster.

Nothing more lives here yet; the dbt project component arrives with #1720.
"""

from __future__ import annotations

from ..dagster_dependency import ensure_available

ensure_available()
