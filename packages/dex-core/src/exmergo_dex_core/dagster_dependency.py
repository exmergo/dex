"""Whether the `[dagster]` extra is installed, answered without importing it.

Stdlib only, and outside the `exmergo_dex_core.dagster` package on purpose.
Importing any submodule of a package runs the package's `__init__` first, and
that `__init__` refuses without Dagster, so a check that lived inside it could
not be asked "is Dagster here?" on an install without the extra: the question
would raise before it was answered. Here the CLI, the envelope and the wrapper's
tests can ask it on any install.

The check reads installed distribution metadata and the import system's finder,
so asking costs nothing of Dagster's (gRPC, SQLAlchemy, a GraphQL stack, its own
dbt-core), and nothing that merely asks can break on an install without it.
"""

from __future__ import annotations

from importlib import metadata
from importlib.util import find_spec

from .errors import DexError

__all__ = [
    "DAGSTER_DISTRIBUTIONS",
    "INSTALL_COMMAND",
    "PIP_INSTALL_COMMAND",
    "DagsterDependencyError",
    "ensure_available",
    "missing_distributions",
]

#: The distributions the `[dagster]` extra installs, each with the top-level
#: module it imports as. All five, because each is reached by a different part of
#: the integration (the definitions, the dbt assets, the `dg` project tooling,
#: the run-status queries, and the webserver that serves an instance's GraphQL
#: API to `dg dev` and to the run-history reader's fixture), and an install
#: holding only some of them is one that was not resolved from the extra and
#: fails at whichever part it lacks.
DAGSTER_DISTRIBUTIONS: dict[str, str] = {
    "dagster": "dagster",
    "dagster-dbt": "dagster_dbt",
    "dagster-dg-cli": "dagster_dg_cli",
    "dagster-graphql": "dagster_graphql",
    "dagster-webserver": "dagster_webserver",
}

#: The install that brings Dagster, as `dex demo` and the refusal below name it.
#: The uv form first: the README installs Dex as a uv tool, whose environment a
#: `pip install` does not reach (#1897). It names a connector's extra, since each
#: carries `[dagster]` and a uv tool install replaces the extras it had.
INSTALL_COMMAND = 'uv tool install "exmergo-dex-core[duckdb]"'
PIP_INSTALL_COMMAND = 'pip install "exmergo-dex-core[dagster]"'


class DagsterDependencyError(DexError):
    """The `[dagster]` extra is not installed, or only part of it is.

    A refusal the caller fixes by installing something, so the envelope reports
    it as a prerequisite rather than letting an ImportError surface as an
    internal error.
    """


def _installed(distribution: str, module: str) -> bool:
    try:
        metadata.version(distribution)
    except metadata.PackageNotFoundError:
        return False
    return find_spec(module) is not None


def missing_distributions() -> list[str]:
    """The `[dagster]` distributions this environment lacks, in declared order."""

    return [
        distribution
        for distribution, module in DAGSTER_DISTRIBUTIONS.items()
        if not _installed(distribution, module)
    ]


def ensure_available() -> None:
    """Refuse by name unless every distribution the extra installs is importable."""

    missing = missing_distributions()
    if not missing:
        return
    if len(missing) == len(DAGSTER_DISTRIBUTIONS):
        found = "Dagster is not installed"
    else:
        found = f"this environment lacks {', '.join(missing)}"
    raise DagsterDependencyError(
        "orchestration.vendor: dagster runs dex inside Dagster, and "
        f"{found}. Every connector extra carries it. Where Dex is a uv tool, with "
        "your warehouse's extra in place of duckdb:\n"
        f"  {INSTALL_COMMAND}\n"
        "In any other environment:\n"
        f"  {PIP_INSTALL_COMMAND}"
    )
