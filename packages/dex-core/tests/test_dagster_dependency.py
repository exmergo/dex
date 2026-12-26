"""The `[dagster]` extra's availability check and the package behind it (#1718).

Runs on any install by standing in for the installed distributions, so it holds
whether or not this environment has Dagster. What the wheel does on a real
install without the extra is `test_packaging.py`.
"""

from __future__ import annotations

import importlib
import sys

import pytest

from exmergo_dex_core import DagsterDependencyError as Exported
from exmergo_dex_core import dagster_dependency
from exmergo_dex_core.dagster_dependency import (
    DAGSTER_DISTRIBUTIONS,
    DagsterDependencyError,
    ensure_available,
    missing_distributions,
)
from exmergo_dex_core.envelope import Reason, reason_for
from exmergo_dex_core.errors import DexError

UV_INSTALL = 'uv tool install "exmergo-dex-core[duckdb,dagster]"'
INSTALL = 'pip install "exmergo-dex-core[dagster]"'


def _installed(monkeypatch, *present: str) -> None:
    """Stand in for an install holding exactly `present`, whatever this one has."""

    modules = {DAGSTER_DISTRIBUTIONS[d] for d in present}
    monkeypatch.setattr(
        dagster_dependency,
        "_installed",
        lambda distribution, module: distribution in present and module in modules,
    )


def test_no_extra_is_a_named_prerequisite(monkeypatch):
    _installed(monkeypatch)

    with pytest.raises(DagsterDependencyError) as raised:
        ensure_available()

    message = str(raised.value)
    # Both forms, the uv one first: a pip install misses a uv tool (#1897).
    assert -1 < message.find(UV_INSTALL) < message.find(INSTALL)
    assert "Dagster is not installed" in message
    assert reason_for(raised.value) is Reason.PREREQUISITE
    assert isinstance(raised.value, DexError)
    assert not isinstance(raised.value, ImportError)
    assert Exported is DagsterDependencyError


def test_part_of_the_extra_names_what_is_missing(monkeypatch):
    _installed(monkeypatch, "dagster", "dagster-graphql")

    with pytest.raises(DagsterDependencyError) as raised:
        ensure_available()

    assert "lacks dagster-dbt, dagster-dg-cli" in str(raised.value)
    assert INSTALL in str(raised.value)


def test_the_whole_extra_passes(monkeypatch):
    _installed(monkeypatch, *DAGSTER_DISTRIBUTIONS)

    ensure_available()
    assert missing_distributions() == []


def test_a_distribution_without_its_module_does_not_count(monkeypatch):
    """Metadata alone is not an install: a distribution whose module the import
    system cannot find is missing too."""

    monkeypatch.setattr(dagster_dependency.metadata, "version", lambda _name: "1.13.32")
    monkeypatch.setattr(dagster_dependency, "find_spec", lambda _name: None)

    assert missing_distributions() == list(DAGSTER_DISTRIBUTIONS)


def test_importing_the_package_without_the_extra_refuses_by_name(monkeypatch):
    _installed(monkeypatch)
    monkeypatch.delitem(sys.modules, "exmergo_dex_core.dagster", raising=False)

    with pytest.raises(DagsterDependencyError) as raised:
        importlib.import_module("exmergo_dex_core.dagster")

    assert INSTALL in str(raised.value)
    assert "exmergo_dex_core.dagster" not in sys.modules


def test_checking_imports_no_dagster(monkeypatch):
    before = {m for m in sys.modules if m.split(".")[0] == "dagster"}
    missing_distributions()
    after = {m for m in sys.modules if m.split(".")[0] == "dagster"}
    assert after == before
