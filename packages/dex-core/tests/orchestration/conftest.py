"""The orchestration fixture's collection rule and shared builds (#1719).

Collecting any test in this folder fails when a registered variant would need a
secret, naming it, so such a variant never reaches the fixture's CI job (which
has no secret) to fail or skip there. Built fixtures are shared per module and variant,
so ``dbt parse`` runs once for each.
"""

from __future__ import annotations

import os
from pathlib import Path

import pytest

from .fixture import OrchestrationFixture, build, refuse_collected

HERE = Path(__file__).resolve().parent


def pytest_collection_modifyitems(
    session: pytest.Session, config: pytest.Config, items: list[pytest.Item]
) -> None:
    # The hook sees the whole session; only this folder's tests use the fixture.
    ours = [item for item in items if Path(item.path).resolve().is_relative_to(HERE)]
    if ours:
        refuse_collected(ours)


#: What a ``deployment`` load of the Dex component pins for its process (#1720).
_PINNED = ("DEX_RESULT_MODE", "DEX_SESSION_CEILING_CAP")


def _restore(before: dict[str, str | None]) -> None:
    for name, value in before.items():
        if value is None:
            os.environ.pop(name, None)
        else:
            os.environ[name] = value


@pytest.fixture(autouse=True)
def _unpin_the_process():
    """Put back what a ``deployment`` load pinned, so values-free mode set for a
    Dagster process never leaks into the rest of the suite."""

    before = {name: os.environ.get(name) for name in _PINNED}
    yield
    _restore(before)


@pytest.fixture(autouse=True, scope="module")
def _unpin_the_module():
    """The same, around a module: a module-scoped fixture that loads the
    component pins the process before any test's own fixture reads the
    environment, so only a fixture set up ahead of it sees it unpinned."""

    before = {name: os.environ.get(name) for name in _PINNED}
    yield
    _restore(before)


@pytest.fixture(scope="module")
def built(tmp_path_factory: pytest.TempPathFactory):
    """Build each variant once per module: ``built(name)`` returns it."""

    cache: dict[str, OrchestrationFixture] = {}

    def _built(name: str) -> OrchestrationFixture:
        if name not in cache:
            cache[name] = build(tmp_path_factory.mktemp(f"orchestration-{name}"), name)
        return cache[name]

    return _built
