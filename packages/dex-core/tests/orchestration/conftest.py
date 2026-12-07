"""The orchestration fixture's collection rule and shared builds (#1719).

A test parametrized over a variant that would need a secret fails collection,
naming it, so such a variant never reaches the fixture's CI job (which has no
secret) to fail or skip there. Built fixtures are shared per module and variant,
so ``dbt parse`` runs once for each.
"""

from __future__ import annotations

import pytest

from .fixture import OrchestrationFixture, build, refuse_collected


def pytest_collection_modifyitems(
    session: pytest.Session, config: pytest.Config, items: list[pytest.Item]
) -> None:
    refuse_collected(items)


@pytest.fixture(scope="module")
def built(tmp_path_factory: pytest.TempPathFactory):
    """Build each variant once per module: ``built(name)`` returns it."""

    cache: dict[str, OrchestrationFixture] = {}

    def _built(name: str) -> OrchestrationFixture:
        if name not in cache:
            cache[name] = build(tmp_path_factory.mktemp(f"orchestration-{name}"), name)
        return cache[name]

    return _built
