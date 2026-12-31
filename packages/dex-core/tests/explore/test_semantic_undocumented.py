"""`explore semantic list --undocumented`: what the layer has no words for (#542)."""

from __future__ import annotations

from dataclasses import replace

import pytest

from exmergo_dex_core.cli import _build_parser
from exmergo_dex_core.config import DexConfig
from exmergo_dex_core.engine import DexEngine
from exmergo_dex_core.explore import semantic as sem
from exmergo_dex_core.explore.semantic import commands as semantic_commands
from exmergo_dex_core.explore.semantic.backend import BackendDescriptor
from exmergo_dex_core.explore.semantic.catalog import SemanticCatalog
from exmergo_dex_core.semantic_catalog import (
    DimensionInfo,
    EntityInfo,
    MeasureInfo,
    MetricInfo,
    SemanticCatalogView,
    SemanticModelInfo,
)
from exmergo_dex_core.storage import MemoryStore

WORDS = {"label": "L", "description": "D"}


def _dimension(name: str, model: str | None = "orders", **fields) -> DimensionInfo:
    definition = name.rsplit("__", 1)[-1] if model else None
    return DimensionInfo(
        name=name,
        type="categorical",
        definition=definition,
        semantic_model=model,
        **fields,
    )


VIEW = SemanticCatalogView(
    semantic_models=[SemanticModelInfo(name="orders", **WORDS)],
    metrics=[
        MetricInfo(name="revenue", type="simple", semantic_models=["orders"], **WORDS),
        MetricInfo(name="refunds", type="simple", label="Refunds", description="  "),
    ],
    dimensions=[
        _dimension("metric_time", model=None),
        _dimension("order__status", **WORDS),
        _dimension("order__region"),
        _dimension("customer__order__region"),
    ],
    entities=[EntityInfo(name="order", type="primary", description="An order.")],
    measures=[MeasureInfo(name="amount", semantic_model="orders", label="Amount")],
)


class _Backend:
    def __init__(self, gaps: dict[str, list[str]] | None = None) -> None:
        self.descriptor = BackendDescriptor(
            name="local",
            vendor="dbt",
            deployment="local",
            execution="local",
            catalog_gaps=gaps or {},
        )

    def list_definitions(self) -> SemanticCatalog:
        return SemanticCatalog(view=VIEW, descriptor=self.descriptor)


@pytest.fixture
def listed(monkeypatch):
    def run(gaps=None, **kwargs) -> dict:
        monkeypatch.setattr(sem, "resolve_backend", lambda *a, **k: _Backend(gaps))
        engine = DexEngine(config=DexConfig(), store=MemoryStore())
        result = engine.semantic_list(**kwargs)
        return {**result.data(), "notes": result.notes}

    return run


def _names(payload: dict) -> dict[str, list[str]]:
    kinds = ("semantic_models", "metrics", "dimensions", "entities", "measures")
    return {kind: [e["name"] for e in payload[kind]] for kind in kinds}


def test_only_elements_missing_a_label_or_description_are_listed(listed):
    payload = listed(undocumented=True)

    assert _names(payload) == {
        "semantic_models": [],
        "metrics": ["refunds"],
        "dimensions": ["order__region"],
        "entities": ["order"],
        "measures": ["amount"],
    }
    assert payload["documentation"] == {
        "semantic_models": {"total": 1, "label": 1, "description": 1},
        "metrics": {"total": 2, "label": 2, "description": 1},
        "dimensions": {"total": 2, "label": 1, "description": 1, "not_counted": 1},
        "entities": {"total": 1, "label": 0, "description": 1},
        "measures": {"total": 1, "label": 1, "description": 0},
    }
    assert any(note.startswith("4 of 7 elements") for note in payload["notes"])
    assert any("1 dimension row(s) name no single" in n for n in payload["notes"])


def test_a_field_the_backend_cannot_supply_is_never_missing(listed):
    gaps = {"entities": ["label"], "measures": ["label", "description"]}

    payload = listed(gaps, undocumented=True)

    assert payload["entities"] == payload["measures"] == []
    counts = payload["documentation"]
    assert counts["entities"] == {
        "total": 1,
        "description": 1,
        "unavailable": ["label"],
    }
    assert counts["measures"] == {"total": 1, "unavailable": ["label", "description"]}
    # The measure could not be checked, so it is not in the total either.
    assert any(note.startswith("2 of 6 elements") for note in payload["notes"])
    assert any(
        "entities label, measures label, measures description" in note
        for note in payload["notes"]
    )


def test_a_label_the_backend_fills_in_is_not_counted():
    """Its presence says nothing about the project's own words."""

    descriptor = replace(_Backend().descriptor, filled_labels=("metrics",))

    found = SemanticCatalog(view=VIEW, descriptor=descriptor).undocumented()

    assert found.documentation["metrics"] == {
        "total": 2,
        "description": 1,
        "unavailable": ["label"],
    }
    assert found.documentation["dimensions"]["label"] == 1
    assert "unavailable" not in found.to_data()


def test_it_applies_within_the_other_scopes(listed):
    payload = listed(metrics=["revenue"], undocumented=True)

    assert payload["metrics"] == []
    assert payload["documentation"]["metrics"]["total"] == 1


def test_a_plain_list_is_unchanged(listed):
    payload = listed()

    assert "documentation" not in payload
    assert len(payload["dimensions"]) == len(VIEW.dimensions)


def test_a_list_column_and_its_elements_count_once():
    """SLayer lists both from one declaration, so its words are written once."""

    rows = [
        DimensionInfo(
            name="posts.tags",
            type="categorical",
            definition="tags",
            semantic_model="posts",
        ),
        DimensionInfo(
            name="posts.tags.value",
            type="categorical",
            definition="tags.value",
            semantic_model="posts",
            vendor_params={"element_of": "tags"},
        ),
    ]
    view = SemanticCatalogView(dimensions=rows)
    catalog = SemanticCatalog(view=view, descriptor=_Backend().descriptor)

    found = catalog.undocumented()

    assert [d.name for d in found.dimensions] == ["posts.tags"]
    assert found.documentation["dimensions"]["total"] == 1


def test_the_flag_reaches_list_and_is_refused_elsewhere(monkeypatch):
    seen = {}

    def record(_engine, **kwargs):
        seen.update(kwargs)
        raise sem.SemanticBackendError("stop")

    monkeypatch.setattr(semantic_commands, "semantic_list", record)
    engine = DexEngine(config=DexConfig(), store=MemoryStore())
    parse = _build_parser().parse_args

    semantic_commands.cmd_semantic(
        parse(["explore", "semantic", "list", "--undocumented"]), engine
    )
    assert seen["undocumented"] is True

    refused = semantic_commands.cmd_semantic(
        parse(["explore", "semantic", "query", "revenue", "--undocumented"]), engine
    )
    assert "--undocumented shapes the catalog" in refused.errors[0]
