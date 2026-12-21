"""The project graph on the format seam (#1713).

Two formats answer the same walk: dbt's, read from its files, and a file-less
one that holds its nodes and edges as given, the way a format reduced from an
orchestrator's asset graph would.
"""

from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path

import pytest

from exmergo_dex_core.adapters.conformance import GraphProjectContract
from exmergo_dex_core.adapters.project import DbtProject, GraphProject
from exmergo_dex_core.demo import DEMO_FILENAME, build_tables
from exmergo_dex_core.demo import elementary as seeded
from exmergo_dex_core.demo.project import (
    PROJECT_DIR,
    build_project,
    project_models,
    write_project,
)
from exmergo_dex_core.project_graph import (
    BUILT_KINDS,
    COMPLETE,
    INCOMPLETE,
    GraphEdge,
    ProjectGraph,
    UnreadEdge,
)
from exmergo_dex_core.references import ReferenceIndex


class _AssetGraphProject:
    """A format with no files: its graph is what it was given."""

    name = "assets"

    def __init__(self, models: list[str], edges: list[tuple[str, str]]) -> None:
        self._graph = ProjectGraph(
            dict.fromkeys(models, "model"),
            [GraphEdge(parent, child) for parent, child in edges],
        )

    def graph(self) -> ProjectGraph:
        return self._graph


class TestFilelessProject(GraphProjectContract):
    def make_project(self) -> _AssetGraphProject:
        return _AssetGraphProject(["orders", "revenue"], [("orders", "revenue")])

    def a_project_where_one_model_reads_another(self):
        return self.make_project(), "orders", "revenue"


class TestDbtProjectGraph(GraphProjectContract):
    @pytest.fixture(autouse=True)
    def _root(self, tmp_path: Path):
        self.root = tmp_path

    def make_project(self) -> DbtProject:
        project = self.root / "analytics"
        (project / "models").mkdir(parents=True, exist_ok=True)
        (project / "dbt_project.yml").write_text(
            'name: shop\nversion: "1.0.0"\nprofile: shop\n', encoding="utf-8"
        )
        (project / "models" / "orders.sql").write_text(
            "select 1 as order_id\n", encoding="utf-8"
        )
        (project / "models" / "revenue.sql").write_text(
            "select * from {{ ref('orders') }}\n", encoding="utf-8"
        )
        return DbtProject(self.root, project)

    def a_project_where_one_model_reads_another(self):
        return self.make_project(), "orders", "revenue"


class TestVersionedDbtProjectGraph(TestDbtProjectGraph):
    """A versioned reader: the graph names it by label, maintain by its file."""

    def make_project(self) -> DbtProject:
        project = super().make_project()
        models = project.project_dir / "models"
        (models / "revenue.sql").unlink()
        (models / "revenue_v1.sql").write_text(
            "select * from {{ ref('orders') }}\n", encoding="utf-8"
        )
        (models / "revenue.yml").write_text(
            "version: 2\nmodels:\n  - name: revenue\n    versions:\n      - v: 1\n",
            encoding="utf-8",
        )
        return project

    def a_project_where_one_model_reads_another(self):
        return self.make_project(), "orders", "revenue.v1"

    def maintenance_name(self, node: str) -> str:
        return node.replace(".v", "_v")


def test_a_fileless_format_answers_below_from_its_one_edge() -> None:
    project = _AssetGraphProject(["orders", "revenue"], [("orders", "revenue")])
    assert isinstance(project, GraphProject)
    lineage = project.graph().below("orders")
    assert lineage.nodes == {"revenue"}
    assert lineage.completeness == COMPLETE


def test_a_fileless_format_with_no_edge_has_nothing_below() -> None:
    project = _AssetGraphProject(["orders", "revenue"], [])
    lineage = project.graph().below("orders")
    assert lineage.nodes == frozenset()
    assert lineage.completeness == COMPLETE


def test_an_unread_edge_makes_a_walk_it_could_change_incomplete() -> None:
    graph = ProjectGraph(
        {"orders": "model", "revenue": "model", "adhoc": "model"},
        [GraphEdge("orders", "revenue")],
        unread=[UnreadEdge(node="adhoc", path="models/adhoc.sql", line=3)],
    )
    below = graph.below("orders")
    assert below.completeness == INCOMPLETE
    assert [(edge.path, edge.line) for edge in below.indeterminate] == [
        ("models/adhoc.sql", 3)
    ]
    # Going up from revenue never walks adhoc, so its unread edge cannot matter.
    assert graph.above("revenue").completeness == COMPLETE


def test_a_pin_bounded_to_versions_not_reached_leaves_below_complete() -> None:
    graph = ProjectGraph(
        {"dim.v1": "model", "dim.v2": "model", "orders": "model", "fct": "model"},
        [GraphEdge("orders", "fct")],
        unread=[
            UnreadEdge(
                node="fct",
                path="models/fct.sql",
                form="version_pin",
                among=frozenset({"dim.v1", "dim.v2"}),
                note="models/fct.sql:1 pins a version of 'dim'",
            )
        ],
    )
    assert graph.below("orders").completeness == COMPLETE
    below = graph.below("dim.v1")
    assert below.completeness == INCOMPLETE
    assert below.limits == ("models/fct.sql:1 pins a version of 'dim'",)


def test_an_alias_starts_the_walk_at_its_nodes() -> None:
    graph = ProjectGraph(
        {"dim.v1": "model", "dim.v2": "model", "a": "model", "b": "model"},
        [GraphEdge("dim.v1", "a"), GraphEdge("dim.v2", "b")],
        aliases={"dim": ["dim.v1", "dim.v2"], "dim_v2": ["dim.v2"]},
    )
    assert graph.below("dim").nodes == {"a", "b"}
    assert graph.below("DIM_V2").nodes == {"b"}


@pytest.fixture(scope="module")
def demo(tmp_path_factory: pytest.TempPathFactory) -> Path:
    root = tmp_path_factory.mktemp("demo")
    project = build_project(
        build_tables(),
        DEMO_FILENAME,
        seeded.seeded_runs(datetime(2026, 11, 24, 12, tzinfo=UTC)),
    )
    write_project(root, project)
    return root


def test_the_dbt_graph_reads_the_demo_projects_documented_edges(demo: Path) -> None:
    graph = DbtProject(demo, demo / PROJECT_DIR).graph()
    for model, reads in project_models():
        parents = graph.above(model, depth=1)
        assert parents.nodes == set(reads), model
        assert parents.completeness == COMPLETE, model


def test_the_seam_answers_every_walk_as_the_index_does(demo: Path) -> None:
    project = DbtProject(demo, demo / PROJECT_DIR)
    graph = project.graph()
    index = ReferenceIndex(project.load())
    for node in graph.nodes:
        for kinds in (None, BUILT_KINDS):
            assert graph.above(node, kinds=kinds) == index.above(node, kinds=kinds)
            assert graph.below(node, kinds=kinds) == index.below(node, kinds=kinds)
