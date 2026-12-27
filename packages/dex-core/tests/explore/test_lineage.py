"""`explore lineage` (#1765): the manifest's graph, a plan's reach, its evidence.

Three layers. The graph read and the selector are pure functions of a parsed
manifest, so they are tested against a hand-built one where every node kind, a
versioned model, a disabled node and each test kind can be set exactly. The
plan overlay is tested against stored plans with recorded verdicts and run
results written beside the manifest. The envelope layer runs the real CLI and
`DexEngine.lineage` over `dex demo`, and holds the payload to the published
JSON schema.
"""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace

import pytest

from exmergo_dex_core.cli import main
from exmergo_dex_core.explore import lineage as lineage_mod
from exmergo_dex_core.explore import lineage_select as select_mod
from exmergo_dex_core.explore.lineage import plan_overlay, read_graph

# --- a hand-built manifest -------------------------------------------------


def _model(name: str, parents: list[str], *, version=None, path=None, **extra):
    uid = f"model.shop.{name}" + (f".v{version}" if version is not None else "")
    node = {
        "unique_id": uid,
        "resource_type": "model",
        "name": name,
        "package_name": "shop",
        "original_file_path": path or f"models/{name}.sql",
        "fqn": ["shop", *(path or f"models/{name}").split("/")[1:-1], name],
        "config": {"materialized": "table", "enabled": True},
        "depends_on": {"nodes": parents, "macros": ["macro.dbt.ref"]},
        "tags": [],
        "columns": {},
    }
    if version is not None:
        node["version"] = version
    node.update(extra)
    return uid, node


def _generic_test(name: str, target: str, column: str, values=None):
    uid = f"test.shop.{name}_{column}.abc123"
    kwargs = {"column_name": column}
    if values is not None:
        kwargs["values"] = values
    return uid, {
        "unique_id": uid,
        "resource_type": "test",
        "name": f"{name}_{column}",
        "attached_node": target,
        "column_name": column,
        "test_metadata": {"name": name, "namespace": None, "kwargs": kwargs},
        "depends_on": {"nodes": [target]},
        "config": {"enabled": True},
    }


def _manifest() -> dict:
    nodes = dict(
        [
            _model(
                "stg_orders",
                ["source.shop.raw.orders"],
                path="models/staging/stg_orders.sql",
                tags=["staging"],
            ),
            _model(
                "stg_customers",
                ["source.shop.raw.customers"],
                path="models/staging/stg_customers.sql",
                columns={
                    "email": {
                        "name": "email",
                        "config": {
                            "meta": {"contains_pii": True, "pii_category": "email"}
                        },
                    }
                },
            ),
            _model(
                "dim_customers",
                ["model.shop.stg_customers"],
                version=1,
                path="models/marts/dim_customers_v1.sql",
            ),
            _model(
                "dim_customers",
                ["model.shop.stg_customers"],
                version=2,
                path="models/marts/dim_customers_v2.sql",
            ),
            _model(
                "fct_orders",
                [
                    "model.shop.stg_orders",
                    "model.shop.dim_customers.v2",
                    "seed.shop.fx",
                ],
                path="models/marts/fct_orders.sql",
                config={
                    "materialized": "incremental",
                    "enabled": True,
                    "meta": {
                        "dex": {
                            "grain": ["order_id"],
                            "population": {
                                "rule": "Cancelled orders are not revenue_SENTINEL.",
                                "filters": [
                                    {
                                        "column": "status",
                                        "excludes": ["cancelled_SENTINEL"],
                                    }
                                ],
                            },
                        }
                    },
                },
            ),
            _model(
                "rpt_legacy",
                ["model.shop.dim_customers.v1"],
                path="models/marts/rpt_legacy.sql",
            ),
            _model(
                "orphan",
                [],
                path="models/orphan.sql",
                config={"materialized": "ephemeral", "enabled": True},
            ),
            (
                "seed.shop.fx",
                {
                    "unique_id": "seed.shop.fx",
                    "resource_type": "seed",
                    "name": "fx",
                    "package_name": "shop",
                    "original_file_path": "seeds/fx.csv",
                    "fqn": ["shop", "fx"],
                    "config": {"materialized": "seed"},
                    "depends_on": {"nodes": []},
                },
            ),
            _generic_test("unique", "model.shop.fct_orders", "order_id"),
            _generic_test(
                "accepted_values", "model.shop.fct_orders", "status", ["paid_SENTINEL"]
            ),
            (
                "test.shop.assert_no_negatives",
                {
                    "unique_id": "test.shop.assert_no_negatives",
                    "resource_type": "test",
                    "name": "assert_no_negatives",
                    "depends_on": {"nodes": ["model.shop.fct_orders"]},
                    "config": {"enabled": True},
                },
            ),
        ]
    )
    sources = {
        f"source.shop.raw.{name}": {
            "unique_id": f"source.shop.raw.{name}",
            "resource_type": "source",
            "name": name,
            "source_name": "raw",
            "package_name": "shop",
            "original_file_path": "models/staging/_sources.yml",
            "fqn": ["shop", "staging", "raw", name],
            "relation_name": f'"wh"."raw"."{name}"',
            "config": {"enabled": True},
            "freshness": {"error_after": {"count": 12, "period": "hour"}}
            if name == "orders"
            else None,
        }
        for name in ("orders", "customers")
    }
    semantic_models = {
        "semantic_model.shop.orders": {
            "unique_id": "semantic_model.shop.orders",
            "resource_type": "semantic_model",
            "name": "orders",
            "package_name": "shop",
            "original_file_path": "models/semantic/_semantic.yml",
            "fqn": ["shop", "semantic", "orders"],
            "depends_on": {"nodes": ["model.shop.fct_orders"]},
        }
    }
    metrics = {
        "metric.shop.revenue": {
            "unique_id": "metric.shop.revenue",
            "resource_type": "metric",
            "name": "revenue",
            "package_name": "shop",
            "original_file_path": "models/semantic/_semantic.yml",
            "fqn": ["shop", "semantic", "revenue"],
            "depends_on": {"nodes": ["semantic_model.shop.orders"]},
        },
        "metric.shop.revenue_growth": {
            "unique_id": "metric.shop.revenue_growth",
            "resource_type": "metric",
            "name": "revenue_growth",
            "package_name": "shop",
            "original_file_path": "models/semantic/_semantic.yml",
            "fqn": ["shop", "semantic", "revenue_growth"],
            "depends_on": {"nodes": ["metric.shop.revenue"]},
        },
    }
    unit_tests = {
        "unit_test.shop.fct_orders.test_fct": {
            "name": "test_fct",
            "model": "fct_orders",
            "depends_on": {"nodes": ["model.shop.fct_orders"]},
        }
    }
    disabled = {"model.shop.old": [{"name": "old", "config": {"enabled": False}}]}
    return {
        "metadata": {"project_name": "shop", "dbt_version": "1.12.5"},
        "nodes": nodes,
        "sources": sources,
        "semantic_models": semantic_models,
        "metrics": metrics,
        "unit_tests": unit_tests,
        "disabled": disabled,
    }


def _select(graph, *selectors: str) -> set[str]:
    terms = select_mod.parse(list(selectors))
    found, _ = select_mod.evaluate(terms, graph.nodes, graph.parents, graph.children)
    return found


# --- the graph -------------------------------------------------------------


def test_every_kind_is_a_node_and_every_edge_is_typed():
    graph = read_graph(_manifest())
    kinds = {node.kind for node in graph.nodes.values()}
    assert kinds == {"source", "seed", "model", "semantic_model", "metric"}
    typed = {(p, c): k for p, c, k in graph.edges}
    assert typed[("source.shop.raw.orders", "model.shop.stg_orders")] == "source"
    assert typed[("model.shop.stg_orders", "model.shop.fct_orders")] == "ref"
    assert typed[("seed.shop.fx", "model.shop.fct_orders")] == "ref"
    assert (
        typed[("model.shop.fct_orders", "semantic_model.shop.orders")]
        == "semantic_model"
    )
    assert (
        typed[("semantic_model.shop.orders", "metric.shop.revenue")] == "metric_input"
    )
    assert (
        typed[("metric.shop.revenue", "metric.shop.revenue_growth")] == "metric_input"
    )
    # Tests are not nodes, and a macro dependency is no edge.
    assert not any(uid.startswith("test.") for uid in graph.nodes)
    assert graph.dangling == 0


def test_a_versioned_model_is_one_node_per_version_and_never_its_bare_name():
    graph = read_graph(_manifest())
    assert "model.shop.dim_customers.v1" in graph.nodes
    assert graph.nodes["model.shop.dim_customers.v2"].label == "dim_customers.v2"
    assert not any(node.label == "dim_customers" for node in graph.nodes.values())
    # The bare ref dbt resolved to v2 and the pinned one to v1 are two edges.
    assert (
        graph.parents["model.shop.fct_orders"].count("model.shop.dim_customers.v2") == 1
    )
    assert graph.parents["model.shop.rpt_legacy"] == ["model.shop.dim_customers.v1"]


def test_a_disabled_node_is_not_drawn_and_a_reference_to_it_is_counted():
    manifest = _manifest()
    manifest["nodes"]["model.shop.fct_orders"]["depends_on"]["nodes"].append(
        "model.shop.old"
    )
    graph = read_graph(manifest)
    assert "model.shop.old" not in graph.nodes
    assert graph.dangling == 1


def test_tests_are_attached_by_test_and_column_never_by_their_arguments():
    graph = read_graph(_manifest())
    items = graph.tests["model.shop.fct_orders"]
    assert {
        "kind": "generic",
        "test": "unique",
        "column": "order_id",
        "severity": "error",
        "thresholds": [],
    } in items
    assert {
        "kind": "generic",
        "test": "accepted_values",
        "column": "status",
        "severity": "error",
        "thresholds": [],
    } in items
    assert {
        "kind": "singular",
        "test": "assert_no_negatives",
        "column": None,
        "severity": "error",
        "thresholds": [],
    } in items
    assert {
        "kind": "unit",
        "test": "test_fct",
        "column": None,
        "severity": None,
        "thresholds": None,
    } in items
    assert "SENTINEL" not in json.dumps(items)
    assert graph.tests["source.shop.raw.orders"] == [
        {
            "kind": "freshness",
            "test": "freshness",
            "column": None,
            "severity": "error",
            "thresholds": None,
        }
    ]


def test_a_unit_test_attaches_to_the_model_it_tests_not_to_a_given_input():
    """`depends_on` lists the models a unit test's given inputs read beside the
    model it tests, and a given input can sort first. The tested model is the
    one the test's own `model` field names."""
    manifest = _manifest()
    manifest["unit_tests"]["unit_test.shop.fct_orders.test_fct"]["depends_on"] = {
        "nodes": ["model.shop.dim_customers.v1", "model.shop.fct_orders"]
    }
    graph = read_graph(manifest)
    attached = [
        test for test in graph.tests["model.shop.fct_orders"] if test["kind"] == "unit"
    ]
    assert [(test["test"], test["column"]) for test in attached] == [("test_fct", None)]
    assert all(
        test["kind"] != "unit"
        for test in graph.tests.get("model.shop.dim_customers.v1", [])
    )


# --- selection -------------------------------------------------------------


def test_a_metric_selected_upstream_returns_exactly_its_ancestors():
    graph = read_graph(_manifest())
    found = _select(graph, "+metric:revenue")
    assert found == {
        "metric.shop.revenue",
        "semantic_model.shop.orders",
        "model.shop.fct_orders",
        "model.shop.stg_orders",
        "model.shop.dim_customers.v2",
        "model.shop.stg_customers",
        "seed.shop.fx",
        "source.shop.raw.orders",
        "source.shop.raw.customers",
    }
    # Not the other version, which only rpt_legacy reads.
    assert "model.shop.dim_customers.v1" not in found


def test_depth_bounds_the_walk_in_both_directions():
    graph = read_graph(_manifest())
    assert _select(graph, "stg_orders+1") == {
        "model.shop.stg_orders",
        "model.shop.fct_orders",
    }
    assert _select(graph, "2+fct_orders") >= {
        "source.shop.raw.orders",
        "model.shop.stg_customers",
    }
    assert "source.shop.raw.customers" not in _select(graph, "2+fct_orders")


def test_at_takes_descendants_and_their_ancestors():
    graph = read_graph(_manifest())
    found = _select(graph, "@stg_orders")
    assert "metric.shop.revenue_growth" in found
    assert "seed.shop.fx" in found  # an ancestor of fct_orders, below stg_orders
    assert "model.shop.rpt_legacy" not in found


def test_methods_union_intersection_and_globs():
    graph = read_graph(_manifest())
    assert _select(graph, "tag:staging") == {"model.shop.stg_orders"}
    assert _select(graph, "path:models/marts") == {
        "model.shop.dim_customers.v1",
        "model.shop.dim_customers.v2",
        "model.shop.fct_orders",
        "model.shop.rpt_legacy",
    }
    assert _select(graph, "stg_*") == {
        "model.shop.stg_orders",
        "model.shop.stg_customers",
    }
    assert _select(graph, "stg_orders fx") == {"model.shop.stg_orders", "seed.shop.fx"}
    assert _select(graph, "path:models/marts,resource_type:model,dim_*") == {
        "model.shop.dim_customers.v1",
        "model.shop.dim_customers.v2",
    }
    assert _select(graph, "source:raw.orders") == {"source.shop.raw.orders"}
    assert _select(graph, "raw.customers") == {"source.shop.raw.customers"}
    assert _select(graph, "dim_customers.v1") == {"model.shop.dim_customers.v1"}
    assert _select(graph, "fqn:semantic.*") == {
        "semantic_model.shop.orders",
        "metric.shop.revenue",
        "metric.shop.revenue_growth",
    }


@pytest.mark.parametrize("selector", ["state:modified", "config.materialized:table"])
def test_a_method_dbt_alone_evaluates_is_refused_by_name(selector):
    with pytest.raises(
        select_mod.LineageSelectorError, match="transform build --select"
    ):
        select_mod.parse([selector])


def test_an_unknown_method_is_refused():
    with pytest.raises(select_mod.LineageSelectorError, match="not a selection method"):
        select_mod.parse(["colour:blue"])


def test_a_selector_that_matches_nothing_is_reported():
    graph = read_graph(_manifest())
    terms = select_mod.parse(["nope+"])
    found, unmatched = select_mod.evaluate(
        terms, graph.nodes, graph.parents, graph.children
    )
    assert found == set() and unmatched == ["nope+"]


def test_the_walk_is_linear_on_a_long_chain():
    chain = 5000
    adjacency = {str(i): [str(i + 1)] for i in range(chain)}
    assert len(select_mod.walk({"0"}, adjacency, -1)) == chain + 1


# --- the plan overlay ------------------------------------------------------


def _edit(path: str, kind: str = "model_sql", op: str = "upsert", old="h"):
    return SimpleNamespace(path=path, kind=kind, op=op, old_content_hash=old)


def _plan(**fields):
    defaults = {"applied_at": None, "refactor_models": None, "comparisons": {}}
    return SimpleNamespace(**{**defaults, **fields})


def test_an_edited_staging_model_marks_its_descendants_reached_and_the_rest_outside():
    manifest = _manifest()
    graph = read_graph(manifest)
    overlay = plan_overlay(
        graph,
        manifest,
        plan_id="p1",
        edits=[_edit("models/staging/stg_orders.sql")],
        stored=_plan(refactor_models={"stg_orders": "unattributed"}),
        project_dir=None,
    )
    assert overlay.roles["model.shop.stg_orders"] == "edited"
    reached = {uid for uid, role in overlay.roles.items() if role == "reached"}
    assert reached == {
        "model.shop.fct_orders",
        "semantic_model.shop.orders",
        "metric.shop.revenue",
        "metric.shop.revenue_growth",
    }
    assert overlay.roles["model.shop.stg_customers"] == "outside"
    assert overlay.bounded is True
    # Unapplied: the comparison and the build are each unchecked, with a code.
    assert overlay.evidence["model.shop.stg_orders"] == [
        {"check": "comparison", "state": "unchecked", "reason_code": "not_compared"},
        {"check": "build", "state": "unchecked", "reason_code": "plan_unapplied"},
    ]
    assert overlay.evidence["metric.shop.revenue"] == [
        {"check": "build", "state": "unchecked", "reason_code": "not_built_by_dbt"}
    ]
    assert "model.shop.stg_customers" not in overlay.evidence


def test_a_recorded_refusal_reads_refused_and_a_verdict_reads_compared():
    manifest = _manifest()
    graph = read_graph(manifest)
    stored = _plan(
        refactor_models={"stg_orders": "unattributed", "fct_orders": "attributed"},
        comparisons={
            "stg_orders": {"status": "not_checked", "reason_code": "firewall_refused"},
            "fct_orders": {
                "status": "equivalent",
                "compared_at": "2026-12-05T10:00:00Z",
            },
        },
    )
    overlay = plan_overlay(
        graph,
        manifest,
        plan_id="p1",
        edits=[
            _edit("models/staging/stg_orders.sql"),
            _edit("models/marts/fct_orders.sql"),
        ],
        stored=stored,
        project_dir=None,
    )
    assert overlay.evidence["model.shop.stg_orders"][0] == {
        "check": "comparison",
        "state": "refused",
        "reason_code": "firewall_refused",
    }
    assert overlay.evidence["model.shop.fct_orders"][0] == {
        "check": "comparison",
        "state": "compared",
        "verdict": "equivalent",
        "compared_at": "2026-12-05T10:00:00Z",
    }


def test_a_macro_edit_reaches_every_node_and_says_the_reach_is_unbounded():
    manifest = _manifest()
    graph = read_graph(manifest)
    overlay = plan_overlay(
        graph,
        manifest,
        plan_id="p1",
        edits=[_edit("macros/cents.sql", kind="macro_sql")],
        stored=_plan(),
        project_dir=None,
    )
    assert overlay.bounded is False
    assert overlay.reason_codes == ["macro_edit"]
    assert set(overlay.roles.values()) == {"reached"}


def test_an_orchestration_delete_reaches_no_node():
    """A file of the orchestration project (#1721), its path read from the
    repository root: deleting one, even at a path spelled like a model's, edits
    no node and leaves the reach bounded."""

    manifest = _manifest()
    graph = read_graph(manifest)
    schedule = _edit(
        "models/staging/stg_customers.sql", kind="orchestration_yml", op="delete"
    )
    overlay = plan_overlay(
        graph,
        manifest,
        plan_id="p1",
        edits=[_edit("models/staging/stg_orders.sql"), schedule],
        stored=_plan(),
        project_dir=None,
    )
    assert overlay.bounded is True
    assert overlay.reason_codes == []
    assert overlay.roles["model.shop.stg_orders"] == "edited"
    assert overlay.roles["model.shop.stg_customers"] == "outside"


def test_an_orchestration_delete_adds_no_reason_to_an_unbounded_reach():
    manifest = _manifest()
    graph = read_graph(manifest)
    schedule = _edit(
        "orchestration/dex_schedule.yml", kind="orchestration_yml", op="delete"
    )
    overlay = plan_overlay(
        graph,
        manifest,
        plan_id="p1",
        edits=[_edit("macros/cents.sql", kind="macro_sql"), schedule],
        stored=_plan(),
        project_dir=None,
    )
    assert overlay.bounded is False
    assert overlay.reason_codes == ["macro_edit"]


def test_a_created_model_the_manifest_does_not_hold_is_unplaced():
    manifest = _manifest()
    graph = read_graph(manifest)
    overlay = plan_overlay(
        graph,
        manifest,
        plan_id="p1",
        edits=[_edit("models/marts/fct_new.sql", old=None)],
        stored=_plan(),
        project_dir=None,
    )
    assert overlay.unplaced == ["models/marts/fct_new.sql"]
    assert overlay.reason_codes == ["unplaced_edit"]


def test_a_plan_document_carries_no_evidence():
    manifest = _manifest()
    graph = read_graph(manifest)
    overlay = plan_overlay(
        graph,
        manifest,
        plan_id="p1",
        edits=[_edit("models/staging/stg_orders.sql")],
        stored=None,
        project_dir=None,
    )
    assert overlay.origin == "document"
    assert {
        entry["reason_code"] for entry in overlay.evidence["model.shop.stg_orders"]
    } == {"evidence_not_in_document"}


def test_build_evidence_reads_a_run_after_the_plan_was_applied():
    graph = read_graph(_manifest())
    node = graph.nodes["model.shop.fct_orders"]
    applied = datetime(2026, 12, 5, 9, tzinfo=UTC)
    run = SimpleNamespace(generated_at="2026-12-05T10:00:00Z", invocation_id="inv-1")
    timed = {
        "status": "success",
        "timing": [{"name": "execute", "completed_at": "2026-12-05T10:00:00Z"}],
    }
    builds = {node.id: (timed, run)}
    stored = _plan(applied_at=applied.isoformat())
    built = lineage_mod._build_entry(
        node, stored, applied, builds, {"inv-1": {"fct_orders"}}
    )
    assert built == {
        "check": "build",
        "state": "built",
        "result": "success",
        "invocation_id": "inv-1",
        "generated_at": "2026-12-05T10:00:00Z",
        "completed_at": "2026-12-05T10:00:00Z",
        "verified_for_plan": True,
    }
    # A label two nodes share names neither in a sweep's scope.
    shared = lineage_mod._build_entry(
        node, stored, applied, builds, {"inv-1": {"fct_orders"}}, label_unique=False
    )
    assert shared["verified_for_plan"] is False
    later = applied + timedelta(hours=2)
    stale = lineage_mod._build_entry(node, stored, later, builds, {})
    assert stale["reason_code"] == "no_build_after_apply"
    never = lineage_mod._build_entry(node, stored, applied, {}, {})
    assert never["reason_code"] == "never_built"
    ephemeral = lineage_mod._build_entry(
        graph.nodes["model.shop.orphan"], stored, applied, {}, {}
    )
    assert ephemeral["reason_code"] == "ephemeral"


def test_the_population_shape_carries_no_rule_text_and_no_value():
    graph = read_graph(_manifest())
    population = lineage_mod._population(graph.nodes["model.shop.fct_orders"])
    assert population == {
        "declared": True,
        "form": "executable",
        "filter_columns": ["status"],
        "parent": None,
    }
    assert lineage_mod._grain(graph.nodes["model.shop.fct_orders"]) == ["order_id"]


def test_project_pii_flags_are_read_from_the_columns_meta():
    graph = read_graph(_manifest())
    assert lineage_mod._pii(graph.nodes["model.shop.stg_customers"], None) == [
        {
            "column": "email",
            "category": "email",
            "confidence": None,
            "sources": ["project"],
        }
    ]


# --- the envelope, over `dex demo` -----------------------------------------


@pytest.fixture
def demo(tmp_path: Path, capsys) -> Path:
    pytest.importorskip("duckdb")
    assert main(["--repo-root", str(tmp_path), "demo"]) == 0
    capsys.readouterr()
    return tmp_path


def _lineage(root: Path, capsys, *argv: str) -> dict:
    rc = main(["--repo-root", str(root), "explore", "lineage", *argv])
    out = capsys.readouterr().out
    assert out.count("\n") == 1
    payload = json.loads(out)
    assert rc == (1 if payload["status"] == "error" else 0), payload
    return payload


def _validate(data: dict) -> None:
    jsonschema = pytest.importorskip("jsonschema")
    jsonschema.Draft202012Validator(lineage_mod.strict_schema()).validate(data)


def test_the_demo_metric_upstream_is_its_ancestors_with_typed_edges(demo, capsys):
    payload = _lineage(demo, capsys, "--select", "metric:revenue", "--upstream")
    assert payload["status"] == "ok"
    data = payload["data"]
    ids = {node["id"] for node in data["nodes"]}
    manifest = json.loads(
        (demo / "demo_project/dbt/target/manifest.json").read_text(encoding="utf-8")
    )
    expected = select_mod.walk(
        {"metric.analytics.revenue"}, read_graph(manifest).parents, -1
    )
    assert ids == expected
    assert {(e["from"], e["to"], e["kind"]) for e in data["edges"]} == {
        ("source.analytics.shop.orders", "model.analytics.stg_orders", "source"),
        (
            "model.analytics.stg_orders",
            "semantic_model.analytics.orders",
            "semantic_model",
        ),
        ("semantic_model.analytics.orders", "metric.analytics.revenue", "metric_input"),
    }
    assert payload["cost"]["paradigm"] == "free_local"
    _validate(data)


def test_the_whole_demo_graph_validates_and_reads_the_same_from_the_engine(
    demo, capsys
):
    from exmergo_dex_core.engine import DexEngine
    from exmergo_dex_core.results import to_envelope

    cli = _lineage(demo, capsys)["data"]
    _validate(cli)
    engine = DexEngine.from_repo(demo)
    try:
        assert to_envelope(engine.lineage()).data == cli
    finally:
        engine.close()
    assert cli["schedule"] == {
        "read": False,
        "reason_code": "orchestration_not_configured",
    }
    assert "plan" not in cli


def test_the_demo_values_free_payload_is_the_full_one_stamped(demo, capsys):
    full = _lineage(demo, capsys)["data"]
    free = _lineage(demo, capsys, "--values-free")
    assert free["status"] == "ok", free
    assert free["data"].pop("result_mode") == "values_free"
    assert free["data"] == full


def _store_plan(root: Path, **fields):
    from exmergo_dex_core.engine import DexEngine
    from exmergo_dex_core.transform.plans import EditKind, PlanEdit, TransformPlan

    plan = TransformPlan(
        plan_id="plin1",
        created_at=datetime.now(UTC).isoformat(),
        intent="tidy stg_orders",
        project_dir="demo_project/dbt",
        edits=[
            PlanEdit(
                path="models/staging/stg_orders.sql",
                kind=EditKind.MODEL_SQL,
                new_content="select 1 as order_id",
                old_content_hash="0" * 64,
            )
        ],
        **fields,
    )
    engine = DexEngine.from_repo(root)
    try:
        engine.require_full_store("test").save_plan(plan)
    finally:
        engine.close()


def test_for_plan_on_the_demo_marks_edited_reached_and_outside(demo, capsys):
    _store_plan(demo, refactor_models={"stg_orders": "unattributed"})
    payload = _lineage(demo, capsys, "--for-plan", "plin1")
    data = payload["data"]
    _validate(data)
    roles = {node["id"]: node["plan"]["role"] for node in data["nodes"]}
    assert roles["model.analytics.stg_orders"] == "edited"
    assert roles["semantic_model.analytics.orders"] == "reached"
    assert roles["metric.analytics.average_order_value"] == "reached"
    assert roles["model.analytics.stg_shipments"] == "outside"
    for node in data["nodes"]:
        if node["plan"]["role"] == "outside":
            assert "evidence" not in node["plan"]
        else:
            assert node["plan"]["evidence"], node["id"]
            assert all(e["state"] != "compared" for e in node["plan"]["evidence"])
    assert data["plan"]["counts"]["roles"]["edited"] == 1
    assert data["plan"]["applied"] is False


def test_for_plan_reads_a_build_that_ran_after_the_plan_was_applied(demo, capsys):
    # The demo's seeded build is dated after any apply this test records.
    _store_plan(demo, applied_at="2000-01-01T00:00:00+00:00")
    data = _lineage(demo, capsys, "--for-plan", "plin1")["data"]
    stg = next(n for n in data["nodes"] if n["id"] == "model.analytics.stg_orders")
    build = next(e for e in stg["plan"]["evidence"] if e["check"] == "build")
    assert build["state"] == "built" and build["result"] == "success"
    _validate(data)


def test_an_unknown_plan_and_a_dbt_only_method_are_refused(demo, capsys):
    assert _lineage(demo, capsys, "--for-plan", "nope")["status"] == "error"
    refused = _lineage(demo, capsys, "--select", "state:modified")
    assert refused["status"] == "error"
    assert "`state`" in refused["errors"][0]


def test_a_depth_without_a_selection_is_refused(demo, capsys):
    assert _lineage(demo, capsys, "--upstream", "2")["status"] == "error"


def test_no_manifest_is_a_prerequisite_naming_dbt_parse(demo, capsys):
    (demo / "demo_project/dbt/target/manifest.json").unlink()
    payload = _lineage(demo, capsys)
    assert payload["status"] == "error"
    assert payload["reason"] == "prerequisite"
    assert "dbt parse" in payload["errors"][0]


def test_caps_bind_and_are_counted_and_full_lifts_them(demo, capsys, monkeypatch):
    monkeypatch.setattr(lineage_mod, "NODE_CAP", 3)
    capped = _lineage(demo, capsys)["data"]
    assert capped["node_count"] == 3 and capped["elided_node_count"] > 0
    assert any("--full" in note for note in capped["notes"])
    full = _lineage(demo, capsys, "--full")["data"]
    assert full["elided_node_count"] == 0
    assert full["node_count"] == 3 + capped["elided_node_count"]


def test_a_stale_manifest_warns(demo, capsys):
    import os
    import time

    model = demo / "demo_project/dbt/models/staging/stg_orders.sql"
    later = time.time() + 60
    os.utime(model, (later, later))
    payload = _lineage(demo, capsys)
    assert payload["data"]["manifest"]["stale"] is True
    assert payload["data"]["warning_codes"] == [
        {"code": "manifest_stale", "count": 1, "leaves_out": True}
    ]
    assert any("dbt parse" in warning for warning in payload["warnings"])


def test_lineage_never_opens_a_connection_even_for_a_plan(demo, capsys, monkeypatch):
    from .conftest import unreachable_warehouse

    _store_plan(demo, applied_at="2000-01-01T00:00:00+00:00")
    unreachable_warehouse(monkeypatch)
    for argv in ((), ("--for-plan", "plin1"), ("--select", "+metric:revenue")):
        assert _lineage(demo, capsys, *argv)["status"] == "ok", argv


def test_a_node_executed_before_the_apply_is_not_built_by_a_run_that_ended_after():
    graph = read_graph(_manifest())
    node = graph.nodes["model.shop.fct_orders"]
    applied = datetime(2026, 12, 5, 9, tzinfo=UTC)
    row = {
        "status": "success",
        "timing": [
            {"name": "compile", "completed_at": "2026-12-05T08:58:00Z"},
            {"name": "execute", "completed_at": "2026-12-05T08:59:00Z"},
        ],
    }
    run = SimpleNamespace(generated_at="2026-12-05T09:30:00Z", invocation_id="inv")
    entry = lineage_mod._build_entry(
        node, _plan(applied_at=applied.isoformat()), applied, {node.id: (row, run)}, {}
    )
    assert entry["reason_code"] == "no_build_after_apply"


@pytest.mark.parametrize(
    ("status", "reason"), [("skipped", "skipped"), ("error", "build_failed")]
)
def test_a_skipped_or_failed_node_is_not_built(status, reason):
    graph = read_graph(_manifest())
    node = graph.nodes["model.shop.fct_orders"]
    applied = datetime(2026, 12, 5, 9, tzinfo=UTC)
    run = SimpleNamespace(generated_at="2026-12-05T10:00:00Z", invocation_id="inv")
    entry = lineage_mod._build_entry(
        node,
        _plan(applied_at=applied.isoformat()),
        applied,
        {
            node.id: (
                {
                    "status": status,
                    "timing": [
                        {"name": "execute", "completed_at": "2026-12-05T10:00:00Z"}
                    ],
                },
                run,
            )
        },
        {},
    )
    assert entry == {
        "check": "build",
        "state": "unchecked",
        "reason_code": reason,
        "result": status,
    }


def test_package_qualified_fqn_leaf_and_yaml_path_selectors():
    manifest = _manifest()
    manifest["nodes"]["model.shop.fct_orders"]["patch_path"] = (
        "shop://models/marts/schema.yml"
    )
    graph = read_graph(manifest)
    assert _select(graph, "source:shop.raw.orders") == {"source.shop.raw.orders"}
    assert _select(graph, "metric:shop.revenue") == {"metric.shop.revenue"}
    assert _select(graph, "semantic_model:shop.orders") == {
        "semantic_model.shop.orders"
    }
    assert _select(graph, "fqn:fct_orders") == {"model.shop.fct_orders"}
    assert _select(graph, "path:models/marts/schema.yml") == {"model.shop.fct_orders"}


@pytest.mark.parametrize("selector", [",", "stg_orders,", "a,,b"])
def test_an_empty_intersection_part_is_refused(selector):
    with pytest.raises(select_mod.LineageSelectorError, match="empty part"):
        select_mod.parse([selector])


def test_a_model_level_test_shows_no_column_from_its_arguments():
    manifest = _manifest()
    test = manifest["nodes"]["test.shop.unique_order_id.abc123"]
    test.pop("column_name")
    test["test_metadata"]["kwargs"]["column_name"] = "coalesce(order_id, 'SENTINEL')"
    items = read_graph(manifest).tests["model.shop.fct_orders"]
    assert {
        "kind": "generic",
        "test": "unique",
        "column": None,
        "severity": "error",
        "thresholds": [],
    } in items
    assert "SENTINEL" not in json.dumps(items)


def test_a_package_file_at_the_same_path_is_not_edited():
    manifest = _manifest()
    _, node = _model("stg_orders", [], path="models/staging/stg_orders.sql")
    node.update(unique_id="model.shared.stg_orders", package_name="shared")
    manifest["nodes"]["model.shared.stg_orders"] = node
    graph = read_graph(manifest)
    overlay = plan_overlay(
        graph,
        manifest,
        plan_id="p1",
        edits=[_edit("models/staging/stg_orders.sql")],
        stored=_plan(),
        project_dir=None,
    )
    assert overlay.roles["model.shop.stg_orders"] == "edited"
    assert overlay.roles["model.shared.stg_orders"] == "outside"


def test_a_deleted_model_is_edited_and_a_test_edit_is_listed_not_drawn():
    manifest = _manifest()
    graph = read_graph(manifest)
    overlay = plan_overlay(
        graph,
        manifest,
        plan_id="p1",
        edits=[
            _edit("models/marts/rpt_legacy.sql", op="delete"),
            _edit("tests/assert_no_negatives.sql", kind="test_sql"),
        ],
        stored=_plan(),
        project_dir=None,
    )
    assert overlay.roles["model.shop.rpt_legacy"] == "edited"
    assert overlay.bounded is False and "delete" in overlay.reason_codes
    assert overlay.not_drawn == ["tests/assert_no_negatives.sql"]


def test_a_versioned_model_takes_its_verdict_by_stem_never_by_bare_name():
    manifest = _manifest()
    graph = read_graph(manifest)
    stored = _plan(
        refactor_models={"dim_customers_v2": "none", "dim_customers": "none"},
        comparisons={
            "dim_customers_v2": {"status": "not_checked", "reason_code": "plan_stale"},
            "dim_customers": {"status": "equivalent"},
        },
    )
    overlay = plan_overlay(
        graph,
        manifest,
        plan_id="p1",
        edits=[
            _edit("models/marts/dim_customers_v1.sql"),
            _edit("models/marts/dim_customers_v2.sql"),
        ],
        stored=stored,
        project_dir=None,
    )
    v2 = overlay.evidence["model.shop.dim_customers.v2"][0]
    assert v2["state"] == "refused" and v2["reason_code"] == "plan_stale"
    v1 = overlay.evidence["model.shop.dim_customers.v1"]
    assert all(entry["check"] == "build" for entry in v1)


def test_a_plan_made_for_another_project_is_refused(demo, capsys):
    from exmergo_dex_core.engine import DexEngine
    from exmergo_dex_core.transform.plans import EditKind, PlanEdit, TransformPlan

    plan = TransformPlan(
        plan_id="pother",
        created_at=datetime.now(UTC).isoformat(),
        intent="elsewhere",
        project_dir="other/dbt",
        edits=[
            PlanEdit(
                path="models/staging/stg_orders.sql",
                kind=EditKind.MODEL_SQL,
                new_content="select 1",
            )
        ],
    )
    engine = DexEngine.from_repo(demo)
    try:
        engine.require_full_store("test").save_plan(plan)
    finally:
        engine.close()
    refused = _lineage(demo, capsys, "--for-plan", "pother")
    assert refused["status"] == "error"
    assert "other/dbt" in refused["errors"][0]


def test_a_selector_refusal_in_values_free_mode_carries_a_stable_code(demo, capsys):
    refused = _lineage(demo, capsys, "--select", "state:modified", "--values-free")
    assert refused["status"] == "error"
    assert refused["data"].get("code")


def test_the_schema_holds_evidence_to_its_check_and_nodes_to_the_plan():
    jsonschema = pytest.importorskip("jsonschema")
    validator = jsonschema.Draft202012Validator(lineage_mod.strict_schema())
    node = {
        "id": "model.a.b",
        "label": "b",
        "kind": "model",
        "package": "a",
        "path": None,
        "materialization": None,
        "selected": False,
        "grain": None,
        "population": None,
        "pii": [],
        "tests": {"count": 0, "items": []},
    }
    base = {
        "schema": "dex.explore.lineage",
        "schema_version": 2,
        "manifest": {
            "project": None,
            "dbt_version": None,
            "generated_at": None,
            "stale": False,
            "newer_files": 0,
        },
        "selection": {
            "selectors": [],
            "upstream": None,
            "downstream": None,
            "unmatched": [],
            "selected_count": 0,
        },
        "nodes": [node],
        "edges": [],
        "node_count": 1,
        "edge_count": 0,
        "elided_node_count": 0,
        "elided_edge_count": 0,
        "elided_test_count": 0,
        "elided_pii_count": 0,
        "schedule": {"read": False, "reason_code": "orchestration_not_configured"},
        "full": False,
        "notes": [],
    }
    assert validator.is_valid(base)
    plan = {
        "plan_id": "p",
        "source": "store",
        "applied": False,
        "reach": {"bounded": True, "reason_codes": []},
        "unplaced": [],
        "not_drawn": [],
        "counts": {
            "roles": {"edited": 1, "reached": 0, "outside": 0},
            "evidence": {"compared": 0, "refused": 0, "built": 0, "unchecked": 0},
        },
    }
    # A plan with a node carrying no role, and a role with no plan, both fail.
    assert not validator.is_valid(base | {"plan": plan})
    assert not validator.is_valid(
        base | {"nodes": [node | {"plan": {"role": "outside"}}]}
    )
    edited = node | {
        "plan": {
            "role": "edited",
            "evidence": [
                {"check": "build", "state": "compared", "verdict": "equivalent"}
            ],
        }
    }
    assert not validator.is_valid(base | {"plan": plan, "nodes": [edited]})


def test_lineage_runs_without_the_dialect_engine(demo, capsys, monkeypatch):
    import exmergo_dex_core.cli as cli_mod
    from exmergo_dex_core.errors import PrerequisiteError

    def _absent() -> None:
        raise PrerequisiteError("the [sql] extra is not installed")

    monkeypatch.setattr(cli_mod, "ensure_dialect_available", _absent)
    assert _lineage(demo, capsys)["status"] == "ok"


def test_a_node_with_no_execution_time_is_not_read_as_built():
    graph = read_graph(_manifest())
    node = graph.nodes["model.shop.fct_orders"]
    applied = datetime(2026, 12, 5, 9, tzinfo=UTC)
    # The run ended after the apply, but nothing says when this node ran.
    run = SimpleNamespace(generated_at="2026-12-05T10:00:00Z", invocation_id="inv")
    entry = lineage_mod._build_entry(
        node,
        _plan(applied_at=applied.isoformat()),
        applied,
        {node.id: ({"status": "success"}, run)},
        {},
    )
    assert entry["reason_code"] == "execution_time_unknown"
    at_apply = {
        "status": "success",
        "timing": [{"name": "execute", "completed_at": applied.isoformat()}],
    }
    same = lineage_mod._build_entry(
        node,
        _plan(applied_at=applied.isoformat()),
        applied,
        {node.id: (at_apply, run)},
        {},
    )
    assert same["reason_code"] == "no_build_after_apply"


def test_a_seed_never_takes_a_model_sweep_s_verification():
    graph = read_graph(_manifest())
    seed = graph.nodes["seed.shop.fx"]
    applied = datetime(2026, 12, 5, 9, tzinfo=UTC)
    run = SimpleNamespace(generated_at="2026-12-05T10:00:00Z", invocation_id="inv")
    row = {
        "status": "success",
        "timing": [{"name": "execute", "completed_at": "2026-12-05T10:00:00Z"}],
    }
    entry = lineage_mod._build_entry(
        seed,
        _plan(applied_at=applied.isoformat()),
        applied,
        {seed.id: (row, run)},
        {"inv": {"fx"}},
    )
    assert entry["state"] == "built" and entry["verified_for_plan"] is False


def test_an_edit_only_a_package_file_matches_leaves_the_reach_unbounded():
    manifest = _manifest()
    _, node = _model("stg_new", [], path="models/staging/stg_new.sql")
    node.update(unique_id="model.shared.stg_new", package_name="shared")
    manifest["nodes"]["model.shared.stg_new"] = node
    graph = read_graph(manifest)
    overlay = plan_overlay(
        graph,
        manifest,
        plan_id="p1",
        edits=[_edit("models/staging/stg_new.sql", old=None)],
        stored=_plan(),
        project_dir=None,
    )
    assert overlay.bounded is False
    assert overlay.reason_codes == ["unplaced_edit"]
    assert overlay.roles["model.shared.stg_new"] == "reached"
    assert overlay.unplaced == ["models/staging/stg_new.sql"]


def test_an_unsuffixed_version_file_never_takes_the_bare_name_s_verdict():
    manifest = _manifest()
    manifest["nodes"]["model.shop.dim_customers.v1"]["original_file_path"] = (
        "models/marts/dim_customers.sql"
    )
    graph = read_graph(manifest)
    overlay = plan_overlay(
        graph,
        manifest,
        plan_id="p1",
        edits=[_edit("models/marts/dim_customers.sql")],
        stored=_plan(
            refactor_models={"dim_customers": "none"},
            comparisons={"dim_customers": {"status": "equivalent"}},
        ),
        project_dir=None,
    )
    entries = overlay.evidence["model.shop.dim_customers.v1"]
    assert all(entry["check"] == "build" for entry in entries)


def test_a_document_with_an_empty_project_dir_is_the_repository_root(demo, capsys):
    from exmergo_dex_core.transform.plans import EditKind, PlanEdit, TransformPlan
    from exmergo_dex_core.transform.portable import plan_document

    stored = TransformPlan(
        plan_id="proot",
        created_at=datetime.now(UTC).isoformat(),
        intent="root",
        project_dir="",
        edits=[
            PlanEdit(
                path="models/staging/stg_orders.sql",
                kind=EditKind.MODEL_SQL,
                new_content="select 1",
            )
        ],
    )
    document = plan_document(stored, read_existing=lambda path: None)
    path = demo / "plan.json"
    path.write_text(document.model_dump_json(), encoding="utf-8")
    refused = _lineage(demo, capsys, "--for-plan-file", str(path))
    assert refused["status"] == "error"
    assert "another one" in refused["errors"][0]


def test_a_blank_plan_file_in_values_free_mode_carries_a_stable_code(demo, capsys):
    refused = _lineage(demo, capsys, "--for-plan-file", " ", "--values-free")
    assert refused["status"] == "error"
    assert refused["data"].get("code")


# --- a metric's type and what it reads in which role (#1995) ---------------

LITERAL = "zz_literal_9f3"


def _sm(name: str, measures: list[str], model: str = "model.shop.fct_orders"):
    uid = f"semantic_model.shop.{name}"
    return uid, {
        "unique_id": uid,
        "resource_type": "semantic_model",
        "name": name,
        "package_name": "shop",
        "description": LITERAL,
        "measures": [
            {"name": m, "agg": "sum", "expr": f"case when x = '{LITERAL}' then 1 end"}
            for m in measures
        ],
        "depends_on": {"nodes": [model]},
    }


def _metric(name: str, kind: str, params: dict, parents: list[str], **extra):
    uid = f"metric.shop.{name}"
    node = {
        "unique_id": uid,
        "resource_type": "metric",
        "name": name,
        "package_name": "shop",
        "label": LITERAL,
        "description": LITERAL,
        "type": kind,
        "type_params": params,
        "filter": {"where_sql_template": f"{{{{ Dimension('x') }}}} = '{LITERAL}'"},
        "depends_on": {"nodes": parents},
    }
    node.update(extra)
    return uid, node


def _ref(name: str) -> dict:
    """A metric input as dbt writes it, with a filter and alias carrying a literal."""

    return {
        "name": name,
        "filter": {"where_filters": [{"where_sql_template": f"y = '{LITERAL}'"}]},
        "alias": f"{name}_{LITERAL}",
        "offset_window": None,
    }


def _metric_manifest(*metrics, semantic_models=None) -> dict:
    sms = dict(
        semantic_models
        or [_sm("orders", ["revenue_amount", "order_count"]), _sm("visits", ["visits"])]
    )
    uid, fct = _model("fct_orders", [])
    return {
        "metadata": {"project_name": "shop"},
        "nodes": {uid: fct},
        "sources": {},
        "semantic_models": sms,
        "metrics": dict(metrics),
    }


def _compose_metrics(manifest: dict) -> dict:
    from exmergo_dex_core.results import to_envelope

    data = to_envelope(lineage_mod.compose(manifest, full=True)).model_dump(mode="json")
    _validate(data["data"])
    return data


def _by_id(envelope: dict) -> dict:
    return {node["id"]: node for node in envelope["data"]["nodes"]}


def _base_metrics():
    return [
        _metric(
            "revenue",
            "simple",
            {"measure": _ref("revenue_amount")},
            ["semantic_model.shop.orders"],
        ),
        _metric(
            "orders",
            "simple",
            {"measure": "order_count"},
            ["semantic_model.shop.orders"],
        ),
    ]


def test_a_ratio_tells_numerator_from_denominator_and_each_is_an_edge_source():
    envelope = _compose_metrics(
        _metric_manifest(
            *_base_metrics(),
            _metric(
                "aov",
                "ratio",
                {"numerator": _ref("revenue"), "denominator": _ref("orders")},
                ["metric.shop.revenue", "metric.shop.orders"],
            ),
        )
    )
    metric = _by_id(envelope)["metric.shop.aov"]["metric"]
    assert metric == {
        "type": "ratio",
        "inputs": [
            {
                "role": "numerator",
                "kind": "metric",
                "name": "revenue",
                "node": "metric.shop.revenue",
            },
            {
                "role": "denominator",
                "kind": "metric",
                "name": "orders",
                "node": "metric.shop.orders",
            },
        ],
    }
    edges = {(e["from"], e["to"], e["kind"]) for e in envelope["data"]["edges"]}
    for item in metric["inputs"]:
        assert (item["node"], "metric.shop.aov", "metric_input") in edges


def test_a_simple_metric_names_its_measure_with_the_semantic_model_holding_it():
    envelope = _compose_metrics(_metric_manifest(*_base_metrics()))
    nodes = _by_id(envelope)
    assert nodes["metric.shop.revenue"]["metric"] == {
        "type": "simple",
        "inputs": [
            {
                "role": "measure",
                "kind": "measure",
                "name": "revenue_amount",
                "node": "semantic_model.shop.orders",
            }
        ],
    }
    # A bare-string reference reads the same.
    assert nodes["metric.shop.orders"]["metric"]["inputs"][0]["name"] == "order_count"
    # Every other kind carries the field as null.
    assert nodes["model.shop.fct_orders"]["metric"] is None
    assert nodes["semantic_model.shop.orders"]["metric"] is None


def test_a_measureless_simple_metric_aggregates_over_its_semantic_model():
    envelope = _compose_metrics(
        _metric_manifest(
            _metric(
                "visit_count",
                "simple",
                {
                    "measure": None,
                    "expr": f"count(case when v = '{LITERAL}' then 1 end)",
                    "metric_aggregation_params": {
                        "semantic_model": "visits",
                        "agg": "sum",
                        "agg_time_dimension": "visited_at",
                    },
                },
                ["semantic_model.shop.visits"],
            )
        )
    )
    assert _by_id(envelope)["metric.shop.visit_count"]["metric"]["inputs"] == [
        {
            "role": "aggregation",
            "kind": "semantic_model",
            "name": "visits",
            "node": "semantic_model.shop.visits",
        }
    ]


def test_cumulative_conversion_and_derived_inputs_keep_their_roles_and_order():
    envelope = _compose_metrics(
        _metric_manifest(
            *_base_metrics(),
            _metric(
                "revenue_mtd",
                "cumulative",
                {"measure": _ref("revenue_amount"), "cumulative_type_params": {}},
                ["semantic_model.shop.orders"],
            ),
            _metric(
                "revenue_running",
                "cumulative",
                {
                    "measure": None,
                    "cumulative_type_params": {"metric": _ref("revenue")},
                },
                ["metric.shop.revenue"],
            ),
            _metric(
                "visit_to_order",
                "conversion",
                {
                    "conversion_type_params": {
                        "entity": "customer",
                        "base_measure": _ref("visits"),
                        "conversion_measure": _ref("order_count"),
                    }
                },
                ["semantic_model.shop.visits", "semantic_model.shop.orders"],
            ),
            _metric(
                "visit_to_order_m",
                "conversion",
                {
                    "conversion_type_params": {
                        "entity": "customer",
                        "base_metric": _ref("orders"),
                        "conversion_metric": _ref("revenue"),
                    }
                },
                ["metric.shop.orders", "metric.shop.revenue"],
            ),
            _metric(
                "revenue_growth",
                "derived",
                {
                    "expr": f"revenue - revenue_lag + '{LITERAL}'",
                    "metrics": [
                        _ref("revenue"),
                        _ref("revenue")
                        | {"offset_window": {"count": 1, "granularity": "month"}},
                    ],
                },
                ["metric.shop.revenue"],
            ),
        )
    )
    nodes = _by_id(envelope)

    def roles(uid: str) -> list[tuple]:
        return [
            (i["role"], i["kind"], i["name"], i["node"])
            for i in nodes[uid]["metric"]["inputs"]
        ]

    assert roles("metric.shop.revenue_mtd") == [
        ("measure", "measure", "revenue_amount", "semantic_model.shop.orders")
    ]
    assert roles("metric.shop.revenue_running") == [
        ("input", "metric", "revenue", "metric.shop.revenue")
    ]
    assert roles("metric.shop.visit_to_order") == [
        ("base", "measure", "visits", "semantic_model.shop.visits"),
        ("conversion", "measure", "order_count", "semantic_model.shop.orders"),
    ]
    assert roles("metric.shop.visit_to_order_m") == [
        ("base", "metric", "orders", "metric.shop.orders"),
        ("conversion", "metric", "revenue", "metric.shop.revenue"),
    ]
    # Both authored inputs stay, in order, though they name one metric.
    assert roles("metric.shop.revenue_growth") == [
        ("input", "metric", "revenue", "metric.shop.revenue"),
        ("input", "metric", "revenue", "metric.shop.revenue"),
    ]


def test_no_expression_filter_alias_label_or_description_reaches_the_envelope():
    envelope = _compose_metrics(
        _metric_manifest(
            *_base_metrics(),
            _metric(
                "growth",
                "derived",
                {"expr": f"revenue * '{LITERAL}'", "metrics": [_ref("revenue")]},
                ["metric.shop.revenue"],
            ),
        )
    )
    assert LITERAL not in json.dumps(envelope)


def test_an_unresolved_input_is_listed_with_its_reason_never_dropped():
    envelope = _compose_metrics(
        _metric_manifest(
            *_base_metrics(),
            _metric(
                "broken",
                "ratio",
                # `ghost` is in no node; `orders` is a metric, but `broken`
                # does not depend on it.
                {"numerator": _ref("ghost"), "denominator": _ref("orders")},
                [],
            ),
            _metric("nameless", "derived", {"metrics": [{"alias": "x"}]}, []),
            _metric(
                "stray", "simple", {"measure": "visits"}, ["semantic_model.shop.orders"]
            ),
        )
    )
    nodes = _by_id(envelope)
    assert nodes["metric.shop.broken"]["metric"]["inputs"] == [
        {
            "role": "numerator",
            "kind": "metric",
            "name": "ghost",
            "node": None,
            "reason_code": "not_in_manifest",
        },
        {
            "role": "denominator",
            "kind": "metric",
            "name": "orders",
            "node": None,
            "reason_code": "not_a_parent",
        },
    ]
    assert nodes["metric.shop.nameless"]["metric"]["inputs"] == [
        {
            "role": "input",
            "kind": "metric",
            "name": None,
            "node": None,
            "reason_code": "unreadable",
        }
    ]
    # The measure exists, on a semantic model the metric does not read.
    assert nodes["metric.shop.stray"]["metric"]["inputs"][0]["reason_code"] == (
        "not_a_parent"
    )
    assert {
        "code": "metric_inputs_unplaced",
        "count": 4,
        "leaves_out": False,
    } in envelope["data"]["warning_codes"]
    assert any(
        w.startswith("4 metric input(s) name no node") for w in envelope["warnings"]
    )


def test_two_parents_holding_one_measure_name_are_ambiguous_not_picked():
    envelope = _compose_metrics(
        _metric_manifest(
            _metric(
                "amount",
                "simple",
                {"measure": "amount"},
                ["semantic_model.shop.a", "semantic_model.shop.b"],
            ),
            semantic_models=[_sm("a", ["amount"]), _sm("b", ["amount"])],
        )
    )
    entry = _by_id(envelope)["metric.shop.amount"]["metric"]["inputs"][0]
    assert entry["node"] is None and entry["reason_code"] == "ambiguous"


def test_a_type_lineage_does_not_read_keeps_its_code_with_no_inputs():
    envelope = _compose_metrics(
        _metric_manifest(
            _metric("future", "percentile", {"measure": "x"}, []),
            _metric("untyped", "", {}, []),
        )
    )
    nodes = _by_id(envelope)
    assert nodes["metric.shop.future"]["metric"] == {
        "type": "percentile",
        "inputs": [],
    }
    assert nodes["metric.shop.untyped"]["metric"] == {"type": None, "inputs": []}
    assert any("`percentile`" in note for note in envelope["data"]["notes"])


def test_the_schema_holds_metric_to_its_kind_and_reason_to_an_unresolved_input():
    jsonschema = pytest.importorskip("jsonschema")
    schema = lineage_mod.strict_schema()
    node_schema = {"$defs": schema["$defs"], "$ref": "#/$defs/node"}
    validator = jsonschema.Draft202012Validator(node_schema)
    model = {
        "id": "model.a.b",
        "label": "b",
        "kind": "model",
        "package": "a",
        "path": None,
        "materialization": None,
        "selected": False,
        "grain": None,
        "population": None,
        "pii": [],
        "tests": {"count": 0, "items": []},
    }
    resolved = {"role": "numerator", "kind": "metric", "name": "x", "node": "m.x"}
    metric = {"type": "ratio", "inputs": [resolved]}
    as_metric = model | {"id": "metric.a.b", "kind": "metric"}
    # The field is optional: a node without it still validates.
    assert validator.is_valid(model)
    assert validator.is_valid(model | {"metric": None})
    assert validator.is_valid(as_metric | {"metric": metric})
    assert not validator.is_valid(model | {"metric": metric})
    assert not validator.is_valid(as_metric | {"metric": None})
    # A resolved input carries no reason; an unresolved one must.
    reasoned = resolved | {"reason_code": "not_in_manifest"}
    assert not validator.is_valid(
        as_metric | {"metric": {**metric, "inputs": [reasoned]}}
    )
    bare = resolved | {"node": None}
    assert not validator.is_valid(as_metric | {"metric": {**metric, "inputs": [bare]}})
    assert validator.is_valid(
        as_metric | {"metric": {**metric, "inputs": [reasoned | {"node": None}]}}
    )


def test_the_demo_ratio_states_its_numerator_and_denominator(demo, capsys):
    payload = _lineage(
        demo, capsys, "--select", "metric:average_order_value", "--upstream"
    )
    nodes = {node["id"]: node for node in payload["data"]["nodes"]}
    metric = nodes["metric.analytics.average_order_value"]["metric"]
    assert metric["type"] == "ratio"
    assert [(i["role"], i["node"]) for i in metric["inputs"]] == [
        ("numerator", "metric.analytics.revenue"),
        ("denominator", "metric.analytics.orders"),
    ]
    revenue = nodes["metric.analytics.revenue"]["metric"]["inputs"]
    assert [(i["role"], i["kind"], i["node"]) for i in revenue] == [
        ("measure", "measure", "semantic_model.analytics.orders")
    ]
    _validate(payload["data"])


@pytest.mark.parametrize(
    "collection", [42, "revenue", {"name": "revenue"}, 0, False, "", {}]
)
def test_a_derived_collection_that_is_not_a_list_is_one_unreadable_input(collection):
    envelope = _compose_metrics(
        _metric_manifest(
            *_base_metrics(),
            _metric("odd", "derived", {"metrics": collection}, ["metric.shop.revenue"]),
        )
    )
    assert _by_id(envelope)["metric.shop.odd"]["metric"]["inputs"] == [
        {
            "role": "input",
            "kind": "metric",
            "name": None,
            "node": None,
            "reason_code": "unreadable",
        }
    ]


def test_a_selected_metric_names_parents_the_selection_leaves_out():
    """`node` names the manifest parent; the edge is drawn only when kept."""

    from exmergo_dex_core.results import to_envelope

    manifest = _metric_manifest(
        *_base_metrics(),
        _metric(
            "aov",
            "ratio",
            {"numerator": "revenue", "denominator": "orders"},
            ["metric.shop.revenue", "metric.shop.orders"],
        ),
    )
    data = to_envelope(lineage_mod.compose(manifest, select=["metric:aov"])).data
    _validate(data)
    (node,) = data["nodes"]
    assert [i["node"] for i in node["metric"]["inputs"]] == [
        "metric.shop.revenue",
        "metric.shop.orders",
    ]
    assert data["edges"] == []


@pytest.mark.parametrize(
    ("status", "reason"),
    [
        ("success", None),
        ("skipped", "skipped"),
        ("error", "build_failed"),
        ("success_untimed", "execution_time_unknown"),
    ],
)
def test_document_build_requires_bound_attempt(tmp_path, status, reason):
    from exmergo_dex_core.transform.node_record import record_node_runs

    manifest = _manifest()
    graph = read_graph(manifest)
    uid = "model.shop.stg_orders"
    directory = tmp_path / "target"
    directory.mkdir()
    row = {"unique_id": uid, "status": status.split("_")[0]}
    if status == "success":
        row["timing"] = [{"name": "execute", "completed_at": "2026-01-02T00:00:00Z"}]
    results = {
        "metadata": {"invocation_id": "inv", "generated_at": "2026-01-03T00:00:00Z"},
        "args": {"which": "build"},
        "results": [row],
    }
    path = directory / "run_results.json"
    path.write_text(json.dumps(results))

    def check(digest):
        overlay = plan_overlay(
            graph,
            manifest,
            plan_id="p",
            edits=[_edit("models/staging/stg_orders.sql")],
            stored=None,
            project_dir=tmp_path,
            document_digest=digest,
        )
        comparison, build = overlay.evidence[uid]
        assert comparison["reason_code"] == "evidence_not_in_document"
        return build

    binding = ("digest", "2026-01-01T00:00:00Z")
    record_node_runs(directory, binding=binding, logged_id="other")
    assert check("digest")["reason_code"] == "build_not_bound"
    record_node_runs(directory, binding=binding, logged_id="inv")
    assert check("other")["reason_code"] == "build_not_bound"
    entry = check("digest")
    assert entry.get("reason_code") == reason
    assert entry["state"] == ("unchecked" if reason else "built")
    path.unlink()
    assert check("digest") == entry


def test_document_build_without_plan_store(demo, capsys):
    from exmergo_dex_core.engine import DexEngine
    from exmergo_dex_core.results import to_envelope
    from exmergo_dex_core.transform.plans import EditKind, PlanEdit, TransformPlan
    from exmergo_dex_core.transform.portable import plan_document

    plan = TransformPlan(
        plan_id="pportable",
        created_at=datetime.now(UTC).isoformat(),
        intent="build a portable model",
        project_dir="demo_project/dbt",
        edits=[
            PlanEdit(
                path="models/portable.sql",
                kind=EditKind.MODEL_SQL,
                new_content="select 1 as id",
            )
        ],
    )
    document = plan_document(plan, read_existing=lambda path: None)
    path = demo / "portable.json"
    path.write_text(document.model_dump_json(), encoding="utf-8")
    with DexEngine.from_repo(demo) as engine:
        engine.apply_plan_document(document)
        engine.build(
            target="dev", select="portable", for_plan_document=document, verify=True
        )
        data = to_envelope(engine.lineage(for_plan_document=document)).data
    cli = _lineage(demo, capsys, "--for-plan-file", str(path))["data"]
    assert cli == data
    _validate(cli)
    node = next(n for n in cli["nodes"] if n["label"] == "portable")
    comparison, build = node["plan"]["evidence"]
    assert comparison["reason_code"] == "evidence_not_in_document"
    assert build["state"] == "built"
    assert build["verified_for_plan"]
    assert cli["plan"]["source"] == "document"
    assert not cli["plan"]["applied"]


def test_binding_checks_exact_bytes_and_case_rename(demo):
    from exmergo_dex_core.edits import EditOp
    from exmergo_dex_core.engine import DexEngine
    from exmergo_dex_core.transform.commands import _document_binding
    from exmergo_dex_core.transform.plans import EditKind, PlanEdit, TransformPlan
    from exmergo_dex_core.transform.portable import plan_document

    plan = TransformPlan(
        plan_id="prename",
        created_at=datetime.now(UTC).isoformat(),
        intent="rename",
        project_dir="demo_project/dbt",
        edits=[
            PlanEdit(
                path="models/example.sql",
                kind=EditKind.MODEL_SQL,
                op=EditOp.DELETE,
                old_content_hash="0" * 64,
            ),
            PlanEdit(
                path="models/Example.sql",
                kind=EditKind.MODEL_SQL,
                new_content="select 1 as id\r\n",
            ),
        ],
    )
    document = plan_document(plan, read_existing=lambda path: None)
    with DexEngine.from_repo(demo) as engine:
        project = engine.project_dir()
        path = project / "models/Example.sql"
        path.write_bytes(b"select 1 as id\r\n")
        assert _document_binding(engine, document, project) == document.digest
        path.write_bytes(b"select 1 as id\n")
        assert _document_binding(engine, document, project) is None


def test_a_derived_metric_with_no_or_an_empty_collection_reads_no_input():
    envelope = _compose_metrics(
        _metric_manifest(
            _metric("absent", "derived", {"metrics": None}, []),
            _metric("empty", "derived", {"metrics": []}, []),
        )
    )
    nodes = _by_id(envelope)
    assert nodes["metric.shop.absent"]["metric"]["inputs"] == []
    assert nodes["metric.shop.empty"]["metric"]["inputs"] == []
    assert not any("metric input" in w for w in envelope["warnings"])


@pytest.mark.parametrize(
    "malformed",
    [{"x": LITERAL}, [LITERAL], f"status = '{LITERAL}'", LITERAL.upper() + " x"],
)
def test_a_type_that_is_no_code_is_never_echoed(malformed):
    manifest = _metric_manifest(_metric("odd", "simple", {}, []))
    manifest["metrics"]["metric.shop.odd"]["type"] = malformed
    envelope = _compose_metrics(manifest)
    assert _by_id(envelope)["metric.shop.odd"]["metric"] == {"type": None, "inputs": []}
    assert LITERAL not in json.dumps(envelope)
    assert LITERAL.upper() not in json.dumps(envelope)


def test_semantic_members_are_names_and_codes_only(demo, capsys):
    data = _lineage(demo, capsys, "--full")["data"]
    nodes = {n["id"]: n for n in data["nodes"]}
    orders = nodes["semantic_model.analytics.orders"]
    assert orders["entities"] == [
        {"name": "order", "type": "primary"},
        {"name": "customer", "type": "foreign"},
    ]
    assert orders["dimensions"] == [
        {"name": "status", "type": "categorical"},
        {"name": "ordered_at", "type": "time"},
    ]
    assert orders["measures"] == [
        {"name": "order_count", "agg": "count_distinct"},
        {"name": "order_revenue", "agg": "sum"},
    ]
    items = nodes["semantic_model.analytics.order_items"]
    assert items["dimensions"] == items["measures"] == []
    for node in nodes.values():
        if node["kind"] != "semantic_model":
            assert node["entities"] is node["dimensions"] is node["measures"] is None
    validator = pytest.importorskip("jsonschema").Draft202012Validator(
        lineage_mod.strict_schema()
    )
    assert validator.is_valid(data)
    for bad in (
        {"entities": None},
        {"measures": [{"name": "x", "type": "sum"}]},
        {"dimensions": [{"name": "x", "type": "time", "expr": "secret"}]},
        {"kind": "model"},
    ):
        assert not validator.is_valid(data | {"nodes": [orders | bad]})
    assert not validator.is_valid(data | {"elided_measure_count": -1})


def test_semantic_members_cap_each_list_on_each_returned_model():
    manifest = _manifest()
    models = manifest["semantic_models"]
    first = models["semantic_model.shop.orders"]
    for field, code, size in (
        ("entities", "type", 13),
        ("dimensions", "type", 14),
        ("measures", "agg", 15),
    ):
        first[field] = [
            {"name": f"member_{i}", code: "custom", "expr": "SECRET"}
            for i in range(size)
        ]
    uid = "semantic_model.shop.other"
    models[uid] = first | {"unique_id": uid, "name": "other"}
    for full in (False, True):
        result = lineage_mod.compose(manifest, full=full)
        data = result.data()
        assert "SECRET" not in json.dumps(data)
        assert [
            data[f"elided_{k}_count"] for k in ("entity", "dimension", "measure")
        ] == ([0, 0, 0] if full else [2, 4, 6])
        assert sum("--full" in note for note in result.notes) == (0 if full else 3)
        for node in data["nodes"]:
            if node["kind"] == "semantic_model":
                for field in ("entities", "dimensions", "measures"):
                    assert node[field] == [
                        {k: v for k, v in item.items() if k != "expr"}
                        for item in first[field][: None if full else 12]
                    ]


def test_bad_semantic_members_are_counted_separately():
    manifest = _manifest()
    node = manifest["semantic_models"]["semantic_model.shop.orders"]
    node.update(
        entities=False,
        dimensions=[
            None,
            {"name": "x", "type": {"expr": "SECRET"}},
            {"name": "", "type": "time"},
            {"name": "day", "type": "time"},
        ],
    )
    result = lineage_mod.compose(manifest)
    item = next(n for n in result.nodes if n["kind"] == "semantic_model")
    assert item["entities"] == item["measures"] == []
    assert item["dimensions"] == [{"name": "day", "type": "time"}]
    assert any("4 unreadable" in w for w in result.warnings)
    assert result.elided_dimension_count == 0
    assert "SECRET" not in result.model_dump_json()


def test_two_selected_metrics_share_one_set_of_declarations():
    manifest = _manifest()
    orders = manifest["semantic_models"]["semantic_model.shop.orders"]
    orders["measures"] = [{"name": "total", "agg": "sum", "expr": "'SECRET'"}]
    metrics = manifest["metrics"]
    uid = "metric.shop.sales"
    metrics[uid] = metrics["metric.shop.revenue"] | {
        "name": "sales",
        "unique_id": uid,
        "fqn": ["shop", "semantic", "sales"],
    }
    result = lineage_mod.compose(
        manifest, select=["metric:revenue", "metric:sales"], upstream=True
    )
    assert {n["id"] for n in result.nodes if n["selected"]} == {
        "metric.shop.revenue",
        uid,
    }
    assert [n["measures"] for n in result.nodes if n["kind"] == "semantic_model"] == [
        [{"name": "total", "agg": "sum"}]
    ]
    assert "SECRET" not in result.model_dump_json()


# --- the contract: v2 grows by addition, v1 stays as released ---------------


def _open_validator():
    return pytest.importorskip("jsonschema").Draft202012Validator(lineage_mod.schema())


def test_the_published_schema_accepts_an_added_key_at_every_level_and_a_new_code(
    demo, capsys
):
    """A consumer holding this schema keeps validating what later releases add."""

    data = _lineage(demo, capsys, "--full")["data"]
    assert data["schema_version"] == lineage_mod.SCHEMA_VERSION == 2
    validator = _open_validator()
    strict = pytest.importorskip("jsonschema").Draft202012Validator(
        lineage_mod.strict_schema()
    )
    assert validator.is_valid(data) and strict.is_valid(data)
    metric = next(n for n in data["nodes"] if n["metric"] and n["metric"]["inputs"])
    semantic = next(n for n in data["nodes"] if n["kind"] == "semantic_model")
    added = [
        data | {"later": 1},
        data | {"manifest": data["manifest"] | {"later": 1}},
        data | {"nodes": [semantic | {"later": 1}]},
        data | {"nodes": [semantic | {"tests": semantic["tests"] | {"later": 1}}]},
        data
        | {
            "nodes": [
                metric
                | {
                    "metric": {
                        "type": "percentile",
                        "inputs": [
                            metric["metric"]["inputs"][0]
                            | {"role": "weight", "kind": "dimension", "later": 1}
                        ],
                    }
                }
            ]
        },
        data | {"edges": [data["edges"][0] | {"kind": "exposure", "later": 1}]},
        # A new node kind: what the other kinds carry as null, it does too.
        data
        | {
            "nodes": [
                semantic
                | {
                    "kind": "exposure",
                    "entities": None,
                    "dimensions": None,
                    "measures": None,
                }
            ]
        },
    ]
    for payload in added:
        assert validator.is_valid(payload), payload
        assert not strict.is_valid(payload)
    # What a field means still binds: a removed required field, a wrong type.
    assert not validator.is_valid({k: v for k, v in data.items() if k != "nodes"})
    assert not validator.is_valid(data | {"node_count": "many"})
    assert not validator.is_valid(data | {"schema_version": 1})


def test_version_one_ships_as_released_and_closed():
    v1 = lineage_mod.schema(1)
    assert v1["properties"]["schema_version"] == {"const": 1}
    assert v1["$defs"]["node"]["additionalProperties"] is False
    assert "metric" not in v1["$defs"]["node"]["properties"]
    assert "entities" not in v1["$defs"]["node"]["properties"]
    with pytest.raises(ValueError):
        lineage_mod.schema(3)


def test_declared_columns_follow_manifest_order_and_kind():
    manifest = _manifest()
    for kind in ("seed", "snapshot"):
        manifest["nodes"][f"{kind}.shop.example"] = {"resource_type": kind}
    for section in ("nodes", "sources"):
        for node in manifest[section].values():
            node["columns"] = {
                "z": {"description": "SECRET"},
                "other": {"name": "Order ID", "data_type": "SECRET"},
                "Z": {},
                "again": {"name": "z"},
            }
    result = lineage_mod.compose(manifest)
    assert "SECRET" not in json.dumps(result.data())
    assert any("manifest" in note and "columns" in note for note in result.notes)
    assert {node["kind"] for node in result.nodes} == set(lineage_mod.KINDS)
    for node in result.nodes:
        if node["kind"] in {"semantic_model", "metric"}:
            assert node["columns"] is None
        else:
            assert node["columns"] == {"count": 3, "items": ["z", "Order ID", "Z"]}


def test_only_readable_declarations_count_even_when_tests_name_columns():
    manifest = _manifest()
    manifest["nodes"]["model.shop.stg_customers"]["columns"] = {
        "bad": {
            "name": {"nested": "SECRET"},
            "config": {"meta": {"contains_pii": True}},
        },
        "other": None,
        "empty": {"name": " "},
        "valid": {},
    }
    manifest["nodes"]["model.shop.dim_customers.v1"]["columns"] = ["SECRET"]
    manifest["nodes"]["model.shop.dim_customers.v2"]["columns"] = {"v2": {}}
    result = lineage_mod.compose(manifest)
    assert "SECRET" not in json.dumps(result.data())
    customer = next(n for n in result.nodes if n["id"] == "model.shop.stg_customers")
    assert [flag["column"] for flag in customer["pii"]] == ["bad"]
    assert any("4 unreadable column" in w for w in result.warnings)
    assert result.elided_column_count == 0
    cols = {n["id"]: n["columns"] for n in result.nodes}
    assert cols["model.shop.stg_customers"] == {"count": 1, "items": ["valid"]}
    assert cols["model.shop.dim_customers.v1"] == {"count": 0, "items": []}
    assert cols["model.shop.dim_customers.v2"]["items"] == ["v2"]
    assert cols["model.shop.stg_orders"] == {"count": 0, "items": []}


@pytest.mark.parametrize("size", [11, 12, 13])
def test_column_cap_counts_only_returned_nodes(size, monkeypatch):
    columns = {f"col_{i}": {} for i in range(size)}
    manifest = {"nodes": dict(_model(name, [], columns=columns) for name in ("a", "b"))}
    cut = max(size - 12, 0)
    result = lineage_mod.compose(manifest)
    assert result.data()["elided_column_count"] == 2 * cut
    assert any("--full" in note for note in result.notes) == bool(cut)
    for node in result.nodes:
        assert node["columns"] == {"count": size, "items": list(columns)[:12]}
    assert lineage_mod.compose(manifest, select=["a"]).elided_column_count == cut
    monkeypatch.setattr(lineage_mod, "NODE_CAP", 1)
    assert lineage_mod.compose(manifest).elided_column_count == cut
    full = lineage_mod.compose(manifest, full=True)
    assert full.elided_column_count == 0
    assert len(full.nodes) == 2
    assert all(n["columns"]["items"] == list(columns) for n in full.nodes)


def test_column_schema_extends_open_v2(demo, capsys):
    data = _lineage(demo, capsys)["data"]
    validator = _open_validator()
    strict = pytest.importorskip("jsonschema").Draft202012Validator(
        lineage_mod.strict_schema()
    )
    model = next(n for n in data["nodes"] if n["kind"] == "model")
    metric = next(n for n in data["nodes"] if n["kind"] == "metric")
    assert not validator.is_valid(data | {"elided_column_count": -1})
    for invalid in (
        None,
        {},
        {"count": -1, "items": []},
        {"count": 1, "items": [1]},
        {"count": 2, "items": ["x", "x"]},
    ):
        assert not validator.is_valid(data | {"nodes": [model | {"columns": invalid}]})
    assert not validator.is_valid(
        data | {"nodes": [metric | {"columns": model["columns"]}]}
    )
    model["columns"]["future"] = True
    assert validator.is_valid(data) and not strict.is_valid(data)
    for node in data["nodes"]:
        del node["columns"]
    del data["elided_column_count"]
    assert validator.is_valid(data)


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        (" WaRn ", "warn"),
        ("ERROR", "error"),
        ("SECRET", "error"),
        ({"x": "SECRET"}, "error"),
        (None, "error"),
    ],
)
def test_configured_severity_is_a_code_on_every_attachment(raw, expected):
    manifest = _manifest()
    nodes = manifest["nodes"]
    singular = nodes["test.shop.assert_no_negatives"]
    singular["depends_on"]["nodes"] = ["model.shop.fct_orders", "model.shop.stg_orders"]
    for test in (singular, nodes["test.shop.unique_order_id.abc123"]):
        test["config"] = {"severity": raw, "warn_if": "SECRET", "error_if": "SECRET"}
    nodes["test.shop.accepted_values_status.abc123"]["config"]["enabled"] = False
    tests = read_graph(manifest).tests
    assert "SECRET" not in json.dumps(tests)
    for uid, name in [
        ("model.shop.fct_orders", "unique"),
        ("model.shop.fct_orders", "assert_no_negatives"),
        ("model.shop.stg_orders", "assert_no_negatives"),
    ]:
        [item] = [t for t in tests[uid] if t["test"] == name]
        assert item["severity"] == expected
        assert item["thresholds"] == (
            ["warn_if"] if expected == "warn" else ["warn_if", "error_if"]
        )
    assert all(t["test"] != "accepted_values" for t in tests["model.shop.fct_orders"])


@pytest.mark.parametrize("both", [True, False])
def test_source_severity_uses_freshness_policy(both):
    manifest = _manifest()
    uid = "source.shop.raw.orders"
    source = manifest["sources"][uid]
    policy = source.pop("freshness") if both else {}
    source.pop("freshness", None)
    policy["warn_after"] = {"count": 1, "period": "hour"}
    source["config"] = {"freshness": policy}
    assert read_graph(manifest).tests[uid][0]["severity"] == (
        "error" if both else "warn"
    )


def test_test_severity_survives_caps_and_extends_open_v2(demo, capsys):
    uid, model = _model("wide", [])
    nodes = {uid: model}
    for i in range(14):
        key, test = _generic_test("unique", uid, f"c{i}")
        test["config"].update(severity="warn", error_if=">4")
        nodes[key] = test
    for full in (False, True):
        result = lineage_mod.compose({"nodes": nodes}, full=full)
        tests = result.nodes[0]["tests"]
        assert tests["count"] == 14
        assert [t["severity"] for t in tests["items"]] == ["warn"] * (
            14 if full else 12
        )
        assert all(t["thresholds"] == [] for t in tests["items"])
        assert result.elided_test_count == (0 if full else 2)
    data = _lineage(demo, capsys)["data"]
    item = next(
        t for n in data["nodes"] for t in n["tests"]["items"] if t["kind"] == "generic"
    )
    validator = _open_validator()
    strict = pytest.importorskip("jsonschema").Draft202012Validator(
        lineage_mod.strict_schema()
    )
    for bad in (None, 1, {}):
        item["severity"] = bad
        assert not validator.is_valid(data)
    item["severity"] = "future"
    assert validator.is_valid(data) and not strict.is_valid(data)
    del item["severity"]
    for bad in (None, "warn_if", [1], ["warn_if", "warn_if"]):
        item["thresholds"] = bad
        assert not validator.is_valid(data)
    item["thresholds"] = ["future"]
    assert validator.is_valid(data) and not strict.is_valid(data)
    del item["thresholds"]
    assert validator.is_valid(data)
    item["future"] = 1
    assert validator.is_valid(data) and not strict.is_valid(data)


def test_threshold_codes_only_in_both_lineage_modes(demo, capsys):
    path = demo / "demo_project/dbt/target/manifest.json"
    manifest = json.loads(path.read_text(encoding="utf-8"))
    tests = [n for n in manifest["nodes"].values() if n["resource_type"] == "test"]
    for test in tests:
        test["config"].update(warn_if=" != 0 ", error_if="!=0")
    tests[0]["config"].update(severity="error", error_if="> 87654321")
    tests[1]["config"].update(
        severity="warn", warn_if="> 76543210", error_if="> 98765432"
    )
    path.write_text(json.dumps(manifest), encoding="utf-8")
    for args in ((), ("--values-free",)):
        envelope = _lineage(demo, capsys, "--full", *args)
        _validate(envelope["data"])
        for literal in ("87654321", "76543210", "98765432", "!=0", "!= 0"):
            assert literal not in json.dumps(envelope)
        codes = [
            t["thresholds"]
            for node in envelope["data"]["nodes"]
            for t in node["tests"]["items"]
            if t["kind"] in ("generic", "singular")
        ]
        assert codes.count(["error_if"]) == codes.count(["warn_if"]) == 1
        assert codes.count([]) == len(tests) - 2


def test_warning_codes_follow_lineage_sentences_after_cli_notices(
    demo, capsys, monkeypatch
):
    from exmergo_dex_core import engine_version

    monkeypatch.setattr(engine_version, "pin_warning", lambda path: "version notice")
    assert _lineage(demo, capsys)["data"]["warning_codes"] == []
    result = _lineage(demo, capsys, "--select", "absent other_absent")
    assert result["warnings"] == [
        "version notice",
        "the selector `absent` matched no node in the manifest",
        "the selector `other_absent` matched no node in the manifest",
    ]
    assert (
        result["data"]["warning_codes"]
        == [
            {"code": "selector_unmatched", "leaves_out": False},
        ]
        * 2
    )
    _validate(result["data"])


def test_multiple_warning_codes_follow_sentences_and_ignore_caps():
    manifest = _manifest()
    manifest["nodes"]["model.shop.stg_customers"]["columns"] = [None]
    manifest["semantic_models"]["semantic_model.shop.orders"]["dimensions"] = [
        None,
        None,
    ]
    plan = lineage_mod.PlanInput("p1", [_edit("models/marts/new.sql", old=None)])
    for full in (False, True):
        result = lineage_mod.compose(manifest, plan=plan, newer_files=3, full=full)
        assert result.warning_codes[:4] == [
            {"code": "plan_files_unplaced", "count": 1, "leaves_out": True},
            {"code": "manifest_stale", "count": 3, "leaves_out": True},
            {"code": "column_entries_unreadable", "count": 1, "leaves_out": True},
            {
                "code": "semantic_model_entries_unreadable",
                "count": 2,
                "leaves_out": True,
            },
        ]
        assert len(result.warnings) == len(result.warning_codes)
        assert result.warnings[2:4] == [
            "Skipped 1 unreadable column entries or collections",
            "Skipped 2 unreadable semantic model entries or collections",
        ]


def test_warning_schema_is_open_for_readers_and_closed_for_the_producer(demo, capsys):
    data = _lineage(demo, capsys)["data"]
    data.pop("warning_codes")
    reader = _open_validator()
    reader.validate(data)
    producer = pytest.importorskip("jsonschema").Draft202012Validator(
        lineage_mod.strict_schema()
    )
    entry = {"code": "manifest_stale", "leaves_out": True, "count": 1}
    for change in ({"code": "future"}, {"extra": True}):
        future = data | {"warning_codes": [entry | change]}
        reader.validate(future)
        assert not producer.is_valid(future)
    for bad in (
        {"code": "future"},
        {"leaves_out": True},
        entry | {"count": 0},
        entry | {"count": "1"},
    ):
        assert not reader.is_valid(data | {"warning_codes": [bad]})


# --- comparing two nodes (#2092) -------------------------------------------


def _with_model(name: str, parents: list[str]) -> dict:
    manifest = _manifest()
    uid, node = _model(name, parents)
    manifest["nodes"][uid] = node
    return manifest


def _compared(manifest: dict, first: str, second: str, **options) -> tuple[dict, dict]:
    result = lineage_mod.compose(manifest, compare=[first, second], **options)
    data = result.data()
    _validate({**data, "notes": result.notes})
    return {node["id"]: node["compare"] for node in data["nodes"]}, data


def test_two_metrics_share_staging_and_part_at_the_marts():
    manifest = _with_model("fct_billing", ["model.shop.stg_orders"])
    manifest["metrics"]["metric.shop.billed"] = {
        "unique_id": "metric.shop.billed",
        "resource_type": "metric",
        "name": "billed",
        "package_name": "shop",
        "original_file_path": "models/semantic/_semantic.yml",
        "fqn": ["shop", "semantic", "billed"],
        "depends_on": {"nodes": ["model.shop.fct_billing"]},
    }
    marks, data = _compared(manifest, "metric:revenue", "metric:billed")
    assert marks["model.shop.stg_orders"] == "both"
    assert marks["source.shop.raw.orders"] == "both"
    assert marks["model.shop.fct_orders"] == marks["metric.shop.revenue"] == "first"
    assert marks["model.shop.fct_billing"] == marks["metric.shop.billed"] == "second"
    # What only feeds them is in neither side's lineage.
    assert "metric.shop.revenue_growth" not in marks
    assert data["comparison"] == {
        "first": "metric:revenue",
        "second": "metric:billed",
        "walks": "ancestors",
        "both_count": 2,
        "first_count": len(marks) - 4,
        "second_count": 2,
    }
    graph = read_graph(manifest)
    assert {(e["from"], e["to"]) for e in data["edges"]} == {
        (parent, child)
        for parent, child, _ in graph.edges
        if parent in marks and child in marks
    }
    assert {n["id"] for n in data["nodes"] if n["selected"]} == {
        "metric.shop.revenue",
        "metric.shop.billed",
    }


def test_a_node_compared_with_itself_reads_both_throughout():
    marks, data = _compared(_manifest(), "fct_orders", "fct_orders")
    assert set(marks.values()) == {"both"}
    assert data["comparison"]["both_count"] == len(marks) > 1
    assert data["comparison"]["first_count"] == 0
    assert data["comparison"]["second_count"] == 0


def test_two_nodes_with_nothing_in_common_say_so_in_a_count():
    marks, data = _compared(_manifest(), "stg_orders", "orphan")
    assert "both" not in marks.values()
    assert data["comparison"]["both_count"] == 0
    assert data["comparison"]["first_count"] == 2
    assert data["comparison"]["second_count"] == 1


def test_feeds_compares_what_each_node_feeds():
    marks, data = _compared(_manifest(), "stg_orders", "stg_customers", feeds=True)
    assert marks["model.shop.fct_orders"] == "both"
    assert marks["metric.shop.revenue_growth"] == "both"
    assert marks["model.shop.stg_orders"] == "first"
    assert marks["model.shop.rpt_legacy"] == "second"
    assert not any(uid.startswith("source.") for uid in marks)
    assert data["comparison"]["walks"] == "descendants"


def test_a_side_with_several_nodes_is_the_lineage_of_all_of_them():
    marks, _ = _compared(_manifest(), "stg_*", "fx")
    assert {uid for uid, mark in marks.items() if mark == "first"} == {
        "model.shop.stg_orders",
        "model.shop.stg_customers",
        "source.shop.raw.orders",
        "source.shop.raw.customers",
    }


def test_compare_counts_are_taken_before_the_node_cap(monkeypatch):
    monkeypatch.setattr(lineage_mod, "NODE_CAP", 2)
    marks, data = _compared(_manifest(), "fct_orders", "stg_orders")
    comparison = data["comparison"]
    assert len(marks) == 2
    assert (
        comparison["both_count"]
        + comparison["first_count"]
        + comparison["second_count"]
        == len(marks) + data["elided_node_count"]
    )


@pytest.mark.parametrize(
    ("options", "named"),
    [
        ({"compare": ["fct_orders", "no_such_model"]}, "`no_such_model`"),
        ({"compare": ["fct_orders", "stg_orders typo"]}, "`typo`"),
        ({"compare": ["fct_orders", "stg_orders,tag:none"]}, "`tag:none`"),
        ({"compare": ["fct_orders", "stg_orders,fct_orders"]}, "stg_orders,fct_orders"),
        ({"compare": ["fct_orders"]}, "two selectors"),
        ({"compare": ["fct_orders", " "]}, "two selectors"),
        ({"compare": ["fct_orders", "state:modified"]}, "`state`"),
        ({"compare": ["a", "b"], "select": ["fct_orders"]}, "--select"),
        ({"compare": ["a", "b"], "upstream": True}, "--upstream"),
        ({"feeds": True}, "--compare"),
    ],
)
def test_a_comparison_it_cannot_make_is_refused_by_name(options, named):
    with pytest.raises(select_mod.LineageSelectorError) as refused:
        lineage_mod.compose(_manifest(), **options)
    assert named in str(refused.value)


def test_a_payload_without_compare_is_unchanged():
    data = lineage_mod.compose(_manifest(), select=["fct_orders"]).data()
    assert "comparison" not in data
    assert all("compare" not in node for node in data["nodes"])


def test_the_cli_and_the_engine_compare_alike(demo, capsys):
    pair = ["metric:revenue", "stg_orders"]
    payload = _lineage(demo, capsys, "--compare", *pair, "--values-free")
    assert payload["status"] == "ok"
    data = payload["data"]
    _validate(data)
    assert data["comparison"]["both_count"] > 0
    refused = _lineage(demo, capsys, "--compare", "metric:revenue", "nope")
    assert refused["status"] == "error"
    assert "`nope`" in json.dumps(refused)
