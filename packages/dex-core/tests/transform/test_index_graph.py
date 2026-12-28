"""Sources, seeds, snapshots, semantic models and metrics as index nodes (#1711).

The reference index's walks used to follow ``ref()`` only, so nothing reached a
source above a model or a metric below one. Each kind is now a node with its
kind and an id from :mod:`exmergo_dex_core.node_ids`, and each read dbt's
``depends_on.nodes`` states is an edge.
"""

from __future__ import annotations

from pathlib import Path

from exmergo_dex_core.dbt_project import load
from exmergo_dex_core.references import BUILT_KINDS, ReferenceIndex

PROJECT = 'name: shop\nversion: "1.0.0"\nprofile: shop\n'

SEMANTIC = """\
version: 2
semantic_models:
  - name: orders
    model: ref('fct_orders')
    defaults: {agg_time_dimension: ordered_at}
    entities:
      - {name: order, type: primary, expr: order_id}
      - {name: customer, type: foreign, expr: customer_id}
    dimensions:
      - {name: ordered_at, type: time, type_params: {time_granularity: day}}
    measures:
      - {name: order_total, agg: sum, expr: amount}
      - {name: order_count, agg: count, expr: order_id, create_metric: true}
metrics:
  - name: revenue
    label: Revenue
    type: simple
    type_params: {measure: order_total}
  - name: orders
    label: Orders
    type: simple
    type_params: {measure: {name: order_count}}
  - name: average_order_value
    label: AOV
    type: ratio
    type_params: {numerator: revenue, denominator: orders}
  - name: revenue_doubled
    label: Revenue x2
    type: derived
    type_params:
      expr: revenue * 2
      metrics: [{name: revenue}]
"""


def _write(root: Path, files: dict[str, str]) -> Path:
    for relative, text in files.items():
        path = root / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text, encoding="utf-8")
    return root


def _project(tmp_path: Path, **overrides: str | None) -> Path:
    files: dict[str, str | None] = {
        "dbt_project.yml": PROJECT,
        "models/stg_orders.sql": "select * from {{ source('raw', 'orders') }}\n",
        "models/fct_orders.sql": "select * from {{ ref('stg_orders') }}\n",
        "models/unread.sql": "select * from {{ ref('stg_orders') }}\n",
        "models/semantic.yml": SEMANTIC,
    }
    files.update(overrides)
    return _write(tmp_path / "shop", {k: v for k, v in files.items() if v is not None})


def _index(root: Path) -> ReferenceIndex:
    return ReferenceIndex(load(root))


def test_a_walk_up_reaches_the_source_a_model_reads(tmp_path: Path):
    index = _index(_project(tmp_path))

    assert "raw.orders" in index.above("fct_orders").nodes
    assert index.graph_kind("raw.orders") == "source"

    gone = _index(
        _project(
            tmp_path / "again",
            **{"models/stg_orders.sql": "select 1 as order_id\n"},
        )
    )
    assert "raw.orders" not in gone.above("fct_orders").nodes


def test_a_walk_down_reaches_the_semantic_model_and_its_metrics(tmp_path: Path):
    index = _index(_project(tmp_path))

    below = index.below("fct_orders").nodes
    assert {
        "semantic_model:orders",
        "metric:revenue",
        "metric:orders",
        "metric:order_count",
        "metric:average_order_value",
        "metric:revenue_doubled",
    } <= below
    # The semantic model, the metric and the model all named `orders` stay
    # apart: the kind is part of the id.
    assert index.graph_kind("semantic_model:orders") == "semantic_model"
    assert index.graph_kind("metric:orders") == "metric"

    assert index.below("unread").nodes == set()


def test_each_metric_edge_is_the_one_dbt_states(tmp_path: Path):
    index = _index(_project(tmp_path))

    edges = {(parent, child, kind) for parent, child, kind, _ in index.semantic_edges()}
    assert edges == {
        ("fct_orders", "semantic_model:orders", "semantic_model"),
        # A simple metric reads the semantic model that owns its measure.
        ("semantic_model:orders", "metric:revenue", "metric_input"),
        ("semantic_model:orders", "metric:orders", "metric_input"),
        # A measure with `create_metric: true` is a metric of its own.
        ("semantic_model:orders", "metric:order_count", "metric_input"),
        # Ratio and derived metrics read metrics.
        ("metric:revenue", "metric:average_order_value", "metric_input"),
        ("metric:orders", "metric:average_order_value", "metric_input"),
        ("metric:revenue", "metric:revenue_doubled", "metric_input"),
    }
    assert index.above("metric:average_order_value", depth=1).nodes == {
        "metric:revenue",
        "metric:orders",
    }


# The same layer in dbt's latest YAML spec (#1790): the semantic model and its
# simple metrics sit under the model, entities and dimensions on its columns,
# and the advanced metrics at the top level with no `type_params`.
LATEST_SEMANTIC = """\
version: 2
models:
  - name: fct_orders
    semantic_model:
      enabled: true
      name: orders
    agg_time_dimension: ordered_at
    columns:
      - name: order_id
        entity: {type: primary, name: order}
      - name: customer_id
        entity: {type: foreign, name: customer}
      - name: ordered_at
        granularity: day
        dimension: time
    metrics:
      - {name: revenue, label: Revenue, type: simple, agg: sum, expr: amount}
      - {name: orders, label: Orders, type: simple, agg: count, expr: order_id}
metrics:
  - name: average_order_value
    label: AOV
    type: ratio
    numerator: revenue
    denominator: orders
  - name: revenue_doubled
    label: Revenue x2
    type: derived
    expr: revenue * 2
    input_metrics: [{name: revenue}]
"""


def test_the_latest_yaml_spec_gives_the_same_metric_edges(tmp_path: Path):
    index = _index(_project(tmp_path, **{"models/semantic.yml": LATEST_SEMANTIC}))

    edges = {(parent, child, kind) for parent, child, kind, _ in index.semantic_edges()}
    assert edges == {
        ("fct_orders", "semantic_model:orders", "semantic_model"),
        # A simple metric aggregates the model it sits under.
        ("semantic_model:orders", "metric:revenue", "metric_input"),
        ("semantic_model:orders", "metric:orders", "metric_input"),
        ("metric:revenue", "metric:average_order_value", "metric_input"),
        ("metric:orders", "metric:average_order_value", "metric_input"),
        ("metric:revenue", "metric:revenue_doubled", "metric_input"),
    }
    assert "metric:revenue_doubled" in index.below("fct_orders").nodes


def test_latest_spec_definitions_point_at_the_lines_that_wrote_them(tmp_path: Path):
    index = _index(_project(tmp_path, **{"models/semantic.yml": LATEST_SEMANTIC}))

    def line(name: str, kind: str, form: str) -> int:
        (hit,) = [
            ref
            for ref in index.references_to(name, kind)[0]
            if ref.path == "models/semantic.yml" and ref.form == form
        ]
        return hit.line

    assert line("orders", "semantic_model", "definition") == 6
    # No `model:` is written, so the model it reads is the entry's own line.
    assert line("fct_orders", "model", "semantic_model_ref") == 6
    assert line("revenue", "metric", "definition") == 17
    assert line("orders", "metric", "definition") == 18
    assert line("average_order_value", "metric", "definition") == 20


def test_latest_spec_definitions_are_found_under_their_own_model(tmp_path: Path):
    # An input that names a nested metric before it, and a semantic model named
    # like its model, must not lend their lines to the definitions.
    semantic = """\
version: 2
metrics:
  - name: revenue_doubled
    type: derived
    expr: revenue * 2
    input_metrics: [revenue]
models:
  - name: fct_orders
    semantic_model:
      enabled: true
      name: fct_orders
    columns:
      - name: order_id
        entity: primary
    metrics:
      - {name: revenue, type: simple, agg: sum, expr: amount}
"""
    index = _index(_project(tmp_path, **{"models/semantic.yml": semantic}))

    def line(name: str, kind: str) -> int:
        (hit,) = [
            ref
            for ref in index.references_to(name, kind)[0]
            if ref.path == "models/semantic.yml" and ref.form == "definition"
        ]
        return hit.line

    assert line("fct_orders", "semantic_model") == 11
    assert line("revenue", "metric") == 16
    assert line("revenue_doubled", "metric") == 3


def test_latest_spec_lines_stay_inside_their_own_model(tmp_path: Path):
    # A test that writes ref('fct_orders') elsewhere in the file must not hide
    # the nested entry, and each model's column is found under that model.
    semantic = """\
version: 2
models:
  - name: stg_orders
    columns:
      - name: order_id
        tests:
          - relationships: {to: ref('fct_orders'), field: order_id}
    semantic_model:
      enabled: true
  - name: fct_orders
    semantic_model:
      enabled: true
      name: fct_orders
    columns:
      - name: order_id
        entity: primary
"""
    index = _index(_project(tmp_path, **{"models/semantic.yml": semantic}))

    def lines_of(name: str, kind: str, form: str) -> list[int]:
        return sorted(
            ref.line
            for ref in index.references_to(name, kind)[0]
            if ref.path == "models/semantic.yml" and ref.form == form
        )

    assert lines_of("fct_orders", "semantic_model", "definition") == [13]
    assert lines_of("fct_orders", "model", "semantic_model_ref") == [13]
    # stg_orders has no entity; fct_orders' entity reads its own order_id.
    assert lines_of("order_id", "column", "semantic_expr") == [15]


def test_latest_spec_lines_hold_for_keys_written_before_the_name(tmp_path: Path):
    # The second model writes its columns and semantic_model above its name;
    # its entity's column must still be its own, not the first model's.
    semantic = """\
version: 2
models:
  - name: stg_orders
    columns:
      - name: order_id
  - columns:
      - name: order_id
        entity: primary
    semantic_model:
      enabled: true
    name: fct_orders
"""
    index = _index(_project(tmp_path, **{"models/semantic.yml": semantic}))

    lines = sorted(
        ref.line
        for ref in index.references_to("order_id", "column")[0]
        if ref.path == "models/semantic.yml" and ref.form == "semantic_expr"
    )
    assert lines == [7]


def test_latest_spec_elements_are_found_at_the_entry_that_writes_them(tmp_path: Path):
    # `agg_time_dimension` names the column before it is declared, and a column
    # shares its name with the expression of a metric further down.
    semantic = """\
version: 2
models:
  - name: fct_orders
    semantic_model:
      enabled: true
    agg_time_dimension: ordered_at
    columns:
      - name: amount
      - name: ordered_at
        granularity: day
        dimension: time
    derived_semantics:
      dimensions:
        - name: ordered_on
          type: time
          expr: ordered_at
    metrics:
      - name: revenue
        type: simple
        agg: sum
        expr: amount
"""
    index = _index(_project(tmp_path, **{"models/semantic.yml": semantic}))

    def lines_of(name: str, kind: str, form: str) -> list[int]:
        return sorted(
            ref.line
            for ref in index.references_to(name, kind)[0]
            if ref.path == "models/semantic.yml" and ref.form == form
        )

    assert lines_of("ordered_at", "dimension", "semantic_definition") == [9]
    assert lines_of("ordered_at", "column", "semantic_expr") == [9, 16]
    assert lines_of("ordered_on", "dimension", "semantic_definition") == [14]
    assert lines_of("revenue", "measure", "semantic_definition") == [18]
    assert lines_of("amount", "column", "semantic_expr") == [21]


def test_every_node_carries_its_kind(tmp_path: Path):
    root = _project(
        tmp_path,
        **{
            "seeds/country_codes.csv": "code\nit\n",
            "snapshots/orders_snapshot.sql": (
                "{% snapshot orders_snapshot %}\n"
                "{{ config(unique_key='id', strategy='check', check_cols='all') }}\n"
                "select * from {{ source('raw', 'orders') }}\n{% endsnapshot %}\n"
            ),
        },
    )
    index = _index(root)

    assert {
        node: index.graph_kind(node)
        for node in (
            "raw.orders",
            "stg_orders",
            "country_codes",
            "orders_snapshot",
            "semantic_model:orders",
            "metric:revenue",
        )
    } == {
        "raw.orders": "source",
        "stg_orders": "model",
        "country_codes": "seed",
        "orders_snapshot": "snapshot",
        "semantic_model:orders": "semantic_model",
        "metric:revenue": "metric",
    }
    assert "raw.orders" in index.above("orders_snapshot", depth=1).nodes


def test_the_built_kinds_answer_as_the_ref_graph_did(tmp_path: Path):
    index = _index(_project(tmp_path))

    assert index.above("fct_orders", kinds=BUILT_KINDS).nodes == {"stg_orders"}
    assert index.below("stg_orders", kinds=BUILT_KINDS).nodes == {
        "fct_orders",
        "unread",
    }
    assert index.below("fct_orders", kinds=("metric",)).nodes == {
        "metric:revenue",
        "metric:orders",
        "metric:order_count",
        "metric:average_order_value",
        "metric:revenue_doubled",
    }


def test_a_source_read_outside_a_node_is_no_edge(tmp_path: Path):
    """A ``source()`` in a macro, a test or an analysis reads nothing for a
    node of the graph."""

    index = _index(
        _project(
            tmp_path,
            **{
                "macros/raw.sql": (
                    "{% macro raw_orders() %}{{ source('raw', 'orders') }}"
                    "{% endmacro %}\n"
                ),
                "tests/assert_raw.sql": (
                    "select * from {{ source('raw', 'orders') }} where false\n"
                ),
            },
        )
    )

    assert index.below("raw.orders").nodes == {
        "stg_orders",
        "fct_orders",
        "unread",
        "semantic_model:orders",
        "metric:revenue",
        "metric:orders",
        "metric:order_count",
        "metric:average_order_value",
        "metric:revenue_doubled",
    }


def test_a_semantic_model_on_a_version_lands_on_that_version(tmp_path: Path):
    root = _project(
        tmp_path,
        **{
            "models/dim_customers_v1.sql": "select 1 as customer_id\n",
            "models/dim_customers_v2.sql": "select 1 as customer_id\n",
            "models/schema.yml": (
                "version: 2\nmodels:\n  - name: dim_customers\n"
                "    latest_version: 2\n    versions:\n      - v: 1\n      - v: 2\n"
            ),
            "models/customers.yml": (
                "version: 2\nsemantic_models:\n  - name: customers\n"
                "    model: ref('dim_customers')\n"
                "    entities: [{name: customer, type: primary, expr: customer_id}]\n"
                "  - name: legacy_customers\n"
                "    model: ref('dim_customers', v=1)\n"
                "    entities: [{name: legacy, type: primary, expr: customer_id}]\n"
            ),
        },
    )
    index = _index(root)

    edges = {(parent, child) for parent, child, _, _ in index.semantic_edges()}
    assert ("dim_customers.v2", "semantic_model:customers") in edges
    assert ("dim_customers.v1", "semantic_model:legacy_customers") in edges
    assert "semantic_model:customers" in index.below("dim_customers_v2").nodes
    assert (
        "semantic_model:customers"
        not in index.below("dim_customers_v2", kinds=BUILT_KINDS).nodes
    )


def test_an_input_nothing_declares_is_unresolved_not_guessed(tmp_path: Path):
    broken = SEMANTIC + (
        "  - name: ghost_total\n    label: Ghost\n    type: simple\n"
        "    type_params: {measure: ghost_measure}\n"
        "  - name: ghost_ratio\n    label: Ghost ratio\n    type: ratio\n"
        "    type_params: {numerator: revenue, denominator: ghost_metric}\n"
    )
    index = _index(_project(tmp_path, **{"models/semantic.yml": broken}))

    assert index.above("metric:ghost_total", depth=1).nodes == set()
    assert index.above("metric:ghost_ratio", depth=1).nodes == {"metric:revenue"}
    assert [
        (metric, kind, name)
        for metric, kind, name, _ in index.undeclared_metric_inputs()
    ] == [
        ("metric:ghost_total", "measure", "ghost_measure"),
        ("metric:ghost_ratio", "metric", "ghost_metric"),
    ]
    # A name nothing declares is a finding, not an unread reference: a plan's
    # grounding reports it as missing and stays complete.
    assert index.indeterminate_for("measure") == []
    assert index.indeterminate_for("metric") == []


def test_a_metric_type_dex_does_not_read_is_unresolved(tmp_path: Path):
    odd = SEMANTIC + (
        "  - name: future_metric\n    label: Future\n    type: something_new\n"
        "    type_params: {}\n"
    )
    index = _index(_project(tmp_path, **{"models/semantic.yml": odd}))

    assert index.above("metric:future_metric", depth=1).nodes == set()
    assert [
        (reference.owner, reference.note)
        for reference in index.indeterminate_for("metric")
    ] == [
        (
            "metric:future_metric",
            "dex reads no input of metric 'future_metric' (type 'something_new')",
        )
    ]


def test_a_disabled_semantic_model_is_no_node(tmp_path: Path):
    disabled = SEMANTIC.replace(
        "  - name: orders\n    model: ref('fct_orders')\n",
        "  - name: orders\n    model: ref('fct_orders')\n"
        "    config: {enabled: false}\n",
        1,
    )
    index = _index(_project(tmp_path, **{"models/semantic.yml": disabled}))

    assert index.graph_kind("semantic_model:orders") is None
    assert "semantic_model:orders" not in index.below("fct_orders").nodes


def test_a_semantic_model_is_a_kind_references_reports(tmp_path: Path):
    index = _index(_project(tmp_path))

    assert index.kinds_of("orders") == ["semantic_model", "metric"]
    hits, _ = index.references_to("orders", "semantic_model")
    assert [(hit.path, hit.form) for hit in hits] == [
        ("models/semantic.yml", "definition")
    ]


def test_a_name_shared_across_entries_is_placed_on_its_own_line(tmp_path: Path):
    """A semantic model and a metric both called ``orders`` in one file are
    each reported where they are written."""

    index = _index(_project(tmp_path))

    model = index.references_to("orders", "semantic_model")[0]
    metric = [
        hit
        for hit in index.references_to("orders", "metric")[0]
        if hit.form == "definition"
    ]
    text = (tmp_path / "shop/models/semantic.yml").read_text().splitlines()
    assert [hit.line for hit in model] == [3]
    assert text[metric[0].line - 1] == "  - name: orders"
    assert metric[0].line > 3


def test_a_metric_input_is_placed_under_its_own_metric(tmp_path: Path):
    index = _index(_project(tmp_path))
    text = (tmp_path / "shop/models/semantic.yml").read_text().splitlines()

    inputs = [
        hit
        for hit in index.references_to("orders", "metric")[0]
        if hit.form == "metric_input_metric"
    ]
    assert [text[hit.line - 1].strip() for hit in inputs] == [
        "type_params: {numerator: revenue, denominator: orders}"
    ]


def test_an_entry_is_placed_whatever_order_its_sections_are_in(tmp_path: Path):
    """`metrics:` written before `semantic_models:` still places each `orders`
    on its own entry's line."""

    swapped = (
        "version: 2\n"
        "metrics:\n"
        "  - name: orders\n    label: Orders\n    type: simple\n"
        "    type_params: {measure: order_count}\n"
        "semantic_models:\n"
        "  - name: orders\n    model: ref('fct_orders')\n"
        "    measures:\n      - {name: order_count, agg: count, expr: order_id}\n"
    )
    index = _index(_project(tmp_path, **{"models/semantic.yml": swapped}))

    model = index.references_to("orders", "semantic_model")[0]
    metric = [
        hit
        for hit in index.references_to("orders", "metric")[0]
        if hit.form == "definition"
    ]
    assert [hit.line for hit in model] == [8]
    assert [hit.line for hit in metric] == [3]
    measures = index.references_to("order_count", "measure")[0]
    assert {(hit.form, hit.line) for hit in measures} == {
        ("metric_input_measure", 6),
        ("semantic_definition", 11),
    }


def test_a_narrow_kind_filter_reads_a_yaml_snapshot_as_a_snapshot(tmp_path: Path):
    root = _project(
        tmp_path,
        **{
            "snapshots/snapshots.yml": (
                "snapshots:\n  - name: orders_history\n"
                "    relation: ref('stg_orders')\n"
                "    config: {unique_key: id, strategy: check, check_cols: all}\n"
            )
        },
    )
    index = _index(root)

    assert index.graph_kind("orders_history") == "snapshot"
    assert "orders_history" in index.below("stg_orders", kinds=BUILT_KINDS).nodes
    assert "orders_history" not in index.below("stg_orders", kinds=("model",)).nodes
    assert "orders_history" in index.below("stg_orders", kinds=("snapshot",)).nodes


def test_a_member_named_like_its_semantic_model_sits_on_its_own_line(
    tmp_path: Path,
):
    semantic = (
        "version: 2\n"
        "semantic_models:\n"
        "  - name: orders\n"
        "    model: ref('fct_orders')\n"
        "    entities:\n"
        "      - name: orders\n"
        "        type: primary\n"
        "        expr: order_id\n"
    )
    index = _index(_project(tmp_path, **{"models/semantic.yml": semantic}))

    assert [hit.line for hit in index.references_to("orders", "semantic_model")[0]] == [
        3
    ]
    assert [hit.line for hit in index.references_to("orders", "entity")[0]] == [6]


def test_an_entry_named_through_a_merge_key_keeps_its_place(tmp_path: Path):
    semantic = (
        "version: 2\n"
        "x-base: &base\n"
        "  name: revenue\n"
        "  label: Revenue\n"
        "  type: simple\n"
        "metrics:\n"
        "  - <<: *base\n"
        "    type_params: {measure: order_total}\n"
        "  - name: orders\n"
        "    label: Orders\n"
        "    type: simple\n"
        "    type_params: {measure: order_count}\n"
        "semantic_models:\n"
        "  - name: orders\n"
        "    model: ref('fct_orders')\n"
        "    measures:\n"
        "      - {name: order_total, agg: sum, expr: amount}\n"
        "      - {name: order_count, agg: count, expr: order_id}\n"
    )
    index = _index(_project(tmp_path, **{"models/semantic.yml": semantic}))

    definitions = {
        hit.name: hit.line
        for name in ("revenue", "orders")
        for hit in index.references_to(name, "metric")[0]
        if hit.form == "definition"
    }
    assert definitions == {"revenue": 7, "orders": 9}
    assert "metric:revenue" in index.below("fct_orders").nodes
