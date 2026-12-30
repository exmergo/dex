"""One node id and its translations (#1710).

The id inside a project is the model label: ``<name>`` for an unversioned
model, ``<name>.v<N>`` for a version. A versioned model's bare name is never a
node; it resolves to the latest version for an edge and to every version for a
selection. Between projects the join is the warehouse relation. Nothing is
guessed: a name that names nothing comes back empty, with a reason.
"""

from __future__ import annotations

import pytest

from exmergo_dex_core import node_ids as ni
from exmergo_dex_core.project_definitions import ProjectDefinitions

V1 = "model.shop.dim_customers.v1"
V2 = "model.shop.dim_customers.v2"
ORDERS = "model.shop.fct_orders"


def _model(name: str, *, relation: str | None, path: str, **extra) -> dict:
    return {
        "resource_type": "model",
        "name": name,
        "relation_name": relation,
        "original_file_path": path,
        "config": {"enabled": True, **extra.pop("config", {})},
        **extra,
    }


def _manifest(*, latest: object = 2, versioned: bool = True) -> dict:
    """``dim_customers`` in two versions (v1 built from a ``defined_in`` file),
    an unversioned ``fct_orders``, an ephemeral, a disabled model, a test and a
    source, spelled the way dbt writes a manifest."""

    if versioned:
        customers = {
            V1: _model(
                "dim_customers",
                relation='"dev"."main"."dim_customers"',
                path="models/dim_customers.sql",
                version=1,
                latest_version=latest,
            ),
            V2: _model(
                "dim_customers",
                relation='"dev"."main"."dim_customers_v2"',
                path="models/dim_customers_v2.sql",
                version=2,
                latest_version=latest,
            ),
        }
    else:
        customers = {
            "model.shop.dim_customers": _model(
                "dim_customers",
                relation='"dev"."main"."dim_customers"',
                path="models/dim_customers.sql",
            )
        }
    return {
        "metadata": {"project_name": "shop"},
        "nodes": {
            **customers,
            ORDERS: _model(
                "fct_orders",
                relation='"dev"."main"."fct_orders"',
                path="models/marts/fct_orders.sql",
            ),
            "model.shop.int_lines": _model(
                "int_lines",
                relation=None,
                path="models/int_lines.sql",
                config={"materialized": "ephemeral"},
            ),
            "model.shop.old": _model(
                "old",
                relation='"dev"."main"."old"',
                path="models/old.sql",
                config={"enabled": False},
            ),
            "test.shop.unique_fct_orders_id.3249b83c15": {
                "resource_type": "test",
                "name": "unique_fct_orders_id",
            },
        },
        "sources": {
            "source.shop.raw.customers": {
                "resource_type": "source",
                "source_name": "raw",
                "name": "customers",
                "relation_name": '"dev"."raw"."customers"',
            }
        },
    }


# --- the issue's acceptance -------------------------------------------------------


def test_each_version_is_a_node_and_the_bare_name_is_not():
    ids = ni.NodeIds.from_manifest(_manifest())
    assert ids.nodes() == [
        "dim_customers.v1",
        "dim_customers.v2",
        "fct_orders",
        "int_lines",
    ]
    assert not ids.is_node("dim_customers")
    bare = ids.label("dim_customers")
    assert bare.labels == () and bare.reason == "bare_name"


def test_an_unversioned_model_is_its_own_name():
    ids = ni.NodeIds.from_manifest(_manifest(versioned=False))
    assert ids.is_node("dim_customers")
    assert ids.label("dim_customers").label == "dim_customers"
    assert ids.for_edge("dim_customers").label == "dim_customers"
    assert ids.for_selection("dim_customers").labels == ("dim_customers",)


@pytest.mark.parametrize(
    "form",
    [
        V2,
        "dim_customers_v2",
        '"dev"."main"."dim_customers_v2"',
        "DEV.MAIN.dim_customers_v2",
    ],
)
def test_the_unique_id_the_stem_and_the_relation_all_name_the_version(form):
    ids = ni.NodeIds.from_manifest(_manifest())
    assert ids.resolve(form).label == "dim_customers.v2"


def test_a_version_translates_back_to_each_form():
    ids = ni.NodeIds.from_manifest(_manifest())
    assert ids.to_unique_id("dim_customers.v2") == V2
    assert ids.to_stem("dim_customers.v2") == "dim_customers_v2"
    assert ids.to_relation("dim_customers.v2") == "dev.main.dim_customers_v2"
    # And each translation lands where it started.
    assert ids.from_unique_id(V2).label == "dim_customers.v2"
    assert ids.from_stem("dim_customers_v2").label == "dim_customers.v2"
    assert ids.from_relation("dev.main.dim_customers_v2").label == "dim_customers.v2"


def test_a_version_built_from_a_defined_in_file_takes_that_stem():
    ids = ni.NodeIds.from_manifest(_manifest())
    assert ids.to_stem("dim_customers.v1") == "dim_customers"
    assert ids.from_stem("dim_customers").label == "dim_customers.v1"
    assert ids.from_stem("models/dim_customers.sql").label == "dim_customers.v1"


@pytest.mark.parametrize("lookup", ["label", "for_edge", "for_selection", "resolve"])
def test_an_unknown_version_translates_to_nothing_and_says_so(lookup):
    ids = ni.NodeIds.from_manifest(_manifest())
    found = getattr(ids, lookup)("dim_customers.v9")
    assert not found
    assert found.label is None
    assert found.reason == "unknown_version"
    assert "dim_customers.v1, dim_customers.v2" in (found.detail or "")
    assert ids.to_unique_id("dim_customers.v9") is None
    assert ids.to_relation("dim_customers.v9") is None


# --- edges and selections ---------------------------------------------------------


def test_a_bare_name_is_the_latest_for_an_edge_and_every_version_for_a_selection():
    ids = ni.NodeIds.from_manifest(_manifest())
    assert ids.for_edge("dim_customers").labels == ("dim_customers.v2",)
    assert ids.for_selection("dim_customers").labels == (
        "dim_customers.v1",
        "dim_customers.v2",
    )
    assert ids.for_selection("DIM_CUSTOMERS.V1").labels == ("dim_customers.v1",)
    # A version's file stem selects the version it builds.
    assert ids.for_selection("dim_customers_v2").labels == ("dim_customers.v2",)


def test_the_latest_version_is_the_one_the_manifest_states_not_the_highest():
    ids = ni.NodeIds.from_manifest(_manifest(latest=1))
    assert ids.for_edge("dim_customers").label == "dim_customers.v1"


def test_with_no_latest_version_stated_an_edge_reads_the_greatest_as_dbt_does():
    ids = ni.NodeIds.from_manifest(_manifest(latest=None))
    assert ids.for_edge("dim_customers").label == "dim_customers.v2"


# --- what is not a node -----------------------------------------------------------


def test_an_ephemeral_model_is_a_node_with_no_relation():
    ids = ni.NodeIds.from_manifest(_manifest())
    assert ids.is_node("int_lines")
    assert ids.to_relation("int_lines") is None


def test_a_disabled_model_a_test_and_a_source_are_not_model_nodes():
    ids = ni.NodeIds.from_manifest(_manifest())
    assert not ids.is_node("old")
    assert ids.label("old").reason == "unknown_model"
    assert ids.from_unique_id("test.shop.unique_fct_orders_id.3249b83c15").reason == (
        "not_a_model"
    )
    assert ids.from_relation("dev.raw.customers").reason == "unknown_model"


def test_a_relation_two_models_share_is_ambiguous_not_guessed():
    manifest = _manifest()
    manifest["nodes"]["model.shop.dup"] = _model(
        "dup", relation='"dev"."main"."FCT_ORDERS"', path="models/dup.sql"
    )
    found = ni.NodeIds.from_manifest(manifest).from_relation("dev.main.fct_orders")
    assert found.labels == () and found.reason == "ambiguous_relation"


# --- spelling ---------------------------------------------------------------------


@pytest.mark.parametrize(
    ("text", "versioned", "expected"),
    [
        ("dim_teams.v2", None, ("dim_teams", "2")),
        ("dim_teams.v1.5", None, ("dim_teams", "1.5")),
        ("raw.vendors", None, ("raw.vendors", None)),
        ("raw.vendors", ["dim_teams"], ("raw.vendors", None)),
        ("dim_teams.vbeta", None, ("dim_teams.vbeta", None)),
        ("dim_teams.vbeta", ["DIM_TEAMS"], ("dim_teams", "beta")),
        ("fct_orders", None, ("fct_orders", None)),
    ],
)
def test_a_label_is_split_only_where_it_names_a_version(text, versioned, expected):
    assert ni.parse_label(text, versioned) == expected


def test_labels_and_unique_ids_are_spelled_in_one_place():
    assert ni.label_of("dim_teams", 2) == "dim_teams.v2"
    assert ni.label_of("dim_teams", None) == "dim_teams"
    assert ni.model_name("dim_teams.vbeta") == "dim_teams"
    assert ni.unique_id_of("shop", "dim_teams.v2") == "model.shop.dim_teams.v2"
    assert ni.manifest_node_label("model.shop.dim_teams.v1.5") == "dim_teams.v1.5"


# --- the other sources ------------------------------------------------------------

TEAMS_YML = """\
version: 2
models:
  - name: dim_teams
    latest_version: 1
    versions:
      - v: 1
        defined_in: dim_teams
      - v: 2
"""


def _files() -> dict[str, str]:
    return {
        "models/dim_teams.sql": "select 1 as team_id\n",
        "models/dim_teams_v2.sql": "select 1 as team_id\n",
        "models/fct_games.sql": "select 1 as game_id\n",
        "models/schema.yml": TEAMS_YML,
    }


def test_the_files_alone_name_the_same_nodes_as_dbt_would():
    ids = ni.NodeIds.from_files(_files(), ["models"], package="league")
    assert ids.nodes() == ["dim_teams.v1", "dim_teams.v2", "fct_games"]
    assert ids.for_edge("dim_teams").label == "dim_teams.v1"
    assert ids.from_stem("dim_teams").label == "dim_teams.v1"
    assert ids.to_stem("dim_teams.v2") == "dim_teams_v2"
    assert ids.to_unique_id("dim_teams.v2") == "model.league.dim_teams.v2"
    assert ids.to_relation("dim_teams.v2") is None


def test_the_files_and_the_manifest_agree_and_merge():
    manifest = _manifest()
    files = {
        "models/dim_customers.sql": "select 1\n",
        "models/dim_customers_v2.sql": "select 1\n",
        "models/marts/fct_orders.sql": "select 1\n",
        "models/int_lines.sql": "select 1\n",
        "models/schema.yml": (
            "version: 2\nmodels:\n  - name: dim_customers\n    latest_version: 2\n"
            "    versions:\n      - v: 1\n        defined_in: dim_customers\n"
            "      - v: 2\n"
        ),
    }
    from_files = ni.NodeIds.from_files(files, ["models"], package="shop")
    from_manifest = ni.NodeIds.from_manifest(manifest)
    assert from_files.nodes() == from_manifest.nodes()
    for label in from_files.nodes():
        assert from_files.to_unique_id(label) == from_manifest.to_unique_id(label)
        assert from_files.to_stem(label) == from_manifest.to_stem(label)
    merged = from_files.merge(from_manifest)
    assert merged.to_relation("dim_customers.v2") == "dev.main.dim_customers_v2"
    assert merged.for_edge("dim_customers").label == "dim_customers.v2"


def test_a_formats_definitions_place_each_node():
    definitions = ProjectDefinitions(
        model_relations={
            "dim_customers.v1": "dev.main.dim_customers",
            "dim_customers.v2": "dev.main.dim_customers_v2",
            "fct_orders": "dev.main.fct_orders",
        },
        version_defaults={"dim_customers": "dim_customers.v2"},
    )
    ids = ni.NodeIds.from_definitions(definitions)
    assert ids.for_edge("dim_customers").label == "dim_customers.v2"
    assert ids.for_selection("dim_customers").labels == (
        "dim_customers.v1",
        "dim_customers.v2",
    )
    assert ids.from_relation("DEV.MAIN.FCT_ORDERS").label == "fct_orders"


# --- review fixes -----------------------------------------------------------------


def test_a_stated_latest_version_that_is_not_a_node_is_not_replaced_by_a_guess():
    manifest = _manifest()
    manifest["nodes"][V2]["config"]["enabled"] = False
    ids = ni.NodeIds.from_manifest(manifest)
    found = ids.for_edge("dim_customers")
    assert found.label is None and found.reason == "unknown_version"
    assert "latest_version" in (found.detail or "")


def test_a_unique_id_from_another_package_is_not_this_project_s_node():
    ids = ni.NodeIds.from_manifest(_manifest())
    found = ids.from_unique_id("model.other.fct_orders")
    assert found.labels == () and found.reason == "unknown_model"
    # A source that holds no unique ids still reads the label off one.
    files = ni.NodeIds.from_files(_files(), ["models"])
    assert files.from_unique_id("model.league.fct_games").label == "fct_games"


def test_a_relation_a_merge_loses_does_not_name_the_node():
    first, second = ni.NodeIds(), ni.NodeIds()
    first.add("a", relation="dev.main.old")
    second.add("a", relation="dev.main.new")
    second.add("b", relation="dev.main.new")
    merged = first.merge(second)
    assert merged.to_relation("a") == "dev.main.old"
    assert merged.from_relation("dev.main.new").label == "b"


def test_a_dotted_stem_is_looked_up_whole_and_a_file_name_loses_only_its_suffix():
    ids = ni.NodeIds()
    ids.add("dim_teams", "1.5", stem="dim_teams_v1.5")
    assert ids.to_stem("dim_teams.v1.5") == "dim_teams_v1.5"
    assert ids.from_stem("dim_teams_v1.5").label == "dim_teams.v1.5"
    assert ids.from_stem("models/dim_teams_v1.5.sql").label == "dim_teams.v1.5"
    assert ids.from_stem("models/DIM_TEAMS_V1.5.SQL").label == "dim_teams.v1.5"
    assert ids.for_selection("dim_teams_v1.5").labels == ("dim_teams.v1.5",)


def test_an_unqualified_relation_resolves_too():
    definitions = ProjectDefinitions(model_relations={"orders_model": "orders_table"})
    ids = ni.NodeIds.from_definitions(definitions)
    assert ids.resolve("orders_table").label == "orders_model"


# --- semantic models and metrics (#1711) -----------------------------------------


def test_a_semantic_node_id_round_trips_through_its_unique_id():
    from exmergo_dex_core.node_ids import (
        parse_semantic_id,
        semantic_id,
        semantic_id_from_unique_id,
        semantic_unique_id,
    )

    assert semantic_id("metric", "revenue") == "metric:revenue"
    assert semantic_id("semantic_model", "orders") == "semantic_model:orders"
    assert parse_semantic_id("metric:revenue") == ("metric", "revenue")
    assert semantic_id_from_unique_id("metric.shop.revenue") == "metric:revenue"
    assert (
        semantic_id_from_unique_id("semantic_model.shop.orders")
        == "semantic_model:orders"
    )
    assert semantic_unique_id("shop", "metric:revenue") == "metric.shop.revenue"


def test_no_model_label_or_source_reads_as_a_semantic_id():
    import pytest

    from exmergo_dex_core.node_ids import (
        parse_semantic_id,
        semantic_id,
        semantic_id_from_unique_id,
    )

    for text in ("orders", "dim_customers.v2", "raw.orders", "metric:", "model:x"):
        assert parse_semantic_id(text) is None
    assert semantic_id_from_unique_id("model.shop.orders") is None
    with pytest.raises(ValueError, match="model"):
        semantic_id("model", "orders")
