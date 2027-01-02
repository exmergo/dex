"""The reference index compared with the graph that runs (#1714).

The static index answers for a plan not yet applied; the manifest answers for
what runs; a plan that depends on both runs this check. It names every endpoint
with the node id of #1710 and reports each edge found on one side only.
"""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

from exmergo_dex_core import graph_check as gc
from exmergo_dex_core.cli import main
from exmergo_dex_core.dbt_project import load
from exmergo_dex_core.node_ids import NodeIds
from exmergo_dex_core.references import ReferenceIndex

SCHEMA_YML = """\
version: 2
sources:
  - name: raw
    tables:
      - name: orders
      - name: customers
models:
  - name: dim_customers
    latest_version: 2
    versions:
      - v: 1
        defined_in: dim_customers
      - v: 2
"""

FILES = {
    "dbt_project.yml": (
        'name: shop\nversion: "1.0.0"\nprofile: shop\n'
        "model-paths: [models]\nseed-paths: [seeds]\nsnapshot-paths: [snapshots]\n"
    ),
    "models/schema.yml": SCHEMA_YML,
    "models/stg_orders.sql": "select * from {{ source('raw', 'orders') }}\n",
    "models/dim_customers.sql": "select * from {{ source('raw', 'customers') }}\n",
    "models/dim_customers_v2.sql": (
        "select c.*, k.name as country\n"
        "from {{ source('raw', 'customers') }} c\n"
        "left join {{ ref('country_codes') }} k on true\n"
    ),
    "models/fct_orders.sql": (
        "select o.*\nfrom {{ ref('stg_orders') }} o\n"
        "join {{ ref('dim_customers') }} c on true\n"
    ),
    "models/legacy_report.sql": "select * from {{ ref('dim_customers', v=1) }}\n",
    "seeds/country_codes.csv": "code,name\nit,Italy\n",
    "snapshots/orders.sql": (
        "{% snapshot orders_snapshot %}\n"
        "{{ config(unique_key='id', strategy='check', check_cols='all', "
        "target_schema='snapshots') }}\n"
        "select * from {{ ref('stg_orders') }}\n{% endsnapshot %}\n"
    ),
    "tests/assert_orders.sql": "select * from {{ ref('fct_orders') }} where false\n",
}

#: Every edge dbt writes for FILES, by node id.
EXPECTED = {
    ("raw.orders", "stg_orders"),
    ("raw.customers", "dim_customers.v1"),
    ("raw.customers", "dim_customers.v2"),
    ("country_codes", "dim_customers.v2"),
    ("stg_orders", "fct_orders"),
    ("dim_customers.v2", "fct_orders"),
    ("dim_customers.v1", "legacy_report"),
    ("stg_orders", "orders_snapshot"),
}


def _project(root: Path, files: dict[str, str] = FILES) -> Path:
    for path, content in files.items():
        target = root / path
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(content, encoding="utf-8")
    return root


def _ids(root: Path) -> NodeIds:
    view = load(root)
    files = {path: source.content for path, source in view.files.items()}
    return NodeIds.from_files(files, view.model_paths, package=view.project_name)


def _index_side(root: Path) -> gc.GraphSide:
    return gc.from_index(ReferenceIndex(load(root)))


def _edges(side: gc.GraphSide) -> set[tuple[str, str]]:
    return {(parent, child) for parent, child, _kind in side.edges}


def _graph(edges: set[tuple[str, str]], *, sources=("raw.orders", "raw.customers")):
    """A graph file holding ``edges``, every child a model unless named below."""

    kinds = {"country_codes": "seed", "orders_snapshot": "snapshot"}
    kinds.update(dict.fromkeys(sources, "source"))
    parents: dict[str, list[str]] = {}
    for parent, child in edges:
        parents.setdefault(child, []).append(parent)
        parents.setdefault(parent, [])
    return gc.loads(
        gc.dumps(
            [
                gc.GraphNode(node, kinds.get(node, "model"), tuple(deps))
                for node, deps in parents.items()
            ],
            writer="test",
            generated_at="2026-12-06T00:00:00Z",
            project="shop",
        )
    )


# --- the index's graph ----------------------------------------------------------


def test_the_index_names_each_version_and_never_the_bare_name(tmp_path: Path):
    side = _index_side(_project(tmp_path))
    assert _edges(side) == EXPECTED
    built = {entry[0] for entry in side.nodes.values() if entry[2] == "project"}
    assert "dim_customers" not in built
    assert {"dim_customers.v1", "dim_customers.v2", "orders_snapshot"} <= built


def test_a_graph_file_holding_the_same_edges_reports_nothing(tmp_path: Path):
    root = _project(tmp_path)
    ids = _ids(root)
    found = gc.check(_index_side(root), gc.from_graph_file(_graph(EXPECTED), ids), ids)
    assert found.agrees, found
    assert found.counts()["shared"] == len(EXPECTED)


def test_a_graph_file_missing_one_edge_names_that_edge(tmp_path: Path):
    root = _project(tmp_path)
    ids = _ids(root)
    missing = ("dim_customers.v2", "fct_orders")
    found = gc.check(
        _index_side(root), gc.from_graph_file(_graph(EXPECTED - {missing}), ids), ids
    )
    assert not found.agrees
    assert found.only_in_index == [
        {"parent": "dim_customers.v2", "child": "fct_orders", "kind": "ref"}
    ]
    assert found.only_in_graph == []
    result = gc.result_of(found, {"kind": "graph_file"})
    assert result.status == "disagree"
    assert result.disagreements[0]["code"] == "only_in_index"


def test_an_edge_planted_to_the_bare_base_name_is_reported(tmp_path: Path):
    root = _project(tmp_path)
    ids = _ids(root)
    index = _index_side(root)
    index.add_edge("dim_customers", "fct_orders")
    found = gc.check(index, gc.from_graph_file(_graph(EXPECTED), ids), ids)
    assert not found.agrees
    assert found.unresolved == [
        {
            "side": "index",
            "parent": "dim_customers",
            "child": "fct_orders",
            "endpoint": "parent",
            "reason_code": "bare_name",
        }
    ]
    assert found.only_in_index == found.only_in_graph == []


def test_a_graph_file_naming_the_bare_base_name_is_reported_on_its_side(
    tmp_path: Path,
):
    root = _project(tmp_path)
    ids = _ids(root)
    planted = (EXPECTED - {("dim_customers.v2", "fct_orders")}) | {
        ("dim_customers", "fct_orders")
    }
    found = gc.check(_index_side(root), gc.from_graph_file(_graph(planted), ids), ids)
    reasons = {(row["side"], row["reason_code"]) for row in found.unresolved}
    assert ("graph_file", "bare_name") in reasons
    assert found.only_in_index == [
        {
            "parent": "dim_customers.v2",
            "child": "fct_orders",
            "kind": "ref",
            "reason": "child_unresolved_in_graph",
        }
    ]


def test_graph_file_ids_translate_through_node_ids(tmp_path: Path):
    """Unique ids and file stems are read as the node they name."""

    root = _project(tmp_path)
    ids = _ids(root)
    graph = gc.loads(
        gc.dumps(
            [
                gc.GraphNode("source.shop.raw.orders", "source"),
                gc.GraphNode(
                    "model.shop.stg_orders", "model", ("source.shop.raw.orders",)
                ),
                gc.GraphNode("dim_customers_v2", "model"),
                gc.GraphNode(
                    "model.shop.fct_orders",
                    "model",
                    ("model.shop.stg_orders", "dim_customers_v2"),
                ),
            ],
            writer="test",
            generated_at="2026-12-06T00:00:00Z",
        )
    )
    side = gc.from_graph_file(graph, ids)
    assert _edges(side) == {
        ("raw.orders", "stg_orders"),
        ("stg_orders", "fct_orders"),
        ("dim_customers.v2", "fct_orders"),
    }


def test_a_source_dotted_like_a_version_is_not_read_as_one(tmp_path: Path):
    files = dict(FILES)
    files["models/schema.yml"] = SCHEMA_YML.replace(
        "  - name: raw\n",
        "  - name: dim_customers\n    tables:\n      - name: vendors\n  - name: raw\n",
    )
    files["models/vendors.sql"] = (
        "select * from {{ source('dim_customers', 'vendors') }}\n"
    )
    root = _project(tmp_path, files)
    ids = _ids(root)
    expected = EXPECTED | {("dim_customers.vendors", "vendors")}
    graph = _graph(
        expected, sources=("raw.orders", "raw.customers", "dim_customers.vendors")
    )
    found = gc.check(_index_side(root), gc.from_graph_file(graph, ids), ids)
    assert found.agrees, found


def test_a_node_only_one_side_lists_is_reported(tmp_path: Path):
    root = _project(tmp_path)
    ids = _ids(root)
    without = {edge for edge in EXPECTED if "legacy_report" not in edge}
    found = gc.check(_index_side(root), gc.from_graph_file(_graph(without), ids), ids)
    assert found.nodes_only_in_index == [{"id": "legacy_report", "kind": "model"}]
    assert found.only_in_index == [
        {"parent": "dim_customers.v1", "child": "legacy_report", "kind": "ref"}
    ]


def test_an_unreadable_version_pin_is_unresolved_not_guessed(tmp_path: Path):
    files = dict(FILES)
    files["models/legacy_report.sql"] = (
        "select * from {{ ref('dim_customers', v=var('which')) }}\n"
    )
    root = _project(tmp_path, files)
    side = _index_side(root)
    assert not any(child == "legacy_report" for _p, child in _edges(side))
    assert [row["reason_code"] for row in side.unresolved] == ["unread_version_pin"]


# --- the manifest's graph -------------------------------------------------------


def _manifest_node(kind: str, name: str, depends: list[str], **extra) -> dict:
    return {
        "resource_type": kind,
        "name": name,
        "package_name": extra.pop("package", "shop"),
        "config": {"enabled": True},
        "depends_on": {"nodes": depends, "macros": []},
        **extra,
    }


def _hand_manifest() -> dict:
    return {
        "metadata": {"project_name": "shop", "generated_at": "2026-12-06T00:00:00Z"},
        "sources": {
            "source.shop.raw.orders": {
                "resource_type": "source",
                "source_name": "raw",
                "name": "orders",
                "package_name": "shop",
            }
        },
        "nodes": {
            "model.shop.stg_orders": _manifest_node(
                "model", "stg_orders", ["source.shop.raw.orders", "macro.dbt.x"]
            ),
            "model.shop.dim_customers.v2": _manifest_node(
                "model", "dim_customers", [], version=2, latest_version=2
            ),
            "model.shop.fct_orders": _manifest_node(
                "model",
                "fct_orders",
                ["model.shop.stg_orders", "model.shop.dim_customers.v2"],
            ),
            "model.pkg.pkg_model": _manifest_node(
                "model", "pkg_model", ["model.shop.stg_orders"], package="pkg"
            ),
            "test.shop.not_null_x.abc": _manifest_node(
                "test", "not_null_x", ["model.shop.fct_orders"]
            ),
        },
    }


def test_the_manifest_side_reads_depends_on_by_node_id():
    side = gc.from_manifest(_hand_manifest())
    assert _edges(side) == {
        ("raw.orders", "stg_orders"),
        ("stg_orders", "fct_orders"),
        ("dim_customers.v2", "fct_orders"),
    }
    # The package's own edge is not this project's to compare.
    assert side.out_of_scope == 1


def test_nodes_from_manifest_round_trip_through_the_graph_file():
    nodes = gc.nodes_from_manifest(_hand_manifest())
    text = gc.dumps(nodes, writer="test", generated_at="t", project="shop")
    assert (
        gc.dumps(gc.loads(text).nodes, writer="test", generated_at="t", project="shop")
        == text
    )
    by_id = {node.id: node for node in gc.loads(text).nodes}
    assert by_id["fct_orders"].depends_on == ("dim_customers.v2", "stg_orders")
    assert by_id["raw.orders"].kind == "source"


# --- the graph file -------------------------------------------------------------


@pytest.mark.parametrize(
    ("text", "message"),
    [
        ("not json", "not valid JSON"),
        ("[]", "JSON object"),
        ('{"schema": "other"}', "'schema' must be"),
        ('{"schema": "dex.project_graph", "schema_version": 2}', "schema_version 2"),
        (
            '{"schema": "dex.project_graph", "schema_version": 1, "writer": "w", '
            '"generated_at": "t", "nodes": [{"id": "a"}, {"id": "A"}]}',
            "repeats",
        ),
        (
            '{"schema": "dex.project_graph", "schema_version": 1, "writer": "w", '
            '"generated_at": "t", "nodes": [{"id": "a", "kind": "test"}]}',
            "kind must be",
        ),
        (
            '{"schema": "dex.project_graph", "schema_version": 1, "writer": "w", '
            '"generated_at": "t", "nodes": [{"id": "a", "depends_on": [1]}]}',
            "depends_on must be",
        ),
        (
            '{"schema": "dex.project_graph", "schema_version": 1, "writer": "w", '
            '"nodes": []}',
            "generated_at",
        ),
    ],
)
def test_loads_refuses_what_it_cannot_vouch_for(text: str, message: str):
    with pytest.raises(gc.GraphFileError, match=message):
        gc.loads(text)


def test_dump_writes_the_file_whole(tmp_path: Path):
    target = tmp_path / "graph.json"
    gc.dump(target, [gc.GraphNode("a")], writer="w", generated_at="t")
    assert gc.loads(target.read_text(encoding="utf-8")).nodes == (gc.GraphNode("a"),)
    assert [p.name for p in tmp_path.iterdir()] == ["graph.json"]
    if os.name == "posix":  # Windows reports synthetic permission bits
        assert target.stat().st_mode & 0o777 == 0o644


# --- the command ----------------------------------------------------------------


def _check(root: Path, capsys, *argv: str) -> dict:
    rc = main(["--repo-root", str(root), "transform", "graph-check", *argv])
    out = capsys.readouterr().out
    assert out.count("\n") == 1
    payload = json.loads(out)
    assert rc == (1 if payload["status"] == "error" else 0), payload
    return payload


def test_the_demo_index_agrees_with_its_manifest(tmp_path: Path, capsys):
    pytest.importorskip("duckdb")
    assert main(["--repo-root", str(tmp_path), "demo"]) == 0
    capsys.readouterr()
    payload = _check(tmp_path, capsys)
    data = payload["data"]
    assert payload["status"] == "ok"
    assert data["status"] == "agree", (data["nodes"], data["unresolved"])
    assert data["against"]["kind"] == "manifest"
    assert data["counts"]["shared"] == data["counts"]["index_edges"] > 0
    assert payload["cost"]["paradigm"] == "free_local"


def test_the_command_reads_a_graph_file_and_names_the_missing_edge(
    tmp_path: Path, capsys
):
    pytest.importorskip("duckdb")
    assert main(["--repo-root", str(tmp_path), "demo"]) == 0
    capsys.readouterr()
    manifest = json.loads(
        (tmp_path / "demo_project/dbt/target/manifest.json").read_text(encoding="utf-8")
    )
    nodes = gc.nodes_from_manifest(manifest)
    dropped = next(node for node in nodes if node.depends_on)
    gone = dropped.depends_on[0]
    nodes = [
        gc.GraphNode(n.id, n.kind, n.depends_on[1:]) if n is dropped else n
        for n in nodes
    ]
    graph = tmp_path / "graph.json"
    gc.dump(graph, nodes, writer="test", generated_at="2026-12-06T00:00:00Z")
    data = _check(tmp_path, capsys, "--graph-file", str(graph))["data"]
    assert data["status"] == "disagree"
    assert [(d["code"], d["parent"], d["child"]) for d in data["disagreements"]] == [
        ("only_in_index", gone, dropped.id)
    ]


def test_no_manifest_is_a_refusal_naming_dbt_parse(tmp_path: Path, capsys):
    root = _project(tmp_path)
    (root / ".dex").mkdir()
    (root / ".dex" / "config.yml").write_text("connector: duckdb\n", encoding="utf-8")
    payload = _check(root, capsys)
    assert payload["status"] == "error"
    assert "dbt parse" in payload["errors"][0]


# --- parity with dbt's own parse ------------------------------------------------


def _dbt() -> str:
    pytest.importorskip("dbt.cli.main")
    pytest.importorskip("dbt.adapters.duckdb")
    sibling = Path(sys.executable).with_name("dbt")
    return str(sibling) if sibling.exists() else (shutil.which("dbt") or "dbt")


def test_the_index_and_dbt_parse_agree_edge_for_edge(tmp_path: Path):
    dbt = _dbt()
    root = _project(tmp_path)
    (root / "profiles.yml").write_text(
        f"shop:\n  target: dev\n  outputs:\n    dev: {{type: duckdb, path: "
        f"{tmp_path / 'dev.duckdb'}}}\n",
        encoding="utf-8",
    )
    completed = subprocess.run(  # noqa: S603 - the dbt beside this interpreter
        [dbt, "parse", "--project-dir", str(root), "--profiles-dir", str(root)],
        capture_output=True,
        text=True,
        cwd=root,
        check=False,
    )
    assert completed.returncode == 0, completed.stdout[-2000:]
    manifest = json.loads((root / "target" / "manifest.json").read_text("utf-8"))
    ids = _ids(root).merge(NodeIds.from_manifest(manifest))
    graph = gc.from_manifest(manifest)
    assert _edges(graph) == EXPECTED
    found = gc.check(_index_side(root), graph, ids)
    assert found.agrees, found

    planted = _index_side(root)
    planted.add_edge("dim_customers", "legacy_report")
    found = gc.check(planted, graph, ids)
    assert [row["reason_code"] for row in found.unresolved] == ["bare_name"]


# --- what the dogfood against dagster-dbt and Fivetran packages found ----------


def _side(origin: str, nodes, edges) -> gc.GraphSide:
    side = gc.GraphSide(origin=origin)
    for node_id, kind, scope in nodes:
        side.add_node(node_id, kind, scope)
    for parent, child in edges:
        side.add_edge(parent, child)
    return side


def test_a_package_model_an_orchestrator_lists_is_out_of_scope():
    """dagster-dbt makes every package model an asset; the index knows it as a
    package's, so neither the node nor its edges are reported."""

    ids = NodeIds()
    index = _side(
        "index",
        [("stg", "model", "project"), ("pkg_model", "model", "package")],
        [("pkg_model", "stg")],
    )
    graph = _side(
        "graph_file",
        [
            ("stg", "model", "project"),
            ("pkg_model", "model", "project"),
            ("pkg_base", "model", "project"),
        ],
        [("pkg_model", "stg"), ("pkg_base", "pkg_model")],
    )
    graph.add_node("pkg_base", "model")
    index.add_node("pkg_base", "model", "package")
    found = gc.check(index, graph, ids)
    assert found.agrees, found
    assert found.out_of_scope == 1


def test_an_ephemeral_model_is_contracted_where_the_other_graph_lacks_it():
    index = _side(
        "index",
        [
            ("stg", "model", "project"),
            ("int_e", "model", "project"),
            ("fct", "model", "project"),
        ],
        [("stg", "int_e"), ("int_e", "fct")],
    )
    graph = _side(
        "graph_file",
        [("stg", "model", "project"), ("fct", "model", "project")],
        [("stg", "fct")],
    )
    gc.contract_ephemeral(index, {"int_e"}, keep=set(graph.nodes))
    found = gc.check(index, graph, NodeIds())
    assert found.agrees, found
    assert found.contracted == ["int_e"]


def test_an_ephemeral_model_the_other_graph_lists_is_kept():
    index = _side(
        "index",
        [("stg", "model", "project"), ("int_e", "model", "project")],
        [("stg", "int_e")],
    )
    gc.contract_ephemeral(index, {"int_e"}, keep={"int_e"})
    assert _edges(index) == {("stg", "int_e")}
    assert index.contracted == []


def test_ephemeral_models_are_read_from_their_own_config_without_a_manifest(
    tmp_path: Path,
):
    files = dict(FILES)
    files["models/int_orders.sql"] = (
        '{{ config(materialized = "ephemeral") }}\n'
        "select * from {{ ref('stg_orders') }}\n"
    )
    root = _project(tmp_path, files)
    found, limits = gc.ephemeral_nodes(ReferenceIndex(load(root)))
    assert found == {"int_orders"}
    assert "dbt_project.yml" in limits[0]


def test_a_disabled_model_is_named_as_the_reason():
    manifest = _hand_manifest()
    manifest["disabled"] = {
        "model.shop.off": [_manifest_node("model", "off", ["model.shop.stg_orders"])]
    }
    graph = gc.from_manifest(manifest)
    index = gc.from_manifest(_hand_manifest())
    index.origin = "index"
    index.add_node("off", "model")
    index.add_edge("stg_orders", "off")
    found = gc.check(index, graph, NodeIds.from_manifest(manifest))
    assert found.nodes_only_in_index == [
        {"id": "off", "kind": "model", "reason": "disabled"}
    ]
    assert found.only_in_index == [
        {
            "parent": "stg_orders",
            "child": "off",
            "kind": "ref",
            "reason": "child_disabled",
        }
    ]


def test_an_edge_into_a_child_the_index_could_not_read_says_so(tmp_path: Path):
    files = dict(FILES)
    files["models/dynamic.sql"] = "select * from {{ ref(var('target')) }}\n"
    root = _project(tmp_path, files)
    ids = _ids(root)
    found = gc.check(
        _index_side(root),
        gc.from_graph_file(_graph(EXPECTED | {("stg_orders", "dynamic")}), ids),
        ids,
    )
    assert found.only_in_graph == [
        {
            "parent": "stg_orders",
            "child": "dynamic",
            "kind": "ref",
            "reason": "child_unresolved_in_index",
        }
    ]
    assert [row["reason_code"] for row in found.unresolved] == ["indeterminate_ref"]


def test_a_source_written_as_an_asset_key_is_named(tmp_path: Path):
    root = _project(tmp_path)
    ids = _ids(root)
    edges = (EXPECTED - {("raw.orders", "stg_orders")}) | {("raw/orders", "stg_orders")}
    graph = _graph(edges, sources=("raw/orders", "raw.customers"))
    found = gc.check(_index_side(root), gc.from_graph_file(graph, ids), ids)
    assert [(r["parent"], r["reason_code"]) for r in found.unresolved] == [
        ("raw/orders", "source_id_form")
    ]
    assert found.only_in_index == [
        {
            "parent": "raw.orders",
            "child": "stg_orders",
            "kind": "source",
            "reason": "child_unresolved_in_graph",
        }
    ]


def test_a_graph_file_may_name_models_by_their_relation(tmp_path: Path, capsys):
    """An orchestrator keyed by warehouse table: each model resolves through the
    relation the manifest on disk says it builds (#1710's join between
    projects). The manifest is read before the file's ids are translated."""

    pytest.importorskip("duckdb")
    assert main(["--repo-root", str(tmp_path), "demo"]) == 0
    capsys.readouterr()
    manifest = json.loads(
        (tmp_path / "demo_project/dbt/target/manifest.json").read_text(encoding="utf-8")
    )
    relation = {
        uid: node["relation_name"]
        for uid, node in manifest["nodes"].items()
        if node.get("resource_type") == "model" and node.get("relation_name")
    }
    by_id = {node.id: node for node in gc.nodes_from_manifest(manifest)}
    label_to_uid = {
        gc.manifest_node_label(uid, node): uid
        for uid, node in manifest["nodes"].items()
        if node.get("resource_type") == "model"
    }

    def spelled(node_id: str) -> str:
        return relation.get(label_to_uid.get(node_id, ""), node_id)

    nodes = [
        gc.GraphNode(spelled(n.id), n.kind, tuple(spelled(p) for p in n.depends_on))
        for n in by_id.values()
    ]
    assert any('"' in n.id for n in nodes)
    graph = tmp_path / "graph.json"
    gc.dump(graph, nodes, writer="test", generated_at="2026-12-06T00:00:00Z")
    data = _check(tmp_path, capsys, "--graph-file", str(graph))["data"]
    assert data["status"] == "agree", (data["nodes"], data["unresolved"])
    assert data["against"]["kind"] == "graph_file"


def test_compare_project_runs_on_a_loaded_view_with_no_engine(tmp_path: Path):
    root = _project(tmp_path)
    found = gc.compare_project(load(root), graph=_graph(EXPECTED))
    assert found.agrees, found
    assert found.against["kind"] == "graph_file"
    with pytest.raises(gc.RequestError, match="manifest or a graph file"):
        gc.compare_project(load(root))


# --- review follow-ups -----------------------------------------------------------


def _yaml_snapshot(relation: str) -> dict[str, str]:
    files = dict(FILES)
    files["snapshots/snaps.yml"] = (
        "version: 2\nsnapshots:\n  - name: customers_snap\n"
        f'    relation: "{relation}"\n'
        "    config: {unique_key: id, strategy: check, check_cols: all}\n"
    )
    return files


def _block(name: str, *calls: str) -> str:
    body = "".join(f"{{{{ {call} }}}}\n" for call in calls)
    return f"{{% snapshot {name} %}}\n{body}{{% endsnapshot %}}\n"


def test_each_block_of_a_snapshot_file_is_a_node_with_its_own_reads(tmp_path: Path):
    """dbt builds every ``{% snapshot %}`` block of a file (#2263)."""

    files = dict(FILES)
    files["snapshots/orders.sql"] = (
        "{# {% snapshot retired %} #}\n{{ log('{% snapshot quoted ') }}\n"
        + _block("orders_snapshot", "ref('stg_orders')")
        + _block(
            "customers_snapshot",
            "source('raw', 'customers')",
            "ref('dim_customers', v=1)",
        )
    )
    files["models/history.sql"] = "select * from {{ ref('customers_snapshot') }}\n"
    side = _index_side(_project(tmp_path, files))

    assert _edges(side) == EXPECTED | {
        ("raw.customers", "customers_snapshot"),
        ("dim_customers.v1", "customers_snapshot"),
        ("customers_snapshot", "history"),
    }
    assert {node for node, kind, _ in side.nodes.values() if kind == "snapshot"} == {
        "orders_snapshot",
        "customers_snapshot",
    }


def test_snapshot_blocks_on_one_line_keep_their_own_reads(tmp_path: Path):
    files = dict(FILES)
    files["snapshots/orders.sql"] = (
        "{% snapshot orders_snapshot %}select * from {{ ref('stg_orders') }}"
        "{% endsnapshot %}{%- snapshot codes -%}select * from "
        "{{ ref('country_codes') }}{% endsnapshot %}\n"
    )
    side = _index_side(_project(tmp_path, files))
    assert _edges(side) == EXPECTED | {("country_codes", "codes")}


@pytest.mark.parametrize(
    "text",
    [
        "{% raw %}{% snapshot phantom %}{% endraw %}",
        "{%- raw -%}\n{% snapshot phantom %}\n{%- endraw -%}",
        "{% raw %}{{{% endraw %}",
        "{{ log('{% raw %}') }}",
    ],
)
def test_a_raw_block_opens_no_snapshot(tmp_path: Path, text: str):
    files = dict(FILES)
    files["snapshots/orders.sql"] = (
        f"{{% snapshot orders_snapshot %}}\n{text}\n"
        f"select * from {{{{ ref('stg_orders') }}}}\n{text}\n{{% endsnapshot %}}\n"
        f"{{% snapshot codes %}}\n{text}\n"
        f"select * from {{{{ ref('country_codes') }}}}\n{text}\n{{% endsnapshot %}}\n"
        "{% raw %}{% endraw %}\n"
    )
    side = _index_side(_project(tmp_path, files))
    assert _edges(side) == EXPECTED | {("country_codes", "codes")}
    assert "phantom" not in side.nodes


@pytest.mark.parametrize(
    ("call", "reason"),
    [
        ("ref(var('which'))", "indeterminate_ref"),
        ("source('raw', var('which'))", "indeterminate_ref"),
        ("ref('dim_customers', v=var('which'))", "unread_version_pin"),
        ("ref('dim_customers', v=9)", "unknown_version"),
    ],
)
def test_a_read_dex_cannot_place_names_the_block_that_holds_it(
    tmp_path: Path, call: str, reason: str
):
    files = dict(FILES)
    files["snapshots/orders.sql"] += _block("other", call)
    side = _index_side(_project(tmp_path, files))
    assert [(r["child"], r["reason_code"]) for r in side.unresolved] == [
        ("other", reason)
    ]


def test_a_yaml_snapshot_keeps_the_version_its_relation_pins(tmp_path: Path):
    side = _index_side(_project(tmp_path, _yaml_snapshot("ref('dim_customers', v=1)")))
    assert ("dim_customers.v1", "customers_snap") in _edges(side)
    assert ("dim_customers.v2", "customers_snap") not in _edges(side)


def test_a_yaml_snapshot_relation_dex_cannot_read_names_its_snapshot(tmp_path: Path):
    side = _index_side(_project(tmp_path, _yaml_snapshot("ref(var('which'))")))
    assert "customers_snap" in side.nodes
    assert [(r["child"], r["reason_code"]) for r in side.unresolved] == [
        ("customers_snap", "indeterminate_ref")
    ]


def test_a_version_the_model_does_not_have_is_unknown_not_dropped(tmp_path: Path):
    files = dict(FILES)
    files["models/legacy_report.sql"] = (
        "select * from {{ ref('dim_customers', v=3) }}\n"
    )
    side = _index_side(_project(tmp_path, files))
    assert [(r["parent"], r["reason_code"]) for r in side.unresolved] == [
        ("dim_customers", "unknown_version")
    ]


def test_a_ref_to_nothing_the_project_declares_is_not_a_node(tmp_path: Path):
    files = dict(FILES)
    files["models/legacy_report.sql"] = "select * from {{ ref('missing') }}\n"
    root = _project(tmp_path, files)
    ids = _ids(root)
    index = _index_side(root)
    assert "missing" not in index.nodes
    found = gc.check(index, gc.from_graph_file(_graph(EXPECTED), ids), ids)
    assert {(r["parent"], r["reason_code"]) for r in found.unresolved} == {
        ("missing", "not_a_node")
    }


def test_one_id_built_as_two_kinds_disagrees():
    index = _side("index", [("codes", "seed", "project")], [])
    graph = _side("graph_file", [("codes", "model", "project")], [])
    found = gc.check(index, graph, NodeIds())
    assert not found.agrees
    assert found.kind_differs == [
        {"id": "codes", "index_kind": "seed", "graph_kind": "model"}
    ]


def test_contraction_does_not_multiply_edges_through_a_diamond():
    nodes = [("a", "model", "project"), ("z", "model", "project")]
    edges = []
    previous = ["a"]
    ephemeral = set()
    for stage in range(20):
        pair = [f"e{stage}l", f"e{stage}r"]
        nodes += [(n, "model", "project") for n in pair]
        ephemeral.update(pair)
        edges += [(p, n) for p in previous for n in pair]
        previous = pair
    edges += [(p, "z") for p in previous]
    side = _side("index", nodes, edges)
    gc.contract_ephemeral(side, ephemeral, keep={"a", "z"})
    assert side.edges == [("a", "z", "ref")]


def _graph_project(tmp_path: Path, capsys) -> tuple[Path, Path]:
    pytest.importorskip("duckdb")
    assert main(["--repo-root", str(tmp_path), "demo"]) == 0
    capsys.readouterr()
    manifest_path = tmp_path / "demo_project/dbt/target/manifest.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    graph = tmp_path / "graph.json"
    gc.dump(
        graph,
        gc.nodes_from_manifest(manifest),
        writer="test",
        generated_at="2026-12-06T00:00:00Z",
    )
    return manifest_path, graph


def test_a_corrupt_manifest_does_not_refuse_a_graph_file_check(tmp_path: Path, capsys):
    manifest_path, graph = _graph_project(tmp_path, capsys)
    manifest_path.write_text("{not json", encoding="utf-8")
    payload = _check(tmp_path, capsys, "--graph-file", str(graph))
    assert payload["status"] == "ok", payload["errors"]


def test_a_stale_manifest_only_translates_names(tmp_path: Path, capsys):
    manifest_path, graph = _graph_project(tmp_path, capsys)
    model = next((tmp_path / "demo_project/dbt/models").rglob("*.sql"))
    later = manifest_path.stat().st_mtime + 3600
    os.utime(model, (later, later))
    data = _check(tmp_path, capsys, "--graph-file", str(graph))["data"]
    assert any("translate relations only" in limit for limit in data["limits"])


def test_a_graph_file_that_is_not_utf8_is_a_typed_refusal(tmp_path: Path, capsys):
    _manifest_path, graph = _graph_project(tmp_path, capsys)
    graph.write_bytes(b"\xff\xfe\x00bad")
    payload = _check(tmp_path, capsys, "--graph-file", str(graph))
    assert payload["status"] == "error"
    assert "could not be read" in payload["errors"][0]


def test_kind_differs_is_capped_like_the_other_lists():
    nodes = [(f"n{i}", "seed", "project") for i in range(150)]
    found = gc.check(
        _side("index", nodes, []),
        _side("graph_file", [(n, "model", s) for n, _k, s in nodes], []),
        NodeIds(),
    )
    result = gc.result_of(found, {})
    assert len(result.nodes["kind_differs"]) == 100
    assert result.elided["kind_differs"] == 50
    assert len(gc.result_of(found, {}, full=True).nodes["kind_differs"]) == 150


def test_a_yaml_snapshot_pin_dex_cannot_read_is_not_the_latest(tmp_path: Path):
    files = _yaml_snapshot("ref('dim_customers', v=var('which'))")
    side = _index_side(_project(tmp_path, files))
    assert not any(child == "customers_snap" for _p, child in _edges(side))
    assert [(r["child"], r["reason_code"]) for r in side.unresolved] == [
        ("customers_snap", "unread_version_pin")
    ]


# --- the semantic layer (#1711) -------------------------------------------------

SEMANTIC_YML = """\
version: 2
models:
  - name: metricflow_time_spine
    time_spine:
      standard_granularity_column: date_day
    columns:
      - name: date_day
        granularity: day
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
  - name: customers
    model: ref('dim_customers')
    defaults: {agg_time_dimension: first_order_at}
    entities:
      - {name: customer, type: primary, expr: customer_id}
    dimensions:
      - {name: first_order_at, type: time, type_params: {time_granularity: day}}
    measures:
      - {name: customer_count, agg: count, expr: customer_id}
  - name: legacy_customers
    model: ref('dim_customers', v=1)
    defaults: {agg_time_dimension: first_seen_at}
    entities:
      - {name: legacy_customer, type: primary, expr: customer_id}
    dimensions:
      - {name: first_seen_at, type: time, type_params: {time_granularity: day}}
    measures:
      - {name: legacy_count, agg: count, expr: customer_id}
metrics:
  - name: revenue
    label: Revenue
    type: simple
    type_params: {measure: order_total}
  - name: cumulative_revenue
    label: Cumulative revenue
    type: cumulative
    type_params: {measure: order_total}
  - name: average_order_value
    label: AOV
    type: ratio
    type_params: {numerator: revenue, denominator: order_count}
  - name: revenue_doubled
    label: Revenue x2
    type: derived
    type_params:
      expr: revenue * 2
      metrics: [{name: revenue}]
  - name: order_conversion
    label: Order conversion
    type: conversion
    type_params:
      conversion_type_params:
        base_measure: customer_count
        conversion_measure: order_count
        entity: customer
  - name: legacy_total
    label: Legacy total
    type: simple
    type_params: {measure: legacy_count}
"""

SEMANTIC_FILES = {
    **FILES,
    "models/metricflow_time_spine.sql": (
        "select cast('2026-01-01' as date) as date_day\n"
    ),
    "models/semantic.yml": SEMANTIC_YML,
}

#: The edges dbt writes into the semantic layer for SEMANTIC_FILES.
SEMANTIC_EXPECTED = {
    ("fct_orders", "semantic_model:orders"),
    ("dim_customers.v2", "semantic_model:customers"),
    ("dim_customers.v1", "semantic_model:legacy_customers"),
    ("semantic_model:orders", "metric:revenue"),
    ("semantic_model:orders", "metric:cumulative_revenue"),
    ("semantic_model:orders", "metric:order_count"),
    ("metric:revenue", "metric:average_order_value"),
    ("metric:order_count", "metric:average_order_value"),
    ("metric:revenue", "metric:revenue_doubled"),
    ("semantic_model:customers", "metric:order_conversion"),
    ("semantic_model:orders", "metric:order_conversion"),
    ("semantic_model:legacy_customers", "metric:legacy_total"),
}


def test_the_index_holds_every_semantic_edge_dbt_parse_writes(tmp_path: Path):
    """Every edge the manifest's ``depends_on.nodes`` holds for models, semantic
    models and metrics is an edge in the index."""

    dbt = _dbt()
    root = _project(tmp_path, SEMANTIC_FILES)
    (root / "profiles.yml").write_text(
        f"shop:\n  target: dev\n  outputs:\n    dev: {{type: duckdb, path: "
        f"{tmp_path / 'dev.duckdb'}}}\n",
        encoding="utf-8",
    )
    completed = subprocess.run(  # noqa: S603 - the dbt beside this interpreter
        [dbt, "parse", "--project-dir", str(root), "--profiles-dir", str(root)],
        capture_output=True,
        text=True,
        cwd=root,
        check=False,
    )
    assert completed.returncode == 0, completed.stdout[-2000:]
    manifest = json.loads((root / "target" / "manifest.json").read_text("utf-8"))
    graph = gc.from_manifest(manifest)
    assert _edges(graph) == EXPECTED | SEMANTIC_EXPECTED
    index = _index_side(root)
    assert _edges(index) >= SEMANTIC_EXPECTED
    found = gc.check(index, graph, _ids(root).merge(NodeIds.from_manifest(manifest)))
    assert found.agrees, found


def _semantic_manifest() -> dict:
    manifest = _hand_manifest()
    manifest["semantic_models"] = {
        "semantic_model.shop.orders": _manifest_node(
            "semantic_model", "orders", ["model.shop.fct_orders"]
        )
    }
    manifest["metrics"] = {
        "metric.shop.revenue": _manifest_node(
            "metric", "revenue", ["semantic_model.shop.orders"]
        ),
        "metric.shop.revenue_growth": _manifest_node(
            "metric", "revenue_growth", ["metric.shop.revenue"]
        ),
    }
    manifest["disabled"] = {
        "metric.shop.retired": [_manifest_node("metric", "retired", [])]
    }
    return manifest


def test_the_manifest_side_reads_semantic_models_and_metrics():
    side = gc.from_manifest(_semantic_manifest())
    assert {
        (parent, child, kind)
        for parent, child, kind in side.edges
        if kind in ("semantic_model", "metric_input")
    } == {
        ("fct_orders", "semantic_model:orders", "semantic_model"),
        ("semantic_model:orders", "metric:revenue", "metric_input"),
        ("metric:revenue", "metric:revenue_growth", "metric_input"),
    }
    assert "metric:retired" in side.disabled
    # A graph file holds no semantic node, so its reduction keeps none.
    kinds = {node.kind for node in gc.nodes_from_manifest(_semantic_manifest())}
    assert kinds <= set(gc.NODE_KINDS)


def test_a_semantic_edge_on_one_side_only_is_a_disagreement(tmp_path: Path):
    root = _project(tmp_path, SEMANTIC_FILES)
    manifest = _semantic_manifest()
    graph = gc.from_manifest(manifest)
    index = _index_side(root)
    found = gc.check(index, graph, _ids(root).merge(NodeIds.from_manifest(manifest)))
    only_in_index = {(row["parent"], row["child"]) for row in found.only_in_index}
    assert ("semantic_model:orders", "metric:cumulative_revenue") in only_in_index
    only_in_graph = {(row["parent"], row["child"]) for row in found.only_in_graph}
    assert ("metric:revenue", "metric:revenue_growth") in only_in_graph
    assert {"id": "metric:revenue_growth", "kind": "metric"} in (
        found.nodes_only_in_graph
    )


def test_against_a_graph_file_semantic_edges_are_out_of_scope(tmp_path: Path):
    root = _project(tmp_path, SEMANTIC_FILES)
    view = load(root)
    graph = _graph(EXPECTED | {("stg_orders", "metricflow_time_spine")})
    found = gc.compare_project(view, graph=graph)
    assert not any(
        row["child"].startswith(("metric:", "semantic_model:"))
        for row in found.only_in_index
    )
    assert found.out_of_scope >= len(SEMANTIC_EXPECTED)


def test_a_metric_input_nothing_declares_is_unresolved(tmp_path: Path):
    files = {
        **SEMANTIC_FILES,
        "models/semantic.yml": SEMANTIC_YML
        + (
            "  - name: ghost\n    label: Ghost\n    type: simple\n"
            "    type_params: {measure: ghost_measure}\n"
        ),
    }
    side = _index_side(_project(tmp_path, files))
    assert [
        (row["child"], row["reason_code"])
        for row in side.unresolved
        if row["reason_code"] == "undeclared_input"
    ] == [("metric:ghost", "undeclared_input")]
    # The metric is still a node of the index, with no edge into it.
    assert side.nodes["metric:ghost"] == ("metric:ghost", "metric", "project")


def test_each_semantic_edge_keeps_its_own_kind(tmp_path: Path):
    side = _index_side(_project(tmp_path, SEMANTIC_FILES))
    kinds = {(parent, child): kind for parent, child, kind in side.edges}
    assert kinds[("fct_orders", "semantic_model:orders")] == "semantic_model"
    assert kinds[("semantic_model:orders", "metric:revenue")] == "metric_input"
    assert kinds[("metric:revenue", "metric:revenue_doubled")] == "metric_input"
