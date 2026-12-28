"""One version-aware walk of the project graph, in both directions (#1712).

``ReferenceIndex.above`` and ``ReferenceIndex.below`` replace ``ancestors_of``,
``descendants_of`` and ``column_lineage``. A ``ref()`` to a versioned model is an
edge to the version it resolves to, named by its label, and the bare name is no
node. Each answer says whether a reference dex could not read could change it.

The project is the one #1708 reproduces ``change_scope.downstream`` on.
"""

from __future__ import annotations

import time
from pathlib import Path
from types import SimpleNamespace

import pytest

from exmergo_dex_core.dbt_project import load
from exmergo_dex_core.project_graph import BUILT_KINDS, COMPLETE, INCOMPLETE
from exmergo_dex_core.references import ReferenceIndex
from exmergo_dex_core.transform import change_scope

PROJECT = 'name: shop\nversion: "1.0.0"\nprofile: shop\n'

SOURCES = """\
version: 2
sources:
  - name: raw
    tables:
      - name: orders
      - name: customers
"""

VERSIONS = """\
version: 2
models:
  - name: dim_customers
    latest_version: 2
    versions:
      - v: 1
      - v: 2
"""

DYNAMIC = "select * from {{ ref(var('report_source', 'fct_orders')) }}\n"


def _project(tmp_path: Path, *, versions: bool = True, dynamic: bool = True) -> Path:
    files = {
        "dbt_project.yml": PROJECT,
        "models/staging/_sources.yml": SOURCES,
        "models/staging/stg_customers.sql": (
            "select customer_id, region from {{ source('raw', 'customers') }}\n"
        ),
        "models/staging/stg_orders.sql": (
            "select order_id, customer_id, ordered_at, amount "
            "from {{ source('raw', 'orders') }}\n"
        ),
        "models/intermediate/int_orders.sql": (
            "select order_id, customer_id, ordered_at, amount "
            "from {{ ref('stg_orders') }}\n"
        ),
        "models/marts/fct_orders.sql": (
            "select o.order_id, c.region from {{ ref('int_orders') }} o "
            "join {{ ref('dim_customers') }} c using (customer_id)\n"
        ),
    }
    if versions:
        files.update(
            {
                "models/marts/_marts.yml": VERSIONS,
                "models/marts/dim_customers_v1.sql": (
                    "select customer_id from {{ ref('stg_customers') }}\n"
                ),
                "models/marts/dim_customers_v2.sql": (
                    "select customer_id, region from {{ ref('stg_customers') }}\n"
                ),
                "models/marts/rpt_legacy_customers.sql": (
                    "select customer_id from {{ ref('dim_customers', v=1) }}\n"
                ),
            }
        )
    else:
        files["models/marts/dim_customers.sql"] = (
            "select customer_id, region from {{ ref('stg_customers') }}\n"
        )
    if dynamic:
        files["models/marts/rpt_dynamic.sql"] = DYNAMIC
    root = tmp_path / "shop"
    for relative, text in files.items():
        path = root / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text, encoding="utf-8")
    return root


def _index(root: Path) -> ReferenceIndex:
    return ReferenceIndex(load(root))


# --- the walk -----------------------------------------------------------------


def test_below_a_staging_model_reaches_both_versions_and_their_readers(tmp_path):
    index = _index(_project(tmp_path, dynamic=False))

    below = index.below("stg_customers", kinds=BUILT_KINDS)

    assert below.nodes == {
        "dim_customers.v1",
        "dim_customers.v2",
        "fct_orders",
        "rpt_legacy_customers",
    }
    assert below.completeness == COMPLETE
    assert below.indeterminate == ()


def test_above_a_mart_reaches_the_version_it_reads_and_not_the_other(tmp_path):
    index = _index(_project(tmp_path, dynamic=False))

    above = index.above("fct_orders")

    assert above.nodes == {
        "dim_customers.v2",
        "int_orders",
        "stg_orders",
        "stg_customers",
        "raw.orders",
        "raw.customers",
    }
    assert "dim_customers.v1" not in above.nodes
    assert "dim_customers" not in above.nodes
    assert above.completeness == COMPLETE


def test_a_pinned_version_is_read_by_its_own_readers_only(tmp_path):
    index = _index(_project(tmp_path, dynamic=False))

    assert index.below("dim_customers.v1").nodes == {"rpt_legacy_customers"}
    assert index.below("dim_customers.v2").nodes == {"fct_orders"}
    assert index.above("rpt_legacy_customers", kinds=BUILT_KINDS).nodes == {
        "dim_customers.v1",
        "stg_customers",
    }


def test_a_version_is_reached_from_its_stem_its_label_or_its_bare_name(tmp_path):
    index = _index(_project(tmp_path, dynamic=False))

    assert index.below("dim_customers_v1").nodes == {"rpt_legacy_customers"}
    # The bare name selects every version, as `--select` does.
    assert index.below("dim_customers").nodes == {
        "fct_orders",
        "rpt_legacy_customers",
    }
    assert index.below("dim_customers.v9").nodes == frozenset()


def test_depth_stops_after_that_many_edges(tmp_path):
    index = _index(_project(tmp_path, dynamic=False))

    assert index.above("fct_orders", depth=1).nodes == {
        "int_orders",
        "dim_customers.v2",
    }
    assert index.below("stg_customers", depth=1).nodes == {
        "dim_customers.v1",
        "dim_customers.v2",
    }
    assert index.above("fct_orders", depth=0).nodes == frozenset()


def test_without_versions_the_walk_is_the_plain_ref_graph(tmp_path):
    index = _index(_project(tmp_path, versions=False, dynamic=False))

    assert index.below("stg_customers").nodes == {"dim_customers", "fct_orders"}
    assert "dim_customers" in index.above("fct_orders").nodes


# --- completeness -----------------------------------------------------------------


def test_a_dynamic_ref_makes_the_walk_down_incomplete_and_names_it(tmp_path):
    index = _index(_project(tmp_path))

    below = index.below("stg_customers", kinds=BUILT_KINDS)

    assert below.completeness == INCOMPLETE
    assert [(r.path, r.line) for r in below.indeterminate] == [
        ("models/marts/rpt_dynamic.sql", 1)
    ]
    assert "rpt_dynamic" not in below.nodes


def test_a_dynamic_ref_makes_the_walk_up_from_its_model_incomplete(tmp_path):
    index = _index(_project(tmp_path))

    above = index.above("rpt_dynamic")

    assert above.completeness == INCOMPLETE
    assert [r.path for r in above.indeterminate] == ["models/marts/rpt_dynamic.sql"]


def test_a_dynamic_ref_that_cannot_change_the_answer_leaves_it_complete(tmp_path):
    """``rpt_dynamic`` reads something dex cannot name, but nothing it reads
    can add to what ``fct_orders`` reads."""

    index = _index(_project(tmp_path))

    assert index.above("fct_orders").completeness == COMPLETE


def test_a_dynamic_ref_already_reached_leaves_the_walk_down_complete(tmp_path):
    root = _project(tmp_path, dynamic=False)
    (root / "models/marts/rpt_both.sql").write_text(
        "select * from {{ ref('fct_orders') }} "
        "union all select * from {{ ref(var('extra', 'fct_orders')) }}\n",
        encoding="utf-8",
    )
    index = _index(root)

    below = index.below("stg_customers")

    assert "rpt_both" in below.nodes
    assert below.completeness == COMPLETE


def test_a_version_pinned_by_an_expression_is_a_limit(tmp_path):
    root = _project(tmp_path, dynamic=False)
    (root / "models/marts/rpt_pinned.sql").write_text(
        "select * from {{ ref('dim_customers', v=var('which', 1)) }}\n",
        encoding="utf-8",
    )
    index = _index(root)

    below = index.below("stg_customers")
    assert below.completeness == INCOMPLETE
    assert any("rpt_pinned.sql" in limit for limit in below.limits)
    above = index.above("rpt_pinned")
    assert above.completeness == INCOMPLETE
    assert above.nodes == frozenset()


# --- linear in nodes plus edges -------------------------------------------------


def test_a_walk_over_a_long_chain_stays_within_its_bound(tmp_path):
    """A chain of 5,000 models, walked from each end. Indexing that many files
    from disk takes far longer than the walk, so the chain is grown on a small
    index: the walk, and building its adjacency, is what is measured."""

    index = _index(_project(tmp_path, versions=False, dynamic=False))
    size = 5000
    for i in range(1, size):
        index._add_edge(f"models/chain/m{i}.sql", f"m{i - 1}", package=None)
    index._add_edge("models/chain/m0.sql", "fct_orders", package=None)

    started = time.perf_counter()
    below = index.below("stg_orders")
    above = index.above(f"m{size - 1}")
    elapsed = time.perf_counter() - started

    assert len(below.nodes) == size + 2
    assert {"stg_orders", "raw.orders"} <= above.nodes
    assert elapsed < 2.0, f"two walks over {size} models took {elapsed:.2f}s"


# --- change_scope.downstream (#1708) ---------------------------------------------


def _downstream(root: Path, model: str, path: str) -> dict | None:
    return change_scope.downstream(
        {"models": [{"model": model}]},
        load(root),
        [SimpleNamespace(path=path)],
    )


def test_downstream_names_every_reader_of_a_versioned_model(tmp_path):
    found = _downstream(
        _project(tmp_path), "stg_customers", "models/staging/stg_customers.sql"
    )

    assert found is not None
    assert found["models"]["stg_customers"]["models"] == [
        "dim_customers.v1",
        "dim_customers.v2",
        "fct_orders",
        "rpt_legacy_customers",
    ]
    assert found["completeness"] == INCOMPLETE
    assert found["indeterminate"] == [
        {"path": "models/marts/rpt_dynamic.sql", "line": 1, "form": "ref_call"}
    ]
    assert any(
        "may be incomplete" in w and "rpt_dynamic.sql:1" in w
        for w in change_scope.warnings({"downstream": found})
    )


def test_downstream_without_versions_or_a_dynamic_ref_is_complete(tmp_path):
    found = _downstream(
        _project(tmp_path, versions=False, dynamic=False),
        "stg_customers",
        "models/staging/stg_customers.sql",
    )

    assert found is not None
    assert found["models"]["stg_customers"]["models"] == [
        "dim_customers",
        "fct_orders",
    ]
    assert found["completeness"] == COMPLETE
    assert "indeterminate" not in found
    assert change_scope.warnings({"downstream": found}) == []


@pytest.mark.parametrize(
    ("stem", "reads", "not_reads"),
    [
        ("dim_customers_v1", "rpt_legacy_customers", "fct_orders"),
        ("dim_customers_v2", "fct_orders", "rpt_legacy_customers"),
    ],
)
def test_downstream_of_one_version_is_that_versions_readers(
    tmp_path, stem, reads, not_reads
):
    found = _downstream(
        _project(tmp_path, dynamic=False), stem, f"models/marts/{stem}.sql"
    )

    assert found is not None
    [(model, entry)] = found["models"].items()
    assert model == stem.replace("_v", ".v")
    assert reads in entry["models"]
    assert not_reads not in entry["models"]
    assert found["completeness"] == COMPLETE


def test_removing_the_dynamic_ref_makes_downstream_complete(tmp_path):
    root = _project(tmp_path)
    (root / "models/marts/rpt_dynamic.sql").write_text(
        "select * from {{ ref('fct_orders') }}\n", encoding="utf-8"
    )

    found = _downstream(root, "stg_customers", "models/staging/stg_customers.sql")

    assert found is not None
    assert "rpt_dynamic" in found["models"]["stg_customers"]["models"]
    assert found["completeness"] == COMPLETE


# --- review follow-ups (#2023) ----------------------------------------------------


def test_a_package_model_reading_a_versioned_model_reaches_its_version(tmp_path):
    root = _project(tmp_path, dynamic=False)
    files = {
        "dbt_packages/shared/dbt_project.yml": (
            "name: shared\nversion: '1.0'\nconfig-version: 2\nmodel-paths: [models]\n"
        ),
        "dbt_packages/shared/models/pkg_customers.sql": (
            "select * from {{ ref('dim_customers') }}\n"
        ),
    }
    for relative, text in files.items():
        (root / relative).parent.mkdir(parents=True, exist_ok=True)
        (root / relative).write_text(text, encoding="utf-8")
    index = _index(root)

    assert index.above("pkg_customers", depth=1).nodes == {"dim_customers.v2"}
    assert "pkg_customers" in index.below("dim_customers.v2").nodes


def test_a_yaml_snapshot_pinned_by_an_expression_is_a_limit(tmp_path):
    root = _project(tmp_path, dynamic=False)
    (root / "snapshots").mkdir()
    (root / "snapshots/snapshots.yml").write_text(
        "snapshots:\n  - name: customers_history\n"
        "    relation: ref('dim_customers', v=var('which', 1))\n"
        "    config: {unique_key: customer_id, strategy: check, check_cols: all}\n",
        encoding="utf-8",
    )
    index = _index(root)

    above = index.above("customers_history")
    assert above.completeness == INCOMPLETE
    assert any("snapshots.yml" in limit for limit in above.limits)
    assert index.below("stg_customers").completeness == INCOMPLETE


def test_a_semantic_model_pinned_by_an_expression_is_its_own_limit(tmp_path):
    root = _project(tmp_path, dynamic=False)
    (root / "models/marts/semantic.yml").write_text(
        "semantic_models:\n  - name: customers\n"
        "    model: ref('dim_customers', v=var('which', 1))\n"
        "    entities:\n      - {name: customer, type: primary, expr: customer_id}\n",
        encoding="utf-8",
    )
    index = _index(root)

    above = index.above("semantic_model:customers")
    assert above.nodes == frozenset()
    assert above.completeness == INCOMPLETE
    assert index.above("fct_orders").completeness == COMPLETE


def test_an_unread_source_in_a_macro_leaves_a_walk_complete(tmp_path):
    root = _project(tmp_path, dynamic=False)
    (root / "macros").mkdir()
    (root / "macros/pick.sql").write_text(
        "{% macro pick() %}{{ source('raw', var('table')) }}{% endmacro %}\n",
        encoding="utf-8",
    )
    index = _index(root)

    assert index.below("stg_customers").completeness == COMPLETE


def test_a_depth_limited_walk_down_counts_a_shorter_unread_path(tmp_path):
    root = _project(tmp_path, versions=False, dynamic=False)
    (root / "models/marts/rpt_far.sql").write_text(
        "select * from {{ ref('fct_orders') }} "
        "union all select * from {{ ref(var('also', 'stg_customers')) }}\n",
        encoding="utf-8",
    )
    index = _index(root)

    # rpt_far is two edges below stg_customers, but its unread ref() may read
    # stg_customers directly, which would bring what reads rpt_far in reach.
    assert index.below("stg_customers", depth=3).completeness == INCOMPLETE
    assert index.below("stg_customers").completeness == COMPLETE


def test_read_by_names_the_version_a_readers_ref_reaches(tmp_path):
    root = _project(tmp_path, dynamic=False)
    (root / "models/marts/rpt_pinned.sql").write_text(
        "select * from {{ ref('dim_customers', v=var('which', 1)) }}\n",
        encoding="utf-8",
    )
    index = _index(root)

    assert index.read_by("rpt_legacy_customers", "dim_customers") == "dim_customers.v1"
    assert index.read_by("fct_orders", "dim_customers") == "dim_customers.v2"
    assert index.read_by("rpt_pinned", "dim_customers") is None
    assert index.read_by("fct_orders", "int_orders") == "int_orders"


def test_a_pinned_driver_is_checked_against_the_version_it_reads(tmp_path):
    """A mart driven by ``ref('dim_customers', v=1)``, whose v1 reads
    ``stg_legacy``, does not contradict a declared parent ``stg_legacy``: the
    lineage is v1's, not the default version's."""

    import yaml

    from exmergo_dex_core.transform.drafting import draft

    root = _project(tmp_path, dynamic=False)
    (root / "models/staging/stg_legacy.sql").write_text(
        "select customer_id from {{ source('raw', 'customers') }}\n", encoding="utf-8"
    )
    (root / "models/marts/dim_customers_v1.sql").write_text(
        "select customer_id from {{ ref('stg_legacy') }}\n", encoding="utf-8"
    )
    (root / "models/marts/rpt_legacy.sql").write_text(
        "select customer_id from {{ ref('dim_customers', v=1) }}\n", encoding="utf-8"
    )
    (root / "models/marts/rpt_legacy.yml").write_text(
        yaml.safe_dump(
            {
                "version": 2,
                "models": [
                    {
                        "name": "rpt_legacy",
                        "config": {
                            "meta": {
                                "dex": {
                                    "population": {
                                        "parent": {
                                            "model": "stg_legacy",
                                            "key": {"customer_id": "customer_id"},
                                        }
                                    }
                                }
                            }
                        },
                    }
                ],
            }
        ),
        encoding="utf-8",
    )
    view = load(root)
    files = {path: source.content for path, source in view.files.items()}
    drafts, _ = draft(
        ["rpt_legacy"],
        files,
        ["models"],
        None,
        dialect="duckdb",
        prior={},
        index=lambda: ReferenceIndex(load(root)),
    )
    found = [
        c
        for c in drafts["rpt_legacy"].get("contradictions") or []
        if c["check"] == "population_parent"
    ]
    assert all(c.get("status") != "contradicted" for c in found), found


# --- the graph's inventory (#2024 review) ---------------------------------------


def test_a_ref_in_a_macro_is_no_edge_of_a_node_named_after_it(tmp_path):
    root = _project(tmp_path, dynamic=False)
    (root / "macros").mkdir()
    # A macro file sharing a model's stem: its ref() is read by whoever calls
    # the macro, never by the model of the same name.
    (root / "macros/stg_customers.sql").write_text(
        "{% macro orders() %}{{ ref('int_orders') }}{% endmacro %}\n",
        encoding="utf-8",
    )
    index = _index(root)

    assert "stg_customers" not in index.below("int_orders").nodes
    assert index.above("stg_customers", kinds=BUILT_KINDS).nodes == frozenset()


def test_a_version_label_starts_a_walk_in_any_case(tmp_path):
    index = _index(_project(tmp_path, dynamic=False))

    assert index.below("DIM_CUSTOMERS.v1").nodes == {"rpt_legacy_customers"}


def test_an_unsuffixed_file_no_version_builds_is_no_node(tmp_path):
    root = _project(tmp_path, dynamic=False)
    (root / "models/marts/dim_customers.sql").write_text(
        "select 1 as customer_id from {{ ref('stg_orders') }}\n", encoding="utf-8"
    )
    index = _index(root)

    assert "dim_customers" not in index.graph().nodes
    assert index.below("dim_customers", kinds=BUILT_KINDS).nodes == {
        "fct_orders",
        "rpt_legacy_customers",
    }
    assert "dim_customers" not in index.below("stg_orders").nodes


def test_maintain_reads_a_pinned_version_as_every_version_it_could_be(tmp_path):
    from exmergo_dex_core.maintain.snapshot import transform_layer

    root = _project(tmp_path, dynamic=False)
    (root / "models/marts/rpt_pinned.sql").write_text(
        "select * from {{ ref('dim_customers', v=var('which', 1)) }}\n",
        encoding="utf-8",
    )
    refs = transform_layer(load(root)).model_refs

    assert refs["rpt_pinned"] == ["dim_customers_v1", "dim_customers_v2"]
    assert refs["fct_orders"] == ["dim_customers_v2", "int_orders"]


def test_a_pin_in_a_macro_is_no_read_of_a_node_named_after_it(tmp_path):
    from exmergo_dex_core.maintain.snapshot import transform_layer

    root = _project(tmp_path, dynamic=False)
    (root / "macros").mkdir()
    (root / "macros/int_orders.sql").write_text(
        "{% macro pick() %}{{ ref('dim_customers', v=var('which', 1)) }}"
        "{% endmacro %}\n",
        encoding="utf-8",
    )
    view = load(root)

    assert transform_layer(view).model_refs["int_orders"] == ["stg_orders"]
    assert ReferenceIndex(view).below("dim_customers.v1").completeness == COMPLETE


def test_an_unsuffixed_file_no_version_builds_reads_nothing(tmp_path):
    from exmergo_dex_core.maintain.snapshot import transform_layer

    root = _project(tmp_path, dynamic=False)
    (root / "models/marts/dim_customers.sql").write_text(
        "select * from {{ ref('dim_customers', v=var('which', 1)) }}\n",
        encoding="utf-8",
    )
    view = load(root)

    assert "dim_customers" not in transform_layer(view).model_refs
    assert ReferenceIndex(view).below("dim_customers.v1").completeness == COMPLETE


def test_a_package_model_pinning_by_an_expression_is_a_limit(tmp_path):
    root = _project(tmp_path, dynamic=False)
    files = {
        "dbt_packages/shared/dbt_project.yml": (
            "name: shared\nversion: '1.0'\nconfig-version: 2\nmodel-paths: [models]\n"
        ),
        "dbt_packages/shared/models/pkg_customers.sql": (
            "select * from {{ ref('dim_customers', v=var('which', 1)) }}\n"
        ),
    }
    for relative, text in files.items():
        (root / relative).parent.mkdir(parents=True, exist_ok=True)
        (root / relative).write_text(text, encoding="utf-8")
    index = _index(root)

    below = index.below("dim_customers.v1")
    assert below.completeness == INCOMPLETE
    assert any("pkg_customers" in limit for limit in below.limits), below.limits
    # A package's pin is the walk's limit, never one of the project's own.
    assert "dim_customers" not in index.unread_version_pins()


def test_the_prior_side_reads_its_driver_from_its_own_sql(tmp_path):
    """The plan replaced the pinned driver: the prior side still reads v1."""

    from exmergo_dex_core.transform import contradictions

    root = _project(tmp_path, dynamic=False)
    prior = "select customer_id from {{ ref('dim_customers', v=1) }}\n"
    (root / "models/marts/rpt_legacy.sql").write_text(
        "select customer_id from {{ ref('int_orders') }}\n", encoding="utf-8"
    )
    after = _index(root)
    side = contradictions._Side(
        reading=None,  # type: ignore[arg-type]
        declared={},
        files={"models/marts/rpt_legacy.sql": prior},
    )

    assert after.read_by("rpt_legacy", "dim_customers") is None
    assert (
        contradictions._read_by(after, side, ["models"], "rpt_legacy", "dim_customers")
        == "dim_customers.v1"
    )


@pytest.mark.parametrize("folder", ["tests", "analyses", "macros"])
@pytest.mark.parametrize("pin", ["1", "var('which', 1)"])
def test_a_file_named_after_a_model_leaves_the_version_it_reads(tmp_path, folder, pin):
    root = _project(tmp_path, dynamic=False)
    (root / folder).mkdir()
    (root / folder / "fct_orders.sql").write_text(
        "select region from {{ ref('dim_customers', v=PIN) }}\n".replace("PIN", pin),
        encoding="utf-8",
    )
    index = _index(root)

    assert index.below("dim_customers.v1").nodes == {"rpt_legacy_customers"}
    assert index.read_by("fct_orders", "dim_customers") == "dim_customers.v2"
    read = {f"{folder}/fct_orders.sql"} if pin == "1" else set()
    assert index.files_reading({"dim_customers_v1"}) == read
    assert index.files_reading({"dim_customers_v2"}) == set()
    notes = {
        hit.path: hit.note
        for hit in index.references_to("dim_customers.v1.region", "column")[0]
    }
    assert notes["models/marts/fct_orders.sql"] == "same_name_elsewhere"


def test_a_package_python_model_pinning_by_an_expression_is_a_limit(tmp_path):
    root = _project(tmp_path, dynamic=False)
    files = {
        "dbt_packages/shared/dbt_project.yml": (
            "name: shared\nversion: '1.0'\nconfig-version: 2\nmodel-paths: [models]\n"
        ),
        "dbt_packages/shared/models/pkg_customers.py": (
            "def model(dbt, session):\n"
            "    return dbt.ref('dim_customers', v=dbt.config.get('which'))\n"
        ),
    }
    for relative, text in files.items():
        (root / relative).parent.mkdir(parents=True, exist_ok=True)
        (root / relative).write_text(text, encoding="utf-8")

    below = _index(root).below("dim_customers.v1")

    assert below.completeness == INCOMPLETE
    assert any("pkg_customers.py" in limit for limit in below.limits), below.limits


@pytest.mark.parametrize(
    ("pin", "read"),
    [
        ("v=1", "dim_customers.v1"),
        ("version='1'", "dim_customers.v1"),
        ("v=1 + var('offset', 1)", None),
        ("v=var('which', 1)", None),
    ],
)
def test_a_side_reads_only_a_version_its_sql_pins_literally(tmp_path, pin, read):
    from exmergo_dex_core.transform import contradictions

    sql = "select customer_id from {{ ref('dim_customers', PIN) }}\n".replace(
        "PIN", pin
    )
    side = contradictions._Side(
        reading=None,  # type: ignore[arg-type]
        declared={},
        files={"models/marts/rpt_legacy.sql": sql},
    )

    index = _index(_project(tmp_path, dynamic=False))
    assert (
        contradictions._read_by(index, side, ["models"], "rpt_legacy", "dim_customers")
        == read
    )
