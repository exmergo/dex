"""Repair ownership read from a manifest, and its place in the bounded block (#860)."""

from __future__ import annotations

import json

import pytest

from exmergo_dex_core.edits import EditOp
from exmergo_dex_core.transform.classify import classify_content
from exmergo_dex_core.transform.completion import (
    COMPLETION_BUDGET_BYTES,
    summarize_completion,
)
from exmergo_dex_core.transform.evidence import BuildEvidence, BuildNode, BuildOutcome
from exmergo_dex_core.transform.plans import EditKind, PlanEdit
from exmergo_dex_core.transform.prerequisites import diagnose

PKG = "model.pkg.pkg_task"
RPT = "model.proj.rpt"
OWN = "model.proj.stg"


def _node(unique_id: str, *parents: str, **extra) -> dict:
    return {
        "name": unique_id.split(".")[2],
        "resource_type": unique_id.split(".")[0],
        "package_name": unique_id.split(".")[1],
        "depends_on": {"nodes": list(parents), "macros": extra.pop("macros", [])},
        "refs": extra.pop("refs", []),
        **extra,
    }


def _manifest(**extra_nodes) -> dict:
    nodes = {
        PKG: _node(PKG, original_file_path="models/pkg_task.sql"),
        OWN: _node(OWN),
        RPT: _node(RPT, PKG, OWN),
        **extra_nodes,
    }
    return {"metadata": {"project_name": "proj"}, "nodes": nodes, "macros": {}}


def _edit(path: str, kind: EditKind = EditKind.MODEL_SQL) -> PlanEdit:
    return PlanEdit(path=path, kind=kind, new_content="select 1")


def _one(manifest, *, node=PKG, required=None, edits=None) -> dict:
    [entry] = diagnose(
        [(node, "error", "boom")], manifest, required=required, edits=edits
    )
    return entry


def _option(entry: dict, kind: str) -> dict:
    return next(o for o in entry["options"] if o["kind"] == kind)


def test_a_failure_the_plan_cannot_reach_is_independent():
    entry = _one(_manifest(), required=["stg"], edits=[_edit("models/stg.sql")])
    assert entry["plan_relation"] == "independent"


def test_a_failure_behind_an_edit_may_be_a_regression():
    entry = _one(
        _manifest(),
        node=RPT,
        required=["stg"],
        edits=[_edit("models/stg.sql")],
    )
    assert entry["plan_relation"] == "downstream_of_edit"


def test_the_edited_node_is_edited_and_a_package_namesake_is_not():
    edits = [_edit("models/pkg_task.sql")]
    assert (
        _one(_manifest(), required=["pkg_task"], edits=edits)["plan_relation"]
        == "independent"
    )
    assert (
        _one(_manifest(), node=OWN, required=["stg"], edits=[_edit("models/stg.sql")])[
            "plan_relation"
        ]
        == "edited"
    )


@pytest.mark.parametrize(
    "kind",
    [
        EditKind.MACRO_SQL,
        EditKind.PROJECT_YML,
        EditKind.PACKAGES_YML,
        EditKind.TEST_SQL,
    ],
)
def test_a_plan_that_can_reach_any_node_claims_nothing(kind):
    entry = _one(_manifest(), required=[], edits=[_edit("x", kind)])
    assert entry["plan_relation"] == "undetermined"


def test_no_plan_claims_nothing():
    assert _one(_manifest())["plan_relation"] == "undetermined"


def test_blocks_names_required_descendants_only():
    entry = _one(_manifest(), required=["rpt", "stg"], edits=[_edit("models/rpt.sql")])
    assert entry["blocks"] == ["rpt"]


def _versioned_manifest() -> dict:
    v2 = "model.proj.dim_customers.v2"
    v1 = "model.proj.dim_customers.v1"
    return _manifest(
        **{
            v1: _node(v1, original_file_path="models/dim_customers_v1.sql"),
            v2: _node(v2, PKG, original_file_path="models/dim_customers_v2.sql"),
            "model.proj.reader": _node("model.proj.reader", v2),
        }
    )


def test_an_edited_versioned_model_is_not_independent():
    edit = {"required": ["dim_customers_v2"], "edits": [_edit("models/x_v2.sql")]}
    manifest = _versioned_manifest()
    assert (
        _one(manifest, node="model.proj.dim_customers.v2", **edit)["plan_relation"]
        == "edited"
    )
    assert _one(manifest, node="model.proj.reader", **edit)["plan_relation"] == (
        "downstream_of_edit"
    )
    # The sibling version is not what the plan edited.
    assert _one(manifest, node="model.proj.dim_customers.v1", **edit)[
        "plan_relation"
    ] == ("independent")


def test_a_versioned_deliverable_is_named_in_blocks():
    entry = _one(
        _versioned_manifest(),
        required=["dim_customers_v2"],
        edits=[_edit("models/dim_customers_v2.sql")],
    )
    assert entry["blocks"] == ["dim_customers_v2"]


def test_a_version_required_by_its_node_id_is_edited_and_blocked_by_name():
    """A build requires a version by its node id, ``dim_customers.v2`` (#1710),
    and a failed version is named the same way, never by its bare model name."""

    v1, v2 = "model.proj.dim_customers.v1", "model.proj.dim_customers.v2"
    manifest = _manifest(
        **{
            v1: _node(v1, version=1, original_file_path="models/dim_customers.sql"),
            v2: _node(
                v2, PKG, version=2, original_file_path="models/dim_customers_v2.sql"
            ),
        }
    )
    edit = {
        "required": ["dim_customers.v2"],
        "edits": [_edit("models/dim_customers_v2.sql")],
    }
    entry = _one(manifest, node=v2, **edit)
    assert entry["node"] == "dim_customers.v2"
    assert entry["plan_relation"] == "edited"
    assert _one(manifest, node=v1, **edit)["node"] == "dim_customers.v1"
    assert _one(manifest, node=v1, **edit)["plan_relation"] == "independent"
    # The package model v2 reads names the version it blocks.
    assert _one(manifest, **edit)["blocks"] == ["dim_customers.v2"]


def test_a_model_whose_file_stem_is_its_required_name_is_matched_with_no_path():
    """dbt's convention alone, for a manifest that carries no file path."""

    v2 = "model.proj.dim_customers.v2"
    entry = _one(
        _manifest(**{v2: _node(v2, PKG)}),
        required=["dim_customers_v2"],
        edits=[_edit("models/dim_customers_v2.sql")],
    )
    assert entry["blocks"] == ["dim_customers_v2"]


def test_a_failed_unit_test_of_an_edited_model_is_not_independent():
    test = "unit_test.proj.stg.t1"
    manifest = _manifest()
    manifest["unit_tests"] = {
        test: {
            "name": "t1",
            "resource_type": "unit_test",
            "depends_on": {"nodes": [OWN]},
        }
    }
    entry = _one(manifest, node=test, required=["stg"], edits=[_edit("models/stg.sql")])
    assert entry["plan_relation"] == "downstream_of_edit"
    assert entry["node"] == "t1"


@pytest.mark.parametrize(
    "content",
    ["sources:\n  - name: raw\n    schema: other\n", ": not yaml: ["],
)
def test_a_schema_yaml_beyond_its_named_nodes_claims_nothing(content):
    edits = [
        _edit("models/stg.sql"),
        PlanEdit(path="models/s.yml", kind=EditKind.SCHEMA_YML, new_content=content),
    ]
    assert _one(_manifest(), required=["stg"], edits=edits)["plan_relation"] == (
        "undetermined"
    )


def test_a_schema_yaml_describing_its_model_keeps_the_claim():
    edits = [
        PlanEdit(
            path="models/s.yml",
            kind=EditKind.SCHEMA_YML,
            new_content="version: 2\nmodels:\n  - name: stg\n",
        )
    ]
    assert _one(_manifest(), required=["stg"], edits=edits)["plan_relation"] == (
        "independent"
    )


def test_a_deletion_claims_nothing():
    edits = [PlanEdit(path="models/stg.sql", kind=EditKind.MODEL_SQL, op=EditOp.DELETE)]
    assert _one(_manifest(), required=["stg"], edits=edits)["plan_relation"] == (
        "undetermined"
    )


def test_a_versioned_model_cannot_be_overridden():
    manifest = _manifest()
    manifest["nodes"][PKG]["version"] = 2
    assert _option(_one(manifest), "project_override")["supported"] is False


def test_a_python_model_cannot_be_overridden():
    manifest = _manifest()
    manifest["nodes"][PKG]["language"] = "python"
    assert _option(_one(manifest), "project_override")["supported"] is False


def test_a_package_test_cannot_be_overridden():
    test = "test.pkg.not_null_x.abc"
    entry = _one(_manifest(**{test: _node(test, PKG)}), node=test)
    assert _option(entry, "project_override")["supported"] is False


def test_an_undocumented_package_model_names_no_package_entry():
    option = _option(_one(_manifest()), "project_override")
    assert option["supported"] is True
    assert "package_entry" not in option
    assert "declaration" not in option["how"]


@pytest.mark.parametrize(
    ("install_dir", "expected"),
    [
        ("dbt_packages", "dbt_packages/pkg/models/pkg_task.yml"),
        ("vendor/pkgs/", "vendor/pkgs/pkg/models/pkg_task.yml"),
        (None, "pkg://models/pkg_task.yml"),
    ],
)
def test_a_documented_package_model_names_its_entry_on_the_override(
    install_dir, expected
):
    """dbt gives the package's entry to the override and refuses a second (#1161)."""

    manifest = _manifest(**{PKG: _node(PKG, patch_path="pkg://models/pkg_task.yml")})
    [entry] = diagnose([(PKG, "error", "boom")], manifest, install_dir=install_dir)
    option = _option(entry, "project_override")
    assert option["supported"] is True
    assert option["package_entry"] == expected
    assert expected in option["how"]
    assert "no YAML entry or declaration of its own" in option["how"]
    assert "+enabled: false" in option["how"]


def test_a_dispatching_macro_is_named_and_a_plain_one_is_not():
    manifest = _manifest()
    manifest["nodes"][PKG]["depends_on"]["macros"] = [
        "macro.pkg.fix",
        "macro.pkg.plain",
    ]
    manifest["macros"] = {
        "macro.pkg.fix": {
            "name": "fix",
            "package_name": "pkg",
            "macro_sql": "{{ return(adapter.dispatch('fix', 'pkg')()) }}",
        },
        "macro.pkg.plain": {
            "name": "plain",
            "package_name": "pkg",
            "macro_sql": "select 1",
        },
    }
    option = _option(_one(manifest), "macro_dispatch")
    assert option["supported"] is True
    assert option["macros"] == ["pkg.fix"]


def test_a_nested_dispatching_macro_is_found_transitively():
    """A plain wrapper that depends on a dispatching package macro still
    supports macro_dispatch (#1063)."""
    manifest = _manifest()
    manifest["nodes"][PKG]["depends_on"]["macros"] = ["macro.pkg.wrapper"]
    manifest["macros"] = {
        "macro.pkg.wrapper": {
            "name": "wrapper",
            "package_name": "pkg",
            "macro_sql": "{{ pkg.dispatching() }}",
            "depends_on": {"macros": ["macro.pkg.dispatching"]},
        },
        "macro.pkg.dispatching": {
            "name": "dispatching",
            "package_name": "pkg",
            "macro_sql": "{{ return(adapter.dispatch('dispatching', 'pkg')()) }}",
        },
    }
    option = _option(_one(manifest), "macro_dispatch")
    assert option["supported"] is True
    assert option["macros"] == ["pkg.dispatching"]


def test_a_dispatching_macro_is_found_behind_a_project_macro():
    """The project's own macro is walked through and never named itself."""
    manifest = _manifest()
    manifest["nodes"][PKG]["depends_on"]["macros"] = ["macro.proj.override"]
    dispatching = "{{ return(adapter.dispatch('m', 'pkg')()) }}"
    manifest["macros"] = {
        "macro.proj.override": {
            "name": "override",
            "package_name": manifest["metadata"]["project_name"],
            "macro_sql": dispatching,
            "depends_on": {"macros": ["macro.pkg.dispatching"]},
        },
        "macro.pkg.dispatching": {
            "name": "dispatching",
            "package_name": "pkg",
            "macro_sql": dispatching,
        },
    }
    option = _option(_one(manifest), "macro_dispatch")
    assert option["supported"] is True
    assert option["macros"] == ["pkg.dispatching"]


def test_a_macro_dependency_cycle_does_not_hang():
    """Cycle through depends_on.macros must terminate (#1063)."""
    manifest = _manifest()
    manifest["nodes"][PKG]["depends_on"]["macros"] = ["macro.pkg.a"]
    manifest["macros"] = {
        "macro.pkg.a": {
            "name": "a",
            "package_name": "pkg",
            "macro_sql": "{{ pkg.b() }}",
            "depends_on": {"macros": ["macro.pkg.b"]},
        },
        "macro.pkg.b": {
            "name": "b",
            "package_name": "pkg",
            "macro_sql": "{{ pkg.a() }}",
            "depends_on": {"macros": ["macro.pkg.a"]},
        },
    }
    option = _option(_one(manifest), "macro_dispatch")
    assert option["supported"] is False


def test_dbt_utils_counts_as_a_package_and_an_adapter_does_not():
    manifest = _manifest()
    manifest["nodes"][PKG]["depends_on"]["macros"] = [
        "macro.dbt_utils.star",
        "macro.dbt_duckdb.internal",
    ]
    dispatching = "{{ return(adapter.dispatch('m', 'p')()) }}"
    manifest["macros"] = {
        "macro.dbt_utils.star": {
            "name": "star",
            "package_name": "dbt_utils",
            "macro_sql": dispatching,
        },
        "macro.dbt_duckdb.internal": {
            "name": "internal",
            "package_name": "dbt_duckdb",
            "macro_sql": dispatching,
        },
    }
    assert _option(_one(manifest), "macro_dispatch")["macros"] == ["dbt_utils.star"]


def test_an_unknown_root_never_guesses_an_owner():
    manifest = _manifest()
    del manifest["metadata"]
    entry = _one(manifest)
    assert entry["owner"] == "unknown"
    assert "options" not in entry


def test_nothing_offers_an_edit_under_dbt_packages():
    assert "dbt_packages" not in json.dumps(_one(_manifest()))


@pytest.mark.parametrize(
    ("path", "content"),
    [
        (
            "dbt_project.yml",
            "name: p\ndispatch:\n  - macro_namespace: pkg\n"
            "    search_order: [p, pkg]\n",
        ),
        (
            "packages.yml",
            "packages:\n  - git: https://example.com/pkg.git\n    revision: abc\n",
        ),
    ],
)
def test_a_repairs_dependency_edits_stay_classified(path, content):
    assert classify_content(content, path=path).artifact_class != "declarative"


def _many_failures(count: int) -> list[BuildNode]:
    return [
        BuildNode(
            unique_id=f"model.pkg.a_rather_long_package_model_name_{i}",
            name=f"a_rather_long_package_model_name_{i}",
            status="error",
            message="x" * 150,
        )
        for i in range(count)
    ]


def test_new_fields_stay_inside_the_budget():
    """New fields stay inside the budget."""

    nodes = _many_failures(40)
    prerequisites = [
        {
            "unique_id": n.unique_id,
            "owner": "package",
            "package": "pkg",
            "plan_relation": "independent",
            "previous_run": {"available": True, "status": "error"},
        }
        for n in nodes
    ]
    cold = {
        "ran": True,
        "reinstalled": True,
        "installed_edits": {
            "changed": {
                "count": 30,
                "paths": [f"pkg/models/m{i}.sql" for i in range(20)],
            },
            "not_compared": [f"local_package_{i}" for i in range(20)],
        },
    }
    completion = summarize_completion(
        BuildEvidence(outcome=BuildOutcome.FAILED, nodes=nodes),
        None,
        prerequisites=prerequisites,
        cold=cold,
        prose_population=[f"some_rather_long_model_{i}" for i in range(50)],
    )

    assert completion.size() <= COMPLETION_BUDGET_BYTES
    assert completion.cold.installed_edits_lost == 30
    assert completion.obligations.prose_population.count == 50
    assert completion.details[:2] == ["data.cold_verification", "data.prerequisites"]


def _failed_with(message: str, manifest=None, **kwargs) -> dict:
    [entry] = diagnose([(RPT, "error", message)], manifest or _manifest(), **kwargs)
    return entry


def test_a_missing_parent_relation_names_the_dev_build_not_a_repair():
    """#1974: a --for-plan build reads its parents from dev, so a parent
    nobody built yet is not a defect in the child's SQL."""

    entry = _failed_with(
        'Catalog Error: Table with name stg does not exist! Did you mean "prod.stg"?'
    )
    assert entry["missing_parent"] == "stg"
    assert entry["next"] == "build: dex transform build --target dev"
    assert _option(entry, "build_parent")["supported"] is True


@pytest.mark.parametrize(
    "message",
    [
        'relation "dev.stg" does not exist',
        "Object 'DEV.STG' does not exist or not authorized.",
        "Table 'dev.stg' does not exist",
        "Table dev.stg doesn't exist.",
        "Not found: Table proj:dev.stg was not found in location US",
        "Table proj.dev.stg was not found in location US",
        "[TABLE_OR_VIEW_NOT_FOUND] The table or view `dev.stg` cannot be found.",
    ],
)
def test_each_warehouses_missing_relation_wording_names_the_parent(message):
    assert _failed_with(message)["missing_parent"] == "stg"


def test_a_column_error_that_mentions_the_parent_claims_no_missing_parent():
    entry = _failed_with(
        'Binder Error: Table "stg" does not have a column named "shipped_at"'
    )
    assert "missing_parent" not in entry
    assert entry["next"] == "repair: transform plan on rpt"


def test_a_missing_source_is_not_a_parent_a_dev_build_makes():
    manifest = _manifest(
        **{"source.proj.shop.orders": _node("source.proj.shop.orders", name="orders")}
    )
    manifest["nodes"][RPT] = _node(RPT, "source.proj.shop.orders")
    entry = _failed_with(
        "Catalog Error: Table with name orders does not exist!", manifest
    )
    assert "missing_parent" not in entry


def test_the_blocker_carries_the_missing_parent():
    message = "Catalog Error: Table with name stg does not exist!"
    nodes = [BuildNode(unique_id=RPT, name="rpt", status="error", message=message)]
    completion = summarize_completion(
        BuildEvidence(outcome=BuildOutcome.FAILED, nodes=nodes),
        None,
        prerequisites=diagnose([(RPT, "error", message)], _manifest()),
    )
    [blocker] = completion.blockers
    assert blocker.missing_parent == "stg"
    assert blocker.next == "build: dex transform build --target dev"


def test_a_missing_column_of_the_parent_claims_no_missing_parent():
    entry = _failed_with("column stg.shipped_at does not exist")
    assert "missing_parent" not in entry
    assert entry["next"] == "repair: transform plan on rpt"


def test_a_suggested_name_is_not_the_missing_relation():
    entry = _failed_with('Table with name stgg does not exist! Did you mean "stg"?')
    assert "missing_parent" not in entry


def test_a_namesake_in_another_schema_is_not_the_missing_parent():
    manifest = _manifest(
        **{"source.proj.shop.stg": _node("source.proj.shop.stg", schema="raw")}
    )
    manifest["nodes"][OWN] = _node(OWN, schema="dev")
    manifest["nodes"][RPT] = _node(RPT, OWN, "source.proj.shop.stg")
    entry = _failed_with('relation "raw.stg" does not exist', manifest)
    assert "missing_parent" not in entry
    entry = _failed_with('relation "dev.stg" does not exist', manifest)
    assert entry["missing_parent"] == "stg"


def test_authorization_wording_keeps_the_repair_routes():
    entry = _failed_with("Object 'DEV.STG' does not exist or not authorized.")
    assert entry["missing_parent"] == "stg"
    assert [option["kind"] for option in entry["options"]] == [
        "build_parent",
        "project_edit",
    ]


def test_the_parent_build_pointer_names_the_build_target():
    entry = _failed_with('relation "ci.stg" does not exist', build_target="ci")
    assert entry["missing_parent"] == "stg"
    assert entry["build_target"] == "ci"
    assert entry["next"] == "build: dex transform build --target ci"
    assert "dex transform build --target ci" in _option(entry, "build_parent")["how"]


@pytest.mark.parametrize(
    "message",
    [
        'column "stg" does not exist',
        'Referenced column "stg" not found in FROM clause!',
        'column "rpt.stg" does not exist',
    ],
)
def test_a_column_named_like_the_parent_claims_no_missing_parent(message):
    entry = _failed_with(message)
    assert "missing_parent" not in entry
    assert entry["next"] == "repair: transform plan on rpt"


def test_a_hyphenated_schema_qualifier_still_names_the_parent():
    manifest = _manifest()
    manifest["nodes"][OWN] = _node(OWN, schema="analytics-dev")
    entry = _failed_with('relation "analytics-dev.stg" does not exist', manifest)
    assert entry["missing_parent"] == "stg"


def test_a_separately_quoted_namesake_is_not_the_missing_parent():
    manifest = _manifest()
    manifest["nodes"][OWN] = _node(OWN, schema="dev")
    entry = _failed_with('relation "raw"."stg" does not exist', manifest)
    assert "missing_parent" not in entry
    entry = _failed_with('relation "dev"."stg" does not exist', manifest)
    assert entry["missing_parent"] == "stg"


def test_the_parent_build_pointer_shell_quotes_the_target():
    entry = _failed_with('relation "dev.stg" does not exist', build_target="ci dev")
    assert entry["next"] == "build: dex transform build --target 'ci dev'"
    assert (
        "dex transform build --target 'ci dev'" in _option(entry, "build_parent")["how"]
    )


@pytest.mark.parametrize(
    "message",
    [
        'Binder Error: Referenced table "stg" not found!',
        "Name foo not found inside stg at [3:10]",
    ],
)
def test_a_sql_defect_that_names_the_parent_claims_no_missing_parent(message):
    entry = _failed_with(message)
    assert "missing_parent" not in entry
    assert entry["next"] == "repair: transform plan on rpt"


def test_a_namesake_in_another_database_is_not_the_missing_parent():
    manifest = _manifest()
    manifest["nodes"][OWN] = _node(OWN, database="proj", schema="dev")
    entry = _failed_with(
        "Object 'RAW.DEV.STG' does not exist or not authorized.", manifest
    )
    assert "missing_parent" not in entry
    entry = _failed_with(
        "Object 'PROJ.DEV.STG' does not exist or not authorized.", manifest
    )
    assert entry["missing_parent"] == "stg"


def test_an_aliased_parent_is_named_by_its_alias_not_its_model_name():
    manifest = _manifest()
    manifest["nodes"][OWN] = _node(OWN, alias="landed_stg", schema="dev")
    entry = _failed_with('relation "dev.stg" does not exist', manifest)
    assert "missing_parent" not in entry
    entry = _failed_with('relation "dev.landed_stg" does not exist', manifest)
    assert entry["missing_parent"] == "stg"


def test_a_missing_phrase_far_from_the_parent_claims_no_missing_parent():
    entry = _failed_with(
        'relation "other" does not exist\n'
        'LINE 9: select customer_id, shipped_at from "stg"'
    )
    assert "missing_parent" not in entry


def test_a_longer_relation_name_that_ends_in_the_parents_claims_nothing():
    entry = _failed_with("Table with name dim_stg does not exist!")
    assert "missing_parent" not in entry


def test_an_ephemeral_parent_is_not_a_relation_a_dev_build_makes():
    manifest = _manifest()
    manifest["nodes"][OWN] = _node(OWN, config={"materialized": "ephemeral"})
    entry = _failed_with('relation "dev.stg" does not exist', manifest)
    assert "missing_parent" not in entry
    assert entry["next"] == "repair: transform plan on rpt"


def test_clickhouse_unknown_table_expression_identifier_names_the_parent():
    manifest = _manifest()
    manifest["nodes"][OWN] = _node(OWN, schema="dev")
    entry = _failed_with(
        "Unknown table expression identifier 'dev.stg' "
        "in scope SELECT * FROM dev.stg (UNKNOWN_TABLE)",
        manifest,
    )
    assert entry["missing_parent"] == "stg"
    other_schema = _failed_with(
        "Unknown table expression identifier 'raw.stg' "
        "in scope SELECT * FROM raw.stg (UNKNOWN_TABLE)",
        manifest,
    )
    assert "missing_parent" not in other_schema


def test_clickhouse_unknown_table_expression_identifier_ignores_in_scope_parent():
    entry = _failed_with(
        "Unknown table expression identifier 'dev.other' "
        "in scope SELECT * FROM dev.stg (UNKNOWN_TABLE)"
    )
    assert "missing_parent" not in entry
    assert entry["next"] == "repair: transform plan on rpt"


@pytest.mark.parametrize(
    "message",
    [
        "Unknown table expression identifier 'dev.stg-other' "
        "in scope SELECT * FROM dev.stg-other (UNKNOWN_TABLE)",
        "Unknown table expression identifier 'dev.other-stg' "
        "in scope SELECT * FROM dev.other-stg (UNKNOWN_TABLE)",
    ],
)
def test_clickhouse_unknown_table_expression_identifier_rejects_hyphenated_names(
    message,
):
    manifest = _manifest()
    manifest["nodes"][OWN] = _node(OWN, schema="dev")
    entry = _failed_with(message, manifest)
    assert "missing_parent" not in entry
    assert entry["next"] == "repair: transform plan on rpt"


def test_dbt_error_header_folder_claims_no_missing_parent():
    message = (
        "Database Error in model rpt (models/stg/rpt.sql)\n"
        '  relation "raw.pay" does not exist'
    )
    entry = _failed_with(message)
    assert "missing_parent" not in entry
    assert "models/stg/rpt.sql" in entry["message"]
    assert entry["next"] == "repair: transform plan on rpt"


def test_dbt_error_header_still_names_the_missing_parent():
    message = (
        "Database Error in model rpt (models/stg/rpt.sql)\n"
        '  relation "dev.stg" does not exist'
    )
    entry = _failed_with(message)
    assert entry["missing_parent"] == "stg"
