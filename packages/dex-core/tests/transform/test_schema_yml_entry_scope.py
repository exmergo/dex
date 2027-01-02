"""A schema_yml edit requires and marks only the entries it changed (#2215)."""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from pathlib import Path

from exmergo_dex_core import host
from exmergo_dex_core.cli import main
from exmergo_dex_core.edits import EditOp
from exmergo_dex_core.engine import DexEngine
from exmergo_dex_core.maintain.drift import DriftFinding
from exmergo_dex_core.transform import finding_attribution as attr
from exmergo_dex_core.transform import prerequisites
from exmergo_dex_core.transform.evidence import (
    BuildOutcome,
    build_evidence,
    required_nodes,
)
from exmergo_dex_core.transform.plans import EditKind, PlanEdit, TransformPlan
from exmergo_dex_core.transform.portable import plan_document


def _load_plan(engine: DexEngine, result) -> TransformPlan:
    return engine.require_full_store("test").load_plan(result.plan_id)


def _write_artifacts(
    project: Path,
    nodes: dict[str, dict],
    results: list[dict],
    *,
    project_name: str = "dex_test",
) -> None:
    target = project / "target"
    target.mkdir(exist_ok=True)
    compiled_at = datetime.now(UTC) + timedelta(minutes=1)
    (target / "manifest.json").write_text(
        json.dumps(
            {
                "metadata": {
                    "generated_at": compiled_at.isoformat(),
                    "project_name": project_name,
                },
                "nodes": nodes,
            }
        ),
        encoding="utf-8",
    )
    (target / "run_results.json").write_text(
        json.dumps(
            {
                "metadata": {
                    "invocation_id": "inv-2215",
                    "dbt_version": "1.11.11",
                    "generated_at": compiled_at.isoformat(),
                },
                "results": results,
            }
        ),
        encoding="utf-8",
    )


def _staging_yaml(orders_extra: str = "", sessions_extra: str = "") -> str:
    return (
        "version: 2\n"
        "models:\n"
        "  - name: stg_orders\n"
        "    description: Staging orders.\n"
        f"{orders_extra}"
        "  - name: stg_sessions\n"
        "    description: Staging sessions.\n"
        f"{sessions_extra}"
        "  - name: stg_customers\n"
        "    description: Staging customers.\n"
    )


def test_single_entry_yaml_edit_requires_only_changed_model_and_validates(
    dbt_project_dir: Path,
) -> None:
    repo, project = dbt_project_dir.parent, dbt_project_dir
    for name in ("stg_orders", "stg_sessions", "stg_customers"):
        (project / "models" / "staging" / f"{name}.sql").write_text(
            "select 1 as id\n", encoding="utf-8"
        )
    (project / "models" / "staging" / "_staging.yml").write_text(
        _staging_yaml(), encoding="utf-8"
    )

    updated_yaml = _staging_yaml(
        orders_extra="    columns:\n      - name: id\n        tests: [not_null]\n"
    )
    with DexEngine.from_repo(str(repo), confirmed=True) as engine:
        stored = _load_plan(
            engine,
            engine.plan(
                "add not_null to stg_orders",
                edits=[
                    PlanEdit(
                        path="models/staging/_staging.yml",
                        new_content=updated_yaml,
                        op=EditOp.UPSERT,
                        kind=EditKind.SCHEMA_YML,
                    )
                ],
                no_parse=True,
            ),
        )
        exported = engine.export_plan(stored.plan_id)
        engine.apply(stored.plan_id)

    # Host contract, stored plan, and portable plan document all agree after apply.
    req_stored, basis_stored, undet_stored = required_nodes(list(stored.edits), project)
    portable_edits = [e.as_edit() for e in exported.plan.edits]
    req_portable, basis_portable, undet_portable = host.required_nodes(
        portable_edits, project
    )

    assert list(req_stored) == ["stg_orders"]
    assert undet_stored is False
    assert list(req_portable) == ["stg_orders"]
    assert undet_portable is False
    assert basis_stored == basis_portable

    manifest_nodes = {
        f"model.dex_test.{name}": {
            "name": name,
            "package_name": "dex_test",
            "resource_type": "model",
            "original_file_path": f"models/staging/{name}.sql",
            "patch_path": "dex_test://models/staging/_staging.yml",
            "relation_name": f'"dev"."main"."{name}"',
            "config": {"materialized": "view"},
            "depends_on": {"nodes": []},
        }
        for name in ("stg_orders", "stg_sessions", "stg_customers")
    }
    _write_artifacts(
        project,
        manifest_nodes,
        [{"unique_id": "model.dex_test.stg_orders", "status": "success"}],
    )

    ev_stored = build_evidence(
        project, target="dev", select="stg_orders", edits=list(stored.edits)
    )
    ev_portable = build_evidence(
        project, target="dev", select="stg_orders", edits=portable_edits
    )
    assert ev_stored.outcome is BuildOutcome.VALIDATED
    assert ev_stored.coverage.required == ["stg_orders"]
    assert ev_portable.outcome is BuildOutcome.VALIDATED
    assert ev_portable.coverage.required == ["stg_orders"]


def test_preexisting_sibling_failure_is_independent_and_lineage_marks_outside(
    dbt_project_dir: Path, capsys
) -> None:
    repo, project = dbt_project_dir.parent, dbt_project_dir
    for name in ("stg_orders", "stg_sessions"):
        (project / "models" / "staging" / f"{name}.sql").write_text(
            "select 1 as id\n", encoding="utf-8"
        )
    (project / "models" / "staging" / "_staging.yml").write_text(
        _staging_yaml(), encoding="utf-8"
    )
    updated_yaml = _staging_yaml(
        orders_extra="    columns:\n      - name: id\n        tests: [not_null]\n"
    )
    with DexEngine.from_repo(str(repo), confirmed=True) as engine:
        stored = _load_plan(
            engine,
            engine.plan(
                "add not_null to stg_orders",
                edits=[
                    PlanEdit(
                        path="models/staging/_staging.yml",
                        new_content=updated_yaml,
                        op=EditOp.UPSERT,
                        kind=EditKind.SCHEMA_YML,
                    )
                ],
                no_parse=True,
            ),
        )
        exported = engine.export_plan(stored.plan_id)

    manifest = {
        "metadata": {
            "generated_at": (datetime.now(UTC) + timedelta(minutes=1)).isoformat(),
            "project_name": "dex_test",
        },
        "nodes": {
            "model.dex_test.stg_orders": {
                "name": "stg_orders",
                "package_name": "dex_test",
                "resource_type": "model",
                "original_file_path": "models/staging/stg_orders.sql",
                "patch_path": "dex_test://models/staging/_staging.yml",
                "depends_on": {"nodes": []},
            },
            "model.dex_test.stg_sessions": {
                "name": "stg_sessions",
                "package_name": "dex_test",
                "resource_type": "model",
                "original_file_path": "models/staging/stg_sessions.sql",
                "patch_path": "dex_test://models/staging/_staging.yml",
                "depends_on": {"nodes": []},
            },
            "test.dex_test.not_null_stg_sessions_id": {
                "name": "not_null_stg_sessions_id",
                "package_name": "dex_test",
                "resource_type": "test",
                "original_file_path": "models/staging/_staging.yml",
                "depends_on": {"nodes": ["model.dex_test.stg_sessions"]},
            },
        },
    }
    _write_artifacts(project, manifest["nodes"], [])

    req, _, _ = required_nodes(list(stored.edits), project)
    diag = prerequisites.diagnose(
        [("test.dex_test.not_null_stg_sessions_id", "fail", "1 failure")],
        manifest,
        required=list(req),
        edits=list(stored.edits),
    )
    assert diag[0]["plan_relation"] == "independent"

    reach = attr.plan_reach(stored.edits, manifest)
    assert reach.edited == {"stg_orders"}
    assert reach.reached == {"stg_orders"}
    finding = DriftFinding(
        axis="join_contract",
        code="join_no_match",
        identifier="stg_sessions",
        severity="high",
        detail="d",
    )
    judged = attr.classify(finding, None, reach)
    assert (judged.attribution, judged.basis) == ("existing", "lineage")

    # explore lineage --for-plan and --for-plan-file agree.
    plan_file = repo / "plan.json"
    plan_file.write_text(exported.plan.model_dump_json(), encoding="utf-8")

    rc1 = main(
        ["--repo-root", str(repo), "explore", "lineage", "--for-plan", stored.plan_id]
    )
    out1 = json.loads(capsys.readouterr().out)
    assert rc1 == 0, out1
    roles1 = {n["id"]: n["plan"]["role"] for n in out1["data"]["nodes"]}
    assert roles1["model.dex_test.stg_orders"] == "edited"
    assert roles1["model.dex_test.stg_sessions"] == "outside"

    rc2 = main(
        [
            "--repo-root",
            str(repo),
            "explore",
            "lineage",
            "--for-plan-file",
            str(plan_file),
        ]
    )
    out2 = json.loads(capsys.readouterr().out)
    assert rc2 == 0, out2
    roles2 = {n["id"]: n["plan"]["role"] for n in out2["data"]["nodes"]}
    assert roles2 == roles1


def test_two_changed_entries_and_removed_entry_where_model_still_exists(
    dbt_project_dir: Path,
) -> None:
    repo, project = dbt_project_dir.parent, dbt_project_dir
    for name in ("stg_orders", "stg_sessions", "stg_customers"):
        (project / "models" / "staging" / f"{name}.sql").write_text(
            "select 1 as id\n", encoding="utf-8"
        )
    (project / "models" / "staging" / "_staging.yml").write_text(
        _staging_yaml(), encoding="utf-8"
    )

    two_changed = _staging_yaml(
        orders_extra="    columns: [{name: id}]\n",
        sessions_extra="    columns: [{name: id}]\n",
    )
    with DexEngine.from_repo(str(repo), confirmed=True) as engine:
        p_two = _load_plan(
            engine,
            engine.plan(
                "change two entries",
                edits=[
                    PlanEdit(
                        path="models/staging/_staging.yml",
                        new_content=two_changed,
                        op=EditOp.UPSERT,
                        kind=EditKind.SCHEMA_YML,
                    )
                ],
                no_parse=True,
            ),
        )
    req_two, _, _ = required_nodes(list(p_two.edits), project)
    assert list(req_two) == ["stg_orders", "stg_sessions"]

    removed_two = (
        "version: 2\n"
        "models:\n"
        "  - name: stg_customers\n"
        "    description: Staging customers.\n"
    )
    with DexEngine.from_repo(str(repo), confirmed=True) as engine:
        p_rem = _load_plan(
            engine,
            engine.plan(
                "drop stg_orders entry and delete stg_sessions",
                edits=[
                    PlanEdit(
                        path="models/staging/stg_sessions.sql",
                        op=EditOp.DELETE,
                        kind=EditKind.MODEL_SQL,
                    ),
                    PlanEdit(
                        path="models/staging/_staging.yml",
                        new_content=removed_two,
                        op=EditOp.UPSERT,
                        kind=EditKind.SCHEMA_YML,
                    ),
                ],
                no_parse=True,
            ),
        )
    req_rem, _, undet_rem = required_nodes(list(p_rem.edits), project)
    assert list(req_rem) == ["stg_orders"]
    assert undet_rem is False


def test_package_model_at_same_relative_path_is_never_edited_or_required(
    dbt_project_dir: Path,
) -> None:
    repo, project = dbt_project_dir.parent, dbt_project_dir
    (project / "models" / "staging" / "stg_orders.sql").write_text(
        "select 1 as id\n", encoding="utf-8"
    )
    (project / "models" / "staging" / "_staging.yml").write_text(
        "version: 2\nmodels:\n  - name: stg_orders\n", encoding="utf-8"
    )
    pkg_dir = project / "dbt_packages" / "ext_pkg" / "models" / "staging"
    pkg_dir.mkdir(parents=True)
    (pkg_dir / "_staging.yml").write_text(
        "version: 2\nmodels:\n  - name: pkg_orders\n", encoding="utf-8"
    )

    with DexEngine.from_repo(str(repo), confirmed=True) as engine:
        stored = _load_plan(
            engine,
            engine.plan(
                "update stg_orders",
                edits=[
                    PlanEdit(
                        path="models/staging/_staging.yml",
                        new_content=(
                            "version: 2\nmodels:\n"
                            "  - name: stg_orders\n    description: New.\n"
                        ),
                        op=EditOp.UPSERT,
                        kind=EditKind.SCHEMA_YML,
                    )
                ],
                no_parse=True,
            ),
        )

    req, _, _ = required_nodes(list(stored.edits), project)
    assert list(req) == ["stg_orders"]

    manifest = {
        "metadata": {"project_name": "dex_test"},
        "nodes": {
            "model.dex_test.stg_orders": {
                "name": "stg_orders",
                "package_name": "dex_test",
                "resource_type": "model",
                "original_file_path": "models/staging/stg_orders.sql",
                "patch_path": "dex_test://models/staging/_staging.yml",
                "depends_on": {"nodes": []},
            },
            "model.ext_pkg.pkg_orders": {
                "name": "pkg_orders",
                "package_name": "ext_pkg",
                "resource_type": "model",
                "original_file_path": "models/staging/pkg_orders.sql",
                "patch_path": "ext_pkg://models/staging/_staging.yml",
                "depends_on": {"nodes": []},
            },
            "model.ext_pkg.stg_orders": {
                "name": "stg_orders",
                "package_name": "ext_pkg",
                "resource_type": "model",
                "original_file_path": "models/staging/stg_orders.sql",
                "patch_path": "ext_pkg://models/staging/_staging.yml",
                "depends_on": {"nodes": []},
            },
        },
    }
    reach = attr.plan_reach(stored.edits, manifest)
    assert reach.roots == {"model.dex_test.stg_orders"}
    assert reach.edited == {"stg_orders"}
    assert "pkg_orders" not in (reach.reached or set())

    legacy_edit = PlanEdit(
        path="models/staging/_staging.yml",
        new_content=(
            "version: 2\nmodels:\n  - name: stg_orders\n    description: New.\n"
        ),
        op=EditOp.UPSERT,
        kind=EditKind.SCHEMA_YML,
        old_content_hash="a" * 64,
    )
    legacy_reach = attr.plan_reach([legacy_edit], manifest)
    assert legacy_reach.roots == {"model.dex_test.stg_orders"}


def test_comments_or_key_order_only_requires_no_node_and_legacy_fallback_states_basis(
    dbt_project_dir: Path, capsys
) -> None:
    repo, project = dbt_project_dir.parent, dbt_project_dir
    for name in ("stg_orders", "stg_sessions"):
        (project / "models" / "staging" / f"{name}.sql").write_text(
            "select 1 as id\n", encoding="utf-8"
        )
    (project / "models" / "staging" / "_staging.yml").write_text(
        (
            "version: 2\nmodels:\n"
            "  - name: stg_orders\n    description: Orders.\n"
            "  - name: stg_sessions\n    description: Sessions.\n"
        ),
        encoding="utf-8",
    )

    reordered = (
        "# formatting and key order only\n"
        "models:\n"
        "  - description: Orders.\n"
        "    name: stg_orders\n"
        "  - description: Sessions.\n"
        "    name: stg_sessions\n"
        "version: 2\n"
    )
    with DexEngine.from_repo(str(repo), confirmed=True) as engine:
        stored = _load_plan(
            engine,
            engine.plan(
                "reorder keys and add comment",
                edits=[
                    PlanEdit(
                        path="models/staging/_staging.yml",
                        new_content=reordered,
                        op=EditOp.UPSERT,
                        kind=EditKind.SCHEMA_YML,
                    )
                ],
                no_parse=True,
            ),
        )

    req, basis, undetermined = required_nodes(list(stored.edits), project)
    assert list(req) == []
    assert undetermined is False
    assert any("comment" in b or "key order" in b for b in basis), basis

    manifest_nodes = {
        f"model.dex_test.{name}": {
            "name": name,
            "package_name": "dex_test",
            "resource_type": "model",
            "original_file_path": f"models/staging/{name}.sql",
            "patch_path": "dex_test://models/staging/_staging.yml",
            "depends_on": {"nodes": []},
        }
        for name in ("stg_orders", "stg_sessions")
    }
    _write_artifacts(project, manifest_nodes, [])
    rc = main(
        ["--repo-root", str(repo), "explore", "lineage", "--for-plan", stored.plan_id]
    )
    out = json.loads(capsys.readouterr().out)
    assert rc == 0, out
    assert out["data"]["plan"]["reach"]["bounded"] is True
    assert all(n["plan"]["role"] == "outside" for n in out["data"]["nodes"])

    raw = stored.model_dump(mode="json")
    for edit in raw["edits"]:
        edit.pop("changed_entries", None)
    legacy = TransformPlan.model_validate(raw)
    legacy_doc = plan_document(legacy)
    req_leg, basis_leg, undet_leg = required_nodes(list(legacy.edits), project)
    req_leg_doc, basis_leg_doc, _ = host.required_nodes(
        [e.as_edit() for e in legacy_doc.edits], project
    )
    assert list(req_leg) == ["stg_orders", "stg_sessions"]
    assert list(req_leg_doc) == ["stg_orders", "stg_sessions"]
    assert undet_leg is False
    assert any("fallback" in b or "whole file" in b for b in basis_leg), basis_leg
    assert basis_leg == basis_leg_doc
