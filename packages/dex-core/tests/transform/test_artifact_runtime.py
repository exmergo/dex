"""Artifact-producer metadata and cross-runtime collision fixture (#862)."""

from __future__ import annotations

import json
from pathlib import Path

import pytest
from tests.transform.test_build_evidence import (
    node,
    write_manifest_nodes,
    write_run_results,
)

from exmergo_dex_core.transform.artifact_runtime import (
    ArtifactCollisionError,
    artifact_directory_label,
    find_snapshot_path_collisions,
    resolve_artifact_dir,
    runtime_artifact_dir,
    sanitize_artifact_directory,
)
from exmergo_dex_core.transform.evidence import build_evidence


def test_sanitize_prefers_path_relative_to_project(tmp_path: Path):
    project = tmp_path / "proj"
    target = project / "target"
    target.mkdir(parents=True)
    assert sanitize_artifact_directory(target, project_root=project) == "target"


def test_sanitize_is_relative_to_the_dbt_project_not_the_repo(tmp_path: Path):
    """The published label is relative to the dbt project, even when that
    project sits under a subdirectory of the repository (#1674)."""

    repo = tmp_path
    project = repo / "analytics"
    target = project / "target" / "dex" / "dbt-1.12.5"
    target.mkdir(parents=True)
    label = sanitize_artifact_directory(target, project_root=project)
    assert label == "target/dex/dbt-1.12.5"
    assert (project / label).resolve() == target.resolve()
    assert not (repo / label).exists()
    assert "analytics" not in Path(label).parts
    assert artifact_directory_label(target, project_root=project) == (
        "target/dex/dbt-1.12.5",
        "dbt_project",
    )


def test_external_artifact_directory_uses_the_directory_name(tmp_path: Path):
    """A path outside the dbt project publishes only its final component
    (#1674). The base is not `dbt_project`, so a script does not look under
    the project for a name that is not there."""

    project = tmp_path / "analytics"
    project.mkdir()
    external = tmp_path / "elsewhere" / "dbt-1.12.5"
    external.mkdir(parents=True)
    label, relative_to = artifact_directory_label(external, project_root=project)
    assert label == "dbt-1.12.5"
    assert relative_to == "directory_name"
    assert sanitize_artifact_directory(external, project_root=project) == label
    assert not (project / label).exists()


def test_sanitize_refuses_credential_like_segments(tmp_path: Path):
    project = tmp_path / "proj"
    project.mkdir()
    bad = project / "secrets" / "target"
    bad.mkdir(parents=True)
    with pytest.raises(ValueError, match="not publishable"):
        sanitize_artifact_directory(bad, project_root=project)


def _plant_directory_as_sql(shared: Path) -> Path:
    """Synthetic collision: snapshot compiled path is a directory, not a file."""
    snap = shared / "run" / "demo" / "snapshots" / "check_row.sql"
    snap.mkdir(parents=True)
    (snap / "nested.sql").write_text("select 1\n", encoding="utf-8")
    return snap


def test_shared_directory_collision_is_detected(tmp_path: Path):
    shared = tmp_path / "target"
    planted = _plant_directory_as_sql(shared)
    found = find_snapshot_path_collisions(shared)
    assert len(found) == 1
    assert found[0].kind == "directory_where_file_expected"
    assert found[0].path.endswith("check_row.sql")
    assert planted.is_dir()


def test_same_runtime_reuse_when_clean(tmp_path: Path):
    shared = tmp_path / "target"
    shared.mkdir()
    (shared / "run_results.json").write_text("{}", encoding="utf-8")
    chosen = resolve_artifact_dir(shared, "dbt-1.10.11")
    assert chosen == shared


def test_collision_isolates_per_runtime_without_deleting(tmp_path: Path):
    shared = tmp_path / "target"
    planted = _plant_directory_as_sql(shared)
    chosen = resolve_artifact_dir(shared, "dbt-1.10.11")
    assert chosen == runtime_artifact_dir(shared, "dbt-1.10.11")
    assert chosen == shared / "dex" / "dbt-1.10.11"
    assert chosen.is_dir()
    assert planted.is_dir()


def test_collision_can_refuse_instead_of_isolating(tmp_path: Path):
    shared = tmp_path / "target"
    _plant_directory_as_sql(shared)
    with pytest.raises(ArtifactCollisionError, match="isolated"):
        resolve_artifact_dir(shared, "dbt-1.10.11", isolate_on_collision=False)


def test_build_evidence_includes_artifact_producer(dbt_project_dir: Path):
    project = dbt_project_dir
    (project / "models" / "staging" / "mart.sql").write_text(
        "select 1 as id\n", encoding="utf-8"
    )
    write_run_results(project, [node("mart")], adapter_version="1.10.11")
    write_manifest_nodes(
        project,
        {
            "model.dex_test.mart": {
                "name": "mart",
                "resource_type": "model",
                "relation_name": '"dev"."main"."mart"',
                "config": {"materialized": "view"},
            }
        },
    )
    manifest_path = project / "target" / "manifest.json"
    doc = json.loads(manifest_path.read_text(encoding="utf-8"))
    doc.setdefault("metadata", {})["project_name"] = "dex_test"
    manifest_path.write_text(json.dumps(doc), encoding="utf-8")

    evidence = build_evidence(project, target="dev", select="mart")
    producer = evidence.invocation["artifact_producer"]
    assert producer["dbt_version"] == "1.11.11"
    assert producer["adapter_version"] == "1.10.11"
    assert producer["target"] == "dev"
    assert producer["artifact_directory"] == "target"
    assert producer["invocation_id"] == "abc-123"
    assert producer["project"] == "dex_test"
