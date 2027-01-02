"""Relation identities in a Maintain baseline are scoped to a current compile."""

from __future__ import annotations

import os
import subprocess
import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from exmergo_dex_core.dbt_project import load as load_project
from exmergo_dex_core.maintain.snapshot import transform_layer
from exmergo_dex_core.storage import FilesystemStore


def _parse(repo):
    result = subprocess.run(  # noqa: S603 - fixed executable, local fixture
        [
            str(Path(sys.executable).with_name("dbt")),
            "parse",
            "--profiles-dir",
            ".",
            "--no-partial-parse",
        ],
        cwd=repo.root,
        capture_output=True,
        text=True,
    )
    assert result.returncode == 0, result.stdout + result.stderr


@pytest.mark.parametrize(
    "changed",
    [
        "dbt_project.yml",
        "profiles.yml",
        "custom/macros/generate_schema_name.sql",
        "snapshots/snap_orders.sql",
        "seeds/schema.yml",
        "external_profile",
    ],
)
def test_relation_inputs_newer_than_manifest_are_not_captured(
    maintain_repo, monkeypatch, tmp_path, changed
):
    repo = maintain_repo
    repo.edit("dbt_project.yml", "name: maintain_test\nmacro-paths: [custom/macros]\n")
    repo.edit("custom/macros/generate_schema_name.sql", "-- macro\n")
    repo.edit("snapshots/snap_orders.sql", "-- snapshot\n")
    repo.edit("seeds/schema.yml", "version: 2\n")
    monkeypatch.delenv("DBT_PROFILES_DIR", raising=False)
    if changed == "external_profile":
        external = tmp_path / "external"
        external.mkdir()
        selected = external / "profiles.yml"
        selected.write_text("maintain_test: {}\n", encoding="utf-8")
        monkeypatch.setenv("DBT_PROFILES_DIR", str(external))
    else:
        selected = repo.root / changed

    generated = datetime.now(UTC) + timedelta(days=1)
    manifest = {
        "metadata": {"generated_at": generated.isoformat()},
        "nodes": {
            "model.maintain_test.stg_orders": {
                "resource_type": "model",
                "package_name": "maintain_test",
                "name": "stg_orders",
                "original_file_path": "models/staging/stg_orders.sql",
                "relation_name": '"warehouse"."old"."stg_orders"',
            }
        },
        "sources": {
            "source.maintain_test.main.orders": {
                "package_name": "maintain_test",
                "source_name": "main",
                "name": "orders",
                "relation_name": '"warehouse"."old"."orders"',
            }
        },
    }

    def capture():
        view = load_project(repo.root)
        view.manifest = manifest
        return transform_layer(view)

    assert capture().model_relations == {"stg_orders": "warehouse.old.stg_orders"}
    assert capture().source_relations == {"main.orders": "warehouse.old.orders"}
    # Deterministic regardless of filesystem timestamp granularity or clock.
    newer = generated.timestamp() + 2
    os.utime(selected, (newer, newer))
    layer = capture()
    assert layer.model_relations == {}
    assert layer.source_relations == {}


def test_schema_drift_uses_compiled_seed_and_snapshot_relations(maintain_repo):
    repo = maintain_repo
    repo.edit("models/marts/orders_semantic.yml", "version: 2\n")
    repo.edit(
        "profiles.yml",
        "maintain_test:\n  target: dev\n  outputs:\n    dev:\n"
        "      type: duckdb\n"
        f"      path: {repo.db_path}\n      schema: analytics\n",
    )
    repo.edit("seeds/orders_seed.csv", "order_id\n1\n")
    repo.edit(
        "snapshots/orders_snapshot.sql",
        "{% snapshot orders_snapshot %}\n"
        "{{ config(target_schema='analytics', unique_key='order_id', "
        "strategy='timestamp', updated_at='ordered_at') }}\n"
        "select * from {{ source('main', 'orders') }}\n"
        "{% endsnapshot %}\n",
    )
    repo.edit("models/read_seed.sql", "select * from {{ ref('orders_seed') }}\n")
    repo.edit(
        "models/read_snapshot.sql", "select * from {{ ref('orders_snapshot') }}\n"
    )
    _parse(repo)
    repo.sql(
        "CREATE SCHEMA analytics",
        "CREATE SCHEMA archive",
        "CREATE TABLE analytics.orders_seed AS SELECT order_id FROM main.orders",
        "CREATE TABLE archive.orders_seed AS SELECT order_id FROM main.orders",
        "CREATE TABLE analytics.orders_snapshot AS SELECT * FROM main.orders",
        "CREATE TABLE archive.orders_snapshot AS SELECT * FROM main.orders",
    )
    rc, payload = repo.dex("explore", "map", "--verify")
    assert rc == 0, payload
    repo.snapshot()
    layer = FilesystemStore(repo.root).load_snapshot().transform_layer
    assert layer is not None
    assert layer.model_relations["orders_seed"] == "warehouse.analytics.orders_seed"
    assert (
        layer.model_relations["orders_snapshot"]
        == "warehouse.analytics.orders_snapshot"
    )
    repo.sql(
        "ALTER TABLE archive.orders_seed ADD COLUMN note VARCHAR",
        "ALTER TABLE analytics.orders_seed ADD COLUMN note VARCHAR",
        "ALTER TABLE archive.orders_snapshot ADD COLUMN note VARCHAR",
        "ALTER TABLE analytics.orders_snapshot ADD COLUMN note VARCHAR",
    )
    rc, payload = repo.dex("maintain", "schema")
    assert rc == 0, payload
    findings = {
        f["identifier"]: f["impacted_models"]
        for f in payload["data"]["findings"]
        if f["code"] == "column_added" and f["column"] == "note"
    }
    assert findings == {
        "warehouse.archive.orders_seed": [],
        "warehouse.analytics.orders_seed": ["orders_seed", "read_seed"],
        "warehouse.archive.orders_snapshot": [],
        "warehouse.analytics.orders_snapshot": ["orders_snapshot", "read_snapshot"],
    }


def test_stale_profile_uses_name_fallback_until_recompiled(maintain_repo, monkeypatch):
    repo = maintain_repo
    monkeypatch.delenv("DBT_PROFILES_DIR", raising=False)
    repo.edit("models/marts/orders_semantic.yml", "version: 2\n")
    repo.sql(
        "CREATE SCHEMA old_target",
        "CREATE SCHEMA new_target",
        "CREATE TABLE old_target.stg_orders AS SELECT * FROM main.orders",
        "CREATE TABLE new_target.stg_orders AS SELECT * FROM main.orders",
    )

    def write_profile(schema):
        repo.edit(
            "profiles.yml",
            "maintain_test:\n  target: dev\n  outputs:\n    dev:\n"
            "      type: duckdb\n"
            f"      path: {repo.db_path}\n      schema: {schema}\n",
        )

    write_profile("old_target")
    _parse(repo)
    rc, payload = repo.dex("explore", "map", "--verify")
    assert rc == 0, payload
    repo.snapshot()
    store = FilesystemStore(repo.root)
    assert store.load_snapshot().transform_layer.model_relations["stg_orders"] == (
        "warehouse.old_target.stg_orders"
    )
    generated_at = datetime.fromisoformat(
        load_project(repo.root)
        .manifest["metadata"]["generated_at"]
        .replace("Z", "+00:00")
    ).timestamp()
    write_profile("new_target")
    profile = repo.root / "profiles.yml"
    os.utime(profile, (generated_at + 2, generated_at + 2))
    repo.snapshot()
    assert store.load_snapshot().transform_layer.model_relations == {}
    repo.sql("ALTER TABLE new_target.stg_orders ADD COLUMN note VARCHAR")
    rc, payload = repo.dex("maintain", "schema")
    assert rc == 0, payload
    [added] = [
        f
        for f in payload["data"]["findings"]
        if f["code"] == "column_added" and f["column"] == "note"
    ]
    assert added["identifier"] == "warehouse.new_target.stg_orders"
    assert added["impacted_models"] == ["stg_orders"]

    # Restore a normal mtime before the real recompile; edited content stays.
    os.utime(profile, (generated_at, generated_at))
    _parse(repo)
    rc, payload = repo.dex("explore", "map", "--verify")
    assert rc == 0, payload
    repo.snapshot()
    assert store.load_snapshot().transform_layer.model_relations["stg_orders"] == (
        "warehouse.new_target.stg_orders"
    )
    repo.sql(
        "ALTER TABLE old_target.stg_orders ADD COLUMN device VARCHAR",
        "ALTER TABLE new_target.stg_orders ADD COLUMN device VARCHAR",
    )
    rc, payload = repo.dex("maintain", "schema")
    assert rc == 0, payload
    assert {
        f["identifier"]: f["impacted_models"]
        for f in payload["data"]["findings"]
        if f["code"] == "column_added" and f["column"] == "device"
    } == {
        "warehouse.old_target.stg_orders": [],
        "warehouse.new_target.stg_orders": ["stg_orders"],
    }


@pytest.mark.parametrize(
    "kind,path", [("seed", "seeds/orders.csv"), ("snapshot", "snapshots/orders.sql")]
)
def test_seed_and_snapshot_capture_is_root_scoped(maintain_repo, kind, path):
    maintain_repo.edit(path, "-- local node\n")
    view = load_project(maintain_repo.root)
    root_id = f"{kind}.maintain_test.orders"
    view.manifest = {
        "nodes": {
            f"{kind}.dependency.orders": {
                "resource_type": kind,
                "package_name": "dependency",
                "name": "orders",
                "original_file_path": path,
                "relation_name": '"warehouse"."archive"."orders"',
            },
            root_id: {
                "resource_type": kind,
                "package_name": "maintain_test",
                "name": "orders",
                "original_file_path": path,
                "relation_name": '"warehouse"."main"."orders"',
            },
        }
    }
    assert transform_layer(view).model_relations == {"orders": "warehouse.main.orders"}
    del view.manifest["nodes"][root_id]
    assert not transform_layer(view).model_relations
