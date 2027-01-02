"""maintain schema: structural drift from metadata, traced to models and metrics."""

from __future__ import annotations

from exmergo_dex_core.maintain.snapshot import SourceTable, TransformLayer
from exmergo_dex_core.storage import FilesystemStore


def _by_code(payload: dict) -> dict[str, list[dict]]:
    grouped: dict[str, list[dict]] = {}
    for finding in payload["data"]["findings"]:
        grouped.setdefault(finding["code"], []).append(finding)
    return grouped


def test_clean_warehouse_reports_no_drift(maintain_repo):
    maintain_repo.snapshot()
    rc, payload = maintain_repo.dex("maintain", "schema")
    assert rc == 0 and payload["status"] == "ok"
    assert payload["data"]["finding_count"] == 0
    assert payload["data"]["axes_run"] == ["schema"]


def test_dropped_relation_does_not_resurrect_as_a_false_table_dropped(maintain_repo):
    """#149: explore map's carry-forward must not resurrect a relation
    deleted from the warehouse; maintain snapshot then correctly excludes it
    from the baseline too, so maintain check reports no false table_dropped
    for something the operator deliberately removed (outside dex, mirroring
    a dbt run-operation)."""

    maintain_repo.snapshot()  # baseline: customers/orders/stg_orders all present

    maintain_repo.sql("DROP TABLE customers")

    # Re-map: the buggy carry-forward would resurrect `customers` here.
    rc, payload = maintain_repo.dex("explore", "map")
    assert rc == 0 and payload["status"] == "ok"
    assert payload["data"]["dropped_count"] == 1

    maintain_repo.snapshot()  # re-pin: must not include the resurrected ghost

    _rc, payload = maintain_repo.dex("maintain", "schema")
    by_code = _by_code(payload)
    assert "table_dropped" not in by_code


def test_schema_requires_a_snapshot(maintain_repo):
    rc, payload = maintain_repo.dex("maintain", "schema")
    assert rc == 1 and payload["status"] == "error"
    assert "maintain snapshot" in payload["errors"][0]


def test_induced_column_drift_is_detected_and_traced(maintain_repo):
    maintain_repo.snapshot()
    maintain_repo.sql(
        "ALTER TABLE customers ADD COLUMN phone VARCHAR",
        "ALTER TABLE customers DROP COLUMN email",
        "ALTER TABLE orders ALTER amount TYPE VARCHAR",
    )

    rc, payload = maintain_repo.dex("maintain", "schema")
    assert rc == 0 and payload["status"] == "ok"
    by_code = _by_code(payload)

    added = by_code["column_added"][0]
    assert added["identifier"].endswith(".customers") and added["column"] == "phone"
    assert added["severity"] == "low"

    dropped = by_code["column_dropped"][0]
    assert dropped["column"] == "email" and dropped["severity"] == "high"

    # email (VARCHAR) out, phone (VARCHAR) in: metadata cannot tell a rename
    # from a drop+add, so the possibility is surfaced as a hint.
    rename = by_code["possible_rename"][0]
    assert rename["data"] == {"renamed_from": "email", "renamed_to": "phone"}

    retyped = by_code["column_retyped"][0]
    assert retyped["identifier"].endswith(".orders") and retyped["column"] == "amount"
    assert retyped["data"]["type_before"] == "DOUBLE"
    # amount feeds stg_orders, whose measure order_amount feeds revenue; the
    # count-based order_volume is untouched by an amount change.
    assert retyped["impacted_models"] == ["stg_orders"]
    assert retyped["impacted_metrics"] == ["revenue"]

    # Ranked by severity: every high finding before the low ones.
    severities = [f["severity"] for f in payload["data"]["findings"]]
    assert severities == sorted(severities, key=["high", "medium", "low"].index)

    # The report is persisted for reconcile.
    report = FilesystemStore(maintain_repo.root).load_drift()
    assert {f.code for f in report.axes["schema"].findings} >= {
        "column_added",
        "column_dropped",
        "column_retyped",
    }


def test_schema_drift_traces_only_the_declared_source_schema(maintain_repo):
    maintain_repo.sql(
        "CREATE SCHEMA archive",
        "CREATE TABLE archive.orders AS SELECT * FROM main.orders",
    )
    # The source call's logical name is not its physical schema.
    maintain_repo.edit(
        "models/staging/_dex_sources.yml",
        "version: 2\nsources:\n  - name: live\n    schema: main\n"
        "    tables:\n      - name: orders\n",
    )
    maintain_repo.edit(
        "models/staging/stg_orders.sql",
        "select * from {{ source('live', 'orders') }}\n",
    )
    rc, payload = maintain_repo.dex("explore", "map", "--verify")
    assert rc == 0, payload
    maintain_repo.snapshot()
    maintain_repo.sql(
        "ALTER TABLE archive.orders ALTER amount TYPE VARCHAR",
        "ALTER TABLE main.orders ALTER amount TYPE VARCHAR",
    )
    rc, payload = maintain_repo.dex("maintain", "schema")
    assert rc == 0, payload
    findings = {
        f["identifier"]: f
        for f in _by_code(payload)["column_retyped"]
        if f["column"] == "amount"
    }
    assert findings["warehouse.archive.orders"]["impacted_models"] == []
    assert findings["warehouse.archive.orders"]["impacted_metrics"] == []
    assert findings["warehouse.main.orders"]["impacted_models"] == ["stg_orders"]
    assert findings["warehouse.main.orders"]["impacted_metrics"] == ["revenue"]


def test_schema_drift_uses_compiled_relations_for_same_named_models_and_sources(
    maintain_repo,
):
    import subprocess
    import sys
    from pathlib import Path

    maintain_repo.sql(
        "CREATE SCHEMA archive",
        "CREATE TABLE archive.orders AS SELECT * FROM main.orders",
    )
    maintain_repo.edit(
        "models/staging/_dex_sources.yml",
        "version: 2\nsources:\n  - name: live\n    schema: main\n"
        "    tables:\n      - name: orders\n"
        "  - name: historical\n    schema: archive\n"
        "    tables:\n      - name: orders\n",
    )
    maintain_repo.edit(
        "models/staging/stg_orders.sql",
        "select * from {{ source('live', 'orders') }}\n",
    )
    maintain_repo.edit(
        "models/staging/stg_archive.sql",
        "select * from {{ source('historical', 'orders') }}\n",
    )
    maintain_repo.edit(
        "models/staging/orders.sql",
        "select * from {{ ref('stg_archive') }}\n",
    )
    maintain_repo.edit(
        "profiles.yml",
        "maintain_test:\n  target: dev\n  outputs:\n    dev:\n"
        "      type: duckdb\n"
        f"      path: {maintain_repo.db_path}\n      schema: analytics\n",
    )
    maintain_repo.edit(
        "dbt_project.yml",
        "name: maintain_test\nversion: '1.0.0'\nprofile: maintain_test\n"
        "models:\n  +materialized: table\n",
    )
    # This fixture's semantic definitions do not include dbt's time spine.
    maintain_repo.edit("models/marts/orders_semantic.yml", "version: 2\n")
    result = subprocess.run(  # noqa: S603 - fixed executable and local test project
        [str(Path(sys.executable).with_name("dbt")), "run", "--profiles-dir", "."],
        cwd=maintain_repo.root,
        capture_output=True,
        text=True,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    rc, payload = maintain_repo.dex("explore", "map", "--verify")
    assert rc == 0, payload
    maintain_repo.snapshot()
    maintain_repo.sql(
        "ALTER TABLE main.orders ADD COLUMN device VARCHAR",
        "ALTER TABLE archive.orders ADD COLUMN device VARCHAR",
        "ALTER TABLE analytics.orders ADD COLUMN device VARCHAR",
    )
    rc, payload = maintain_repo.dex("maintain", "schema")
    assert rc == 0, payload
    findings = {
        f["identifier"]: f["impacted_models"]
        for f in _by_code(payload)["column_added"]
        if f["column"] == "device"
    }
    assert findings == {
        "warehouse.main.orders": ["stg_orders"],
        "warehouse.archive.orders": ["orders", "stg_archive"],
        "warehouse.analytics.orders": ["orders"],
    }


def test_impact_lookup_distinguishes_database_and_physical_aliases():
    from exmergo_dex_core.maintain.drift import DriftFinding, annotate_impacts
    from exmergo_dex_core.maintain.snapshot import Snapshot

    snap = Snapshot(
        created_at="2026-01-01T00:00:00+00:00",
        transform_layer=TransformLayer(
            models=["consumer", "read_archive"],
            model_sources={
                "consumer": ["live.sessions"],
                "read_archive": ["archive.sessions"],
            },
            source_relations={
                "live.sessions": "current.raw.session_events",
                "archive.sessions": "history.raw.session_events",
            },
            model_relations={
                "consumer": "current.analytics.sessions",
                "read_archive": "history.analytics.sessions",
            },
        ),
    )
    findings = [
        DriftFinding(
            axis="schema",
            code="column_added",
            identifier=relation,
            column="new_col",
            detail="column added",
        )
        for relation in (
            "current.raw.session_events",
            "history.raw.session_events",
            "current.analytics.sessions",
            "history.analytics.sessions",
            "other.raw.session_events",
        )
    ]
    annotate_impacts(findings, snap)
    assert [finding.impacted_models for finding in findings] == [
        ["consumer"],
        ["read_archive"],
        ["consumer"],
        ["read_archive"],
        [],
    ]


def test_logical_model_change_keeps_dependents_and_metrics():
    from exmergo_dex_core.maintain.drift import (
        DriftFinding,
        annotate_impacts,
        transform_drift,
    )
    from exmergo_dex_core.maintain.snapshot import (
        MetricDef,
        SemanticLayer,
        SemanticModelDef,
        Snapshot,
    )

    layer = TransformLayer(
        models=["orders", "downstream", "unrelated"],
        files={"models/orders.sql": "old"},
        model_paths={"orders": "models/orders.sql"},
        model_refs={"downstream": ["orders"]},
        model_relations={
            "orders": "warehouse.analytics.orders",
            "downstream": "warehouse.analytics.downstream",
            "unrelated": "warehouse.other.orders",
        },
    )
    snap = Snapshot(
        created_at="2026-01-01T00:00:00+00:00",
        transform_layer=layer,
        semantic_layer=SemanticLayer(
            semantic_models=[
                SemanticModelDef(
                    name="order_metrics",
                    content_sha256="hash",
                    model_ref="downstream",
                    measures={"amount": "total"},
                ),
            ],
            metrics=[
                MetricDef(
                    name="revenue", content_sha256="hash", input_measures=["amount"]
                ),
            ],
        ),
    )
    current = layer.model_copy(update={"files": {"models/orders.sql": "new"}})
    findings = transform_drift(current, snap)
    assert [finding.code for finding in findings] == ["model_changed"]
    physical = DriftFinding(
        axis="schema",
        code="column_added",
        identifier="warehouse.other.orders",
        detail="column added",
    )
    annotate_impacts([*findings, physical], snap)
    assert findings[0].impacted_models == ["downstream", "orders"]
    assert findings[0].impacted_metrics == ["revenue"]
    assert physical.impacted_models == ["unrelated"]
    assert physical.impacted_metrics == []


def test_unresolved_source_schema_retains_name_fallback():
    from exmergo_dex_core.maintain.drift import DriftFinding, annotate_impacts
    from exmergo_dex_core.maintain.snapshot import Snapshot

    snap = Snapshot(
        created_at="2026-01-01T00:00:00+00:00",
        transform_layer=TransformLayer(
            models=["reader"],
            model_sources={"reader": ["raw.orders"]},
            sources=[
                SourceTable(
                    source_name="raw",
                    table="orders",
                    schema_name="{{ target.schema }}",
                )
            ],
        ),
    )
    finding = DriftFinding(
        axis="schema",
        code="column_added",
        identifier="warehouse.main.orders",
        detail="column added",
    )
    annotate_impacts([finding], snap)
    assert finding.impacted_models == ["reader"]


def test_manifest_package_source_does_not_replace_root_identity(maintain_repo):
    from exmergo_dex_core.dbt_project import load as load_project
    from exmergo_dex_core.maintain.snapshot import transform_layer

    view = load_project(maintain_repo.root)
    view.manifest = {
        "sources": {
            "source.maintain_test.main.orders": {
                "source_name": "main",
                "name": "orders",
                "package_name": "maintain_test",
                "relation_name": '"warehouse"."main"."orders"',
            },
            "source.dependency.main.orders": {
                "source_name": "main",
                "name": "orders",
                "package_name": "dependency",
                "relation_name": '"warehouse"."archive"."orders"',
            },
        },
    }
    assert (
        transform_layer(view).source_relations["main.orders"] == "warehouse.main.orders"
    )
    # A dependency alone does not establish a root-project relation.
    del view.manifest["sources"]["source.maintain_test.main.orders"]
    assert "main.orders" not in transform_layer(view).source_relations


def test_manifest_package_model_does_not_replace_root_identity(maintain_repo):
    from exmergo_dex_core.dbt_project import load as load_project
    from exmergo_dex_core.maintain.snapshot import transform_layer

    view = load_project(maintain_repo.root)
    view.manifest = {
        "nodes": {
            "model.dependency.stg_orders": {
                "resource_type": "model",
                "name": "stg_orders",
                "package_name": "dependency",
                "original_file_path": "models/stg_orders.sql",
                "relation_name": '"warehouse"."archive"."stg_orders"',
            },
            "model.maintain_test.stg_orders": {
                "resource_type": "model",
                "name": "stg_orders",
                "package_name": "maintain_test",
                "original_file_path": "models/staging/stg_orders.sql",
                "relation_name": '"warehouse"."main"."stg_orders"',
            },
        },
    }
    assert (
        transform_layer(view).model_relations["stg_orders"]
        == "warehouse.main.stg_orders"
    )
    del view.manifest["nodes"]["model.maintain_test.stg_orders"]
    assert "stg_orders" not in transform_layer(view).model_relations


def test_selective_model_advance_updates_only_selected_physical_identity():
    from exmergo_dex_core.maintain.advance import advance_models
    from exmergo_dex_core.maintain.drift import DriftFinding, annotate_impacts
    from exmergo_dex_core.maintain.snapshot import Snapshot

    before = TransformLayer(
        models=["orders", "other"],
        model_relations={
            "orders": "warehouse.old.orders",
            "other": "warehouse.old.other",
        },
    )
    current = before.model_copy(
        update={
            "model_relations": {
                "orders": "warehouse.new.orders",
                "other": "warehouse.new.other",
            }
        }
    )
    after = advance_models(before, current, {"orders"})
    assert after is not None
    assert after.model_relations == {
        "orders": "warehouse.new.orders",
        "other": "warehouse.old.other",
    }
    snap = Snapshot(created_at="2026-01-01T00:00:00+00:00", transform_layer=after)
    findings = [
        DriftFinding(
            axis="schema", code="column_added", identifier=relation, detail="added"
        )
        for relation in ("warehouse.old.orders", "warehouse.new.orders")
    ]
    annotate_impacts(findings, snap)
    assert [finding.impacted_models for finding in findings] == [[], ["orders"]]
    no_compiled_id = current.model_copy(
        update={"model_relations": {"other": "warehouse.new.other"}}
    )
    after = advance_models(before, no_compiled_id, {"orders"})
    assert after is not None
    assert after.model_relations == {"other": "warehouse.old.other"}
    assert before.model_relations["orders"] == "warehouse.old.orders"


def test_selective_snapshot_advance_traces_recompiled_relation(maintain_repo):
    import subprocess
    import sys
    from pathlib import Path

    from exmergo_dex_core.storage import FilesystemStore

    repo = maintain_repo
    repo.sql(
        "CREATE SCHEMA main_old",
        "CREATE SCHEMA main_new",
        "CREATE TABLE main_old.stg_orders AS SELECT * FROM main.orders",
        "CREATE TABLE main_new.stg_orders AS SELECT * FROM main.orders",
    )
    repo.edit(
        "profiles.yml",
        "maintain_test:\n  target: dev\n  outputs:\n    dev:\n"
        "      type: duckdb\n"
        f"      path: {repo.db_path}\n      schema: main\n",
    )
    repo.edit("models/marts/orders_semantic.yml", "version: 2\n")
    model_path = "models/staging/stg_orders.sql"

    def compile_model(schema):
        repo.edit(
            model_path,
            "{{ config(schema='" + schema + "') }}\n"  # noqa: S608 - fixed fixture schema
            "select * from {{ source('main', 'orders') }}\n",
        )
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

    compile_model("old")
    rc, payload = repo.dex("explore", "map", "--verify")
    assert rc == 0, payload
    repo.snapshot()
    store = FilesystemStore(repo.root)
    baseline = store.load_snapshot()
    assert (
        baseline.transform_layer.model_relations["stg_orders"]
        == "warehouse.main_old.stg_orders"
    )

    compile_model("new")
    rc, payload = repo.dex("maintain", "check")
    assert rc == 0, payload
    [changed] = _by_code(payload)["model_changed"]
    assert changed["impacted_models"] == ["stg_orders"]
    rc, payload = repo.dex("maintain", "snapshot", "--finding", changed["finding_id"])
    assert rc == 0, payload
    assert changed["finding_id"] in payload["data"]["advance"]["accepted_findings"]
    advanced = store.load_snapshot()
    assert (
        advanced.transform_layer.model_relations["stg_orders"]
        == "warehouse.main_new.stg_orders"
    )

    repo.sql(
        "ALTER TABLE main_old.stg_orders ADD COLUMN note VARCHAR",
        "ALTER TABLE main_new.stg_orders ADD COLUMN note VARCHAR",
    )
    rc, payload = repo.dex("maintain", "schema")
    assert rc == 0, payload
    findings = {
        f["identifier"]: f["impacted_models"]
        for f in _by_code(payload)["column_added"]
        if f["column"] == "note"
    }
    assert findings == {
        "warehouse.main_old.stg_orders": [],
        "warehouse.main_new.stg_orders": ["stg_orders"],
    }


def test_dropped_source_table_is_flagged_dangling(maintain_repo):
    maintain_repo.snapshot()
    maintain_repo.sql("DROP TABLE orders")

    _rc, payload = maintain_repo.dex("maintain", "schema")
    by_code = _by_code(payload)
    assert by_code["table_dropped"][0]["identifier"] == "warehouse.main.orders"
    dangling = by_code["dangling_source"][0]
    assert dangling["identifier"] == "main.orders"
    assert dangling["severity"] == "high"
    assert dangling["data"]["declared_in"] == "models/staging/_dex_sources.yml"


def test_a_host_supplied_pathless_baseline_omits_declared_in_and_carries_its_note(
    maintain_repo,
):
    """The same finding from a baseline a non-dbt format supplied.

    This is the channel that makes an optional `path` reachable today: a host
    builds the layers itself and persists them through the store, and
    `dangling_source` reads the baseline's declared sources, so it fires with no
    project on disk involved. The pair to
    `test_dropped_source_table_is_flagged_dangling` above, which asserts the dbt
    path still carries the file it always had.
    """

    maintain_repo.snapshot()
    store = FilesystemStore(maintain_repo.root)
    snap = store.load_snapshot()
    snap.transform_layer = TransformLayer(
        models=["stg_orders"],
        sources=[SourceTable(source_name="main", table="orders")],
        notes=["sources are declared in configuration, so no file declares them"],
    )
    store.save_snapshot(snap)

    maintain_repo.sql("DROP TABLE orders")

    _rc, payload = maintain_repo.dex("maintain", "schema")
    dangling = _by_code(payload)["dangling_source"][0]
    assert dangling["identifier"] == "main.orders"
    assert dangling["severity"] == "high"
    # Absent, not null: the identifier above is what makes it actionable.
    assert "declared_in" not in dangling["data"]
    assert any(
        "declared in configuration" in warning for warning in payload["warnings"]
    ), payload["warnings"]


def test_new_table_is_reported_added(maintain_repo):
    maintain_repo.snapshot()
    maintain_repo.sql("CREATE TABLE payments (id INTEGER, amount DOUBLE)")

    _rc, payload = maintain_repo.dex("maintain", "schema")
    by_code = _by_code(payload)
    assert by_code["table_added"][0]["identifier"] == "warehouse.main.payments"
    assert by_code["table_added"][0]["severity"] == "low"
    # Same dataset as the baseline: a new table is drift, not a scope artifact.
    assert not _scope_warnings(payload)


def _scope_warnings(payload: dict) -> list[str]:
    return [w for w in payload["warnings"] if "dataset(s) are in the" in w]


def test_a_dataset_outside_the_baselines_scope_is_named_beside_its_findings(
    maintain_repo,
):
    """#543: objects in a dataset the baseline never covered are reported as
    table_added, correctly, and one warning says the block is a scope
    difference, naming the dataset and how many findings it accounts for."""

    maintain_repo.snapshot()
    maintain_repo.sql(
        "CREATE SCHEMA staging",
        "CREATE TABLE staging.stg_a (id INTEGER)",
        "CREATE TABLE staging.stg_b (id INTEGER)",
    )

    rc, payload = maintain_repo.dex("maintain", "schema")
    assert rc == 0
    added = {f["identifier"] for f in _by_code(payload)["table_added"]}
    assert added == {"warehouse.staging.stg_a", "warehouse.staging.stg_b"}
    warnings = _scope_warnings(payload)
    assert len(warnings) == 1, payload["warnings"]
    assert (
        "1 dataset(s) are in the warehouse but outside the baseline's scope"
        in (warnings[0])
    )
    assert "(warehouse.staging)" in warnings[0]
    assert "the 2 object(s) in it are reported as table_added" in warnings[0]
    assert "maintain snapshot" in warnings[0]


def test_a_dataset_gone_from_the_warehouse_is_named_beside_its_table_dropped(
    maintain_repo,
):
    maintain_repo.sql(
        "CREATE SCHEMA staging",
        "CREATE TABLE staging.stg_a (id INTEGER)",
    )
    # The baseline is pinned from the exploration cache, so the map has to see
    # the new dataset before the snapshot can cover it.
    rc, payload = maintain_repo.dex("explore", "map")
    assert rc == 0 and payload["status"] == "ok"
    maintain_repo.snapshot()
    maintain_repo.sql("DROP SCHEMA staging CASCADE")

    rc, payload = maintain_repo.dex("maintain", "schema")
    assert rc == 0
    dropped = {f["identifier"] for f in _by_code(payload)["table_dropped"]}
    assert dropped == {"warehouse.staging.stg_a"}
    warnings = _scope_warnings(payload)
    assert len(warnings) == 1, payload["warnings"]
    assert (
        "1 dataset(s) are in the baseline but not in the warehouse read"
        in (warnings[0])
    )
    assert "(warehouse.staging)" in warnings[0]
    assert "the 1 object(s) in it are reported as table_dropped" in warnings[0]


def test_a_scope_that_excludes_the_mismatched_dataset_gets_no_scope_warning(
    maintain_repo,
):
    """The warning counts what the findings report. A run narrowed to an object
    in the baseline's own dataset reports no table_added for the new dataset,
    so it carries no warning about it either."""

    maintain_repo.snapshot()
    maintain_repo.sql(
        "CREATE SCHEMA staging",
        "CREATE TABLE staging.stg_a (id INTEGER)",
    )

    rc, payload = maintain_repo.dex("maintain", "schema", "customers")
    assert rc == 0
    assert "table_added" not in _by_code(payload)
    assert not _scope_warnings(payload)


def test_orphan_relation_is_flagged_when_model_removed(maintain_repo):
    maintain_repo.snapshot()
    (maintain_repo.project_dir / "models" / "staging" / "stg_orders.sql").unlink()

    _rc, payload = maintain_repo.dex("maintain", "schema")
    by_code = _by_code(payload)
    orphan = by_code["orphan_relation"][0]
    assert orphan["identifier"] == "warehouse.main.stg_orders"
    assert orphan["severity"] == "medium"
    assert "DROP TABLE" in orphan["data"]["drop_statement"]
    # It already existed at snapshot time, so it must never double-report as
    # table_added, and the physical table is untouched, so never table_dropped.
    assert "table_added" not in by_code
    assert "table_dropped" not in by_code
    # Two true, different-axis facts about the same edit (#164): the warehouse
    # table is orphaned, and the project's own model list also lost the model.
    assert by_code["model_removed"][0]["identifier"] == "stg_orders"


def test_orphan_relation_not_reported_for_never_backed_table(maintain_repo):
    """A table with no baseline backing (never in transform_layer.models or
    .sources) keeps today's table_added behavior -- orphan_relation is
    strictly for identifiers backed at the baseline."""

    maintain_repo.snapshot()
    maintain_repo.sql("CREATE TABLE payments (id INTEGER, amount DOUBLE)")

    _rc, payload = maintain_repo.dex("maintain", "schema")
    by_code = _by_code(payload)
    assert by_code["table_added"][0]["identifier"] == "warehouse.main.payments"
    assert "orphan_relation" not in by_code


# --- transform_drift (#164): a model added, removed, or content-changed -------


def test_model_added_when_a_new_staging_model_appears(maintain_repo):
    maintain_repo.snapshot()
    maintain_repo.edit(
        "models/staging/stg_customers.sql",
        "select * from {{ source('main', 'customers') }}\n",
    )

    _rc, payload = maintain_repo.dex("maintain", "schema")
    by_code = _by_code(payload)
    assert by_code["model_added"][0]["identifier"] == "stg_customers"
    # Never built, so nothing else fires alongside it.
    assert "orphan_relation" not in by_code
    assert "table_added" not in by_code


def test_model_removed_alone_when_the_model_was_never_built(maintain_repo):
    """Removing a model that was never materialized removes only the model,
    unlike test_orphan_relation_is_flagged_when_model_removed above, where the
    same edit also orphans a real warehouse table."""

    maintain_repo.edit(
        "models/staging/stg_customers.sql",
        "select * from {{ source('main', 'customers') }}\n",
    )
    maintain_repo.snapshot()
    (maintain_repo.project_dir / "models" / "staging" / "stg_customers.sql").unlink()

    _rc, payload = maintain_repo.dex("maintain", "schema")
    by_code = _by_code(payload)
    assert by_code["model_removed"][0]["identifier"] == "stg_customers"
    assert "orphan_relation" not in by_code


def test_model_changed_when_its_sql_content_changes(maintain_repo):
    maintain_repo.snapshot()
    maintain_repo.edit(
        "models/staging/stg_orders.sql",
        "with source as (\n"
        "    select * from {{ source('main', 'orders') }}\n"
        "),\n\n"
        "renamed as (\n"
        "    select\n"
        "        order_id,\n"
        "        customer_id,\n"
        "        amount,\n"
        "        status,\n"
        "        ordered_at,\n"
        "        1 as extra\n"
        "    from source\n"
        ")\n\n"
        "select * from renamed\n",
    )

    _rc, payload = maintain_repo.dex("maintain", "schema")
    by_code = _by_code(payload)
    changed = by_code["model_changed"][0]
    assert changed["identifier"] == "stg_orders"
    assert changed["data"]["path"] == "models/staging/stg_orders.sql"
    assert "model_added" not in by_code
    assert "model_removed" not in by_code


def test_model_changed_catches_a_rewired_ref_without_a_second_check(maintain_repo):
    """The issue's fourth invisible case (#164): a model's ref()/source() edges
    rewired. No separate comparison over model_refs/model_sources is needed,
    because rewiring one changes the file's text, and so its content hash."""

    maintain_repo.edit(
        "models/staging/stg_products.sql",
        "select * from {{ ref('stg_orders') }}\n",
    )
    maintain_repo.snapshot()
    maintain_repo.edit(
        "models/staging/stg_products.sql",
        "select * from {{ source('main', 'orders') }}\n",
    )

    _rc, payload = maintain_repo.dex("maintain", "schema")
    by_code = _by_code(payload)
    assert by_code["model_changed"][0]["identifier"] == "stg_products"


def test_transform_drift_is_silent_on_an_unchanged_project(maintain_repo):
    maintain_repo.snapshot()
    _rc, payload = maintain_repo.dex("maintain", "schema")
    by_code = _by_code(payload)
    assert "model_added" not in by_code
    assert "model_removed" not in by_code
    assert "model_changed" not in by_code


def test_scope_filters_findings_to_named_objects(maintain_repo):
    maintain_repo.snapshot()
    maintain_repo.sql(
        "ALTER TABLE customers ADD COLUMN phone VARCHAR",
        "ALTER TABLE orders ALTER amount TYPE VARCHAR",
    )

    rc, payload = maintain_repo.dex("maintain", "schema", "customers")
    identifiers = {f["identifier"] for f in payload["data"]["findings"]}
    assert identifiers == {"warehouse.main.customers"}

    rc, payload = maintain_repo.dex("maintain", "schema", "no_such_table")
    assert rc == 1 and payload["status"] == "error"
    assert "no_such_table" in payload["errors"][0]


# --- unknown columns are not absent columns --------------------------------------


def test_a_thin_baseline_reports_no_columns_rather_than_all_of_them(maintain_repo):
    """The measured failure: 204 objects cached, 46 with column detail, 1,548
    false `column_added`, making a fresh baseline 4x noisier than the week-stale
    one it replaced.

    An object the baseline holds no columns for has an *unknown* column set, not
    an empty one. Diffing live columns against empty reported every column of
    every unprofiled object as newly added, which is a confident wrong answer
    where silence was correct.
    """

    maintain_repo.dex("explore", "map")
    thin = maintain_repo.strip_column_detail(".customers")
    maintain_repo.snapshot()

    rc, payload = maintain_repo.dex("maintain", "schema")
    assert rc == 0 and payload["status"] == "ok"
    # customers has four columns, so the bug produced four findings here.
    assert payload["data"]["finding_count"] == 0
    # And the silence is reported rather than merely quiet: an axis that could
    # not compare must not look like one that compared and found nothing.
    coverage = [w for w in payload["warnings"] if "without column detail" in w]
    assert len(coverage) == 1
    assert thin[0] in coverage[0]
    assert "explore map --full" in coverage[0]


def test_a_thin_baseline_still_detects_table_level_drift(maintain_repo):
    """Skipping the column comparison must not disarm the axis wholesale:
    identity does not need a profile."""

    maintain_repo.dex("explore", "map")
    maintain_repo.strip_column_detail(".customers", ".orders", ".stg_orders")
    maintain_repo.snapshot()
    maintain_repo.sql("CREATE TABLE promos (id INTEGER, code VARCHAR)")

    rc, payload = maintain_repo.dex("maintain", "schema")
    assert rc == 0
    codes = _by_code(payload)
    assert [f["identifier"] for f in codes["table_added"]] == ["warehouse.main.promos"]
    assert "column_added" not in codes


def test_a_covered_baseline_still_reports_column_drift(maintain_repo):
    """The regression guard on the fix: only *uncovered* objects go quiet."""

    maintain_repo.dex("explore", "map")
    maintain_repo.strip_column_detail(".customers")
    maintain_repo.snapshot()
    maintain_repo.sql("ALTER TABLE orders ADD COLUMN channel VARCHAR")
    maintain_repo.sql("ALTER TABLE customers ADD COLUMN loyalty_tier VARCHAR")

    rc, payload = maintain_repo.dex("maintain", "schema")
    assert rc == 0
    added = _by_code(payload)["column_added"]
    # orders was profiled, so its new column is real drift. customers was not,
    # so its new column is unknowable and reporting it would be a guess.
    assert [(f["identifier"], f["column"]) for f in added] == [
        ("warehouse.main.orders", "channel")
    ]


def test_a_repin_cannot_silence_the_cache_age_warning(maintain_repo):
    """The sharpest half of the staleness bug.

    The old check compared write times, so re-pinning made the baseline the
    newer file and the warning vanished, while the baseline's contents were
    still that same old cache. The signal disappeared at the moment it became
    most needed, right after an operator was told their accept succeeded.
    """

    maintain_repo.backdate_cache("2020-01-01T02:00:00+00:00")
    maintain_repo.snapshot()

    rc, payload = maintain_repo.dex("maintain", "schema")
    assert rc == 0
    aged = [w for w in payload["warnings"] if "captured" in w and "freshness" in w]
    assert len(aged) == 1
    # The write-time comparison is now quiet (the baseline IS newer), which is
    # exactly why the contents-age check has to be a separate signal.
    assert not [w for w in payload["warnings"] if "newer than the drift baseline" in w]


def test_a_fresh_cache_makes_no_age_claim(maintain_repo):
    maintain_repo.snapshot()
    rc, payload = maintain_repo.dex("maintain", "schema")
    assert rc == 0
    assert not [w for w in payload["warnings"] if "freshness" in w]


def test_relations_the_project_builds_are_not_reported_as_source_drift(maintain_repo):
    """#754: on DuckDB the dev build writes the project's own models into the
    warehouse dex reads. Those are not new source tables; one warning names
    how many were left out, and a table no model builds is still reported."""

    maintain_repo.snapshot()
    (maintain_repo.root / "models" / "marts" / "fct_returns.sql").write_text(
        "select * from {{ ref('stg_orders') }}\n", encoding="utf-8"
    )
    maintain_repo.sql(
        "CREATE TABLE fct_returns AS SELECT * FROM orders",
        "CREATE TABLE payments (id INTEGER, amount DOUBLE)",
    )

    _rc, payload = maintain_repo.dex("maintain", "schema")
    added = {f["identifier"] for f in _by_code(payload).get("table_added", [])}
    assert added == {"warehouse.main.payments"}
    built = [w for w in payload["warnings"] if "built by this project" in w]
    assert built == [
        "1 relation(s) built by this project were not reported as source drift "
        "(table_added)"
    ]


def test_possible_rename_ranks_multiple_same_type_candidates():
    from exmergo_dex_core.cache import ColumnProfile, Dataset
    from exmergo_dex_core.maintain.drift import schema_drift
    from exmergo_dex_core.maintain.snapshot import (
        Snapshot,
        TransformLayer,
        WarehouseBaseline,
    )

    old_ds = Dataset(
        identifier="raw.seeds",
        columns=[ColumnProfile(name="path_prefix", data_type="VARCHAR")],
    )
    new_ds = Dataset(
        identifier="raw.seeds",
        columns=[
            ColumnProfile(name="host", data_type="VARCHAR"),
            ColumnProfile(name="path", data_type="VARCHAR"),
            ColumnProfile(name="match_type", data_type="VARCHAR"),
        ],
    )
    snap = Snapshot(
        created_at="2026-01-01T00:00:00+00:00",
        warehouse=WarehouseBaseline(datasets=[old_ds]),
        transform_layer=TransformLayer(),
    )
    findings = schema_drift([new_ds], snap, None, None)
    renames = [f for f in findings if f.code == "possible_rename"]

    assert len(renames) == 1
    rename = renames[0]
    assert rename.column == "path"
    assert rename.data["renamed_to"] == "path"
    assert rename.data["renamed_from"] == "path_prefix"
    assert rename.data["candidates"] == ["path", "match_type", "host"]
    assert "path_prefix -> path, match_type, host" in rename.detail
