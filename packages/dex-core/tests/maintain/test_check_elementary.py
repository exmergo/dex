"""The Elementary package's relations are left out of ``maintain check`` (#1613).

Each guarantee is a pair, as #1303 asks: ``--include-elementary`` is the arm
built to break it (the package's run-history tables grow, an upgrade adds a
column, a temp table comes and goes, and each reads as drift), and the default
is the arm built to hold it. The fixture project's run of the same pair, with
the real package at two releases, is in
``tests/transform/test_elementary_fixture.py``.
"""

from __future__ import annotations

import json

import pytest

from exmergo_dex_core.explore import elementary
from exmergo_dex_core.maintain import package_relations

PACKAGE = "warehouse.analytics_elementary"

#: The package's tables the fixture builds: enough for the signature, one of
#: them an anchor.
TABLES = (
    "dbt_invocations",
    "dbt_run_results",
    "elementary_test_results",
    "data_monitoring_metrics",
)

#: A temp table the package leaves behind on a warehouse that keeps them.
TEMP = "data_monitoring_metrics__tmp_20261118200743655348"

#: A project relation in the package's schema, not named like any of its models.
PROJECT_IN_SCHEMA = "orders_daily"


def _package_ids() -> set[str]:
    return {f"{PACKAGE}.{name}" for name in (*TABLES, TEMP)}


@pytest.fixture
def elementary_repo(maintain_repo):
    """The maintain world plus the package's schema, mapped with the package's
    tables profiled so the baseline pins their columns and keys, then
    snapshotted; then a run of the package (and of the project) moves both."""

    statements = ["CREATE SCHEMA analytics_elementary"]
    for name in (*TABLES, TEMP):
        statements += [
            f"CREATE TABLE analytics_elementary.{name} "
            "(id INTEGER, invocation_id VARCHAR, note VARCHAR)",
            f"INSERT INTO analytics_elementary.{name} "  # noqa: S608 - fixture names
            "SELECT i, 'inv_' || i, NULL FROM range(1, 21) t(i)",
        ]
    statements += [
        f"CREATE TABLE analytics_elementary.{PROJECT_IN_SCHEMA} "
        "(day_id INTEGER, orders INTEGER)",
        f"INSERT INTO analytics_elementary.{PROJECT_IN_SCHEMA} "  # noqa: S608
        "SELECT i, i * 3 FROM range(1, 31) t(i)",
    ]
    maintain_repo.sql(*statements)
    rc, payload = maintain_repo.dex("explore", "map", "--include-elementary")
    assert rc == 0, payload
    snap = maintain_repo.snapshot()
    assert snap["status"] == "ok"
    pinned = json.loads(
        (maintain_repo.root / ".dex" / "snapshot.json").read_text("utf-8")
    )
    ids = {d["identifier"] for d in pinned["warehouse"]["datasets"]}
    assert _package_ids() <= ids, sorted(ids)

    # A run of the package: its history grows (repeating a key the profile
    # proved unique), the upgrade adds a column, and the temp table goes.
    maintain_repo.sql(
        *(
            f"INSERT INTO analytics_elementary.{name} "  # noqa: S608
            "SELECT i, 'inv_' || i, NULL FROM range(1, 21) t(i)"
            for name in TABLES
        ),
        "ALTER TABLE analytics_elementary.dbt_run_results ADD COLUMN created_at "
        "TIMESTAMP",
        f"DROP TABLE analytics_elementary.{TEMP}",
        # And the project's own relation in that schema changes too.
        f"ALTER TABLE analytics_elementary.{PROJECT_IN_SCHEMA} ADD COLUMN region "
        "VARCHAR",
    )
    return maintain_repo


def _on_package(payload: dict) -> list[tuple[str, str]]:
    return sorted(
        (f["code"], f["identifier"])
        for f in payload["data"]["findings"]
        if f.get("identifier") in _package_ids()
    )


def test_check_reports_the_package_s_relations_when_asked(elementary_repo):
    """The arm built to break it: with ``--include-elementary``, each move the
    package's run made is drift, as ``maintain check`` read it before #1613."""

    rc, payload = elementary_repo.dex("maintain", "check", "--include-elementary")
    assert rc == 0 and payload["status"] == "ok", payload
    seen = _on_package(payload)
    codes = {code for code, _ in seen}
    assert {"row_count_changed", "column_added", "table_dropped"} <= codes, seen
    assert ("key_lost_uniqueness", f"{PACKAGE}.dbt_run_results") in seen, seen
    assert payload["data"]["excluded"]["count"] == 0
    assert payload["data"]["excluded"]["reason"] is None
    assert not any("Elementary" in n for n in payload["data"].get("notes", []))


def test_check_leaves_the_package_s_relations_out_and_counts_them(elementary_repo):
    """The arm built to hold it: no finding names a package relation, the temp
    table that went is not a dropped table, and ``data.excluded`` counts every
    relation left out, in the block ``explore`` returns."""

    rc, payload = elementary_repo.dex("maintain", "check")
    assert rc == 0 and payload["status"] == "ok", payload
    assert _on_package(payload) == []
    for axis in payload["data"]["axes"].values():
        assert all(f.get("identifier") not in _package_ids() for f in axis["findings"])
    excluded = payload["data"]["excluded"]
    assert excluded == {
        "count": len(_package_ids()),
        "reason": "elementary",
        "by_namespace": [{"namespace": PACKAGE, "count": len(_package_ids())}],
        "objects": sorted(_package_ids()),
        "elided": 0,
        "elided_namespaces": 0,
    }
    [note] = [n for n in payload["data"]["notes"] if "Elementary" in n]
    assert f"left {len(_package_ids())} table(s)" in note
    assert "--include-elementary" in note and "`maintain check`" in note
    # The drift report reconcile reads holds no package finding either.
    stored = json.loads(
        (elementary_repo.root / ".dex" / "drift.json").read_text("utf-8")
    )
    for axis in stored["axes"].values():
        assert all(f.get("identifier") not in _package_ids() for f in axis["findings"])


def test_a_project_relation_in_the_package_s_schema_is_still_checked(
    elementary_repo,
):
    """The schema ends ``_elementary`` and holds the package's signature, but
    ``orders_daily`` is named like none of its models, so it is the project's."""

    rc, payload = elementary_repo.dex("maintain", "check")
    assert rc == 0, payload
    own = f"{PACKAGE}.{PROJECT_IN_SCHEMA}"
    assert ("column_added", own, "region") in {
        (f["code"], f["identifier"], f.get("column"))
        for f in payload["data"]["findings"]
    }
    assert own not in payload["data"]["excluded"]["objects"]


@pytest.mark.parametrize(
    ("axis", "code"),
    [("schema", "column_added"), ("volume", "row_count_changed"), ("grain", None)],
)
def test_each_warehouse_axis_leaves_them_out_and_takes_the_flag(
    elementary_repo, axis, code
):
    rc, held = elementary_repo.dex("maintain", axis)
    assert rc == 0, held
    assert _on_package(held) == []
    assert held["data"]["excluded"]["count"] == len(_package_ids())
    assert any(f"`maintain {axis}`" in n for n in held["data"]["notes"])

    rc, broken = elementary_repo.dex("maintain", axis, "--include-elementary")
    assert rc == 0, broken
    assert broken["data"]["excluded"]["count"] == 0
    seen = {c for c, _ in _on_package(broken)}
    assert seen, broken["data"]["findings"]
    if code is not None:
        assert code in seen


def test_the_semantic_axis_carries_no_excluded_block(elementary_repo):
    """It reads the project's definitions, never the package's tables."""

    rc, payload = elementary_repo.dex("maintain", "semantic")
    assert rc == 0, payload
    assert "excluded" not in payload["data"]


def test_a_package_relation_named_in_objects_is_checked(elementary_repo):
    """Naming one asks for it, as ``explore profile`` reads one named."""

    rc, payload = elementary_repo.dex("maintain", "check", "dbt_run_results")
    assert rc == 0, payload
    seen = {c for c, _ in _on_package(payload)}
    assert "column_added" in seen, payload["data"]["findings"]
    assert payload["data"]["excluded"]["count"] == 0


def test_the_project_s_own_drift_still_reads_beside_the_exclusion(elementary_repo):
    elementary_repo.sql("ALTER TABLE customers ADD COLUMN phone VARCHAR")
    rc, payload = elementary_repo.dex("maintain", "check")
    assert rc == 0, payload
    assert ("column_added", "warehouse.main.customers") in {
        (f["code"], f["identifier"]) for f in payload["data"]["findings"]
    }


# --- the shared recogniser --------------------------------------------------------


def _signature(namespace: str) -> list[str]:
    return [f"{namespace}.{name}" for name in TABLES]


def _node(package: str, schema: str, name: str, database: str = "dev") -> dict:
    return {
        "resource_type": "model",
        "package_name": package,
        "database": database,
        "schema": schema,
        "name": name,
        "alias": name,
    }


def test_package_relations_without_a_manifest_is_the_signature():
    ids = [*_signature("dev.prod_elementary"), "dev.prod_elementary.orders"]
    found = elementary.package_relations(ids)
    assert set(found.identifiers) == set(_signature("dev.prod_elementary"))


def test_a_manifest_gives_a_relation_the_project_builds_back_to_it():
    """The project builds a model called ``dbt_models`` into the package's
    schema; the manifest says so, so it is the project's."""

    ids = [*_signature("dev.main_elementary"), "dev.main_elementary.dbt_models"]
    manifest = {
        "nodes": {
            "model.proj.dbt_models": _node("proj", "main_elementary", "dbt_models"),
            "model.elementary.dbt_run_results": _node(
                "elementary", "main_elementary", "dbt_run_results"
            ),
        }
    }
    found = elementary.package_relations(ids, manifest=manifest)
    assert "dev.main_elementary.dbt_models" not in found.identifiers
    assert set(found.identifiers) == set(_signature("dev.main_elementary"))
    assert found.namespaces == {"dev.main_elementary": len(TABLES)}


def test_a_manifest_never_widens_the_signature():
    """The manifest gives the package a model in ``main``, but ``main`` does not
    hold the signature, so nothing there is recognised."""

    ids = [*_signature("dev.main_elementary"), "dev.main.custom_report"]
    manifest = {
        "nodes": {
            "model.elementary.custom_report": _node(
                "elementary", "main", "custom_report"
            )
        }
    }
    found = elementary.package_relations(ids, manifest=manifest)
    assert "dev.main.custom_report" not in found.identifiers


def test_a_manifest_for_another_namespace_changes_nothing():
    """The manifest is parsed for dev; the baseline was mapped over production.
    A project model of the same name in dev's schema says nothing about prod's."""

    ids = _signature("prod.analytics_elementary")
    manifest = {
        "nodes": {
            "model.proj.dbt_invocations": _node(
                "proj", "dev_elementary", "dbt_invocations"
            )
        }
    }
    found = elementary.package_relations(ids, manifest=manifest)
    assert set(found.identifiers) == set(ids)


def test_the_database_is_compared_where_both_name_one():
    ids = _signature("prod.main_elementary")
    manifest = {
        "nodes": {
            "model.proj.dbt_invocations": _node(
                "proj", "main_elementary", "dbt_invocations", database="dev"
            )
        }
    }
    found = elementary.package_relations(ids, manifest=manifest)
    assert set(found.identifiers) == set(ids)


def test_leave_out_reads_nothing_with_the_flag_or_a_scope(tmp_path):
    """Neither path recognises anything, so neither opens a manifest."""

    class Engine:
        def project_dir(self):  # pragma: no cover - never reached
            raise AssertionError("the manifest was read")

    class Snap:
        class warehouse:  # noqa: N801 - a stand-in for the baseline's shape
            datasets: tuple = ()

    ids = _signature("dev.main_elementary")
    assert not package_relations.leave_out(Engine(), ids, Snap(), include=True)
    assert not package_relations.leave_out(
        Engine(), ids, Snap(), scope={"dev.main.orders"}
    )


def test_a_declared_grain_on_a_left_out_relation_is_planned_for_nothing():
    """A declaration that resolves to a package relation adds no check, so
    nothing is priced or scanned there; it still resolves, so it is not
    reported as matching no warehouse object. A project relation keeps its
    declared check."""

    from exmergo_dex_core.adapters.base import ColumnMeta, ObjectMeta
    from exmergo_dex_core.maintain import drift
    from exmergo_dex_core.maintain.snapshot import Snapshot
    from exmergo_dex_core.project_definitions import (
        DeclaredCompositeKey,
        ProjectDefinitions,
    )

    package = f"{PACKAGE}.dbt_run_results"
    own = "warehouse.main.orders"

    class Adapter:
        def list_objects(self):
            return [
                ObjectMeta(
                    identifier=i,
                    object_type="table",
                    schema=i.split(".")[1],
                    name=i.rpartition(".")[2],
                    row_count=20,
                    byte_size=None,
                    column_count=2,
                )
                for i in (package, own)
            ]

        def table_metadata(self, identifier):
            meta = next(m for m in self.list_objects() if m.identifier == identifier)
            return meta, [
                ColumnMeta(name="id", data_type="INTEGER", nullable=True, ordinal=0),
                ColumnMeta(name="k", data_type="INTEGER", nullable=True, ordinal=1),
            ]

        def distinct_combination_counts(self, *args, **kwargs):  # pragma: no cover
            raise AssertionError("planning scans nothing")

    definitions = ProjectDefinitions(
        present=True,
        declared_composite_keys=[
            DeclaredCompositeKey(
                model=model, relation=relation, columns=["id", "k"], source="yaml"
            )
            for model, relation in (("dbt_run_results", package), ("orders", own))
        ],
    )
    snap = Snapshot(created_at="2026-11-28T00:00:00+00:00")
    plan = drift.grain_plan(
        Adapter(), snap, None, definitions, excluded=frozenset({package.lower()})
    )
    planned = {dataset.identifier for dataset, _c, _r in plan.declared_composite_checks}
    assert planned == {own}
    assert not any("dbt_run_results" in note for note in plan.notes), plan.notes

    plan = drift.grain_plan(Adapter(), snap, None, definitions)
    planned = {dataset.identifier for dataset, _c, _r in plan.declared_composite_checks}
    assert planned == {own, package}


def test_a_semantic_join_onto_a_left_out_relation_is_never_described():
    """Both join paths (the declared join held to the orphan bound, and the
    arity a semantic layer declares) skip a left-out relation before reading
    its metadata, so no check, no metadata read and no note concerns it."""

    from exmergo_dex_core.adapters.base import ColumnMeta, ObjectMeta
    from exmergo_dex_core.maintain import drift
    from exmergo_dex_core.maintain.snapshot import (
        RelationshipDef,
        SemanticLayerSnapshot,
        SemanticModelDef,
        Snapshot,
    )

    package = f"{PACKAGE}.dbt_run_results"
    own = "warehouse.main.orders"
    described: list[str] = []

    def meta(identifier: str) -> ObjectMeta:
        return ObjectMeta(
            identifier=identifier,
            object_type="table",
            schema=identifier.split(".")[1],
            name=identifier.rpartition(".")[2],
            row_count=20,
            byte_size=None,
            column_count=2,
        )

    class Adapter:
        def list_objects(self):
            return [meta(package), meta(own)]

        def table_metadata(self, identifier):
            described.append(identifier)
            return meta(identifier), [
                ColumnMeta(name="id", data_type="INTEGER", nullable=True, ordinal=0),
                ColumnMeta(name="k", data_type="INTEGER", nullable=True, ordinal=1),
            ]

        def distinct_combination_counts(self, *args, **kwargs):  # pragma: no cover
            raise AssertionError("planning scans nothing")

    semantic = SemanticLayerSnapshot(
        vendor="cube",
        relationships_and_keys_captured=True,
        relationship_cardinality_captured=True,
        semantic_models=[
            SemanticModelDef(name="orders", relation=own, content_sha256="a"),
            SemanticModelDef(name="runs", relation=package, content_sha256="b"),
        ],
        relationships=[
            RelationshipDef(
                name="orders_runs",
                model="orders",
                to_model="runs",
                column_pairs=[("k", "id")],
                cardinality="many_to_one",
                content_sha256="c",
            )
        ],
    )
    snap = Snapshot(created_at="2026-11-28T00:00:00+00:00")

    plan = drift.grain_plan(
        Adapter(), snap, None, None, semantic, excluded=frozenset({package.lower()})
    )
    assert package not in described, described
    assert plan.declared_join_checks == []
    assert plan.join_cardinality_checks == []
    assert not any("dbt_run_results" in note for note in plan.notes), plan.notes

    described.clear()
    plan = drift.grain_plan(Adapter(), snap, None, None, semantic)
    assert package in described
    assert [c.relationship.to_dataset for c in plan.declared_join_checks] == [package]
    assert [c.identifier for c in plan.join_cardinality_checks] == [package]


def test_a_run_that_leaves_them_out_drops_them_from_axes_it_did_not_run(
    elementary_repo,
):
    """An earlier ``--include-elementary`` grain run recorded package findings.
    A later ``maintain schema`` leaves the package out and runs only the schema
    axis, so the stored grain axis is kept, but without the package's findings,
    and ``reconcile`` reads none of them. Its project findings stay."""

    rc, payload = elementary_repo.dex("maintain", "grain", "--include-elementary")
    assert rc == 0 and _on_package(payload), payload
    rc, _ = elementary_repo.dex("maintain", "schema")
    assert rc == 0
    stored = json.loads(
        (elementary_repo.root / ".dex" / "drift.json").read_text("utf-8")
    )
    assert "grain" in stored["axes"]
    for axis in stored["axes"].values():
        assert all(f.get("identifier") not in _package_ids() for f in axis["findings"])

    # Recorded without a left-out run in between, the include run's findings
    # stay, as they did before #1613.
    rc, _ = elementary_repo.dex("maintain", "grain", "--include-elementary")
    rc, _ = elementary_repo.dex("maintain", "schema", "--include-elementary")
    stored = json.loads(
        (elementary_repo.root / ".dex" / "drift.json").read_text("utf-8")
    )
    assert any(
        f.get("identifier") in _package_ids()
        for f in stored["axes"]["grain"]["findings"]
    )


def test_a_join_with_either_end_left_out_is_skipped_and_its_findings_dropped():
    """A ``many_to_one`` join from a package relation onto a project one checks
    the project side's key, but the join is the package's, so it is skipped
    whole, and the project side is not described for it. A stored join finding
    whose other end is left out is dropped, as the baseline's joins are."""

    from exmergo_dex_core.adapters.base import ColumnMeta, ObjectMeta
    from exmergo_dex_core.maintain import drift
    from exmergo_dex_core.maintain.snapshot import (
        RelationshipDef,
        SemanticLayerSnapshot,
        SemanticModelDef,
        Snapshot,
    )

    package = f"{PACKAGE}.dbt_run_results"
    own = "warehouse.main.orders"
    described: list[str] = []

    def meta(identifier: str) -> ObjectMeta:
        return ObjectMeta(
            identifier=identifier,
            object_type="table",
            schema=identifier.split(".")[1],
            name=identifier.rpartition(".")[2],
            row_count=20,
            byte_size=None,
            column_count=2,
        )

    class Adapter:
        def list_objects(self):
            return [meta(package), meta(own)]

        def table_metadata(self, identifier):
            described.append(identifier)
            return meta(identifier), [
                ColumnMeta(name="id", data_type="INTEGER", nullable=True, ordinal=0),
                ColumnMeta(name="k", data_type="INTEGER", nullable=True, ordinal=1),
            ]

        def distinct_combination_counts(self, *args, **kwargs):  # pragma: no cover
            raise AssertionError("planning scans nothing")

    semantic = SemanticLayerSnapshot(
        vendor="cube",
        relationships_and_keys_captured=True,
        relationship_cardinality_captured=True,
        semantic_models=[
            SemanticModelDef(name="orders", relation=own, content_sha256="a"),
            SemanticModelDef(name="runs", relation=package, content_sha256="b"),
        ],
        relationships=[
            RelationshipDef(
                name="runs_orders",
                model="runs",
                to_model="orders",
                column_pairs=[("id", "k")],
                cardinality="many_to_one",
                content_sha256="c",
            )
        ],
    )
    snap = Snapshot(created_at="2026-11-28T00:00:00+00:00")
    plan = drift.grain_plan(
        Adapter(), snap, None, None, semantic, excluded=frozenset({package.lower()})
    )
    assert plan.join_cardinality_checks == []
    assert plan.declared_join_checks == []
    assert described == [], described

    plan = drift.grain_plan(Adapter(), snap, None, None, semantic)
    assert [c.identifier for c in plan.join_cardinality_checks] == [own]

    left = package_relations.LeftOut(
        elementary.ElementaryTables(identifiers=(package,)),
        frozenset({package.lower()}),
    )
    onto = drift.DriftFinding(
        axis="grain",
        code="join_orphans_increased",
        identifier=own,
        detail="x",
        data={"from_dataset": own, "to_dataset": package},
    )
    plain = drift.DriftFinding(axis="grain", code="no_rows", identifier=own, detail="y")
    assert left.findings([onto, plain]) == [plain]


def test_a_stored_cardinality_finding_onto_a_left_out_relation_is_dropped(
    elementary_repo,
):
    """The include-then-schema sequence for a semantic join's arity: an
    ``--include-elementary`` grain run stored a ``join_cardinality_exceeded``
    on the project side of a join whose other end is the package's (the
    finding names both ends since #1613). A default ``maintain schema`` keeps
    the grain axis but drops that finding, and keeps the project's own."""

    root = elementary_repo.root
    snapshot = json.loads((root / ".dex" / "snapshot.json").read_text("utf-8"))
    own = "warehouse.main.orders"
    package = f"{PACKAGE}.dbt_run_results"
    cardinality = {
        "axis": "grain",
        "code": "join_cardinality_exceeded",
        "identifier": own,
        "column": "k",
        "severity": "high",
        "detail": "x",
        "data": {
            "relationship": "runs_orders",
            "model": "runs",
            "to_model": "orders",
            "side_model": "orders",
            "from_dataset": package,
            "to_dataset": own,
        },
    }
    project = {
        "axis": "grain",
        "code": "key_lost_uniqueness",
        "identifier": own,
        "column": "order_id",
        "severity": "high",
        "detail": "y",
    }
    (root / ".dex" / "drift.json").write_text(
        json.dumps(
            {
                "snapshot_created_at": snapshot["created_at"],
                "axes": {
                    "grain": {
                        "run_at": snapshot["created_at"],
                        "findings": [cardinality, project],
                    }
                },
            }
        ),
        "utf-8",
    )
    rc, payload = elementary_repo.dex("maintain", "schema")
    assert rc == 0, payload
    stored = json.loads((root / ".dex" / "drift.json").read_text("utf-8"))
    assert [f["code"] for f in stored["axes"]["grain"]["findings"]] == [
        "key_lost_uniqueness"
    ]


def test_a_planned_cardinality_check_names_both_ends_of_its_join():
    from exmergo_dex_core.adapters.base import ColumnMeta, ObjectMeta
    from exmergo_dex_core.maintain import drift
    from exmergo_dex_core.maintain.snapshot import (
        RelationshipDef,
        SemanticLayerSnapshot,
        SemanticModelDef,
        Snapshot,
    )

    package = f"{PACKAGE}.dbt_run_results"
    own = "warehouse.main.orders"

    def meta(identifier: str) -> ObjectMeta:
        return ObjectMeta(
            identifier=identifier,
            object_type="table",
            schema=identifier.split(".")[1],
            name=identifier.rpartition(".")[2],
            row_count=20,
            byte_size=None,
            column_count=2,
        )

    class Adapter:
        def list_objects(self):
            return [meta(package), meta(own)]

        def table_metadata(self, identifier):
            return meta(identifier), [
                ColumnMeta(name="id", data_type="INTEGER", nullable=True, ordinal=0),
                ColumnMeta(name="k", data_type="INTEGER", nullable=True, ordinal=1),
            ]

        def distinct_combination_counts(self, *args, **kwargs):  # pragma: no cover
            raise AssertionError("planning scans nothing")

    semantic = SemanticLayerSnapshot(
        vendor="cube",
        relationships_and_keys_captured=True,
        relationship_cardinality_captured=True,
        semantic_models=[
            SemanticModelDef(name="orders", relation=own, content_sha256="a"),
            SemanticModelDef(name="runs", relation=package, content_sha256="b"),
        ],
        relationships=[
            RelationshipDef(
                name="runs_orders",
                model="runs",
                to_model="orders",
                column_pairs=[("id", "k")],
                cardinality="many_to_one",
                content_sha256="c",
            )
        ],
    )
    plan = drift.grain_plan(
        Adapter(),
        Snapshot(created_at="2026-11-28T00:00:00+00:00"),
        None,
        None,
        semantic,
    )
    [check] = plan.join_cardinality_checks
    assert (check.from_dataset, check.to_dataset) == (package, own)


def test_an_ambiguous_end_is_recorded_as_its_candidates_and_never_guessed():
    """A join end that matches several relations, one of them the package's:
    with the package included, the cardinality check on the other side records
    that end's candidates (not one guessed relation), so a later run that
    leaves the package out drops the stored finding. Left out, the planner
    skips the join."""

    from exmergo_dex_core.adapters.base import ColumnMeta, ObjectMeta
    from exmergo_dex_core.maintain import drift
    from exmergo_dex_core.maintain.snapshot import (
        RelationshipDef,
        SemanticLayerSnapshot,
        SemanticModelDef,
        Snapshot,
    )

    package = f"{PACKAGE}.dbt_run_results"
    twin = "warehouse.main.dbt_run_results"
    own = "warehouse.main.orders"

    def meta(identifier: str) -> ObjectMeta:
        return ObjectMeta(
            identifier=identifier,
            object_type="table",
            schema=identifier.split(".")[1],
            name=identifier.rpartition(".")[2],
            row_count=20,
            byte_size=None,
            column_count=2,
        )

    class Adapter:
        def list_objects(self):
            return [meta(package), meta(twin), meta(own)]

        def table_metadata(self, identifier):
            return meta(identifier), [
                ColumnMeta(name="id", data_type="INTEGER", nullable=True, ordinal=0),
                ColumnMeta(name="k", data_type="INTEGER", nullable=True, ordinal=1),
            ]

        def distinct_combination_counts(self, *args, **kwargs):  # pragma: no cover
            raise AssertionError("planning scans nothing")

    semantic = SemanticLayerSnapshot(
        vendor="cube",
        relationships_and_keys_captured=True,
        relationship_cardinality_captured=True,
        semantic_models=[
            SemanticModelDef(name="orders", relation=own, content_sha256="a"),
            SemanticModelDef(
                name="runs", relation="dbt_run_results", content_sha256="b"
            ),
        ],
        relationships=[
            RelationshipDef(
                name="runs_orders",
                model="runs",
                to_model="orders",
                column_pairs=[("id", "k")],
                cardinality="many_to_one",
                content_sha256="c",
            )
        ],
    )
    snap = Snapshot(created_at="2026-11-28T00:00:00+00:00")
    [check] = drift.grain_plan(
        Adapter(), snap, None, None, semantic
    ).join_cardinality_checks
    assert check.identifier == own
    assert check.from_dataset is None
    assert check.from_candidates == tuple(sorted((package, twin)))

    plan = drift.grain_plan(
        Adapter(), snap, None, None, semantic, excluded=frozenset({package.lower()})
    )
    assert plan.join_cardinality_checks == []

    left = package_relations.LeftOut(
        elementary.ElementaryTables(identifiers=(package,)),
        frozenset({package.lower()}),
    )
    stored = drift.DriftFinding(
        axis="grain",
        code="join_cardinality_exceeded",
        identifier=own,
        detail="x",
        data={"to_dataset": own, "from_candidates": list(check.from_candidates)},
    )
    assert left.findings([stored]) == []
