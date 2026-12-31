"""maintain grain: uniqueness and fanout drift from aggregates, never raw rows."""

from __future__ import annotations

import json

import pytest


def test_clean_warehouse_reports_no_grain_drift(maintain_repo):
    maintain_repo.snapshot()
    rc, payload = maintain_repo.dex("maintain", "grain")
    assert rc == 0 and payload["status"] == "ok"
    assert payload["data"]["finding_count"] == 0
    assert payload["cost"]["paradigm"] == "free_local"


def test_duplicated_key_is_detected_exactly(maintain_repo):
    maintain_repo.snapshot()
    maintain_repo.sql("INSERT INTO orders SELECT * FROM orders WHERE order_id <= 10")

    rc, payload = maintain_repo.dex("maintain", "grain")
    assert rc == 0 and payload["status"] == "ok"
    findings = [
        f for f in payload["data"]["findings"] if f["code"] == "key_lost_uniqueness"
    ]
    assert len(findings) == 1
    finding = findings[0]
    assert finding["identifier"] == "warehouse.main.orders"
    assert finding["column"] == "order_id"
    assert finding["severity"] == "high"
    assert finding["exact"] is True
    # The map infers the stg_orders join in both directions, and both use the key.
    order_ids = {"from_columns": ["order_id"], "to_columns": ["order_id"]}
    assert finding["data"] == {
        "distinct_count": 200,
        "row_count": 210,
        "was_grain": True,
        "joins": [
            {
                **order_ids,
                "from_dataset": "warehouse.main.orders",
                "to_dataset": "warehouse.main.stg_orders",
            },
            {
                **order_ids,
                "from_dataset": "warehouse.main.stg_orders",
                "to_dataset": "warehouse.main.orders",
            },
        ],
    }
    assert finding["detail"].endswith("joins on it will fan out")
    # order_id is the semantic model's entity, so every metric on it is at risk.
    assert finding["impacted_models"] == ["stg_orders"]
    assert finding["impacted_metrics"] == ["order_volume", "revenue"]


@pytest.mark.parametrize(
    "engine",
    [
        "ReplacingMergeTree",
        "CollapsingMergeTree",
        "VersionedCollapsingMergeTree",
        "SummingMergeTree",
        "AggregatingMergeTree",
    ],
)
def test_clickhouse_collapsing_engine_note_stays_on_uniqueness_finding(
    engine,
    fake_clickhouse_connection,
):
    """A severity-ranked consumer may read only findings, so ClickHouse engine
    notes that qualify duplicate counts must ride on the drift finding itself."""

    pytest.importorskip("clickhouse_connect")

    from fakes.clickhouse import FakeResult

    from exmergo_dex_core import DexConfig, DexEngine, MemoryStore
    from exmergo_dex_core.cache import Dataset
    from exmergo_dex_core.config import Budget
    from exmergo_dex_core.connect import ConnectionSource
    from exmergo_dex_core.dbt_project import ProjectDefinitions
    from exmergo_dex_core.maintain.commands import grain_drift
    from exmergo_dex_core.maintain.snapshot import Snapshot, WarehouseBaseline

    fake_clickhouse_connection.table("shop.order_events_raw").engine = engine
    store = MemoryStore()
    store.save_snapshot(
        Snapshot(
            created_at="2024-01-01T00:00:00+00:00",
            warehouse=WarehouseBaseline(
                datasets=[
                    Dataset(
                        identifier="shop.order_events_raw",
                        candidate_keys=[["order_id"]],
                        grain=["order_id"],
                    )
                ],
                relationships=[],
            ),
        )
    )
    fake_clickhouse_connection.row_resolver = lambda sql: FakeResult(
        rows=[{"n_total": 300, "d_0": 298}]
    )
    config = DexConfig(
        connector="clickhouse",
        budget=Budget(
            ceiling=600.0,
            session_ceiling=None,
        ),
    )

    class Project:
        def definitions(self):
            return ProjectDefinitions(present=False)

    dex_engine = DexEngine(
        config=config,
        store=store,
        connection=ConnectionSource(connect=lambda: fake_clickhouse_connection),
        confirmed=True,
        project_format=Project(),
    )

    result = grain_drift(dex_engine)

    assert any("FINAL" in warning for warning in result.warnings)
    (finding,) = [f for f in result.findings if f.code == "key_lost_uniqueness"]
    assert finding.severity == "medium"
    assert any(engine in n for n in finding.data["table_notes"])
    assert "stored parts before ClickHouse FINAL" in finding.detail


def test_new_orphans_move_the_verified_join(maintain_repo):
    maintain_repo.snapshot()
    maintain_repo.sql(
        "INSERT INTO orders SELECT 200 + i, 900 + i, 1.0, 'placed', "
        "DATE '2024-03-01' FROM range(1, 6) t(i)"
    )

    _rc, payload = maintain_repo.dex("maintain", "grain")
    findings = {
        f["data"]["to_dataset"]: f
        for f in payload["data"]["findings"]
        if f["code"] == "join_orphans_increased"
    }
    # The new orders orphan both verified joins: customer_id -> customers
    # (unknown customers) and order_id -> stg_orders (not yet built there).
    finding = findings["warehouse.main.customers"]
    assert finding["identifier"] == "warehouse.main.orders"
    assert finding["column"] == "customer_id"
    assert finding["data"]["orphan_fraction_before"] == 0.0
    assert finding["data"]["orphan_fraction_after"] > 0.0
    assert finding["severity"] == "medium"


# --- issue #163: the declared channel reaches the fanout axis ---------------

_STG_ORDERS_WITH_DECLARED_FK = (
    "version: 2\n"
    "\n"
    "models:\n"
    "  - name: stg_orders\n"
    "    columns:\n"
    "      - name: order_id\n"
    "        tests: [unique, not_null]\n"
    "      - name: customer_id\n"
    "        tests:\n"
    "          - not_null\n"
    "          - relationships:\n"
    "              to: source('main', 'customers')\n"
    "              field: id\n"
)


def _declare_the_customer_fk(repo):
    """State the join in the project, then rebuild the map that pins it.

    The declaration has to exist before the `--verify` pass for the baseline to
    carry a measurement for it, which is the whole bootstrap this issue turns
    on: the fix is not retroactive over a snapshot taken before the join was
    declared.
    """

    repo.edit("models/staging/stg_orders.yml", _STG_ORDERS_WITH_DECLARED_FK)
    # --use-project is what folds the project's declared joins in at all; the
    # baseline fixture maps without it, so every edge there is inferred.
    rc, payload = repo.dex("explore", "map", "--verify", "--use-project")
    assert rc == 0 and payload["status"] == "ok", payload
    return payload


def test_a_declared_join_is_verified_and_reaches_the_baseline(maintain_repo):
    """The precondition #163 says is unreachable: `verified: true` on a
    declared edge. Asserted on the cache rather than the envelope, because the
    baseline is what `maintain grain` later reads."""

    _declare_the_customer_fk(maintain_repo)

    cache = json.loads(
        (maintain_repo.root / ".dex" / "cache.json").read_text(encoding="utf-8")
    )
    declared = [
        r
        for r in cache["relationships"]
        if r["kind"] == "declared" and r["from_columns"] == ["customer_id"]
    ]
    assert declared, "the project's relationships test produced no declared edge"
    for rel in declared:
        assert rel["verified"] is True
        assert rel["orphan_fraction"] == 0.0
        # The measurement must not have rewritten the declaration's own claim:
        # a declared join is asserted at 1.0 and stays there.
        assert rel["confidence"] == 1.0


def test_declared_join_fanout_regression_is_a_finding(maintain_repo):
    """#163's live consequence, end to end: a project that declares its joins
    used to lose the axis that validates them, and `maintain grain` returned a
    result indistinguishable from a clean join graph."""

    _declare_the_customer_fk(maintain_repo)
    maintain_repo.snapshot()
    # Orphan the *declared* edge specifically: it is stg_orders.customer_id ->
    # customers, so the rows have to land in stg_orders rather than in orders.
    maintain_repo.sql(
        "INSERT INTO stg_orders SELECT 200 + i, 900 + i, 1.0, 'placed', "
        "DATE '2024-03-01' FROM range(1, 6) t(i)"
    )

    rc, payload = maintain_repo.dex("maintain", "grain")
    assert rc == 0 and payload["status"] == "ok"
    findings = [
        f
        for f in payload["data"]["findings"]
        if f["code"] == "join_orphans_increased"
        and f["identifier"] == "warehouse.main.stg_orders"
        and f["column"] == "customer_id"
    ]
    assert len(findings) == 1, payload["data"]["findings"]
    assert findings[0]["data"]["orphan_fraction_before"] == 0.0
    assert findings[0]["data"]["orphan_fraction_after"] > 0.0
    # The baseline measured this declaration, so it is judged against that
    # before alone and never also against the bound (#1095).
    codes = {f["code"] for f in payload["data"]["findings"]}
    assert "declared_join_orphans" not in codes


# --- issue #1095: a join declared after the baseline is judged ---------------

_VIP_SOURCE = (
    "      - name: vip_customers\n"
    "        columns:\n"
    "          - name: id\n"
    "          - name: name\n"
)


def _declare_customer_fk_to(repo, table: str, field: str = "id") -> None:
    """Point the declared stg_orders.customer_id join at ``table``, a source
    in the `main` schema, without rebuilding the map or the baseline."""

    sources = repo.root / "models" / "staging" / "_dex_sources.yml"
    text = sources.read_text(encoding="utf-8")
    if table == "vip_customers" and "vip_customers" not in text:
        text = text.replace(
            "      - name: orders\n", _VIP_SOURCE + "      - name: orders\n"
        )
        sources.write_text(text, encoding="utf-8")
    repo.edit(
        "models/staging/stg_orders.yml",
        _STG_ORDERS_WITH_DECLARED_FK.replace(
            "source('main', 'customers')", f"source('main', '{table}')"
        ).replace("field: id", f"field: {field}"),
    )


def _declared_join_findings(payload):
    return [
        f for f in payload["data"]["findings"] if f["code"] == "declared_join_orphans"
    ]


@pytest.fixture
def judged_joins(monkeypatch):
    """Every declared-join check the run judged, with what its probe measured,
    so a test asserting silence can tell a join that held from one that was
    never planned or never probed."""

    from exmergo_dex_core.maintain import drift

    judged: list[tuple[str, str, str, float | None]] = []
    original = drift._declared_join_findings

    def recording(plan, refused):
        for check in plan.declared_join_checks or []:
            measured = check.measured_by or check.relationship
            judged.append(
                (
                    check.relationship.from_dataset,
                    check.relationship.to_dataset,
                    check.baseline,
                    measured.orphan_fraction,
                )
            )
        return original(plan, refused)

    monkeypatch.setattr(drift, "_declared_join_findings", recording)
    return judged


def test_a_join_pinned_while_already_wrong_is_held_to_the_bound(maintain_repo):
    """The issue's step 4, second case: the mis-declared join is already in
    the map when the baseline is pinned, so its 75% is the before and the
    relative comparison stays quiet however long the declaration is false."""

    maintain_repo.sql(
        "CREATE TABLE vip_customers AS SELECT * FROM customers WHERE id <= 10"
    )
    _declare_customer_fk_to(maintain_repo, "vip_customers")
    rc, payload = maintain_repo.dex("explore", "map", "--verify", "--use-project")
    assert rc == 0 and payload["status"] == "ok", payload
    maintain_repo.snapshot()

    rc, payload = maintain_repo.dex("maintain", "grain")
    assert rc == 0 and payload["status"] == "ok", payload
    (finding,) = _declared_join_findings(payload)
    assert finding["data"]["baseline"] == "measured"
    assert finding["data"]["orphan_fraction_baseline"] == 0.75
    assert finding["data"]["orphan_fraction"] == 0.75
    assert "has not held since it was pinned" in finding["detail"]
    assert not [
        f
        for f in payload["data"]["findings"]
        if f["code"] == "join_orphans_increased"
        and f["data"]["to_dataset"] == "warehouse.main.vip_customers"
    ]


def test_a_wrong_join_that_worsens_is_reported_once(maintain_repo, judged_joins):
    """Where the relative comparison does fire, it speaks for the join alone:
    one finding per join, not one per code."""

    maintain_repo.sql(
        "CREATE TABLE vip_customers AS SELECT * FROM customers WHERE id <= 10"
    )
    _declare_customer_fk_to(maintain_repo, "vip_customers")
    rc, payload = maintain_repo.dex("explore", "map", "--verify", "--use-project")
    assert rc == 0 and payload["status"] == "ok", payload
    maintain_repo.snapshot()
    maintain_repo.sql("DELETE FROM vip_customers WHERE id > 5")

    rc, payload = maintain_repo.dex("maintain", "grain")
    assert rc == 0 and payload["status"] == "ok", payload
    on_vip = [
        f
        for f in payload["data"]["findings"]
        if f.get("data", {}).get("to_dataset") == "warehouse.main.vip_customers"
    ]
    assert [f["code"] for f in on_vip] == ["join_orphans_increased"], on_vip
    # It was planned as a declared check and read the fanout pair's probe.
    assert (
        "warehouse.main.stg_orders",
        "warehouse.main.vip_customers",
        "measured",
        0.875,
    ) in judged_joins


def test_a_join_redeclared_after_the_baseline_is_held_to_the_bound(maintain_repo):
    """The issue's reproduction: the declared join is measured into the
    baseline, then re-pointed at a parent holding a quarter of the keys. The
    baseline has no edge with the new endpoints, so `join_orphans_increased`
    has nothing to compare and used to be the only code that could speak."""

    maintain_repo.sql(
        "CREATE TABLE vip_customers AS SELECT * FROM customers WHERE id <= 10"
    )
    _declare_the_customer_fk(maintain_repo)
    maintain_repo.snapshot()

    _declare_customer_fk_to(maintain_repo, "vip_customers")
    rc, payload = maintain_repo.dex("maintain", "grain")
    assert rc == 0 and payload["status"] == "ok", payload

    (finding,) = _declared_join_findings(payload)
    assert finding["identifier"] == "warehouse.main.stg_orders"
    assert finding["column"] == "customer_id"
    # customer_id runs 1..40 and the new parent holds 1..10.
    assert finding["data"]["orphan_fraction"] == 0.75
    assert finding["data"]["baseline"] == "absent"
    assert finding["data"]["to_dataset"] == "warehouse.main.vip_customers"
    assert finding["data"]["threshold"] == 0.2
    assert finding["severity"] == "high"
    assert "rather than drift" in finding["detail"]
    # Not a regression of anything the baseline measured.
    assert not [
        f
        for f in payload["data"]["findings"]
        if f["code"] == "join_orphans_increased"
        and f["data"]["to_dataset"] == "warehouse.main.vip_customers"
    ]


def test_a_join_declared_after_the_baseline_that_holds_is_quiet(
    maintain_repo, judged_joins
):
    """The control: a parent holding every key, declared after the snapshot.
    Name inference never matches `vip_customers`, so the baseline holds no
    edge to it and the join is planned, probed, and found to hold."""

    maintain_repo.sql("CREATE TABLE vip_customers AS SELECT * FROM customers")
    maintain_repo.snapshot()
    _declare_customer_fk_to(maintain_repo, "vip_customers")

    rc, payload = maintain_repo.dex("maintain", "grain")
    assert rc == 0 and payload["status"] == "ok", payload
    assert _declared_join_findings(payload) == []
    assert judged_joins == [
        ("warehouse.main.stg_orders", "warehouse.main.vip_customers", "absent", 0.0)
    ]


def test_a_declared_join_under_the_bound_is_not_reported(maintain_repo, judged_joins):
    maintain_repo.sql(
        "CREATE TABLE vip_customers AS SELECT * FROM customers WHERE id <= 36"
    )
    maintain_repo.snapshot()
    _declare_customer_fk_to(maintain_repo, "vip_customers")

    rc, payload = maintain_repo.dex("maintain", "grain")
    assert rc == 0 and payload["status"] == "ok", payload
    # 4 of 40 keys orphaned is 10%: real, and a sparse join can be legitimate.
    assert _declared_join_findings(payload) == []
    assert judged_joins == [
        ("warehouse.main.stg_orders", "warehouse.main.vip_customers", "absent", 0.1)
    ]


def test_a_declared_join_naming_a_missing_column_is_said_not_passed(maintain_repo):
    maintain_repo.snapshot()
    _declare_customer_fk_to(maintain_repo, "customers", field="customer_key")

    rc, payload = maintain_repo.dex("maintain", "grain")
    assert rc == 0 and payload["status"] == "ok", payload
    assert _declared_join_findings(payload) == []
    assert any(
        "warehouse.main.customers.customer_key" in w and "orphans were not checked" in w
        for w in payload["warnings"]
    ), payload["warnings"]


def test_a_declared_join_that_does_not_resolve_is_said_not_passed(maintain_repo):
    maintain_repo.snapshot()
    _declare_customer_fk_to(maintain_repo, "vip_customers")  # no such table

    rc, payload = maintain_repo.dex("maintain", "grain")
    assert rc == 0 and payload["status"] == "ok", payload
    assert any(
        "were not checked for orphans" in w and "vip_customers" in w
        for w in payload["warnings"]
    ), payload["warnings"]


def test_declared_join_findings_report_what_went_unmeasured():
    """The two ways a planned declared join yields no fraction are noted on the
    plan rather than read as a join that held."""

    from exmergo_dex_core.cache import Relationship, RelationshipKind
    from exmergo_dex_core.maintain import drift
    from exmergo_dex_core.maintain.drift import DeclaredJoinCheck, GrainPlan

    def declared(child: str, **measured) -> Relationship:
        return Relationship(
            from_dataset=child,
            from_columns=["parent_id"],
            to_dataset="db.main.parent",
            to_columns=["id"],
            kind=RelationshipKind.DECLARED,
            confidence=1.0,
            **measured,
        )

    refused = declared("db.main.refused")
    empty = declared("db.main.empty", verified=True)
    composite = Relationship(
        from_dataset="db.main.lines",
        from_columns=["order_id", "line_no"],
        to_dataset="db.main.order_lines",
        to_columns=["order_id", "line_no"],
        kind=RelationshipKind.DECLARED,
        verified=True,
        orphan_fraction=0.3,
    )
    plan = GrainPlan(
        key_checks=[],
        fanout_pairs=[],
        composite_checks=[],
        declared_composite_checks=[],
        notes=[],
        declared_join_checks=[
            DeclaredJoinCheck(refused, "absent"),
            DeclaredJoinCheck(empty, "absent"),
            DeclaredJoinCheck(composite, "unmeasured"),
        ],
    )

    findings = drift._declared_join_findings(plan, [(refused, "refused: boom")])

    (finding,) = findings
    assert finding.severity == "medium"
    assert finding.data["baseline"] == "unmeasured"
    assert finding.data["from_columns"] == ["order_id", "line_no"]
    assert "(order_id, line_no)" in finding.detail
    assert "no orphan fraction to compare" in finding.detail
    assert plan.notes == [
        "a declared join was not checked for orphans: refused: boom",
        "the declared join db.main.empty.parent_id -> db.main.parent.id has no "
        "non-null keys on db.main.empty, so it had no orphans to count",
    ]


def test_dropped_key_column_is_left_to_the_schema_axis(maintain_repo):
    maintain_repo.snapshot()
    maintain_repo.sql("ALTER TABLE customers DROP id")

    rc, payload = maintain_repo.dex("maintain", "grain", "customers")
    assert rc == 0 and payload["status"] == "ok"
    assert payload["data"]["finding_count"] == 0


def test_scope_limits_the_scan(maintain_repo):
    maintain_repo.snapshot()
    maintain_repo.sql("INSERT INTO orders SELECT * FROM orders WHERE order_id <= 10")

    rc, payload = maintain_repo.dex("maintain", "grain", "customers")
    assert rc == 0 and payload["status"] == "ok"
    assert payload["data"]["finding_count"] == 0


def test_fully_null_join_side_columns_name_the_failed_join(maintain_repo):
    """A left join that matches no rows leaves every projected right-side
    column NULL; the finding must retain the join that explains the symptom."""

    maintain_repo.sql(
        "CREATE TABLE failed_join_orders AS "
        "SELECT o.order_id, o.customer_id, c.name AS customer_name "
        "FROM orders o LEFT JOIN customers c ON 1 = 0"
    )
    rc, payload = maintain_repo.dex("explore", "map", "--verify")
    assert rc == 0 and payload["status"] == "ok", payload
    maintain_repo.snapshot()

    rc, payload = maintain_repo.dex("maintain", "grain", "failed_join_orders")
    assert rc == 0 and payload["status"] == "ok", payload
    findings = [
        finding
        for finding in payload["data"]["findings"]
        if finding["code"] == "fully_null_column"
        and finding["identifier"] == "warehouse.main.failed_join_orders"
    ]
    assert [finding["column"] for finding in findings] == ["customer_name"]
    assert findings[0]["severity"] == "high"
    assert any(
        join["to_dataset"] == "warehouse.main.customers"
        for join in findings[0]["data"]["joins"]
    )


def test_fully_null_computed_column_on_small_table_is_low_severity(maintain_repo):
    """A fully NULL computed column on a small table should have low severity."""
    maintain_repo.sql(
        "CREATE TABLE small_null_values AS "
        "SELECT i AS id, NULL::VARCHAR AS computed_value "
        "FROM range(1, 10) t(i)"
    )
    rc, payload = maintain_repo.dex("explore", "map")
    assert rc == 0 and payload["status"] == "ok", payload
    maintain_repo.snapshot()

    rc, payload = maintain_repo.dex("maintain", "grain", "small_null_values")
    assert rc == 0 and payload["status"] == "ok", payload

    findings = [
        finding
        for finding in payload["data"]["findings"]
        if finding["code"] == "fully_null_column"
        and finding["identifier"] == "warehouse.main.small_null_values"
    ]

    assert len(findings) == 1, payload["data"]["findings"]
    assert findings[0]["column"] == "computed_value"
    assert findings[0]["severity"] == "low"
    assert findings[0]["data"]["severity_floor_applied"] is True
    assert findings[0]["data"]["grain_min_rows"] == 100


def test_fully_null_computed_column_with_unrelated_join_is_low_severity(
    maintain_repo,
):
    """An unrelated outgoing relationship must not raise computed NULL severity."""
    maintain_repo.sql(
        "CREATE TABLE small_null_with_join AS "
        "SELECT i AS id, NULL::VARCHAR AS computed_value, "
        "(i % 40) + 1 AS customer_id "
        "FROM range(1, 10) t(i)"
    )

    rc, payload = maintain_repo.dex("explore", "map", "--verify")
    assert rc == 0 and payload["status"] == "ok", payload
    maintain_repo.snapshot()

    rc, payload = maintain_repo.dex("maintain", "grain", "small_null_with_join")
    assert rc == 0 and payload["status"] == "ok", payload

    findings = [
        finding
        for finding in payload["data"]["findings"]
        if finding["code"] == "fully_null_column"
        and finding["identifier"] == "warehouse.main.small_null_with_join"
    ]

    assert len(findings) == 1, payload["data"]["findings"]
    assert findings[0]["column"] == "computed_value"
    assert findings[0]["severity"] == "low"


def test_mostly_null_column_is_a_low_severity_near_miss(maintain_repo):
    maintain_repo.sql(
        "CREATE TABLE optional_values AS "
        "SELECT i AS id, CASE WHEN i <= 96 THEN NULL ELSE 'present' END AS note "
        "FROM range(1, 101) t(i)"
    )
    rc, payload = maintain_repo.dex("explore", "map")
    assert rc == 0 and payload["status"] == "ok", payload
    maintain_repo.snapshot()

    rc, payload = maintain_repo.dex("maintain", "grain", "optional_values")
    assert rc == 0 and payload["status"] == "ok", payload
    findings = [
        finding
        for finding in payload["data"]["findings"]
        if finding["identifier"] == "warehouse.main.optional_values"
    ]
    assert len(findings) == 1
    assert findings[0]["code"] == "mostly_null_column"
    assert findings[0]["column"] == "note"
    assert findings[0]["severity"] == "low"
    assert findings[0]["data"]["null_fraction"] == 0.96


def test_empty_relation_reports_no_rows_once(maintain_repo):
    maintain_repo.sql("CREATE TABLE empty_result (id INTEGER, detail VARCHAR)")
    rc, payload = maintain_repo.dex("explore", "map")
    assert rc == 0 and payload["status"] == "ok", payload
    maintain_repo.snapshot()

    rc, payload = maintain_repo.dex("maintain", "grain", "empty_result")
    assert rc == 0 and payload["status"] == "ok", payload
    findings = [
        finding
        for finding in payload["data"]["findings"]
        if finding["identifier"] == "warehouse.main.empty_result"
    ]
    assert len(findings) == 1
    assert findings[0]["code"] == "no_rows"
    assert findings[0]["column"] is None


def test_metadata_only_baseline_warns_grain_has_nothing(dex, tmp_path):
    import duckdb

    root = tmp_path / "bare"
    root.mkdir()
    db_path = root / "warehouse.duckdb"
    conn = duckdb.connect(str(db_path))
    conn.execute("CREATE TABLE items (id INTEGER)")
    conn.close()
    (root / ".dex").mkdir()
    (root / ".dex" / "config.yml").write_text(
        f"connector: duckdb\nduckdb:\n  path: {db_path}\n", encoding="utf-8"
    )
    dex("--repo-root", str(root), "maintain", "snapshot")

    rc, payload = dex("--repo-root", str(root), "maintain", "grain")
    assert rc == 0 and payload["status"] == "ok"
    assert payload["data"]["finding_count"] == 1
    assert payload["data"]["findings"][0]["code"] == "no_rows"
    assert any("metadata-only" in w for w in payload["warnings"])


def test_estimated_row_counts_cannot_fabricate_duplicates():
    """An adapter whose free row counts are planner estimates (Postgres
    reltuples) must not produce key_lost_uniqueness findings from the estimate
    alone: grain_drift re-reads the metadata after the distinct scan, and the
    adapter serves the exact count that scan paid for."""

    from exmergo_dex_core.adapters.base import ColumnMeta, ObjectMeta
    from exmergo_dex_core.cache import Dataset
    from exmergo_dex_core.maintain.drift import GrainPlan, grain_drift

    class EstimatingAdapter:
        name = "stub"
        dialect = "duckdb"

        def __init__(self):
            self.scanned = False

        def table_metadata(self, identifier):
            # 1200 is the stale planner estimate; 1000 is the exact count the
            # distinct scan carried (COUNT(*) rides along on Postgres).
            rows = 1000 if self.scanned else 1200
            meta = ObjectMeta(
                identifier=identifier,
                object_type="table",
                schema="s",
                name="t",
                row_count=rows,
                byte_size=None,
                column_count=1,
            )
            return meta, [
                ColumnMeta(name="id", data_type="INTEGER", nullable=False, ordinal=0)
            ]

        def exact_distinct_counts(self, identifier, columns):
            self.scanned = True
            return dict.fromkeys(columns, 1000)

    dataset = Dataset(identifier="db.s.t", candidate_keys=[["id"]], grain=["id"])
    plan = GrainPlan(
        key_checks=[(dataset, ["id"], 1200)],
        fanout_pairs=[],
        composite_checks=[],
        declared_composite_checks=[],
        notes=[],
    )
    findings = grain_drift(EstimatingAdapter(), plan)
    assert findings == []


# --- the row-count floor: a small table's lost uniqueness means less (#280) -------


class _SmallKeyAdapter:
    """A single-column key check over a table of a given size, with a fixed
    distinct count -- exactly what a row-count floor needs to exercise."""

    name = "stub"
    dialect = "duckdb"

    def __init__(self, row_count: int, distinct: int):
        self.row_count = row_count
        self.distinct = distinct

    def table_metadata(self, identifier):
        from exmergo_dex_core.adapters.base import ColumnMeta, ObjectMeta

        meta = ObjectMeta(
            identifier=identifier,
            object_type="table",
            schema="s",
            name="t",
            row_count=self.row_count,
            byte_size=None,
            column_count=1,
        )
        return meta, [
            ColumnMeta(name="flag", data_type="BOOLEAN", nullable=False, ordinal=0)
        ]

    def exact_distinct_counts(self, identifier, columns):
        return dict.fromkeys(columns, self.distinct)


def _small_key_plan(row_count: int):
    from exmergo_dex_core.cache import Dataset
    from exmergo_dex_core.maintain.drift import GrainPlan

    dataset = Dataset(identifier="db.s.t", candidate_keys=[["flag"]], grain=["flag"])
    return GrainPlan(
        key_checks=[(dataset, ["flag"], row_count)],
        fanout_pairs=[],
        composite_checks=[],
        declared_composite_checks=[],
        notes=[],
    )


def test_lost_uniqueness_below_the_row_floor_is_damped_to_low():
    """The issue's own example: a 4-row table whose boolean column "loses" a
    uniqueness it never meaningfully had. Damped, not dropped: it is still a
    finding, just not at `high`."""

    from exmergo_dex_core.maintain.drift import grain_drift

    findings = grain_drift(_SmallKeyAdapter(4, 2), _small_key_plan(4))
    assert len(findings) == 1
    finding = findings[0]
    assert finding.severity == "low"
    assert finding.data["severity_floor_applied"] is True
    assert finding.data["grain_min_rows"] == 100
    assert "capped at low" in finding.detail


def test_lost_uniqueness_at_or_above_the_row_floor_stays_high():
    from exmergo_dex_core.maintain.drift import grain_drift

    findings = grain_drift(_SmallKeyAdapter(200, 150), _small_key_plan(200))
    assert len(findings) == 1
    finding = findings[0]
    assert finding.severity == "high"
    assert "severity_floor_applied" not in finding.data
    assert "capped at low" not in finding.detail


def test_the_row_floor_is_configurable():
    """The same shape `test_lost_uniqueness_below_the_row_floor_is_damped_to_low`
    damps at the default floor stays `high` once the floor is lowered below the
    table's own row count."""

    from exmergo_dex_core.maintain.drift import grain_drift

    findings = grain_drift(_SmallKeyAdapter(4, 2), _small_key_plan(4), min_rows=2)
    assert findings[0].severity == "high"
    assert "severity_floor_applied" not in findings[0].data


def test_the_row_floor_is_configurable_via_dex_config(maintain_repo):
    """The acceptance criterion in its own words: the threshold is
    configurable in `.dex/config.yml`, exercised through the CLI end to end
    rather than by calling `grain_drift` directly."""

    # 210 rows after the duplicate insert (test_duplicated_key_is_detected_exactly's
    # own baseline shape): a floor above that turns the same regression low.
    # Rewritten in full (matching the fixture's own raw-YAML setup) rather
    # than via save_config, which would drop the connector/path the fixture
    # already wrote there.
    (maintain_repo.root / ".dex" / "config.yml").write_text(
        f"connector: duckdb\nduckdb:\n  path: {maintain_repo.db_path}\n"
        "maintain:\n  grain_min_rows: 500\n",
        encoding="utf-8",
    )
    maintain_repo.snapshot()
    maintain_repo.sql("INSERT INTO orders SELECT * FROM orders WHERE order_id <= 10")

    rc, payload = maintain_repo.dex("maintain", "grain")
    assert rc == 0 and payload["status"] == "ok"
    findings = [
        f for f in payload["data"]["findings"] if f["code"] == "key_lost_uniqueness"
    ]
    assert len(findings) == 1
    assert findings[0]["severity"] == "low"
    assert findings[0]["data"]["severity_floor_applied"] is True
    assert findings[0]["data"]["grain_min_rows"] == 500


# --- composite keys ---------------------------------------------------------------


class _ComboAdapter:
    """Stub for the composite path: serves metadata for one two-column table
    and answers combination probes with a configured count."""

    name = "stub"
    dialect = "duckdb"

    def __init__(self, rows: int, combo_count: int | None):
        self.rows = rows
        self.combo_count = combo_count
        self.combo_calls: list[list[list[str]]] = []

    def list_objects(self, *, include_views: bool = True):
        meta, _ = self.table_metadata("db.s.line_items")
        return [meta]

    def table_metadata(self, identifier):
        from exmergo_dex_core.adapters.base import ColumnMeta, ObjectMeta

        meta = ObjectMeta(
            identifier=identifier,
            object_type="table",
            schema="s",
            name="line_items",
            row_count=self.rows,
            byte_size=None,
            column_count=2,
        )
        columns = [
            ColumnMeta(name=n, data_type="INTEGER", nullable=False, ordinal=i)
            for i, n in enumerate(["order_key", "line_number"])
        ]
        return meta, columns

    def exact_distinct_counts(self, identifier, columns):
        raise AssertionError(
            f"composite members must never be checked one at a time: {columns}"
        )

    def distinct_combination_counts(self, identifier, combinations):
        self.combo_calls.append([list(c) for c in combinations])
        return {tuple(c): self.combo_count for c in combinations}


def _composite_snapshot():
    from exmergo_dex_core.cache import Dataset
    from exmergo_dex_core.maintain.snapshot import Snapshot, WarehouseBaseline

    dataset = Dataset(
        identifier="db.s.line_items",
        candidate_keys=[["order_key", "line_number"]],
        grain=["order_key", "line_number"],
        composite_keys=[["order_key", "line_number"]],
    )
    snap = Snapshot.model_construct(
        warehouse=WarehouseBaseline.model_construct(
            datasets=[dataset], relationships=[]
        )
    )
    return dataset, snap


def test_composite_grain_plans_the_combination_never_the_members():
    from exmergo_dex_core.maintain.drift import grain_plan

    _dataset, snap = _composite_snapshot()
    plan = grain_plan(_ComboAdapter(rows=1000, combo_count=1000), snap)
    assert plan.key_checks == []
    assert len(plan.composite_checks) == 1
    _ds, combos, rows = plan.composite_checks[0]
    assert combos == [["order_key", "line_number"]]
    assert rows == 1000


def test_composite_key_lost_uniqueness_is_detected():
    from exmergo_dex_core.maintain.drift import GrainPlan, grain_drift

    dataset, _snap = _composite_snapshot()
    plan = GrainPlan(
        key_checks=[],
        fanout_pairs=[],
        composite_checks=[(dataset, [["order_key", "line_number"]], 1000)],
        declared_composite_checks=[],
        notes=[],
    )
    adapter = _ComboAdapter(rows=1000, combo_count=950)
    findings = grain_drift(adapter, plan)
    assert len(findings) == 1
    finding = findings[0]
    assert finding.code == "key_lost_uniqueness"
    assert finding.column == "order_key, line_number"
    assert "no longer unique" in finding.detail
    assert finding.data == {
        "columns": ["order_key", "line_number"],
        "distinct_count": 950,
        "row_count": 1000,
        "was_grain": True,
    }


def test_composite_lost_uniqueness_below_the_row_floor_is_damped_too():
    """The same floor applies to the composite path (#280): it is one damping
    rule shared by every uniqueness-regression finding, not a special case of
    the single-column one."""

    from exmergo_dex_core.maintain.drift import GrainPlan, grain_drift

    dataset, _snap = _composite_snapshot()
    plan = GrainPlan(
        key_checks=[],
        fanout_pairs=[],
        composite_checks=[(dataset, [["order_key", "line_number"]], 10)],
        declared_composite_checks=[],
        notes=[],
    )
    adapter = _ComboAdapter(rows=10, combo_count=8)
    findings = grain_drift(adapter, plan)
    assert len(findings) == 1
    assert findings[0].severity == "low"
    assert findings[0].data["severity_floor_applied"] is True


def test_composite_check_is_quiet_when_the_key_still_holds():
    from exmergo_dex_core.maintain.drift import GrainPlan, grain_drift

    dataset, _snap = _composite_snapshot()
    plan = GrainPlan(
        key_checks=[],
        fanout_pairs=[],
        composite_checks=[(dataset, [["order_key", "line_number"]], 1000)],
        declared_composite_checks=[],
        notes=[],
    )
    findings = grain_drift(_ComboAdapter(rows=1000, combo_count=1000), plan)
    assert findings == []


def test_adapter_without_combination_counts_skips_composite_checks():
    from exmergo_dex_core.maintain.drift import GrainPlan, grain_drift

    dataset, _snap = _composite_snapshot()
    plan = GrainPlan(
        key_checks=[],
        fanout_pairs=[],
        composite_checks=[(dataset, [["order_key", "line_number"]], 1000)],
        declared_composite_checks=[],
        notes=[],
    )
    adapter = _ComboAdapter(rows=1000, combo_count=950)
    adapter.distinct_combination_counts = None  # shadow: adapter can't probe
    assert grain_drift(adapter, plan) == []


def test_composite_grain_drift_end_to_end(dex, tmp_path):
    """A composite-grain fact table drifts: after the baseline, a duplicated
    (order_key, line_number) row must surface as one combination-level finding,
    with no per-member noise."""

    import duckdb

    root = tmp_path / "composite"
    root.mkdir()
    db_path = root / "warehouse.duckdb"
    conn = duckdb.connect(str(db_path))
    conn.execute(
        "CREATE TABLE line_items AS "
        "SELECT o.range::INTEGER AS order_key, l.range::INTEGER AS line_number, "
        "(l.range % 2)::INTEGER AS quantity "
        "FROM range(1, 501) o, range(1, 5) l"
    )
    conn.close()
    (root / ".dex").mkdir()
    (root / ".dex" / "config.yml").write_text(
        f"connector: duckdb\nduckdb:\n  path: {db_path}\n", encoding="utf-8"
    )
    rc, _payload = dex("--repo-root", str(root), "explore", "map")
    assert rc == 0
    rc, _payload = dex("--repo-root", str(root), "maintain", "snapshot")
    assert rc == 0

    conn = duckdb.connect(str(db_path))
    conn.execute("INSERT INTO line_items VALUES (1, 1, 1)")
    conn.close()

    rc, payload = dex("--repo-root", str(root), "maintain", "grain")
    assert rc == 0 and payload["status"] == "ok"
    findings = [
        f for f in payload["data"]["findings"] if f["code"] == "key_lost_uniqueness"
    ]
    assert len(findings) == 1
    finding = findings[0]
    assert finding["column"] == "order_key, line_number"
    assert finding["data"]["columns"] == ["order_key", "line_number"]
    assert finding["data"]["distinct_count"] == 2000
    assert finding["data"]["row_count"] == 2001


def _declared_composite_repo(root, db_path, *, declare_composite: bool) -> None:
    """A line_items fact table (order_key, line_number, quantity), 500*4 rows,
    plus a dbt project. ``declare_composite`` picks which #169 scenario to
    build: the new composite declaration, or the OLD single-column mechanism
    misapplied to one member of what is actually a composite key (the issue's
    opening complaint) -- a regression proving that path still never reaches
    grain_plan's single-column check set."""

    (root / "models").mkdir(parents=True)
    (root / "dbt_project.yml").write_text(
        'name: dex_test\nversion: "1.0.0"\nmodel-paths: ["models"]\n',
        encoding="utf-8",
    )
    if declare_composite:
        test_block = (
            "    tests:\n"
            "      - unique_combination_of_columns:\n"
            "          combination_of_columns: [order_key, line_number]\n"
        )
    else:
        test_block = "    columns:\n      - name: order_key\n        tests: [unique]\n"
    (root / "models" / "schema.yml").write_text(
        f"version: 2\nmodels:\n  - name: line_items\n{test_block}",
        encoding="utf-8",
    )


def test_declared_composite_key_drift_end_to_end(dex, tmp_path):
    """#169: a declared composite key is elected as the grain (measurement
    alone would also find this one, since the fixture has few candidate
    pairs, but the point is the DECLARED path reaches maintain grain
    correctly, not just measurement's), and a genuine later break is reported
    as one combination-level finding -- exactly like the measurement-only
    end-to-end test above, now driven by declaration."""

    import duckdb

    root = tmp_path / "composite"
    db_path = root / "warehouse.duckdb"
    root.mkdir()
    conn = duckdb.connect(str(db_path))
    conn.execute(
        "CREATE TABLE line_items AS "
        "SELECT o.range::INTEGER AS order_key, l.range::INTEGER AS line_number, "
        "(l.range % 2)::INTEGER AS quantity "
        "FROM range(1, 501) o, range(1, 5) l"
    )
    conn.close()
    (root / ".dex").mkdir()
    (root / ".dex" / "config.yml").write_text(
        f"connector: duckdb\nduckdb:\n  path: {db_path}\n", encoding="utf-8"
    )
    _declared_composite_repo(root, db_path, declare_composite=True)

    rc, _payload = dex("--repo-root", str(root), "explore", "map", "--use-project")
    assert rc == 0
    from exmergo_dex_core.storage import FilesystemStore

    cache = FilesystemStore(root).load_cache()
    (line_items,) = [d for d in cache.datasets if d.identifier.endswith(".line_items")]
    assert line_items.grain == ["order_key", "line_number"]

    rc, _payload = dex("--repo-root", str(root), "maintain", "snapshot")
    assert rc == 0

    conn = duckdb.connect(str(db_path))
    conn.execute("INSERT INTO line_items VALUES (1, 1, 1)")
    conn.close()

    rc, payload = dex("--repo-root", str(root), "maintain", "grain")
    assert rc == 0 and payload["status"] == "ok"
    findings = [
        f for f in payload["data"]["findings"] if f["code"] == "key_lost_uniqueness"
    ]
    assert len(findings) == 1
    assert findings[0]["column"] == "order_key, line_number"
    assert findings[0]["data"]["columns"] == ["order_key", "line_number"]


def test_declaring_one_member_of_a_composite_key_never_fires_key_lost_uniqueness(
    dex, tmp_path
):
    """The issue's opening complaint, pinned as a named regression: declaring
    ONE column of what is actually a composite key as `unique` (the only thing
    the old single-column mechanism could express) must never reach
    grain_plan's single-column check set -- declared_keys was never wired to
    it in the first place, so this was already safe; this test keeps it that
    way on purpose."""

    import duckdb

    root = tmp_path / "composite"
    db_path = root / "warehouse.duckdb"
    root.mkdir()
    conn = duckdb.connect(str(db_path))
    conn.execute(
        "CREATE TABLE line_items AS "
        "SELECT o.range::INTEGER AS order_key, l.range::INTEGER AS line_number, "
        "(l.range % 2)::INTEGER AS quantity "
        "FROM range(1, 501) o, range(1, 5) l"
    )
    conn.close()
    (root / ".dex").mkdir()
    (root / ".dex" / "config.yml").write_text(
        f"connector: duckdb\nduckdb:\n  path: {db_path}\n", encoding="utf-8"
    )
    _declared_composite_repo(root, db_path, declare_composite=False)

    rc, _payload = dex("--repo-root", str(root), "explore", "map", "--use-project")
    assert rc == 0
    from exmergo_dex_core.storage import FilesystemStore

    cache = FilesystemStore(root).load_cache()
    (line_items,) = [d for d in cache.datasets if d.identifier.endswith(".line_items")]
    # The wrong declaration was actually read (not silently ignored) and
    # contradicted by measurement, exactly like any other declared-unique
    # contradiction -- never mutating candidate_keys/grain.
    assert any(
        "order_key is declared unique" in n and "duplicates" in n
        for n in line_items.data_quality
    )
    assert ["order_key"] not in line_items.candidate_keys

    rc, _payload = dex("--repo-root", str(root), "maintain", "snapshot")
    assert rc == 0

    rc, payload = dex("--repo-root", str(root), "maintain", "grain")
    assert rc == 0 and payload["status"] == "ok"
    assert payload["data"]["finding_count"] == 0


def test_grain_estimate_prices_composite_checks():
    from exmergo_dex_core.maintain.drift import GrainPlan, grain_estimate

    dataset, _snap = _composite_snapshot()
    plan = GrainPlan(
        key_checks=[],
        fanout_pairs=[],
        composite_checks=[(dataset, [["order_key", "line_number"]], 1000)],
        declared_composite_checks=[],
        notes=[],
    )
    priced: list[str] = []

    adapter = _ComboAdapter(rows=1000, combo_count=1000)
    adapter.query_estimate = lambda sql: priced.append(sql) or 7.0
    total, per_table = grain_estimate(adapter, plan)
    assert total == 7.0
    assert per_table == {"db.s.line_items": 7.0}
    assert len(priced) == 1
    assert "SELECT DISTINCT" in priced[0]


def test_declared_grain_not_unique_below_the_row_floor_is_damped_too():
    """And the third site: a declared grain that fails on a small table is
    just as much a small-sample artifact as a measured one (#280)."""

    from exmergo_dex_core.maintain.drift import GrainPlan, grain_drift

    dataset, _snap = _composite_snapshot()
    plan = GrainPlan(
        key_checks=[],
        fanout_pairs=[],
        composite_checks=[],
        declared_composite_checks=[(dataset, [["order_key", "line_number"]], 10)],
        notes=[],
    )
    adapter = _ComboAdapter(rows=10, combo_count=8)
    findings = grain_drift(adapter, plan)
    assert len(findings) == 1
    assert findings[0].code == "declared_grain_not_unique"
    assert findings[0].severity == "low"
    assert findings[0].data["severity_floor_applied"] is True


# --- declared grains: the combination the project claims ------------------------
#
# Measurement and declaration disagree by design. Explore lets a proven single
# column win the grain verdict over a declared composite, and `candidate_keys`
# stays measurement-only because an unmeasured declared key is a claim, not a
# baseline. Both are right for a cache, and together they left the grain a project
# actually declares unverified on exactly the fact tables where it matters. These
# cover reading it at plan time instead, which is what keeps the cache clean.


def _declaring(*composites: tuple[str, list[str]]):
    from exmergo_dex_core.dbt_project import DeclaredCompositeKey, ProjectDefinitions

    return ProjectDefinitions(
        present=True,
        declared_composite_keys=[
            DeclaredCompositeKey(model=model, columns=columns, source="yaml")
            for model, columns in composites
        ],
    )


def _single_key_snapshot():
    """A dataset whose *measured* grain is one column, as explore records it when
    a proven single key beats a declared composite."""

    from exmergo_dex_core.cache import Dataset
    from exmergo_dex_core.maintain.snapshot import Snapshot, WarehouseBaseline

    dataset = Dataset(
        identifier="db.s.line_items",
        candidate_keys=[["order_key"]],
        grain=["order_key"],
    )
    return dataset, Snapshot.model_construct(
        warehouse=WarehouseBaseline.model_construct(
            datasets=[dataset], relationships=[]
        )
    )


class _SingleAndComboAdapter(_ComboAdapter):
    """`_ComboAdapter` with the single-column check allowed: the declared cases
    need a dataset that has both a measured single key and a declared
    combination."""

    def __init__(self, rows: int, combo_count: int | None, key_count: int):
        super().__init__(rows, combo_count)
        self.key_count = key_count

    def exact_distinct_counts(self, identifier, columns):
        return dict.fromkeys(columns, self.key_count)


def test_a_declared_grain_measurement_never_proved_is_planned_and_verified():
    from exmergo_dex_core.maintain.drift import grain_drift, grain_plan

    dataset, snap = _single_key_snapshot()
    adapter = _SingleAndComboAdapter(rows=1000, combo_count=900, key_count=1000)
    plan = grain_plan(
        adapter, snap, None, _declaring(("line_items", ["order_key", "line_number"]))
    )

    # The measured single key still goes through key_checks; the declaration is a
    # separate list because a failure on it is a separate fact.
    assert plan.key_checks == [(dataset, ["order_key"], 1000)]
    assert plan.composite_checks == []
    assert plan.declared_composite_checks == [
        (dataset, [["order_key", "line_number"]], 1000)
    ]
    assert plan.notes == []

    findings = grain_drift(adapter, plan)
    assert [f.code for f in findings] == ["declared_grain_not_unique"]
    finding = findings[0]
    assert finding.column == "order_key, line_number"
    assert finding.data["columns"] == ["order_key", "line_number"]
    assert finding.data["declared"] is True
    # Nothing lapsed here: there was never a measurement saying this held, so
    # "no longer" would be a false account of the same two numbers.
    assert "no longer" not in finding.detail
    assert "declares" in finding.detail


def test_a_declared_grain_that_holds_reports_nothing():
    from exmergo_dex_core.maintain.drift import grain_drift, grain_plan

    _dataset, snap = _single_key_snapshot()
    adapter = _SingleAndComboAdapter(rows=1000, combo_count=1000, key_count=1000)
    plan = grain_plan(
        adapter, snap, None, _declaring(("line_items", ["order_key", "line_number"]))
    )
    assert grain_drift(adapter, plan) == []


def test_a_declared_grain_measurement_also_proved_is_checked_once():
    """A declaration duplicating a measured composite is checked as the measured
    one: it has a baseline, so `key_lost_uniqueness` is the true statement about
    it and the declared code would be a downgrade. Order and case are the
    project's spelling, not part of the claim."""

    from exmergo_dex_core.maintain.drift import grain_drift, grain_plan

    dataset, snap = _composite_snapshot()
    adapter = _ComboAdapter(rows=1000, combo_count=950)
    plan = grain_plan(
        adapter, snap, None, _declaring(("line_items", ["LINE_NUMBER", "order_key"]))
    )
    assert plan.composite_checks == [(dataset, [["order_key", "line_number"]], 1000)]
    assert plan.declared_composite_checks == []

    findings = grain_drift(adapter, plan)
    assert [f.code for f in findings] == ["key_lost_uniqueness"]
    assert adapter.combo_calls == [[["order_key", "line_number"]]]


def test_an_unresolvable_declared_grain_is_noted_rather_than_dropped():
    """A declaration naming no warehouse object, or several, is not verified, and
    an unverified grain must not read like a holding one: "no finding" is what
    both look like from the envelope."""

    from exmergo_dex_core.maintain.drift import grain_plan

    _dataset, snap = _single_key_snapshot()
    adapter = _SingleAndComboAdapter(rows=1000, combo_count=900, key_count=1000)
    plan = grain_plan(
        adapter, snap, None, _declaring(("nowhere", ["order_key", "line_number"]))
    )

    assert plan.declared_composite_checks == []
    assert len(plan.notes) == 1
    assert "nowhere" in plan.notes[0] and "not verified" in plan.notes[0]


def test_a_connector_that_cannot_probe_combinations_says_so():
    from exmergo_dex_core.maintain.drift import grain_plan

    _dataset, snap = _single_key_snapshot()
    adapter = _SingleAndComboAdapter(rows=1000, combo_count=900, key_count=1000)
    adapter.distinct_combination_counts = None  # shadow: adapter can't probe

    plan = grain_plan(
        adapter, snap, None, _declaring(("line_items", ["order_key", "line_number"]))
    )
    assert plan.declared_composite_checks == []
    assert len(plan.notes) == 1
    assert "cannot probe column combinations" in plan.notes[0]


def test_grain_estimate_prices_the_declared_checks_too():
    """The plan is the one survey both the estimate and the run read, so a scan
    that reaches execution without appearing here is spend nobody saw."""

    from exmergo_dex_core.maintain.drift import grain_estimate, grain_plan

    _dataset, snap = _single_key_snapshot()
    adapter = _SingleAndComboAdapter(rows=1000, combo_count=900, key_count=1000)
    plan = grain_plan(
        adapter, snap, None, _declaring(("line_items", ["order_key", "line_number"]))
    )
    priced: list[str] = []
    adapter.query_estimate = lambda sql: priced.append(sql) or 3.0

    total, per_table = grain_estimate(adapter, plan)
    assert total == 6.0  # the single key, plus the declared combination
    assert per_table == {"db.s.line_items": 6.0}
    assert len(priced) == 2


def test_a_declared_grain_is_verified_on_a_table_the_baseline_never_captured():
    """The one way declared checks differ structurally from measured ones.

    A measured check needs a before to compare against, so it can only speak
    about an object the baseline captured. A declaration needs no before: the
    project's claim is the standard and the question is whether the data meets it
    today. Driving these off the baseline as well went quiet on a model built
    since the last snapshot, which is exactly when a newly declared grain is most
    likely to be wrong, and it went quiet *because* the declaration resolved: the
    unresolvable note disappeared as the situation got worse.
    """

    from exmergo_dex_core.maintain.drift import grain_drift, grain_plan
    from exmergo_dex_core.maintain.snapshot import Snapshot, WarehouseBaseline

    empty = Snapshot.model_construct(
        warehouse=WarehouseBaseline.model_construct(datasets=[], relationships=[])
    )
    adapter = _ComboAdapter(rows=1000, combo_count=900)
    plan = grain_plan(
        adapter, empty, None, _declaring(("line_items", ["order_key", "line_number"]))
    )

    assert plan.key_checks == [] and plan.composite_checks == []
    assert len(plan.declared_composite_checks) == 1
    dataset, combos, rows = plan.declared_composite_checks[0]
    assert dataset.identifier == "db.s.line_items"
    # Nothing measured was invented for it: the identifier is all the declared
    # pass reads, and a profile it never had would be a claim in a baseline's
    # place.
    assert dataset.candidate_keys == [] and dataset.grain is None
    assert combos == [["order_key", "line_number"]] and rows == 1000

    findings = grain_drift(adapter, plan)
    assert [f.code for f in findings] == ["declared_grain_not_unique"]


def test_a_declared_grain_naming_absent_columns_is_noted():
    from exmergo_dex_core.maintain.drift import grain_plan

    _dataset, snap = _single_key_snapshot()
    adapter = _SingleAndComboAdapter(rows=1000, combo_count=900, key_count=1000)
    plan = grain_plan(
        adapter, snap, None, _declaring(("line_items", ["order_key", "invoice_no"]))
    )

    assert plan.declared_composite_checks == []
    assert len(plan.notes) == 1
    assert "invoice_no" in plan.notes[0] and "not verified" in plan.notes[0]


def test_an_unknown_row_count_is_measured_rather_than_read_as_empty(
    fake_trino_connection,
):
    """A connector with no free row count reports None until a scan counts the
    table. Read as zero, every table on it came back as `no_rows`, and none of
    its columns was surveyed for nulls."""

    pytest.importorskip("trino")

    from fakes.trino import FakeResult

    from exmergo_dex_core import DexConfig, DexEngine, MemoryStore
    from exmergo_dex_core.cache import Dataset
    from exmergo_dex_core.config import Budget
    from exmergo_dex_core.connect import ConnectionSource
    from exmergo_dex_core.dbt_project import ProjectDefinitions
    from exmergo_dex_core.maintain.commands import grain_drift
    from exmergo_dex_core.maintain.snapshot import Snapshot, WarehouseBaseline

    store = MemoryStore()
    store.save_snapshot(
        Snapshot(
            created_at="2024-01-01T00:00:00+00:00",
            warehouse=WarehouseBaseline(
                datasets=[Dataset(identifier="pg.public.accounts")],
                relationships=[],
            ),
        )
    )
    fake_trino_connection.explain_override = {"pg.public.accounts": 1_000}

    def answer(sql: str):
        if "COUNT(*) AS n_total" in sql:
            return FakeResult(rows=[{"n_total": 40, "nn_0": 40, "nn_1": 0}])
        return None

    fake_trino_connection.row_resolver = answer

    class Project:
        def definitions(self):
            return ProjectDefinitions(present=False)

    engine = DexEngine(
        config=DexConfig(
            connector="trino", budget=Budget(ceiling=600.0, session_ceiling=None)
        ),
        store=store,
        connection=ConnectionSource(connect=lambda: fake_trino_connection),
        confirmed=True,
        project_format=Project(),
    )
    result = grain_drift(engine)

    assert not [f for f in result.findings if f.code == "no_rows"]
    (finding,) = [f for f in result.findings if f.code == "fully_null_column"]
    assert finding.column == "owner"
    assert finding.data["row_count"] == 40


def test_a_lost_key_is_caught_where_rows_are_only_counted_by_the_scan(
    fake_trino_connection,
):
    """Planned on an unknown count rather than dropped for want of one. The
    uniqueness check was skipped outright on every connector without a free
    row count, so a duplicated key there could never be reported."""

    pytest.importorskip("trino")

    from fakes.trino import FakeResult

    from exmergo_dex_core import DexConfig, DexEngine, MemoryStore
    from exmergo_dex_core.cache import Dataset
    from exmergo_dex_core.config import Budget
    from exmergo_dex_core.connect import ConnectionSource
    from exmergo_dex_core.dbt_project import ProjectDefinitions
    from exmergo_dex_core.maintain.commands import grain_drift
    from exmergo_dex_core.maintain.snapshot import Snapshot, WarehouseBaseline

    store = MemoryStore()
    store.save_snapshot(
        Snapshot(
            created_at="2024-01-01T00:00:00+00:00",
            warehouse=WarehouseBaseline(
                datasets=[
                    Dataset(
                        identifier="pg.public.accounts",
                        candidate_keys=[["id"], ["id", "owner"]],
                        grain=["id"],
                    )
                ],
                relationships=[],
            ),
        )
    )
    fake_trino_connection.explain_override = {"pg.public.accounts": 1_000}

    def answer(sql: str):
        if "COUNT(DISTINCT" in sql:
            return FakeResult(rows=[{"n_total": 50, "d_0": 45}])
        if "SELECT DISTINCT" in sql:
            return FakeResult(rows=[{"n_total": 50, "d_0": 48}])
        if "COUNT(*) AS n_total" in sql:
            return FakeResult(rows=[{"n_total": 50, "nn_0": 50, "nn_1": 50}])
        return None

    fake_trino_connection.row_resolver = answer

    class Project:
        def definitions(self):
            return ProjectDefinitions(present=False)

    engine = DexEngine(
        config=DexConfig(
            connector="trino", budget=Budget(ceiling=600.0, session_ceiling=None)
        ),
        store=store,
        connection=ConnectionSource(connect=lambda: fake_trino_connection),
        confirmed=True,
        project_format=Project(),
    )
    findings = [
        f for f in grain_drift(engine).findings if f.code == "key_lost_uniqueness"
    ]
    assert {(f.column, f.data["row_count"]) for f in findings} == {
        ("id", 50),
        ("id, owner", 50),
    }


# --- the fan-out clause names the joins it is about (#779) ------------------------


class _TwoTableAdapter(_SingleAndComboAdapter):
    """Both ends of a join must be live for the plan to count it."""

    def list_objects(self, *, include_views: bool = True):
        return [
            self.table_metadata(identifier)[0]
            for identifier in ("db.s.line_items", "db.s.orders")
        ]


def _joined_snapshot(dataset, *relationships):
    from exmergo_dex_core.maintain.snapshot import Snapshot, WarehouseBaseline

    return Snapshot.model_construct(
        warehouse=WarehouseBaseline.model_construct(
            datasets=[dataset], relationships=list(relationships)
        )
    )


def _rel(from_dataset, from_columns, to_dataset, to_columns):
    from exmergo_dex_core.cache import Relationship

    # Unverified on purpose: an inferred join is still a join on the key.
    return Relationship(
        from_dataset=from_dataset,
        from_columns=from_columns,
        to_dataset=to_dataset,
        to_columns=to_columns,
    )


def test_a_lost_key_names_the_joins_that_use_it():
    from exmergo_dex_core.maintain.drift import grain_drift, grain_plan

    dataset, _snap = _single_key_snapshot()
    snap = _joined_snapshot(
        dataset,
        _rel("db.s.orders", ["order_key"], "db.s.line_items", ["order_key"]),
        # Joins on another column, so it is not about this key.
        _rel("db.s.line_items", ["line_number"], "db.s.orders", ["line_number"]),
    )
    adapter = _TwoTableAdapter(rows=1000, combo_count=None, key_count=900)
    (finding,) = grain_drift(adapter, grain_plan(adapter, snap))
    assert finding.code == "key_lost_uniqueness"
    assert finding.detail.endswith("joins on it will fan out")
    assert finding.data["joins"] == [
        {
            "from_dataset": "db.s.orders",
            "from_columns": ["order_key"],
            "to_dataset": "db.s.line_items",
            "to_columns": ["order_key"],
        }
    ]


def test_a_lost_key_no_join_uses_says_so():
    from exmergo_dex_core.maintain.drift import grain_drift, grain_plan

    dataset, _snap = _single_key_snapshot()
    snap = _joined_snapshot(
        dataset,
        _rel("db.s.line_items", ["line_number"], "db.s.orders", ["line_number"]),
    )
    adapter = _TwoTableAdapter(rows=1000, combo_count=None, key_count=900)
    (finding,) = grain_drift(adapter, grain_plan(adapter, snap))
    assert finding.code == "key_lost_uniqueness"
    assert "fan out" not in finding.detail
    assert finding.detail.endswith("no known join uses it")
    assert "joins" not in finding.data


def test_a_join_to_a_relation_that_is_gone_does_not_count():
    from exmergo_dex_core.maintain.drift import grain_drift, grain_plan

    dataset, _snap = _single_key_snapshot()
    snap = _joined_snapshot(
        dataset,
        _rel("db.s.dropped", ["order_key"], "db.s.line_items", ["order_key"]),
    )
    adapter = _TwoTableAdapter(rows=1000, combo_count=None, key_count=900)
    (finding,) = grain_drift(adapter, grain_plan(adapter, snap))
    assert finding.detail.endswith("no known join uses it")
    assert "joins" not in finding.data


def test_a_lost_composite_names_the_joins_that_use_it():
    from exmergo_dex_core.maintain.drift import grain_drift, grain_plan

    dataset, _snap = _composite_snapshot()
    snap = _joined_snapshot(
        dataset,
        # Same combination in another order: still a join on this grain.
        _rel(
            "db.s.line_items",
            ["line_number", "order_key"],
            "db.s.orders",
            ["line_number", "order_key"],
        ),
        # One member alone is not a join on the combination.
        _rel("db.s.orders", ["order_key"], "db.s.line_items", ["order_key"]),
    )
    adapter = _TwoTableAdapter(rows=1000, combo_count=950, key_count=1000)
    (finding,) = grain_drift(adapter, grain_plan(adapter, snap))
    assert finding.code == "key_lost_uniqueness"
    assert finding.detail.endswith("joins on it will fan out")
    assert finding.data["joins"] == [
        {
            "from_dataset": "db.s.line_items",
            "from_columns": ["line_number", "order_key"],
            "to_dataset": "db.s.orders",
            "to_columns": ["line_number", "order_key"],
        }
    ]


def test_a_lost_composite_no_join_uses_says_so():
    from exmergo_dex_core.maintain.drift import grain_drift, grain_plan

    dataset, _snap = _composite_snapshot()
    snap = _joined_snapshot(
        dataset,
        _rel("db.s.orders", ["order_key"], "db.s.line_items", ["order_key"]),
    )
    adapter = _TwoTableAdapter(rows=1000, combo_count=950, key_count=1000)
    (finding,) = grain_drift(adapter, grain_plan(adapter, snap))
    assert finding.code == "key_lost_uniqueness"
    assert finding.detail.endswith("no known join uses it")
    assert "joins" not in finding.data


@pytest.mark.parametrize("joined", [True, False])
def test_a_false_declared_grain_names_its_joins_only_when_there_are_some(joined):
    from exmergo_dex_core.maintain.drift import grain_drift, grain_plan

    dataset, _snap = _single_key_snapshot()
    combo = ["order_key", "line_number"]
    snap = _joined_snapshot(
        dataset,
        *([_rel("db.s.orders", combo, "db.s.line_items", combo)] if joined else []),
    )
    adapter = _TwoTableAdapter(rows=1000, combo_count=900, key_count=1000)
    plan = grain_plan(adapter, snap, None, _declaring(("line_items", combo)))
    (finding,) = grain_drift(adapter, plan)
    assert finding.code == "declared_grain_not_unique"
    assert "Builds asserting this grain will fail" in finding.detail
    if joined:
        assert finding.detail.endswith("joins on it will fan out")
        assert [j["from_dataset"] for j in finding.data["joins"]] == ["db.s.orders"]
    else:
        assert finding.detail.endswith("no known join uses it")
        assert "joins" not in finding.data


# --- a lost incidental key, widened by a column that only gained values (#780) ----


_EVENTS = "db.s.events"


def _events_dataset(**overrides):
    """A per-tenant-per-day table baselined while it held one tenant: `id` is
    the grain, `day` was unique only because `tenant` was constant, and
    `region` already held three values."""

    from exmergo_dex_core.cache import ColumnProfile, Dataset

    fields = {
        "identifier": _EVENTS,
        "row_count": 150,
        "columns": [
            ColumnProfile(name="id", data_type="INTEGER", distinct_count=150),
            ColumnProfile(name="tenant", data_type="VARCHAR", distinct_count=1),
            ColumnProfile(name="region", data_type="VARCHAR", distinct_count=3),
            ColumnProfile(name="day", data_type="DATE", distinct_count=150),
        ],
        "candidate_keys": [["id"], ["day"]],
        "grain": ["id"],
    }
    fields.update(overrides)
    return Dataset(**fields)


def _events_snapshot(dataset):
    from exmergo_dex_core.maintain.snapshot import Snapshot, WarehouseBaseline

    return Snapshot.model_construct(
        warehouse=WarehouseBaseline.model_construct(
            datasets=[dataset], relationships=[]
        )
    )


class _TenantAdapter:
    """The events table after its baseline: answers the key distincts and the
    combination counts it is given, and records every combination probe."""

    name = "stub"
    dialect = "duckdb"

    def __init__(self, rows: int, distinct: dict[str, int], combinations=None):
        self.rows = rows
        self.distinct = distinct
        self.combinations = combinations or {}
        self.combo_calls: list[list[list[str]]] = []
        self.distinct_calls: list[list[str]] = []

    def list_objects(self, *, include_views: bool = True):
        meta, _ = self.table_metadata(_EVENTS)
        return [meta]

    def table_metadata(self, identifier):
        from exmergo_dex_core.adapters.base import ColumnMeta, ObjectMeta

        names = ["id", "tenant", "region", "day"]
        meta = ObjectMeta(
            identifier=identifier,
            object_type="table",
            schema="s",
            name="events",
            row_count=self.rows,
            byte_size=None,
            column_count=len(names),
        )
        return meta, [
            ColumnMeta(name=n, data_type="VARCHAR", nullable=True, ordinal=i)
            for i, n in enumerate(names)
        ]

    def exact_distinct_counts(self, identifier, columns):
        self.distinct_calls.append(list(columns))
        return {column: self.distinct[column] for column in columns}

    def distinct_combination_counts(self, identifier, combinations):
        self.combo_calls.append([list(c) for c in combinations])
        return {tuple(c): self.combinations.get(tuple(c), 0) for c in combinations}


def test_only_a_key_that_is_not_the_grain_is_widened_by_a_constant_column():
    from exmergo_dex_core.maintain.drift import grain_plan

    dataset = _events_dataset()
    plan = grain_plan(_TenantAdapter(rows=300, distinct={}), _events_snapshot(dataset))
    assert plan.key_checks == [(dataset, ["day", "id"], 300)]
    # `id` is the grain, so only `day` is widened, and `region` already held
    # three values at the baseline, so only `tenant` may widen it.
    assert plan.widening_checks == [(dataset, [["tenant", "day"]], 300)]


@pytest.mark.parametrize(
    "overrides",
    [
        pytest.param({"grain": None}, id="no-recorded-grain"),
        pytest.param({"row_count": 1}, id="one-row-baseline"),
        pytest.param({"row_count": None}, id="uncounted-baseline"),
    ],
)
def test_nothing_is_widened_without_evidence_the_key_is_incidental(overrides):
    from exmergo_dex_core.maintain.drift import grain_plan

    snap = _events_snapshot(_events_dataset(**overrides))
    plan = grain_plan(_TenantAdapter(rows=300, distinct={}), snap)
    assert plan.key_checks, "the keys are still checked"
    assert plan.widening_checks == []


def test_one_row_profile_with_newer_row_count_does_not_widen_a_lost_key():
    from exmergo_dex_core.cache import ColumnProfile
    from exmergo_dex_core.maintain.drift import grain_drift, grain_plan

    dataset = _events_dataset(
        row_count=300,
        columns=[
            ColumnProfile(name=name, data_type="INTEGER", distinct_count=1)
            for name in ("id", "tenant", "region", "day")
        ],
    )
    adapter = _TenantAdapter(rows=300, distinct={"id": 300, "day": 150})
    plan = grain_plan(adapter, _events_snapshot(dataset))
    assert plan.widening_checks == []

    (finding,) = grain_drift(adapter, plan)
    assert finding.column == "day"
    assert finding.severity == "high"
    assert "still_unique_as" not in finding.data


def test_a_connector_without_combination_counts_plans_no_widening():
    from exmergo_dex_core.maintain.drift import grain_plan

    adapter = _TenantAdapter(rows=300, distinct={})
    adapter.distinct_combination_counts = None  # shadow: adapter can't probe
    plan = grain_plan(adapter, _events_snapshot(_events_dataset()))
    assert plan.key_checks
    assert plan.widening_checks == []


def test_a_key_that_only_narrowed_reads_medium_and_names_what_still_holds():
    from exmergo_dex_core.maintain.drift import grain_drift, grain_plan

    adapter = _TenantAdapter(
        rows=300,
        distinct={"day": 150, "id": 300},
        combinations={("tenant", "day"): 300},
    )
    plan = grain_plan(adapter, _events_snapshot(_events_dataset()))
    (finding,) = grain_drift(adapter, plan)
    assert finding.code == "key_lost_uniqueness"
    assert finding.column == "day"
    assert finding.severity == "medium"
    assert finding.data == {
        "distinct_count": 150,
        "row_count": 300,
        "was_grain": False,
        "still_unique_as": ["tenant", "day"],
        "grain_holds": True,
    }
    assert "but (tenant, day) still is: the rows were added along tenant" in (
        finding.detail
    )
    assert "; the grain (id) is still unique; " in finding.detail
    assert finding.detail.endswith("no known join uses it")
    assert adapter.combo_calls == [[["tenant", "day"]]]


def test_a_real_duplicate_of_the_widened_combination_stays_high():
    from exmergo_dex_core.maintain.drift import grain_drift, grain_plan

    adapter = _TenantAdapter(
        rows=170,
        distinct={"day": 150, "id": 170},
        combinations={("tenant", "day"): 150},
    )
    plan = grain_plan(adapter, _events_snapshot(_events_dataset()))
    (finding,) = grain_drift(adapter, plan)
    assert finding.severity == "high"
    assert "still_unique_as" not in finding.data
    assert "still is" not in finding.detail
    # The surrogate grain holds on a real duplicate too, which is why holding
    # is reported and never earns the downgrade.
    assert finding.data["grain_holds"] is True


def test_a_lost_key_whose_grain_holds_says_so_with_nothing_widened():
    """#780's third criterion: no column was constant at the baseline, so
    nothing widens, and the finding still says the grain held, from the
    distinct count it already took, at its full severity."""

    from exmergo_dex_core.cache import ColumnProfile
    from exmergo_dex_core.maintain.drift import grain_drift, grain_plan

    dataset = _events_dataset(
        columns=[
            ColumnProfile(name="id", data_type="INTEGER", distinct_count=150),
            ColumnProfile(name="tenant", data_type="VARCHAR", distinct_count=2),
            ColumnProfile(name="region", data_type="VARCHAR", distinct_count=3),
            ColumnProfile(name="day", data_type="DATE", distinct_count=150),
        ]
    )
    adapter = _TenantAdapter(rows=300, distinct={"day": 150, "id": 300})
    plan = grain_plan(adapter, _events_snapshot(dataset))
    assert plan.widening_checks == []
    (finding,) = grain_drift(adapter, plan)
    assert finding.severity == "high"
    assert finding.data["grain_holds"] is True
    assert "still_unique_as" not in finding.data
    assert "; the grain (id) is still unique; " in finding.detail
    assert adapter.distinct_calls == [["day", "id"]]
    assert adapter.combo_calls == []


def test_a_lost_key_whose_grain_is_lost_too_says_so():
    from exmergo_dex_core.maintain.drift import grain_drift, grain_plan

    adapter = _TenantAdapter(rows=300, distinct={"day": 150, "id": 290})
    plan = grain_plan(adapter, _events_snapshot(_events_dataset()))
    by_column = {f.column: f for f in grain_drift(adapter, plan)}
    assert by_column["day"].severity == "high"
    assert by_column["day"].data["grain_holds"] is False
    assert "; the grain (id) is no longer unique either; " in by_column["day"].detail
    # The grain's own finding is the one that matters, and says nothing about
    # itself.
    assert by_column["id"].data["was_grain"] is True
    assert "grain_holds" not in by_column["id"].data


def test_a_composite_grain_is_read_from_the_survey_that_already_counts_it():
    """A composite grain's count comes from the composite survey, measured once
    for both readers, so reporting it adds no statement."""

    from exmergo_dex_core.cache import ColumnProfile
    from exmergo_dex_core.maintain.drift import grain_drift, grain_plan

    dataset = _events_dataset(
        columns=[
            ColumnProfile(name="id", data_type="INTEGER", distinct_count=150),
            ColumnProfile(name="tenant", data_type="VARCHAR", distinct_count=2),
            ColumnProfile(name="region", data_type="VARCHAR", distinct_count=3),
            ColumnProfile(name="day", data_type="DATE", distinct_count=150),
        ],
        candidate_keys=[["region", "day"], ["id"]],
        grain=["region", "day"],
    )
    adapter = _TenantAdapter(
        rows=300, distinct={"id": 280}, combinations={("region", "day"): 300}
    )
    plan = grain_plan(adapter, _events_snapshot(dataset))
    (finding,) = grain_drift(adapter, plan)
    assert finding.column == "id"
    assert finding.data["was_grain"] is False
    assert finding.data["grain_holds"] is True
    assert "; the grain (region, day) is still unique; " in finding.detail
    assert adapter.combo_calls == [[["region", "day"]]]


def test_a_grain_this_run_cannot_measure_is_not_reported():
    """A composite grain on a connector without combination counts: nothing
    here counts it, so the finding says nothing about it rather than guess."""

    from exmergo_dex_core.maintain.drift import grain_drift, grain_plan

    dataset = _events_dataset(candidate_keys=[["day"]], grain=["tenant", "id"])
    adapter = _TenantAdapter(rows=300, distinct={"day": 150})
    adapter.distinct_combination_counts = None  # shadow: adapter can't probe
    plan = grain_plan(adapter, _events_snapshot(dataset))
    (finding,) = grain_drift(adapter, plan)
    assert finding.column == "day"
    assert "grain_holds" not in finding.data
    assert "the grain" not in finding.detail
    assert adapter.distinct_calls == [["day"]]


def test_the_widening_is_counted_only_once_a_key_on_the_table_is_lost():
    from exmergo_dex_core.maintain.drift import grain_drift, grain_plan

    adapter = _TenantAdapter(rows=300, distinct={"day": 300, "id": 300})
    plan = grain_plan(adapter, _events_snapshot(_events_dataset()))
    assert plan.widening_checks, "planned, so the estimate prices it"
    assert grain_drift(adapter, plan) == []
    assert adapter.combo_calls == []


def test_a_widened_key_below_the_row_floor_stays_low():
    from exmergo_dex_core.maintain.drift import grain_drift, grain_plan

    adapter = _TenantAdapter(
        rows=60,
        distinct={"day": 30, "id": 60},
        combinations={("tenant", "day"): 60},
    )
    plan = grain_plan(adapter, _events_snapshot(_events_dataset(row_count=30)))
    (finding,) = grain_drift(adapter, plan)
    assert finding.severity == "low"
    assert finding.data["still_unique_as"] == ["tenant", "day"]
    assert finding.data["severity_floor_applied"] is True


def test_the_grain_is_never_widened_whatever_the_plan_carries():
    from exmergo_dex_core.maintain.drift import GrainPlan, grain_drift

    dataset = _events_dataset()
    plan = GrainPlan(
        key_checks=[(dataset, ["id"], 300)],
        fanout_pairs=[],
        composite_checks=[],
        declared_composite_checks=[],
        notes=[],
        widening_checks=[(dataset, [["tenant", "id"]], 300)],
    )
    adapter = _TenantAdapter(
        rows=300, distinct={"id": 290}, combinations={("tenant", "id"): 300}
    )
    (finding,) = grain_drift(adapter, plan)
    assert finding.severity == "high"
    assert finding.data["was_grain"] is True
    assert "still_unique_as" not in finding.data
    assert "grain_holds" not in finding.data
    assert adapter.combo_calls == []


def test_grain_estimate_prices_the_widening_as_if_it_runs():
    from exmergo_dex_core.maintain.drift import grain_estimate, grain_plan

    adapter = _TenantAdapter(rows=300, distinct={})
    plan = grain_plan(adapter, _events_snapshot(_events_dataset()))
    priced: list[str] = []
    adapter.query_estimate = lambda sql: priced.append(sql) or 7.0
    total, per_table = grain_estimate(adapter, plan)
    # The key distincts and the widening combination, one statement each.
    assert total == 14.0
    assert per_table == {_EVENTS: 14.0}
    assert len(priced) == 2
    assert "SELECT DISTINCT" in priced[1]


def _tenant_repo(dex, tmp_path, insert_sql: str):
    """The #780 report on DuckDB: a table baselined with one repository, then
    one insert, then both commands that read the grain axis."""

    import duckdb

    root = tmp_path / "tenants"
    root.mkdir()
    db_path = root / "warehouse.duckdb"
    conn = duckdb.connect(str(db_path))
    conn.execute(
        "CREATE TABLE traffic AS SELECT i AS id, 'repo-a' AS repository, "
        "DATE '2026-01-01' + i::INTEGER AS date, (i * 7) % 50 AS views "
        "FROM range(150) t(i)"
    )
    conn.close()
    (root / ".dex").mkdir()
    (root / ".dex" / "config.yml").write_text(
        f"connector: duckdb\nduckdb:\n  path: {db_path}\n", encoding="utf-8"
    )
    rc, _payload = dex("--repo-root", str(root), "explore", "map")
    assert rc == 0
    rc, _payload = dex("--repo-root", str(root), "maintain", "snapshot")
    assert rc == 0
    cache = json.loads((root / ".dex" / "cache.json").read_text(encoding="utf-8"))
    (baseline,) = [d for d in cache["datasets"] if d["identifier"].endswith("traffic")]
    assert baseline["grain"] == ["id"]
    assert ["date"] in baseline["candidate_keys"]

    conn = duckdb.connect(str(db_path))
    conn.execute(insert_sql)
    conn.close()

    findings = {}
    for command in ("grain", "check"):
        rc, payload = dex("--repo-root", str(root), "maintain", command)
        assert rc == 0 and payload["status"] == "ok"
        (finding,) = [
            f for f in payload["data"]["findings"] if f["code"] == "key_lost_uniqueness"
        ]
        findings[command] = finding
    assert findings["grain"] == findings["check"]
    return findings["check"]


def test_a_second_tenant_narrows_an_incidental_key_end_to_end(dex, tmp_path):
    finding = _tenant_repo(
        dex,
        tmp_path,
        "INSERT INTO traffic SELECT 150 + i, 'repo-b', "
        "DATE '2026-01-01' + i::INTEGER, (i * 3) % 50 FROM range(150) t(i)",
    )
    assert finding["column"] == "date"
    assert finding["severity"] == "medium"
    assert finding["data"]["was_grain"] is False
    assert finding["data"]["still_unique_as"] == ["repository", "date"]
    assert finding["data"]["grain_holds"] is True


def test_a_real_duplicate_stays_high_end_to_end(dex, tmp_path):
    """The same repository and date twice. `(date, views)` is unique here by
    chance, which is why a column that varied at the baseline never widens."""

    finding = _tenant_repo(
        dex,
        tmp_path,
        "INSERT INTO traffic SELECT 150 + i, 'repo-a', "
        "DATE '2026-01-01' + i::INTEGER, 1 FROM range(20) t(i)",
    )
    assert finding["column"] == "date"
    assert finding["severity"] == "high"
    assert "still_unique_as" not in finding["data"]
    # `id` is unique in this arm too: the grain holding is reported, and is
    # not what decides the severity.
    assert finding["data"]["grain_holds"] is True
    assert "the grain (id) is still unique" in finding["detail"]


def _declared_join_layer():
    from exmergo_dex_core.maintain.snapshot import (
        RelationshipDef,
        SemanticLayerSnapshot,
        SemanticModelDef,
    )

    return SemanticLayerSnapshot(
        semantic_models=[
            SemanticModelDef(name="orders", content_sha256="a", relation="db.s.orders"),
            SemanticModelDef(
                name="customers", content_sha256="b", relation="db.s.customers"
            ),
        ],
        relationships=[
            RelationshipDef(
                name="orders->customers",
                content_sha256="c",
                model="orders",
                to_model="customers",
                column_pairs=[("customer_id", "id")],
                cardinality="many_to_one",
            )
        ],
        relationships_and_keys_captured=True,
        relationship_cardinality_captured=True,
    )


@pytest.mark.parametrize(("row_count", "planned"), [(None, 1), (0, 0), (5, 1)])
def test_a_declared_join_with_no_free_row_count_is_still_planned(row_count, planned):
    """No free count (Postgres before ANALYZE, any view) is unknown, not empty:
    the scan that measures the join supplies it (#912)."""

    from exmergo_dex_core.maintain import drift

    notes: list[str] = []
    checks = drift._join_cardinality_checks(
        _declared_join_layer(),
        ["db.s.orders", "db.s.customers"],
        None,
        lambda _identifier: ({"id", "customer_id"}, row_count),
        notes,
    )

    assert len(checks) == planned
    assert notes == []


def test_a_key_on_a_table_nothing_counted_is_named_not_passed():
    """A connector with no free row count whose scan does not count either
    (Databricks) cannot judge uniqueness; the plan says so, once (#912)."""

    from exmergo_dex_core.maintain.drift import grain_drift

    plan = _small_key_plan(None)
    plan.key_checks.append(plan.key_checks[0])

    findings = grain_drift(_SmallKeyAdapter(None, 2), plan)

    assert findings == []
    assert plan.notes == [
        "nothing counted db.s.t's rows, so the uniqueness of its keys was not verified"
    ]
