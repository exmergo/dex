"""The Databricks adapter against the stateful fake pair: metadata is free
(Unity Catalog REST, no SQL session and no warehouse), every billed statement
is estimated and gated in warehouse-seconds, sizes are learned in-budget via
DESCRIBE DETAIL, and the budget binds at both the client (charge) and the
simulated server (STATEMENT_TIMEOUT)."""

from __future__ import annotations

from pathlib import Path

import pytest

pytest.importorskip("databricks.sql")

from fakes.databricks import FakeResult

from exmergo_dex_core.adapters import get_adapter, get_dialect
from exmergo_dex_core.adapters.databricks import (
    _DETAIL_SECONDS,
    _MIN_STATEMENT_SECONDS,
    _STARTUP_SERVERLESS_SECONDS,
    DatabricksAdapter,
    DatabricksConnectionError,
    warehouse_http_path,
    warehouse_id_of,
)
from exmergo_dex_core.config import DatabricksTarget
from exmergo_dex_core.envelope import Paradigm
from exmergo_dex_core.explore.profile import profile
from exmergo_dex_core.guards.cost_guard import (
    ConfirmationRequiredError,
    CostGate,
    OverCeilingError,
)


def make_adapter(
    fake,
    *,
    ceiling: float | None = 600.0,
    confirmed: bool = True,
    session_ceiling: float | None = None,
    session_spent: float = 0.0,
    record=None,
    target: DatabricksTarget | None = None,
    scope_origin: str | None = None,
) -> DatabricksAdapter:
    gate = CostGate(
        paradigm=Paradigm.COMPUTE_TIME,
        ceiling=ceiling,
        session_ceiling=session_ceiling,
        session_spent=session_spent,
        confirmed=confirmed,
        connector="databricks",
        command="explore profile",
        record=record,
    )
    return DatabricksAdapter(
        workspace=fake.workspace,
        sql_connect=fake.sql_connect,
        cost_gate=gate,
        target=target or DatabricksTarget(warehouse="fake-wh"),
        host="test.cloud.databricks.com",
        auth_method="default_profile:oauth_user",
        scope_origin=scope_origin,
        clock=fake.clock,
    )


def warm(fake) -> None:
    """Flip the fixture's warehouse to running so the startup floor is off."""

    fake.workspace.warehouse.state = "RUNNING"
    fake.connection.startup_pending = False


def data_statements(fake) -> list:
    return fake.connection.data_statements


# --- metadata (free, and never a SQL session) -----------------------------------------


def test_capabilities_shape_and_free(fake_databricks):
    adapter = make_adapter(fake_databricks)
    caps = adapter.capabilities()
    assert caps["connector"] == "databricks"
    assert caps["dialect"] == "databricks"
    assert caps["read_only"] is True
    assert caps["paradigm"] == "compute_time"
    assert caps["host"] == "test.cloud.databricks.com"
    assert caps["auth_method"] == "default_profile:oauth_user"
    assert caps["catalog_count"] == 1  # shop
    budget = caps["budget"]
    assert budget["ceiling_seconds"] == 600.0
    assert budget["warehouse"]["size"] == "2X-Small"
    assert budget["warehouse"]["serverless"] is True
    assert budget["warehouse"]["dbu_per_hour"] == 4.0
    # 600 warehouse-seconds on a 2X-Small at 4 DBU/h.
    assert budget["ceiling_dbus"] == pytest.approx(600 * 4 / 3600, abs=1e-6)
    # Capabilities is a free probe: REST metadata only, no SQL session opened.
    assert fake_databricks.connect_count == 0


def test_list_objects_uses_free_rest_metadata_only(fake_databricks):
    adapter = make_adapter(fake_databricks)
    objects = adapter.list_objects()
    assert [o.identifier for o in objects] == [
        "shop.core.customers",
        "shop.core.events",
    ]
    customers = next(o for o in objects if o.name == "customers")
    # Unity Catalog has no free sizes: both stay None until an in-budget
    # DESCRIBE DETAIL learns them.
    assert customers.row_count is None
    assert customers.byte_size is None
    assert customers.column_count == 2
    assert fake_databricks.connect_count == 0


def test_a_deployed_metric_view_is_not_inventoried(fake_databricks):
    """Databricks refuses a plain SELECT of a Metric View's measures, so a
    profile or a grain probe over one would fail the command (#1259)."""

    from fakes.databricks import FakeDatabricksTable

    fake_databricks.workspace._tables.append(
        FakeDatabricksTable(
            catalog="shop",
            schema="core",
            name="orders_mv",
            columns=[("revenue", "decimal(10,2)", True)],
            kind="metric_view",
        )
    )
    adapter = make_adapter(fake_databricks)

    assert "shop.core.orders_mv" not in {o.identifier for o in adapter.list_objects()}


def test_a_metric_view_typed_by_the_sdk_enum_is_not_inventoried(fake_databricks):
    """The SDK's `table_type` is an enum, whose `str()` is `TableType.METRIC_VIEW`."""

    from enum import Enum

    from exmergo_dex_core.adapters.databricks import DatabricksAdapter

    class TableType(Enum):
        METRIC_VIEW = "METRIC_VIEW"

    adapter = make_adapter(fake_databricks)
    assert isinstance(adapter, DatabricksAdapter)
    adapter._register(
        type(
            "Info",
            (),
            {
                "full_name": "shop.core.mv",
                "name": "mv",
                "schema_name": "core",
                "table_type": TableType.METRIC_VIEW,
                "columns": None,
            },
        )()
    )

    assert "shop.core.mv" not in adapter._objects


def test_catalog_allowlist_scopes_inventory(fake_databricks):
    from fakes.databricks import FakeDatabricksTable

    noise = FakeDatabricksTable(
        catalog="other", schema="stuff", name="noise", columns=[("id", "bigint", True)]
    )
    fake_databricks.workspace._tables.append(noise)
    adapter = make_adapter(
        fake_databricks,
        target=DatabricksTarget(warehouse="fake-wh", catalogs=["shop.core"]),
    )
    assert all(o.identifier.startswith("shop.") for o in adapter.list_objects())


def test_a_schema_the_listing_cannot_see_is_not_covered(fake_databricks, monkeypatch):
    """#1661: a catalog-wide scope lists the schemas the principal can see, so a
    schema it cannot see was never enumerated. The drop verdict needs the
    enumeration, not the catalog the schema sits in."""

    adapter = make_adapter(fake_databricks)
    # "core" is the schema the listing read; "hidden" is one the principal
    # cannot see, so the schema list the listing holds does not name it.
    monkeypatch.setattr(adapter, "_schemas", lambda catalog: {"core"})

    assert adapter.listing_covered("shop.core") is True
    assert adapter.listing_covered("shop.hidden") is False

    scoped = make_adapter(
        fake_databricks,
        target=DatabricksTarget(warehouse="fake-wh", catalogs=["shop.core"]),
    )
    assert scoped.listing_covered("shop.core") is True
    assert scoped.listing_covered("shop.other") is False


def test_columns_backfill_via_get_when_the_listing_omits_them(fake_databricks):
    # Shared/browse-only catalogs (samples) omit columns from tables.list;
    # the free per-table GET backfills them.
    fake_databricks.workspace.omit_list_columns = True
    adapter = make_adapter(fake_databricks)
    objects = adapter.list_objects()
    assert {o.name: o.column_count for o in objects} == {"customers": 2, "events": 3}
    calls = fake_databricks.workspace.metadata_calls
    assert any(call.startswith("tables.get:") for call in calls)
    assert fake_databricks.connect_count == 0


def test_table_metadata_carries_unity_catalog_types(fake_databricks):
    adapter = make_adapter(fake_databricks)
    meta, columns = adapter.table_metadata("shop.core.events")
    assert meta.identifier == "shop.core.events"
    by_name = {c.name: c for c in columns}
    assert by_name["payload"].data_type == "struct<a:int,b:string>"
    assert by_name["labels"].data_type == "array<string>"
    id_col = next(
        c for c in adapter.table_metadata("shop.core.customers")[1] if c.name == "id"
    )
    assert id_col.nullable is False


# --- estimation (free) and the startup floor -----------------------------------------


def test_profile_estimate_is_a_floor_and_carries_the_startup_floor(fake_databricks):
    adapter = make_adapter(fake_databricks)
    total, per_table = adapter.profile_estimate(["shop.core.customers"])
    # No free size: one batch at the statement floor plus the DESCRIBE DETAIL
    # probe, plus the serverless wake (the fixture warehouse starts STOPPED).
    assert per_table["shop.core.customers"] == pytest.approx(
        _MIN_STATEMENT_SECONDS + _DETAIL_SECONDS
    )
    assert total == pytest.approx(
        _MIN_STATEMENT_SECONDS + _DETAIL_SECONDS + _STARTUP_SERVERLESS_SECONDS
    )
    assert fake_databricks.connect_count == 0


def test_no_startup_floor_on_a_running_warehouse(fake_databricks):
    warm(fake_databricks)
    adapter = make_adapter(fake_databricks)
    total, per_table = adapter.profile_estimate(["shop.core.customers"])
    assert total == pytest.approx(per_table["shop.core.customers"])


def _wide_blob_table():
    from fakes.databricks import FakeDatabricksTable

    # 50 plain columns plus one binary column: without exclusion this is 2
    # batches (51 columns), with exclusion (the default) it's 1 (50 columns).
    # bytes=0 keeps _statement_seconds at the floor regardless of warehouse info.
    columns = [(f"c_{i}", "bigint", True) for i in range(50)]
    columns.append(("payload", "binary", True))
    return FakeDatabricksTable(
        catalog="shop", schema="core", name="sessions", columns=columns, rows=100
    )


def test_profile_estimate_accepts_include_blobs_without_crashing(fake_databricks):
    # Regression test: explore/commands.py::_profile_estimate always calls
    # adapter.profile_estimate(identifiers, include_blobs=...), so every
    # adapter with a profile_estimate must accept that kwarg.
    warm(fake_databricks)
    adapter = make_adapter(fake_databricks)
    adapter.profile_estimate(["shop.core.customers"], include_blobs=set())


def test_profile_estimate_excludes_blob_columns_from_batch_count(fake_databricks):
    warm(fake_databricks)
    fake_databricks.tables.append(_wide_blob_table())
    adapter = make_adapter(fake_databricks)
    _total, per_table = adapter.profile_estimate(["shop.core.sessions"])
    assert per_table["shop.core.sessions"] == pytest.approx(
        1 * _MIN_STATEMENT_SECONDS + _DETAIL_SECONDS
    )
    _total, per_table = adapter.profile_estimate(
        ["shop.core.sessions"], include_blobs={"shop.core.sessions.payload"}
    )
    assert per_table["shop.core.sessions"] == pytest.approx(
        2 * _MIN_STATEMENT_SECONDS + _DETAIL_SECONDS
    )


def test_query_estimate_is_the_floor_until_a_size_is_known(fake_databricks):
    warm(fake_databricks)
    adapter = make_adapter(fake_databricks)
    estimate = adapter.query_estimate("SELECT COUNT(*) FROM `shop`.`core`.`customers`")
    assert estimate == pytest.approx(_MIN_STATEMENT_SECONDS)


def test_describe_estimate_translates_to_dbus(fake_databricks):
    adapter = make_adapter(
        fake_databricks,
        target=DatabricksTarget(warehouse="fake-wh", dbu_price_usd=0.7),
    )
    described = adapter.describe_estimate(360.0, {"shop.core.customers": 360.0})
    assert described["estimated_seconds"] == 360.0
    assert described["estimate_quality"] == "low"
    assert described["estimated_dbus"] == pytest.approx(0.4)
    assert described["estimated_usd"] == pytest.approx(0.28)
    assert described["per_table_seconds"] == {"shop.core.customers": 360.0}
    assert described["dbu_rate"]["approximate"] is True
    assert "--budget" in described["hint"] and "seconds" in described["hint"]
    assert any("no dry-run" in note for note in described["notes"])


# --- the billed door -----------------------------------------------------------------


def test_unconfirmed_execution_is_refused_before_any_run(fake_databricks):
    adapter = make_adapter(fake_databricks, confirmed=False)
    with pytest.raises(ConfirmationRequiredError):
        adapter.run_query(
            "SELECT COUNT(*) FROM `shop`.`core`.`customers`",
            max_rows=10,
            timeout_seconds=30,
        )
    assert fake_databricks.connect_count == 0


def test_over_ceiling_refused_client_side_without_execution(fake_databricks):
    # The floor plus the wake exceeds a 5-second ceiling.
    adapter = make_adapter(fake_databricks, ceiling=5.0)
    with pytest.raises(OverCeilingError):
        adapter.run_query(
            "SELECT COUNT(*) FROM `shop`.`core`.`customers`",
            max_rows=10,
            timeout_seconds=30,
        )
    assert fake_databricks.connect_count == 0


def test_the_sql_session_opens_lazily_on_the_first_billed_statement(fake_databricks):
    warm(fake_databricks)
    fake_databricks.connection.row_resolver = lambda sql: [{"n": 1}]
    adapter = make_adapter(fake_databricks)
    adapter.capabilities()
    adapter.list_objects()
    assert fake_databricks.connect_count == 0
    adapter.run_query(
        "SELECT COUNT(*) AS n FROM `shop`.`core`.`customers`",
        max_rows=10,
        timeout_seconds=30,
    )
    assert fake_databricks.connect_count == 1
    # A second billed statement reuses the session.
    adapter.run_query(
        "SELECT COUNT(*) AS n FROM `shop`.`core`.`customers`",
        max_rows=10,
        timeout_seconds=30,
    )
    assert fake_databricks.connect_count == 1


def test_no_pinned_warehouse_refuses_billed_work_with_the_fix(fake_databricks):
    adapter = make_adapter(fake_databricks, target=DatabricksTarget())
    with pytest.raises(DatabricksConnectionError) as exc_info:
        adapter.run_query(
            "SELECT COUNT(*) FROM `shop`.`core`.`customers`",
            max_rows=10,
            timeout_seconds=30,
        )
    assert "databricks.warehouse" in str(exc_info.value)
    assert fake_databricks.connect_count == 0


def test_missing_warehouse_refuses_with_the_fix(fake_databricks):
    adapter = make_adapter(
        fake_databricks, target=DatabricksTarget(warehouse="nope-wh")
    )
    with pytest.raises(DatabricksConnectionError) as exc_info:
        adapter.run_query(
            "SELECT COUNT(*) FROM `shop`.`core`.`customers`",
            max_rows=10,
            timeout_seconds=30,
        )
    assert "nope-wh" in str(exc_info.value)


def test_every_billed_statement_carries_the_remaining_budget_as_timeout(
    fake_databricks,
):
    fake_databricks.connection.row_resolver = lambda sql: [{"n": 1}]
    adapter = make_adapter(fake_databricks, ceiling=300.0)
    adapter.run_query(
        "SELECT COUNT(*) AS n FROM `shop`.`core`.`customers`",
        max_rows=10,
        timeout_seconds=400,
    )
    executed = data_statements(fake_databricks)
    assert executed
    for statement in executed:
        assert statement.session_timeout is not None
        assert statement.session_timeout <= 300


def test_server_side_timeout_translates_when_the_estimate_drifts(fake_databricks):
    # The floor says seconds; the statement 'runs' far longer than the
    # remaining budget, and the simulated server kills it at the timeout.
    warm(fake_databricks)
    fake_databricks.connection.row_resolver = lambda sql: FakeResult(
        rows=[{"n": 1}], seconds=10_000.0
    )
    adapter = make_adapter(fake_databricks, ceiling=200.0)
    with pytest.raises(OverCeilingError) as exc_info:
        adapter.run_query(
            "SELECT COUNT(*) AS n FROM `shop`.`core`.`customers`",
            max_rows=10,
            timeout_seconds=100_000,
        )
    assert "budget" in str(exc_info.value)


def test_wall_timeout_translates_to_timeout_error(fake_databricks):
    warm(fake_databricks)
    fake_databricks.connection.row_resolver = lambda sql: FakeResult(
        rows=[{"n": 1}], seconds=50.0
    )
    adapter = make_adapter(fake_databricks, ceiling=10_000.0)
    with pytest.raises(TimeoutError):
        adapter.run_query(
            "SELECT COUNT(*) AS n FROM `shop`.`core`.`customers`",
            max_rows=10,
            timeout_seconds=5,
        )


def test_actual_seconds_land_in_the_ledger(fake_databricks):
    entries: list[dict] = []
    warm(fake_databricks)
    fake_databricks.connection.row_resolver = lambda sql: FakeResult(
        rows=[{"n": 1}], seconds=2.5
    )
    adapter = make_adapter(fake_databricks, record=entries.append)
    adapter.run_query(
        "SELECT COUNT(*) AS n FROM `shop`.`core`.`customers`",
        max_rows=10,
        timeout_seconds=30,
    )
    assert len(entries) == 1
    assert entries[0]["billed_seconds"] == pytest.approx(2.5)
    assert entries[0]["connector"] == "databricks"
    assert entries[0]["job_id"].startswith("fake-query")
    assert "SELECT" not in str(entries[0].values())


def test_wake_time_is_billed_to_the_first_statement(fake_databricks):
    entries: list[dict] = []
    fake_databricks.connection.row_resolver = lambda sql: FakeResult(
        rows=[{"n": 1}], seconds=1.0
    )
    adapter = make_adapter(fake_databricks, record=entries.append)
    adapter.run_query(
        "SELECT COUNT(*) AS n FROM `shop`.`core`.`customers`",
        max_rows=10,
        timeout_seconds=200,
    )
    # The stopped warehouse woke: 10s of simulated wake + 1s of work.
    assert entries[0]["billed_seconds"] == pytest.approx(11.0)


def test_startup_floor_is_settled_when_statement_time_excludes_the_wake(
    fake_databricks,
):
    # #663: the warehouse was stopped, so the estimate carried the wake floor, but
    # the statement's own wall-clock time did not include it.
    entries: list[dict] = []
    fake_databricks.connection.startup_pending = False
    fake_databricks.connection.row_resolver = lambda sql: FakeResult(
        rows=[{"n": 1}], seconds=1.0
    )
    adapter = make_adapter(fake_databricks, record=entries.append)
    adapter.run_query(
        "SELECT COUNT(*) AS n FROM `shop`.`core`.`customers`",
        max_rows=10,
        timeout_seconds=200,
    )
    adapter.cost_gate.settle()
    billed = sum(e["billed_seconds"] for e in entries)
    assert billed == pytest.approx(_STARTUP_SERVERLESS_SECONDS)
    assert adapter.cost_gate.settlement_notes


def test_delayed_settlement_does_not_bill_the_idle_gap(fake_databricks):
    # The command's gate may settle on the next command or at shutdown, long
    # after the warehouse auto-stopped: the gap is not warehouse uptime.
    entries: list[dict] = []
    fake_databricks.connection.startup_pending = False
    fake_databricks.connection.row_resolver = lambda sql: FakeResult(
        rows=[{"n": 1}], seconds=1.0
    )
    adapter = make_adapter(fake_databricks, record=entries.append)
    adapter.run_query(
        "SELECT COUNT(*) AS n FROM `shop`.`core`.`customers`",
        max_rows=10,
        timeout_seconds=200,
    )
    fake_databricks.clock.now += 3600.0
    adapter.cost_gate.settle()
    billed = sum(e["billed_seconds"] for e in entries)
    assert billed == pytest.approx(_STARTUP_SERVERLESS_SECONDS)


def test_ceiling_refusal_on_a_stopped_warehouse_settles_nothing(fake_databricks):
    # The refused statement never ran, so the wake it would have carried must
    # not be marked and settled as spend.
    entries: list[dict] = []
    adapter = make_adapter(fake_databricks, ceiling=1.0, record=entries.append)
    with pytest.raises(OverCeilingError):
        adapter.run_query(
            "SELECT COUNT(*) AS n FROM `shop`.`core`.`customers`",
            max_rows=10,
            timeout_seconds=200,
        )
    adapter.cost_gate.settle()
    assert sum(e["billed_seconds"] for e in entries) == 0
    assert not adapter.cost_gate.settlement_notes


def test_failed_connection_settles_no_startup_floor(fake_databricks):
    # The session never opened, so the warehouse was not reached: no wake to book.
    entries: list[dict] = []
    adapter = make_adapter(fake_databricks, record=entries.append)

    def refuse():
        raise RuntimeError("connector unavailable")

    adapter._sql_connect = refuse
    with pytest.raises(RuntimeError):
        adapter.run_query(
            "SELECT COUNT(*) AS n FROM `shop`.`core`.`customers`",
            max_rows=10,
            timeout_seconds=200,
        )
    adapter.cost_gate.settle()
    assert sum(e["billed_seconds"] for e in entries) == 0


def test_describe_query_on_a_replacement_gate_is_not_settled_twice(fake_databricks):
    # A held engine opens the adapter with a free command, then a replacement gate
    # runs the schema probes before its first run_query: their time is billed once.
    entries: list[dict] = []
    fake_databricks.connection.startup_pending = False
    fake_databricks.connection.row_resolver = lambda sql: FakeResult(
        rows=[{"col_name": "n", "data_type": "int"}],
        seconds=13.0 if sql.startswith("DESCRIBE") else 1.0,
    )
    adapter = make_adapter(fake_databricks, record=entries.append)
    adapter.cost_gate = CostGate(
        paradigm=Paradigm.COMPUTE_TIME,
        ceiling=600.0,
        session_ceiling=None,
        session_spent=0.0,
        confirmed=True,
        connector="databricks",
        command="compare",
        record=entries.append,
    )
    adapter.describe_query("SELECT 1 AS n")
    adapter.run_query("SELECT 1 AS n", max_rows=10, timeout_seconds=200)
    adapter.cost_gate.settle()
    # 13 s of probe (the wake included) plus 1 s of statement: nothing left to add.
    assert sum(e["billed_seconds"] for e in entries) == pytest.approx(14.0)


def test_each_new_cost_gate_receives_the_wake_settlement(fake_databricks):
    adapter = make_adapter(fake_databricks)
    adapter._wake_seconds = 1.0
    fresh = CostGate(
        paradigm=Paradigm.COMPUTE_TIME,
        ceiling=600.0,
        session_ceiling=None,
        session_spent=0.0,
        confirmed=True,
        connector="databricks",
        command="explore profile",
    )
    adapter.cost_gate = fresh
    adapter.query_estimate("SELECT 1 AS n")
    assert fresh.settle_overhead == adapter._settle_wake
    assert adapter._wake_seconds == 0.0


def test_no_overhead_is_settled_on_a_running_warehouse(fake_databricks):
    entries: list[dict] = []
    warm(fake_databricks)
    fake_databricks.connection.row_resolver = lambda sql: FakeResult(
        rows=[{"n": 1}], seconds=1.0
    )
    adapter = make_adapter(fake_databricks, record=entries.append)
    adapter.run_query(
        "SELECT COUNT(*) AS n FROM `shop`.`core`.`customers`",
        max_rows=10,
        timeout_seconds=200,
    )
    adapter.cost_gate.settle()
    assert sum(e["billed_seconds"] for e in entries) == pytest.approx(1.0)


def test_session_remainder_binds_across_commands(fake_databricks):
    adapter = make_adapter(
        fake_databricks,
        ceiling=600.0,
        session_ceiling=100.0,
        session_spent=99.5,
    )
    with pytest.raises(OverCeilingError):
        adapter.run_query(
            "SELECT COUNT(*) FROM `shop`.`core`.`customers`",
            max_rows=10,
            timeout_seconds=30,
        )
    assert fake_databricks.connect_count == 0


def test_run_query_truncates_and_shapes_columnar(fake_databricks):
    warm(fake_databricks)
    fake_databricks.connection.row_resolver = lambda sql: [{"id": i} for i in range(5)]
    adapter = make_adapter(fake_databricks)
    result = adapter.run_query(
        "SELECT `id` AS id FROM `shop`.`core`.`customers`",
        max_rows=3,
        timeout_seconds=30,
    )
    assert result.columns == ["id"]
    assert result.cells == [[0], [1], [2]]
    assert result.truncated is True


# --- in-budget size refinement --------------------------------------------------------


def test_describe_detail_refines_sizes_inside_the_confirmed_budget(fake_databricks):
    warm(fake_databricks)
    fake_databricks.connection.row_resolver = _aggregate_resolver
    adapter = make_adapter(fake_databricks, ceiling=100_000.0)
    _meta, columns = adapter.table_metadata("shop.core.customers")
    adapter.column_aggregates("shop.core.customers", columns, safe_min_max=set())
    # The probe ran, and the learned size now sharpens later estimates: 5 GB
    # over the 2X-Small scan rate is ~95 s, far above the 5 s floor.
    assert any(
        s.sql.upper().startswith("DESCRIBE DETAIL")
        for s in fake_databricks.connection.statements
    )
    meta, _ = adapter.table_metadata("shop.core.customers")
    assert meta.byte_size == 5_000_000_000
    assert adapter.query_estimate(
        "SELECT COUNT(*) FROM `shop`.`core`.`customers`"
    ) == pytest.approx(5_000_000_000 / (50 * 1024 * 1024))


def test_aggregates_capture_the_exact_row_count(fake_databricks):
    warm(fake_databricks)
    fake_databricks.connection.row_resolver = _aggregate_resolver
    adapter = make_adapter(fake_databricks, ceiling=100_000.0)
    _meta, columns = adapter.table_metadata("shop.core.customers")
    adapter.column_aggregates("shop.core.customers", columns, safe_min_max=set())
    meta, _ = adapter.table_metadata("shop.core.customers")
    # n_total from the aggregate batch, not DESCRIBE DETAIL's numRows: the
    # engine's uniqueness escalation needs the exact count.
    assert meta.row_count == 100


def test_refused_describe_detail_degrades_to_the_floor_with_a_note(fake_databricks):
    warm(fake_databricks)
    fake_databricks.connection.detail_error = True
    fake_databricks.connection.row_resolver = _aggregate_resolver
    adapter = make_adapter(fake_databricks, ceiling=100_000.0)
    _meta, columns = adapter.table_metadata("shop.core.customers")
    adapter.column_aggregates("shop.core.customers", columns, safe_min_max=set())
    assert any(
        "size probe unavailable" in note
        for note in adapter.table_notes("shop.core.customers")
    )
    meta, _ = adapter.table_metadata("shop.core.customers")
    assert meta.byte_size is None


# --- profiling -----------------------------------------------------------------------


def _aggregate_resolver(sql: str):
    values = {"n_total": 100}
    for i in range(10):
        values[f"nn_{i}"] = 100
        values[f"nd_{i}"] = 100 if i == 0 else 40
        values[f"d_{i}"] = 100 if i == 0 else 40
        values[f"mn_{i}"] = 1
        values[f"mx_{i}"] = 100
    return [values]


def test_column_aggregates_profile_scalar_columns(fake_databricks):
    warm(fake_databricks)
    fake_databricks.connection.row_resolver = _aggregate_resolver
    adapter = make_adapter(fake_databricks, ceiling=100_000.0)
    _meta, columns = adapter.table_metadata("shop.core.customers")
    aggs = {
        a.name: a
        for a in adapter.column_aggregates(
            "shop.core.customers", columns, safe_min_max={"id"}
        )
    }
    assert aggs["id"].is_unique is True
    assert aggs["id"].min_value == 1
    assert aggs["email"].min_value is None  # not in safe_min_max
    executed = data_statements(fake_databricks)
    assert len(executed) == 1
    assert "APPROX_COUNT_DISTINCT" in executed[0].sql


def test_shape_stats_ride_the_aggregate_batch(fake_databricks):
    from exmergo_dex_core.guards.sql_guard import assert_select_only

    warm(fake_databricks)
    fake_databricks.connection.row_resolver = lambda sql: [
        {
            "n_total": 100,
            "nn_0": 100,
            "nd_0": 100,
            "nn_1": 90,
            "nd_1": 40,
            "su_1": 0.8,
            "sp_1": 0.1,
            "st_1": 2.5,
            "so_1": 0.25,
        }
    ]
    adapter = make_adapter(fake_databricks, ceiling=100_000.0)
    _meta, columns = adapter.table_metadata("shop.core.customers")
    aggs = {
        a.name: a
        for a in adapter.column_aggregates(
            "shop.core.customers", columns, shape_stats={"email"}
        )
    }
    sql = data_statements(fake_databricks)[0].sql
    assert "`email` RLIKE '" in sql
    for alias in ("su_1", "sp_1", "st_1", "so_1"):
        assert f" AS {alias}" in sql
    assert assert_select_only(sql, dialect="databricks") == sql
    assert aggs["email"].upper_vocab_fraction == pytest.approx(0.8)
    assert aggs["email"].person_shape_fraction == pytest.approx(0.1)
    assert aggs["email"].avg_token_count == pytest.approx(2.5)
    assert aggs["email"].org_suffix_fraction == pytest.approx(0.25)
    # id was not requested: its shape fields stay None.
    assert aggs["id"].upper_vocab_fraction is None
    assert aggs["id"].person_shape_fraction is None
    assert aggs["id"].avg_token_count is None


def test_nested_columns_degrade_to_non_null_counts(fake_databricks):
    warm(fake_databricks)
    fake_databricks.connection.row_resolver = _aggregate_resolver
    adapter = make_adapter(fake_databricks, ceiling=100_000.0)
    _meta, columns = adapter.table_metadata("shop.core.events")
    aggs = {
        a.name: a
        for a in adapter.column_aggregates(
            "shop.core.events", columns, safe_min_max=set()
        )
    }
    sql = data_statements(fake_databricks)[0].sql
    assert "COUNT(`payload`)" in sql
    assert "APPROX_COUNT_DISTINCT(`payload`)" not in sql
    assert "APPROX_COUNT_DISTINCT(`labels`)" not in sql
    assert aggs["payload"].distinct_count is None
    assert aggs["payload"].null_fraction == 0.0


def test_sampling_kicks_in_above_the_threshold_and_voids_uniqueness(fake_databricks):
    warm(fake_databricks)
    fake_databricks.connection.row_resolver = _aggregate_resolver
    adapter = make_adapter(
        fake_databricks,
        ceiling=100_000.0,
        target=DatabricksTarget(warehouse="fake-wh", max_full_profile_bytes=1_000_000),
    )
    _meta, columns = adapter.table_metadata("shop.core.events")
    aggs = adapter.column_aggregates("shop.core.events", columns, safe_min_max=set())
    sql = data_statements(fake_databricks)[0].sql
    assert "TABLESAMPLE" in sql
    assert all(a.is_unique is None for a in aggs)
    assert any("sample" in note for note in adapter.table_notes("shop.core.events"))


def test_exact_distinct_counts_degrade_when_budget_cannot_cover(fake_databricks):
    warm(fake_databricks)
    fake_databricks.connection.row_resolver = lambda sql: [{"d_0": 100}]
    adapter = make_adapter(fake_databricks, ceiling=100.0)
    adapter.cost_gate.charge(99.5)
    result = adapter.exact_distinct_counts("shop.core.customers", ["id"])
    assert result == {}
    assert any(
        "escalation skipped" in note
        for note in adapter.table_notes("shop.core.customers")
    )
    assert data_statements(fake_databricks) == []


def test_profile_never_counts_a_skipped_column_exactly(fake_databricks):
    """A skipped type reports no distinct count, which the engine must not take
    for a column the catalog knows nothing about (#1050)."""

    warm(fake_databricks)
    fake_databricks.connection.row_resolver = _aggregate_resolver
    adapter = make_adapter(fake_databricks, ceiling=100_000.0)
    columns = {c.name: c for c in profile(adapter, ["shop.core.events"])[0].columns}
    for name in ("payload", "labels"):
        assert columns[name].null_fraction == 0.0
        assert columns[name].distinct_count is None
    statements = [s.sql for s in data_statements(fake_databricks)]
    assert "COUNT(DISTINCT `payload`)" not in " ".join(statements)
    assert "COUNT(DISTINCT `labels`)" not in " ".join(statements)


def test_exact_distinct_counts_ride_with_count_star(fake_databricks):
    """exact distinct count selects count(*) to refresh the row count (#946)."""

    warm(fake_databricks)
    fake_databricks.connection.row_resolver = lambda sql: [{"n_total": 120, "d_0": 120}]
    adapter = make_adapter(fake_databricks, ceiling=100_000.0)
    counts = adapter.exact_distinct_counts("shop.core.customers", ["id"])
    assert counts == {"id": 120}
    stmts = data_statements(fake_databricks)
    assert len(stmts) == 1
    sql = stmts[0].sql
    assert "COUNT(*) AS n_total" in sql
    assert "COUNT(DISTINCT `id`) AS d_0" in sql
    meta, _ = adapter.table_metadata("shop.core.customers")
    assert meta.row_count == 120


def test_distinct_combination_counts_batch_into_one_guarded_statement(
    fake_databricks,
):
    """composite distinct probe selects count(*) to refresh the row count (#946)."""

    from exmergo_dex_core.guards.sql_guard import assert_select_only

    warm(fake_databricks)
    fake_databricks.connection.row_resolver = lambda sql: [
        {"n_total": 137, "d_0": 97, "d_1": 100}
    ]
    adapter = make_adapter(fake_databricks, ceiling=100_000.0)
    counts = adapter.distinct_combination_counts(
        "shop.core.customers", [["id", "email"], ["email", "id"]]
    )
    assert counts == {("id", "email"): 97, ("email", "id"): 100}
    meta, _ = adapter.table_metadata("shop.core.customers")
    assert meta.row_count == 137
    stmts = data_statements(fake_databricks)
    assert len(stmts) == 1
    sql = stmts[0].sql
    assert "(SELECT COUNT(*) FROM `shop`.`core`.`customers`) AS n_total" in sql
    assert "SELECT DISTINCT" in sql
    assert assert_select_only(sql, dialect="databricks") == sql
    assert adapter.distinct_combination_counts("shop.core.customers", []) == {}


def test_distinct_combination_counts_degrade_when_budget_cannot_cover(
    fake_databricks,
):
    warm(fake_databricks)
    adapter = make_adapter(fake_databricks, ceiling=100.0)
    adapter.cost_gate.charge(99.5)
    result = adapter.distinct_combination_counts(
        "shop.core.customers", [["id", "email"]]
    )
    assert result == {}
    assert any(
        "composite-key probe skipped" in note
        for note in adapter.table_notes("shop.core.customers")
    )
    assert data_statements(fake_databricks) == []


def test_databricks_distinct_probes_judge_key_and_join_without_numrows(
    fake_databricks,
):
    """tables with no numrows from describe detail capture row count during
    distinct probes so maintain grain detects lost keys and join fanout
    without warnings (#946)."""

    from exmergo_dex_core.cache import Dataset
    from exmergo_dex_core.maintain.drift import (
        GrainPlan,
        JoinCardinalityCheck,
        grain_drift,
    )

    warm(fake_databricks)
    # simulate a databricks table whose describe detail has no numrows
    for t in fake_databricks.connection.tables:
        if t.identifier == "shop.core.customers":
            t.rows = None

    def resolver(sql: str) -> list[dict]:
        """simulated query results for distinct and row count probes (#946)."""
        if "SELECT DISTINCT" in sql or "d_0" in sql:
            return [{"n_total": 50, "d_0": 45}]
        return [{"n_total": 50}]

    fake_databricks.connection.row_resolver = resolver
    adapter = make_adapter(fake_databricks, ceiling=100_000.0)

    dataset = Dataset(
        identifier="shop.core.customers",
        grain=["id"],
        candidate_keys=[["id"]],
    )
    plan = GrainPlan(
        key_checks=[(dataset, ["id"], None)],
        fanout_pairs=[],
        composite_checks=[],
        declared_composite_checks=[],
        notes=[],
        join_cardinality_checks=[
            JoinCardinalityCheck(
                relationship="orders->customers:customer_id=id",
                cardinality="many_to_one",
                model="orders",
                to_model="customers",
                side_model="customers",
                identifier="shop.core.customers",
                columns=["id"],
                row_count=None,
            )
        ],
    )
    findings = grain_drift(adapter, plan, min_rows=10)
    codes = {f.code for f in findings}
    assert "key_lost_uniqueness" in codes
    assert "join_cardinality_exceeded" in codes
    assert not any("nothing counted" in note for note in plan.notes)
    (key_finding,) = [f for f in findings if f.code == "key_lost_uniqueness"]
    assert key_finding.data["distinct_count"] == 45
    assert key_finding.data["row_count"] == 50
    (join_finding,) = [f for f in findings if f.code == "join_cardinality_exceeded"]
    assert join_finding.data["distinct_count"] == 45
    assert join_finding.data["row_count"] == 50


def test_value_domain_counts_batch_into_one_guarded_statement(fake_databricks):
    from exmergo_dex_core.guards.sql_guard import assert_select_only

    warm(fake_databricks)
    fake_databricks.connection.row_resolver = lambda sql: [
        {
            "d_0": [{"v": "prod", "c": 60}, {"v": "dev", "c": 40}],
            "n_0": 2,
            "d_1": [{"v": "x", "c": 100}],
            "n_1": 1,
        }
    ]
    adapter = make_adapter(fake_databricks, ceiling=100_000.0)
    result = adapter.value_domain_counts(
        "shop.core.customers", ["env_tier", "flag"], limit=25
    )
    assert result["env_tier"].values == [("prod", 60), ("dev", 40)]
    assert result["env_tier"].total_distinct == 2
    assert result["flag"].values == [("x", 100)]
    stmts = data_statements(fake_databricks)
    assert len(stmts) == 1
    assert "collect_list" in stmts[0].sql
    assert assert_select_only(stmts[0].sql, dialect="databricks") == stmts[0].sql
    assert adapter.value_domain_counts("shop.core.customers", [], limit=25) == {}


def test_value_domain_counts_survive_the_ndarray_the_real_driver_returns(
    fake_databricks,
):
    """`collect_list` returns an ARRAY, and this driver materializes one through
    pyarrow as a numpy ndarray, whose `__bool__` raises above a single element.
    A truthiness test on it therefore crashed `explore profile` and `explore map`
    against any real Databricks table with more than one value in a domain, while
    every fake feeding a plain list passed. Found by dogfooding, not by the suite.
    """

    numpy = pytest.importorskip("numpy")

    warm(fake_databricks)
    fake_databricks.connection.row_resolver = lambda sql: [
        {
            "d_0": numpy.array(
                [{"v": "prod", "c": 60}, {"v": "dev", "c": 40}], dtype=object
            ),
            "n_0": 2,
            "d_1": None,
            "n_1": 0,
        }
    ]
    adapter = make_adapter(fake_databricks, ceiling=100_000.0)
    result = adapter.value_domain_counts(
        "shop.core.customers", ["env_tier", "empty"], limit=25
    )
    assert result["env_tier"].values == [("prod", 60), ("dev", 40)]
    assert result["env_tier"].total_distinct == 2
    assert result["empty"].values == []


def test_value_domain_counts_degrade_when_budget_cannot_cover(fake_databricks):
    warm(fake_databricks)
    adapter = make_adapter(fake_databricks, ceiling=100.0)
    adapter.cost_gate.charge(99.5)
    result = adapter.value_domain_counts("shop.core.customers", ["env_tier"], limit=25)
    assert result == {}
    assert any(
        "value-domain probe skipped" in note
        for note in adapter.table_notes("shop.core.customers")
    )
    assert data_statements(fake_databricks) == []


# --- factory, dialect, and warehouse pin forms ----------------------------------------


def test_get_adapter_wires_databricks(fake_databricks):
    gate = CostGate(
        paradigm=Paradigm.COMPUTE_TIME,
        ceiling=600.0,
        session_ceiling=None,
        session_spent=0.0,
        confirmed=True,
        connector="databricks",
    )
    adapter = get_adapter(
        "databricks",
        workspace=fake_databricks.workspace,
        sql_connect=fake_databricks.sql_connect,
        cost_gate=gate,
        target=DatabricksTarget(warehouse="fake-wh"),
    )
    assert adapter.name == "databricks"
    adapter.close()  # no session was ever opened, so nothing to close
    assert fake_databricks.connection.closed is False


def test_close_closes_an_opened_session(fake_databricks):
    warm(fake_databricks)
    fake_databricks.connection.row_resolver = lambda sql: [{"n": 1}]
    adapter = make_adapter(fake_databricks)
    adapter.run_query(
        "SELECT COUNT(*) AS n FROM `shop`.`core`.`customers`",
        max_rows=10,
        timeout_seconds=30,
    )
    adapter.close()
    assert fake_databricks.connection.closed is True


def test_get_dialect_resolves_databricks():
    assert get_dialect("databricks") == "databricks"


def test_warehouse_pin_accepts_id_or_http_path():
    assert warehouse_http_path("abc123") == "/sql/1.0/warehouses/abc123"
    assert (
        warehouse_http_path("/sql/1.0/warehouses/abc123")
        == "/sql/1.0/warehouses/abc123"
    )
    assert warehouse_id_of("abc123") == "abc123"
    assert warehouse_id_of("/sql/1.0/warehouses/abc123") == "abc123"


# --- connection discovery (connect.py) ----------------------------------------------


def _isolate_databricks_env(monkeypatch, tmp_path: Path) -> None:
    """Point every Databricks discovery source at empty test-local state so a
    developer's real ~/.databrickscfg or env can never leak into a test, and
    keep the SDK offline: ``Config.__init__`` unconditionally fetches
    ``/.well-known/databricks-config`` from the configured host, and the fake
    test host resolves (wildcard DNS), so without this no-op each discovery
    test burns the SDK's multi-minute retry budget against a live endpoint."""

    from databricks.sdk.core import Config

    monkeypatch.setattr(Config, "_resolve_host_metadata", lambda self: None)
    for var in (
        "DATABRICKS_HOST",
        "DATABRICKS_TOKEN",
        "DATABRICKS_CLIENT_ID",
        "DATABRICKS_CLIENT_SECRET",
        "DATABRICKS_CONFIG_PROFILE",
    ):
        monkeypatch.delenv(var, raising=False)
    monkeypatch.setenv("DATABRICKS_CONFIG_FILE", str(tmp_path / "databrickscfg"))


def test_named_profile_discovery_and_coarse_method(tmp_path: Path, monkeypatch):
    from exmergo_dex_core.connect import resolve_databricks_connection

    _isolate_databricks_env(monkeypatch, tmp_path)
    (tmp_path / "databrickscfg").write_text(
        "[dex-ci]\nhost = https://test.cloud.databricks.com\n"
        "token = not-a-real-token\n",
        encoding="utf-8",
    )
    cfg, method = resolve_databricks_connection(
        DatabricksTarget(profile="dex-ci"), {}, tmp_path
    )
    assert "test.cloud.databricks.com" in cfg.host
    assert method == "named_profile:token"


def test_environment_discovery_is_the_ci_path(tmp_path: Path, monkeypatch):
    from exmergo_dex_core.connect import resolve_databricks_connection

    _isolate_databricks_env(monkeypatch, tmp_path)
    monkeypatch.setenv("DATABRICKS_HOST", "https://test.cloud.databricks.com")
    monkeypatch.setenv("DATABRICKS_TOKEN", "not-a-real-token")
    env = {"DATABRICKS_HOST": "https://test.cloud.databricks.com"}
    cfg, method = resolve_databricks_connection(DatabricksTarget(), env, tmp_path)
    assert method == "environment:token"
    assert "test.cloud.databricks.com" in cfg.host


def test_default_profile_discovery(tmp_path: Path, monkeypatch):
    from exmergo_dex_core.connect import resolve_databricks_connection

    _isolate_databricks_env(monkeypatch, tmp_path)
    (tmp_path / "databrickscfg").write_text(
        "[DEFAULT]\nhost = https://test.cloud.databricks.com\n"
        "token = not-a-real-token\n",
        encoding="utf-8",
    )
    env = {"DATABRICKS_CONFIG_FILE": str(tmp_path / "databrickscfg")}
    _cfg, method = resolve_databricks_connection(DatabricksTarget(), env, tmp_path)
    assert method == "default_profile:token"


def test_cli_settings_pointer_counts_as_a_default_profile(tmp_path: Path, monkeypatch):
    # The newer databricks CLI writes no [DEFAULT] section; it records the
    # default profile under [__settings__], which discovery must honor.
    from exmergo_dex_core.connect import _databrickscfg_default_exists

    config_file = tmp_path / "databrickscfg"
    config_file.write_text(
        "[__settings__]\ndefault_profile = me\n"
        "[me]\nhost = https://test.cloud.databricks.com\n",
        encoding="utf-8",
    )
    assert _databrickscfg_default_exists({"DATABRICKS_CONFIG_FILE": str(config_file)})
    config_file.write_text("[me]\nhost = https://x\n", encoding="utf-8")
    assert not _databrickscfg_default_exists(
        {"DATABRICKS_CONFIG_FILE": str(config_file)}
    )


def test_discovery_failure_names_the_fixes(tmp_path: Path, monkeypatch):
    from exmergo_dex_core.connect import (
        CredentialDiscoveryError,
        resolve_databricks_connection,
    )

    _isolate_databricks_env(monkeypatch, tmp_path)
    env = {"DATABRICKS_CONFIG_FILE": str(tmp_path / "databrickscfg")}
    with pytest.raises(CredentialDiscoveryError) as exc_info:
        resolve_databricks_connection(DatabricksTarget(), env, tmp_path)
    message = str(exc_info.value)
    assert "databricks auth login" in message
    assert "DATABRICKS_HOST" in message

    with pytest.raises(CredentialDiscoveryError) as exc_info:
        resolve_databricks_connection(
            DatabricksTarget(profile="missing"), env, tmp_path
        )
    assert "missing" in str(exc_info.value)


def test_discovery_falls_back_to_dbt_profiles(
    dbt_project_dir: Path, tmp_path: Path, monkeypatch
):
    from exmergo_dex_core.connect import resolve_databricks_connection

    _isolate_databricks_env(monkeypatch, tmp_path)
    profiles = dbt_project_dir / "profiles.yml"
    profiles.write_text(
        "dex_test:\n"
        "  target: dev\n"
        "  outputs:\n"
        "    dev:\n"
        "      type: databricks\n"
        "      host: from-dbt.cloud.databricks.com\n"
        "      token: not-a-real-token\n"
        "      http_path: /sql/1.0/warehouses/abc\n"
        "      schema: dev\n",
        encoding="utf-8",
    )
    env = {"DATABRICKS_CONFIG_FILE": str(tmp_path / "databrickscfg")}
    cfg, method = resolve_databricks_connection(
        DatabricksTarget(), env, dbt_project_dir.parent
    )
    assert "from-dbt.cloud.databricks.com" in cfg.host
    assert method == "dbt_profile:token"


# --- scope resolution: an entry that names nothing is refused, not dropped ------------


def test_nonexistent_catalog_scope_is_refused_and_names_what_exists(fake_databricks):
    """The cost-safety bug: a scope that resolves to nothing used to yield an
    empty inventory, so the user scoped to nothing and was never told."""

    adapter = make_adapter(
        fake_databricks,
        target=DatabricksTarget(warehouse="fake-wh", catalogs=["no_such_catalog"]),
    )
    with pytest.raises(DatabricksConnectionError) as exc:
        adapter.list_objects()
    message = str(exc.value)
    assert "no_such_catalog" in message
    assert "shop" in message  # the catalogs that do exist
    assert "[from databricks.catalogs in .dex/config.yml]" in message
    assert data_statements(fake_databricks) == []
    assert fake_databricks.connect_count == 0  # never woke the warehouse


def test_nonexistent_schema_scope_is_refused_and_names_what_exists(fake_databricks):
    adapter = make_adapter(
        fake_databricks,
        target=DatabricksTarget(warehouse="fake-wh", catalogs=["shop.nope"]),
        scope_origin="--scope",
    )
    with pytest.raises(DatabricksConnectionError) as exc:
        adapter.list_objects()
    message = str(exc.value)
    assert "shop.nope" in message
    assert "catalog shop has no schema nope" in message
    assert "core" in message  # the schemas that do exist there
    # The blame names the flag the entry actually came from, not the config file
    # it was copied over: the two have entirely different fixes.
    assert "[from --scope]" in message
    assert data_statements(fake_databricks) == []


def test_a_table_shaped_scope_is_refused(fake_databricks):
    adapter = make_adapter(
        fake_databricks,
        target=DatabricksTarget(warehouse="fake-wh", catalogs=["shop.core.customers"]),
    )
    with pytest.raises(DatabricksConnectionError, match="never a table"):
        adapter.list_objects()


def test_scope_resolution_is_free_and_cached(fake_databricks):
    """Free (REST only) and one round-trip per command: the estimate pass and the
    confirmed run share the resolution."""

    adapter = make_adapter(
        fake_databricks,
        target=DatabricksTarget(warehouse="fake-wh", catalogs=["shop.core"]),
    )
    adapter.list_objects()
    adapter.list_objects()
    calls = fake_databricks.workspace.metadata_calls
    assert calls.count("catalogs.list") == 1
    assert data_statements(fake_databricks) == []


# --- the dev-target preflight (free) --------------------------------------------------


def test_missing_dev_catalog_is_reported(fake_databricks):
    adapter = make_adapter(fake_databricks)
    assert adapter.missing_dev_namespaces("not_there") == ['dev_catalog "not_there"']
    assert data_statements(fake_databricks) == []
    assert fake_databricks.connect_count == 0


def test_existing_but_empty_dev_catalog_is_fine(fake_databricks):
    """dbt creates the schema; only the catalog has to pre-exist. An empty scratch
    catalog is exactly the state before a first build."""

    fake_databricks.workspace._empty_catalogs.append("dex_dev")
    adapter = make_adapter(fake_databricks)
    assert adapter.missing_dev_namespaces("dex_dev") == []
    assert data_statements(fake_databricks) == []


def test_list_namespace_objects_lists_via_unity_catalog_only(fake_databricks):
    adapter = make_adapter(fake_databricks)
    # Case-insensitive on both parts, resolved to Unity Catalog's own spelling.
    assert adapter.list_namespace_objects("SHOP", "Core") == ["customers", "events"]
    assert data_statements(fake_databricks) == []
    assert fake_databricks.connect_count == 0


def test_list_namespace_objects_reads_an_absent_namespace_as_empty(fake_databricks):
    adapter = make_adapter(fake_databricks)
    assert adapter.list_namespace_objects("not_there", "dbt_dev") == []
    assert adapter.list_namespace_objects("shop", "not_there") == []
    assert fake_databricks.connect_count == 0


# --- a warehouse that changes mid-command, and the dev target ----------------------


def _dev_table(schema: str = "dbt_dev", name: str = "dim_customers"):
    from fakes.databricks import FakeDatabricksTable

    return FakeDatabricksTable(
        catalog="shop",
        schema=schema,
        name=name,
        columns=[("id", "bigint", False)],
        rows=4,
        bytes=1_000,
    )


def _identifiers(adapter) -> list[str]:
    return [o.identifier for o in adapter.list_objects()]


def test_forgetting_metadata_lists_what_was_written_since(fake_databricks):
    """Free throughout, and the SQL session stays closed: opening one can wake
    the warehouse, which a re-listing has no reason to do."""

    adapter = make_adapter(
        fake_databricks,
        target=DatabricksTarget(warehouse="fake-wh", catalogs=["shop.core"]),
    )
    before = _identifiers(adapter)
    fake_databricks.tables.append(_dev_table(schema="core", name="orders"))
    assert _identifiers(adapter) == before, "cached"

    adapter.forget_metadata()
    assert "shop.core.orders" in _identifiers(adapter)
    calls = fake_databricks.workspace.metadata_calls
    # dbt creates schemas, never a catalog, so the catalog list is kept.
    assert calls.count("catalogs.list") == 1
    assert calls.count("schemas.list:shop") == 2
    assert fake_databricks.connect_count == 0


def test_a_dev_target_that_does_not_exist_yet_reads_as_empty(fake_databricks):
    adapter = make_adapter(
        fake_databricks,
        target=DatabricksTarget(warehouse="fake-wh", catalogs=["shop.core"]),
    )
    adapter.read_dev_target("shop.dbt_dev")
    assert "shop.dbt_dev.dim_customers" not in _identifiers(adapter)

    fake_databricks.tables.append(_dev_table())
    adapter.forget_metadata()
    assert "shop.dbt_dev.dim_customers" in _identifiers(adapter)
    assert fake_databricks.connect_count == 0


def test_a_dev_target_in_a_catalog_that_does_not_exist_reads_as_empty(
    fake_databricks,
):
    adapter = make_adapter(
        fake_databricks,
        target=DatabricksTarget(warehouse="fake-wh", catalogs=["shop.core"]),
    )
    adapter.read_dev_target("no_such_catalog.dbt_dev")
    assert _identifiers(adapter) == ["shop.core.customers", "shop.core.events"]


def test_an_existing_empty_dev_target_is_read(fake_databricks):
    fake_databricks.workspace.empty_schemas.add("shop.dbt_dev")
    adapter = make_adapter(
        fake_databricks,
        target=DatabricksTarget(warehouse="fake-wh", catalogs=["shop.core"]),
    )
    adapter.read_dev_target("SHOP.DBT_DEV")
    adapter.list_objects()
    assert "tables.list:shop.dbt_dev" in fake_databricks.workspace.metadata_calls


def test_a_dev_target_inside_a_committed_catalog_is_read_once(fake_databricks):
    fake_databricks.tables.append(_dev_table())
    adapter = make_adapter(
        fake_databricks,
        target=DatabricksTarget(warehouse="fake-wh", catalogs=["shop"]),
    )
    adapter.read_dev_target("shop.dbt_dev")
    assert _identifiers(adapter).count("shop.dbt_dev.dim_customers") == 1
    assert (
        fake_databricks.workspace.metadata_calls.count("tables.list:shop.dbt_dev") == 1
    )


def test_a_committed_entry_that_names_nothing_is_still_refused(fake_databricks):
    adapter = make_adapter(
        fake_databricks,
        target=DatabricksTarget(warehouse="fake-wh", catalogs=["shop.gone"]),
    )
    adapter.read_dev_target("shop.dbt_dev")
    with pytest.raises(DatabricksConnectionError, match="does not exist"):
        adapter.list_objects()


_COUNT = "SELECT COUNT(*) AS n FROM `shop`.`core`.`customers`"


def _wakes_on_connect(fake, adapter, seconds: float, statement: float = 1.0) -> None:
    """Opening the session starts the warehouse and returns once it is up, which
    is where the real connector waits; the statement itself carries no wake."""

    fake.connection.startup_pending = False
    fake.connection.row_resolver = lambda sql: FakeResult(
        rows=[{"n": 1, "type": "int"}], seconds=statement
    )

    def connect():
        fake.clock.now += seconds
        return fake.connection

    adapter._sql_connect = connect


def _next_gate(record, ceiling: float = 600.0) -> CostGate:
    return CostGate(
        paradigm=Paradigm.COMPUTE_TIME,
        ceiling=ceiling,
        session_ceiling=None,
        session_spent=0.0,
        confirmed=True,
        connector="databricks",
        command="explore query",
        record=record,
    )


def _billed(entries: list[dict]) -> float:
    return sum(e["billed_seconds"] for e in entries)


@pytest.mark.parametrize(
    ("wake", "statement", "billed"),
    [(8.0, 1.0, 10.0), (8.0, 30.0, 38.0), (0.0, 30.0, 30.0)],
)
def test_a_wake_spent_opening_the_session_is_settled(
    fake_databricks, wake, statement, billed
):
    entries: list[dict] = []
    adapter = make_adapter(fake_databricks, record=entries.append)
    _wakes_on_connect(fake_databricks, adapter, wake, statement)
    adapter.run_query(_COUNT, max_rows=10, timeout_seconds=200)
    adapter.cost_gate.settle()
    assert _billed(entries) == pytest.approx(billed)


def test_the_statement_timeout_holds_back_the_wake(fake_databricks):
    entries: list[dict] = []
    adapter = make_adapter(fake_databricks, ceiling=20.0, record=entries.append)
    _wakes_on_connect(fake_databricks, adapter, 8.0, statement=60.0)
    with pytest.raises(OverCeilingError):
        adapter.run_query(_COUNT, max_rows=10, timeout_seconds=200)
    adapter.cost_gate.settle()
    assert _billed(entries) == pytest.approx(20.0)


def test_time_between_statements_is_not_settled(fake_databricks):
    entries: list[dict] = []
    adapter = make_adapter(fake_databricks, record=entries.append)
    _wakes_on_connect(fake_databricks, adapter, 8.0)
    adapter.run_query(_COUNT, max_rows=10, timeout_seconds=200)
    fake_databricks.clock.now += 40.0
    adapter.run_query(_COUNT, max_rows=10, timeout_seconds=200)
    adapter.cost_gate.settle()
    assert _billed(entries) == pytest.approx(10.0)


def test_a_failed_connection_is_reported_rather_than_the_budget(fake_databricks):
    # The size probe swallows its own failure, so the statement after it is what
    # reports the connection: it must not be refused for a second wake charge.
    quote, _ = make_adapter(fake_databricks).profile_estimate(["shop.core.customers"])
    adapter = make_adapter(fake_databricks, ceiling=quote)
    _, columns = adapter.table_metadata("shop.core.customers")

    def refuse():
        raise RuntimeError("could not reach the workspace")

    adapter._sql_connect = refuse
    with pytest.raises(RuntimeError, match="could not reach the workspace"):
        adapter.column_aggregates("shop.core.customers", columns, safe_min_max=set())


def test_a_schema_read_that_wakes_the_warehouse_settles_it(fake_databricks):
    first: list[dict] = []
    second: list[dict] = []
    adapter = make_adapter(fake_databricks, record=first.append)
    _wakes_on_connect(fake_databricks, adapter, 0.0)
    adapter.describe_query("SELECT 1 AS n")
    fake_databricks.workspace.warehouse.state = "RUNNING"
    adapter.cost_gate.settle()
    adapter.cost_gate = _next_gate(second.append)
    adapter.run_query(_COUNT, max_rows=10, timeout_seconds=200)
    adapter.cost_gate.settle()
    assert _billed(first) == pytest.approx(_STARTUP_SERVERLESS_SECONDS)
    assert _billed(second) == pytest.approx(1.0)


def test_each_command_reads_the_warehouse_state_again(fake_databricks):
    woken: list[dict] = []
    stopped: list[dict] = []
    adapter = make_adapter(fake_databricks, confirmed=False)
    adapter.query_estimate(_COUNT)
    _wakes_on_connect(fake_databricks, adapter, 0.0)
    fake_databricks.workspace.warehouse.state = "RUNNING"
    adapter.cost_gate = _next_gate(woken.append)
    adapter.run_query(_COUNT, max_rows=10, timeout_seconds=200)
    adapter.cost_gate.settle()
    assert _billed(woken) == pytest.approx(1.0)

    fake_databricks.workspace.warehouse.state = "STOPPED"
    adapter.cost_gate = _next_gate(stopped.append)
    assert adapter.query_estimate(_COUNT) == pytest.approx(
        _MIN_STATEMENT_SECONDS + _STARTUP_SERVERLESS_SECONDS
    )
    adapter.run_query(_COUNT, max_rows=10, timeout_seconds=200)
    adapter.cost_gate.settle()
    assert _billed(stopped) == pytest.approx(_STARTUP_SERVERLESS_SECONDS)
