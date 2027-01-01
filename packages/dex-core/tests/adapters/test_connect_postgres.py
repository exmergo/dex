"""The Postgres adapter against the stateful fake connection: metadata is
free (pg_catalog lookups, no scans), every billed statement is estimated and
gated in database-seconds, and the budget binds at both the client (charge)
and the simulated server (statement_timeout)."""

from __future__ import annotations

import re
from pathlib import Path

import pytest

pytest.importorskip("psycopg")

from fakes.postgres import FakePostgresConnection, FakePostgresTable, FakeResult

from exmergo_dex_core.adapters import get_adapter, get_dialect
from exmergo_dex_core.adapters.postgres import (
    _MIN_STATEMENT_SECONDS,
    _SCAN_BYTES_PER_SECOND,
    PostgresAdapter,
    PostgresConnectionError,
)
from exmergo_dex_core.config import PostgresTarget
from exmergo_dex_core.connect import (
    CredentialDiscoveryError,
    resolve_postgres_connection,
)
from exmergo_dex_core.envelope import Paradigm
from exmergo_dex_core.explore.profile import profile
from exmergo_dex_core.guards.cost_guard import (
    ConfirmationRequiredError,
    CostGate,
    OverCeilingError,
)


def make_adapter(
    connection,
    *,
    ceiling: float | None = 600.0,
    confirmed: bool = True,
    session_ceiling: float | None = None,
    session_spent: float = 0.0,
    record=None,
    target: PostgresTarget | None = None,
    scope_origin: str | None = None,
) -> PostgresAdapter:
    gate = CostGate(
        paradigm=Paradigm.DB_LOAD,
        ceiling=ceiling,
        session_ceiling=session_ceiling,
        session_spent=session_spent,
        confirmed=confirmed,
        connector="postgres",
        command="explore profile",
        record=record,
    )
    return PostgresAdapter(
        connection=connection,
        cost_gate=gate,
        target=target or PostgresTarget(),
        auth_method="database_url:password",
        scope_origin=scope_origin,
        clock=connection.clock,
    )


# --- metadata (free) ---------------------------------------------------------------


def test_capabilities_shape_and_free(fake_pg_connection):
    adapter = make_adapter(fake_pg_connection)
    caps = adapter.capabilities()
    assert caps["connector"] == "postgres"
    assert caps["dialect"] == "postgres"
    assert caps["read_only"] is True
    assert caps["session_read_only"] is True  # the SET took effect on the fake
    assert caps["paradigm"] == "db_load"
    assert caps["auth_method"] == "database_url:password"
    assert caps["database"] == "dexdb"
    assert caps["server_version"] == "16.4"
    assert caps["schema_count"] == 1  # shop
    assert caps["budget"]["ceiling_seconds"] == 600.0
    # Capabilities is a free probe: no data statement ran.
    assert fake_pg_connection.data_statements == []


def test_session_is_read_only_before_any_statement(fake_pg_connection):
    adapter = make_adapter(fake_pg_connection)
    adapter.list_objects()
    first = fake_pg_connection.statements[0].sql.lower()
    assert "set default_transaction_read_only = on" in first


def test_list_objects_uses_free_catalog_metadata_only(fake_pg_connection):
    adapter = make_adapter(fake_pg_connection)
    objects = adapter.list_objects()
    assert [o.identifier for o in objects] == [
        "dexdb.shop.customers",
        "dexdb.shop.events",
    ]
    customers = next(o for o in objects if o.name == "customers")
    assert customers.row_count == 100
    assert customers.byte_size == 5_000_000_000
    assert customers.column_count == 4
    assert fake_pg_connection.data_statements == []


def test_unanalyzed_reltuples_reports_no_row_count(fake_pg_connection):
    adapter = make_adapter(fake_pg_connection)
    events_meta, _ = adapter.table_metadata("dexdb.shop.events")
    assert events_meta.row_count is None  # reltuples -1: never analyzed


def test_schema_allowlist_scopes_inventory(fake_pg_connection):
    fake_pg_connection.tables.append(
        FakePostgresTable(
            schema="other",
            name="noise",
            columns=[("id", "bigint", True)],
        )
    )
    adapter = make_adapter(fake_pg_connection, target=PostgresTarget(schemas=["shop"]))
    assert {o.schema for o in adapter.list_objects()} == {"shop"}


def test_views_carry_no_stored_size(fake_pg_connection):
    fake_pg_connection.tables.append(
        FakePostgresTable(
            schema="shop",
            name="v_totals",
            columns=[("total", "numeric", True)],
            kind="view",
            reltuples=-1.0,
            total_bytes=0,
        )
    )
    adapter = make_adapter(fake_pg_connection)
    meta, _ = adapter.table_metadata("dexdb.shop.v_totals")
    assert meta.object_type == "view"
    assert meta.row_count is None
    assert meta.byte_size is None


def test_unknown_object_names_the_fix(fake_pg_connection):
    adapter = make_adapter(fake_pg_connection)
    with pytest.raises(PostgresConnectionError, match=r"postgres\.schemas"):
        adapter.table_metadata("dexdb.shop.missing")


def test_get_adapter_constructs_postgres(fake_pg_connection):
    gate = CostGate(
        paradigm=Paradigm.DB_LOAD,
        ceiling=10.0,
        session_ceiling=None,
        session_spent=0.0,
        confirmed=True,
        connector="postgres",
    )
    adapter = get_adapter("postgres", connection=fake_pg_connection, cost_gate=gate)
    assert isinstance(adapter, PostgresAdapter)
    assert get_dialect("postgres") == "postgres"


@pytest.mark.parametrize(
    ("oid", "type_name", "groupable", "comparison_type"),
    [
        (17263, "citext", True, "text"),
        (17264, "app.uncomparable", False, None),
    ],
)
def test_describe_query_resolves_unknown_type_oids(
    fake_pg_connection, oid, type_name, groupable, comparison_type
):
    """Unknown PostgreSQL OIDs retain their comparable type metadata."""

    fake_pg_connection.type_metadata[oid] = (type_name, groupable, comparison_type)
    fake_pg_connection.row_resolver = lambda _sql: FakeResult(
        rows=[], columns=["value"], type_codes=[oid]
    )
    adapter = make_adapter(fake_pg_connection)

    (column,) = adapter.describe_query("SELECT 1 AS value")

    assert column.data_type == type_name
    assert column.groupable is groupable
    assert column.comparison_type == comparison_type
    catalog = [s.sql for s in fake_pg_connection.statements if "format_type" in s.sql]
    assert len(catalog) == 1
    assert "%s::oid" in catalog[0]


# --- estimation (free) --------------------------------------------------------------


def test_profile_estimate_scales_with_bytes_and_batches(fake_pg_connection):
    adapter = make_adapter(fake_pg_connection)
    total, per_table = adapter.profile_estimate(["dexdb.shop.customers"])
    expected = 5_000_000_000 / _SCAN_BYTES_PER_SECOND  # one batch (4 columns)
    assert per_table["dexdb.shop.customers"] == pytest.approx(expected)
    assert total == pytest.approx(expected)
    # Estimation is free: metadata only, no scan ran.
    assert fake_pg_connection.data_statements == []


def _wide_blob_table() -> FakePostgresTable:
    # 50 plain columns plus one bytea column: without exclusion this is 2
    # batches (51 columns), with exclusion (the default) it's 1 (50 columns).
    columns = [(f"c_{i}", "integer", True) for i in range(50)]
    columns.append(("payload", "bytea", True))
    return FakePostgresTable(
        schema="raw",
        name="sessions",
        columns=columns,
        reltuples=100.0,
        total_bytes=5_000_000_000,
    )


def test_profile_estimate_accepts_include_blobs_without_crashing(fake_pg_connection):
    # Regression test: explore/commands.py::_profile_estimate always calls
    # adapter.profile_estimate(identifiers, include_blobs=...), so every
    # adapter with a profile_estimate must accept that kwarg.
    adapter = make_adapter(fake_pg_connection)
    adapter.profile_estimate(["dexdb.shop.customers"], include_blobs=set())


def test_profile_estimate_excludes_blob_columns_from_batch_count(fake_pg_connection):
    fake_pg_connection.tables.append(_wide_blob_table())
    adapter = make_adapter(fake_pg_connection)
    total, per_table = adapter.profile_estimate(["dexdb.raw.sessions"])
    expected = 1 * (5_000_000_000 / _SCAN_BYTES_PER_SECOND)  # 1 batch, blob excluded
    assert per_table["dexdb.raw.sessions"] == pytest.approx(expected)
    assert total == pytest.approx(expected)


def test_profile_estimate_include_blobs_override_adds_a_batch(fake_pg_connection):
    fake_pg_connection.tables.append(_wide_blob_table())
    adapter = make_adapter(fake_pg_connection)
    total, _per_table = adapter.profile_estimate(
        ["dexdb.raw.sessions"], include_blobs={"dexdb.raw.sessions.payload"}
    )
    expected = 2 * (5_000_000_000 / _SCAN_BYTES_PER_SECOND)  # 2 batches, 51 columns
    assert total == pytest.approx(expected)


def test_query_estimate_uses_the_free_planner(fake_pg_connection):
    fake_pg_connection.plan_costs = lambda sql: 640_000.0  # planner cost units
    adapter = make_adapter(fake_pg_connection)
    estimate = adapter.query_estimate("SELECT count(*) FROM dexdb.shop.customers")
    # 640k planner pages * 8192 bytes over the scan rate.
    assert estimate == pytest.approx(640_000.0 * 8192 / _SCAN_BYTES_PER_SECOND)
    explains = [
        s.sql for s in fake_pg_connection.statements if s.sql.startswith("EXPLAIN")
    ]
    assert len(explains) == 1
    assert explains[0].startswith("EXPLAIN (FORMAT JSON) ")
    assert fake_pg_connection.data_statements == []


def test_query_estimate_falls_back_to_table_bytes(fake_pg_connection):
    def broken_plan(sql: str) -> float:
        raise RuntimeError("no plan for you")

    fake_pg_connection.plan_costs = broken_plan
    adapter = make_adapter(fake_pg_connection)
    estimate = adapter.query_estimate("SELECT count(*) FROM dexdb.shop.customers")
    assert estimate == pytest.approx(5_000_000_000 / _SCAN_BYTES_PER_SECOND)


def test_query_estimate_floors_small_statements(fake_pg_connection):
    fake_pg_connection.plan_costs = lambda sql: 1.0
    adapter = make_adapter(fake_pg_connection)
    assert (
        adapter.query_estimate("SELECT count(*) FROM dexdb.shop.customers")
        == _MIN_STATEMENT_SECONDS
    )


def test_query_estimate_refuses_non_select(fake_pg_connection):
    adapter = make_adapter(fake_pg_connection)
    with pytest.raises(Exception, match="read-only"):
        adapter.query_estimate("DELETE FROM dexdb.shop.customers")


def test_describe_estimate_names_seconds_and_heuristic(fake_pg_connection):
    adapter = make_adapter(fake_pg_connection)
    payload = adapter.describe_estimate(12.5, {"dexdb.shop.customers": 12.5})
    assert payload["estimated_seconds"] == 12.5
    assert payload["estimate_quality"] == "heuristic"
    assert "--confirm --budget" in payload["hint"]
    assert "statement_timeout" in payload["hint"]
    assert payload["per_table_seconds"] == {"dexdb.shop.customers": 12.5}
    # No currency translation exists for db load.
    assert "estimated_usd" not in payload
    assert adapter.spend_display() == {}


# --- the cost gate binds ------------------------------------------------------------


def test_unconfirmed_scan_never_executes(fake_pg_connection):
    adapter = make_adapter(fake_pg_connection, confirmed=False)
    _meta, columns = adapter.table_metadata("dexdb.shop.customers")
    with pytest.raises(ConfirmationRequiredError):
        adapter.column_aggregates("dexdb.shop.customers", columns)
    assert fake_pg_connection.data_statements == []


def test_over_ceiling_refuses_client_side(fake_pg_connection):
    adapter = make_adapter(fake_pg_connection, ceiling=1.0)
    _meta, columns = adapter.table_metadata("dexdb.shop.customers")
    with pytest.raises(OverCeilingError):
        adapter.column_aggregates("dexdb.shop.customers", columns)
    assert fake_pg_connection.data_statements == []


def test_every_billed_statement_is_server_capped(fake_pg_connection):
    fake_pg_connection.row_resolver = lambda sql: FakeResult(
        rows=[{"n_total": 100, "nn_0": 100, "nn_1": 90, "nn_2": 80, "nn_3": 70}],
        seconds=1.0,
    )
    adapter = make_adapter(fake_pg_connection, ceiling=600.0)
    _meta, columns = adapter.table_metadata("dexdb.shop.customers")
    adapter.column_aggregates("dexdb.shop.customers", columns)
    billed = fake_pg_connection.data_statements
    assert billed, "the aggregate batch must have run"
    for statement in billed:
        assert statement.session_timeout_ms is not None
        assert statement.session_timeout_ms <= 600_000


def test_server_timeout_translates_to_over_ceiling(fake_pg_connection):
    fake_pg_connection.row_resolver = lambda sql: FakeResult(rows=[], seconds=999.0)
    adapter = make_adapter(fake_pg_connection, ceiling=200.0)
    with pytest.raises(OverCeilingError, match="statement_timeout"):
        adapter.run_query(
            "SELECT count(*) FROM dexdb.shop.customers",
            max_rows=10,
            timeout_seconds=500.0,
        )
    # The killed statement still billed what ran (the timeout's worth).
    assert fake_pg_connection.clock.now == pytest.approx(200.0, abs=1.0)


def test_wall_clock_timeout_translates_to_timeout_error(fake_pg_connection):
    fake_pg_connection.row_resolver = lambda sql: FakeResult(rows=[], seconds=999.0)
    adapter = make_adapter(fake_pg_connection, ceiling=600.0)
    with pytest.raises(TimeoutError, match="narrow it"):
        adapter.run_query(
            "SELECT count(*) FROM dexdb.shop.customers",
            max_rows=10,
            timeout_seconds=30.0,
        )


def test_exhausted_budget_refuses_before_the_server(fake_pg_connection):
    fake_pg_connection.row_resolver = lambda sql: FakeResult(
        rows=[{"n_total": 1}], seconds=99.4
    )
    adapter = make_adapter(fake_pg_connection, ceiling=100.0)
    adapter.run_query(
        "SELECT count(*) FROM dexdb.shop.customers",
        max_rows=10,
        timeout_seconds=500.0,
    )
    # 99.4 of 100 seconds billed; under one second remains.
    with pytest.raises(OverCeilingError, match="under one database-second"):
        adapter.run_query("SELECT 1", max_rows=10, timeout_seconds=500.0)


def test_actual_seconds_land_in_the_ledger(fake_pg_connection):
    entries: list[dict] = []
    fake_pg_connection.row_resolver = lambda sql: FakeResult(
        rows=[{"n": 1}], seconds=2.5
    )
    adapter = make_adapter(fake_pg_connection, record=entries.append)
    adapter.run_query(
        "SELECT count(*) AS n FROM dexdb.shop.customers",
        max_rows=10,
        timeout_seconds=30.0,
    )
    assert len(entries) == 1
    entry = entries[0]
    assert entry["connector"] == "postgres"
    assert entry["billed_seconds"] == pytest.approx(2.5)
    assert "billed_bytes" not in entry
    assert entry["statement_sha256"]
    assert "SELECT" not in str(entry.values())


def test_session_ceiling_binds_across_commands(fake_pg_connection):
    adapter = make_adapter(
        fake_pg_connection,
        ceiling=None,
        session_ceiling=100.0,
        session_spent=99.5,
    )
    with pytest.raises(OverCeilingError):
        adapter.run_query(
            "SELECT count(*) FROM dexdb.shop.customers",
            max_rows=10,
            timeout_seconds=30.0,
        )


# --- profiling ----------------------------------------------------------------------


def _aggregate_rows(sql: str) -> FakeResult:
    # COUNT(*) plus one nn_<i> per column; values keyed by alias.
    aliases = [part.split(" AS ")[-1] for part in sql.split(",")]
    row = {}
    for alias in aliases:
        alias = alias.split(" FROM ")[0].strip()
        row[alias] = 100 if alias == "n_total" else 90
    return FakeResult(rows=[row], seconds=0.5)


def test_aggregates_one_cheap_pass_no_count_distinct(fake_pg_connection):
    fake_pg_connection.row_resolver = _aggregate_rows
    adapter = make_adapter(fake_pg_connection)
    _meta, columns = adapter.table_metadata("dexdb.shop.customers")
    aggregates = adapter.column_aggregates(
        "dexdb.shop.customers", columns, safe_min_max={"id"}
    )
    sql = fake_pg_connection.data_statements[0].sql
    assert "COUNT(*)" in sql
    assert "COUNT(DISTINCT" not in sql  # pg_stats carries distinct, not a scan
    by_name = {a.name: a for a in aggregates}
    # id: pg_stats n_distinct -1 scales by the exact row count from the batch.
    assert by_name["id"].distinct_count == 100
    assert by_name["id"].distinct_count_exact is False
    assert by_name["id"].is_unique is None  # estimates are never a proof
    # email: positive n_distinct used directly.
    assert by_name["email"].distinct_count == 90
    assert by_name["email"].null_fraction == pytest.approx(0.1)


def test_shape_stats_ride_the_scan_pass(fake_pg_connection):
    from exmergo_dex_core.guards.sql_guard import assert_select_only

    fake_pg_connection.row_resolver = lambda sql: FakeResult(
        rows=[
            {
                "n_total": 100,
                "nn_0": 100,
                "nn_1": 90,
                "nn_2": 80,
                "nn_3": 70,
                "su_1": 0.8,
                "sp_1": 0.1,
                "st_1": 2.5,
                "so_1": 0.25,
            }
        ],
        seconds=0.5,
    )
    adapter = make_adapter(fake_pg_connection)
    _meta, columns = adapter.table_metadata("dexdb.shop.customers")
    aggregates = adapter.column_aggregates(
        "dexdb.shop.customers", columns, shape_stats={"email"}
    )
    sql = fake_pg_connection.data_statements[0].sql
    assert '("email"::text COLLATE "C") ~ \'' in sql
    assert '"email" ~' not in sql
    for alias in ("su_1", "sp_1", "st_1", "so_1"):
        assert f" AS {alias}" in sql
    assert assert_select_only(sql, dialect="postgres") == sql
    by_name = {a.name: a for a in aggregates}
    assert by_name["email"].upper_vocab_fraction == pytest.approx(0.8)
    assert by_name["email"].person_shape_fraction == pytest.approx(0.1)
    assert by_name["email"].avg_token_count == pytest.approx(2.5)
    assert by_name["email"].org_suffix_fraction == pytest.approx(0.25)
    # id was not requested: its shape fields stay None.
    assert by_name["id"].upper_vocab_fraction is None
    assert by_name["id"].person_shape_fraction is None
    assert by_name["id"].avg_token_count is None


def _c(col: str) -> str:
    return f'("{col}"::text COLLATE "C")'


def test_shape_probes_read_c_collated_text(fake_pg_connection):
    """Every regex and substring search reads the column as C-collated text
    (#1096): Postgres refuses both under a nondeterministic collation, and the
    refusal fails the statement for the whole table. Counts, MIN/MAX and an
    integer column's numeric comparisons keep the column itself."""

    from exmergo_dex_core.adapters.base import ColumnMeta
    from exmergo_dex_core.guards.sql_guard import assert_select_only

    adapter = make_adapter(fake_pg_connection)
    columns = [
        ColumnMeta(name="code", data_type="text", nullable=True, ordinal=1),
        ColumnMeta(name="padded", data_type="character(6)", nullable=True, ordinal=2),
        ColumnMeta(name="n", data_type="bigint", nullable=True, ordinal=3),
    ]
    every = {"code", "padded", "n"}
    sql, _plan = adapter._build_aggregate_sql(
        "dexdb.shop.customers",
        columns,
        safe=every,
        shape={"code", "padded"},
        type_req=every,
        key_shape_req={"code", "padded"},
        temporal_req=set(),
    )
    assert assert_select_only(sql, dialect="postgres") == sql
    # Every regex operand is a column read as C text, whatever wraps it.
    regex_count = sql.count(" ~ '")
    assert regex_count, "the probes were requested, so a regex must render"
    collated = re.findall(r'\("(\w+)"::text COLLATE "C"\) ~ \'', sql)
    assert len(collated) == regex_count
    assert set(collated) == {"code", "padded"}
    for col in ("code", "padded"):
        assert f'"{col}" ~' not in sql
        assert f'REPLACE("{col}"' not in sql
        assert f'LENGTH("{col}")' not in sql
        assert f"REPLACE({_c(col)}, ' ', '')" in sql
        assert f"LENGTH({_c(col)})" in sql
        assert f'COUNT("{col}") AS' in sql
        assert f'MIN("{col}") AS' in sql
        assert f'MAX("{col}") AS' in sql
    # The integer branch compares numbers: no regex, no text cast.
    assert _c("n") not in sql
    assert 'MIN(CASE WHEN "n" BETWEEN' in sql


def test_degraded_types_get_non_null_counts_only(fake_pg_connection):
    fake_pg_connection.row_resolver = _aggregate_rows
    adapter = make_adapter(fake_pg_connection)
    _meta, columns = adapter.table_metadata("dexdb.shop.customers")
    aggregates = adapter.column_aggregates(
        "dexdb.shop.customers", columns, safe_min_max={"payload", "tags"}
    )
    sql = fake_pg_connection.data_statements[0].sql
    by_name = {a.name: a for a in aggregates}
    for degraded in ("payload", "tags"):  # jsonb and text[]
        assert by_name[degraded].distinct_count is None
        assert by_name[degraded].min_value is None
        assert f'MIN("{degraded}")' not in sql
        assert by_name[degraded].null_fraction is not None


def test_min_max_only_for_engine_cleared_columns(fake_pg_connection):
    fake_pg_connection.row_resolver = lambda sql: FakeResult(
        rows=[
            {
                "n_total": 100,
                "nn_0": 100,
                "mn_0": 1,
                "mx_0": 100,
                "nn_1": 90,
                "nn_2": 80,
                "nn_3": 70,
            }
        ],
        seconds=0.5,
    )
    adapter = make_adapter(fake_pg_connection)
    _meta, columns = adapter.table_metadata("dexdb.shop.customers")
    aggregates = adapter.column_aggregates(
        "dexdb.shop.customers", columns, safe_min_max={"id"}
    )
    sql = fake_pg_connection.data_statements[0].sql
    assert 'MIN("id")' in sql
    assert 'MIN("email")' not in sql
    by_name = {a.name: a for a in aggregates}
    assert by_name["id"].min_value == 1
    assert by_name["email"].min_value is None


def test_stats_reads_never_select_value_columns(fake_pg_connection):
    fake_pg_connection.row_resolver = _aggregate_rows
    adapter = make_adapter(fake_pg_connection)
    _meta, columns = adapter.table_metadata("dexdb.shop.customers")
    adapter.column_aggregates("dexdb.shop.customers", columns)
    stats_reads = [s.sql for s in fake_pg_connection.statements if "pg_stats" in s.sql]
    assert stats_reads, "profiling must consult pg_stats"
    for sql in stats_reads:
        assert "most_common_vals" not in sql
        assert "histogram_bounds" not in sql


def test_missing_stats_notes_analyze(fake_pg_connection):
    fake_pg_connection.row_resolver = lambda sql: FakeResult(
        rows=[{"n_total": 50, "nn_0": 50, "nn_1": 50}], seconds=0.5
    )
    adapter = make_adapter(fake_pg_connection, ceiling=2000.0)
    _meta, columns = adapter.table_metadata("dexdb.shop.events")
    aggregates = adapter.column_aggregates("dexdb.shop.events", columns)
    assert all(a.distinct_count is None for a in aggregates)
    assert any("ANALYZE" in note for note in adapter.table_notes("dexdb.shop.events"))


def _events_rows(sql):
    if "COUNT(DISTINCT" in sql:
        return FakeResult(rows=[{"n_total": 50, "d_0": 50}], seconds=0.5)
    return FakeResult(rows=[{"n_total": 50, "nn_0": 50, "nn_1": 50}], seconds=0.5)


def test_missing_stats_measured_note_replaces_analyze_note(fake_pg_connection):
    # Issue #896: once an exact scan measures the columns the catalog had
    # none for, the ANALYZE note must not still claim they are unavailable.
    fake_pg_connection.row_resolver = _events_rows
    adapter = make_adapter(fake_pg_connection, ceiling=5000.0)
    _meta, columns = adapter.table_metadata("dexdb.shop.events")
    adapter.column_aggregates("dexdb.shop.events", columns)
    assert adapter.exact_distinct_counts("dexdb.shop.events", ["id"]) == {"id": 50}
    notes = adapter.table_notes("dexdb.shop.events")
    assert not any("ANALYZE" in note for note in notes)
    assert any("id" in note and "measured with an exact scan" in note for note in notes)


def test_missing_stats_partial_measurement_keeps_analyze_note(fake_pg_connection):
    # Only the measured column leaves the unavailable note; the rest keep it.
    from fakes.postgres import FakePostgresConnection

    connection = FakePostgresConnection(
        tables=[
            FakePostgresTable(
                schema="shop",
                name="plain",
                columns=[("id", "bigint", True), ("code", "text", True)],
                reltuples=-1.0,
                total_bytes=1000,
            )
        ],
        database="dexdb",
    )

    def _plain_rows(sql):
        if "COUNT(DISTINCT" in sql:
            return FakeResult(rows=[{"n_total": 40, "d_0": 40}], seconds=0.5)
        return FakeResult(rows=[{"n_total": 40, "nn_0": 40, "nn_1": 40}], seconds=0.5)

    connection.row_resolver = _plain_rows
    adapter = make_adapter(connection, ceiling=5000.0)
    _meta, columns = adapter.table_metadata("dexdb.shop.plain")
    adapter.column_aggregates("dexdb.shop.plain", columns)
    assert adapter.exact_distinct_counts("dexdb.shop.plain", ["id"]) == {"id": 40}
    notes = adapter.table_notes("dexdb.shop.plain")
    assert any("1 column(s)" in note and "ANALYZE" in note for note in notes)
    assert any("id" in note and "measured with an exact scan" in note for note in notes)


def test_exact_distinct_counts_skips_degraded(fake_pg_connection):
    # `maintain verify` and `maintain drift` send key columns directly, and a
    # degraded column (jsonb here) among them must not fail the whole statement:
    # Postgres cannot COUNT(DISTINCT) every degraded type.
    fake_pg_connection.row_resolver = _events_rows
    adapter = make_adapter(fake_pg_connection, ceiling=5000.0)
    assert adapter.exact_distinct_counts("dexdb.shop.events", ["id", "payload"]) == {
        "id": 50
    }
    exact_statements = [
        s.sql for s in fake_pg_connection.data_statements if "COUNT(DISTINCT" in s.sql
    ]
    assert exact_statements
    assert all("payload" not in sql for sql in exact_statements)


def _unanalyzed_table(columns: list[tuple[str, str, bool]]) -> FakePostgresConnection:
    connection = FakePostgresConnection(
        tables=[
            FakePostgresTable(
                schema="shop",
                name="wide",
                columns=columns,
                reltuples=-1.0,
                total_bytes=1000,
            )
        ],
        database="dexdb",
    )

    def rows(sql: str) -> FakeResult:
        if "COUNT(DISTINCT" in sql:
            return FakeResult(rows=[{"n_total": 40, "d_0": 40}], seconds=0.5)
        aliases = re.findall(r" AS (\w+)", sql)
        return FakeResult(
            rows=[{a: None if a[:3] in ("mn_", "mx_") else 40 for a in aliases}],
            seconds=0.5,
        )

    connection.row_resolver = rows
    return connection


def test_profile_measures_a_catalog_blind_column():
    connection = _unanalyzed_table([("id", "bigint", False)])
    adapter = make_adapter(connection, ceiling=5000.0)
    column = profile(adapter, ["dexdb.shop.wide"])[0].columns[0]
    assert column.distinct_count == 40
    assert column.distinct_count_exact is True


def test_profile_does_not_measure_an_empty_block_sample(fake_pg_connection):
    """No rows means no count for any column, whatever the catalog holds, and
    that is no reason to scan the whole table (#1050)."""

    def empty_sample(sql: str) -> FakeResult:
        aliases = re.findall(r" AS (\w+)", sql)
        return FakeResult(rows=[dict.fromkeys(aliases, 0)], seconds=0.5)

    fake_pg_connection.row_resolver = empty_sample
    adapter = make_adapter(
        fake_pg_connection,
        ceiling=5000.0,
        target=PostgresTarget(max_full_profile_bytes=1),
    )
    dataset = profile(adapter, ["dexdb.shop.customers"])[0]
    assert dataset.columns[0].distinct_count is None
    assert not [
        s.sql for s in fake_pg_connection.data_statements if "COUNT(DISTINCT" in s.sql
    ]


def test_degraded_columns_take_no_slot_from_a_catalog_blind_one():
    """Degraded columns report no count either; sent to the exact pass they would
    fill its slots and be dropped there, leaving this column unmeasured (#1050)."""

    connection = _unanalyzed_table(
        [(f"j{i}", "jsonb", False) for i in range(8)] + [("code", "text", False)]
    )
    adapter = make_adapter(connection, ceiling=5000.0)
    columns = {c.name: c for c in profile(adapter, ["dexdb.shop.wide"])[0].columns}
    assert columns["code"].distinct_count == 40
    assert columns["code"].distinct_count_exact is True
    assert columns["j0"].distinct_count is None


def test_exact_count_from_scan_supersedes_reltuples(fake_pg_connection):
    fake_pg_connection.row_resolver = lambda sql: FakeResult(
        rows=[{"n_total": 137, "nn_0": 137, "nn_1": 137, "nn_2": 1, "nn_3": 1}],
        seconds=0.5,
    )
    adapter = make_adapter(fake_pg_connection)
    meta, columns = adapter.table_metadata("dexdb.shop.customers")
    assert meta.row_count == 100  # the planner estimate
    adapter.column_aggregates("dexdb.shop.customers", columns)
    meta, _ = adapter.table_metadata("dexdb.shop.customers")
    assert meta.row_count == 137  # the exact count the scan paid for


def test_sampling_above_threshold_notes_and_voids_uniqueness(fake_pg_connection):
    fake_pg_connection.row_resolver = _aggregate_rows
    adapter = make_adapter(
        fake_pg_connection,
        target=PostgresTarget(max_full_profile_bytes=1_000_000),
    )
    _meta, columns = adapter.table_metadata("dexdb.shop.customers")
    adapter.column_aggregates("dexdb.shop.customers", columns)
    sql = fake_pg_connection.data_statements[0].sql
    assert "TABLESAMPLE SYSTEM" in sql
    notes = adapter.table_notes("dexdb.shop.customers")
    assert any("block sample" in note for note in notes)
    # A sampled COUNT(*) must not be cached as the exact row count.
    meta, _ = adapter.table_metadata("dexdb.shop.customers")
    assert meta.row_count == 100


def test_exact_distinct_counts_ride_with_count_star(fake_pg_connection):
    fake_pg_connection.row_resolver = lambda sql: FakeResult(
        rows=[{"n_total": 120, "d_0": 120}], seconds=0.5
    )
    adapter = make_adapter(fake_pg_connection)
    counts = adapter.exact_distinct_counts("dexdb.shop.customers", ["id"])
    assert counts == {"id": 120}
    sql = fake_pg_connection.data_statements[0].sql
    assert 'COUNT(DISTINCT "id")' in sql
    assert "COUNT(*)" in sql
    meta, _ = adapter.table_metadata("dexdb.shop.customers")
    assert meta.row_count == 120


def test_escalation_skipped_when_budget_cannot_cover(fake_pg_connection):
    adapter = make_adapter(fake_pg_connection, ceiling=1.0)
    counts = adapter.exact_distinct_counts("dexdb.shop.customers", ["id"])
    assert counts == {}
    assert fake_pg_connection.data_statements == []
    notes = adapter.table_notes("dexdb.shop.customers")
    assert any("escalation skipped" in note for note in notes)


def test_distinct_combination_counts_batch_into_one_guarded_statement(
    fake_pg_connection,
):
    from exmergo_dex_core.guards.sql_guard import assert_select_only

    fake_pg_connection.row_resolver = lambda sql: FakeResult(
        rows=[{"n_total": 137, "d_0": 97, "d_1": 100}], seconds=0.5
    )
    adapter = make_adapter(fake_pg_connection)
    counts = adapter.distinct_combination_counts(
        "dexdb.shop.customers", [["id", "email"], ["email", "id"]]
    )
    assert counts == {("id", "email"): 97, ("email", "id"): 100}
    # The combination statement rides COUNT(*) along (#849), so the scan
    # supplies the exact total the same way the aggregate scan does.
    meta, _ = adapter.table_metadata("dexdb.shop.customers")
    assert meta.row_count == 137
    stmts = fake_pg_connection.data_statements
    assert len(stmts) == 1
    sql = stmts[0].sql
    assert "SELECT DISTINCT" in sql
    # Postgres refuses an unaliased derived table; the portable shape carries
    # the alias everywhere.
    assert ") AS q_0" in sql
    assert assert_select_only(sql, dialect="postgres") == sql
    assert adapter.distinct_combination_counts("dexdb.shop.customers", []) == {}


def test_value_domain_counts_batch_into_one_guarded_statement(fake_pg_connection):
    from exmergo_dex_core.guards.sql_guard import assert_select_only

    fake_pg_connection.row_resolver = lambda sql: FakeResult(
        rows=[
            {
                "d_0": [{"v": "prod", "c": 60}, {"v": "dev", "c": 40}],
                "n_0": 2,
                "d_1": [{"v": "x", "c": 100}],
                "n_1": 1,
            }
        ],
        seconds=0.5,
    )
    adapter = make_adapter(fake_pg_connection)
    result = adapter.value_domain_counts(
        "dexdb.shop.customers", ["env_tier", "flag"], limit=25
    )
    assert result["env_tier"].values == [("prod", 60), ("dev", 40)]
    assert result["env_tier"].total_distinct == 2
    assert result["flag"].values == [("x", 100)]
    stmts = fake_pg_connection.data_statements
    assert len(stmts) == 1
    sql = stmts[0].sql
    assert "json_agg" in sql
    assert assert_select_only(sql, dialect="postgres") == sql
    assert adapter.value_domain_counts("dexdb.shop.customers", [], limit=25) == {}


def test_value_domain_counts_skipped_when_budget_cannot_cover(fake_pg_connection):
    adapter = make_adapter(fake_pg_connection, ceiling=1.0)
    result = adapter.value_domain_counts("dexdb.shop.customers", ["env_tier"], limit=25)
    assert result == {}
    assert fake_pg_connection.data_statements == []
    notes = adapter.table_notes("dexdb.shop.customers")
    assert any("value-domain probe skipped" in note for note in notes)


def test_composite_probe_skipped_when_budget_cannot_cover(fake_pg_connection):
    adapter = make_adapter(fake_pg_connection, ceiling=1.0)
    result = adapter.distinct_combination_counts(
        "dexdb.shop.customers", [["id", "email"]]
    )
    assert result == {}
    assert fake_pg_connection.data_statements == []
    assert any(
        "composite-key probe skipped" in note
        for note in adapter.table_notes("dexdb.shop.customers")
    )


# --- run_query ----------------------------------------------------------------------


def test_run_query_truncates_and_reports(fake_pg_connection):
    fake_pg_connection.row_resolver = lambda sql: FakeResult(
        rows=[{"n": i} for i in range(5)], seconds=0.1
    )
    adapter = make_adapter(fake_pg_connection)
    result = adapter.run_query(
        "SELECT id AS n FROM dexdb.shop.customers",
        max_rows=3,
        timeout_seconds=30.0,
    )
    assert result.columns == ["n"]
    assert len(result.cells) == 3
    assert result.truncated is True


def test_run_query_rejects_writes(fake_pg_connection):
    adapter = make_adapter(fake_pg_connection)
    with pytest.raises(Exception, match="read-only"):
        adapter.run_query(
            "UPDATE dexdb.shop.customers SET email = 'x'",
            max_rows=10,
            timeout_seconds=30.0,
        )
    assert fake_pg_connection.data_statements == []


# --- credential discovery -----------------------------------------------------------


def test_discovery_prefers_config_service(tmp_path: Path):
    service_file = tmp_path / "pg_service.conf"
    service_file.write_text(
        "[analytics]\nhost=db.example.com\nport=5432\ndbname=shop\nuser=dex\n",
        encoding="utf-8",
    )
    params, method = resolve_postgres_connection(
        PostgresTarget(service="analytics"),
        {"PGSERVICEFILE": str(service_file), "DATABASE_URL": "postgres://x:y@h/d"},
        tmp_path,
    )
    assert params == {"service": "analytics"}
    assert method == "config_service:external"


def test_discovery_missing_service_names_the_fix(tmp_path: Path):
    with pytest.raises(CredentialDiscoveryError, match=r"pg_service\.conf"):
        resolve_postgres_connection(
            PostgresTarget(service="missing"),
            {"PGSERVICEFILE": str(tmp_path / "none.conf")},
            tmp_path,
        )


def test_discovery_database_url_classifies_password(tmp_path: Path):
    params, method = resolve_postgres_connection(
        PostgresTarget(),
        {"DATABASE_URL": "postgresql://dex:secret@localhost:5433/shop"},
        tmp_path,
    )
    assert params == {"conninfo": "postgresql://dex:secret@localhost:5433/shop"}
    assert method == "database_url:password"


def test_discovery_database_url_without_password_is_external(tmp_path: Path):
    _params, method = resolve_postgres_connection(
        PostgresTarget(),
        {"DATABASE_URL": "postgresql://dex@localhost/shop"},
        tmp_path,
    )
    assert method == "database_url:external"


def test_discovery_pg_env_lets_libpq_resolve(tmp_path: Path):
    params, method = resolve_postgres_connection(
        PostgresTarget(),
        {"PGHOST": "localhost", "PGDATABASE": "shop", "PGPASSWORD": "secret"},
        tmp_path,
    )
    assert params == {}  # libpq reads PG* natively
    assert method == "environment:password"


def test_discovery_pgservice_env(tmp_path: Path):
    _params, method = resolve_postgres_connection(
        PostgresTarget(), {"PGSERVICE": "analytics"}, tmp_path
    )
    assert method == "environment:service_file"


def test_discovery_config_target(tmp_path: Path):
    params, method = resolve_postgres_connection(
        PostgresTarget(host="db.internal", port=5433, dbname="shop", user="dex"),
        {},
        tmp_path,
    )
    assert params == {
        "host": "db.internal",
        "port": 5433,
        "dbname": "shop",
        "user": "dex",
    }
    assert method == "config_target:external"


def test_discovery_dbt_profile_fallback(tmp_path: Path):
    project = tmp_path / "analytics"
    project.mkdir()
    (project / "dbt_project.yml").write_text(
        "name: analytics\nversion: '1.0.0'\nprofile: analytics\n", encoding="utf-8"
    )
    (project / "profiles.yml").write_text(
        "analytics:\n"
        "  target: dev\n"
        "  outputs:\n"
        "    dev:\n"
        "      type: postgres\n"
        "      host: db.example.com\n"
        "      port: 5432\n"
        "      user: dbt\n"
        "      password: hunter2\n"
        "      dbname: shop\n",
        encoding="utf-8",
    )
    params, method = resolve_postgres_connection(PostgresTarget(), {}, tmp_path)
    assert params["host"] == "db.example.com"
    assert params["dbname"] == "shop"
    assert method == "dbt_profile:password"


def test_discovery_failure_names_every_fix(tmp_path: Path):
    with pytest.raises(CredentialDiscoveryError) as excinfo:
        resolve_postgres_connection(PostgresTarget(), {}, tmp_path)
    message = str(excinfo.value)
    for fix in ("DATABASE_URL", "pg_service.conf", "profiles.yml", "postgres.host"):
        assert fix in message


def test_discovery_never_surfaces_a_password(tmp_path: Path):
    _params, method = resolve_postgres_connection(
        PostgresTarget(),
        {"DATABASE_URL": "postgresql://dex:supersecret@localhost/shop"},
        tmp_path,
    )
    assert "supersecret" not in method


# --- scope resolution: an entry that names nothing is refused, not dropped ------------


def test_nonexistent_schema_scope_is_refused_and_names_what_exists(fake_pg_connection):
    """Postgres was the worst of the connectors here: the allowlist was echoed
    back without ever asking the server, and the inventory filter then dropped
    the unmatched entry, so a typo simply returned nothing."""

    adapter = make_adapter(
        fake_pg_connection, target=PostgresTarget(schemas=["no_such_schema"])
    )
    with pytest.raises(PostgresConnectionError) as exc:
        adapter.list_objects()
    message = str(exc.value)
    assert "no_such_schema" in message
    assert "shop" in message  # the schemas that do exist
    assert "[from postgres.schemas in .dex/config.yml]" in message
    assert fake_pg_connection.data_statements == []


def test_scope_refusal_blames_the_flag_it_came_from(fake_pg_connection):
    adapter = make_adapter(
        fake_pg_connection,
        target=PostgresTarget(schemas=["nope"]),
        scope_origin="--scope",
    )
    with pytest.raises(PostgresConnectionError, match=r"\[from --scope\]"):
        adapter.list_objects()


def test_a_qualified_scope_is_refused_as_postgres_vocabulary(fake_pg_connection):
    """dbt refuses cross-database references outright, so a Postgres scope is
    always a bare schema in the connected database."""

    adapter = make_adapter(
        fake_pg_connection, target=PostgresTarget(schemas=["dexdb.shop"])
    )
    with pytest.raises(PostgresConnectionError, match="never a database or a table"):
        adapter.list_objects()


def test_a_valid_scope_still_bounds_the_inventory(fake_pg_connection):
    adapter = make_adapter(fake_pg_connection, target=PostgresTarget(schemas=["shop"]))
    assert {o.schema for o in adapter.list_objects()} == {"shop"}
    assert fake_pg_connection.data_statements == []


# --- the dev-target preflight (free): the privilege, not the object -------------------


def _with_role(role):
    from fakes.postgres import FakePostgresConnection, FakePostgresTable

    return FakePostgresConnection(
        tables=[
            FakePostgresTable(
                schema="shop", name="customers", columns=[("id", "bigint", False)]
            )
        ],
        roles=[role],
        empty_schemas=["dbt_dev"],
    )


def test_a_writable_dev_schema_is_fine(fake_pg_connection):
    from fakes.postgres import FakeRole

    connection = _with_role(
        FakeRole(name="dbt_dev", schema_privileges={"dbt_dev": {"USAGE", "CREATE"}})
    )
    adapter = make_adapter(connection)
    assert adapter.missing_dev_namespaces("dbt_dev", role="dbt_dev") == []
    assert connection.data_statements == []


def test_a_dev_schema_the_role_cannot_write_is_reported(fake_pg_connection):
    from fakes.postgres import FakeRole

    connection = _with_role(
        FakeRole(name="dbt_dev", schema_privileges={"dbt_dev": {"USAGE"}})
    )
    adapter = make_adapter(connection)
    assert adapter.missing_dev_namespaces("dbt_dev", role="dbt_dev") == [
        'CREATE on dev_schema "dbt_dev"'
    ]


def test_an_absent_dev_schema_is_fine_when_the_role_may_create_it(fake_pg_connection):
    """dbt creates the schema itself, so absence alone is not the failure."""

    from fakes.postgres import FakeRole

    connection = _with_role(FakeRole(name="dbt_dev", may_create_in_database=True))
    adapter = make_adapter(connection)
    assert adapter.missing_dev_namespaces("not_there", role="dbt_dev") == []


def test_an_absent_dev_schema_the_role_cannot_create_is_reported(fake_pg_connection):
    from fakes.postgres import FakeRole

    connection = _with_role(FakeRole(name="dbt_dev", may_create_in_database=False))
    adapter = make_adapter(connection)
    assert adapter.missing_dev_namespaces("not_there", role="dbt_dev") == [
        'dev_schema "not_there"'
    ]


def test_the_privilege_is_asked_of_the_profile_role_not_the_connected_user(
    fake_pg_connection,
):
    """The whole reason the role is passed in: dex may read the warehouse as a
    read-only role while dbt builds as another, so asking about the connected
    user would refuse a build dbt could have run."""

    from fakes.postgres import FakeRole

    connection = _with_role(
        FakeRole(name="dbt_dev", schema_privileges={"dbt_dev": {"USAGE", "CREATE"}})
    )
    adapter = make_adapter(connection)
    # The writing role may build; the read-only role dex connects as may not, and
    # that is not a reason to refuse.
    assert adapter.missing_dev_namespaces("dbt_dev", role="dbt_dev") == []
    with pytest.raises(PostgresConnectionError, match="dex_ro"):
        adapter.missing_dev_namespaces("dbt_dev", role="dex_ro")


def test_a_profile_role_the_database_does_not_know_is_refused(fake_pg_connection):
    from fakes.postgres import FakeRole

    connection = _with_role(FakeRole(name="dbt_dev"))
    adapter = make_adapter(connection)
    with pytest.raises(PostgresConnectionError) as exc:
        adapter.missing_dev_namespaces("dbt_dev", role="ghost")
    assert "ghost" in str(exc.value)


def test_list_namespace_objects_lists_only_the_asked_schema(fake_pg_connection):
    adapter = make_adapter(fake_pg_connection)
    assert adapter.list_namespace_objects("shop") == ["customers", "events"]
    assert adapter.list_namespace_objects("not_there") == []
    assert fake_pg_connection.data_statements == []


# --- a warehouse that changes mid-command, and the dev target ----------------------


def _identifiers(adapter) -> list[str]:
    return [o.identifier for o in adapter.list_objects()]


def _dev_table(schema: str = "dbt_dev", reltuples: float = 4.0) -> FakePostgresTable:
    return FakePostgresTable(
        schema=schema,
        name="dim_customers",
        columns=[("id", "bigint", False)],
        reltuples=reltuples,
        total_bytes=8_192,
    )


def test_forgetting_metadata_lists_what_was_written_since(fake_pg_connection):
    adapter = make_adapter(fake_pg_connection, target=PostgresTarget(schemas=["shop"]))
    before = _identifiers(adapter)
    fake_pg_connection.tables.append(_dev_table(schema="shop"))
    assert _identifiers(adapter) == before, "cached"

    adapter.forget_metadata()
    assert "dexdb.shop.dim_customers" in _identifiers(adapter)


def test_a_dev_target_that_does_not_exist_yet_reads_as_empty(fake_pg_connection):
    """dbt creates the dev schema on a first build; until then there is nothing
    to read and nothing wrong, and the committed scope reads as before."""

    adapter = make_adapter(fake_pg_connection, target=PostgresTarget(schemas=["shop"]))
    adapter.read_dev_target("dbt_dev")
    before = _identifiers(adapter)
    assert before == ["dexdb.shop.customers", "dexdb.shop.events"]

    fake_pg_connection.tables.append(_dev_table())
    adapter.forget_metadata()
    assert _identifiers(adapter) == ["dexdb.dbt_dev.dim_customers", *before]


def test_a_committed_entry_that_names_nothing_is_still_refused(fake_pg_connection):
    adapter = make_adapter(fake_pg_connection, target=PostgresTarget(schemas=["gone"]))
    adapter.read_dev_target("dbt_dev")
    with pytest.raises(PostgresConnectionError, match=r"postgres\.schemas"):
        adapter.list_objects()


def _capped_gate(cap: float, *, ceiling: float = 600.0, session_ceiling=None):
    """The gate a capped process builds for Postgres (#787): committed limits
    from the file, the host's cap folded in where every gate is built."""

    from exmergo_dex_core.config import Budget, DexConfig
    from exmergo_dex_core.connect import new_cost_gate
    from exmergo_dex_core.session_cap import SessionCeilingCap
    from exmergo_dex_core.storage import MemoryStore

    config = DexConfig(
        connector="postgres",
        budget=Budget(ceiling=ceiling, session_ceiling=session_ceiling),
    ).with_session_ceiling_cap(SessionCeilingCap(cap, "environment"))
    return new_cost_gate(
        "postgres", config, MemoryStore(), confirmed=True, command="explore query"
    )


def test_a_host_cap_binds_over_a_higher_committed_session_ceiling(fake_pg_connection):
    adapter = make_adapter(fake_pg_connection)
    adapter.cost_gate = _capped_gate(0.5, session_ceiling=1_000_000.0)
    with pytest.raises(OverCeilingError, match=r"DEX_SESSION_CEILING_CAP=0\.5"):
        adapter.run_query(
            "SELECT count(*) FROM dexdb.shop.customers",
            max_rows=10,
            timeout_seconds=30.0,
        )
    assert fake_pg_connection.data_statements == []


def test_a_host_cap_inside_the_estimate_lets_the_statement_run_capped(
    fake_pg_connection,
):
    adapter = make_adapter(fake_pg_connection)
    adapter.cost_gate = _capped_gate(120.0)
    adapter.run_query(
        "SELECT count(*) FROM dexdb.shop.customers",
        max_rows=10,
        timeout_seconds=30.0,
    )
    (statement,) = fake_pg_connection.data_statements
    # The server-side statement timeout derives from the capped remainder, never
    # from the higher per-command ceiling.
    assert statement.session_timeout_ms is not None
    assert statement.session_timeout_ms <= 120_000


def test_a_utc_session_is_pinned_only_when_asked(fake_pg_connection):
    """Cube's rendered SQL reads a zone-less timestamp through the session time
    zone its own driver sets to UTC, so the governed Cube path asks for one."""

    fake_pg_connection.row_resolver = lambda sql: FakeResult(rows=[{"n": 1}])
    adapter = make_adapter(fake_pg_connection)
    adapter.run_query("SELECT 1 AS n", max_rows=10, timeout_seconds=30.0)
    assert "timezone" not in fake_pg_connection.session_parameters

    adapter.pin_utc_session()
    adapter.run_query("SELECT 1 AS n", max_rows=10, timeout_seconds=30.0)
    assert fake_pg_connection.session_parameters["timezone"] == "UTC"


def test_postgres_in_scope_respects_schemas_and_database(fake_pg_connection):
    """#984: a postgres namespace is in scope if its database matches and
    its schema lies in the configured scope (or all schemas if unrestricted)."""

    adapter = make_adapter(fake_pg_connection)
    assert adapter.in_scope("dexdb.shop") is True
    assert adapter.in_scope("dexdb.legacy") is True
    assert adapter.in_scope("other_db.shop") is False

    scoped = make_adapter(fake_pg_connection, target=PostgresTarget(schemas=["shop"]))
    assert scoped.in_scope("dexdb.shop") is True
    assert scoped.in_scope("dexdb.legacy") is False


def test_postgres_in_scope_with_a_dot_in_the_database_name():
    """#2229: a quoted database name can hold a dot (``"shop.v2"``), so the
    whole current database name is matched, not just up to the first dot."""

    connection = FakePostgresConnection(
        database="shop.v2", empty_schemas=["raw", "shop"]
    )
    adapter = make_adapter(connection)
    assert adapter.in_scope("shop.v2.raw") is True
    assert adapter.in_scope("shop.raw") is False
    assert adapter.in_scope("shop.v3.raw") is False
    assert adapter.in_scope("shop.v22.raw") is False

    scoped = make_adapter(connection, target=PostgresTarget(schemas=["shop"]))
    assert scoped.in_scope("shop.v2.raw") is False
    assert scoped.in_scope("shop.v2.shop") is True


def test_postgres_listing_covered_is_the_read_scope_exactly(fake_pg_connection):
    """#1661: coverage names what the listing enumerated, in warehouse
    spelling — a case-only difference is not coverage, and neither is a
    schema outside the committed scope."""

    # The fixture's database carries the "shop" schema only, so a "legacy"
    # schema has to exist before the listing can have enumerated it: coverage
    # follows the schema list the inventory read, not the scope it was
    # allowed to read.
    fake_pg_connection.empty_schemas.add("legacy")

    adapter = make_adapter(fake_pg_connection)
    assert adapter.listing_covered("dexdb.shop") is True
    assert adapter.listing_covered("dexdb.legacy") is True
    assert adapter.listing_covered("other_db.shop") is False

    scoped = make_adapter(fake_pg_connection, target=PostgresTarget(schemas=["shop"]))
    assert scoped.listing_covered("dexdb.shop") is True
    assert scoped.listing_covered("dexdb.legacy") is False
    assert scoped.listing_covered("dexdb.Shop") is False


def test_a_boolean_column_gets_no_min_or_max(fake_pg_connection):
    """Postgres has no MIN(boolean), so asking for one refused the whole profile
    of Elementary's dbt_invocations (its full_refresh column, #1470)."""

    from exmergo_dex_core.adapters.base import ColumnMeta

    fake_pg_connection.row_resolver = lambda sql: FakeResult(
        rows=[{"n_total": 2, "nn_0": 2, "nn_1": 2, "mn_1": 1, "mx_1": 2}],
        seconds=0.1,
    )
    adapter = make_adapter(fake_pg_connection)
    columns = [
        ColumnMeta("full_refresh", "boolean", True, 0),
        ColumnMeta("threads", "integer", True, 1),
    ]
    aggregates = adapter.column_aggregates(
        "dexdb.shop.customers", columns, safe_min_max={"full_refresh", "threads"}
    )
    sql = fake_pg_connection.data_statements[0].sql
    assert 'MIN("full_refresh")' not in sql
    assert 'MAX("full_refresh")' not in sql
    assert 'MIN("threads")' in sql
    by_name = {a.name: a for a in aggregates}
    assert by_name["full_refresh"].min_value is None
    assert by_name["full_refresh"].null_fraction == 0.0


def test_postgres_listing_covered_with_a_dot_in_the_database_name():
    """#2229: a quoted database name can hold a dot (``"shop.v2"``), so the
    whole current database name is the prefix and the schema is what follows
    it. Splitting at the first dot instead read ``shop.v2.public`` as the
    database ``shop`` and the schema ``v2.public``, so no schema counted as
    covered and a dropped table stayed pinned."""

    connection = FakePostgresConnection(
        database="shop.v2", empty_schemas=["raw", "shop"]
    )
    adapter = make_adapter(connection)
    assert adapter.listing_covered("shop.v2.shop") is True
    assert adapter.listing_covered("shop.v2.raw") is True
    assert adapter.listing_covered("shop.shop") is False
    assert adapter.listing_covered("shop.v3.shop") is False

    scoped = make_adapter(connection, target=PostgresTarget(schemas=["shop"]))
    assert scoped.listing_covered("shop.v2.shop") is True
    assert scoped.listing_covered("shop.v2.raw") is False
