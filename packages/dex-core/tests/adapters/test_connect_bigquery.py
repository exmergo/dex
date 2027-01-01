"""The BigQuery adapter against the stateful fake client: metadata is free,
every billed statement is dry-run first, and the budget binds at both the
client and the (simulated) server."""

from __future__ import annotations

import dataclasses
import hashlib
import re
from pathlib import Path

import pytest

pytest.importorskip("google.cloud.bigquery")

from google.auth.exceptions import RefreshError
from google.cloud import bigquery

from exmergo_dex_core.adapters import get_adapter, get_dialect
from exmergo_dex_core.adapters.bigquery import BigQueryAdapter, BigQueryConnectionError
from exmergo_dex_core.config import BigQueryTarget
from exmergo_dex_core.envelope import Paradigm, Reason, reason_for
from exmergo_dex_core.errors import PrerequisiteError
from exmergo_dex_core.explore.profile import profile
from exmergo_dex_core.guards.cost_guard import (
    ConfirmationRequiredError,
    CostGate,
    OverCeilingError,
)
from exmergo_dex_core.storage import FilesystemStore

MB = 1024 * 1024


def make_adapter(
    client,
    *,
    ceiling: float | None = 500 * MB,
    confirmed: bool = True,
    session_ceiling: float | None = None,
    session_spent: float = 0.0,
    record=None,
    target: BigQueryTarget | None = None,
    scope_origin: str | None = None,
) -> BigQueryAdapter:
    gate = CostGate(
        paradigm=Paradigm.BYTES_SCANNED,
        ceiling=ceiling,
        session_ceiling=session_ceiling,
        session_spent=session_spent,
        confirmed=confirmed,
        connector="bigquery",
        command="explore profile",
        record=record,
    )
    return BigQueryAdapter(
        project="test-proj",
        cost_gate=gate,
        target=target or BigQueryTarget(),
        client=client,
        principal_type="user",
        scope_origin=scope_origin,
    )


# --- metadata (free) -------------------------------------------------------------


def test_capabilities_shape(fake_bq_client):
    adapter = make_adapter(fake_bq_client)
    caps = adapter.capabilities()
    assert caps["connector"] == "bigquery"
    assert caps["dialect"] == "bigquery"
    assert caps["read_only"] is True
    assert caps["paradigm"] == "bytes_scanned"
    assert caps["project"] == "test-proj"
    assert caps["principal_type"] == "user"
    assert caps["dataset_count"] == 2  # shop + logs
    # Capabilities is a free probe: no queries were issued to compute it.
    assert fake_bq_client.query_calls == []


def test_expired_credentials_are_a_prerequisite(fake_bq_client, monkeypatch):
    message = (
        "Reauthentication is needed. Please run `gcloud auth "
        "application-default login` to reauthenticate."
    )

    def expired(*_args, **_kwargs):
        yield from ()
        raise RefreshError(message)

    monkeypatch.setattr(fake_bq_client, "list_datasets", expired)
    with pytest.raises(PrerequisiteError) as exc_info:
        make_adapter(fake_bq_client).capabilities()
    assert reason_for(exc_info.value) is Reason.PREREQUISITE
    assert str(exc_info.value) == message


def test_list_objects_uses_free_api_metadata_only(fake_bq_client):
    adapter = make_adapter(fake_bq_client)
    objects = adapter.list_objects()
    assert [o.identifier for o in objects] == [
        "test-proj.logs.requests",
        "test-proj.shop.customers",
        "test-proj.shop.events",
    ]
    customers = next(o for o in objects if o.name == "customers")
    assert customers.row_count == 100
    assert customers.byte_size == 5_000
    assert customers.column_count == 2
    assert fake_bq_client.query_calls == []


def test_dataset_allowlist_filters_inventory(fake_bq_client):
    adapter = make_adapter(fake_bq_client, target=BigQueryTarget(datasets=["shop"]))
    assert {o.schema for o in adapter.list_objects()} == {"shop"}
    assert adapter.capabilities()["dataset_count"] == 1


def test_table_metadata_normalizes_nested_schema(fake_bq_client):
    adapter = make_adapter(fake_bq_client)
    meta, columns = adapter.table_metadata("test-proj.shop.events")
    assert meta.identifier == "test-proj.shop.events"
    by_name = {c.name: c for c in columns}
    assert by_name["payload"].data_type == "STRUCT"
    assert by_name["labels"].data_type == "ARRAY<STRING>"
    assert by_name["id"].nullable is True
    id_col = next(
        c
        for c in adapter.table_metadata("test-proj.shop.customers")[1]
        if c.name == "id"
    )
    assert id_col.nullable is False  # REQUIRED mode


def test_views_report_no_stored_row_count(fake_bq_client):
    from fakes.bigquery import FakeTable
    from google.cloud import bigquery

    view = FakeTable(
        project="test-proj",
        dataset_id="shop",
        table_id="recent_customers",
        schema=[bigquery.SchemaField("id", "INTEGER")],
        num_rows=0,
        num_bytes=0,
        table_type="VIEW",
    )
    fake_bq_client.tables[view.identifier] = view
    adapter = make_adapter(fake_bq_client)
    meta = next(o for o in adapter.list_objects() if o.name == "recent_customers")
    assert meta.object_type == "view"
    assert meta.row_count is None


@pytest.mark.parametrize(
    ("table_type", "counted"),
    [
        # BigQuery maintains counts for a base table and for nothing else. An
        # absent table_type is the client not having been told yet, which is a
        # base table; a kind nobody anticipated is unknown, which is the only
        # direction that cannot fabricate a number.
        ("TABLE", True),
        (None, True),
        ("EXTERNAL", False),
        ("SNAPSHOT", False),
    ],
)
def test_only_a_base_table_reports_a_stored_row_count(
    fake_bq_client, table_type, counted
):
    """Issue #375: an external table's `num_rows` is a real zero, not an absent
    value, so storing it is a claim the table is empty. Verified live against
    BigQuery: an external table over GCS parquet holding rows reports
    `num_rows == 0` and `num_bytes == 0`, exactly as a genuinely empty table
    does, while its profiling aggregate returns correct column statistics."""

    from fakes.bigquery import FakeTable
    from google.cloud import bigquery

    table = FakeTable(
        project="test-proj",
        dataset_id="shop",
        table_id="lakehouse_orders",
        schema=[bigquery.SchemaField("id", "INTEGER")],
        num_rows=0,
        num_bytes=0,
        table_type=table_type,
    )
    fake_bq_client.tables[table.identifier] = table
    adapter = make_adapter(fake_bq_client)
    meta = next(o for o in adapter.list_objects() if o.name == "lakehouse_orders")
    assert meta.row_count == (0 if counted else None)
    assert meta.byte_size == (0 if counted else None)


def test_the_aggregate_supplies_the_count_the_metadata_does_not_maintain(
    fake_bq_client,
):
    """The donor pattern issue #375 cites did not exist: BigQuery read `n_total`
    off every aggregate batch and discarded it, so a view's count never arrived
    and the probes that need one could never run. Now it supersedes the metadata
    for the rest of the command, as it does on Postgres."""

    from fakes.bigquery import FakeTable
    from google.cloud import bigquery

    table = FakeTable(
        project="test-proj",
        dataset_id="shop",
        table_id="ext_orders",
        schema=[bigquery.SchemaField("id", "INTEGER")],
        num_rows=0,
        num_bytes=5_000,
        table_type="EXTERNAL",
    )
    fake_bq_client.tables[table.identifier] = table
    fake_bq_client.row_resolver = lambda sql: [{"n_total": 42, "nn_0": 42, "nd_0": 42}]
    adapter = make_adapter(fake_bq_client)
    meta, columns = adapter.table_metadata(table.identifier)
    assert meta.row_count is None
    adapter.column_aggregates(table.identifier, columns)
    refreshed, _ = adapter.table_metadata(table.identifier)
    assert refreshed.row_count == 42


def test_a_sampled_aggregate_never_becomes_the_tables_row_count(fake_bq_client):
    """The sample's count describes the sample. Writing it back would hand every
    downstream uniqueness proof a denominator smaller than the table."""

    from fakes.bigquery import FakeTable
    from google.cloud import bigquery

    huge = FakeTable(
        project="test-proj",
        dataset_id="shop",
        table_id="ext_huge",
        schema=[bigquery.SchemaField("id", "INTEGER")],
        num_rows=0,
        num_bytes=100 * MB,
        table_type="EXTERNAL",
    )
    fake_bq_client.tables[huge.identifier] = huge
    fake_bq_client.row_resolver = lambda sql: [{"n_total": 7, "nn_0": 7, "nd_0": 7}]
    adapter = make_adapter(
        fake_bq_client,
        ceiling=500 * MB,
        target=BigQueryTarget(max_full_profile_bytes=10 * MB),
    )
    _meta, columns = adapter.table_metadata(huge.identifier)
    assert adapter._sample_percent(huge.identifier) is not None, "sampling must engage"
    adapter.column_aggregates(huge.identifier, columns)
    refreshed, _ = adapter.table_metadata(huge.identifier)
    assert refreshed.row_count is None


def test_connect_test_reports_the_day_or_says_it_cannot(fake_bq_client):
    """Issue #374: the capability report is the one free surface that still reads
    the ledger, because saying what the budget looks like is its whole job. An
    unreachable ledger makes that one field unavailable rather than failing the
    command."""

    adapter = make_adapter(fake_bq_client, session_spent=125.0)
    assert adapter.capabilities()["budget"]["session_spent_today"] == 125.0

    def unreachable() -> float:
        raise ConnectionError("the ledger backend is unreachable")

    adapter.cost_gate._read_session_spent = unreachable
    assert adapter.capabilities()["budget"]["session_spent_today"] is None


# --- the billed door --------------------------------------------------------------


def test_dry_run_precedes_every_execution(fake_bq_client):
    fake_bq_client.row_resolver = lambda sql: [{"n": 1}]
    adapter = make_adapter(fake_bq_client)
    adapter.run_query(
        "SELECT COUNT(*) AS n FROM `test-proj`.`shop`.`customers`",
        max_rows=10,
        timeout_seconds=30,
    )
    assert [c.dry_run for c in fake_bq_client.query_calls] == [True, False]


def test_estimate_floors_at_the_billing_minimum(fake_bq_client):
    # customers is 5000 bytes, well under BigQuery's 10 MiB per-table minimum;
    # the estimate reports what will be billed, not the raw scan, so the agent
    # budgets against a truthful number instead of hitting a rejection ladder.
    adapter = make_adapter(fake_bq_client)
    estimate = adapter.query_estimate(
        "SELECT COUNT(*) FROM `test-proj`.`shop`.`customers`"
    )
    assert estimate == 10 * MB
    assert [c.dry_run for c in fake_bq_client.query_calls] == [True]


def test_estimate_is_the_raw_scan_when_it_exceeds_the_floor():
    from fakes.bigquery import FakeBigQueryClient, FakeTable

    big = FakeTable(
        project="test-proj",
        dataset_id="shop",
        table_id="huge",
        schema=[bigquery.SchemaField("id", "INTEGER")],
        num_rows=1,
        num_bytes=20 * MB,
    )
    client = FakeBigQueryClient(project="test-proj", tables=[big])
    adapter = make_adapter(client)
    estimate = adapter.query_estimate("SELECT COUNT(*) FROM `test-proj`.`shop`.`huge`")
    assert estimate == 20 * MB  # above the floor, the raw dry-run figure wins


def test_query_estimate_floors_per_referenced_table(fake_bq_client):
    # A two-table join is billed at least the minimum per table, so the floor is
    # twice a single scan even though the raw dry-run of both is a few KB.
    adapter = make_adapter(fake_bq_client)
    estimate = adapter.query_estimate(
        "SELECT COUNT(*) FROM `test-proj`.`shop`.`customers` c "
        "JOIN `test-proj`.`shop`.`events` e ON c.id = e.id"
    )
    assert estimate == 2 * 10 * MB


def test_a_cte_reference_is_not_a_billed_table(fake_bq_client):
    # One physical table read through several CTEs: BigQuery floors at 10 MB
    # for the one table, and a CTE reference parses as a table but bills
    # nothing (#508). Before the fix this statement priced at 60 MB, which on
    # small dev data was the whole estimate.
    adapter = make_adapter(fake_bq_client)
    estimate = adapter.query_estimate(
        "WITH base AS (SELECT id FROM `test-proj`.`shop`.`customers`), "
        "a AS (SELECT * FROM base), b AS (SELECT * FROM a), "
        "c AS (SELECT * FROM b), d AS (SELECT * FROM c) "
        "SELECT COUNT(*) FROM d"
    )
    assert estimate == 10 * MB
    assert [c.dry_run for c in fake_bq_client.query_calls] == [True]


def test_the_floor_still_counts_each_physical_table_behind_the_ctes(fake_bq_client):
    # Two physical tables, each behind its own CTE and joined through a third:
    # the floor is per physical table, so twice the minimum, and the three CTE
    # names add nothing to it.
    adapter = make_adapter(fake_bq_client)
    estimate = adapter.query_estimate(
        "WITH c AS (SELECT id FROM `test-proj`.`shop`.`customers`), "
        "e AS (SELECT id FROM `test-proj`.`shop`.`events`), "
        "j AS (SELECT c.id FROM c JOIN e ON c.id = e.id) "
        "SELECT COUNT(*) FROM j"
    )
    assert estimate == 2 * 10 * MB


@pytest.mark.parametrize(
    ("sql", "count"),
    [
        # A CTE nested inside a subquery is a CTE too; a top-level-only walk
        # would still count `inner_cte` as a table.
        (
            "WITH outer_cte AS (SELECT id FROM `p`.`d`.`t1`) "
            "SELECT * FROM (WITH inner_cte AS (SELECT * FROM outer_cte) "
            "SELECT * FROM inner_cte)",
            1,
        ),
        # No physical table at all still floors at one, as before.
        ("WITH rows AS (SELECT 1 AS id) SELECT COUNT(*) FROM rows", 1),
        # A reference that carries a dataset is a physical table whatever it
        # is called, even when the name matches a CTE's.
        (
            "WITH t1 AS (SELECT 1 AS id) SELECT * FROM t1 JOIN `p`.`d`.`t1` USING (id)",
            1,
        ),
        # CTE names resolve case-insensitively, so they are compared that way.
        ("WITH Base AS (SELECT id FROM `p`.`d`.`t1`) SELECT * FROM base", 1),
    ],
)
def test_referenced_table_count_excludes_cte_names(fake_bq_client, sql, count):
    adapter = make_adapter(fake_bq_client)
    assert adapter._referenced_table_count(sql) == count


def test_describe_estimate_names_the_per_query_floor(fake_bq_client):
    adapter = make_adapter(fake_bq_client)
    described = adapter.describe_estimate(
        30 * MB, {"test-proj.shop.customers": 30 * MB}
    )
    assert described["estimated_bytes"] == 30 * MB
    assert described["per_table_bytes"] == {"test-proj.shop.customers": 30 * MB}
    assert "--budget" in described["hint"] and "bytes" in described["hint"]
    assert any("10,485,760" in note or "10 MB" in note for note in described["notes"])


def test_profile_reserve_splits_the_escalation_reserve_from_the_scan(fake_bq_client):
    """The reserve is most of a small-table estimate, so a caller sizing a
    budget has to be able to tell it from measured scan (issue #299)."""

    adapter = make_adapter(fake_bq_client)
    # Nothing priced yet, so there is nothing to attribute and the adapter says
    # so rather than reporting a zero split.
    assert adapter.profile_reserve(40 * MB) is None

    total, _per_table = adapter.profile_estimate(["test-proj.shop.customers"])
    reserve = adapter.profile_reserve(total)
    # customers: one floored batch plus three reserved floors.
    assert reserve["reserved_queries"] == 3
    assert reserve["reserved_bytes"] == 30 * MB
    assert "3 queries" in reserve["note"]
    # The remainder is the dry-run half, named as such.
    assert "10,485,760 bytes is dry-run scan" in reserve["note"]


def test_profile_reserve_is_silent_when_nothing_could_escalate(fake_bq_client):
    """An estimate with no reserve in it has no split to report, and saying so
    with a zero would read as a measurement rather than an absence."""

    from fakes.bigquery import FakeBigQueryClient, FakeTable

    client = FakeBigQueryClient(
        project="test-proj",
        tables=[
            FakeTable(
                project="test-proj",
                dataset_id="shop",
                table_id="empty_table",
                schema=[bigquery.SchemaField("id", "INTEGER")],
                num_rows=0,
                num_bytes=0,
            )
        ],
    )
    adapter = make_adapter(client)
    total, _per_table = adapter.profile_estimate(["test-proj.shop.empty_table"])
    assert adapter.profile_reserve(total) is None


def test_profile_estimate_floors_each_batch_at_the_billing_minimum(fake_bq_client):
    adapter = make_adapter(fake_bq_client)
    total, per_table = adapter.profile_estimate(["test-proj.shop.customers"])
    # One batch over one table (the raw 5000-byte scan floors to the minimum)
    # plus a floor reserved for each escalation query customers' metadata
    # leaves possible (2 scalar columns, 100 rows, so all three are): 10 MB
    # aggregate + 10 MB near-unique reserve + 10 MB value-domain reserve +
    # 10 MB composite reserve.
    assert per_table["test-proj.shop.customers"] == 40 * MB
    assert total == 40 * MB


def test_every_executed_job_carries_maximum_bytes_billed(fake_bq_client):
    fake_bq_client.row_resolver = lambda sql: [{"n": 1}]
    adapter = make_adapter(fake_bq_client, ceiling=200 * MB)
    adapter.run_query(
        "SELECT COUNT(*) AS n FROM `test-proj`.`shop`.`customers`",
        max_rows=10,
        timeout_seconds=30,
    )
    executed = [c for c in fake_bq_client.query_calls if not c.dry_run]
    assert executed
    for call in executed:
        assert call.job_config.maximum_bytes_billed == 200 * MB
        assert call.job_config.labels == {"app": "dex"}


def test_unconfirmed_execution_is_refused_before_any_run(fake_bq_client):
    adapter = make_adapter(fake_bq_client, confirmed=False)
    with pytest.raises(ConfirmationRequiredError):
        adapter.run_query(
            "SELECT COUNT(*) FROM `test-proj`.`shop`.`customers`",
            max_rows=10,
            timeout_seconds=30,
        )
    # The free dry-run happened; nothing executed.
    assert [c.dry_run for c in fake_bq_client.query_calls] == [True]


def test_over_ceiling_refused_client_side_without_execution(fake_bq_client):
    adapter = make_adapter(fake_bq_client, ceiling=1_000)  # below the 5000-byte scan
    with pytest.raises(OverCeilingError):
        adapter.run_query(
            "SELECT COUNT(*) FROM `test-proj`.`shop`.`customers`",
            max_rows=10,
            timeout_seconds=30,
        )
    assert all(c.dry_run for c in fake_bq_client.query_calls)


def test_budget_below_the_billing_minimum_is_refused_with_the_math(fake_bq_client):
    adapter = make_adapter(fake_bq_client, ceiling=5 * MB)
    with pytest.raises(OverCeilingError) as exc_info:
        adapter.run_query(
            "SELECT COUNT(*) FROM `test-proj`.`shop`.`customers`",
            max_rows=10,
            timeout_seconds=30,
        )
    assert "minimum" in str(exc_info.value)
    assert all(c.dry_run for c in fake_bq_client.query_calls)


def test_server_side_cap_translates_when_the_estimate_drifts(fake_bq_client):
    # Dry-run underestimates 10x: the client-side gate passes, the (simulated)
    # server enforces maximum_bytes_billed, and the refusal is actionable.
    fake_bq_client.dry_run_underestimate = 0.1
    fake_bq_client.tables["test-proj.shop.customers"].num_bytes = 400 * MB
    adapter = make_adapter(fake_bq_client, ceiling=100 * MB)
    with pytest.raises(OverCeilingError) as exc_info:
        adapter.run_query(
            "SELECT COUNT(*) FROM `test-proj`.`shop`.`customers`",
            max_rows=10,
            timeout_seconds=30,
        )
    assert "budget" in str(exc_info.value)


# --- issue #320: the server-side cap must not be pinned below the confirmed
# budget by BigQuery's own execution-time billing rounding, which no dry run
# predicts. The bug's actual trigger is a `session_ceiling`: without one,
# `statement_cap()` already equals the confirmed ceiling directly
# (see `test_every_executed_job_carries_maximum_bytes_billed` above); with
# one, the per-statement cap is additionally bounded by this command's own
# reservation (booked at confirm time, sized to the dry-run estimate), which
# a dry run cannot widen for a gap execution alone reveals.


def test_billing_rounding_retries_once_within_the_confirmed_budget(fake_bq_client):
    # Dry run is accurate to within 1%: nothing was wrong with the estimate at
    # dry-run time, but the real bill still exceeds the tight reservation a
    # session_ceiling books it against, the way BigQuery's own execution-time
    # rounding can regardless of how accurate the dry run was.
    fake_bq_client.dry_run_underestimate = 0.99
    fake_bq_client.tables["test-proj.shop.customers"].num_bytes = 160 * MB
    adapter = make_adapter(
        fake_bq_client,
        ceiling=1_000 * MB,  # roughly 6x the estimate, like the reported budget
        session_ceiling=10_000 * MB,
    )
    sql = "SELECT COUNT(*) FROM `test-proj`.`shop`.`customers`"
    adapter.cost_gate.preflight_command(
        adapter.query_estimate(sql)
    )  # confirm handshake

    adapter.run_query(sql, max_rows=10, timeout_seconds=30)

    non_dry = [c for c in fake_bq_client.query_calls if not c.dry_run]
    assert len(non_dry) == 2  # the too-tight attempt, then the retry
    first_cap = non_dry[0].job_config.maximum_bytes_billed
    second_cap = non_dry[1].job_config.maximum_bytes_billed
    assert first_cap < 160 * MB  # pinned to the reservation, not the ceiling
    assert second_cap == 160 * MB  # widened to exactly what BigQuery required


def test_a_second_statement_is_charged_at_the_billing_floor_not_refused(
    fake_bq_client,
):
    """#482. A command admitted on its first statement's floored estimate ran a
    second statement whose dry run was 88 bytes. Charged raw, the booking grew by
    88 bytes, so the second statement's server-side cap was the 88 bytes left
    after the first billed BigQuery's 10 MB minimum, and the command refused
    itself with a budget roughly 190 times its estimate. Each statement is now
    charged at least the minimum it will bill."""

    fake_bq_client.tables["test-proj.shop.customers"].num_bytes = 10 * MB
    fake_bq_client.tables["test-proj.shop.events"].num_bytes = 88
    adapter = make_adapter(
        fake_bq_client, ceiling=2_000 * MB, session_ceiling=10_000 * MB
    )
    first = "SELECT COUNT(*) FROM `test-proj`.`shop`.`customers`"
    second = "SELECT COUNT(*) FROM `test-proj`.`shop`.`events`"
    adapter.cost_gate.preflight_command(adapter.query_estimate(first))

    adapter.run_query(first, max_rows=10, timeout_seconds=30)
    adapter.run_query(second, max_rows=10, timeout_seconds=30)

    billed = [c for c in fake_bq_client.query_calls if not c.dry_run]
    assert len(billed) == 2
    # A cap BigQuery will honour: never under its own per-query minimum.
    assert billed[1].job_config.maximum_bytes_billed >= 10 * MB


def test_billing_rounding_retry_still_refuses_past_the_confirmed_ceiling(
    fake_bq_client,
):
    # The real bill (200 MB) exceeds not just the reservation but the
    # confirmed per-command ceiling itself (120 MB): the retry's own widening
    # must refuse here, on the real number, rather than silently granting more
    # than the operator confirmed.
    fake_bq_client.dry_run_underestimate = 0.5
    fake_bq_client.tables["test-proj.shop.customers"].num_bytes = 200 * MB
    adapter = make_adapter(fake_bq_client, ceiling=120 * MB, session_ceiling=1_000 * MB)
    sql = "SELECT COUNT(*) FROM `test-proj`.`shop`.`customers`"
    adapter.cost_gate.preflight_command(adapter.query_estimate(sql))

    with pytest.raises(OverCeilingError) as exc_info:
        adapter.run_query(sql, max_rows=10, timeout_seconds=30)
    assert "budget" in str(exc_info.value)
    # No second server-side attempt: the widening itself refused before a
    # retry could even be issued.
    non_dry = [c for c in fake_bq_client.query_calls if not c.dry_run]
    assert len(non_dry) == 1


def _refuse_to_plan(fake_bq_client, monkeypatch, message: str) -> None:
    """A dry run BigQuery will not plan. The real client raises `BadRequest`
    from `query()` itself, on the `jobs.insert` POST, which the fake does not
    model: it raises only at `result()`, the execution door."""

    from google.api_core import exceptions as api_exceptions

    plan = fake_bq_client.query

    def refuse(sql, job_config=None, location=None):
        if job_config is not None and job_config.dry_run:
            raise api_exceptions.BadRequest(message)
        return plan(sql, job_config=job_config, location=location)

    monkeypatch.setattr(fake_bq_client, "query", refuse)


def test_an_estimate_for_a_statement_bigquery_will_not_plan_is_a_typed_refusal(
    fake_bq_client, monkeypatch
):
    """`query_estimate` is the first door a host's statement crosses, on the
    free call. A `BadRequest` there used to leave the adapter untyped and read
    `internal` at the envelope, which a host reads as a crash and retries; the
    same refusal met at execution was already typed (issue #480)."""

    from exmergo_dex_core.errors import WarehouseQueryError

    refusal = (
        "Column n contains an aggregation function, which is not allowed in GROUP BY"
    )
    _refuse_to_plan(fake_bq_client, monkeypatch, refusal)
    adapter = make_adapter(fake_bq_client)

    with pytest.raises(WarehouseQueryError) as exc_info:
        adapter.query_estimate(
            "SELECT id, COUNT(*) AS n FROM `test-proj`.`shop`.`customers` "
            "GROUP BY id, n"
        )
    assert reason_for(exc_info.value) is Reason.EXECUTION_FAILURE
    assert refusal in str(exc_info.value)  # BigQuery's own words, not a dex message
    # Nothing was asked to execute, and nothing was billed.
    assert not [c for c in fake_bq_client.query_calls if not c.dry_run]


def test_an_estimate_for_a_missing_relation_is_a_typed_refusal_without_url_or_job_id(
    fake_bq_client, monkeypatch
):
    """dry-run notfound error translates to one clean line without url or job id.

    on a cold target, dry-running against an unbuilt relation raises notfound
    with a multi-line error including the request url and job id. this must
    translate to a warehousequeryerror on one line naming the relation, with
    no request url or job id (issue #1209).
    """

    from google.api_core import exceptions as api_exceptions

    from exmergo_dex_core.envelope import failure_text
    from exmergo_dex_core.errors import StatementStage, WarehouseQueryError

    raw_message = (
        "404 POST https://bigquery.googleapis.com/bigquery/v2/projects/test-proj/"
        "jobs?prettyPrint=false: Not found: Table test-proj:shop.unbuilt was not "
        "found in location US\n\nLocation: None\nJob ID: fake-job-uuid-1234"
    )
    plan = fake_bq_client.query

    def refuse(sql, job_config=None, location=None):
        """fake query method raising notfound on dry run."""
        if job_config is not None and job_config.dry_run:
            raise api_exceptions.NotFound(raw_message)
        return plan(sql, job_config=job_config, location=location)

    monkeypatch.setattr(fake_bq_client, "query", refuse)
    adapter = make_adapter(fake_bq_client)

    with pytest.raises(WarehouseQueryError) as exc_info:
        adapter.query_estimate("SELECT count(*) FROM `test-proj`.`shop`.`unbuilt`")

    exc = exc_info.value
    assert reason_for(exc) is Reason.EXECUTION_FAILURE
    assert exc.stage == StatementStage.PLAN
    assert (
        "Not found: Table test-proj:shop.unbuilt was not found in location US"
        in str(exc)
    )
    assert "https://" not in str(exc)
    assert "Job ID" not in str(exc)
    assert "\n" not in str(exc)

    warning = failure_text(exc)
    assert "https://" not in warning
    assert "Job ID" not in warning
    assert "\n" not in warning
    assert "test-proj:shop.unbuilt" in warning


def test_a_run_whose_dry_run_hits_not_found_is_a_typed_plan_refusal(
    fake_bq_client, monkeypatch
):
    """run_query dry-run notfound error translates to plan door refusal.

    verifies that an unbuilt relation dry-run failure during run_query translates
    into a warehousequeryerror with statementstage.plan, naming the relation
    without leaking the request url or job id (issue #1209).
    """

    from google.api_core import exceptions as api_exceptions

    from exmergo_dex_core.errors import StatementStage, WarehouseQueryError

    raw_message = (
        "404 POST https://bigquery.googleapis.com/bigquery/v2/projects/test-proj/"
        "jobs?prettyPrint=false: Not found: Table test-proj:shop.unbuilt was not "
        "found in location US\n\nLocation: None\nJob ID: fake-job-uuid-1234"
    )
    plan = fake_bq_client.query

    def refuse(sql, job_config=None, location=None):
        """fake query method raising notfound on dry run."""
        if job_config is not None and job_config.dry_run:
            raise api_exceptions.NotFound(raw_message)
        return plan(sql, job_config=job_config, location=location)

    monkeypatch.setattr(fake_bq_client, "query", refuse)
    adapter = make_adapter(fake_bq_client)

    with pytest.raises(WarehouseQueryError) as exc_info:
        adapter.run_query(
            "SELECT * FROM `test-proj`.`shop`.`unbuilt`",
            max_rows=10,
            timeout_seconds=30,
        )

    exc = exc_info.value
    assert reason_for(exc) is Reason.EXECUTION_FAILURE
    assert exc.stage == StatementStage.PLAN
    assert "https://" not in str(exc)
    assert "Job ID" not in str(exc)
    assert "test-proj:shop.unbuilt" in str(exc)


def test_structured_error_message_is_preferred_over_unstructured_string():
    """structured error message in exc.errors takes precedence.

    verifies that when google api client attaches structured error dicts in
    exc.errors, _api_error_message extracts that clean message (issue #1209).
    """

    from google.api_core import exceptions as api_exceptions

    from exmergo_dex_core.adapters.bigquery import _api_error_message

    exc = api_exceptions.NotFound(
        "404 POST https://bigquery.googleapis.com/...: messy string",
        errors=[
            {"message": ("Not found: Table proj:ds.tbl was not found in location US")}
        ],
    )
    assert _api_error_message(exc) == (
        "Not found: Table proj:ds.tbl was not found in location US"
    )


def test_a_run_whose_dry_run_is_refused_is_the_same_typed_refusal(
    fake_bq_client, monkeypatch
):
    """The preflight inside `run_query` is the other door: a caller that was
    priced elsewhere, or not at all, still dry-runs before the billed run, and
    the refusal there is typed the way `_run` types its own."""

    from exmergo_dex_core.errors import WarehouseQueryError

    refusal = "Unrecognized name: emial at [1:8]"
    _refuse_to_plan(fake_bq_client, monkeypatch, refusal)
    adapter = make_adapter(fake_bq_client)

    with pytest.raises(WarehouseQueryError) as exc_info:
        adapter.run_query(
            "SELECT emial FROM `test-proj`.`shop`.`customers`",
            max_rows=10,
            timeout_seconds=30,
        )
    assert reason_for(exc_info.value) is Reason.EXECUTION_FAILURE
    assert refusal in str(exc_info.value)
    assert not [c for c in fake_bq_client.query_calls if not c.dry_run]


def test_the_profiles_own_aggregate_still_degrades_on_a_refused_dry_run(
    fake_bq_client, monkeypatch
):
    """The other side of the two above, kept as it was. The profile's aggregate
    statements cross the same dry run through `_execute`, and their caller
    degrades to metadata on a `BadRequest` there (an external table whose
    source is unreadable, found only at planning) rather than failing the
    profile. Typing the host's two doors must not reach this one."""

    from fakes.bigquery import FakeTable
    from google.cloud import bigquery

    table = FakeTable(
        project="test-proj",
        dataset_id="shop",
        table_id="ext_unreadable",
        schema=[bigquery.SchemaField("id", "INTEGER")],
        num_rows=0,
        num_bytes=5_000,
        table_type="EXTERNAL",
    )
    fake_bq_client.tables[table.identifier] = table
    _refuse_to_plan(
        fake_bq_client, monkeypatch, "Permission denied while getting Drive credentials"
    )
    adapter = make_adapter(fake_bq_client)
    _meta, columns = adapter.table_metadata(table.identifier)

    aggregates = adapter.column_aggregates(table.identifier, columns)

    assert len(aggregates) == len(columns)  # metadata-only rows, not an exception
    notes = adapter.table_notes(table.identifier)
    assert any("aggregate profiling failed and was skipped" in note for note in notes)
    # The note is cached and copied into `explore map`, so it never carries the
    # server's message, which can quote the value a statement failed on (#591).
    assert not any("Drive credentials" in note for note in notes)
    assert not [c for c in fake_bq_client.query_calls if not c.dry_run]


_PROBE_TABLE = "test-proj.shop.customers"
_PROBE_REFUSAL = (
    "Aggregate functions with DISTINCT cannot be used with arguments of type GEOGRAPHY"
)
_PROBES = {
    "exact_distinct_counts": lambda a: a.exact_distinct_counts(_PROBE_TABLE, ["id"]),
    "distinct_combination_counts": lambda a: a.distinct_combination_counts(
        _PROBE_TABLE, [["id", "email"]]
    ),
    "value_domain_counts": lambda a: a.value_domain_counts(
        _PROBE_TABLE, ["email"], limit=10
    ),
    "table_probe": lambda a: a.table_probe(
        _PROBE_TABLE, distinct=["id"], combinations=[], null_columns=[]
    ),
}


def _refuse_at(fake_bq_client, monkeypatch, door: str, refusal: Exception) -> None:
    """Refuse at the dry run or at the billed job's insert, the way the real
    client does: by raising from `query()` itself, before any job exists. The
    refused call is still logged, so a test can count the inserts it reached."""

    from fakes.bigquery import FakeQueryCall

    plan = fake_bq_client.query

    def refuse(sql, job_config=None, location=None):
        dry = bool(job_config is not None and job_config.dry_run)
        if dry == (door == "dry_run"):
            fake_bq_client.query_calls.append(
                FakeQueryCall(
                    sql=sql, dry_run=dry, job_config=job_config, location=location
                )
            )
            raise refusal
        return plan(sql, job_config=job_config, location=location)

    monkeypatch.setattr(fake_bq_client, "query", refuse)


@pytest.mark.parametrize("error", ["BadRequest", "NotFound"])
@pytest.mark.parametrize(
    ("probe", "door"),
    [
        (probe, door)
        for probe in _PROBES
        for door in ("dry_run", "insert")
        # table_probe's own dry run hands back with None, both classes covered
        # by the next test.
        if (probe, door) != ("table_probe", "dry_run")
    ],
)
def test_a_refusal_inside_a_statistics_probe_is_a_typed_plan_refusal(
    fake_bq_client, monkeypatch, probe, door, error
):
    """The four statistics probes cross the same two doors `run_query` does, the
    free dry run and the billed job's insert, and a refusal at either used to
    reach the caller as a bare api exception, which reads `internal` at the
    envelope (issue #1000). Neither door ran anything, so the refusal is the plan
    door's, typed the way `run_query` types it, with BigQuery's own words."""

    from google.api_core import exceptions as api_exceptions

    from exmergo_dex_core.errors import StatementStage, WarehouseQueryError

    refusal = getattr(api_exceptions, error)(_PROBE_REFUSAL)
    _refuse_at(fake_bq_client, monkeypatch, door, refusal)
    adapter = make_adapter(fake_bq_client)

    with pytest.raises(WarehouseQueryError) as exc_info:
        _PROBES[probe](adapter)

    exc = exc_info.value
    assert reason_for(exc) is Reason.EXECUTION_FAILURE
    assert exc.stage is StatementStage.PLAN
    assert _PROBE_REFUSAL in str(exc)  # BigQuery's own words, not a dex message
    assert exc.__cause__ is refusal
    billed = [c for c in fake_bq_client.query_calls if not c.dry_run]
    assert len(billed) == (1 if door == "insert" else 0)


@pytest.mark.parametrize("error", ["BadRequest", "NotFound"])
def test_the_table_probes_refused_dry_run_still_hands_back_to_the_separate_probes(
    fake_bq_client, monkeypatch, error
):
    """The other side of the test above: `table_probe` answers a dry run
    BigQuery will not plan with `None`, which hands each probe back to its
    caller to issue separately, on its own terms (#275). A `NotFound` there
    used to escape bare and read `internal`; it now hands back too, and the
    separate probes meet it at their own typed dry runs (issue #1000)."""

    from google.api_core import exceptions as api_exceptions

    _refuse_at(
        fake_bq_client,
        monkeypatch,
        "dry_run",
        getattr(api_exceptions, error)(_PROBE_REFUSAL),
    )
    adapter = make_adapter(fake_bq_client)

    assert _PROBES["table_probe"](adapter) is None
    assert not [c for c in fake_bq_client.query_calls if not c.dry_run]


def test_the_profiles_own_aggregate_still_degrades_on_a_refused_job_insert(
    fake_bq_client, monkeypatch
):
    """`_run` now types a refusal at the job insert for every caller, and the
    profile's aggregate reaches that insert through `_execute`. Its degrade to
    metadata covered a `BadRequest` there before, and still does, with the same
    note and without the server's words (#591)."""

    from google.api_core import exceptions as api_exceptions

    _refuse_at(
        fake_bq_client,
        monkeypatch,
        "insert",
        api_exceptions.BadRequest("Permission denied while getting Drive credentials"),
    )
    adapter = make_adapter(fake_bq_client)
    _meta, columns = adapter.table_metadata(_PROBE_TABLE)

    aggregates = adapter.column_aggregates(_PROBE_TABLE, columns)

    assert len(aggregates) == len(columns)  # metadata-only rows, not an exception
    notes = adapter.table_notes(_PROBE_TABLE)
    assert any("aggregate profiling failed and was skipped" in note for note in notes)
    assert not any("Drive credentials" in note for note in notes)


@pytest.mark.parametrize(
    ("door", "error", "stage"),
    [("insert", "NotFound", "plan"), ("result", "BadRequest", "run")],
)
def test_the_profiles_own_aggregate_still_raises_what_it_did_not_degrade_on(
    fake_bq_client, monkeypatch, door, error, stage
):
    """The quiet side of the test above. The degrade reads a typed refusal only
    where it stands for the bare `BadRequest` it caught before, a plan-stage one
    caused by a `BadRequest`. A `NotFound` at the insert and a refusal at
    `result()` propagated before, and still do, typed, with no note written."""

    from google.api_core import exceptions as api_exceptions

    from exmergo_dex_core.errors import WarehouseQueryError

    refusal = getattr(api_exceptions, error)(_PROBE_REFUSAL)
    if door == "insert":
        _refuse_at(fake_bq_client, monkeypatch, "insert", refusal)
    else:
        fake_bq_client.result_error = refusal
    adapter = make_adapter(fake_bq_client)
    _meta, columns = adapter.table_metadata(_PROBE_TABLE)

    with pytest.raises(WarehouseQueryError) as exc_info:
        adapter.column_aggregates(_PROBE_TABLE, columns)

    assert exc_info.value.stage == stage
    assert exc_info.value.__cause__ is refusal
    assert not any(
        "aggregate profiling failed" in note
        for note in adapter.table_notes(_PROBE_TABLE)
    )


def test_a_bytes_billed_refusal_at_the_profiles_job_insert_widens_and_retries(
    fake_bq_client, monkeypatch
):
    """A bytes-billed answer at the insert is not a statement BigQuery would
    not plan, so the profile's aggregate does not degrade on it: it widens and
    retries, and gets its aggregates, as it already did when the same answer
    came from `result()`. Before the insert was typed it reached the degrade
    bare and left the batch metadata-only, though the budget could cover it."""

    from google.api_core import exceptions as api_exceptions

    plan = fake_bq_client.query
    refused: list[int] = []

    def refuse_once(sql, job_config=None, location=None):
        if job_config is not None and not job_config.dry_run and not refused:
            refused.append(1)
            raise api_exceptions.BadRequest(
                "Query exceeded limit for bytes billed: 1. "
                f"{30 * MB} or higher required."
            )
        return plan(sql, job_config=job_config, location=location)

    monkeypatch.setattr(fake_bq_client, "query", refuse_once)
    fake_bq_client.row_resolver = _aggregate_resolver
    adapter = make_adapter(fake_bq_client, ceiling=1_000 * MB)
    _meta, columns = adapter.table_metadata(_PROBE_TABLE)

    aggregates = {a.name: a for a in adapter.column_aggregates(_PROBE_TABLE, columns)}

    assert refused == [1]
    assert aggregates["id"].is_unique is True  # measured, not metadata-only
    assert not any(
        "aggregate profiling failed" in note
        for note in adapter.table_notes(_PROBE_TABLE)
    )


def test_a_bytes_billed_refusal_at_the_profiles_job_insert_past_the_budget_refuses(
    fake_bq_client, monkeypatch
):
    """And past what is left, it refuses on cost rather than degrading, as the
    same answer at `result()` already did: `explore profile` turns that
    `OverCeilingError` into its partial-completion budget refusal."""

    from google.api_core import exceptions as api_exceptions

    plan = fake_bq_client.query

    def refuse(sql, job_config=None, location=None):
        if job_config is not None and not job_config.dry_run:
            raise api_exceptions.BadRequest(
                "Query exceeded limit for bytes billed: 1. "
                f"{900 * MB} or higher required."
            )
        return plan(sql, job_config=job_config, location=location)

    monkeypatch.setattr(fake_bq_client, "query", refuse)
    adapter = make_adapter(fake_bq_client, ceiling=100 * MB)
    _meta, columns = adapter.table_metadata(_PROBE_TABLE)

    with pytest.raises(OverCeilingError):
        adapter.column_aggregates(_PROBE_TABLE, columns)
    assert not any(
        "aggregate profiling failed" in note
        for note in adapter.table_notes(_PROBE_TABLE)
    )


@pytest.mark.parametrize("error", ["BadRequest", "InternalServerError"])
def test_a_bytes_billed_refusal_at_the_job_insert_still_widens_and_retries(
    fake_bq_client, monkeypatch, error
):
    """The insert is a `jobs.insert` POST, and the client raises whatever that
    POST answers from `query()` itself, so a bytes-billed refusal can surface
    there as well as at `result()`. It is a budget verdict on a statement
    BigQuery would have run, not a plan refusal: it takes the same widen-and-
    retry it takes at `result()`, and never reads as `plan`."""

    from google.api_core import exceptions as api_exceptions

    needed = 30 * MB
    plan = fake_bq_client.query
    refused: list[int | None] = []

    def refuse_once(sql, job_config=None, location=None):
        dry = bool(job_config is not None and job_config.dry_run)
        if not dry and not refused:
            refused.append(job_config.maximum_bytes_billed)
            raise getattr(api_exceptions, error)(
                f"Query exceeded limit for bytes billed: {refused[0]}. "
                f"{needed} or higher required."
            )
        return plan(sql, job_config=job_config, location=location)

    monkeypatch.setattr(fake_bq_client, "query", refuse_once)
    fake_bq_client.row_resolver = lambda sql: [{"d_0": 95}]
    adapter = make_adapter(fake_bq_client, ceiling=1_000 * MB)
    charged: list[float] = []
    charge = adapter.cost_gate.charge

    def spy(estimate: float) -> None:
        charged.append(estimate)
        charge(estimate)

    monkeypatch.setattr(adapter.cost_gate, "charge", spy)

    assert adapter.exact_distinct_counts(_PROBE_TABLE, ["id"]) == {"id": 95}

    assert len(refused) == 1  # refused once, at the insert
    billed = [c for c in fake_bq_client.query_calls if not c.dry_run]
    assert len(billed) == 1  # and retried once, which reached the fake
    # The probe's own charge, then the gap to what BigQuery said it needed.
    assert len(charged) == 2
    assert sum(charged) == needed


def test_a_bytes_billed_refusal_at_the_job_insert_past_the_budget_refuses_on_cost(
    fake_bq_client, monkeypatch
):
    """And where the real requirement is past what is left, the insert refuses
    the way `result()` does: an `OverCeilingError` naming the budget, with no
    second insert."""

    from google.api_core import exceptions as api_exceptions

    plan = fake_bq_client.query
    inserts: list[str] = []

    def refuse(sql, job_config=None, location=None):
        if job_config is not None and not job_config.dry_run:
            inserts.append(sql)
            raise api_exceptions.BadRequest(
                "Query exceeded limit for bytes billed: 1. "
                f"{900 * MB} or higher required."
            )
        return plan(sql, job_config=job_config, location=location)

    monkeypatch.setattr(fake_bq_client, "query", refuse)
    adapter = make_adapter(fake_bq_client, ceiling=100 * MB)

    with pytest.raises(OverCeilingError) as exc_info:
        adapter.exact_distinct_counts(_PROBE_TABLE, ["id"])
    assert "budget" in str(exc_info.value)
    assert len(inserts) == 1


def test_a_second_bytes_billed_refusal_at_the_job_insert_refuses_without_a_third(
    fake_bq_client, monkeypatch
):
    """The widen-and-retry runs once. A retry BigQuery answers with the same
    refusal, though the widened charge was affordable, refuses on cost with
    `_run`'s own message rather than retrying again."""

    from google.api_core import exceptions as api_exceptions

    plan = fake_bq_client.query
    inserts: list[str] = []

    def always_refuse(sql, job_config=None, location=None):
        if job_config is not None and not job_config.dry_run:
            inserts.append(sql)
            raise api_exceptions.BadRequest(
                "Query exceeded limit for bytes billed: 1. "
                f"{30 * MB} or higher required."
            )
        return plan(sql, job_config=job_config, location=location)

    monkeypatch.setattr(fake_bq_client, "query", always_refuse)
    adapter = make_adapter(fake_bq_client, ceiling=1_000 * MB)

    with pytest.raises(OverCeilingError) as exc_info:
        adapter.exact_distinct_counts(_PROBE_TABLE, ["id"])
    assert "server-side maximum_bytes_billed" in str(exc_info.value)
    assert len(inserts) == 2


def test_a_host_can_tell_a_statement_bigquery_would_not_plan_from_one_that_failed(
    fake_bq_client, monkeypatch
):
    """The two doors above and `_run`'s own, side by side (issue #524).

    A statement BigQuery will not plan was refused before anything ran or
    billed, and the same bytes will be refused again, so the statement has to
    change. One that planned, ran and failed may have billed, and its failure can
    depend on the data. Both are `execution_failure`, which stays true of both,
    so the door is a value of its own: without it the only difference a host
    could read was the request line google-api-core happens to put in front of
    the first, which is not a contract.
    """

    from google.api_core import exceptions as api_exceptions

    from exmergo_dex_core.envelope import error_for
    from exmergo_dex_core.errors import WarehouseQueryError

    sql = "SELECT 1 / n AS r FROM `test-proj`.`shop`.`customers`"
    adapter = make_adapter(fake_bq_client)
    original_query = fake_bq_client.query

    _refuse_to_plan(fake_bq_client, monkeypatch, "Unrecognized name: n at [1:12]")
    with pytest.raises(WarehouseQueryError) as planned:
        adapter.run_query(sql, max_rows=10, timeout_seconds=30)
    assert not [c for c in fake_bq_client.query_calls if not c.dry_run]  # nothing ran

    monkeypatch.setattr(fake_bq_client, "query", original_query)
    fake_bq_client.result_error = api_exceptions.BadRequest(
        "Query error: division by zero: 1 / 0 at [1:8]"
    )
    with pytest.raises(WarehouseQueryError) as ran:
        adapter.run_query(sql, max_rows=10, timeout_seconds=30)
    assert [c for c in fake_bq_client.query_calls if not c.dry_run]  # this one ran

    a, b = error_for(planned.value), error_for(ran.value)
    # Everything a host already branches on agrees, so no reason switch moves.
    assert a.reason is b.reason is Reason.EXECUTION_FAILURE
    assert type(planned.value) is type(ran.value)
    assert planned.value.reading == ran.value.reading is None
    assert a.model_dump(exclude={"errors", "data"}) == b.model_dump(
        exclude={"errors", "data"}
    )
    # And the door is read from a field, not from the server's prose.
    assert a.data == {"stage": "plan"}
    assert b.data == {"stage": "run"}
    assert planned.value.stage == "plan"
    assert ran.value.stage == "run"


def test_a_bytes_billed_refusal_reported_as_a_server_error_still_retries(
    fake_bq_client,
):
    """BigQuery reports the same refusal under two classes: a 400 when it
    rejects the job at admission, a 500 when the job fails on the limit during
    execution. A query over a view takes the second path, because the tables it
    really reads are only expanded server-side, which is exactly the case whose
    cost a dry run predicts worst. Keying the retry on the class rather than the
    condition left those queries with no retry at all."""

    from google.api_core import exceptions as api_exceptions

    fake_bq_client.dry_run_underestimate = 0.99
    fake_bq_client.tables["test-proj.shop.customers"].num_bytes = 160 * MB
    adapter = make_adapter(
        fake_bq_client, ceiling=1_000 * MB, session_ceiling=10_000 * MB
    )
    sql = "SELECT COUNT(*) FROM `test-proj`.`shop`.`customers`"
    adapter.cost_gate.preflight_command(adapter.query_estimate(sql))

    original = fake_bq_client._execution_error

    def as_a_server_error(sql_text, job_config, total_bytes):
        error = original(sql_text, job_config, total_bytes)
        if isinstance(error, api_exceptions.BadRequest) and "bytes billed" in str(
            error
        ):
            return api_exceptions.InternalServerError(str(error))
        return error

    fake_bq_client._execution_error = as_a_server_error

    adapter.run_query(sql, max_rows=10, timeout_seconds=30)

    non_dry = [c for c in fake_bq_client.query_calls if not c.dry_run]
    assert len(non_dry) == 2
    assert non_dry[1].job_config.maximum_bytes_billed == 160 * MB


def test_a_server_error_that_is_not_about_bytes_billed_still_propagates(
    fake_bq_client,
):
    """The widened catch must not turn every server fault into a retry or a
    statement refusal: only the bytes-billed condition is handled here."""

    from google.api_core import exceptions as api_exceptions

    fake_bq_client.result_error = api_exceptions.InternalServerError("backend error")
    adapter = make_adapter(fake_bq_client, ceiling=1_000 * MB)
    with pytest.raises(api_exceptions.InternalServerError):
        adapter.run_query(
            "SELECT COUNT(*) FROM `test-proj`.`shop`.`customers`",
            max_rows=10,
            timeout_seconds=30,
        )


def test_parse_bytes_billed_required_reads_bigquerys_own_number():
    from exmergo_dex_core.adapters.bigquery import _parse_bytes_billed_required

    message = (
        "Query exceeded limit for bytes billed: 163595928. "
        "164626432 or higher required."
    )
    assert _parse_bytes_billed_required(message) == 164626432.0


def test_parse_bytes_billed_required_degrades_to_none_on_an_unexpected_message():
    from exmergo_dex_core.adapters.bigquery import _parse_bytes_billed_required

    assert _parse_bytes_billed_required("bytesBilledLimitExceeded") is None


def test_timeout_cancels_the_job(fake_bq_client):
    fake_bq_client.result_error = TimeoutError("deadline")
    adapter = make_adapter(fake_bq_client)
    with pytest.raises(TimeoutError) as exc_info:
        adapter.run_query(
            "SELECT COUNT(*) FROM `test-proj`.`shop`.`customers`",
            max_rows=10,
            timeout_seconds=1,
        )
    assert "cancelled" in str(exc_info.value)
    assert fake_bq_client.cancelled_jobs


@pytest.mark.parametrize(
    "error",
    [TimeoutError("deadline"), KeyboardInterrupt(), ConnectionError("reset")],
    ids=["timeout", "interrupt", "connection"],
)
def test_a_started_job_that_stops_being_waited_for_is_cancelled_and_booked(
    fake_bq_client, error
):
    """Issue #2060: once a job exists, a timeout, an interrupt or a dropped
    connection must cancel it and leave spend in the ledger. Falling out of
    result() without booking let settle() release the whole reservation and the
    day's total read as if the statement were free."""

    entries: list[dict] = []
    adapter = make_adapter(
        fake_bq_client,
        ceiling=1_000 * MB,
        session_ceiling=2_000 * MB,
        record=entries.append,
    )
    sql = "SELECT COUNT(*) FROM `test-proj`.`shop`.`customers`"
    adapter.cost_gate.preflight_command(50 * MB)
    fake_bq_client.result_billed_bytes = 7_000
    fake_bq_client.result_error = error
    with pytest.raises(type(error)):
        adapter.run_query(sql, max_rows=10, timeout_seconds=1)
    assert len(fake_bq_client.cancelled_jobs) == 1
    adapter.cost_gate.settle()
    settlements = [e for e in entries if e["entry"] == "settlement"]
    assert len(settlements) == 1
    assert settlements[0]["billed_bytes"] == 7_000
    assert (
        settlements[0]["statement_sha256"]
        == hashlib.sha256(sql.encode("utf-8")).hexdigest()[:16]
    )
    assert settlements[0]["job_id"] == fake_bq_client.cancelled_jobs[0]
    assert sum(e["billed_bytes"] for e in entries) > 0


def test_a_stopped_job_without_a_billed_figure_is_booked_at_its_estimate(
    fake_bq_client,
):
    """BigQuery can report no bytes billed for a cancelled job even though it
    may still incur costs, so an unknown bill is booked at the dry-run estimate
    floored at BigQuery's per-table billing minimum rather than as zero."""

    entries: list[dict] = []
    adapter = make_adapter(
        fake_bq_client,
        ceiling=1_000 * MB,
        session_ceiling=2_000 * MB,
        record=entries.append,
    )
    sql = "SELECT COUNT(*) FROM `test-proj`.`shop`.`customers`"
    adapter.cost_gate.preflight_command(adapter.query_estimate(sql))
    fake_bq_client.result_error = TimeoutError("deadline")
    fake_bq_client.result_billed_bytes = 0
    with pytest.raises(TimeoutError):
        adapter.run_query(sql, max_rows=10, timeout_seconds=1)
    adapter.cost_gate.settle()
    settlements = [e for e in entries if e["entry"] == "settlement"]
    assert len(settlements) == 1
    assert settlements[0]["billed_bytes"] == 10 * MB
    assert settlements[0]["job_id"] == fake_bq_client.cancelled_jobs[0]
    assert sum(e["billed_bytes"] for e in entries) > 0


def test_a_stopped_multi_table_job_books_the_per_table_floor(fake_bq_client):
    """The fallback floor is per referenced table: a two-table join that stops
    being waited for books twice BigQuery's 10 MB minimum, not one floor."""

    entries: list[dict] = []
    adapter = make_adapter(
        fake_bq_client,
        ceiling=1_000 * MB,
        session_ceiling=2_000 * MB,
        record=entries.append,
    )
    sql = (
        "SELECT COUNT(*) FROM `test-proj`.`shop`.`customers` c "
        "JOIN `test-proj`.`shop`.`events` e ON c.id = e.id"
    )
    adapter.cost_gate.preflight_command(adapter.query_estimate(sql))
    fake_bq_client.result_error = TimeoutError("deadline")
    fake_bq_client.result_billed_bytes = 0
    with pytest.raises(TimeoutError):
        adapter.run_query(sql, max_rows=10, timeout_seconds=1)
    adapter.cost_gate.settle()
    settlements = [e for e in entries if e["entry"] == "settlement"]
    assert len(settlements) == 1
    assert settlements[0]["billed_bytes"] == 2 * 10 * MB


def test_a_stopped_job_books_its_dry_run_when_above_the_floor():
    """When the dry-run estimate exceeds the billing floor, a stopped job with
    no reported bytes books the estimate rather than the floor."""

    from fakes.bigquery import FakeBigQueryClient, FakeTable

    big = FakeTable(
        project="test-proj",
        dataset_id="shop",
        table_id="huge",
        schema=[bigquery.SchemaField("id", "INTEGER")],
        num_rows=1,
        num_bytes=20 * MB,
    )
    client = FakeBigQueryClient(project="test-proj", tables=[big])
    entries: list[dict] = []
    adapter = make_adapter(
        client,
        ceiling=1_000 * MB,
        session_ceiling=2_000 * MB,
        record=entries.append,
    )
    sql = "SELECT COUNT(*) FROM `test-proj`.`shop`.`huge`"
    adapter.cost_gate.preflight_command(adapter.query_estimate(sql))
    client.result_error = TimeoutError("deadline")
    client.result_billed_bytes = 0
    with pytest.raises(TimeoutError):
        adapter.run_query(sql, max_rows=10, timeout_seconds=1)
    adapter.cost_gate.settle()
    settlements = [e for e in entries if e["entry"] == "settlement"]
    assert len(settlements) == 1
    assert settlements[0]["billed_bytes"] == 20 * MB


def test_a_cancelled_stopped_job_is_booked_before_cancel_can_be_interrupted(
    fake_bq_client,
):
    """Booking runs before the cancel call, so an interrupt during that network
    request cannot leave the stopped job unbooked and read as free."""

    entries: list[dict] = []
    adapter = make_adapter(
        fake_bq_client,
        ceiling=1_000 * MB,
        session_ceiling=2_000 * MB,
        record=entries.append,
    )
    adapter.cost_gate.preflight_command(50 * MB)
    fake_bq_client.result_error = TimeoutError("deadline")
    fake_bq_client.result_billed_bytes = 7_000
    fake_bq_client.cancel_error = KeyboardInterrupt()
    with pytest.raises(KeyboardInterrupt):
        adapter.run_query(
            "SELECT COUNT(*) FROM `test-proj`.`shop`.`customers`",
            max_rows=10,
            timeout_seconds=1,
        )
    settlements = [e for e in entries if e["entry"] == "settlement"]
    assert len(settlements) == 1
    assert settlements[0]["billed_bytes"] == 7_000
    assert fake_bq_client.cancelled_jobs


@pytest.mark.parametrize(
    "error",
    [TimeoutError("deadline"), KeyboardInterrupt(), ConnectionError("reset")],
    ids=["timeout", "interrupt", "connection"],
)
def test_a_stopped_job_is_cancelled_even_when_booking_fails(fake_bq_client, error):
    """A ledger append that raises must not leave the stopped job running and
    must not replace the failure that stopped it: the cancel request is still
    attempted, the original error is raised with the ledger failure attached as
    a note, and the reservation stands because its settlement never reached the
    ledger."""

    entries: list[dict] = []

    def broken_ledger(entry: dict) -> None:
        if entry["entry"] == "settlement":
            raise OSError("ledger disk full")
        entries.append(entry)

    adapter = make_adapter(
        fake_bq_client,
        ceiling=1_000 * MB,
        session_ceiling=2_000 * MB,
        record=broken_ledger,
    )
    adapter.cost_gate.preflight_command(50 * MB)
    fake_bq_client.result_billed_bytes = 7_000
    fake_bq_client.result_error = error
    with pytest.raises(type(error)) as exc_info:
        adapter.run_query(
            "SELECT COUNT(*) FROM `test-proj`.`shop`.`customers`",
            max_rows=10,
            timeout_seconds=1,
        )
    assert any(
        "ledger disk full" in note for note in getattr(exc_info.value, "__notes__", [])
    )
    assert len(fake_bq_client.cancelled_jobs) == 1
    assert [e for e in entries if e["entry"] == "settlement"] == []
    adapter.cost_gate.settle()
    assert [e for e in entries if e["entry"] == "release"] == []
    assert adapter.cost_gate.spend_summary()["reserved"] == 50 * MB


def test_a_refused_job_keeps_the_refusal_when_booking_fails(fake_bq_client):
    """A booking failure on the run-stage refusal path must not replace the
    typed warehouse refusal with a ledger error, and its hold must stand."""

    from google.api_core import exceptions as api_exceptions

    from exmergo_dex_core.errors import WarehouseQueryError

    entries: list[dict] = []

    def broken_ledger(entry: dict) -> None:
        if entry["entry"] == "settlement":
            raise OSError("ledger disk full")
        entries.append(entry)

    adapter = make_adapter(
        fake_bq_client,
        ceiling=1_000 * MB,
        session_ceiling=2_000 * MB,
        record=broken_ledger,
    )
    adapter.cost_gate.preflight_command(50 * MB)
    fake_bq_client.result_billed_bytes = 7_000
    fake_bq_client.result_error = api_exceptions.BadRequest(
        "Query error: division by zero: 1 / 0 at [1:8]"
    )
    with pytest.raises(WarehouseQueryError) as exc_info:
        adapter.run_query(
            "SELECT 1 / id AS r FROM `test-proj`.`shop`.`customers`",
            max_rows=10,
            timeout_seconds=1,
        )
    assert "division by zero" in str(exc_info.value)
    assert any(
        "ledger disk full" in note for note in getattr(exc_info.value, "__notes__", [])
    )
    assert fake_bq_client.cancelled_jobs == []
    assert [e for e in entries if e["entry"] == "settlement"] == []
    adapter.cost_gate.settle()
    assert [e for e in entries if e["entry"] == "release"] == []
    assert adapter.cost_gate.spend_summary()["reserved"] == 50 * MB


def test_a_job_bigquery_failed_at_run_records_what_it_billed(fake_bq_client):
    """A job that existed when BigQuery refused the statement may have billed;
    unlike a refusal before the insert, it cannot read as free."""

    from google.api_core import exceptions as api_exceptions

    from exmergo_dex_core.errors import WarehouseQueryError

    entries: list[dict] = []
    adapter = make_adapter(fake_bq_client, ceiling=1_000 * MB, record=entries.append)
    sql = "SELECT 1 / id AS r FROM `test-proj`.`shop`.`customers`"
    fake_bq_client.result_billed_bytes = 7_000
    fake_bq_client.result_error = api_exceptions.BadRequest(
        "Query error: division by zero: 1 / 0 at [1:8]"
    )
    with pytest.raises(WarehouseQueryError):
        adapter.run_query(sql, max_rows=10, timeout_seconds=1)
    settlements = [e for e in entries if e["entry"] == "settlement"]
    assert len(settlements) == 1
    assert settlements[0]["billed_bytes"] == 7_000
    assert (
        settlements[0]["statement_sha256"]
        == hashlib.sha256(sql.encode("utf-8")).hexdigest()[:16]
    )
    assert fake_bq_client.cancelled_jobs == []


def test_a_query_refused_before_a_job_exists_records_nothing(fake_bq_client):
    """The free dry run refuses the statement before any job is inserted, so
    nothing ran, nothing is cancelled and no settlement is written."""

    from google.api_core import exceptions as api_exceptions

    from exmergo_dex_core.errors import WarehouseQueryError

    entries: list[dict] = []
    adapter = make_adapter(
        fake_bq_client,
        ceiling=1_000 * MB,
        session_ceiling=2_000 * MB,
        record=entries.append,
    )
    adapter.cost_gate.preflight_command(50 * MB)
    fake_bq_client.dry_run_error = lambda _sql: api_exceptions.BadRequest(
        "Unrecognized name: n at [1:12]"
    )
    with pytest.raises(WarehouseQueryError):
        adapter.run_query(
            "SELECT COUNT(*) FROM `test-proj`.`shop`.`customers`",
            max_rows=10,
            timeout_seconds=1,
        )
    adapter.cost_gate.settle()
    assert [e for e in entries if e["entry"] == "settlement"] == []
    assert sum(e["billed_bytes"] for e in entries) == 0
    assert fake_bq_client.cancelled_jobs == []


def test_run_query_truncates_and_shapes_columnar(fake_bq_client):
    fake_bq_client.row_resolver = lambda sql: [{"id": i} for i in range(5)]
    adapter = make_adapter(fake_bq_client)
    result = adapter.run_query(
        "SELECT id FROM `test-proj`.`shop`.`customers`",
        max_rows=3,
        timeout_seconds=30,
    )
    assert result.columns == ["id"]
    assert result.cells == [[0], [1], [2]]
    assert result.truncated is True


def test_billed_bytes_land_in_the_ledger(fake_bq_client):
    entries: list[dict] = []
    fake_bq_client.row_resolver = lambda sql: [{"n": 1}]
    adapter = make_adapter(fake_bq_client, record=entries.append)
    adapter.run_query(
        "SELECT COUNT(*) AS n FROM `test-proj`.`shop`.`customers`",
        max_rows=10,
        timeout_seconds=30,
    )
    assert len(entries) == 1
    assert entries[0]["billed_bytes"] == 5_000
    assert entries[0]["connector"] == "bigquery"
    assert entries[0]["job_id"].startswith("fake-job")
    assert "SELECT" not in str(entries[0].values())


def test_session_remainder_binds_across_commands(fake_bq_client):
    # 5000-byte scan against a session budget with only 1000 bytes left today.
    adapter = make_adapter(
        fake_bq_client,
        ceiling=500 * MB,
        session_ceiling=100_000,
        session_spent=99_000,
    )
    with pytest.raises(OverCeilingError):
        adapter.run_query(
            "SELECT COUNT(*) FROM `test-proj`.`shop`.`customers`",
            max_rows=10,
            timeout_seconds=30,
        )
    assert all(c.dry_run for c in fake_bq_client.query_calls)


# --- profiling -------------------------------------------------------------------


def _aggregate_resolver(sql: str):
    # Answers any aggregate batch by alias; values chosen so id looks unique.
    values = {"n_total": 100}
    for i in range(10):
        values[f"nn_{i}"] = 100
        values[f"nd_{i}"] = 100 if i == 0 else 40
        values[f"d_{i}"] = 100 if i == 0 else 40
        values[f"mn_{i}"] = 1
        values[f"mx_{i}"] = 100
    return [values]


def test_column_aggregates_profile_scalar_columns(fake_bq_client):
    fake_bq_client.row_resolver = _aggregate_resolver
    adapter = make_adapter(fake_bq_client)
    _meta, columns = adapter.table_metadata("test-proj.shop.customers")
    aggs = {
        a.name: a
        for a in adapter.column_aggregates(
            "test-proj.shop.customers", columns, safe_min_max={"id"}
        )
    }
    assert aggs["id"].is_unique is True
    assert aggs["id"].min_value == 1
    assert aggs["email"].min_value is None  # not in safe_min_max
    executed = [c.sql for c in fake_bq_client.query_calls if not c.dry_run]
    assert len(executed) == 1
    assert "APPROX_COUNT_DISTINCT" in executed[0]


def test_shape_stats_ride_the_aggregate_batch(fake_bq_client):
    from exmergo_dex_core.guards.sql_guard import assert_select_only

    fake_bq_client.row_resolver = lambda sql: [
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
    adapter = make_adapter(fake_bq_client)
    _meta, columns = adapter.table_metadata("test-proj.shop.customers")
    aggs = {
        a.name: a
        for a in adapter.column_aggregates(
            "test-proj.shop.customers", columns, shape_stats={"email"}
        )
    }
    sql = next(c.sql for c in fake_bq_client.query_calls if not c.dry_run)
    assert "REGEXP_CONTAINS(`email`, r'" in sql
    for alias in ("su_1", "sp_1", "st_1", "so_1"):
        assert f" AS {alias}" in sql
    assert assert_select_only(sql, dialect="bigquery") == sql
    assert aggs["email"].upper_vocab_fraction == pytest.approx(0.8)
    assert aggs["email"].person_shape_fraction == pytest.approx(0.1)
    assert aggs["email"].avg_token_count == pytest.approx(2.5)
    assert aggs["email"].org_suffix_fraction == pytest.approx(0.25)
    # id was not requested: its shape fields stay None.
    assert aggs["id"].upper_vocab_fraction is None
    assert aggs["id"].person_shape_fraction is None
    assert aggs["id"].avg_token_count is None


def test_nested_and_repeated_columns_degrade_safely(fake_bq_client):
    fake_bq_client.row_resolver = _aggregate_resolver
    adapter = make_adapter(fake_bq_client)
    _meta, columns = adapter.table_metadata("test-proj.shop.events")
    aggs = {
        a.name: a
        for a in adapter.column_aggregates(
            "test-proj.shop.events", columns, safe_min_max=set()
        )
    }
    sql = next(c.sql for c in fake_bq_client.query_calls if not c.dry_run)
    # STRUCT: non-null count only, via COUNTIF; ARRAY: no aggregates at all.
    assert "COUNTIF(`payload` IS NOT NULL)" in sql
    assert "`labels`" not in sql
    assert aggs["payload"].distinct_count is None
    assert aggs["labels"].null_fraction is None


def test_partition_filter_tables_are_never_queried(fake_bq_client):
    adapter = make_adapter(fake_bq_client)
    _meta, columns = adapter.table_metadata("test-proj.logs.requests")
    aggs = adapter.column_aggregates(
        "test-proj.logs.requests", columns, safe_min_max=set()
    )
    assert all(a.null_fraction is None for a in aggs)
    assert fake_bq_client.query_calls == []
    assert any(
        "partition filter" in note
        for note in adapter.table_notes("test-proj.logs.requests")
    )


def test_profile_estimate_sums_free_dry_runs(fake_bq_client):
    adapter = make_adapter(fake_bq_client)
    total, per_table = adapter.profile_estimate(
        ["test-proj.shop.customers", "test-proj.shop.events", "test-proj.logs.requests"]
    )
    # Each queryable table is one below-floor batch (floors to the minimum)
    # plus a floor per escalation query its metadata leaves possible. customers
    # has two scalar columns and 100 rows, so all three are: 40 MB. events has
    # only one column BigQuery can count distinctly (payload is a STRUCT,
    # labels is REPEATED, and neither gets an approximate distinct), so a
    # composite pair cannot be formed and that reserve is dropped: 30 MB.
    assert per_table["test-proj.shop.customers"] == 40 * MB
    assert per_table["test-proj.shop.events"] == 30 * MB
    assert per_table["test-proj.logs.requests"] == 0.0  # unqueryable, skipped
    assert total == 70 * MB
    assert all(c.dry_run for c in fake_bq_client.query_calls)


def test_profile_estimate_skips_only_the_composite_reserve_for_one_column(
    fake_bq_client,
):
    """A composite-key probe needs at least 2 columns to form a combination;
    a single-column table can never trigger one, so the estimate must not
    reserve for it (issue #107) -- but the near-unique and value-domain
    reserves apply to a single column just as well, so both still count."""

    from fakes.bigquery import FakeBigQueryClient, FakeTable

    client = FakeBigQueryClient(
        project="test-proj",
        tables=[
            FakeTable(
                project="test-proj",
                dataset_id="shop",
                table_id="single_col",
                schema=[bigquery.SchemaField("id", "INTEGER")],
                num_rows=100,
                num_bytes=5_000,
            )
        ],
    )
    adapter = make_adapter(client)
    total, per_table = adapter.profile_estimate(["test-proj.shop.single_col"])
    # 10 MB aggregate + 10 MB near-unique + 10 MB value-domain (no composite).
    assert per_table["test-proj.shop.single_col"] == 30 * MB
    assert total == 30 * MB


def test_profile_estimate_skips_the_reserve_for_a_provably_empty_table(fake_bq_client):
    """Neither escalation query ever runs against zero rows (both bail out on
    a falsy row count), so a table known to be empty at estimate time needs no
    reserve (issue #107)."""

    from fakes.bigquery import FakeBigQueryClient, FakeTable

    client = FakeBigQueryClient(
        project="test-proj",
        tables=[
            FakeTable(
                project="test-proj",
                dataset_id="shop",
                table_id="empty_table",
                schema=[
                    bigquery.SchemaField("id", "INTEGER"),
                    bigquery.SchemaField("email", "STRING"),
                ],
                num_rows=0,
                num_bytes=0,
            )
        ],
    )
    adapter = make_adapter(client)
    total, per_table = adapter.profile_estimate(["test-proj.shop.empty_table"])
    # Aggregate batch floor only; no escalation reserve for a known-empty table.
    assert per_table["test-proj.shop.empty_table"] == 10 * MB
    assert total == 10 * MB


def test_profile_estimate_reserves_for_an_unknown_row_count_but_not_an_empty_one(
    fake_bq_client,
):
    """An unknown row count is not an empty one, and only the second rules out
    escalation.

    BigQuery maintains no row count for a view, and the aggregate's own COUNT(*)
    is now captured off the batch, so the count exists by the time the probes are
    asked and every one of them can run. There is no number at estimate time to
    narrow the reserve with, so the maximum is the honest hold. This reverses the
    view half of issue #299: the reserve was dropped for these objects on the
    grounds that the probes provably could not run, which stopped being true.
    """

    from fakes.bigquery import FakeBigQueryClient, FakeTable

    client = FakeBigQueryClient(
        project="test-proj",
        tables=[
            FakeTable(
                project="test-proj",
                dataset_id="shop",
                table_id="a_view",
                schema=[
                    bigquery.SchemaField("id", "INTEGER"),
                    bigquery.SchemaField("email", "STRING"),
                ],
                num_rows=12345,  # ignored for a view; _object_meta nulls it out
                num_bytes=0,
                table_type="VIEW",
            )
        ],
    )
    adapter = make_adapter(client)
    total, per_table = adapter.profile_estimate(["test-proj.shop.a_view"])
    # Aggregate batch floor plus all three escalation floors: exact distinct
    # counts, the value domain, and the composite-key probe (two countable
    # columns), none of which the unknown count can rule out.
    assert per_table["test-proj.shop.a_view"] == 40 * MB
    assert total == 40 * MB
    reserve = adapter.profile_reserve(total)
    assert reserve["reserved_queries"] == 3
    assert reserve["reserved_bytes"] == 30 * MB


def _sized_table_client(**table_kwargs):
    from fakes.bigquery import FakeBigQueryClient, FakeTable

    return FakeBigQueryClient(
        project="test-proj",
        tables=[
            FakeTable(
                project="test-proj",
                dataset_id="shop",
                num_bytes=5_000,
                **table_kwargs,
            )
        ],
    )


def test_profile_estimate_skips_the_value_domain_reserve_on_a_tiny_table():
    """A value domain needs at least one distinct value within a tenth of the
    non-null rows, so no column of a table below VALUE_DOMAIN_MIN_ROWS can ever
    qualify and the probe can never be issued. One row either side of the bar,
    since the whole point is that the reserve tracks the probe's own rule."""

    from exmergo_dex_core.adapters.base import VALUE_DOMAIN_MIN_ROWS

    schema = [
        bigquery.SchemaField("id", "INTEGER"),
        bigquery.SchemaField("status", "STRING"),
    ]
    below = make_adapter(
        _sized_table_client(
            table_id="tiny", schema=schema, num_rows=VALUE_DOMAIN_MIN_ROWS - 1
        )
    )
    # Batch floor plus the near-unique and composite reserves, not the domain.
    assert below.profile_estimate(["test-proj.shop.tiny"])[0] == 30 * MB

    at_bar = make_adapter(
        _sized_table_client(
            table_id="tiny", schema=schema, num_rows=VALUE_DOMAIN_MIN_ROWS
        )
    )
    assert at_bar.profile_estimate(["test-proj.shop.tiny"])[0] == 40 * MB


def test_profile_estimate_reserves_nothing_for_an_all_nested_table():
    """Nested and repeated fields get no approximate distinct in the aggregate
    batch, and every escalation's eligibility starts from one, so a table with
    nothing else in it can no more escalate than a blob column already excluded
    from the scan."""

    adapter = make_adapter(
        _sized_table_client(
            table_id="nested_only",
            schema=[
                bigquery.SchemaField(
                    "payload",
                    "RECORD",
                    fields=[bigquery.SchemaField("tag", "STRING")],
                ),
                bigquery.SchemaField("labels", "STRING", mode="REPEATED"),
                bigquery.SchemaField("shape", "GEOGRAPHY"),
            ],
            num_rows=100_000,
        )
    )
    total, per_table = adapter.profile_estimate(["test-proj.shop.nested_only"])
    assert per_table["test-proj.shop.nested_only"] == 10 * MB
    assert total == 10 * MB


def _blob_fake_client():
    from fakes.bigquery import FakeBigQueryClient, FakeTable

    tables = [
        FakeTable(
            project="test-proj",
            dataset_id="raw",
            table_id="sessions",
            schema=[
                bigquery.SchemaField("id", "INTEGER"),
                bigquery.SchemaField("payload", "BYTES"),
            ],
            num_rows=100,
            num_bytes=5_000,
        ),
    ]
    return FakeBigQueryClient(project="test-proj", tables=tables)


def test_profile_estimate_excludes_blob_columns_by_default():
    client = _blob_fake_client()
    adapter = make_adapter(client)
    adapter.profile_estimate(["test-proj.raw.sessions"])
    dry_run_sql = next(c.sql for c in client.query_calls if c.dry_run)
    assert "`payload`" not in dry_run_sql


def test_profile_estimate_include_blobs_override_restores_the_column():
    client = _blob_fake_client()
    adapter = make_adapter(client)
    adapter.profile_estimate(
        ["test-proj.raw.sessions"],
        include_blobs={"test-proj.raw.sessions.payload"},
    )
    dry_run_sql = next(c.sql for c in client.query_calls if c.dry_run)
    assert "`payload`" in dry_run_sql


def test_exact_distinct_counts_degrade_when_budget_cannot_cover(fake_bq_client):
    fake_bq_client.row_resolver = lambda sql: [{"d_0": 100}]
    adapter = make_adapter(fake_bq_client, ceiling=100 * MB)
    # Consume nearly the whole budget so the escalation cannot fit.
    adapter.cost_gate.charge(100 * MB - 1_000)
    result = adapter.exact_distinct_counts("test-proj.shop.customers", ["id"])
    assert result == {}
    assert any(
        "escalation skipped" in note
        for note in adapter.table_notes("test-proj.shop.customers")
    )
    assert all(c.dry_run for c in fake_bq_client.query_calls)


def test_profile_never_counts_a_skipped_column_exactly(fake_bq_client):
    """A skipped type reports no distinct count, which the engine must not take
    for a column the catalog knows nothing about (#1050)."""

    from fakes.bigquery import FakeTable

    table = FakeTable(
        project="test-proj",
        dataset_id="shop",
        table_id="users",
        schema=[
            bigquery.SchemaField("id", "INTEGER"),
            bigquery.SchemaField("user_geom", "GEOGRAPHY"),
            bigquery.SchemaField("attrs", "JSON"),
            bigquery.SchemaField("labels", "STRING", mode="REPEATED"),
        ],
        num_rows=100,
        num_bytes=5_000,
    )
    fake_bq_client.tables[table.identifier] = table
    fake_bq_client.row_resolver = _aggregate_resolver
    adapter = make_adapter(fake_bq_client)
    columns = {c.name: c for c in profile(adapter, [table.identifier])[0].columns}
    for name in ("user_geom", "attrs"):
        assert columns[name].null_fraction == 0.0
        assert columns[name].distinct_count is None
    assert columns["labels"].distinct_count is None
    statements = " ".join(c.sql for c in fake_bq_client.query_calls if not c.dry_run)
    for name in ("user_geom", "attrs", "labels"):
        assert f"COUNT(DISTINCT `{name}`)" not in statements


def test_exact_distinct_counts_skips_nested_types(fake_bq_client):
    """exact_distinct_counts excludes nested and complex columns (#925)."""

    from fakes.bigquery import FakeTable

    table = FakeTable(
        project="test-proj",
        dataset_id="shop",
        table_id="users",
        schema=[
            bigquery.SchemaField("id", "INTEGER"),
            bigquery.SchemaField("user_geom", "GEOGRAPHY"),
            bigquery.SchemaField("attrs", "JSON"),
        ],
        num_rows=100,
        num_bytes=5_000,
    )
    fake_bq_client.tables[table.identifier] = table
    fake_bq_client.row_resolver = lambda sql: [{"d_0": 95}]
    adapter = make_adapter(fake_bq_client)
    counts = adapter.exact_distinct_counts(
        table.identifier, ["id", "user_geom", "attrs"]
    )
    assert counts == {"id": 95}
    statements = " ".join(c.sql for c in fake_bq_client.query_calls if not c.dry_run)
    assert "COUNT(DISTINCT `id`)" in statements
    assert "COUNT(DISTINCT `user_geom`)" not in statements
    assert "COUNT(DISTINCT `attrs`)" not in statements


def test_exact_distinct_counts_returns_empty_when_all_nested(fake_bq_client):
    """exact_distinct_counts returns empty without querying when all columns
    are nested (#925)."""

    from fakes.bigquery import FakeTable

    table = FakeTable(
        project="test-proj",
        dataset_id="shop",
        table_id="users",
        schema=[
            bigquery.SchemaField("user_geom", "GEOGRAPHY"),
            bigquery.SchemaField("attrs", "JSON"),
        ],
        num_rows=100,
        num_bytes=5_000,
    )
    fake_bq_client.tables[table.identifier] = table
    adapter = make_adapter(fake_bq_client)
    counts = adapter.exact_distinct_counts(table.identifier, ["user_geom", "attrs"])
    assert counts == {}
    assert not fake_bq_client.query_calls


def test_distinct_combination_counts_skips_nested_types(fake_bq_client):
    """distinct_combination_counts skips combinations containing nested
    columns (#925)."""

    from fakes.bigquery import FakeTable

    table = FakeTable(
        project="test-proj",
        dataset_id="shop",
        table_id="users",
        schema=[
            bigquery.SchemaField("id", "INTEGER"),
            bigquery.SchemaField("email", "STRING"),
            bigquery.SchemaField("user_geom", "GEOGRAPHY"),
        ],
        num_rows=100,
        num_bytes=5_000,
    )
    fake_bq_client.tables[table.identifier] = table
    fake_bq_client.row_resolver = lambda sql: [{"d_0": 90}]
    adapter = make_adapter(fake_bq_client)
    counts = adapter.distinct_combination_counts(
        table.identifier, [["id", "user_geom"], ["id", "email"]]
    )
    assert counts == {("id", "email"): 90}
    statements = " ".join(c.sql for c in fake_bq_client.query_calls if not c.dry_run)
    assert "`user_geom`" not in statements


def test_value_domain_counts_skips_nested_types(fake_bq_client):
    """value_domain_counts skips nested columns (#925)."""

    from fakes.bigquery import FakeTable

    table = FakeTable(
        project="test-proj",
        dataset_id="shop",
        table_id="users",
        schema=[
            bigquery.SchemaField("user_geom", "GEOGRAPHY"),
        ],
        num_rows=100,
        num_bytes=5_000,
    )
    fake_bq_client.tables[table.identifier] = table
    adapter = make_adapter(fake_bq_client)
    counts = adapter.value_domain_counts(table.identifier, ["user_geom"], limit=10)
    assert counts == {}
    assert not fake_bq_client.query_calls


def test_table_probe_skips_nested_types(fake_bq_client):
    """table_probe skips nested columns from distinct and combinations (#925)."""

    from fakes.bigquery import FakeTable

    table = FakeTable(
        project="test-proj",
        dataset_id="shop",
        table_id="users",
        schema=[
            bigquery.SchemaField("id", "INTEGER"),
            bigquery.SchemaField("user_geom", "GEOGRAPHY"),
        ],
        num_rows=100,
        num_bytes=5_000,
    )
    fake_bq_client.tables[table.identifier] = table
    fake_bq_client.row_resolver = lambda sql: [{"n_total": 100, "kd_0": 95}]
    adapter = make_adapter(fake_bq_client)
    probe = adapter.table_probe(
        table.identifier,
        distinct=["id", "user_geom"],
        combinations=[["id", "user_geom"]],
        null_columns=[],
    )
    assert probe is not None
    assert probe.distinct == {"id": 95}
    assert probe.combinations == {}


def test_profile_of_a_refused_batch_stays_metadata_only(fake_bq_client, monkeypatch):
    """A refused batch leaves every column with no count, none of them a column
    the catalog knows nothing about, so the exact pass has nothing to send."""

    from fakes.bigquery import FakeTable
    from google.api_core import exceptions as api_exceptions

    table = FakeTable(
        project="test-proj",
        dataset_id="shop",
        table_id="refused",
        schema=[bigquery.SchemaField("id", "INTEGER")],
        num_rows=100,
        num_bytes=5_000,
    )
    fake_bq_client.tables[table.identifier] = table
    plan = fake_bq_client.query

    def refuse_the_batch(sql, job_config=None, location=None):
        if "APPROX_COUNT_DISTINCT" in sql:
            raise api_exceptions.BadRequest("the batch is refused")
        return plan(sql, job_config=job_config, location=location)

    monkeypatch.setattr(fake_bq_client, "query", refuse_the_batch)
    fake_bq_client.row_resolver = lambda sql: [{"d_0": 100}]
    adapter = make_adapter(fake_bq_client)
    dataset = profile(adapter, [table.identifier])[0]
    assert dataset.columns[0].distinct_count is None
    assert any(
        "aggregate profiling failed and was skipped" in note
        for note in dataset.data_quality
    )
    assert not [c for c in fake_bq_client.query_calls if not c.dry_run]


def test_distinct_combination_counts_batch_into_one_guarded_statement(fake_bq_client):
    from exmergo_dex_core.guards.sql_guard import assert_select_only

    fake_bq_client.row_resolver = lambda sql: [{"d_0": 90, "d_1": 100}]
    adapter = make_adapter(fake_bq_client)
    counts = adapter.distinct_combination_counts(
        "test-proj.shop.customers", [["id", "email"], ["email", "id"]]
    )
    assert counts == {("id", "email"): 90, ("email", "id"): 100}
    billed = [c for c in fake_bq_client.query_calls if not c.dry_run]
    assert len(billed) == 1
    sql = billed[0].sql
    assert "SELECT DISTINCT" in sql
    assert assert_select_only(sql, dialect="bigquery") == sql
    assert adapter.distinct_combination_counts("test-proj.shop.customers", []) == {}


def test_distinct_combination_counts_degrade_when_budget_cannot_cover(fake_bq_client):
    adapter = make_adapter(fake_bq_client, ceiling=100 * MB)
    adapter.cost_gate.charge(100 * MB - 1_000)
    result = adapter.distinct_combination_counts(
        "test-proj.shop.customers", [["id", "email"]]
    )
    assert result == {}
    assert any(
        "composite-key probe skipped" in note
        for note in adapter.table_notes("test-proj.shop.customers")
    )
    assert all(c.dry_run for c in fake_bq_client.query_calls)


def test_distinct_combination_counts_stop_pricing_prefixes_at_the_billing_floor(
    fake_bq_client,
):
    """Narrowing the probe only buys something when it drops a referenced
    column, and nothing can price below the per-query minimum. A refusal
    already at that floor is final, so the search stops there: one dry run for
    five pairs, not one per prefix."""

    adapter = make_adapter(fake_bq_client, ceiling=100 * MB)
    adapter.cost_gate.charge(100 * MB - 1_000)
    pairs = [["id", "email"], ["email", "id"], ["id", "plan"], ["email", "plan"]]

    assert adapter.distinct_combination_counts("test-proj.shop.customers", pairs) == {}
    assert any(
        "composite-key probe skipped" in note
        for note in adapter.table_notes("test-proj.shop.customers")
    )
    assert all(c.dry_run for c in fake_bq_client.query_calls)
    assert len(fake_bq_client.query_calls) == 1


def test_value_domain_counts_batch_into_one_guarded_statement(fake_bq_client):
    from exmergo_dex_core.guards.sql_guard import assert_select_only

    fake_bq_client.row_resolver = lambda sql: [
        {
            "d_0": [{"v": "prod", "c": 60}, {"v": "dev", "c": 40}],
            "n_0": 2,
            "d_1": [{"v": "x", "c": 100}],
            "n_1": 1,
        }
    ]
    adapter = make_adapter(fake_bq_client)
    result = adapter.value_domain_counts(
        "test-proj.shop.customers", ["env_tier", "flag"], limit=25
    )
    assert result["env_tier"].values == [("prod", 60), ("dev", 40)]
    assert result["env_tier"].total_distinct == 2
    assert result["flag"].values == [("x", 100)]
    assert result["flag"].total_distinct == 1
    billed = [c for c in fake_bq_client.query_calls if not c.dry_run]
    assert len(billed) == 1
    sql = billed[0].sql
    assert "ARRAY_AGG" in sql
    assert assert_select_only(sql, dialect="bigquery") == sql
    assert adapter.value_domain_counts("test-proj.shop.customers", [], limit=25) == {}


def test_value_domain_counts_degrade_when_budget_cannot_cover(fake_bq_client):
    adapter = make_adapter(fake_bq_client, ceiling=100 * MB)
    adapter.cost_gate.charge(100 * MB - 1_000)
    result = adapter.value_domain_counts(
        "test-proj.shop.customers", ["env_tier"], limit=25
    )
    assert result == {}
    assert any(
        "value-domain probe skipped" in note
        for note in adapter.table_notes("test-proj.shop.customers")
    )
    assert all(c.dry_run for c in fake_bq_client.query_calls)


def test_sampling_kicks_in_above_the_threshold_and_voids_uniqueness(fake_bq_client):
    fake_bq_client.row_resolver = _aggregate_resolver
    adapter = make_adapter(
        fake_bq_client, target=BigQueryTarget(max_full_profile_bytes=10_000)
    )
    _meta, columns = adapter.table_metadata("test-proj.shop.events")
    aggs = adapter.column_aggregates(
        "test-proj.shop.events", columns, safe_min_max=set()
    )
    sql = next(c.sql for c in fake_bq_client.query_calls if not c.dry_run)
    assert "TABLESAMPLE SYSTEM" in sql
    assert all(a.is_unique is None for a in aggs)
    assert any(
        "block sample" in note for note in adapter.table_notes("test-proj.shop.events")
    )


# --- factory and dialect ----------------------------------------------------------


def test_get_adapter_wires_bigquery(fake_bq_client):
    gate = CostGate(
        paradigm=Paradigm.BYTES_SCANNED,
        ceiling=100 * MB,
        session_ceiling=None,
        session_spent=0.0,
        confirmed=True,
        connector="bigquery",
    )
    adapter = get_adapter(
        "bigquery",
        project="test-proj",
        cost_gate=gate,
        client=fake_bq_client,
    )
    assert adapter.name == "bigquery"
    adapter.close()
    assert fake_bq_client.closed is True


def test_get_dialect_resolves_without_clients():
    assert get_dialect("bigquery") == "bigquery"
    assert get_dialect("duckdb") == "duckdb"


def test_get_dialect_raises_on_an_unrecognized_connector():
    """A silent fallback to DuckDB here would misparse every subsequent SQL
    statement in the wrong dialect (issue #319: a hyphenated BigQuery project
    id reads as subtraction under the DuckDB dialect) while reporting a
    generic parse error that never names the real cause. Raising matches
    `get_adapter`'s existing convention for the same condition."""

    with pytest.raises(ValueError, match="unknown connector 'nonsense'"):
        get_dialect("nonsense")


# --- project resolution (connect.py) -----------------------------------------------


def test_project_resolution_order(tmp_path: Path):
    from exmergo_dex_core.connect import resolve_bigquery_project

    target = BigQueryTarget(project="explicit")
    env = {"GOOGLE_CLOUD_PROJECT": "from-env"}
    assert (
        resolve_bigquery_project(target, env, "from-adc", repo_root=tmp_path)
        == "explicit"
    )
    assert (
        resolve_bigquery_project(BigQueryTarget(), env, "from-adc", repo_root=tmp_path)
        == "from-env"
    )
    assert (
        resolve_bigquery_project(BigQueryTarget(), {}, "from-adc", repo_root=tmp_path)
        == "from-adc"
    )
    assert (
        resolve_bigquery_project(BigQueryTarget(), {}, None, repo_root=tmp_path) is None
    )


def test_project_falls_back_to_dbt_profiles(dbt_project_dir: Path):
    from exmergo_dex_core.connect import resolve_bigquery_project

    profiles = dbt_project_dir / "profiles.yml"
    profiles.write_text(
        "dex_test:\n"
        "  target: dev\n"
        "  outputs:\n"
        "    dev:\n"
        "      type: bigquery\n"
        "      method: oauth\n"
        "      project: from-dbt\n"
        "      dataset: dbt_dev\n",
        encoding="utf-8",
    )
    resolved = resolve_bigquery_project(
        BigQueryTarget(), {}, None, repo_root=dbt_project_dir.parent
    )
    assert resolved == "from-dbt"


def test_connect_test_parses_project_and_dataset_flags():
    # The first-attempt flags a user reaches for must not be rejected as
    # unrecognized args (the discoverability defect).
    from exmergo_dex_core.cli import _build_parser

    args = _build_parser().parse_args(
        [
            "connect",
            "test",
            "--connector",
            "bigquery",
            "--project",
            "p",
            "--dataset",
            "d1",
            "--dataset",
            "d2",
        ]
    )
    assert args.project == "p"
    assert args.dataset == ["d1", "d2"]


def test_project_and_dataset_flags_override_the_config_target(tmp_path, monkeypatch):
    from types import SimpleNamespace

    import exmergo_dex_core.connect as connect_mod

    captured: dict = {}
    monkeypatch.setattr(
        connect_mod, "_default_credentials", lambda: (None, None, "user")
    )

    def fake_get_adapter(name, **kwargs):
        captured.update(kwargs)
        captured["name"] = name
        return SimpleNamespace(name=name, close=lambda: None)

    monkeypatch.setattr(connect_mod, "get_adapter", fake_get_adapter)

    connect_mod.open_adapter(
        connector="bigquery",
        project="cli-proj",
        datasets=["ds_a", "ds_b"],
        repo_root=tmp_path,  # no .dex/config.yml here
        store=FilesystemStore(tmp_path),
    )
    assert captured["name"] == "bigquery"
    assert captured["project"] == "cli-proj"
    assert captured["target"].project == "cli-proj"
    assert captured["target"].datasets == ["ds_a", "ds_b"]


# --- scope resolution: an entry that names nothing is refused, not dropped ------------


def test_nonexistent_dataset_scope_is_refused_and_names_what_exists(fake_bq_client):
    """The cost-safety bug: a scope that resolves to nothing used to reach
    list_tables and die on a raw google NotFound, naming neither the fix nor the
    datasets that do exist."""

    adapter = make_adapter(
        fake_bq_client,
        target=BigQueryTarget(datasets=["no_such_dataset"]),
    )
    with pytest.raises(BigQueryConnectionError) as exc:
        adapter.list_objects()
    message = str(exc.value)
    assert "no_such_dataset" in message
    assert "shop" in message and "logs" in message  # the datasets that do exist
    assert "[from bigquery.datasets in .dex/config.yml]" in message
    assert fake_bq_client.query_calls == []


def test_scope_refusal_blames_the_flag_it_came_from(fake_bq_client):
    """`--dataset` and `--scope` both scope BigQuery, and narrow_target copies
    either one over the committed allowlist, so the adapter is told which."""

    adapter = make_adapter(
        fake_bq_client,
        target=BigQueryTarget(datasets=["nope"]),
        scope_origin="--dataset",
    )
    with pytest.raises(BigQueryConnectionError, match=r"\[from --dataset\]"):
        adapter.list_objects()


def test_a_table_shaped_scope_is_refused(fake_bq_client):
    adapter = make_adapter(
        fake_bq_client,
        target=BigQueryTarget(datasets=["test-proj.shop.customers"]),
    )
    with pytest.raises(BigQueryConnectionError, match="never a table"):
        adapter.list_objects()


def test_a_valid_scope_still_bounds_the_inventory(fake_bq_client):
    adapter = make_adapter(fake_bq_client, target=BigQueryTarget(datasets=["shop"]))
    assert [o.identifier for o in adapter.list_objects()] == [
        "test-proj.shop.customers",
        "test-proj.shop.events",
    ]
    assert fake_bq_client.query_calls == []


@pytest.mark.parametrize(
    ("name", "expected"),
    [
        ("test-proj.shop.customers", "test-proj.shop.customers"),
        ("shop.customers", "test-proj.shop.customers"),
        ("events", "test-proj.shop.events"),
        ("requests", None),
        ("nope", None),
    ],
)
def test_resolving_a_name_reads_the_table_listing_only(
    fake_bq_client, monkeypatch, name, expected
):
    """A name resolves from ``tables.list``; ``tables.get`` runs for no table
    (#2136). ``requests`` lives outside the configured dataset and is refused
    like an unknown name."""

    from exmergo_dex_core.errors import RequestError
    from exmergo_dex_core.explore.commands import _resolve_identifiers

    fetched: list[str] = []
    get_table = fake_bq_client.get_table

    def counting_get_table(ref):
        fetched.append(str(ref))
        return get_table(ref)

    monkeypatch.setattr(fake_bq_client, "get_table", counting_get_table)
    adapter = make_adapter(fake_bq_client, target=BigQueryTarget(datasets=["shop"]))
    if expected is None:
        with pytest.raises(
            RequestError, match=f"no object named '{name}' in this connection"
        ):
            _resolve_identifiers(adapter, [name])
    else:
        assert _resolve_identifiers(adapter, [name]) == [expected]
    assert fetched == []


def test_an_ambiguous_bare_name_is_refused_with_both_identifiers(fake_bq_client):
    from fakes.bigquery import FakeTable

    from exmergo_dex_core.errors import RequestError
    from exmergo_dex_core.explore.commands import _resolve_identifiers

    twin = FakeTable(
        project="test-proj",
        dataset_id="logs",
        table_id="customers",
        schema=[bigquery.SchemaField("id", "INTEGER")],
        num_rows=1,
        num_bytes=1,
    )
    fake_bq_client.tables[twin.identifier] = twin
    adapter = make_adapter(fake_bq_client)
    with pytest.raises(
        RequestError,
        match=re.escape(
            "'customers' is ambiguous: test-proj.logs.customers, "
            "test-proj.shop.customers; qualify it"
        ),
    ):
        _resolve_identifiers(adapter, ["customers"])


def test_an_adapter_without_a_names_listing_resolves_from_list_objects(fake_bq_client):
    """``list_identifiers`` is optional: an adapter a host supplies may lack it."""

    from exmergo_dex_core.explore.commands import _resolve_identifiers

    class HostAdapter:
        def __init__(self, inner: BigQueryAdapter) -> None:
            self.list_objects = inner.list_objects

    adapter = HostAdapter(make_adapter(fake_bq_client))
    assert _resolve_identifiers(adapter, ["requests"]) == ["test-proj.logs.requests"]


# --- the dev-target preflight (free) --------------------------------------------------


def test_a_missing_dev_dataset_is_reported_not_raised(fake_bq_client):
    """dbt-bigquery creates its dev dataset (CREATE SCHEMA IF NOT EXISTS), so an
    absent one is the normal state before a first build: the caller warns rather
    than refusing, unlike Snowflake and Databricks."""

    adapter = make_adapter(fake_bq_client)
    assert adapter.missing_dev_namespaces("dbt_dev") == [
        'dev_dataset "test-proj.dbt_dev"'
    ]
    assert fake_bq_client.query_calls == []


def test_an_existing_dev_dataset_is_fine(fake_bq_client):
    fake_bq_client.empty_datasets.add("test-proj.dbt_dev")
    adapter = make_adapter(fake_bq_client)
    assert adapter.missing_dev_namespaces("dbt_dev") == []
    assert fake_bq_client.query_calls == []


def test_an_unreachable_dev_project_is_raised(fake_bq_client):
    """What dbt cannot create for itself: it makes datasets, never projects. The
    listing that distinguishes the two is lazy in the real client, so a project
    that is merely never iterated would read as a healthy one."""

    adapter = make_adapter(fake_bq_client)
    with pytest.raises(BigQueryConnectionError) as exc:
        adapter.missing_dev_namespaces("no-such-project.dbt_dev")
    message = str(exc.value)
    assert "no-such-project" in message
    assert "dbt creates datasets but never projects" in message
    assert fake_bq_client.query_calls == []


def test_list_namespace_objects_lists_one_dataset_from_metadata(fake_bq_client):
    adapter = make_adapter(fake_bq_client)
    assert adapter.list_namespace_objects("shop") == ["customers", "events"]
    # Bare names qualify against the adapter's project; absence reads as empty.
    assert adapter.list_namespace_objects("not_there") == []
    assert fake_bq_client.query_calls == []


def test_an_external_table_with_a_composite_grain_scaffolds_the_right_tests(
    fake_bq_client,
):
    """Issue #375 named the wrong mechanism, and the real one is narrower.

    Its claim was that a zero row count stops candidate-key detection so
    `candidate_keys` comes back empty and the scaffold never emits a `unique`
    test. Verified live on BigQuery, that is not what happens: `is_unique` comes
    from the aggregate's own COUNT(*) rather than from the metadata, so
    single-column keys are found and their `unique` test is emitted. What a zero
    count really costs is the two probes that take the row count as an argument:
    the exact-distinct escalation, so every uniqueness verdict stays an
    approximation that nothing is allowed to draw a hard conclusion from, and the
    composite-key probe, so a table whose grain is a pair reports no grain at all
    and its staging model ships with no key test of any kind.
    """

    from fakes.bigquery import FakeTable

    from exmergo_dex_core.explore import profile as profile_mod
    from exmergo_dex_core.explore.relationships import candidate_keys
    from exmergo_dex_core.transform.scaffold import _model_yaml

    table = FakeTable(
        project="test-proj",
        dataset_id="shop",
        table_id="ext_order_items",
        schema=[
            bigquery.SchemaField("order_id", "INTEGER"),
            bigquery.SchemaField("line_number", "INTEGER"),
            bigquery.SchemaField("amount", "NUMERIC"),
        ],
        num_rows=0,
        num_bytes=0,
        table_type="EXTERNAL",
    )
    fake_bq_client.tables[table.identifier] = table

    # Six rows over four orders: (order_id, line_number) is the only grain, and
    # no single column comes close, which is the shape whose grain went missing.
    def rows(sql: str) -> list[dict]:
        if "ARRAY_AGG" in sql:  # the value-domain probe
            row: dict = {}
            for i in range(3):
                row[f"d_{i}"] = []
                row[f"n_{i}"] = 6
            return [row]
        if "SELECT DISTINCT" in sql:  # the composite-combination probe
            # Answer every alias the statement actually asked for, keyed by the
            # pair it names. Several candidate pairs ride in one call, and a
            # resolver hard-coding `d_0` turns one more of them into a KeyError
            # out of the profiler rather than a readable assertion.
            counts = {}
            for i, cols in enumerate(re.findall(r"SELECT DISTINCT (.+?) FROM", sql)):
                pair = tuple(c.strip().strip("`") for c in cols.split(","))
                # Only the parent-plus-line pair covers all six rows.
                counts[f"d_{i}"] = 6 if pair == ("order_id", "line_number") else 5
            return [counts]
        if "COUNT(DISTINCT" in sql:  # the exact-distinct escalation
            return [{"d_0": 6}]
        aggregate = {"n_total": 6}
        for i, distinct in enumerate((4, 2, 4)):
            aggregate[f"nn_{i}"] = 6
            aggregate[f"nd_{i}"] = distinct
            aggregate[f"mn_{i}"] = 1
            aggregate[f"mx_{i}"] = 100
        return [aggregate]

    fake_bq_client.row_resolver = rows
    adapter = make_adapter(fake_bq_client, ceiling=500 * MB)
    datasets = profile_mod.profile(adapter, [table.identifier])
    dataset = datasets[0]

    assert dataset.row_count == 6  # from the aggregate, not the metadata
    assert "empty table (no rows)" not in dataset.data_quality
    # The composite probe ran, so the pair is proven and reported as the grain.
    assert [list(k) for k in dataset.composite_keys] == [["order_id", "line_number"]]
    keys = candidate_keys(dataset)
    assert keys[0] == ["order_id", "line_number"]

    dataset.candidate_keys = keys
    yaml_text = _model_yaml(dataset)
    # A composite key means not_null on each member and no column-level unique,
    # which is the test suite a lakehouse staging model should ship with.
    assert "unique" not in yaml_text
    assert (
        yaml_text.count(
            "data_tests: [{not_null: {config: {meta: {disable_test_samples: true}}}}]"
        )
        == 3
    )


# --- a warehouse that changes mid-command, and the dev target ----------------------


def _identifiers(adapter) -> list[str]:
    return [o.identifier for o in adapter.list_objects()]


def _dev_table(dataset: str = "dbt_dev", num_rows: int = 4):
    from fakes.bigquery import FakeTable
    from google.cloud import bigquery

    return FakeTable(
        project="test-proj",
        dataset_id=dataset,
        table_id="dim_customers",
        schema=[bigquery.SchemaField("id", "INTEGER")],
        num_rows=num_rows,
        num_bytes=1_000,
    )


def test_forgetting_metadata_fetches_what_was_written_since(fake_bq_client):
    """Table facts are cached per command, so a table dbt rebuilt reads its new
    row count only once the build says the warehouse changed."""

    adapter = make_adapter(fake_bq_client, target=BigQueryTarget(datasets=["shop"]))
    rows = {o.identifier: o.row_count for o in adapter.list_objects()}
    assert rows["test-proj.shop.customers"] == 100
    # dbt replaces the table, so the fake gets a new object rather than a
    # mutated one (the fake serves its own objects, which a cache would share).
    rebuilt = dataclasses.replace(
        fake_bq_client.tables["test-proj.shop.customers"], num_rows=150
    )
    fake_bq_client.tables["test-proj.shop.customers"] = rebuilt
    assert {o.identifier: o.row_count for o in adapter.list_objects()} == rows

    adapter.forget_metadata()
    refreshed = {o.identifier: o.row_count for o in adapter.list_objects()}
    assert refreshed["test-proj.shop.customers"] == 150


def test_a_dev_dataset_that_does_not_exist_yet_reads_as_empty(fake_bq_client):
    """dbt-bigquery creates its dev dataset. A build that wrote nothing into it
    (every model in a custom schema) never creates it at all, and the sweep
    that lists after that build must read it as empty rather than raise."""

    adapter = make_adapter(fake_bq_client, target=BigQueryTarget(datasets=["shop"]))
    adapter.read_dev_target("dbt_dev")
    assert _identifiers(adapter) == [
        "test-proj.shop.customers",
        "test-proj.shop.events",
    ]

    fake_bq_client.tables["test-proj.dbt_dev.dim_customers"] = _dev_table()
    adapter.forget_metadata()
    assert "test-proj.dbt_dev.dim_customers" in _identifiers(adapter)
    assert fake_bq_client.query_calls == []


def test_a_committed_dataset_that_names_nothing_is_still_refused(fake_bq_client):
    adapter = make_adapter(fake_bq_client, target=BigQueryTarget(datasets=["gone"]))
    adapter.read_dev_target("dbt_dev")
    with pytest.raises(BigQueryConnectionError, match="does not exist"):
        adapter.list_objects()


def _capped_gate(cap: float, *, session_ceiling: float | None = None):
    """The gate a capped process builds for BigQuery (#787)."""

    from exmergo_dex_core.config import Budget, DexConfig
    from exmergo_dex_core.connect import new_cost_gate
    from exmergo_dex_core.session_cap import SessionCeilingCap
    from exmergo_dex_core.storage import MemoryStore

    config = DexConfig(
        connector="bigquery",
        budget=Budget(ceiling=1_000 * MB, session_ceiling=session_ceiling),
    ).with_session_ceiling_cap(SessionCeilingCap(cap, "environment"))
    return new_cost_gate(
        "bigquery", config, MemoryStore(), confirmed=True, command="explore query"
    )


def test_a_host_cap_refuses_a_scan_over_it_before_any_job(fake_bq_client):
    fake_bq_client.tables["test-proj.shop.customers"].num_bytes = 400 * MB
    adapter = make_adapter(fake_bq_client)
    adapter.cost_gate = _capped_gate(100 * MB, session_ceiling=100_000 * MB)
    sql = "SELECT COUNT(*) FROM `test-proj`.`shop`.`customers`"
    with pytest.raises(OverCeilingError, match="DEX_SESSION_CEILING_CAP"):
        adapter.cost_gate.preflight_command(adapter.query_estimate(sql))
    assert [c for c in fake_bq_client.query_calls if not c.dry_run] == []


def test_a_host_cap_bounds_maximum_bytes_billed(fake_bq_client):
    fake_bq_client.tables["test-proj.shop.customers"].num_bytes = 160 * MB
    adapter = make_adapter(fake_bq_client)
    adapter.cost_gate = _capped_gate(300 * MB)
    sql = "SELECT COUNT(*) FROM `test-proj`.`shop`.`customers`"
    adapter.cost_gate.preflight_command(adapter.query_estimate(sql))
    adapter.run_query(sql, max_rows=10, timeout_seconds=30)
    for call in (c for c in fake_bq_client.query_calls if not c.dry_run):
        # Never the 1,000 MB per-command ceiling: the capped day is the bound.
        assert call.job_config.maximum_bytes_billed <= 300 * MB


def test_bigquery_in_scope_respects_datasets_and_project(fake_bq_client):
    """#984: a bigquery namespace is in scope if it matches the project and
    falls inside the configured datasets (or all datasets if unrestricted)."""

    adapter = make_adapter(fake_bq_client)
    assert adapter.in_scope("test-proj.shop") is True
    assert adapter.in_scope("test-proj.legacy") is True
    assert adapter.in_scope("other-proj.shop") is False

    scoped = make_adapter(fake_bq_client, target=BigQueryTarget(datasets=["shop"]))
    assert scoped.in_scope("test-proj.shop") is True
    assert scoped.in_scope("test-proj.legacy") is False


def test_bigquery_in_scope_with_a_domain_scoped_project(fake_bq_client):
    """#2229: a domain-scoped project name holds a dot
    (``example.com:shop``), so with no datasets set the whole project name
    is matched, not just up to the first dot."""

    adapter = make_adapter(fake_bq_client)
    adapter.project = "example.com:shop"
    assert adapter.in_scope("example.com:shop.raw") is True
    assert adapter.in_scope("example.com:shop2.raw") is False


def test_bigquery_listing_covered_is_the_read_dataset_set(fake_bq_client):
    """#1661: coverage names the datasets the listing read, in warehouse
    spelling — a dataset the caller can no longer see is not covered, and
    neither is one that differs only in case."""

    adapter = make_adapter(fake_bq_client)
    assert adapter.listing_covered("test-proj.shop") is True
    assert adapter.listing_covered("shop") is True
    assert adapter.listing_covered("test-proj.logs") is True
    assert adapter.listing_covered("test-proj.hidden") is False
    assert adapter.listing_covered("test-proj.Shop") is False


def test_the_snapshot_listing_reads_names_and_not_each_table(fake_bq_client):
    """Deciding what is gone needs only names (#2136): the snapshot's listing
    asks BigQuery for the table names, so a 300-table dataset costs one
    ``tables.list`` and no ``tables.get`` at all. The old path called
    ``tables.get`` once per table, one after another, and a single table that
    could not be read took the whole listing with it."""

    from fakes.bigquery import FakeTable

    from exmergo_dex_core.maintain import stale_profiles

    wide = list(fake_bq_client.tables.values()) + [
        FakeTable(
            project="test-proj",
            dataset_id="shop",
            table_id=f"filler_{index:03d}",
            schema=[],
            num_rows=1,
            num_bytes=1,
        )
        for index in range(297)
    ]
    fake_bq_client.tables = {table.identifier: table for table in wide}
    fake_bq_client.empty_datasets = set()

    adapter = make_adapter(fake_bq_client)
    listing, reason = stale_profiles.scope_listing(adapter)
    assert reason is None
    assert listing is not None and len(listing) == 300
    assert "test-proj.shop.customers" in listing
    assert fake_bq_client.get_table_calls == []

    # The path it replaces: one ``tables.get`` per table.
    adapter.list_objects()
    assert len(fake_bq_client.get_table_calls) == 300


def test_the_snapshot_listing_survives_one_unreadable_table(fake_bq_client):
    """One table that cannot be read does not take the listing with it: the
    names are enough, so the other relations are still decidable. Where the
    listing read each table's metadata, that one failure settled nothing."""

    from google.api_core import exceptions as api_exceptions

    from exmergo_dex_core.maintain import stale_profiles

    def unreadable(ref: str):
        fake_bq_client.get_table_calls.append(str(ref))
        raise api_exceptions.NotFound(f"table not found: {ref}")

    fake_bq_client.get_table = unreadable

    adapter = make_adapter(fake_bq_client)
    listing, reason = stale_profiles.scope_listing(adapter)
    assert reason is None
    assert listing is not None
    assert "test-proj.shop.customers" in listing
    assert fake_bq_client.get_table_calls == []
