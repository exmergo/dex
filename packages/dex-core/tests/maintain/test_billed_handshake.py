"""The per-axis cost model on a billed connector: schema and volume stay free,
grain (and check's scanning phase) goes through the confirm handshake, and the
free phase of a two-phase command completes before any confirmation."""

from __future__ import annotations

import argparse
import json
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

pytest.importorskip("google.cloud.bigquery")

from exmergo_dex_core.adapters.bigquery import BigQueryAdapter
from exmergo_dex_core.cache import CacheProvenance, ColumnProfile, Dataset, DexCache
from exmergo_dex_core.cli import dispatch
from exmergo_dex_core.config import BigQueryTarget, DexConfig
from exmergo_dex_core.engine import DexEngine
from exmergo_dex_core.envelope import Paradigm
from exmergo_dex_core.guards.cost_guard import (
    CeilingRequiredError,
    CostGate,
    OverCeilingError,
)
from exmergo_dex_core.maintain.snapshot import Snapshot, WarehouseBaseline
from exmergo_dex_core.storage import FilesystemStore

MB = 1024 * 1024


def _aggregate_response(sql: str, *, distinct: int = 100) -> list[dict]:
    """Return the aggregate aliases a real profile query asks the fake for."""

    # `kd_0` is the same key's count read from a batched probe (#275).
    row = {"d_0": distinct, "kd_0": distinct}
    if "n_total" in sql:
        row["n_total"] = 100
        for index in range(32):
            row[f"nn_{index}"] = 100
            row[f"nd_{index}"] = 100
    return [row]


def _adapter(fake_bq_client, *, confirmed: bool, budget: float | None, record=None):
    gate = CostGate(
        paradigm=Paradigm.BYTES_SCANNED,
        ceiling=budget,
        session_ceiling=None,
        session_spent=0.0,
        confirmed=confirmed,
        connector="bigquery",
        command="maintain",
        record=record,
    )
    return BigQueryAdapter(
        project="test-proj",
        cost_gate=gate,
        target=BigQueryTarget(),
        client=fake_bq_client,
        principal_type="user",
    )


def _args(tmp_path: Path, subcommand: str, **extra) -> argparse.Namespace:
    base = {
        "connector": "bigquery",
        "path": None,
        "repo_root": str(tmp_path),
        "confirm": False,
        "budget": None,
        "group": "maintain",
        "subcommand": subcommand,
        "objects": [],
    }
    base.update(extra)
    return argparse.Namespace(**base)


@pytest.fixture
def route_adapter(monkeypatch):
    """Route the engine's one adapter funnel at a prebuilt adapter, reading the
    confirm/budget settings off the engine the way connect.py would off config."""

    def install(fake_client, record=None):
        def opener(self, command=None, *, budget=None, confirmed=None, **kwargs):
            return _adapter(
                fake_client,
                confirmed=self.confirmed if confirmed is None else confirmed,
                budget=self.budget if budget is None else budget,
                record=record,
            )

        monkeypatch.setattr(DexEngine, "_adapter", opener)

    return install


def _engine(tmp_path: Path, **extra) -> DexEngine:
    return DexEngine(
        connector="bigquery",
        repo_root=str(tmp_path),
        store=FilesystemStore(tmp_path),
        config=DexConfig(connector="bigquery"),
        confirmed=extra.get("confirm", False),
        budget=extra.get("budget"),
    )


def _dispatch(tmp_path: Path, subcommand: str, **extra):
    """One command through the real router, which is where an unmet confirmation
    becomes a needs_confirmation envelope."""

    return dispatch(_args(tmp_path, subcommand, **extra), _engine(tmp_path, **extra))


def _run(tmp_path: Path, subcommand: str, **extra):
    """The run function itself, for the refusals that must stay exceptions:
    over-ceiling and no-ceiling are not confirmable, so they never reach the
    envelope layer."""

    from exmergo_dex_core.maintain import commands as maintain_cmds

    fn = {"grain": maintain_cmds.grain_drift, "check": maintain_cmds.check}[subcommand]
    return fn(_engine(tmp_path, **extra))


def _seed_snapshot(tmp_path: Path, *, extra_baseline_column: bool = False) -> None:
    """A BigQuery-shaped baseline: customers with a proven unique key (the
    grain target), optionally with a column the fake's current schema lacks
    (an induced schema drift)."""

    columns = [
        ColumnProfile(
            name="id",
            data_type="INTEGER",
            nullable=False,
            null_fraction=0.0,
            distinct_count=100,
            distinct_count_exact=True,
            is_unique=True,
        ),
        ColumnProfile(name="email", data_type="STRING"),
    ]
    if extra_baseline_column:
        columns.append(ColumnProfile(name="phone", data_type="STRING"))
    now = datetime.now(UTC).isoformat()
    FilesystemStore(tmp_path).save_snapshot(
        Snapshot(
            created_at=now,
            connector="bigquery",
            warehouse=WarehouseBaseline(
                datasets=[
                    Dataset(
                        identifier="test-proj.shop.customers",
                        row_count=100,
                        byte_size=5_000,
                        columns=columns,
                        candidate_keys=[["id"]],
                        grain=["id"],
                        profiled_at=now,
                    )
                ]
            ),
            warehouse_from="cache",
        )
    )


def test_schema_and_volume_run_free_on_bigquery(
    fake_bq_client, route_adapter, tmp_path
):
    _seed_snapshot(tmp_path, extra_baseline_column=True)
    route_adapter(fake_bq_client)

    envelope = _dispatch(tmp_path, "schema")
    assert envelope.status.value == "ok"
    dropped = [f for f in envelope.data["findings"] if f["code"] == "column_dropped"]
    assert dropped and dropped[0]["column"] == "phone"
    # Structural detection is metadata-only: not even a dry-run job was issued.
    assert fake_bq_client.query_calls == []

    envelope = _dispatch(tmp_path, "volume")
    assert envelope.status.value == "ok"
    assert fake_bq_client.query_calls == []


def test_unconfirmed_grain_returns_the_dry_run_estimate(
    fake_bq_client, route_adapter, tmp_path
):
    _seed_snapshot(tmp_path)
    route_adapter(fake_bq_client)

    envelope = _dispatch(tmp_path, "grain")
    assert envelope.status.value == "needs_confirmation"
    assert envelope.cost.paradigm is Paradigm.BYTES_SCANNED
    # The null-fraction survey and the distinct-count check are one statement
    # over the table (#275), so the quote is one per-query floor. It used to be
    # two floors plus a profile's escalation reserve, which this survey never
    # escalates into.
    assert envelope.cost.estimate == 10 * MB
    assert envelope.data["per_table_bytes"] == {"test-proj.shop.customers": 10 * MB}
    assert "--confirm" in envelope.data["hint"]
    assert all(c.dry_run for c in fake_bq_client.query_calls)


def test_confirmed_grain_scans_within_budget_and_ledgers(
    fake_bq_client, route_adapter, tmp_path
):
    _seed_snapshot(tmp_path)
    entries: list[dict] = []
    fake_bq_client.row_resolver = lambda sql: _aggregate_response(sql, distinct=90)
    route_adapter(fake_bq_client, record=entries.append)

    envelope = _dispatch(tmp_path, "grain", confirm=True, budget=float(100 * MB))
    assert envelope.status.value == "ok"
    finding = envelope.data["findings"][0]
    assert finding["code"] == "key_lost_uniqueness"
    assert finding["data"]["distinct_count"] == 90
    assert finding["data"]["row_count"] == 100
    # One statement settles both the key and the null-fraction scan (#275).
    assert envelope.data["spend"]["bytes_billed"] == 5_000
    assert [e["billed_bytes"] for e in entries] == [5_000]
    # The command estimate and the adapter's per-statement charge are free
    # dry-runs; the combined scan executes after confirmation.
    dry_runs = [call.dry_run for call in fake_bq_client.query_calls]
    assert any(not dry_run for dry_run in dry_runs)
    assert any(dry_run for dry_run in dry_runs)


def test_confirmed_grain_without_a_budget_is_refused(
    fake_bq_client, route_adapter, tmp_path
):
    _seed_snapshot(tmp_path)
    route_adapter(fake_bq_client)
    with pytest.raises(CeilingRequiredError):
        _run(tmp_path, "grain", confirm=True)
    assert all(c.dry_run for c in fake_bq_client.query_calls)


def test_over_ceiling_grain_cannot_be_confirmed_through(
    fake_bq_client, route_adapter, tmp_path
):
    _seed_snapshot(tmp_path)
    route_adapter(fake_bq_client)
    with pytest.raises(OverCeilingError):
        _run(tmp_path, "grain", confirm=True, budget=1_000.0)
    assert all(c.dry_run for c in fake_bq_client.query_calls)


#: The Elementary package's dataset, beside the project's: three of its tables,
#: one an anchor, is the signature that recognises them (#1311).
ELEMENTARY_DATASET = "test-proj.shop_elementary"
ELEMENTARY_TABLES = ("dbt_invocations", "dbt_run_results", "elementary_test_results")


def _add_elementary_package(fake_bq_client, tmp_path: Path) -> list[str]:
    """The package's tables in the warehouse and in the baseline, each with a
    proven unique key, so a grain run that did not leave them out would plan a
    scan on every one."""

    from fakes.bigquery import FakeTable
    from google.cloud import bigquery

    identifiers = []
    store = FilesystemStore(tmp_path)
    snap = store.load_snapshot()
    for name in ELEMENTARY_TABLES:
        table = FakeTable(
            project="test-proj",
            dataset_id="shop_elementary",
            table_id=name,
            schema=[bigquery.SchemaField("id", "INTEGER", mode="REQUIRED")],
            num_rows=100,
            num_bytes=5_000,
        )
        fake_bq_client.tables[table.identifier] = table
        identifiers.append(table.identifier)
        snap.warehouse.datasets.append(
            Dataset(
                identifier=table.identifier,
                row_count=100,
                byte_size=5_000,
                columns=[
                    ColumnProfile(
                        name="id",
                        data_type="INTEGER",
                        nullable=False,
                        distinct_count=100,
                        distinct_count_exact=True,
                        is_unique=True,
                    )
                ],
                candidate_keys=[["id"]],
                grain=["id"],
                profiled_at=snap.created_at,
            )
        )
    store.save_snapshot(snap)
    return sorted(identifiers)


def test_grain_s_cost_ask_carries_what_it_leaves_out(
    fake_bq_client, route_adapter, tmp_path
):
    """The ask is the answer an unconfirmed ``maintain grain`` gives, so it
    carries ``data.excluded`` and its note as the settled result does (#1690).
    The estimate already prices none of the package's tables."""

    _seed_snapshot(tmp_path)
    package = _add_elementary_package(fake_bq_client, tmp_path)
    route_adapter(fake_bq_client)

    envelope = _dispatch(tmp_path, "grain")
    assert envelope.status.value == "needs_confirmation", envelope
    assert envelope.data["per_table_bytes"] == {"test-proj.shop.customers": 10 * MB}
    assert envelope.data["excluded"] == {
        "count": len(package),
        "reason": "elementary",
        "by_namespace": [{"namespace": ELEMENTARY_DATASET, "count": len(package)}],
        "objects": package,
        "elided": 0,
        "elided_namespaces": 0,
    }
    [note] = [n for n in envelope.data["notes"] if "Elementary" in n]
    assert f"left {len(package)} table(s)" in note
    assert "`maintain grain`" in note and "--include-elementary" in note
    # The hint the ask is answered with is still the cost ask's own.
    assert "--confirm" in envelope.data["hint"]
    assert all(c.dry_run for c in fake_bq_client.query_calls)


def test_grain_s_cost_ask_with_the_package_included_leaves_nothing_out(
    fake_bq_client, route_adapter, tmp_path
):
    """The other arm: with ``--include-elementary`` the package's tables are
    priced with the rest, and the block is there with ``count: 0`` and no note,
    as the settled result reports it."""

    _seed_snapshot(tmp_path)
    package = _add_elementary_package(fake_bq_client, tmp_path)
    route_adapter(fake_bq_client)

    envelope = _dispatch(tmp_path, "grain", include_elementary=True)
    assert envelope.status.value == "needs_confirmation", envelope
    assert set(package) <= set(envelope.data["per_table_bytes"])
    assert envelope.data["excluded"]["count"] == 0
    assert envelope.data["excluded"]["reason"] is None
    assert not any("Elementary" in n for n in envelope.data.get("notes", []))


def test_unconfirmed_check_answers_and_offers(fake_bq_client, route_adapter, tmp_path):
    """The free axes are the answer, not a pending charge.

    An unconfirmed `check` completed three of four axes and spent nothing, so it
    reports `ok`. The scanning axes are work the caller never asked for, and they
    come back as an offer: gating the whole response behind confirming them would
    train a caller to confirm what costs nothing.
    """

    _seed_snapshot(tmp_path, extra_baseline_column=True)
    route_adapter(fake_bq_client)

    envelope = _dispatch(tmp_path, "check")
    assert envelope.status.value == "ok"
    codes = {f["code"] for f in envelope.data["findings"]}
    assert "column_dropped" in codes

    offer = envelope.data["offer"]
    # The offer prices the aggregate null-fraction scan alongside the
    # distinct-count check: one paid half, both scans, one statement (#275).
    assert offer["estimated_bytes"] == 10 * MB
    # What did not run has to be nameable, now that the status no longer says so.
    assert offer["axes"] == ["grain"]
    assert envelope.data["axes_run"] == ["schema", "volume"]
    assert any("final" in note for note in offer["notes"])
    # An `ok` must never carry the estimate where a reader looks for what a run
    # cost; the offer is the only place that number lives.
    assert envelope.cost.estimate is None
    assert all(c.dry_run for c in fake_bq_client.query_calls)

    # The free axes are already persisted for reconcile; grain waits.
    report = FilesystemStore(tmp_path).load_drift()
    assert "schema" in report.axes and "grain" not in report.axes


def test_confirmed_check_completes_the_scanning_axes(
    fake_bq_client, route_adapter, tmp_path
):
    _seed_snapshot(tmp_path)
    fake_bq_client.row_resolver = _aggregate_response
    route_adapter(fake_bq_client)

    envelope = _dispatch(tmp_path, "check", confirm=True, budget=float(100 * MB))
    assert envelope.status.value == "ok"
    assert envelope.data["axes"]["grain"]["finding_count"] == 0
    report = FilesystemStore(tmp_path).load_drift()
    assert {"schema", "volume", "grain"} <= set(report.axes)


def _seed_two_keyed_tables(tmp_path: Path) -> None:
    now = datetime.now(UTC).isoformat()

    def keyed(identifier: str, rows: int, byte_size: int) -> Dataset:
        return Dataset(
            identifier=identifier,
            row_count=rows,
            byte_size=byte_size,
            columns=[
                ColumnProfile(
                    name="id",
                    data_type="INTEGER",
                    nullable=False,
                    null_fraction=0.0,
                    distinct_count=rows,
                    distinct_count_exact=True,
                    is_unique=True,
                )
            ],
            candidate_keys=[["id"]],
            grain=["id"],
            profiled_at=now,
        )

    FilesystemStore(tmp_path).save_snapshot(
        Snapshot(
            created_at=now,
            connector="bigquery",
            warehouse=WarehouseBaseline(
                datasets=[
                    keyed("test-proj.shop.customers", 100, 5_000),
                    keyed("test-proj.shop.events", 1_000, 50_000),
                ]
            ),
            warehouse_from="cache",
        )
    )


def test_check_fanout_estimate_reflects_per_query_floor(
    fake_bq_client, route_adapter, tmp_path
):
    """A fan-out check over two tables estimates the per-query floors, not the
    few KB of raw scan; confirming with exactly that budget then runs without
    the per-statement floor rejecting a statement (the reject-ladder the
    estimate used to cause). Each table's probes are one statement (#275), so
    the floor is paid once per table rather than once per probe."""

    _seed_two_keyed_tables(tmp_path)
    route_adapter(fake_bq_client)

    unconfirmed = _dispatch(tmp_path, "check")
    assert unconfirmed.status.value == "ok"
    assert unconfirmed.data["offer"]["estimated_bytes"] == 20 * MB

    fake_bq_client.row_resolver = _aggregate_response
    route_adapter(fake_bq_client)
    confirmed = _dispatch(
        tmp_path,
        "check",
        confirm=True,
        budget=float(unconfirmed.data["offer"]["estimated_bytes"]),
    )
    assert confirmed.status.value == "ok"
    # The completed sweep has nothing left to offer, so the key is absent
    # entirely rather than present and empty.
    assert "offer" not in confirmed.data


def test_the_offer_carries_the_same_caveats_as_the_settled_answer(
    fake_bq_client, route_adapter, tmp_path
):
    """A baseline that may be wrong bounds the free findings too.

    The unconfirmed call is the one a maintenance session opens with, so it is
    the last place a caveat about the baseline should go missing. It used to:
    the confirmation branch built its result without the baseline warnings the
    settled branch adds, which silently dropped the "your baseline is stale"
    line from the only response most sessions ever read.
    """

    _seed_snapshot(tmp_path, extra_baseline_column=True)
    store = FilesystemStore(tmp_path)
    snap = store.load_snapshot()
    later = datetime.fromisoformat(snap.created_at) + timedelta(hours=1)
    store.save_cache(
        DexCache(
            datasets=[],
            provenance=CacheProvenance(
                connector="bigquery", updated_at=later.isoformat()
            ),
        )
    )
    route_adapter(fake_bq_client)

    unconfirmed = _dispatch(tmp_path, "check")
    assert unconfirmed.status.value == "ok"
    assert "offer" in unconfirmed.data
    assert [w for w in unconfirmed.warnings if "newer than the drift baseline" in w]

    fake_bq_client.row_resolver = _aggregate_response
    route_adapter(fake_bq_client)
    confirmed = _dispatch(
        tmp_path,
        "check",
        confirm=True,
        budget=float(unconfirmed.data["offer"]["estimated_bytes"]),
    )
    stale = "newer than the drift baseline"
    assert [w for w in confirmed.warnings if stale in w] == [
        w for w in unconfirmed.warnings if stale in w
    ]


def test_volume_names_an_external_table_it_could_not_compare(
    fake_bq_client, route_adapter, tmp_path
):
    """Issue #375's downstream half: an external table's row count is unknown to
    free metadata, so this axis has nothing to diff and says so.

    The baseline holds a real count because the object was profiled once, which is
    exactly why the silence was misleading: an absent finding on an object a
    reader knows was mapped reads as "checked, and nothing moved". The axis stays
    free, so it names the object rather than buying a count for it.
    """

    from fakes.bigquery import FakeTable
    from google.cloud import bigquery

    now = datetime.now(UTC).isoformat()
    FilesystemStore(tmp_path).save_snapshot(
        Snapshot(
            created_at=now,
            connector="bigquery",
            warehouse=WarehouseBaseline(
                datasets=[
                    Dataset(
                        identifier="test-proj.shop.ext_orders",
                        row_count=500,
                        columns=[ColumnProfile(name="id", data_type="INTEGER")],
                        profiled_at=now,
                    )
                ]
            ),
            warehouse_from="cache",
        )
    )
    external = FakeTable(
        project="test-proj",
        dataset_id="shop",
        table_id="ext_orders",
        schema=[bigquery.SchemaField("id", "INTEGER")],
        num_rows=0,
        num_bytes=0,
        table_type="EXTERNAL",
    )
    fake_bq_client.tables = {external.identifier: external}
    route_adapter(fake_bq_client)

    envelope = _dispatch(tmp_path, "volume")
    assert envelope.status.value == "ok"
    assert envelope.data["finding_count"] == 0
    assert any(
        "ext_orders" in w and "volume was not compared" in w for w in envelope.warnings
    ), envelope.warnings
    # Free, as this axis always is: naming what it skipped costs no query.
    assert fake_bq_client.query_calls == []


# --- row population on a metered connector (#226) -------------------------------
#
# BigQuery keeps a stored row count for a base table and none at all for a view,
# which is what dbt's default materialization produces. So the two halves of the
# same finding class sit on opposite sides of the free/gated split, and this is
# where that split is held: the metadata half always answers, the counting half
# is priced and offered, never taken.


def _seed_verify_project(tmp_path: Path, monkeypatch) -> None:
    """A dbt project whose one model is a view over `customers` that inner-joins
    `events`, plus a compiled manifest for it. The compile check is faked to a
    pass, as in the verify suite: dbt itself is not what these assert."""

    from exmergo_dex_core.maintain import verify as verify_mod

    monkeypatch.setattr(
        verify_mod,
        "shadow_parse",
        lambda *a, **k: {
            "available": True,
            "reason": None,
            "success": True,
            "messages": [],
        },
    )
    (tmp_path / "dbt_project.yml").write_text(
        'name: shop\nversion: "1.0.0"\nprofile: shop\nmodel-paths: ["models"]\n',
        encoding="utf-8",
    )
    (tmp_path / "models").mkdir(exist_ok=True)
    target = tmp_path / "target"
    target.mkdir(exist_ok=True)
    (target / "manifest.json").write_text(
        json.dumps(
            {
                "nodes": {
                    "model.shop.mart_customers": {
                        "name": "mart_customers",
                        "resource_type": "model",
                        "relation_name": "`test-proj`.`shop`.`mart_customers`",
                        "config": {"materialized": "view"},
                        "compiled_code": (
                            "select c.id from `test-proj`.`shop`.`customers` c "
                            "inner join `test-proj`.`shop`.`events` e "
                            "on c.id = e.id"
                        ),
                    }
                },
                "sources": {},
            }
        ),
        encoding="utf-8",
    )


def _client_with_a_view(fake_bq_client):
    """The standard fake plus a view, which BigQuery keeps no row count for."""

    from fakes.bigquery import FakeTable

    view = FakeTable(
        project="test-proj",
        dataset_id="shop",
        table_id="mart_customers",
        schema=list(fake_bq_client.tables["test-proj.shop.customers"].schema),
        num_rows=0,
        num_bytes=0,
        table_type="VIEW",
    )
    fake_bq_client.tables[view.identifier] = view
    return fake_bq_client


def _row_and_probe_resolver(row_count: int):
    """A ``row_resolver`` answering every query shape a confirmed `maintain
    verify` run can now issue (#228, #849, #857): the row-count aggregate this
    suite already exercised, the join coverage probe and NULL count alongside
    it, the grain heuristic's aggregate scan (which rides COUNT(*) along, so its row
    carries ``n_total`` plus one non-null and one distinct count per column),
    and the exact-distinct escalation that follows a near-unique aggregate.
    Reports the join healthy (zero orphans) so it never adds a finding these
    tests are not about."""

    def resolve(sql: str):
        if "nonnull_fk_0" in sql:
            return [{"nonnull_fk_0": 100, "orphans_0": 0}]
        if "dex_cov_rows_0" in sql:
            return [
                {
                    "dex_cov_rows_0": 100,
                    "dex_cov_eligible_0": 100,
                    "dex_cov_matched_0": 100,
                    "dex_cov_keys_0": 10,
                    "dex_cov_matched_keys_0": 10,
                }
            ]
        if "dex_nn_0" in sql:
            return [{"dex_rows": row_count, "dex_nn_0": row_count}]
        if "n_total" in sql:
            return [{"n_total": row_count, "nn_0": row_count, "nd_0": row_count}]
        if "COUNT(DISTINCT" in sql:
            return [{"d_0": row_count}]
        return [{"dex_rows_0": row_count}]

    return resolve


def test_unconfirmed_verify_answers_and_offers_the_counts(
    fake_bq_client, route_adapter, tmp_path, monkeypatch
):
    """The free half is a complete answer, not a pending charge: `ok`, with the
    row counts BigQuery keeps no metadata for priced beside it."""

    _seed_verify_project(tmp_path, monkeypatch)
    route_adapter(_client_with_a_view(fake_bq_client))

    envelope = _dispatch(tmp_path, "verify")
    assert envelope.status == "ok", envelope.model_dump()
    offer = envelope.data["offer"]
    # The model's own compiled SQL joins customers to events (#228), so a
    # confirmed run would price that overlap probe too, alongside the row
    # count BigQuery keeps no metadata for; the combined handshake prices
    # both axes in one ask rather than the second one discarding the first.
    assert offer["axes"] == ["row_population", "join_contract"]
    assert offer["estimated_bytes"] > 0
    assert any("row population was not judged" in w for w in envelope.warnings)
    # What this run cost, beside what the offer would cost: the free half spent
    # nothing, and every statement it issued was a dry run.
    assert envelope.cost.estimate == 0.0
    assert all(c.dry_run for c in fake_bq_client.query_calls)
    # Nothing was suppressed: the class ran, priced what it could not read for
    # free, and said so. A suppression here would claim it never ran at all.
    assert "row_population" not in envelope.data["suppressed"]


def test_confirmed_verify_counts_what_the_catalog_does_not_keep(
    fake_bq_client, route_adapter, tmp_path, monkeypatch
):
    """Confirmed, the view is counted and the finding lands. `exact` stays False
    because the parent's side came from the catalog, which is the honest flag
    for a verdict that is part measurement and part metadata."""

    _seed_verify_project(tmp_path, monkeypatch)
    client = _client_with_a_view(fake_bq_client)
    client.row_resolver = _row_and_probe_resolver(42)
    route_adapter(client)

    envelope = _dispatch(tmp_path, "verify", confirm=True, budget=100 * MB)
    assert envelope.status == "ok", envelope.model_dump()
    assert "offer" not in envelope.data
    findings = [f for f in envelope.data["findings"] if f["code"] == "row_loss"]
    assert len(findings) == 1, envelope.data["findings"]
    assert findings[0]["identifier"] == "mart_customers"
    assert findings[0]["data"]["row_count"] == 42
    assert findings[0]["data"]["parent_row_count"] == 100
    assert findings[0]["severity"] == "high"
    assert findings[0]["exact"] is False
    assert "inner join to 'test-proj.shop.events'" in findings[0]["detail"]


def test_the_counting_statement_is_one_aggregate_only_query(
    fake_bq_client, route_adapter, tmp_path, monkeypatch
):
    """Aggregate-only and batched, so it can carry a row count and nothing else,
    and a metered connector pays its per-query floor once rather than per
    relation."""

    _seed_verify_project(tmp_path, monkeypatch)
    client = _client_with_a_view(fake_bq_client)
    client.row_resolver = _row_and_probe_resolver(42)
    route_adapter(client)

    _dispatch(tmp_path, "verify", confirm=True, budget=100 * MB)
    counting = [c for c in client.query_calls if "dex_rows_0" in c.sql]
    assert len({c.sql for c in counting}) == 1
    statement = counting[0].sql
    assert statement.count("COUNT(*)") == 1
    assert "mart_customers" in statement
    # The tables the catalog already answered for are not re-counted.
    assert "`customers`" not in statement


# --- the shape of a watched JSON column (#2111) ---------------------------------

_CUSTOMERS = "test-proj.shop.customers"


def _watch_email(tmp_path: Path) -> None:
    (tmp_path / "models").mkdir()
    (tmp_path / "dbt_project.yml").write_text(
        "name: shop\nversion: '1'\nprofile: shop\nmodel-paths: [models]\n"
    )
    (tmp_path / "models" / "s.yml").write_text(
        "version: 2\nsources:\n  - name: shop\n    tables:\n      - name: customers\n"
        "        columns:\n          - name: email\n"
        "            meta: {dex: {payload: true}}\n"
    )


def _shape_answer(*keys: str, over: bool = False) -> list[dict]:
    from exmergo_dex_core.adapters.json_shape import COLUMNS, encode_path

    def row(tag, depth, path, kind, n):
        cells = (tag, depth, path, kind, n, 0, 0, 0, 0, 0, 0, 1 + len(keys))
        return dict(zip(COLUMNS, cells, strict=True))

    rows = [row("s", 0, "valid", "", 50)]
    if over:
        rows.append(row("k", 1, "", "l", 900))
    rows += [row("n", 0, "", kind, 50) for kind in ("*", "object")]
    for key in keys:
        path = encode_path([f"k{key}"])
        rows += [row("n", 1, path, kind, 50) for kind in ("*", "string")]
    return rows


def _pinned_paths(tmp_path: Path) -> list[list[str]]:
    snap = FilesystemStore(tmp_path).load_snapshot()
    return [sorted(shape.paths) for shape in snap.warehouse.shapes]


@pytest.fixture
def watched(fake_bq_client, route_adapter, tmp_path):
    _watch_email(tmp_path)
    fake_bq_client.row_resolver = lambda sql: _shape_answer("a")
    route_adapter(fake_bq_client)
    return fake_bq_client


def _executed(client) -> int:
    return sum(not call.dry_run for call in client.query_calls)


def test_an_unconfirmed_snapshot_is_written_and_offers_the_scan(watched, tmp_path):
    first = _dispatch(tmp_path, "snapshot")
    assert first.status.value == "ok" and _executed(watched) == 0
    [record] = first.data["shape_coverage"]
    assert (record["status"], record["reason_code"]) == ("not_pinned", "not_confirmed")
    assert first.data["offer"]["axes"] == ["shape"]
    assert first.data["offer"]["per_table_bytes"] == {
        f"{_CUSTOMERS} (email shape)": 10 * MB
    }
    assert any("not pinned" in w for w in first.warnings)
    assert FilesystemStore(tmp_path).load_snapshot().warehouse.datasets

    done = _dispatch(tmp_path, "snapshot", confirm=True, budget=float(10 * MB))
    assert done.data["shape_coverage"][0]["status"] == "pinned"
    assert "offer" not in done.data and done.data["spend"]["bytes_billed"] == 5_000

    # The next unconfirmed one never replaces what was pinned with nothing.
    watched.row_resolver = lambda sql: _shape_answer("a", "b")
    again = _dispatch(tmp_path, "snapshot")
    assert again.data["shape_coverage"][0]["status"] == "carried_forward"
    assert _pinned_paths(tmp_path) == [["$", "$.a"]]


def test_a_ceiling_the_scan_does_not_fit_never_refuses_the_snapshot(watched, tmp_path):
    envelope = _dispatch(tmp_path, "snapshot", budget=1_000.0)
    assert envelope.status.value == "ok"
    assert envelope.data["shape_coverage"][0]["reason_code"] == "over_ceiling"
    assert FilesystemStore(tmp_path).load_snapshot() is not None
    from exmergo_dex_core.maintain import commands as maintain_cmds

    with pytest.raises(OverCeilingError):
        maintain_cmds.snapshot(_engine(tmp_path, confirm=True, budget=1_000.0))


def test_shape_asks_then_reads_and_check_offers_it(watched, tmp_path):
    _dispatch(tmp_path, "snapshot", confirm=True, budget=float(10 * MB))
    ran = _executed(watched)

    ask = _dispatch(tmp_path, "shape")
    assert ask.status.value == "needs_confirmation"
    assert ask.data["shape_coverage"][0]["reason_code"] == "not_confirmed"
    offered = _dispatch(tmp_path, "check")
    assert offered.status.value == "ok"
    assert "shape" in offered.data["offer"]["axes"]
    assert "shape" not in offered.data["axes_run"]
    assert offered.data["shape_coverage"][0]["status"] == "unchecked"
    assert _executed(watched) == ran

    watched.row_resolver = lambda sql: _shape_answer("a", "b")
    done = _dispatch(tmp_path, "shape", confirm=True, budget=float(10 * MB))
    assert [f["data"]["path"] for f in done.data["findings"]] == ["$.b"]
    assert done.data["spend"]["bytes_billed"] == 5_000


def test_accepting_a_path_reads_nothing(watched, tmp_path):
    _dispatch(tmp_path, "snapshot", confirm=True, budget=float(10 * MB))
    watched.row_resolver = lambda sql: _shape_answer("a", "b")
    done = _dispatch(tmp_path, "shape", confirm=True, budget=float(10 * MB))
    ran = len(watched.query_calls)
    [finding] = done.data["findings"]
    envelope = _dispatch(tmp_path, "snapshot", findings=[finding["finding_id"]])
    assert envelope.status.value == "ok", envelope.errors
    assert envelope.data["advance"]["accepted_findings"] == [finding["finding_id"]]
    assert len(watched.query_calls) == ran
    assert _pinned_paths(tmp_path) == [["$", "$.a", "$.b"]]


def test_a_relation_named_but_not_confirmed_keeps_its_shape_findings(watched, tmp_path):
    _dispatch(tmp_path, "snapshot", confirm=True, budget=float(10 * MB))
    watched.row_resolver = lambda sql: _shape_answer("a", "b")
    _dispatch(tmp_path, "shape", confirm=True, budget=float(10 * MB))
    envelope = _dispatch(tmp_path, "snapshot", relations=["customers"])
    assert envelope.status.value == "ok", envelope.errors
    advance = envelope.data["advance"]
    assert advance["accepted_findings"] == [] and advance["findings_kept"] == 1
    assert advance["still_reported"][0]["reason"] == "evidence_not_refreshed"
    assert any("--finding" in w for w in envelope.warnings)
    assert envelope.data["offer"]["axes"] == ["shape"]
    # Run again as it is, it completes this selection and not a whole snapshot.
    assert envelope.data["offer"]["command"] == (
        f"maintain snapshot --relation {_CUSTOMERS}"
    )


@pytest.mark.parametrize(("budget", "pinned"), [(20, 1), (30, 2)])
def test_an_extra_read_never_spends_what_the_next_column_needs(
    watched, tmp_path, budget, pinned
):
    from google.cloud import bigquery

    customers = watched.tables[_CUSTOMERS]
    customers.schema = [*customers.schema, bigquery.SchemaField("plan_tier", "STRING")]
    source = tmp_path / "models" / "s.yml"
    source.write_text(
        source.read_text().replace(
            "          - name: email\n",
            "          - name: plan_tier\n"
            "            meta: {dex: {payload: true}}\n"
            "          - name: email\n",
        )
    )
    reads: list[str] = []

    def resolve(sql):
        reads.append(sql)
        return _shape_answer("a", over=len(reads) == 1)

    watched.row_resolver = resolve
    watched.result_billed_bytes = 10 * MB
    done = _dispatch(tmp_path, "snapshot", confirm=True, budget=float(budget * MB))
    records = done.data["shape_coverage"]
    assert [r["status"] for r in records].count("pinned") == pinned, records
    left = [r for r in records if r["status"] != "pinned"]
    assert all(f"--budget {30 * MB}" in r["reason"] for r in left)


def test_check_keeps_the_budget_of_the_scans_after_the_shapes(watched, tmp_path):
    _dispatch(tmp_path, "snapshot", confirm=True, budget=float(10 * MB))
    store = FilesystemStore(tmp_path)
    snap = store.load_snapshot()
    [customers] = [d for d in snap.warehouse.datasets if d.identifier == _CUSTOMERS]
    customers.candidate_keys = [["id"]]
    store.save_snapshot(snap)
    offer = _dispatch(tmp_path, "check").data["offer"]
    budget = sum(offer["per_table_bytes"].values())
    assert set(offer["axes"]) == {"grain", "shape"}

    def resolve(sql):
        if "total_paths" in sql:
            return _shape_answer("a", over=True)
        return _aggregate_response(sql, distinct=90)

    watched.row_resolver = resolve
    watched.result_billed_bytes = 10 * MB
    done = _dispatch(tmp_path, "check", confirm=True, budget=float(budget))
    assert done.data["shape_coverage"][0]["reason_code"] == "budget_exhausted"
    assert "key_lost_uniqueness" in {f["code"] for f in done.data["findings"]}


def test_a_second_read_that_does_not_fit_leaves_the_column_unchecked(watched, tmp_path):
    _dispatch(tmp_path, "snapshot", confirm=True, budget=float(10 * MB))
    watched.row_resolver = lambda sql: _shape_answer("a", over=True)
    watched.result_billed_bytes = 10 * MB
    done = _dispatch(tmp_path, "shape", confirm=True, budget=float(10 * MB))
    assert done.status.value == "ok" and done.data["findings"] == []
    [record] = done.data["shape_coverage"]
    assert (record["status"], record["reason_code"]) == (
        "unchecked",
        "budget_exhausted",
    )
    assert f"--budget {20 * MB}" in record["reason"]
    assert done.data["axes_run"] == []
    assert done.data["spend"]["bytes_billed"] == 10 * MB
