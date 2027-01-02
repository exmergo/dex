"""maintain snapshot never pins a cached profile its relation has moved past (#1518).

A build that adds a column to a model rewrites the relation and leaves the
cache's profile of it alone. Pinned as it was, that profile made the next
`maintain check` report the columns the plan shipped as `column_added`.
"""

from __future__ import annotations

import json

import pytest

from exmergo_dex_core.storage import FilesystemStore

STG = "warehouse.main.stg_orders"
CUSTOMERS = "warehouse.main.customers"


def _schema_findings(repo) -> list[dict]:
    rc, payload = repo.dex("maintain", "check")
    assert rc == 0 and payload["status"] == "ok", payload
    return [f for f in payload["data"]["findings"] if f["axis"] == "schema"]


def _write_build(repo, generated_at: str, *, status: str = "success") -> None:
    """A manifest naming stg_orders' relation and a build run that rebuilt it."""

    target = repo.root / "target"
    target.mkdir(exist_ok=True)
    uid = "model.maintain_test.stg_orders"
    (target / "manifest.json").write_text(
        json.dumps(
            {
                "metadata": {"invocation_id": "inv-1"},
                "nodes": {
                    uid: {
                        "resource_type": "model",
                        "name": "stg_orders",
                        "relation_name": '"warehouse"."main"."stg_orders"',
                    }
                },
            }
        ),
        encoding="utf-8",
    )
    (target / "run_results.json").write_text(
        json.dumps(
            {
                "args": {"which": "build"},
                "metadata": {"invocation_id": "inv-1", "generated_at": generated_at},
                "results": [{"unique_id": uid, "status": status}],
            }
        ),
        encoding="utf-8",
    )


def test_a_column_a_build_added_is_not_drift_on_the_next_check(maintain_repo):
    """The reported case: build adds columns, snapshot without `explore map`."""

    maintain_repo.sql(
        "ALTER TABLE stg_orders ADD COLUMN prior_week_count BIGINT",
        "ALTER TABLE stg_orders ADD COLUMN wow_pct_change DOUBLE",
    )

    payload = maintain_repo.snapshot()
    check = payload["data"]["baseline"]["profile_check"]
    assert check["schema"] == {"status": "checked", "compared": 3, "unreadable": 0}
    assert check["stale_count"] == 1
    (stale,) = check["stale"]
    assert stale["identifier"] == STG
    assert stale["reason"] == "schema_changed"
    assert stale["pinned"] == "metadata"
    assert stale["columns_added"] == ["prior_week_count", "wow_pct_change"]
    assert stale["columns_dropped"] == []
    warned = [w for w in payload["warnings"] if "no longer match" in w]
    assert len(warned) == 1 and STG in warned[0]
    assert f"explore profile {STG} --refresh" in warned[0]

    # The pinned dataset is the relation as it is now, with no profile-derived
    # signal describing the relation it replaced.
    snap = FilesystemStore(maintain_repo.root).load_snapshot()
    pinned = next(d for d in snap.warehouse.datasets if d.identifier == STG)
    assert {c.name for c in pinned.columns} >= {"prior_week_count", "wow_pct_change"}
    assert pinned.candidate_keys == [] and pinned.grain is None
    assert pinned.profiled_at is None
    # The others keep their profiles.
    orders = next(
        d for d in snap.warehouse.datasets if d.identifier.endswith(".orders")
    )
    assert ["order_id"] in orders.candidate_keys

    assert _schema_findings(maintain_repo) == []


def test_without_the_check_the_same_steps_report_the_shipped_columns(
    maintain_repo, monkeypatch
):
    """The control: pin the stale profile and the false drift comes back."""

    from exmergo_dex_core.maintain import stale_profiles

    monkeypatch.setattr(
        stale_profiles, "check_pinned", lambda datasets, **_kwargs: datasets
    )
    maintain_repo.sql("ALTER TABLE stg_orders ADD COLUMN prior_week_count BIGINT")
    maintain_repo.snapshot()
    monkeypatch.undo()

    codes = {(f["code"], f.get("column")) for f in _schema_findings(maintain_repo)}
    assert ("column_added", "prior_week_count") in codes


def test_a_dropped_column_takes_the_joins_measured_on_it_out_of_the_baseline(
    maintain_repo,
):
    before = FilesystemStore(maintain_repo.root)
    maintain_repo.snapshot()
    joins = [
        r
        for r in before.load_snapshot().warehouse.relationships
        if r.from_dataset == STG and "customer_id" in r.from_columns
    ]
    assert joins, "the fixture's map should hold a join on stg_orders.customer_id"

    maintain_repo.sql("ALTER TABLE stg_orders DROP COLUMN customer_id")
    payload = maintain_repo.snapshot()
    (stale,) = payload["data"]["baseline"]["profile_check"]["stale"]
    assert stale["columns_dropped"] == ["customer_id"]

    snap = FilesystemStore(maintain_repo.root).load_snapshot()
    assert not [
        r
        for r in snap.warehouse.relationships
        if r.from_dataset == STG and "customer_id" in r.from_columns
    ]
    assert not [
        f for f in _schema_findings(maintain_repo) if f["code"] == "column_dropped"
    ]


def test_a_profile_older_than_the_relations_last_build_says_so(maintain_repo):
    """Same columns, rebuilt after it was profiled: pinned, refreshed, reported."""

    _write_build(maintain_repo, "2099-01-01T00:00:00.000000Z")
    maintain_repo.sql("INSERT INTO stg_orders SELECT * FROM stg_orders LIMIT 5")

    payload = maintain_repo.snapshot()
    check = payload["data"]["baseline"]["profile_check"]
    assert check["builds"] == {
        "status": "checked",
        "built_relations": 1,
        "unattributed": 0,
    }
    (stale,) = check["stale"]
    assert stale == {
        "identifier": STG,
        "reason": "rebuilt_after_profile",
        "profiled_at": stale["profiled_at"],
        "rebuilt_at": "2099-01-01T00:00:00.000000Z",
        "pinned": "profile",
        "counts_refreshed": True,
    }
    assert stale["profiled_at"]
    (warned,) = [w for w in payload["warnings"] if "predate the relation's last" in w]
    assert "row counts refreshed from the warehouse's metadata" in warned

    snap = FilesystemStore(maintain_repo.root).load_snapshot()
    pinned = next(d for d in snap.warehouse.datasets if d.identifier == STG)
    # The profile stays (its columns still match), with the counts of now.
    assert ["order_id"] in pinned.candidate_keys
    assert pinned.row_count == 205


@pytest.mark.parametrize(
    ("generated_at", "status"),
    [("2000-01-01T00:00:00Z", "success"), ("2099-01-01T00:00:00Z", "error")],
    ids=["built-before-profile", "failed-build"],
)
def test_a_build_that_replaced_nothing_since_the_profile_is_not_staleness(
    maintain_repo, generated_at, status
):
    _write_build(maintain_repo, generated_at, status=status)

    payload = maintain_repo.snapshot()
    check = payload["data"]["baseline"]["profile_check"]
    assert check["builds"]["status"] == "checked"
    assert check["stale_count"] == 0 and check["stale"] == []
    assert not [w for w in payload["warnings"] if "predate" in w]


def test_no_manifest_leaves_the_build_half_unchecked(maintain_repo):
    payload = maintain_repo.snapshot()
    check = payload["data"]["baseline"]["profile_check"]
    assert check["builds"] == {"status": "unchecked", "reason": "no_manifest"}
    assert check["schema"]["status"] == "checked"


def test_a_snapshot_that_cannot_connect_pins_the_cache_and_says_it_did_not_look(
    maintain_repo, monkeypatch
):
    from exmergo_dex_core.engine import DexEngine

    maintain_repo.sql("ALTER TABLE stg_orders ADD COLUMN late BIGINT")

    def unavailable(*_args, **_kwargs):
        raise RuntimeError("could not open the warehouse")

    monkeypatch.setattr(DexEngine, "_adapter", unavailable)
    payload = maintain_repo.snapshot()
    check = payload["data"]["baseline"]["profile_check"]
    assert check["schema"] == {
        "status": "unchecked",
        "reason": "connection_unavailable",
    }
    assert check["listing"] == {
        "status": "unchecked",
        "reason": "connection_unavailable",
    }
    assert check["stale"] == []
    assert any("without comparing their columns" in w for w in payload["warnings"])


def test_only_a_cache_pinned_baseline_reports_a_profile_check(maintain_repo):
    payload = maintain_repo.snapshot()
    assert payload["data"]["baseline"]["profile_check"]["stale_count"] == 0

    rc, payload = maintain_repo.dex("maintain", "snapshot", "--project-only")
    assert rc == 0, payload
    assert payload["data"]["baseline"]["profile_check"] is None


def test_a_rebuilt_profile_with_no_connection_does_not_claim_fresh_counts(
    maintain_repo, monkeypatch
):
    from exmergo_dex_core.engine import DexEngine

    _write_build(maintain_repo, "2099-01-01T00:00:00Z")

    def unavailable(*_args, **_kwargs):
        raise RuntimeError("could not open the warehouse")

    monkeypatch.setattr(DexEngine, "_adapter", unavailable)
    payload = maintain_repo.snapshot()
    (stale,) = payload["data"]["baseline"]["profile_check"]["stale"]
    assert stale["reason"] == "rebuilt_after_profile"
    assert stale["counts_refreshed"] is False
    (warned,) = [w for w in payload["warnings"] if "predate" in w]
    assert "row counts they were profiled with" in warned


def test_a_bigquery_relation_name_matches_the_cached_identifier(tmp_path):
    """dbt writes BigQuery relations backtick-quoted; the cache does not."""

    from exmergo_dex_core.maintain.stale_profiles import last_builds

    target = tmp_path / "target"
    target.mkdir()
    (tmp_path / "dbt_project.yml").write_text(
        'name: shop\nversion: "1.0.0"\nprofile: shop\n', encoding="utf-8"
    )
    uid = "model.shop.stg_orders"
    (target / "manifest.json").write_text(
        json.dumps(
            {
                "metadata": {"invocation_id": "a"},
                "nodes": {
                    uid: {
                        "resource_type": "model",
                        "relation_name": "`acme-data`.`dev_ds`.`stg_orders`",
                    },
                    "test.shop.unique_x": {"resource_type": "test"},
                },
            }
        ),
        encoding="utf-8",
    )
    (target / "run_results.json").write_text(
        json.dumps(
            {
                "args": {"which": "run"},
                "metadata": {
                    "invocation_id": "a",
                    "generated_at": "2026-01-02T00:00:00Z",
                },
                "results": [{"unique_id": uid, "status": "success"}],
            }
        ),
        encoding="utf-8",
    )

    builds, reason, _unattributed = last_builds(tmp_path, "bigquery")
    assert reason is None
    assert builds == {"acme-data.dev_ds.stg_orders": "2026-01-02T00:00:00Z"}


def test_a_catalog_that_bills_is_not_read_to_check_a_pinned_cache(
    maintain_repo, monkeypatch
):
    """Redshift Serverless wakes for a catalog read; pinning a cache never did."""

    from exmergo_dex_core.engine import DexEngine
    from exmergo_dex_core.maintain import stale_profiles

    monkeypatch.setattr(stale_profiles, "metadata_read_billed", lambda *_a: True)
    monkeypatch.setattr(
        DexEngine,
        "_adapter",
        lambda *_a, **_k: pytest.fail("a billed catalog must not be opened"),
    )
    payload = maintain_repo.snapshot()
    check = payload["data"]["baseline"]["profile_check"]
    assert check["schema"] == {"status": "unchecked", "reason": "metadata_read_billed"}
    assert check["listing"] == {
        "status": "unchecked",
        "reason": "metadata_read_billed",
    }
    assert any("can bill" in w for w in payload["warnings"])


def test_only_redshift_serverless_counts_as_a_billed_catalog(monkeypatch):
    from types import SimpleNamespace

    from exmergo_dex_core.maintain.stale_profiles import metadata_read_billed

    engine = SimpleNamespace(
        config=SimpleNamespace(redshift=SimpleNamespace(workgroup="wg")),
        connection=None,
        repo_root=".",
    )
    assert metadata_read_billed(engine, "redshift") is True
    assert metadata_read_billed(engine, "bigquery") is False
    assert metadata_read_billed(engine, "duckdb") is False


def _project_with_runs(
    tmp_path, nodes: dict, rows: list[dict], *, manifest_invocation: str = "a"
):
    target = tmp_path / "target"
    target.mkdir(exist_ok=True)
    (tmp_path / "dbt_project.yml").write_text(
        'name: shop\nversion: "1.0.0"\nprofile: shop\n', encoding="utf-8"
    )
    (target / "manifest.json").write_text(
        json.dumps(
            {"metadata": {"invocation_id": manifest_invocation}, "nodes": nodes}
        ),
        "utf-8",
    )
    (target / "run_results.json").write_text(
        json.dumps(
            {
                "args": {"which": "build"},
                "metadata": {
                    "invocation_id": "a",
                    "generated_at": "2026-01-02T00:00:00Z",
                },
                "results": rows,
            }
        ),
        encoding="utf-8",
    )


def test_a_build_counts_against_the_relation_it_wrote_not_todays_manifest(tmp_path):
    """A later `dbt parse` for prod must not move a dev build onto prod."""

    from exmergo_dex_core.maintain.stale_profiles import last_builds

    uid = "model.shop.orders"
    _project_with_runs(
        tmp_path,
        {uid: {"resource_type": "model", "relation_name": '"wh"."prod"."orders"'}},
        [
            {
                "unique_id": uid,
                "status": "success",
                "relation_name": '"wh"."dev"."orders"',
            },
            {"unique_id": "test.shop.unique_orders_id", "status": "pass"},
        ],
    )
    builds, _reason, _unattributed = last_builds(tmp_path, "duckdb")
    assert builds == {"wh.dev.orders": "2026-01-02T00:00:00Z"}


def test_a_row_with_no_relation_falls_back_to_the_manifest(tmp_path):
    from exmergo_dex_core.maintain.stale_profiles import last_builds

    uid = "model.shop.orders"
    _project_with_runs(
        tmp_path,
        {uid: {"resource_type": "model", "relation_name": '"wh"."main"."Orders"'}},
        [{"unique_id": uid, "status": "success"}],
    )
    builds, _reason, _unattributed = last_builds(tmp_path, "duckdb")
    # DuckDB matches names case-insensitively, so the key is lowered.
    assert builds == {"wh.main.orders": "2026-01-02T00:00:00Z"}


def test_relations_differing_by_case_stay_apart_where_the_warehouse_keeps_case():
    from exmergo_dex_core.maintain.stale_profiles import _key

    assert _key("bigquery", "p.ds.Orders") != _key("bigquery", "p.ds.orders")
    assert _key("clickhouse", "db.Orders") != _key("clickhouse", "db.orders")
    assert _key("duckdb", "wh.main.Orders") == _key("duckdb", "wh.main.orders")
    assert _key("snowflake", "DB.S.orders") == _key("snowflake", "db.s.ORDERS")
    assert _key("postgres", "db.s.Orders") == _key("postgres", "db.s.orders")


def test_the_node_record_keeps_the_relation_each_run_wrote(tmp_path):
    from exmergo_dex_core.transform.node_record import (
        record_node_runs,
        recorded_runs,
    )

    (tmp_path / "run_results.json").write_text(
        json.dumps(
            {
                "args": {"which": "run"},
                "metadata": {
                    "invocation_id": "a",
                    "generated_at": "2026-01-02T00:00:00Z",
                },
                "results": [
                    {
                        "unique_id": "model.shop.orders",
                        "status": "success",
                        "relation_name": '"wh"."dev"."orders"',
                    },
                    {"unique_id": "test.shop.t", "status": "pass"},
                ],
            }
        ),
        encoding="utf-8",
    )
    record_node_runs(tmp_path)
    (run,) = recorded_runs(tmp_path)
    by_id = {r["unique_id"]: r for r in run["results"]}
    assert by_id["model.shop.orders"]["relation_name"] == '"wh"."dev"."orders"'
    assert "relation_name" not in by_id["test.shop.t"]


def test_a_failed_attempt_after_a_rebuild_does_not_hide_the_rebuild(tmp_path):
    """The relation still holds what the last success wrote."""

    from exmergo_dex_core.maintain.stale_profiles import last_builds
    from exmergo_dex_core.transform.node_record import record_node_runs

    uid = "model.shop.orders"
    _project_with_runs(
        tmp_path,
        {uid: {"resource_type": "model", "relation_name": '"wh"."main"."orders"'}},
        [
            {
                "unique_id": uid,
                "status": "success",
                "relation_name": '"wh"."main"."orders"',
            }
        ],
    )
    target = tmp_path / "target"
    record_node_runs(target)
    (target / "run_results.json").write_text(
        json.dumps(
            {
                "args": {"which": "build"},
                "metadata": {
                    "invocation_id": "b",
                    "generated_at": "2026-01-03T00:00:00Z",
                },
                "results": [{"unique_id": uid, "status": "error"}],
            }
        ),
        encoding="utf-8",
    )
    record_node_runs(target)

    builds, _reason, _unattributed = last_builds(tmp_path, "duckdb")
    assert builds == {"wh.main.orders": "2026-01-02T00:00:00Z"}


def test_a_row_with_no_relation_is_not_read_through_another_runs_manifest(tmp_path):
    """Today's manifest may be another target's: leave the build out, counted."""

    from exmergo_dex_core.maintain.stale_profiles import last_builds

    uid = "model.shop.orders"
    _project_with_runs(
        tmp_path,
        {uid: {"resource_type": "model", "relation_name": '"wh"."prod"."orders"'}},
        [{"unique_id": uid, "status": "success"}],
        manifest_invocation="a-later-parse",
    )
    builds, reason, unattributed = last_builds(tmp_path, "duckdb")
    assert (builds, reason, unattributed) == ({}, None, 1)


def test_a_success_on_another_relation_does_not_hide_the_first(tmp_path):
    """One node built for dev, then prod, then failed: both builds stand."""

    from exmergo_dex_core.maintain.stale_profiles import last_builds
    from exmergo_dex_core.transform.node_record import record_node_runs

    uid = "model.shop.orders"
    target = tmp_path / "target"

    def run(invocation: str, stamp: str, status: str, relation: str | None):
        row = {"unique_id": uid, "status": status}
        if relation:
            row["relation_name"] = relation
        _project_with_runs(
            tmp_path,
            {uid: {"resource_type": "model", "relation_name": '"wh"."prod"."orders"'}},
            [row],
            manifest_invocation=invocation,
        )
        document = json.loads((target / "run_results.json").read_text("utf-8"))
        document["metadata"] = {"invocation_id": invocation, "generated_at": stamp}
        (target / "run_results.json").write_text(json.dumps(document), "utf-8")
        record_node_runs(target)

    run("a", "2026-01-01T00:00:00Z", "success", '"wh"."dev"."orders"')
    run("b", "2026-01-02T00:00:00Z", "success", '"wh"."prod"."orders"')
    run("c", "2026-01-03T00:00:00Z", "error", None)

    builds, _reason, _unattributed = last_builds(tmp_path, "duckdb")
    assert builds == {
        "wh.dev.orders": "2026-01-01T00:00:00Z",
        "wh.prod.orders": "2026-01-02T00:00:00Z",
    }


def _orders_grew(repo) -> None:
    repo.sql(
        "INSERT INTO orders "
        "SELECT i, (i % 40) + 1, (i % 50) * 2.5, 'placed', DATE '2024-03-01' "
        "FROM range(201, 301) t(i)"
    )


def _pinned_orders(repo):
    snap = FilesystemStore(repo.root).load_snapshot()
    return next(d for d in snap.warehouse.datasets if d.identifier.endswith(".orders"))


def test_a_whole_snapshot_accepts_a_source_tables_new_row_count(maintain_repo):
    """A source table dbt never rebuilds. explore map reuses the fresh profile
    and its old count, so the snapshot itself has to pin the count it reads."""

    maintain_repo.snapshot()
    _orders_grew(maintain_repo)

    rc, payload = maintain_repo.dex("maintain", "check")
    assert rc == 0 and payload["status"] == "ok", payload
    codes = {
        (f["code"], (f.get("identifier") or "").rsplit(".", 1)[-1])
        for f in payload["data"]["findings"]
        if f["axis"] == "volume"
    }
    assert ("row_count_changed", "orders") in codes

    rc, payload = maintain_repo.dex("explore", "map")
    assert rc == 0 and payload["status"] == "ok", payload
    payload = maintain_repo.snapshot()

    assert _pinned_orders(maintain_repo).row_count == 300
    check = payload["data"]["baseline"]["profile_check"]
    moved = [
        entry for entry in check["stale"] if entry["identifier"].endswith(".orders")
    ]
    assert len(moved) == 1
    assert moved[0]["reason"] == "row_count_moved"
    assert moved[0]["pinned"] == "profile"
    assert moved[0]["counts_refreshed"] is True
    warned = [w for w in payload["warnings"] if "row count the warehouse" in w]
    assert len(warned) == 1 and moved[0]["identifier"] in warned[0]
    assert f"explore profile {moved[0]['identifier']} --refresh" in warned[0]

    rc, payload = maintain_repo.dex("maintain", "check")
    assert rc == 0 and payload["status"] == "ok", payload
    again = {
        (f["code"], (f.get("identifier") or "").rsplit(".", 1)[-1])
        for f in payload["data"]["findings"]
        if f["axis"] == "volume"
    }
    assert ("row_count_changed", "orders") not in again


def test_an_unchanged_row_count_is_pinned_and_not_listed(maintain_repo):
    payload = maintain_repo.snapshot()
    check = payload["data"]["baseline"]["profile_check"]
    assert not any(entry["identifier"].endswith(".orders") for entry in check["stale"])
    assert _pinned_orders(maintain_repo).row_count == 200

    payload = maintain_repo.snapshot()
    check = payload["data"]["baseline"]["profile_check"]
    assert check["stale"] == []
    assert _pinned_orders(maintain_repo).row_count == 200


def test_metadata_with_no_row_count_keeps_the_cached_count(maintain_repo, monkeypatch):
    from dataclasses import replace

    from exmergo_dex_core.adapters.duckdb import DuckDBAdapter

    maintain_repo.snapshot()
    _orders_grew(maintain_repo)
    real = DuckDBAdapter.table_metadata

    def without_count(self, identifier):
        meta, columns = real(self, identifier)
        if identifier.endswith(".orders"):
            meta = replace(meta, row_count=None)
        return meta, columns

    monkeypatch.setattr(DuckDBAdapter, "table_metadata", without_count)
    payload = maintain_repo.snapshot()
    assert _pinned_orders(maintain_repo).row_count == 200
    assert not any(
        entry["reason"] == "row_count_moved"
        for entry in payload["data"]["baseline"]["profile_check"]["stale"]
    )


def test_unreadable_metadata_keeps_the_cached_row_count(maintain_repo, monkeypatch):
    from exmergo_dex_core.adapters.duckdb import DuckDBAdapter

    maintain_repo.snapshot()
    _orders_grew(maintain_repo)
    real = DuckDBAdapter.table_metadata

    def unreadable(self, identifier):
        if identifier.endswith(".orders"):
            raise RuntimeError("metadata unreadable")
        return real(self, identifier)

    monkeypatch.setattr(DuckDBAdapter, "table_metadata", unreadable)
    payload = maintain_repo.snapshot()
    check = payload["data"]["baseline"]["profile_check"]
    assert check["schema"]["unreadable"] >= 1
    assert _pinned_orders(maintain_repo).row_count == 200
    assert not any(entry["reason"] == "row_count_moved" for entry in check["stale"])


def test_a_catalog_estimate_pinned_over_a_profile_is_not_exact():
    """Postgres metadata can return reltuples. Replacing the profiled count
    with that estimate must not leave the volume finding marked exact."""

    from types import SimpleNamespace

    from exmergo_dex_core.adapters.base import ColumnMeta, ObjectMeta
    from exmergo_dex_core.cache import ColumnProfile, Dataset
    from exmergo_dex_core.maintain.drift import volume_drift
    from exmergo_dex_core.maintain.snapshot import Snapshot, WarehouseBaseline
    from exmergo_dex_core.maintain.stale_profiles import ProfileCheck, check_pinned

    dataset = Dataset(
        identifier="warehouse.main.orders",
        row_count=200,
        columns=[ColumnProfile(name="order_id", data_type="INTEGER", nullable=False)],
        profiled_at="2026-01-01T00:00:00Z",
    )
    columns = [
        ColumnMeta(name="order_id", data_type="INTEGER", nullable=False, ordinal=1)
    ]
    meta = ObjectMeta(
        identifier=dataset.identifier,
        object_type="table",
        schema="main",
        name="orders",
        row_count=180,
        byte_size=None,
        column_count=1,
    )
    pinned = check_pinned(
        [dataset],
        adapter=SimpleNamespace(
            name="postgres",
            _exact_rows={},
            table_metadata=lambda _identifier: (meta, columns),
        ),
        builds=None,
        connector="postgres",
        check=ProfileCheck(),
    )
    assert pinned[0].row_count == 180
    assert pinned[0].profiled_at == dataset.profiled_at
    assert pinned[0].row_count_exact is False

    findings = volume_drift(
        [Dataset(identifier=dataset.identifier, row_count=40)],
        Snapshot(
            created_at="2026-01-02T00:00:00Z",
            warehouse=WarehouseBaseline(datasets=pinned),
        ),
    )
    assert len(findings) == 1
    assert findings[0].exact is False
    assert findings[0].data["row_count_before"] == 180


def test_a_scanned_metadata_count_stays_exact():
    from types import SimpleNamespace

    from exmergo_dex_core.adapters.base import ColumnMeta, ObjectMeta
    from exmergo_dex_core.cache import ColumnProfile, Dataset
    from exmergo_dex_core.maintain.stale_profiles import ProfileCheck, check_pinned

    dataset = Dataset(
        identifier="warehouse.main.orders",
        row_count=200,
        columns=[ColumnProfile(name="order_id", data_type="INTEGER", nullable=False)],
        profiled_at="2026-01-01T00:00:00Z",
    )
    columns = [
        ColumnMeta(name="order_id", data_type="INTEGER", nullable=False, ordinal=1)
    ]
    meta = ObjectMeta(
        identifier=dataset.identifier,
        object_type="table",
        schema="main",
        name="orders",
        row_count=300,
        byte_size=None,
        column_count=1,
    )
    pinned = check_pinned(
        [dataset],
        adapter=SimpleNamespace(
            name="postgres",
            _exact_rows={dataset.identifier: 300},
            table_metadata=lambda _identifier: (meta, columns),
        ),
        builds=None,
        connector="postgres",
        check=ProfileCheck(),
    )
    assert pinned[0].row_count == 300
    assert pinned[0].row_count_exact is None


def test_a_byte_size_change_alone_is_not_row_count_moved():
    from types import SimpleNamespace

    from exmergo_dex_core.adapters.base import ColumnMeta, ObjectMeta
    from exmergo_dex_core.cache import ColumnProfile, Dataset
    from exmergo_dex_core.maintain.stale_profiles import ProfileCheck, check_pinned

    dataset = Dataset(
        identifier="warehouse.main.orders",
        row_count=200,
        byte_size=10,
        columns=[ColumnProfile(name="order_id", data_type="INTEGER", nullable=False)],
        profiled_at="2026-01-01T00:00:00Z",
    )
    columns = [
        ColumnMeta(name="order_id", data_type="INTEGER", nullable=False, ordinal=1)
    ]
    meta = ObjectMeta(
        identifier=dataset.identifier,
        object_type="table",
        schema="main",
        name="orders",
        row_count=200,
        byte_size=40,
        column_count=1,
    )
    check = ProfileCheck()
    pinned = check_pinned(
        [dataset],
        adapter=SimpleNamespace(table_metadata=lambda _identifier: (meta, columns)),
        builds=None,
        connector="duckdb",
        check=check,
    )
    assert pinned[0].row_count == 200
    assert pinned[0].byte_size == 40
    assert check.stale == []


def test_row_count_changed_advice_names_the_finding_to_accept(maintain_repo):
    maintain_repo.snapshot()
    _orders_grew(maintain_repo)
    rc, payload = maintain_repo.dex("maintain", "check")
    assert rc == 0 and payload["status"] == "ok", payload
    finding = next(
        f
        for f in payload["data"]["findings"]
        if f["code"] == "row_count_changed"
        and (f.get("identifier") or "").endswith(".orders")
    )

    rc, payload = maintain_repo.dex("maintain", "reconcile", "volume")
    assert rc == 0 and payload["status"] == "ok", payload
    proposal = next(
        p
        for p in payload["data"]["proposals"]
        if p["finding_code"] == "row_count_changed"
        and (p.get("identifier") or "").endswith(".orders")
    )
    named = f"maintain snapshot --finding {finding['finding_id']}"
    assert named in proposal["action"]

    rc, payload = maintain_repo.dex(
        "maintain", "snapshot", "--finding", finding["finding_id"]
    )
    assert rc == 0 and payload["status"] == "ok", payload
    assert finding["finding_id"] in payload["data"]["advance"]["accepted_findings"]
    rc, payload = maintain_repo.dex("maintain", "check")
    assert rc == 0 and payload["status"] == "ok", payload
    assert finding["finding_id"] not in {
        f["finding_id"] for f in payload["data"]["findings"]
    }


def _held_to_an_estimate(reported, *, builds=None):
    """A profile of 290,000 rows, held to MotherDuck's catalog count."""

    from types import SimpleNamespace

    from exmergo_dex_core.adapters.base import ColumnMeta, ObjectMeta
    from exmergo_dex_core.cache import ColumnProfile, Dataset
    from exmergo_dex_core.maintain.stale_profiles import ProfileCheck, check_pinned

    name = "shop.main.orders"
    dataset = Dataset(
        identifier=name,
        row_count=290_000,
        columns=[ColumnProfile(name="order_id", data_type="BIGINT", nullable=False)],
        profiled_at="2026-01-01T00:00:00Z",
    )
    meta = ObjectMeta(
        identifier=name,
        object_type="table",
        schema="main",
        name="orders",
        row_count=reported,
        byte_size=None,
        column_count=1,
    )
    columns = [
        ColumnMeta(name="order_id", data_type="BIGINT", nullable=False, ordinal=1)
    ]
    # `maintain snapshot --finding` passes an adapter with no name, like this one.
    adapter = SimpleNamespace(table_metadata=lambda _identifier: (meta, columns))
    check = ProfileCheck()
    [pinned] = check_pinned(
        [dataset], adapter=adapter, builds=builds, connector="motherduck", check=check
    )
    return pinned, [entry.reason for entry in check.stale]


@pytest.mark.parametrize(
    ("reported", "listed"), [(300_000, []), (400_000, ["row_count_moved"])]
)
def test_an_estimate_is_listed_only_where_a_check_would_report_it(reported, listed):
    pinned, reasons = _held_to_an_estimate(reported)
    assert (pinned.row_count, pinned.row_count_exact) == (reported, False)
    assert reasons == listed


def test_a_rebuilt_relation_pinned_with_an_estimate_is_not_exact():
    builds = {"shop.main.orders": "2026-01-02T00:00:00Z"}
    pinned, reasons = _held_to_an_estimate(300_000, builds=builds)
    assert (pinned.row_count, pinned.row_count_exact) == (300_000, False)
    assert reasons == ["rebuilt_after_profile"]


def test_a_relation_gone_before_the_snapshot_is_dropped_not_pinned(maintain_repo):
    """The reported case: a table dropped, then `maintain snapshot` (#1661)."""

    maintain_repo.sql("DROP TABLE customers")

    payload = maintain_repo.snapshot()

    # The baseline does not carry it, so the next `maintain check` cannot
    # report it as dropped since the snapshot.
    snap = FilesystemStore(maintain_repo.root).load_snapshot()
    assert {d.identifier for d in snap.warehouse.datasets} == {
        "warehouse.main.orders",
        STG,
    }
    # Its joins leave with it, the same prune a dropped column runs.
    assert not [
        r
        for r in snap.warehouse.relationships
        if r.from_dataset == CUSTOMERS or r.to_dataset == CUSTOMERS
    ]

    # ...and the check names it as left out, not as a silent keep.
    check = payload["data"]["baseline"]["profile_check"]
    assert check["listing"] == {"status": "checked", "listed": 2, "dropped": 1}
    (stale,) = check["stale"]
    assert stale["identifier"] == CUSTOMERS
    assert stale["reason"] == "relation_gone"
    assert stale["pinned"] == "dropped"
    (warned,) = [w for w in payload["warnings"] if CUSTOMERS in w]
    assert "not in the warehouse's listing" in warned

    codes = {(f["code"], f["identifier"]) for f in _schema_findings(maintain_repo)}
    assert ("table_dropped", CUSTOMERS) not in codes


def test_a_metadata_only_cache_entry_the_listing_does_not_hold_is_dropped(
    maintain_repo,
):
    """An inventory-only entry gone from the warehouse drops the same way."""

    maintain_repo.strip_column_detail(".customers")
    maintain_repo.sql("DROP TABLE customers")

    payload = maintain_repo.snapshot()

    snap = FilesystemStore(maintain_repo.root).load_snapshot()
    assert CUSTOMERS not in {d.identifier for d in snap.warehouse.datasets}
    check = payload["data"]["baseline"]["profile_check"]
    assert check["listing"]["dropped"] == 1
    (stale,) = check["stale"]
    assert stale["identifier"] == CUSTOMERS
    assert stale["reason"] == "relation_gone"


def test_a_listed_relation_that_cannot_be_read_is_kept_and_reported_unreadable(
    maintain_repo, monkeypatch
):
    """Held by the listing but unreadable this time: pinned as before."""

    from exmergo_dex_core.adapters.duckdb import DuckDBAdapter

    original = DuckDBAdapter.table_metadata

    def unreadable_customers(self, identifier):
        if identifier.endswith(".customers"):
            raise RuntimeError("read refused for this test")
        return original(self, identifier)

    monkeypatch.setattr(DuckDBAdapter, "table_metadata", unreadable_customers)

    payload = maintain_repo.snapshot()

    snap = FilesystemStore(maintain_repo.root).load_snapshot()
    assert CUSTOMERS in {d.identifier for d in snap.warehouse.datasets}
    check = payload["data"]["baseline"]["profile_check"]
    assert check["listing"]["status"] == "checked"
    assert check["schema"] == {"status": "checked", "compared": 2, "unreadable": 1}
    assert check["stale"] == []


def test_a_listing_that_cannot_be_read_keeps_every_entry(maintain_repo, monkeypatch):
    """No listing is missing evidence, not proof: nothing is dropped on it."""

    from exmergo_dex_core.adapters.duckdb import DuckDBAdapter

    def no_listing(self, **_kwargs):
        raise RuntimeError("catalog unreadable for this test")

    monkeypatch.setattr(DuckDBAdapter, "list_objects", no_listing)
    maintain_repo.sql("DROP TABLE customers")

    payload = maintain_repo.snapshot()

    check = payload["data"]["baseline"]["profile_check"]
    snap = FilesystemStore(maintain_repo.root).load_snapshot()
    assert CUSTOMERS in {d.identifier for d in snap.warehouse.datasets}
    assert len(snap.warehouse.datasets) == 3
    assert check["listing"] == {
        "status": "unchecked",
        "reason": "catalog_unreadable",
    }
    # With the catalog unreadable the metadata read fails too, so the pinned
    # entries are the cache's own, counted unreadable rather than dropped.
    assert check["schema"] == {"status": "checked", "compared": 0, "unreadable": 3}
    assert check["stale"] == []


def test_a_relation_outside_the_listings_scope_is_kept(maintain_repo, monkeypatch):
    """Not looked at is not gone: a scoped-out entry stays pinned (#984, #1661).

    A scoped connection's listing holds only what its allowlist covers, so an
    entry it does not hold was never looked for. Missing evidence, same rule
    as an unreadable catalog.
    """

    from exmergo_dex_core.adapters.duckdb import DuckDBAdapter

    monkeypatch.setattr(DuckDBAdapter, "listing_covered", lambda self, namespace: False)
    maintain_repo.sql("DROP TABLE customers")

    payload = maintain_repo.snapshot()

    snap = FilesystemStore(maintain_repo.root).load_snapshot()
    assert CUSTOMERS in {d.identifier for d in snap.warehouse.datasets}
    check = payload["data"]["baseline"]["profile_check"]
    assert check["listing"] == {"status": "checked", "listed": 2, "dropped": 0}
    assert check["schema"] == {"status": "checked", "compared": 2, "unreadable": 1}
    assert check["stale"] == []


def _pinned(datasets, adapter, listing, *, connector="bigquery"):
    """``check_pinned``'s surviving identifiers for a stubbed adapter+listing."""

    from exmergo_dex_core.cache import Dataset
    from exmergo_dex_core.maintain import stale_profiles

    check = stale_profiles.ProfileCheck()
    pinned = stale_profiles.check_pinned(
        [Dataset(identifier=identifier) for identifier in datasets],
        adapter=adapter,
        listing=list(listing),
        builds=None,
        connector=connector,
        check=check,
    )
    return {d.identifier for d in pinned}, check


def test_a_namespace_the_listing_never_enumerated_keeps_its_entry():
    """Coverage evidence, not scope membership, decides a drop (#1661).

    A BigQuery dataset the caller can no longer see is filtered out of
    ``list_datasets``, while an unscoped ``in_scope`` still answers True for
    it: configured-scope membership is not proof the listing looked. Without
    coverage evidence the entry keeps — absence of evidence is never a drop.
    """

    class Adapter:
        def listing_covered(self, namespace):
            return namespace in {"proj.ds"}

    pinned, check = _pinned(
        ["proj.revoked.t", "proj.ds.t"], Adapter(), ["proj.ds.other"]
    )

    assert pinned == {"proj.revoked.t"}
    assert check.dropped == 1
    assert [s.identifier for s in check.stale] == ["proj.ds.t"]


def test_a_bare_identifier_keeps_its_entry():
    """A cache written by an older dex holds a bare name, which carries no
    namespace: nothing says where the relation may live, so a listing whose
    scope never read it settles nothing (#1661)."""

    class Adapter:
        def listing_covered(self, namespace):
            return namespace in {"proj.ds"}

    pinned, check = _pinned(["customers"], Adapter(), ["proj.ds.other"])

    assert pinned == {"customers"}
    assert check.dropped == 0
    assert check.stale == []


def test_an_enumerated_namespace_holding_nothing_still_drops():
    """A namespace the listing read and found empty is coverage (#1661)."""

    class Adapter:
        def listing_covered(self, namespace):
            return namespace in {"proj.ds"}

    pinned, check = _pinned(["proj.ds.gone"], Adapter(), ["proj.other.t"])

    assert pinned == set()
    assert check.dropped == 1


def test_a_case_only_scope_mismatch_is_not_coverage():
    """``Sales`` is not the committed ``sales`` where the warehouse keeps case."""

    class Adapter:
        def listing_covered(self, namespace):
            return namespace in {"sales"}

    pinned, check = _pinned(
        ["Sales.customers"],
        Adapter(),
        ["sales.orders"],
        connector="clickhouse",
    )

    assert pinned == {"Sales.customers"}
    assert check.dropped == 0
    assert check.stale == []


def test_without_a_coverage_hook_listed_objects_are_the_evidence():
    """No ``listing_covered``: an object in the namespace is the only proof."""

    pinned, check = _pinned(
        ["proj.ds.t", "proj.unlisted.t"],
        object(),
        ["proj.ds.other"],
    )

    assert pinned == {"proj.unlisted.t"}
    assert check.dropped == 1


def test_a_caller_without_a_listing_keeps_every_entry():
    """No listing, no drop: a caller with no listing evidence keeps everything.

    The listing is what tells a relation that is gone from one that cannot be
    read this time (#1661). A caller with no listing at all has no such
    evidence, so every entry stays pinned.
    """

    from exmergo_dex_core.cache import Dataset
    from exmergo_dex_core.maintain import stale_profiles

    check = stale_profiles.ProfileCheck()
    pinned = stale_profiles.check_pinned(
        [Dataset(identifier="proj.ds.customers")],
        adapter=None,
        builds=None,
        connector="bigquery",
        check=check,
    )

    assert {d.identifier for d in pinned} == {"proj.ds.customers"}
    assert check.dropped == 0
    assert check.stale == []


def test_the_advance_path_never_asks_the_listing(maintain_repo):
    """``maintain snapshot --relation`` reads no listing, so it reports no
    listing part at all — as it leaves ``scope`` out. A part that says
    ``unchecked`` with no reason says a question nobody asked was not
    answered."""

    maintain_repo.snapshot()
    rc, payload = maintain_repo.dex(
        "maintain", "snapshot", "--relation", "warehouse.main.customers"
    )
    assert rc == 0 and payload["status"] == "ok", payload
    check = payload["data"]["baseline"]["profile_check"]
    assert "listing" not in check
    assert "scope" not in check
    assert check["schema"]["status"] == "checked"


def test_a_reused_engine_forgets_the_inventory_it_read_before_a_drop(
    fake_pg_connection,
):
    """An engine reused across commands must not read its own earlier inventory.

    The snapshot's check reads the listing to decide what is gone. A reused
    engine's adapter can still hold the inventory an earlier command read, and
    a relation created since then is missing from it: the listing would not
    hold a table the warehouse does hold, and the baseline would drop it. The
    step that forgets that inventory is what keeps the drop honest, and it is
    easy to break by accident (#1786).
    """

    from types import SimpleNamespace

    from fakes.postgres import FakePostgresTable

    from exmergo_dex_core.adapters.postgres import PostgresAdapter
    from exmergo_dex_core.cache import Dataset
    from exmergo_dex_core.config import DexConfig, PostgresTarget
    from exmergo_dex_core.envelope import Paradigm
    from exmergo_dex_core.guards.cost_guard import CostGate
    from exmergo_dex_core.maintain import commands
    from exmergo_dex_core.maintain.snapshot import WarehouseBaseline

    adapter = PostgresAdapter(
        connection=fake_pg_connection,
        cost_gate=CostGate(
            paradigm=Paradigm.DB_LOAD,
            ceiling=600.0,
            session_ceiling=None,
            session_spent=0.0,
            confirmed=True,
            connector="postgres",
            command="maintain snapshot",
        ),
        target=PostgresTarget(),
        auth_method="host_supplied",
        clock=fake_pg_connection.clock,
    )

    # An earlier command read the catalog; the adapter still holds that read.
    assert [o.identifier for o in adapter.list_objects()] == [
        "dexdb.shop.customers",
        "dexdb.shop.events",
    ]

    # The warehouse gained a table since that read.
    fake_pg_connection.tables.append(
        FakePostgresTable(
            schema="shop",
            name="orders",
            columns=[("id", "bigint", False)],
        )
    )

    class _Engine:
        """Just what the snapshot's check reads off an engine."""

        config = DexConfig(connector="postgres")
        connector = "postgres"
        scopes = None
        datasets = None
        project = None

        def _adapter(self, command):
            return adapter

        def maintain_project(self):
            return SimpleNamespace(name="not-dbt")

    baseline = WarehouseBaseline(datasets=[Dataset(identifier="dexdb.shop.orders")])

    check = commands._check_pinned_profiles(_Engine(), baseline, "postgres")

    # The baseline keeps the relation the warehouse still has.
    assert {d.identifier for d in baseline.datasets} == {"dexdb.shop.orders"}
    assert check.dropped == 0
    assert check.stale == []
    # And the listing it read again holds the table the warehouse holds.
    assert check.listing_status == "checked"
    assert check.listed == 3
