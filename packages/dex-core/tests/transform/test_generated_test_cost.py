"""What a generated test costs per production run (#1462).

A plan that renders a generated test prices it from production's catalog sizes:
the relations the test reads, resolved into ``<connector>.prod``, their row
counts and bytes, and the connector's size-based estimate, grouped by cadence.
Where a size cannot be read the test's estimate is unknown, with the reason.
"""

from __future__ import annotations

import json
import os
from pathlib import Path
from types import SimpleNamespace

import duckdb
import pytest

from exmergo_dex_core import generated_tests as gt
from exmergo_dex_core.adapters.base import ObjectMeta
from exmergo_dex_core.cli import main
from exmergo_dex_core.config import DexConfig
from exmergo_dex_core.connect import resolve_redshift_connection
from exmergo_dex_core.envelope import Paradigm
from exmergo_dex_core.transform import test_cost
from exmergo_dex_core.transform.declarations import GeneratedRow

FRESH = {
    "model": "fct_orders",
    "columns": {
        "loaded_at": {
            "role": "time",
            "freshness": {"max_lag": "6h", "basis": "capture"},
        }
    },
}
CONTINUOUS = {
    "model": "fct_orders",
    "columns": {"loaded_at": {"role": "time", "continuity": {"grain": "day"}}},
}
ORDERS_SQL = "select 1 as order_id, current_timestamp as loaded_at\n"


# --- the plan, end to end on DuckDB ---------------------------------------------


def _warehouse(tmp_path: Path, rows: int | None) -> Path:
    """The file dex reads, with ``rows`` rows in ``prod.fct_orders`` (none at
    all when ``rows`` is None)."""

    path = tmp_path / "dev.duckdb"
    with duckdb.connect(str(path)) as conn:
        conn.execute("create schema if not exists prod")
        if rows is not None:
            conn.execute(
                "create table prod.fct_orders as select range as order_id, "
                "current_timestamp as loaded_at from range(?)",
                [rows],
            )
    return path


def _manifest(tmp_path: Path) -> None:
    """The manifest dbt would write for the project once ``fct_orders`` is
    built: what names its production relation (its alias and custom schema)."""

    target = tmp_path / "analytics" / "target"
    target.mkdir(parents=True, exist_ok=True)
    node = {
        "name": "fct_orders",
        "resource_type": "model",
        "package_name": "dex_test",
        "database": "dev",
        "schema": "main",
        "alias": "fct_orders",
        "config": {"schema": None, "materialized": "table"},
        "relation_name": '"dev"."main"."fct_orders"',
        "depends_on": {"nodes": []},
    }
    (target / "manifest.json").write_text(
        json.dumps(
            {
                "metadata": {"project_name": "dex_test"},
                "nodes": {"model.dex_test.fct_orders": node},
                "sources": {},
            }
        ),
        encoding="utf-8",
    )


def _repo(tmp_path: Path, *, prod: str | None = "prod") -> Path:
    _manifest(tmp_path)
    (tmp_path / ".dex").mkdir(exist_ok=True)
    lines = ["connector: duckdb", "duckdb:", f"  path: {tmp_path / 'dev.duckdb'}"]
    if prod:
        lines.append(f"  prod: {prod}")
    lines += ["declarations:", "  render_tests: true"]
    (tmp_path / ".dex" / "config.yml").write_text(
        "\n".join(lines) + "\n", encoding="utf-8"
    )
    return tmp_path


def _plan(tmp_path: Path, capsys, declaration: dict) -> dict:
    payload = tmp_path / "edits.json"
    payload.write_text(
        json.dumps(
            {
                "edits": [
                    {
                        "path": "models/marts/fct_orders.sql",
                        "kind": "model_sql",
                        "content": ORDERS_SQL,
                    }
                ],
                "declarations": [declaration],
            }
        ),
        encoding="utf-8",
    )
    main(
        [
            "--repo-root",
            str(tmp_path),
            "transform",
            "plan",
            "orders",
            "--edits-file",
            str(payload),
        ]
    )
    return json.loads(capsys.readouterr().out)


def test_a_rendered_test_over_a_production_table_is_priced_with_its_size(
    dbt_project_dir: Path, tmp_path: Path, capsys
):
    _warehouse(tmp_path, rows=7)
    planned = _plan(_repo(tmp_path), capsys, FRESH)

    assert planned["status"] == "ok", planned["errors"]
    report = planned["data"]["generated_tests"]
    [row] = report["tests"]
    assert row["status"] == "added"
    assert row["cost"] == {
        "status": "estimated",
        "estimate": 0.0,
        "relations": ["dev.prod.fct_orders"],
    }
    cost = report["cost"]
    assert cost["prod"] == "prod"
    assert cost["paradigm"] == "free_local"
    assert cost["read_at"]
    [relation] = cost["relations"]
    assert relation["relation"] == "dev.prod.fct_orders"
    assert relation["rows"] == 7
    assert relation["object_type"] == "table"
    assert cost["per_run"] == {
        gt.EVERY_RUN: {
            "tests": 1,
            "estimated": 1,
            "unknown": 0,
            "estimate": 0.0,
            "complete": True,
        }
    }


def test_the_same_plan_with_the_table_unreadable_says_unknown_and_why(
    dbt_project_dir: Path, tmp_path: Path, capsys
):
    _warehouse(tmp_path, rows=None)
    planned = _plan(_repo(tmp_path), capsys, FRESH)

    assert planned["status"] == "ok", planned["errors"]
    report = planned["data"]["generated_tests"]
    [row] = report["tests"]
    assert row["cost"]["status"] == "unknown"
    assert row["cost"]["reason"] == test_cost.RELATION_NOT_FOUND
    assert row["cost"]["relation"] == "dev.prod.fct_orders"
    assert report["cost"]["per_run"][gt.EVERY_RUN]["complete"] is False
    assert report["cost"]["per_run"][gt.EVERY_RUN]["estimate"] is None
    assert any("partial" in w for w in planned["warnings"])


def test_with_no_prod_every_test_is_unknown_and_the_warning_names_the_key(
    dbt_project_dir: Path, tmp_path: Path, capsys
):
    _warehouse(tmp_path, rows=3)
    planned = _plan(_repo(tmp_path, prod=None), capsys, FRESH)

    assert planned["status"] == "ok", planned["errors"]
    [row] = planned["data"]["generated_tests"]["tests"]
    assert row["cost"]["reason"] == test_cost.PROD_UNSET
    assert any("duckdb.prod" in w for w in planned["warnings"])


def test_each_cadence_is_totalled_apart(dbt_project_dir: Path, tmp_path: Path, capsys):
    _warehouse(tmp_path, rows=3)
    both = {
        "model": "fct_orders",
        "columns": {
            "loaded_at": {
                "role": "time",
                "freshness": {"max_lag": "6h", "basis": "capture"},
                "continuity": {"grain": "day"},
            }
        },
    }
    planned = _plan(_repo(tmp_path), capsys, both)

    assert planned["status"] == "ok", planned["errors"]
    per_run = planned["data"]["generated_tests"]["cost"]["per_run"]
    assert set(per_run) == {gt.EVERY_RUN, gt.SCHEDULED}
    assert per_run[gt.EVERY_RUN]["tests"] == 1
    assert per_run[gt.SCHEDULED]["tests"] == 1


# --- pricing, with a fake connector ---------------------------------------------


class _Adapter:
    """A metered connector whose catalog knows ``sizes`` (identifier to
    ``(rows, bytes, object_type)``) and prices a statement at its summed bytes."""

    name = "bigquery"
    project = "proj"
    paradigm = Paradigm.BYTES_SCANNED

    def __init__(self, sizes: dict, billed: bool = False) -> None:
        self.sizes = sizes
        self.billed = billed
        self.asked: list[str] = []
        self.dev_reads: list = []
        self._dev_target = None

    def read_dev_target(self, scope) -> None:
        self.dev_reads.append(scope)
        self._dev_target = tuple(scope) if scope else None

    def table_metadata(self, identifier: str):
        self.asked.append(identifier)
        if identifier not in self.sizes:
            raise LookupError(identifier)
        rows, size, kind = self.sizes[identifier]
        meta = ObjectMeta(
            identifier=identifier,
            object_type=kind,
            schema=identifier.split(".")[-2],
            name=identifier.split(".")[-1],
            row_count=rows,
            byte_size=size,
            column_count=1,
        )
        return meta, []

    def size_estimate(self, byte_sizes) -> float:
        return float(sum(byte_sizes))

    def catalog_read_billed(self) -> bool:
        return self.billed


def _engine(connector: str = "bigquery", **target) -> SimpleNamespace:
    config = DexConfig(connector=connector, **{connector: target})
    return SimpleNamespace(config=config, connector=None)


def _node(name, *, schema="dev", database="proj", custom=None, kind="model", **extra):
    config = {"schema": custom, **extra.pop("config", {})}
    return {
        f"{kind}.p.{name}": {
            "name": name,
            "resource_type": kind,
            "package_name": "p",
            "database": database,
            "schema": schema,
            "alias": extra.pop("alias", name),
            "config": config,
            **extra,
        }
    }


def _view(tmp_path: Path, nodes: dict, sources: dict | None = None, macro: str = ""):
    if macro:
        (tmp_path / "macros").mkdir(exist_ok=True)
        (tmp_path / "macros" / "naming.sql").write_text(macro, encoding="utf-8")
    return SimpleNamespace(
        root=str(tmp_path),
        macro_paths=["macros"],
        manifest={
            "metadata": {"project_name": "p"},
            "nodes": nodes,
            "sources": sources or {},
        },
    )


def _row(model="fct_orders", cadence=gt.EVERY_RUN, reads=None, status="added"):
    row = GeneratedRow(
        {
            "model": model,
            "column": None,
            "test": "dex_x",
            "cadence": cadence,
            "claim": "c",
            "status": status,
        }
    )
    row.reads = reads
    return row


def _price(engine, rows, adapter, view):
    report = {"tests": rows}
    warnings = test_cost.price(
        engine, report, view=view, adapter_factory=lambda: adapter
    )
    return report, warnings


def test_a_test_is_priced_from_every_relation_it_reads(tmp_path: Path):
    adapter = _Adapter(
        {
            "proj.analytics.fct_orders": (100, 5_000, "table"),
            "proj.analytics.dim_customers": (10, 2_000, "table"),
        }
    )
    row = _row(
        reads=[{"model": "fct_orders"}, {"relation": "ref('dim_customers')"}],
        cadence=gt.SCHEDULED,
    )
    view = _view(tmp_path, {**_node("fct_orders"), **_node("dim_customers")})

    report, warnings = _price(
        _engine(prod="analytics", dev_dataset="dev"), [row], adapter, view
    )

    assert warnings == []
    assert row["cost"] == {
        "status": "estimated",
        "estimate": 7_000.0,
        "relations": ["proj.analytics.fct_orders", "proj.analytics.dim_customers"],
    }
    assert report["cost"]["unit"] == "bytes"
    assert report["cost"]["per_run"][gt.SCHEDULED]["estimate"] == 7_000.0
    # prod was read for this one call, then dropped.
    assert adapter.dev_reads == [["proj.analytics"], None]


def test_a_custom_schema_is_named_as_dbt_names_it_in_production(tmp_path: Path):
    adapter = _Adapter({"proj.analytics_marts.fct_orders": (1, 10, "table")})
    view = _view(tmp_path, _node("fct_orders", custom="marts", schema="dev_marts"))

    _price(_engine(prod="analytics"), [row := _row()], adapter, view)

    assert row["cost"]["relations"] == ["proj.analytics_marts.fct_orders"]


LAYERED = (
    Path(test_cost.__file__).parent / "assets" / "macros" / "generate_schema_name.sql"
).read_text(encoding="utf-8")


def test_the_layered_naming_needs_the_production_target_name(tmp_path: Path):
    adapter = _Adapter({"proj.marts_prd.fct_orders": (1, 10, "table")})
    view = _view(
        tmp_path, _node("fct_orders", custom="marts", schema="marts_dev"), macro=LAYERED
    )

    _price(_engine(prod="analytics"), [unset := _row()], adapter, view)
    engine = _engine(prod="analytics")
    engine.config.dbt_prod_target = "prd"
    _price(engine, [named := _row()], adapter, view)

    assert unset["cost"]["reason"] == test_cost.PROD_TARGET_UNSET
    assert named["cost"]["relations"] == ["proj.marts_prd.fct_orders"]


def test_a_naming_dex_cannot_reproduce_is_unknown_never_guessed(tmp_path: Path):
    adapter = _Adapter({"proj.analytics.fct_orders": (1, 10, "table")})
    override = (
        "{% macro generate_schema_name(custom_schema_name, node) %}"
        "{{ custom_schema_name or target.schema }}{% endmacro %}"
    )
    view = _view(tmp_path, _node("fct_orders"), macro=override)

    _price(_engine(prod="analytics"), [row := _row()], adapter, view)

    assert row["cost"]["reason"] == test_cost.CUSTOM_SCHEMA_NAMING
    assert adapter.asked == []


def test_a_source_is_read_only_inside_the_allowlist(tmp_path: Path):
    sources = {
        "source.p.raw.orders": {
            "source_name": "raw",
            "name": "orders",
            "database": "proj",
            "schema": "raw",
            "identifier": "orders",
        }
    }
    adapter = _Adapter(
        {"proj.raw.orders": (1, 50, "table"), "proj.analytics.fct": (1, 5, "table")}
    )
    row = _row(reads=[{"relation": "source('raw', 'orders')"}])
    view = _view(tmp_path, {}, sources)

    _price(
        _engine(prod="analytics", project="proj", datasets=["raw"]),
        [inside := _row(reads=row.reads)],
        adapter,
        view,
    )
    _price(
        _engine(prod="analytics", project="proj", datasets=["staging"]),
        [outside := _row(reads=row.reads)],
        adapter,
        view,
    )

    assert inside["cost"]["status"] == "estimated"
    assert outside["cost"]["reason"] == test_cost.OUTSIDE_ALLOWLIST


def test_a_bare_allowlist_dataset_takes_the_environment_project(
    tmp_path: Path, monkeypatch
):
    # datasets: [raw] with no bigquery.project: the bare entry is qualified
    # with the project the connection resolves from the environment, so a
    # source in raw is priced and the same source in another dataset is not
    # (#1849).
    monkeypatch.setenv("GOOGLE_CLOUD_PROJECT", "proj")
    monkeypatch.delenv("GCLOUD_PROJECT", raising=False)
    bare = SimpleNamespace(project=None, datasets=["raw"])
    assert test_cost.in_allowlist(
        "bigquery", bare, "proj.raw.orders", repo_root=tmp_path
    )
    assert not test_cost.in_allowlist(
        "bigquery", bare, "proj.other.orders", repo_root=tmp_path
    )
    assert not test_cost.in_allowlist(
        "bigquery", bare, "other.raw.orders", repo_root=tmp_path
    )
    sources = {
        "source.p.raw.orders": {
            "source_name": "raw",
            "name": "orders",
            "database": "proj",
            "schema": "raw",
            "identifier": "orders",
        },
        "source.p.other.items": {
            "source_name": "other",
            "name": "items",
            "database": "proj",
            "schema": "other",
            "identifier": "items",
        },
    }
    adapter = _Adapter(
        {"proj.raw.orders": (1, 50, "table"), "proj.other.items": (1, 50, "table")}
    )
    view = _view(tmp_path, {}, sources)
    engine = _engine(prod="analytics", datasets=["raw"])

    _price(
        engine,
        [inside := _row(reads=[{"relation": "source('raw', 'orders')"}])],
        adapter,
        view,
    )
    _price(
        engine,
        [outside := _row(reads=[{"relation": "source('other', 'items')"}])],
        adapter,
        view,
    )

    assert inside["cost"]["status"] == "estimated"
    assert outside["cost"]["reason"] == test_cost.OUTSIDE_ALLOWLIST
    assert adapter.asked == ["proj.raw.orders"]


def test_a_bare_allowlist_dataset_matches_no_project_where_none_resolves(
    tmp_path: Path, monkeypatch
):
    from exmergo_dex_core import connect

    monkeypatch.delenv("GOOGLE_CLOUD_PROJECT", raising=False)
    monkeypatch.delenv("GCLOUD_PROJECT", raising=False)

    lookups = []

    def no_credentials():
        lookups.append(1)
        raise RuntimeError("no ADC")

    monkeypatch.setattr(connect, "_default_credentials", no_credentials)
    target = SimpleNamespace(project=None, datasets=["raw"])

    inside, refusal = test_cost._allowlist_check(
        "bigquery", target, "proj.raw.orders", repo_root=tmp_path
    )
    # One price resolves the project at most once, however many relations it
    # checks against the bare entry.
    checker = test_cost._Allowlist("bigquery", target, repo_root=tmp_path)
    checker.check("proj.raw.orders")
    checker.check("proj.raw.items")
    assert len(lookups) == 2

    assert not inside
    assert refusal is not None and "no BigQuery project resolves" in refusal
    # Never an arbitrary project, and never a relation naming no project.
    assert not test_cost.in_allowlist(
        "bigquery", target, "other.raw.orders", repo_root=tmp_path
    )
    assert not test_cost.in_allowlist(
        "bigquery", target, "raw.orders", repo_root=tmp_path
    )
    # An entry that names its project still reaches its dataset.
    qualified = SimpleNamespace(project=None, datasets=["proj.raw"])
    assert test_cost.in_allowlist(
        "bigquery", qualified, "proj.raw.orders", repo_root=tmp_path
    )


def test_a_view_has_no_size_and_the_test_is_unknown(tmp_path: Path):
    adapter = _Adapter({"proj.analytics.fct_orders": (None, None, "view")})
    _price(
        _engine(prod="analytics"),
        [row := _row()],
        adapter,
        _view(tmp_path, _node("fct_orders")),
    )
    assert row["cost"]["reason"] == test_cost.NO_SIZE_IN_METADATA
    assert "a view" in row["cost"]["detail"]


def test_a_billed_catalog_is_not_read_unasked(tmp_path: Path):
    adapter = _Adapter({"proj.analytics.fct_orders": (1, 1, "table")}, billed=True)
    _price(
        _engine(prod="analytics"),
        [row := _row()],
        adapter,
        _view(tmp_path, _node("fct_orders")),
    )
    assert row["cost"]["reason"] == test_cost.METADATA_READ_BILLED
    assert adapter.asked == []


def test_an_unnamed_input_is_unknown(tmp_path: Path):
    adapter = _Adapter({"proj.analytics.fct_orders": (1, 1, "table")})
    row = _row(reads=[{"relation": None}])
    _price(
        _engine(prod="analytics"), [row], adapter, _view(tmp_path, _node("fct_orders"))
    )
    assert row["cost"]["reason"] == test_cost.RELATION_UNNAMED


def test_a_snapshot_with_a_literal_schema_is_read_there(tmp_path: Path):
    adapter = _Adapter({"proj.snapshots.orders_snap": (9, 90, "table")})
    nodes = _node(
        "orders_snap",
        kind="snapshot",
        schema="snapshots",
        config={"target_schema": "snapshots"},
    )
    row = _row(reads=[{"relation": "ref('orders_snap')"}])
    _price(_engine(prod="analytics"), [row], adapter, _view(tmp_path, nodes))
    assert row["cost"]["relations"] == ["proj.snapshots.orders_snap"]


def test_only_tests_that_run_in_production_are_priced(tmp_path: Path):
    adapter = _Adapter({"proj.analytics.fct_orders": (1, 1, "table")})
    rows = [
        _row(status="not_rendered"),
        _row(status="stale"),
        _row(status="listed_while_off"),
    ]
    report, _ = _price(
        _engine(prod="analytics"), rows, adapter, _view(tmp_path, _node("fct_orders"))
    )
    # A stale test stays in the YAML and runs, so it counts, unpriced (#1462).
    assert ["cost" in row for row in rows] == [False, True, True]
    assert rows[1]["cost"]["reason"] == test_cost.STALE_TEST
    assert report["cost"]["per_run"][gt.EVERY_RUN]["tests"] == 2


def test_a_connection_that_cannot_open_leaves_every_test_unknown(tmp_path: Path):
    def boom():
        raise RuntimeError("secret text")

    report = {"tests": [row := _row()]}
    test_cost.price(
        _engine(prod="analytics"),
        report,
        view=_view(tmp_path, _node("fct_orders")),
        adapter_factory=boom,
    )
    assert row["cost"]["reason"] == test_cost.CONNECTION_UNAVAILABLE
    assert "secret" not in json.dumps(report)


# --- each connector's price from sizes ------------------------------------------


def test_bigquery_raises_each_table_to_its_billed_minimum():
    from exmergo_dex_core.adapters.bigquery import BigQueryAdapter

    floor = 10 * 1024 * 1024
    estimate = BigQueryAdapter.size_estimate(object(), [1, 3 * floor])  # type: ignore[arg-type]
    assert estimate == 4 * floor


@pytest.mark.parametrize(
    ("module", "cls"),
    [
        ("postgres", "PostgresAdapter"),
        ("clickhouse", "ClickHouseAdapter"),
    ],
)
def test_the_db_load_connectors_price_bytes_over_their_scan_rate(module, cls):
    import importlib

    adapter_cls = getattr(
        importlib.import_module(f"exmergo_dex_core.adapters.{module}"), cls
    )
    fake = SimpleNamespace(_scan_seconds=lambda b: adapter_cls._scan_seconds(fake, b))
    assert adapter_cls.size_estimate(fake, [0]) > 0
    big = adapter_cls.size_estimate(fake, [100 * 1024**3])
    assert big > adapter_cls.size_estimate(fake, [1024**3])


def test_a_view_is_priced_on_the_tables_it_reads(tmp_path: Path):
    """dbt's default materialization keeps no size, and a test over a view
    scans what the view reads: the manifest's lineage is followed to tables."""

    adapter = _Adapter(
        {
            "proj.analytics.fct_orders": (None, None, "view"),
            "proj.analytics.raw_orders": (10, 4_000, "table"),
            "proj.raw.payments": (5, 1_000, "table"),
        }
    )
    nodes = {
        **_node(
            "fct_orders",
            depends_on={"nodes": ["model.p.int_orders"]},
            compiled_code="with __dbt__cte__int_orders as (select 1) "
            "select * from __dbt__cte__int_orders",
        ),
        **_node(
            "int_orders",
            config={"materialized": "ephemeral"},
            depends_on={"nodes": ["seed.p.raw_orders", "source.p.raw.payments"]},
            compiled_code="select * from proj.dev.raw_orders "
            "join proj.raw.payments using (order_id)",
        ),
        **_node("raw_orders", kind="seed", relation_name="proj.dev.raw_orders"),
    }
    sources = {
        "source.p.raw.payments": {
            "resource_type": "source",
            "source_name": "raw",
            "name": "payments",
            "database": "proj",
            "schema": "raw",
            "identifier": "payments",
            "relation_name": "proj.raw.payments",
        }
    }
    report, warnings = _price(
        _engine(prod="analytics"),
        [row := _row()],
        adapter,
        _view(tmp_path, nodes, sources),
    )

    assert warnings == []
    assert row["cost"]["status"] == "estimated"
    assert row["cost"]["estimate"] == 5_000.0
    assert row["cost"]["relations"] == [
        "proj.analytics.raw_orders",
        "proj.raw.payments",
    ]
    assert row["cost"]["through"] == ["proj.analytics.fct_orders", "int_orders"]
    [view] = [r for r in report["cost"]["relations"] if r["object_type"] == "view"]
    assert "reason" not in view


def test_a_view_with_no_lineage_has_no_size(tmp_path: Path):
    adapter = _Adapter({"proj.analytics.fct_orders": (None, None, "view")})
    _price(
        _engine(prod="analytics"),
        [row := _row()],
        adapter,
        _view(tmp_path, _node("fct_orders")),
    )
    assert row["cost"]["reason"] == test_cost.NO_SIZE_IN_METADATA


# --- the review's cases ---------------------------------------------------------


def test_a_model_the_manifest_does_not_hold_is_never_named_by_guess(tmp_path: Path):
    adapter = _Adapter({"proj.analytics.fct_orders": (1, 1, "table")})
    _price(_engine(prod="analytics"), [row := _row()], adapter, _view(tmp_path, {}))
    assert row["cost"]["reason"] == test_cost.NOT_IN_MANIFEST
    assert adapter.asked == []


def test_a_view_whose_sql_reads_an_untracked_table_is_unknown(tmp_path: Path):
    adapter = _Adapter(
        {
            "proj.analytics.fct_orders": (None, None, "view"),
            "proj.analytics.raw_orders": (1, 1, "table"),
        }
    )
    nodes = {
        **_node(
            "fct_orders",
            depends_on={"nodes": ["seed.p.raw_orders"]},
            compiled_code="select * from proj.dev.raw_orders "
            "join proj.legacy.hardcoded using (id)",
        ),
        **_node("raw_orders", kind="seed", relation_name="proj.dev.raw_orders"),
    }
    _price(_engine(prod="analytics"), [row := _row()], adapter, _view(tmp_path, nodes))
    assert row["cost"]["reason"] == test_cost.UNTRACKED_INPUT


def test_a_view_dbt_never_compiled_is_unverified(tmp_path: Path):
    adapter = _Adapter({"proj.analytics.fct_orders": (None, None, "view")})
    nodes = {
        **_node("fct_orders", depends_on={"nodes": ["seed.p.raw_orders"]}),
        **_node("raw_orders", kind="seed"),
    }
    _price(_engine(prod="analytics"), [row := _row()], adapter, _view(tmp_path, nodes))
    assert row["cost"]["reason"] == test_cost.LINEAGE_UNVERIFIED


def test_a_literal_schema_outside_prod_and_the_allowlist_is_not_read(tmp_path: Path):
    adapter = _Adapter({"proj.snapshots.orders_snap": (9, 90, "table")})
    nodes = _node(
        "orders_snap",
        kind="snapshot",
        schema="snapshots",
        config={"target_schema": "snapshots"},
    )
    row = _row(reads=[{"relation": "ref('orders_snap')"}])
    _price(
        _engine(prod="analytics", project="proj", datasets=["raw"]),
        [row],
        adapter,
        _view(tmp_path, nodes),
    )
    assert row["cost"]["reason"] == test_cost.OUTSIDE_ALLOWLIST
    assert adapter.asked == []
    assert adapter.dev_reads == []


def test_a_package_qualified_ref_resolves_in_that_package(tmp_path: Path):
    adapter = _Adapter(
        {
            "proj.analytics.orders": (1, 10, "table"),
            "proj.analytics.pkg_orders": (1, 70, "table"),
        }
    )
    package_node = _node("orders", alias="pkg_orders")
    package_node["model.p.orders"]["package_name"] = "shopify"
    nodes = {"model.shopify.orders": package_node["model.p.orders"], **_node("orders")}
    row = _row(reads=[{"relation": "ref('shopify', 'orders')"}])
    missing = _row(reads=[{"relation": "ref('stripe', 'orders')"}])
    _price(_engine(prod="analytics"), [row, missing], adapter, _view(tmp_path, nodes))
    assert row["cost"]["relations"] == ["proj.analytics.pkg_orders"]
    assert missing["cost"]["reason"] == test_cost.NOT_IN_MANIFEST


def test_a_stale_test_still_runs_and_keeps_its_cadence_partial(tmp_path: Path):
    adapter = _Adapter({"proj.analytics.fct_orders": (1, 1, "table")})
    rows = [_row(), _row(status="stale")]
    report, warnings = _price(
        _engine(prod="analytics"), rows, adapter, _view(tmp_path, _node("fct_orders"))
    )
    assert rows[1]["cost"]["reason"] == test_cost.STALE_TEST
    assert report["cost"]["per_run"][gt.EVERY_RUN]["tests"] == 2
    assert report["cost"]["per_run"][gt.EVERY_RUN]["complete"] is False
    assert warnings


def test_an_estimator_that_fails_on_one_test_prices_the_rest(tmp_path: Path):
    class Flaky(_Adapter):
        calls = 0

        def size_estimate(self, byte_sizes):
            Flaky.calls += 1
            if Flaky.calls == 1:
                raise RuntimeError("secret words")
            return float(sum(byte_sizes))

    adapter = Flaky(
        {
            "proj.analytics.fct_orders": (1, 5, "table"),
            "proj.analytics.dim": (1, 7, "table"),
        }
    )
    nodes = {**_node("fct_orders"), **_node("dim")}
    rows = [_row(), _row(model="dim")]
    report, _ = _price(_engine(prod="analytics"), rows, adapter, _view(tmp_path, nodes))
    assert rows[0]["cost"]["reason"] == test_cost.ESTIMATE_FAILED
    assert "secret" not in json.dumps(report)
    assert rows[1]["cost"]["estimate"] == 7.0


def test_bigquery_prod_is_compared_to_dev_as_a_full_address():
    from exmergo_dex_core.config import BigQueryTarget

    target = BigQueryTarget(
        project="dev-project", dev_dataset="analytics", prod="prod-project.analytics"
    )
    assert target.prod == "prod-project.analytics"
    with pytest.raises(ValueError, match="dev namespace"):
        BigQueryTarget(project="p", dev_dataset="analytics", prod="p.analytics")


def test_a_listed_test_is_priced_from_the_arguments_it_keeps():
    """A listed test is left as written, so a parent a person changed under the
    same claim is what it reads, not the declaration's."""

    from exmergo_dex_core.transform.declarations import _report_rows

    spec = {
        "dex_parent_population": {
            "arguments": {"parent": "ref('stg_customers')"},
            "config": {"meta": {"dex": {"claim": "abc"}}},
        }
    }
    planned = {
        "model": "fct",
        "column": None,
        "test": "dex_parent_population",
        "cadence": gt.SCHEDULED,
        "claim": "abc",
        "variant": None,
        "enabled": True,
        "off_reason": None,
        "reads": [
            {"model": "fct"},
            {"relation": "ref('stg_customers')", "key": "parent"},
        ],
        "spec": spec,
    }
    content = (
        "version: 2\nmodels:\n  - name: fct\n    data_tests:\n"
        "      - dex_parent_population:\n"
        "          arguments: {parent: \"ref('dim_customers')\"}\n"
        "          config: {meta: {dex: {claim: abc}}}\n"
    )
    [row] = _report_rows(content, content, [planned])
    assert row["status"] == "already_listed"
    assert row.reads == [{"model": "fct"}, {"relation": "ref('dim_customers')"}]
    [added] = _report_rows(None, content, [planned])
    assert added.reads[1]["relation"] == "ref('stg_customers')"


def test_bigquery_quoted_view_sql_is_read_in_its_own_dialect(tmp_path: Path):
    adapter = _Adapter(
        {
            "proj.analytics.fct_orders": (None, None, "view"),
            "proj.analytics.raw_orders": (1, 3, "table"),
        }
    )
    nodes = {
        **_node(
            "fct_orders",
            depends_on={"nodes": ["seed.p.raw_orders"]},
            compiled_code="select * from `my-proj`.`dev`.`raw_orders`",
        ),
        **_node(
            "raw_orders",
            kind="seed",
            database="my-proj",
            relation_name="`my-proj`.`dev`.`raw_orders`",
        ),
    }
    _price(_engine(prod="analytics"), [row := _row()], adapter, _view(tmp_path, nodes))
    assert row["cost"]["status"] == "estimated", row["cost"]


def test_a_placement_the_plan_changes_is_not_priced_from_the_manifest(tmp_path: Path):
    """A plan that renames a model's alias builds it elsewhere than the
    manifest says, so the old relation's size is not its cost."""

    from exmergo_dex_core.transform.plans import EditKind, PlanEdit

    (tmp_path / "models").mkdir()
    (tmp_path / "models" / "fct_orders.sql").write_text(
        "{{ config(alias='fct_orders') }}\nselect 1 as id\n", encoding="utf-8"
    )
    adapter = _Adapter({"proj.analytics.fct_orders": (1, 1, "table")})
    renamed = PlanEdit(
        path="models/fct_orders.sql",
        kind=EditKind.MODEL_SQL,
        new_content="{{ config(alias='orders') }}\nselect 1 as id\n",
    )
    unchanged = PlanEdit(
        path="models/fct_orders.sql",
        kind=EditKind.MODEL_SQL,
        new_content="{{ config(alias='fct_orders') }}\nselect 2 as id\n",
    )
    view = _view(tmp_path, _node("fct_orders"))
    for edit, expected in ((renamed, test_cost.PLACEMENT_CHANGED), (unchanged, None)):
        report = {"tests": [row := _row()]}
        test_cost.price(
            _engine(prod="analytics"),
            report,
            view=view,
            adapter_factory=lambda: adapter,
            edits=[edit],
        )
        assert row["cost"].get("reason") == expected
    project = PlanEdit(
        path="dbt_project.yml",
        kind=EditKind.PROJECT_YML,
        new_content="name: p\nmodels:\n  p:\n    +schema: marts\n",
    )
    assert test_cost.placement_changes(tmp_path, [project]) == (frozenset(), True)


VERSIONED_YML = """\
version: 2
models:
  - name: m
    latest_version: 2
    versions:
      - v: 1
        defined_in: m_legacy
      - v: 2
"""


def _versioned(tmp_path: Path) -> SimpleNamespace:
    """A versioned model ``m``: v1 built from ``m_legacy.sql`` (its
    ``defined_in``), v2 the latest from ``m_v2.sql``, each in the manifest."""

    (tmp_path / "models").mkdir()
    (tmp_path / "models" / "m.yml").write_text(VERSIONED_YML, encoding="utf-8")
    for stem in ("m_legacy", "m_v2"):
        (tmp_path / "models" / f"{stem}.sql").write_text(
            "select 1 as id\n", encoding="utf-8"
        )
    nodes = {
        f"model.p.m.v{v}": _node("m", alias=f"m_v{v}", version=v, latest_version=2)[
            "model.p.m"
        ]
        for v in (1, 2)
    }
    return _view(tmp_path, nodes)


@pytest.mark.parametrize(
    ("kind", "path", "content", "named", "moved"),
    [
        # The model's config: every version builds elsewhere.
        pytest.param(
            "schema_yml",
            "models/m.yml",
            VERSIONED_YML.replace(
                "    latest_version: 2\n",
                "    latest_version: 2\n    config: {alias: moved}\n",
            ),
            {"m"},
            {"m.v1", "m.v2", "m"},
            id="model_config",
        ),
        # A version's own config, which dbt merges over the model's.
        pytest.param(
            "schema_yml",
            "models/m.yml",
            VERSIONED_YML.replace(
                "      - v: 2\n", "      - v: 2\n        config: {alias: moved}\n"
            ),
            {"m.v2"},
            {"m.v2", "m"},
            id="version_config",
        ),
        # A version file's config(), read as the version it builds: v1's file
        # is m_legacy.sql, which no stem rule names.
        pytest.param(
            "model_sql",
            "models/m_legacy.sql",
            "{{ config(alias='moved') }}\nselect 1 as id\n",
            {"m.v1"},
            {"m.v1"},
            id="defined_in_file",
        ),
        pytest.param(
            "model_sql",
            "models/m_v2.sql",
            "{{ config(schema='x') }}\nselect 1 as id\n",
            {"m.v2"},
            {"m.v2", "m"},
            id="version_file",
        ),
        # The pairs: the same files with no placement changed read as today.
        pytest.param(
            "schema_yml",
            "models/m.yml",
            VERSIONED_YML.replace(
                "    latest_version: 2\n",
                "    latest_version: 2\n    description: d\n",
            ),
            set(),
            set(),
            id="yaml_unmoved",
        ),
        pytest.param(
            "model_sql",
            "models/m_legacy.sql",
            "select 2 as id\n",
            set(),
            set(),
            id="defined_in_file_unmoved",
        ),
        pytest.param(
            "model_sql",
            "models/m_v2.sql",
            "select 2 as id\n",
            set(),
            set(),
            id="version_file_unmoved",
        ),
    ],
)
def test_a_versions_placement_the_plan_changes_is_not_priced_from_the_manifest(
    tmp_path: Path, kind, path, content, named, moved
):
    """A plan that moves a version builds it elsewhere than the manifest says,
    whether it changes the model's config, the version's own, or the
    version's file; a version it leaves in place is priced as before."""

    from exmergo_dex_core.transform.plans import EditKind, PlanEdit

    view = _versioned(tmp_path)
    edit = PlanEdit(path=path, kind=EditKind(kind), new_content=content)
    assert test_cost.placement_changes(tmp_path, [edit], view=view) == (
        frozenset(named),
        False,
    )
    adapter = _Adapter(
        {
            "proj.analytics.m_v1": (1, 1, "table"),
            "proj.analytics.m_v2": (1, 1, "table"),
        }
    )
    # A bare ref reads the latest version, and moves with it.
    rows = {label: _row(model=label) for label in ("m.v1", "m.v2", "m")}
    test_cost.price(
        _engine(prod="analytics"),
        {"tests": list(rows.values())},
        view=view,
        adapter_factory=lambda: adapter,
        edits=[edit],
    )
    for label, row in rows.items():
        if label in moved:
            assert row["cost"].get("reason") == test_cost.PLACEMENT_CHANGED, label
        else:
            assert row["cost"]["status"] == "estimated", (label, row["cost"])


def test_a_deleted_or_redefined_version_file_is_placed_by_its_version(tmp_path: Path):
    """A version file the plan deletes is read as the version it built, and a
    version moved to another file by ``defined_in`` builds from that file's
    config(): each is named by the version's label, never left complete."""

    from exmergo_dex_core.edits import EditOp
    from exmergo_dex_core.transform.plans import EditKind, PlanEdit

    view = _versioned(tmp_path)
    (tmp_path / "models" / "m_v2.sql").write_text(
        "{{ config(alias='m_v2') }}\nselect 1 as id\n", encoding="utf-8"
    )
    deleted = PlanEdit(
        path="models/m_v2.sql", kind=EditKind.MODEL_SQL, op=EditOp.DELETE
    )
    assert test_cost.placement_changes(tmp_path, [deleted], view=view) == (
        frozenset({"m.v2"}),
        False,
    )
    redefined = PlanEdit(
        path="models/m.yml",
        kind=EditKind.SCHEMA_YML,
        new_content=VERSIONED_YML.replace("m_legacy", "m_other"),
    )
    assert test_cost.placement_changes(tmp_path, [redefined], view=view) == (
        frozenset({"m.v1"}),
        False,
    )
    # The pairs: a version file whose deletion moves no config(), and the same
    # defined_in written again, read as today.
    (tmp_path / "models" / "m_v2.sql").write_text("select 1 as id\n", encoding="utf-8")
    assert test_cost.placement_changes(tmp_path, [deleted], view=view) == (
        frozenset(),
        False,
    )
    same = PlanEdit(
        path="models/m.yml",
        kind=EditKind.SCHEMA_YML,
        new_content=VERSIONED_YML + "    description: d\n",
    )
    assert test_cost.placement_changes(tmp_path, [same], view=view) == (
        frozenset(),
        False,
    )


@pytest.mark.parametrize(
    "target",
    [
        {"host": "wg.123.us-east-1.redshift-serverless.amazonaws.com", "dbname": "d"},
        {"workgroup": "wg"},
    ],
)
def test_a_serverless_endpoint_is_told_apart_before_connecting(tmp_path, target):
    def never():
        raise AssertionError("opened a connection")

    report = {"tests": [row := _row()]}
    test_cost.price(
        _engine("redshift", prod="analytics", **target),
        report,
        view=_view(tmp_path, _node("fct_orders")),
        adapter_factory=never,
    )
    assert row["cost"]["reason"] == test_cost.METADATA_READ_BILLED


def test_a_provisioned_endpoint_is_read(tmp_path, monkeypatch):
    monkeypatch.delenv("REDSHIFT_HOST", raising=False)
    adapter = _Adapter({"proj.analytics.fct_orders": (1, 4, "table")})
    report = {"tests": [row := _row()]}
    engine = _engine(
        "redshift",
        prod="analytics",
        host="c.abc.us-east-1.redshift.amazonaws.com",
        dbname="d",
    )
    # The fake adapter can also estimate a cost when no endpoint resolves.
    _, _, compute = resolve_redshift_connection(
        engine.config.redshift, os.environ, tmp_path
    )
    assert compute and compute["kind"] == "provisioned"
    test_cost.price(
        engine,
        report,
        view=_view(tmp_path, _node("fct_orders")),
        adapter_factory=lambda: adapter,
    )
    assert row["cost"]["status"] == "estimated"


def test_a_model_database_override_is_read_only_inside_the_allowlist(tmp_path: Path):
    adapter = _Adapter({"other.analytics.fct_orders": (1, 1, "table")})
    nodes = _node("fct_orders", database="other", config={"database": "other"})
    _price(
        _engine(prod="analytics", project="proj", datasets=["raw"]),
        [row := _row()],
        adapter,
        _view(tmp_path, nodes),
    )
    assert row["cost"]["reason"] == test_cost.OUTSIDE_ALLOWLIST
    assert adapter.asked == []
    assert adapter.dev_reads == []


def test_a_host_supplied_redshift_connection_is_not_opened(tmp_path):
    """A host's connection carries no compute facts, so it may be Serverless."""

    def never():
        raise AssertionError("opened a connection")

    engine = _engine("redshift", prod="analytics", host="c.redshift.amazonaws.com")
    engine.connection = object()
    report = {"tests": [row := _row()]}
    test_cost.price(
        engine,
        report,
        view=_view(tmp_path, _node("fct_orders")),
        adapter_factory=never,
    )
    assert row["cost"]["reason"] == test_cost.METADATA_READ_BILLED


def test_a_motherduck_relation_is_named_in_the_token_s_database(tmp_path: Path):
    """MotherDuck keys a relation `database.schema.table`, the one database the
    token reads, and prices a test in compute-seconds from its bytes (#1817)."""

    from exmergo_dex_core import motherduck_pricing as pricing

    class _MotherDuck(_Adapter):
        name = "motherduck"
        project = None
        paradigm = Paradigm.COMPUTE_TIME
        target = SimpleNamespace(database="shop", instance="pulse")

        def size_estimate(self, byte_sizes) -> float:
            return pricing.statement_seconds(sum(byte_sizes), "pulse")

    adapter = _MotherDuck({"shop.analytics.fct_orders": (100, 5_000, "table")})
    row = _row(reads=[{"model": "fct_orders"}])
    view = _view(tmp_path, _node("fct_orders", database="shop"))

    report, warnings = _price(
        _engine("motherduck", database="shop", prod="analytics"), [row], adapter, view
    )

    assert warnings == []
    assert row["cost"]["relations"] == ["shop.analytics.fct_orders"]
    assert row["cost"]["estimate"] == pricing.PULSE_STATEMENT_MINIMUM_SECONDS
    assert report["cost"]["unit"] == "seconds"


@pytest.mark.parametrize(
    "destination,expected", [("new", "proj.raw.new"), ("{{ var('table') }}", None)]
)
@pytest.mark.parametrize("kind", ["schema_yml", "semantic_yml"])
def test_source_placement_in_plan(tmp_path, destination, expected, kind):
    from exmergo_dex_core.edits import EditOp
    from exmergo_dex_core.transform.plans import EditKind, PlanEdit

    old = (
        "sources: [{name: raw, database: proj, "
        "tables: [{name: orders, identifier: old}]}]"
    )
    path = "models/sources.yml"
    view = _view(
        tmp_path,
        {},
        {
            "source.p.raw.orders": {
                "source_name": "raw",
                "name": "orders",
                "database": "proj",
                "schema": "raw",
                "identifier": "old",
            }
        },
    )
    view.files = {path: SimpleNamespace(content=old)}
    edit = PlanEdit(
        path=path,
        kind=EditKind(kind),
        op=EditOp.UPSERT,
        new_content=old.replace("old", f'"{destination}"'),
    )
    adapter = _Adapter(
        {"proj.raw.old": (1, 50, "table"), "proj.raw.new": (1, 500, "table")}
    )
    row = _row(reads=[{"relation": "source('raw', 'orders')"}])
    test_cost.price(
        _engine(prod="analytics", project="proj", datasets=["raw"]),
        {"tests": [row]},
        view=view,
        edits=[edit],
        adapter_factory=lambda: adapter,
    )
    assert adapter.asked == ([expected] if expected else [])
    if expected:
        assert row["cost"]["estimate"] == 500
    else:
        assert row["cost"]["reason"] == "placement_changed"


@pytest.mark.parametrize(
    "owner,expected,size", [("a", "new", 100), ("b", "orders", 10)]
)
def test_scheduled_check_through_view_uses_renamed_source(
    tmp_path, monkeypatch, owner, expected, size
):
    from exmergo_dex_core.edits import EditOp
    from exmergo_dex_core.transform import orchestration_jobs_plan as jobs
    from exmergo_dex_core.transform.plans import EditKind, PlanEdit

    key = f"source.{owner}.raw.orders"
    view = _view(
        tmp_path,
        _node(
            "orders_view",
            depends_on={"nodes": [key]},
            compiled_code="select * from proj.raw.orders",
        ),
        {
            key: {
                "package_name": owner,
                "resource_type": "source",
                "source_name": "raw",
                "name": "orders",
                "database": "proj",
                "schema": "raw",
                "identifier": "orders",
                "relation_name": "proj.raw.orders",
            }
        },
    )
    before = "sources: [{name: raw, database: proj, tables: [{name: orders}]}]"
    before = before.replace("name: raw", "name: raw, overrides: a")
    path = "models/sources.yml"
    view.files = {path: SimpleNamespace(content=before)}
    edit = PlanEdit(
        path=path,
        kind=EditKind.SCHEMA_YML,
        op=EditOp.UPSERT,
        new_content=before.replace("orders}", "orders, identifier: new}"),
    )
    adapter = _Adapter(
        {
            "proj.analytics.orders_view": (1, None, "view"),
            "proj.raw.orders": (1, 10, "table"),
            "proj.raw.new": (1, 100, "table"),
        }
    )
    engine = _engine(prod="analytics", project="proj", datasets=["raw"])
    engine._adapter = lambda _: adapter
    monkeypatch.setattr(test_cost, "_load_view", lambda _: view)
    job = {"name": "checks", "runs_per_day": 1}
    jobs._price(
        engine,
        job,
        [{"model": "orders_view", "test": "unique", "monitor": False}],
        edits=[edit],
    )
    assert adapter.asked == ["proj.analytics.orders_view", f"proj.raw.{expected}"]
    assert job["price"]["by_test"][0]["cost"]["estimate"] == size


@pytest.mark.parametrize(
    "before,after,expected",
    [
        (
            "overrides: a, schema: landing",
            "overrides: a, schema: other",
            "proj.other.api_orders",
        ),
        (
            "overrides: a, tables: [{name: orders}]",
            "overrides: a, database: next, tables: [{name: orders}]",
            "next.landing.api_orders",
        ),
        ("overrides: a, schema: landing", "overrides: a", None),
        (
            "description: unrelated",
            "database: proj, tables: [{name: orders}]",
            "proj.raw.orders",
        ),
    ],
)
def test_package_source_placement(tmp_path, before, after, expected):
    from exmergo_dex_core.edits import EditOp
    from exmergo_dex_core.transform.plans import EditKind, PlanEdit

    view = _view(
        tmp_path,
        {},
        {
            "source.a.raw.orders": {
                "package_name": "a",
                "source_name": "raw",
                "name": "orders",
                "database": "proj",
                "schema": "landing",
                "identifier": "api_orders",
            }
        },
    )
    path = "models/sources.yml"

    def declaration(fields):
        return "sources: [{name: raw, " + fields + "}]"

    view.files = {
        path: SimpleNamespace(
            content=declaration(before)
            if before.startswith("overrides")
            else "version: 2"
        )
    }
    edit = PlanEdit(
        path=path,
        kind=EditKind.SCHEMA_YML,
        op=EditOp.UPSERT,
        new_content=declaration(after),
    )
    adapter = _Adapter({"proj.landing.api_orders": (1, 10, "table")})
    row = _row(reads=[{"relation": "source('raw', 'orders')"}])
    test_cost.price(
        _engine(prod="analytics"),
        {"tests": [row]},
        view=view,
        edits=[edit],
        adapter_factory=lambda: adapter,
    )
    assert adapter.asked == ([expected] if expected else [])
    if expected is None:
        assert row["cost"]["reason"] == "placement_changed"
