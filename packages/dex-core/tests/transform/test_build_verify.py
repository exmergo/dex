"""The sweep `transform build --verify` folds onto a run, judged on its own.

Everything here is the orchestration and the suppression policy: which findings
a build's sweep is entitled to report, which it must decline to report and say
so, and what it does when the thing it needs is not there. The detectors
themselves are `maintain.verify`'s and are tested there.
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from pathlib import Path

import pytest

from exmergo_dex_core.config import MaintainConfig
from exmergo_dex_core.envelope import Paradigm
from exmergo_dex_core.errors import DexError
from exmergo_dex_core.guards.cost_guard import OverCeilingError
from exmergo_dex_core.transform.verify import (
    MAX_FINDINGS,
    built_models,
    verify_build,
)


@dataclass
class _Meta:
    identifier: str
    row_count: int | None = None


@dataclass
class _CountResult:
    """One row of ``dex_rows_<n>`` aliases, as the batched count returns it."""

    columns: list[str]
    cells: list[list[int]]


class _StubAdapter:
    """Enough adapter for the sweep: a dialect, an object list, no cost gate."""

    name = "duckdb"
    dialect = "duckdb"
    paradigm = Paradigm.FREE_LOCAL

    def __init__(self, objects: list[_Meta], counts: dict[str, int] | None = None):
        self._objects = objects
        self._counts = counts or {}
        self.queries: list[str] = []

    def list_objects(self, *, include_views: bool = True):
        return list(self._objects)

    def run_query(self, sql, max_rows=None, timeout_seconds=None):
        self.queries.append(sql)
        values = list(self._counts.values())
        return _CountResult(
            columns=[f"dex_rows_{i}" for i in range(len(values))], cells=[values]
        )


@dataclass
class _Query:
    timeout_seconds: float = 30.0


@dataclass
class _Config:
    query: _Query = field(default_factory=_Query)
    maintain: MaintainConfig = field(default_factory=MaintainConfig)


class _Engine:
    """Only what the sweep reads off the engine: one timeout, and the findings
    the config acknowledges."""

    config = _Config()


def _artifacts(project: Path, nodes: dict, results: list[dict]) -> None:
    target = project / "target"
    target.mkdir(parents=True, exist_ok=True)
    (target / "manifest.json").write_text(
        json.dumps({"nodes": nodes}), encoding="utf-8"
    )
    (target / "run_results.json").write_text(
        json.dumps({"results": results}), encoding="utf-8"
    )


def _summary(nodes: list[dict], *, success: bool = True) -> dict:
    return {"target": "dev", "success": success, "returncode": 0, "nodes": nodes}


def _node(unique_id: str, status: str = "success") -> dict:
    return {"unique_id": unique_id, "name": unique_id.split(".")[-1], "status": status}


def _sweep(project: Path, summary: dict, adapter=None, **kwargs):
    def opener():
        if adapter is None:
            raise DexError("no connection in this test")
        return adapter

    return verify_build(
        _Engine(),
        project,
        summary,
        resolve_adapter=kwargs.pop("resolve_adapter", opener),
    )


# --- scope --------------------------------------------------------------------


def test_the_scope_is_the_models_this_build_ran():
    summary = _summary(
        [
            _node("model.shop.stg_orders"),
            _node("model.shop.fct_orders"),
            _node("test.shop.not_null_stg_orders_id.3249b83c15", status="pass"),
            _node("snapshot.shop.snap_hosts"),
        ]
    )
    assert built_models(summary) == {
        "model.shop.stg_orders": "stg_orders",
        "model.shop.fct_orders": "fct_orders",
    }


def test_a_summary_without_unique_ids_scopes_to_nothing():
    """A build from before ids were carried is not a build of every model."""

    assert built_models({"nodes": [{"name": "stg_orders", "status": "success"}]}) == {}


# --- versioned models ---------------------------------------------------------
#
# dbt writes a versioned model's id as `model.<package>.<name>.v<N>` and keeps
# its `name` across versions. The sweep's scope once read `v2` off the id, so a
# versioned model dropped out of row population and nothing said so.


def _versioned_project(project: Path) -> None:
    nodes = {
        "model.shop.fct_orders": {
            "name": "fct_orders",
            "resource_type": "model",
            "relation_name": '"warehouse"."dbt_dev"."fct_orders"',
            "compiled_code": 'select * from "warehouse"."raw"."orders"',
            "config": {"materialized": "table"},
        },
        **{
            f"model.shop.dim_customers.v{v}": {
                "name": "dim_customers",
                "resource_type": "model",
                "version": v,
                "latest_version": 2,
                "relation_name": f'"warehouse"."dbt_dev"."dim_customers_v{v}"',
                "compiled_code": 'select * from "warehouse"."raw"."customers"',
                "config": {"materialized": "table"},
            }
            for v in (1, 2)
        },
    }
    _artifacts(project, nodes=nodes, results=[])


def _versioned_warehouse(counts: dict[str, int]) -> _StubAdapter:
    """A free connector counts with one batched query, answered in the order
    the batch names its relations, which is sorted."""

    relations = [
        "warehouse.raw.orders",
        "warehouse.raw.customers",
        "warehouse.dbt_dev.fct_orders",
        "warehouse.dbt_dev.dim_customers_v1",
        "warehouse.dbt_dev.dim_customers_v2",
    ]
    return _StubAdapter(
        [_Meta(relation) for relation in relations],
        counts=dict(sorted(counts.items())),
    )


def test_a_versioned_model_the_build_ran_is_in_the_scope(tmp_path: Path):
    _versioned_project(tmp_path)
    summary = _summary(
        [
            {"unique_id": "model.shop.fct_orders", "status": "success"},
            {"unique_id": "model.shop.dim_customers.v2", "status": "success"},
        ]
    )
    adapter = _versioned_warehouse(
        {
            "warehouse.dbt_dev.dim_customers_v2": 40,
            "warehouse.dbt_dev.fct_orders": 100,
            "warehouse.raw.customers": 100,
            "warehouse.raw.orders": 100,
        }
    )
    result = _sweep(tmp_path, summary, adapter)
    assert result.scope == ["dim_customers.v2", "fct_orders"]
    assert "row_population" not in result.suppressed, result.suppressed
    assert [(f.code, f.identifier) for f in result.findings] == [
        ("row_loss", "dim_customers.v2")
    ]


def test_a_build_of_one_version_does_not_judge_the_other(tmp_path: Path):
    """Both versions share a name, which is why the scope is keyed by id: a
    build that ran v2 neither counts v1 nor names it."""

    _versioned_project(tmp_path)
    adapter = _versioned_warehouse(
        {"warehouse.dbt_dev.dim_customers_v2": 40, "warehouse.raw.customers": 100}
    )
    summary = _summary(
        [{"unique_id": "model.shop.dim_customers.v2", "status": "success"}]
    )
    result = _sweep(tmp_path, summary, adapter)
    assert result.scope == ["dim_customers.v2"]
    assert [f.identifier for f in result.findings] == ["dim_customers.v2"]
    assert not any("dim_customers_v1" in q for q in adapter.queries)
    assert not any("dim_customers.v1" in w for w in result.warnings)


# --- what always runs, and what never does ------------------------------------


def test_build_status_findings_are_free_and_need_no_connection(tmp_path: Path):
    _artifacts(
        tmp_path,
        nodes={
            "model.shop.fct_orders": {"name": "fct_orders", "resource_type": "model"},
            "model.shop.dim_orders": {
                "name": "dim_orders",
                "resource_type": "model",
                "depends_on": {"nodes": ["model.shop.fct_orders"]},
            },
        },
        results=[
            {
                "unique_id": "model.shop.fct_orders",
                "status": "error",
                "message": "boom",
            },
            {"unique_id": "model.shop.dim_orders", "status": "skipped"},
        ],
    )
    result = _sweep(
        tmp_path,
        _summary([_node("model.shop.fct_orders"), _node("model.shop.dim_orders")]),
    )
    codes = {f.code for f in result.findings}
    assert codes == {"node_failed", "node_skipped"}
    skipped = next(f for f in result.findings if f.code == "node_skipped")
    assert skipped.data["caused_by"] == "fct_orders"


def test_a_warning_node_is_reported_rather_than_dropped(tmp_path: Path):
    """The case the field report raised: seventeen warns and no way to name them."""

    _artifacts(
        tmp_path,
        nodes={
            "test.shop.relationships_orders_customer.abc123": {
                "name": "relationships_orders_customer",
                "resource_type": "test",
            }
        },
        results=[
            {
                "unique_id": "test.shop.relationships_orders_customer.abc123",
                "status": "warn",
                "message": "got 12 results, configured to warn if != 0",
            }
        ],
    )
    result = _sweep(tmp_path, _summary([]))
    warned = [f for f in result.findings if f.code == "node_warned"]
    assert len(warned) == 1
    assert warned[0].identifier == "relationships_orders_customer"
    assert warned[0].severity == "low"
    assert "12 results" in warned[0].detail


def test_no_relation_is_never_reported_from_a_build(tmp_path: Path):
    """dbt just said it built these; the catalog is not a better authority."""

    _artifacts(
        tmp_path,
        nodes={
            "model.shop.fct_orders": {"name": "fct_orders", "resource_type": "model"}
        },
        results=[{"unique_id": "model.shop.fct_orders", "status": "success"}],
    )
    result = _sweep(tmp_path, _summary([_node("model.shop.fct_orders")]))
    assert not any(f.code == "no_relation" for f in result.findings)
    assert "run results are authoritative" in result.suppressed["no_relation"]


# --- suppression, each with its own reason ------------------------------------


def test_a_failed_build_suppresses_row_population_and_says_why(tmp_path: Path):
    _artifacts(
        tmp_path,
        nodes={
            "model.shop.fct_orders": {"name": "fct_orders", "resource_type": "model"}
        },
        results=[
            {"unique_id": "model.shop.fct_orders", "status": "error", "message": "x"}
        ],
    )
    result = _sweep(
        tmp_path,
        _summary([_node("model.shop.fct_orders", status="error")], success=False),
    )
    assert "did not complete" in result.suppressed["row_population"]
    assert any(f.code == "node_failed" for f in result.findings)


def test_an_unreachable_warehouse_suppresses_rather_than_raises(tmp_path: Path):
    _artifacts(
        tmp_path,
        nodes={
            "model.shop.fct_orders": {"name": "fct_orders", "resource_type": "model"}
        },
        results=[{"unique_id": "model.shop.fct_orders", "status": "success"}],
    )
    result = _sweep(tmp_path, _summary([_node("model.shop.fct_orders")]))
    assert result.ran is True
    assert "warehouse unreachable" in result.suppressed["row_population"]


def test_a_build_that_ran_no_models_says_so(tmp_path: Path):
    _artifacts(tmp_path, nodes={}, results=[])
    result = _sweep(
        tmp_path, _summary([_node("test.shop.some_test.abc", status="pass")])
    )
    assert result.suppressed["row_population"] == "this build ran no models"


def test_a_dev_target_outside_the_read_scope_is_named_not_guessed_at(tmp_path: Path):
    """The metered default: dbt writes where dex is not looking.

    Without this the sweep would report every model as having no relation, or
    quietly compare nothing and look clean. Both are worse than saying it.
    """

    _artifacts(
        tmp_path,
        nodes={
            "model.shop.fct_orders": {
                "name": "fct_orders",
                "resource_type": "model",
                "relation_name": '"warehouse"."dbt_dev"."fct_orders"',
                "compiled_code": 'select * from "warehouse"."raw"."orders"',
                "config": {"materialized": "table"},
            }
        },
        results=[{"unique_id": "model.shop.fct_orders", "status": "success"}],
    )
    adapter = _StubAdapter([_Meta("warehouse.raw.orders", 100)])
    result = _sweep(tmp_path, _summary([_node("model.shop.fct_orders")]), adapter)
    assert "outside dex's read scope" in result.suppressed["row_population"]
    assert not any(f.axis == "row_population" for f in result.findings)


# --- the cap, and the one thing that is allowed to escape ---------------------


def test_the_finding_cap_binds_and_says_that_it_did(tmp_path: Path):
    count = MAX_FINDINGS + 5
    nodes = {
        f"model.shop.m{i}": {"name": f"m{i}", "resource_type": "model"}
        for i in range(count)
    }
    results = [
        {"unique_id": f"model.shop.m{i}", "status": "error", "message": "boom"}
        for i in range(count)
    ]
    _artifacts(tmp_path, nodes=nodes, results=results)
    result = _sweep(
        tmp_path, _summary([_node(f"model.shop.m{i}") for i in range(count)])
    )
    assert len(result.findings) == MAX_FINDINGS
    assert any("further finding(s) are not listed" in w for w in result.warnings)


def test_a_cost_refusal_is_not_downgraded_to_a_warning(tmp_path: Path):
    """Every other failure here becomes a suppression reason. Not this one: a
    budget the caller set is theirs, and spending past it to finish a sweep is
    the one thing the sweep must not do."""

    _artifacts(
        tmp_path,
        nodes={
            "model.shop.fct_orders": {"name": "fct_orders", "resource_type": "model"}
        },
        results=[{"unique_id": "model.shop.fct_orders", "status": "success"}],
    )

    def opener():
        raise OverCeilingError("estimated cost exceeds the ceiling")

    with pytest.raises(OverCeilingError):
        _sweep(
            tmp_path,
            _summary([_node("model.shop.fct_orders")]),
            resolve_adapter=opener,
        )


def test_generated_sql_is_a_note_and_a_missing_parent_still_warns(tmp_path: Path):
    _artifacts(
        tmp_path,
        nodes={
            "model.shop.metricflow_time_spine": {
                "name": "metricflow_time_spine",
                "resource_type": "model",
                "relation_name": '"warehouse"."dbt_dev"."metricflow_time_spine"',
                "compiled_code": (
                    "select cast(range as date) as date_day "
                    "from range(date '2020-01-01', date '2030-01-01', interval 1 day)"
                ),
            },
            "model.shop.fct_orders": {
                "name": "fct_orders",
                "resource_type": "model",
                "relation_name": '"warehouse"."dbt_dev"."fct_orders"',
                "compiled_code": 'select * from "warehouse"."raw"."orders"',
            },
        },
        results=[{"unique_id": "model.shop.fct_orders", "status": "success"}],
    )
    adapter = _StubAdapter(
        [_Meta("warehouse.dbt_dev.fct_orders")],
        counts={"warehouse.dbt_dev.fct_orders": 10},
    )
    result = _sweep(
        tmp_path,
        _summary(
            [
                _node("model.shop.metricflow_time_spine"),
                _node("model.shop.fct_orders"),
            ]
        ),
        adapter,
    )
    generated = (
        "row population was not compared for metricflow_time_spine "
        "(generated in SQL; no parent relation to compare against)"
    )
    assert result.notes == [generated]
    assert generated not in result.warnings
    assert any(
        "fct_orders (nothing built at warehouse.raw.orders)" in warning
        for warning in result.warnings
    )
    joined = " ".join(result.warnings)
    assert "nothing built at )" not in joined
    assert "nothing built at :" not in joined


def test_a_time_spine_alone_is_a_note(tmp_path: Path):
    _artifacts(
        tmp_path,
        nodes={
            "model.shop.metricflow_time_spine": {
                "name": "metricflow_time_spine",
                "resource_type": "model",
                "relation_name": '"warehouse"."dbt_dev"."metricflow_time_spine"',
                "compiled_code": (
                    "select cast(range as date) as date_day "
                    "from range(date '2020-01-01', date '2030-01-01', interval 1 day)"
                ),
            }
        },
        results=[
            {"unique_id": "model.shop.metricflow_time_spine", "status": "success"}
        ],
    )
    result = _sweep(
        tmp_path,
        _summary([_node("model.shop.metricflow_time_spine")]),
        _StubAdapter([]),
    )
    generated = (
        "row population was not compared for metricflow_time_spine "
        "(generated in SQL; no parent relation to compare against)"
    )
    assert result.notes == [generated]
    assert generated not in result.warnings
    assert result.suppressed["row_population"] == generated


def test_a_model_driven_off_the_time_spine_is_a_note_on_a_build(tmp_path: Path):
    """#988: a build's sweep skips the spine-driven comparison with a note, no
    row count and no row-population finding."""

    _artifacts(
        tmp_path,
        nodes={
            "model.shop.metricflow_time_spine": {
                "name": "metricflow_time_spine",
                "resource_type": "model",
                "relation_name": '"warehouse"."dbt_dev"."metricflow_time_spine"',
                "compiled_code": 'select date_day from "warehouse"."raw"."dates"',
            },
            "model.shop.fct_weekly": {
                "name": "fct_weekly",
                "resource_type": "model",
                "relation_name": '"warehouse"."dbt_dev"."fct_weekly"',
                "compiled_code": (
                    "select s.date_day, o.id from "
                    '"warehouse"."dbt_dev"."metricflow_time_spine" s '
                    'cross join "warehouse"."raw"."orders" o'
                ),
            },
        },
        results=[{"unique_id": "model.shop.fct_weekly", "status": "success"}],
    )
    adapter = _StubAdapter(
        [_Meta("warehouse.dbt_dev.fct_weekly")],
        counts={"warehouse.dbt_dev.fct_weekly": 10},
    )
    result = _sweep(tmp_path, _summary([_node("model.shop.fct_weekly")]), adapter)
    note = (
        "row population was not compared for fct_weekly (its driving parent "
        "'metricflow_time_spine' is the project's time spine, which supplies "
        "anchors rather than a population the model is expected to preserve)"
    )
    assert note in result.notes
    assert note not in result.warnings
    assert result.suppressed.get("row_population") == note
    assert not [q for q in adapter.queries if "count(" in q.lower()], adapter.queries
    assert not [f for f in result.findings if f.code in {"row_fanout", "row_loss"}]


def test_a_model_whose_final_cte_is_a_union_is_suppressed_with_reason(tmp_path: Path):
    sql = (
        "with named as (select 1 as id), "
        "residual as (select 2 as id), "
        "combined as ( "
        "    select id from named "
        "    union all "
        "    select id from residual "
        ") "
        "select * from combined"
    )
    _artifacts(
        tmp_path,
        nodes={
            "model.shop.fct_daily": {
                "name": "fct_daily",
                "resource_type": "model",
                "relation_name": '"warehouse"."main"."fct_daily"',
                "compiled_code": sql,
            }
        },
        results=[{"unique_id": "model.shop.fct_daily", "status": "success"}],
    )
    result = _sweep(
        tmp_path,
        _summary([_node("model.shop.fct_daily")]),
        _StubAdapter([]),
    )
    assert "row_population" in result.suppressed
    assert (
        "it is driven by a set operation, so it has no single parent"
        in result.suppressed["row_population"]
    )
    assert not any("nothing built at combined" in w for w in result.warnings)


# --- the payload --------------------------------------------------------------


def test_a_sweep_that_did_not_run_says_so_positively():
    from exmergo_dex_core.transform.verify import BuildVerification

    payload = BuildVerification(ran=False, reason="not requested").payload()
    assert payload == {"ran": False, "reason": "not requested"}


def test_a_clean_sweep_is_distinguishable_from_one_that_never_ran(tmp_path: Path):
    _artifacts(tmp_path, nodes={}, results=[])
    payload = _sweep(tmp_path, _summary([])).payload()
    assert payload["ran"] is True
    assert payload["findings"] == []
    assert payload["finding_count"] == 0
    assert "row_population" in payload["suppressed"]


# --- a listing that fails after the build -------------------------------------


def _built_with_a_warning(project: Path) -> dict:
    """One model the sweep can line up against its parent, and a test that
    warned, so a build-status finding exists whatever row population meets."""

    _artifacts(
        project,
        nodes={
            "model.shop.fct_orders": {
                "name": "fct_orders",
                "resource_type": "model",
                "relation_name": '"warehouse"."dbt_dev"."fct_orders"',
                "compiled_code": 'select * from "warehouse"."raw"."orders"',
                "config": {"materialized": "table"},
            },
            "test.shop.unique_fct_orders_id.abc123": {
                "name": "unique_fct_orders_id",
                "resource_type": "test",
            },
        },
        results=[
            {"unique_id": "model.shop.fct_orders", "status": "success"},
            {
                "unique_id": "test.shop.unique_fct_orders_id.abc123",
                "status": "warn",
                "message": "got 1 result, configured to warn if != 0",
            },
        ],
    )
    return _summary([_node("model.shop.fct_orders")])


class _ListingFails(_StubAdapter):
    def __init__(self, error: Exception):
        super().__init__([])
        self._error = error

    def list_objects(self, *, include_views: bool = True):
        raise self._error


@pytest.mark.parametrize(
    "error",
    [
        DexError("scope 'ANALYTICS.DBT_DEV' does not exist"),
        RuntimeError("the metadata service went away"),
    ],
    ids=["dex-error", "unexpected"],
)
def test_a_listing_that_fails_after_the_build_suppresses_rather_than_raises(
    tmp_path: Path, error: Exception
):
    """By the time the sweep lists, dbt has built and billed. A raise here would
    lose the build's own result, and its spend, to a failure in judging it."""

    summary = _built_with_a_warning(tmp_path)
    result = _sweep(tmp_path, summary, _ListingFails(error))
    assert result.ran is True
    reason = result.suppressed["row_population"]
    assert reason.startswith("the relations this build wrote could not be listed")
    assert type(error).__name__ in reason
    assert [f.code for f in result.findings] == ["node_warned"]


def test_a_cost_refusal_while_listing_is_still_raised(tmp_path: Path):
    summary = _built_with_a_warning(tmp_path)
    with pytest.raises(OverCeilingError):
        _sweep(
            tmp_path,
            summary,
            _ListingFails(OverCeilingError("estimated cost exceeds the ceiling")),
        )


def test_counts_that_do_not_fit_the_ceiling_come_back_as_an_offer(monkeypatch):
    """The backstop, for the run where the upfront fold could not price them.

    The build is finished and billed by the time this fires, so the counts are
    offered rather than refused, and the envelope stays `ok`. Reporting
    `needs_confirmation` would tell a host the build had not run and invite it
    to pay for the whole thing again.
    """

    from exmergo_dex_core.guards.cost_guard import CostGate
    from exmergo_dex_core.transform.verify import _count_handshake

    class _Adapter:
        name = "bigquery"
        dialect = "bigquery"
        paradigm = Paradigm.BYTES_SCANNED
        cost_gate = CostGate(
            paradigm=Paradigm.BYTES_SCANNED,
            ceiling=1_000.0,
            session_ceiling=None,
            session_spent=0.0,
            confirmed=True,
            connector="bigquery",
            command="transform build",
        )

    ask = _count_handshake(_Adapter())
    offer = ask(50_000.0, 3)
    assert offer is not None
    assert offer.data["phase"] == "row_population"
    assert offer.data["per_table_bytes"] == {"(row counts)": 50_000.0}
    assert offer.data["relation_count"] == 3
    assert "--verify --confirm --budget" in offer.data["hint"]
    assert any(
        "already run and billed" in n or "settled" in n for n in offer.data["notes"]
    )


def test_counts_that_fit_the_ceiling_are_taken_without_asking():
    """One confirmation covers both phases, which is the whole point of folding
    the count estimate into the build's own."""

    from exmergo_dex_core.guards.cost_guard import CostGate
    from exmergo_dex_core.transform.verify import _count_handshake

    class _Adapter:
        name = "bigquery"
        dialect = "bigquery"
        paradigm = Paradigm.BYTES_SCANNED
        cost_gate = CostGate(
            paradigm=Paradigm.BYTES_SCANNED,
            ceiling=1_000_000.0,
            session_ceiling=None,
            session_spent=0.0,
            confirmed=True,
            connector="bigquery",
            command="transform build",
        )

    assert _count_handshake(_Adapter())(50_000.0, 3) is None


def test_a_free_connector_never_asks_about_counts():
    class _Adapter:
        name = "duckdb"
        dialect = "duckdb"
        paradigm = Paradigm.FREE_LOCAL

    from exmergo_dex_core.transform.verify import _count_handshake

    assert _count_handshake(_Adapter())(50_000.0, 3) is None


# --- the upfront price ---------------------------------------------------------


def _priceable_manifest(project: Path, *, materialized: str) -> None:
    target = project / "target"
    target.mkdir(parents=True, exist_ok=True)
    (target / "manifest.json").write_text(
        json.dumps(
            {
                "sources": {
                    "source.p.raw.orders": {
                        "name": "orders",
                        "relation_name": "wh.raw.orders",
                    }
                },
                "nodes": {
                    "model.p.fct_orders": {
                        "name": "fct_orders",
                        "resource_type": "model",
                        "relation_name": "wh.dbt_dev.fct_orders",
                        "config": {"materialized": materialized},
                        "compiled_code": "select * from wh.raw.orders",
                    }
                },
            }
        ),
        encoding="utf-8",
    )


class _Estimator:
    dialect = "duckdb"

    def __init__(self, price=1024.0, raises=None):
        self._price, self._raises, self.sql = price, raises, []

    def query_estimate(self, sql):
        self.sql.append(sql)
        if self._raises is not None:
            raise self._raises
        return self._price


def test_only_relations_the_warehouse_keeps_no_count_for_are_priced(tmp_path: Path):
    """Read from the declared materialization, not the catalog: at pricing time
    the relations may not exist yet, which is exactly when an upfront number is
    most useful."""

    from exmergo_dex_core.transform.verify import price_verification

    _priceable_manifest(tmp_path, materialized="view")
    adapter = _Estimator()
    price, notes = price_verification(adapter, tmp_path, scope={"model.p.fct_orders"})
    assert price == 1024.0 and notes == []
    assert '"wh"."dbt_dev"."fct_orders"' in adapter.sql[0]
    assert adapter.sql[0].lstrip().upper().startswith("SELECT"), "aggregate only"

    _priceable_manifest(tmp_path, materialized="table")
    adapter = _Estimator()
    assert price_verification(adapter, tmp_path, scope={"model.p.fct_orders"}) == (
        0.0,
        [],
    )
    assert adapter.sql == [], "a table's count is free metadata, so nothing is priced"


def test_a_cold_dev_target_degrades_to_a_note_rather_than_failing(tmp_path: Path):
    """The first build of a project: the relations to count are not there yet to
    be dry-run against. The build must still be priced and still run."""

    from exmergo_dex_core.transform.verify import price_verification

    _priceable_manifest(tmp_path, materialized="view")
    adapter = _Estimator(raises=RuntimeError("Not found: Dataset wh:dbt_dev"))
    price, notes = price_verification(adapter, tmp_path, scope={"model.p.fct_orders"})
    assert price == 0.0
    assert len(notes) == 1
    assert "could not price this build's verification upfront" in notes[0]
    assert "priced again after the build" in notes[0]


def test_bigquery_cold_target_pricing_warning_is_single_line_without_url(
    tmp_path: Path,
):
    """bigquery cold target pricing warning is one line naming the relation.

    when bigquery upfront preflight hits notfound for an unbuilt relation,
    the warning is reported in one line naming the relation without leaking
    the request url or job id (issue #1209).
    """

    from google.api_core import exceptions as api_exceptions

    from exmergo_dex_core.adapters.base import warehouse_refusal
    from exmergo_dex_core.adapters.bigquery import _api_error_message
    from exmergo_dex_core.errors import StatementStage
    from exmergo_dex_core.transform.verify import price_verification

    _priceable_manifest(tmp_path, materialized="view")
    raw_404 = (
        "404 POST https://bigquery.googleapis.com/bigquery/v2/projects/test-proj/"
        "jobs?prettyPrint=false: Not found: Table test-proj:dbt_dev.fct_orders "
        "was not found in location US\n\nLocation: None\nJob ID: fake-job-1234"
    )

    class _BigQueryEstimator:
        """fake estimator translating bigquery notfound via warehouse_refusal."""

        dialect = "bigquery"

        def query_estimate(self, sql: str) -> float:
            """dry-run estimator that raises translated notfound."""
            exc = api_exceptions.NotFound(raw_404)
            raise warehouse_refusal(_api_error_message(exc), stage=StatementStage.PLAN)

    price, notes = price_verification(
        _BigQueryEstimator(), tmp_path, scope={"model.p.fct_orders"}
    )
    assert price == 0.0
    assert len(notes) == 1
    (warning,) = notes
    assert "https://" not in warning
    assert "Job ID" not in warning
    assert "\n" not in warning
    assert "test-proj:dbt_dev.fct_orders" in warning
    assert "could not price this build's verification upfront" in warning


def test_a_connector_with_no_dry_run_prices_nothing_and_says_nothing(tmp_path: Path):
    """Postgres has no estimator at all. Absent is not a degrade: there was
    never an upfront number to lose, and the phase check still gates it."""

    from exmergo_dex_core.transform.verify import price_verification

    _priceable_manifest(tmp_path, materialized="view")

    class _NoEstimator:
        dialect = "postgres"

    assert price_verification(
        _NoEstimator(), tmp_path, scope={"model.p.fct_orders"}
    ) == (
        0.0,
        [],
    )


def test_a_scope_naming_nothing_prices_nothing(tmp_path: Path):
    from exmergo_dex_core.transform.verify import price_verification

    _priceable_manifest(tmp_path, materialized="view")
    adapter = _Estimator()
    assert price_verification(adapter, tmp_path, scope=set()) == (0.0, [])
    assert adapter.sql == []


# --- declared facts (#496) ----------------------------------------------------


def _declared_manifest(project: Path, *, relation: str = "wh.dbt_dev.fct_orders"):
    _artifacts(
        project,
        nodes={
            "model.p.fct_orders": {
                "name": "fct_orders",
                "resource_type": "model",
                "relation_name": relation,
                "config": {
                    "materialized": "table",
                    "meta": {
                        "dex": {
                            "grain": ["order_id", "line"],
                            "population": {
                                "filters": [
                                    {"column": "status", "excludes": ["cancelled"]}
                                ]
                            },
                        }
                    },
                },
                "columns": {
                    "share": {
                        "name": "share",
                        "config": {"meta": {"dex": {"unit": "fraction"}}},
                    }
                },
            }
        },
        results=[{"unique_id": "model.p.fct_orders", "status": "success"}],
    )


@dataclass
class _FactsConfig:
    query: _Query = field(default_factory=_Query)
    maintain: MaintainConfig = field(default_factory=MaintainConfig)
    pii_overrides: list = field(default_factory=list)


class _FactsEngine:
    config = _FactsConfig()


def test_a_build_checks_what_its_models_declare(tmp_path: Path):
    """End to end on a real relation: the declared exclusion is missing from the
    SQL, the share is a percentage, and the composite grain has a duplicate."""

    duckdb = pytest.importorskip("duckdb")
    from exmergo_dex_core.adapters.duckdb import DuckDBAdapter

    path = tmp_path / "wh.duckdb"
    conn = duckdb.connect(str(path))
    conn.execute("CREATE SCHEMA dbt_dev")
    conn.execute(
        "CREATE TABLE dbt_dev.fct_orders AS SELECT i AS order_id, 1 AS line, "
        "CASE WHEN i < 3 THEN 'cancelled' ELSE 'paid' END AS status, "
        "i * 10.0 AS share FROM range(10) t(i) UNION ALL SELECT 0, 1, 'paid', 0.5"
    )
    conn.close()
    _declared_manifest(tmp_path)
    adapter = DuckDBAdapter(path)
    try:
        result = verify_build(
            _FactsEngine(),
            tmp_path,
            _summary([_node("model.p.fct_orders")]),
            resolve_adapter=lambda: adapter,
        )
    finally:
        adapter.close()
    codes = sorted(f.code for f in result.findings)
    # The manifest declares fewer columns than the relation has (#1002).
    assert codes == [
        "column_undeclared",
        "grain_broken",
        "population_contradicted",
        "unit_out_of_range",
    ]
    population = next(f for f in result.findings if f.code == "population_contradicted")
    assert population.data["contradicting_rows"] == 3
    grain = next(f for f in result.findings if f.code == "grain_broken")
    assert grain.data["source"] == "declaration"
    assert "grain" not in result.suppressed
    assert "unit" not in result.suppressed
    assert "population" not in result.suppressed
    assert "declares a column additive" in result.suppressed["additivity"]


def test_a_failed_build_suppresses_the_declared_facts_and_says_why(tmp_path: Path):
    _declared_manifest(tmp_path)
    result = _sweep(
        tmp_path, _summary([_node("model.p.fct_orders", status="error")], success=False)
    )
    for finding_class in ("grain", "unit", "additivity", "population"):
        assert "did not complete" in result.suppressed[finding_class]


def test_a_build_with_nothing_declared_names_each_class(tmp_path: Path):
    _artifacts(
        tmp_path,
        nodes={
            "model.shop.fct_orders": {"name": "fct_orders", "resource_type": "model"}
        },
        results=[{"unique_id": "model.shop.fct_orders", "status": "success"}],
    )
    result = _sweep(tmp_path, _summary([_node("model.shop.fct_orders")]))
    assert "this build ran" in result.suppressed["unit"]
    assert "this build ran" in result.suppressed["population"]
    assert "unique test" in result.suppressed["grain"]


def test_declared_facts_are_priced_with_the_build(tmp_path: Path):
    from exmergo_dex_core.transform.verify import price_declared_facts

    _declared_manifest(tmp_path)
    adapter = _Estimator()
    adapter.cost_gate = object()
    price, notes = price_declared_facts(adapter, tmp_path, scope={"model.p.fct_orders"})
    assert price == 1024.0 and notes == []
    (sql,) = adapter.sql
    assert sql.startswith("SELECT COUNT(*) AS dex_rows")
    assert '"wh"."dbt_dev"."fct_orders"' in sql


def test_a_cold_dev_target_prices_the_declared_facts_later(tmp_path: Path):
    from exmergo_dex_core.transform.verify import price_declared_facts

    _declared_manifest(tmp_path)
    adapter = _Estimator(raises=RuntimeError("Not found: Dataset wh:dbt_dev"))
    adapter.cost_gate = object()
    price, notes = price_declared_facts(adapter, tmp_path, scope={"model.p.fct_orders"})
    assert price == 0.0
    assert "declared-fact checks upfront" in notes[0]
    assert "priced again after the build" in notes[0]


def test_declared_facts_that_do_not_fit_come_back_as_an_offer():
    from exmergo_dex_core.guards.cost_guard import CostGate
    from exmergo_dex_core.transform.verify import _facts_handshake

    class _Adapter:
        name = "bigquery"
        dialect = "bigquery"
        paradigm = Paradigm.BYTES_SCANNED
        cost_gate = CostGate(
            paradigm=Paradigm.BYTES_SCANNED,
            ceiling=1_000.0,
            session_ceiling=None,
            session_spent=0.0,
            confirmed=True,
            connector="bigquery",
            command="transform build",
        )

    offer = _facts_handshake(_Adapter())(50_000.0, 2)
    assert offer is not None
    assert offer.data["phase"] == "declared_facts"
    assert offer.data["per_table_bytes"] == {"(declared facts)": 50_000.0}
    assert offer.data["statement_count"] == 2
    assert "--verify --confirm --budget" in offer.data["hint"]


# --- #841: a build's own passing uniqueness test speaks for its fan-out ------------


def _fanned_project(project: Path, test_status: str) -> tuple[dict, _StubAdapter]:
    nodes = {
        "model.shop.fct_lines": {
            "name": "fct_lines",
            "resource_type": "model",
            "relation_name": '"warehouse"."dbt_dev"."fct_lines"',
            "compiled_code": (
                'select o.id, i.sku from "warehouse"."raw"."orders" o '
                'inner join "warehouse"."raw"."items" i on o.id = i.order_id'
            ),
            "config": {"materialized": "table"},
        },
        "test.shop.unique_fct_lines_line_id.1a2b": {
            "resource_type": "test",
            "attached_node": "model.shop.fct_lines",
            "test_metadata": {"name": "unique", "kwargs": {"column_name": "line_id"}},
        },
    }
    _artifacts(
        project,
        nodes=nodes,
        results=[
            {"unique_id": "model.shop.fct_lines", "status": "success"},
            {
                "unique_id": "test.shop.unique_fct_lines_line_id.1a2b",
                "status": test_status,
            },
        ],
    )
    summary = _summary(
        [
            _node("model.shop.fct_lines"),
            _node("test.shop.unique_fct_lines_line_id.1a2b", status=test_status),
        ]
    )
    adapter = _StubAdapter(
        [
            _Meta("warehouse.raw.orders"),
            _Meta("warehouse.raw.items"),
            _Meta("warehouse.dbt_dev.fct_lines"),
        ],
        counts={"warehouse.dbt_dev.fct_lines": 500, "warehouse.raw.orders": 100},
    )
    return summary, adapter


def test_a_passing_unique_test_caps_the_build_s_fanout_at_low(tmp_path: Path):
    summary, adapter = _fanned_project(tmp_path, "pass")
    result = _sweep(tmp_path, summary, adapter)
    (finding,) = [f for f in result.findings if f.code == "row_fanout"]
    assert finding.severity == "low"
    assert finding.data["grain_proven"] == {
        "columns": ["line_id"],
        "source": "unique_test",
    }


def test_a_failing_unique_test_proves_nothing(tmp_path: Path):
    summary, adapter = _fanned_project(tmp_path, "fail")
    result = _sweep(tmp_path, summary, adapter)
    (finding,) = [f for f in result.findings if f.code == "row_fanout"]
    assert finding.severity == "high"
    assert "grain_proven" not in finding.data


def _uniqueness_artifacts(project: Path, tests: dict[str, tuple[str, dict]]) -> None:
    nodes: dict = {"model.shop.fct": {"name": "fct", "resource_type": "model"}}
    for column, (_status, config) in tests.items():
        nodes[f"test.shop.unique_fct_{column}"] = {
            "resource_type": "test",
            "attached_node": "model.shop.fct",
            "test_metadata": {"name": "unique", "kwargs": {"column_name": column}},
            "config": config,
        }
    _artifacts(
        project,
        nodes=nodes,
        results=[
            {"unique_id": f"test.shop.unique_fct_{column}", "status": status}
            for column, (status, _config) in tests.items()
        ],
    )


@pytest.mark.parametrize("config", [{"where": "is_current"}, {"limit": 10}])
def test_a_scoped_unique_test_proves_no_grain(tmp_path: Path, config: dict):
    from exmergo_dex_core.maintain.verify import passed_grain_tests

    _uniqueness_artifacts(tmp_path, {"id": ("pass", config)})
    assert passed_grain_tests(tmp_path) == {}


def test_a_failing_unique_test_unproves_a_passing_one(tmp_path: Path):
    from exmergo_dex_core.maintain.verify import passed_grain_tests

    _uniqueness_artifacts(
        tmp_path, {"id": ("pass", {}), "line_id": ("warn", {"where": None})}
    )
    assert passed_grain_tests(tmp_path) == {}
    _uniqueness_artifacts(tmp_path, {"id": ("pass", {}), "line_id": ("skipped", {})})
    assert passed_grain_tests(tmp_path) == {
        "fct": {"columns": ["id"], "source": "unique_test"}
    }


# --- join coverage and parent population on the build path (#857) ---------------

_REPRO_SQL = (
    'select s.subscription_id, s.created_at from "wh"."dbt_dev"."activity" a '
    'left join "wh"."dbt_dev"."subscriptions" s '
    "on a.subscription_id = s.subscription_id"
)


def _repro_manifest(project: Path) -> None:
    _artifacts(
        project,
        nodes={
            "model.p.subscriptions": {
                "name": "subscriptions",
                "resource_type": "model",
                "relation_name": '"wh"."dbt_dev"."subscriptions"',
                "compiled_code": 'select * from "wh"."raw"."subscriptions"',
            },
            "model.p.rpt_subscriptions": {
                "name": "rpt_subscriptions",
                "resource_type": "model",
                "relation_name": '"wh"."dbt_dev"."rpt_subscriptions"',
                "compiled_code": _REPRO_SQL,
                "config": {
                    "materialized": "table",
                    "meta": {
                        "dex": {
                            "population": {
                                "parent": {
                                    "model": "subscriptions",
                                    "key": {"subscription_id": "subscription_id"},
                                }
                            }
                        }
                    },
                },
                "columns": {
                    "created_at": {
                        "name": "created_at",
                        "config": {"meta": {"dex": {"null_rule": "never"}}},
                    }
                },
            },
        },
        results=[{"unique_id": "model.p.rpt_subscriptions", "status": "success"}],
    )


def test_a_build_measures_its_joins_and_its_declared_parent(tmp_path: Path):
    """The issue's reproduction through the build sweep, on real relations: a
    green build, every subscription column NULL, the join matching nothing, and
    all three subscriptions missing from a model declared one row each."""

    duckdb = pytest.importorskip("duckdb")
    from exmergo_dex_core.adapters.duckdb import DuckDBAdapter

    path = tmp_path / "wh.duckdb"
    conn = duckdb.connect(str(path))
    conn.execute("CREATE SCHEMA dbt_dev")
    conn.execute(
        "CREATE TABLE dbt_dev.subscriptions AS SELECT * FROM (VALUES "
        "('sub_elm', TIMESTAMP '2026-01-01'), ('sub_oak', TIMESTAMP '2026-01-02'), "
        "('sub_pine', TIMESTAMP '2026-01-03')) t(subscription_id, created_at)"
    )
    conn.execute(
        "CREATE TABLE dbt_dev.activity AS SELECT * FROM (VALUES "
        "(1, 'a1'), (2, 'a2'), (3, 'a3'), (4, 'a4')) t(activity_id, subscription_id)"
    )
    conn.execute(
        "CREATE TABLE dbt_dev.rpt_subscriptions AS " + _REPRO_SQL.replace('"wh".', "")
    )
    conn.close()
    _repro_manifest(tmp_path)
    adapter = DuckDBAdapter(path)
    try:
        result = verify_build(
            _FactsEngine(),
            tmp_path,
            _summary([_node("model.p.rpt_subscriptions")]),
            resolve_adapter=lambda: adapter,
        )
    finally:
        adapter.close()

    codes = {f.code: f for f in result.findings}
    assert codes["join_no_match"].severity == "high"
    assert codes["join_field_all_null"].column == "created_at"
    assert codes["parent_population_missing"].data["missing_parents"] == 3
    assert "join_contract" not in result.suppressed
    payload = result.payload()
    (record,) = payload["join_coverage"]
    assert record["status"] == "contradicted"
    assert record["measured"]["eligible_rows"] == 4
    (parent,) = payload["parent_population"]
    assert parent["status"] == "contradicted"


def test_a_build_whose_selection_omits_the_declared_parent_reports_parent_not_built(
    tmp_path: Path,
):
    """When a build's selection omits the parent relation, parent_population
    reports unchecked with reason_code parent_not_built and names the selection."""

    duckdb = pytest.importorskip("duckdb")
    from exmergo_dex_core.adapters.duckdb import DuckDBAdapter

    path = tmp_path / "wh.duckdb"
    conn = duckdb.connect(str(path))
    conn.execute("CREATE SCHEMA dbt_dev")
    conn.execute(
        "CREATE TABLE dbt_dev.activity AS SELECT * FROM (VALUES "
        "(1, 'a1'), (2, 'a2'), (3, 'a3'), (4, 'a4')) t(activity_id, subscription_id)"
    )
    conn.execute(
        "CREATE TABLE dbt_dev.rpt_subscriptions AS "
        "SELECT 1 AS activity_id, 'a1' AS subscription_id, "
        "TIMESTAMP '2026-01-01' AS created_at"
    )
    conn.close()
    _repro_manifest(tmp_path)
    adapter = DuckDBAdapter(path)
    try:
        summary = {
            **_summary([_node("model.p.rpt_subscriptions")]),
            "selection": "+rpt_subscriptions",
        }
        result = verify_build(
            _FactsEngine(),
            tmp_path,
            summary,
            resolve_adapter=lambda: adapter,
            selection="+rpt_subscriptions",
        )
    finally:
        adapter.close()

    payload = result.payload()
    (parent,) = payload["parent_population"]
    assert parent["status"] == "unchecked"
    assert parent["reason_code"] == "parent_not_built"
    assert "+rpt_subscriptions" in parent["reason"]
    assert "add it to --select" in parent["reason"]
    expected_note = (
        "(a parent that is not an ancestor is never built by +rpt_subscriptions)"
    )
    assert expected_note in parent["reason"]
    assert parent["reason"] == parent.get("detail")


def test_a_parent_matching_several_relations_keeps_its_current_reason(
    tmp_path: Path,
):
    """When the parent identifier matches several warehouse objects, the record
    stays unchecked with reason_code not_measured and its current message."""

    duckdb = pytest.importorskip("duckdb")
    from exmergo_dex_core.adapters.duckdb import DuckDBAdapter

    path = tmp_path / "wh.duckdb"
    conn = duckdb.connect(str(path))
    conn.execute("CREATE SCHEMA dbt_dev")
    conn.execute("CREATE SCHEMA other_dev")
    conn.execute(
        "CREATE TABLE dbt_dev.subscriptions AS SELECT 1 AS subscription_id, "
        "TIMESTAMP '2026-01-01' AS created_at"
    )
    conn.execute(
        "CREATE TABLE other_dev.subscriptions AS SELECT 1 AS subscription_id, "
        "TIMESTAMP '2026-01-01' AS created_at"
    )
    conn.execute(
        "CREATE TABLE dbt_dev.activity AS SELECT * FROM (VALUES "
        "(1, 'a1'), (2, 'a2'), (3, 'a3'), (4, 'a4')) t(activity_id, subscription_id)"
    )
    conn.execute(
        "CREATE TABLE dbt_dev.rpt_subscriptions AS "
        "SELECT 1 AS activity_id, 'a1' AS subscription_id, "
        "TIMESTAMP '2026-01-01' AS created_at"
    )
    conn.close()

    _artifacts(
        tmp_path,
        nodes={
            "model.p.subscriptions": {
                "name": "subscriptions",
                "resource_type": "model",
                "relation_name": "subscriptions",
                "compiled_code": "select * from subscriptions",
            },
            "model.p.rpt_subscriptions": {
                "name": "rpt_subscriptions",
                "resource_type": "model",
                "relation_name": '"dbt_dev"."rpt_subscriptions"',
                "compiled_code": _REPRO_SQL,
                "config": {
                    "materialized": "table",
                    "meta": {
                        "dex": {
                            "population": {
                                "parent": {
                                    "model": "subscriptions",
                                    "key": {"subscription_id": "subscription_id"},
                                }
                            }
                        }
                    },
                },
                "columns": {
                    "created_at": {
                        "name": "created_at",
                        "config": {"meta": {"dex": {"null_rule": "never"}}},
                    }
                },
            },
        },
        results=[{"unique_id": "model.p.rpt_subscriptions", "status": "success"}],
    )
    adapter = DuckDBAdapter(path)
    try:
        result = verify_build(
            _FactsEngine(),
            tmp_path,
            _summary([_node("model.p.rpt_subscriptions")]),
            resolve_adapter=lambda: adapter,
        )
    finally:
        adapter.close()

    payload = result.payload()
    (parent,) = payload["parent_population"]
    assert parent["status"] == "unchecked"
    assert parent["reason_code"] == "not_measured"
    assert "no single relation in the warehouse matched the parent" in parent["reason"]


def test_build_omitting_parent_without_selection_reports_parent_not_built(
    tmp_path: Path,
):
    """When no selection is given and the parent is absent from the warehouse,
    parent_population reports unchecked with reason_code parent_not_built."""

    duckdb = pytest.importorskip("duckdb")
    from exmergo_dex_core.adapters.duckdb import DuckDBAdapter

    path = tmp_path / "wh.duckdb"
    conn = duckdb.connect(str(path))
    conn.execute("CREATE SCHEMA dbt_dev")
    conn.execute(
        "CREATE TABLE dbt_dev.activity AS SELECT * FROM (VALUES "
        "(1, 'a1'), (2, 'a2'), (3, 'a3'), (4, 'a4')) t(activity_id, subscription_id)"
    )
    conn.execute(
        "CREATE TABLE dbt_dev.rpt_subscriptions AS "
        "SELECT 1 AS activity_id, 'a1' AS subscription_id, "
        "TIMESTAMP '2026-01-01' AS created_at"
    )
    conn.close()
    _repro_manifest(tmp_path)
    adapter = DuckDBAdapter(path)
    try:
        result = verify_build(
            _FactsEngine(),
            tmp_path,
            _summary([_node("model.p.rpt_subscriptions")]),
            resolve_adapter=lambda: adapter,
        )
    finally:
        adapter.close()

    payload = result.payload()
    (parent,) = payload["parent_population"]
    assert parent["status"] == "unchecked"
    assert parent["reason_code"] == "parent_not_built"
    assert "no relation in the warehouse matched" in parent["reason"]


def test_a_failed_build_suppresses_the_join_contract_and_says_why(tmp_path: Path):
    _repro_manifest(tmp_path)
    result = _sweep(
        tmp_path,
        _summary([_node("model.p.rpt_subscriptions", status="error")], success=False),
    )
    assert "did not complete" in result.suppressed["join_contract"]
    assert "join_coverage" not in result.payload()


def test_join_coverage_is_priced_with_the_build(tmp_path: Path):
    from exmergo_dex_core.transform.verify import price_join_contract

    _repro_manifest(tmp_path)
    adapter = _Estimator()
    adapter.cost_gate = object()
    price, notes = price_join_contract(
        adapter, tmp_path, scope={"model.p.rpt_subscriptions"}
    )
    assert notes == []
    # One coverage probe and one NULL count on the model.
    assert price == 2048.0
    assert len(adapter.sql) == 2
    assert all(sql.upper().startswith("SELECT") for sql in adapter.sql)


def test_join_coverage_that_does_not_fit_comes_back_as_an_offer():
    from exmergo_dex_core.guards.cost_guard import CostGate
    from exmergo_dex_core.transform.verify import _join_handshake

    class _Adapter:
        name = "bigquery"
        dialect = "bigquery"
        paradigm = Paradigm.BYTES_SCANNED
        cost_gate = CostGate(
            paradigm=Paradigm.BYTES_SCANNED,
            ceiling=1_000.0,
            session_ceiling=None,
            session_spent=0.0,
            confirmed=True,
            connector="bigquery",
            command="transform build",
        )

    offer = _join_handshake(_Adapter())(50_000.0, 2)
    assert offer is not None
    assert offer.data["phase"] == "join_contract"
    assert offer.data["per_table_bytes"] == {"(join overlap probes)": 50_000.0}
    assert offer.data["statement_count"] == 2


def test_a_build_failed_only_by_its_tests_still_judges_the_models_it_built(
    tmp_path: Path,
):
    """A declaration's `not_null` or `relationships` test failing makes dbt
    report the build as failed, and that is exactly when the row checks matter
    (#857): every model built in this run, so each one is judged."""

    _repro_manifest(tmp_path)
    summary = _summary(
        [
            _node("model.p.rpt_subscriptions"),
            _node("test.p.not_null_rpt_subscriptions_created_at.1a2b", status="fail"),
        ],
        success=False,
    )
    result = _sweep(tmp_path, summary, _StubAdapter([]))
    assert "did not complete" not in result.suppressed.get("join_contract", "")
    assert "did not complete" not in result.suppressed.get("parent_population", "")
    assert result.scope == ["rpt_subscriptions"]
    assert result.scope_not_built == []


def test_a_model_that_failed_is_left_out_and_named(tmp_path: Path):
    """A model that failed is left out and named."""

    _repro_manifest(tmp_path)
    summary = _summary(
        [
            _node("model.p.rpt_subscriptions"),
            _node("model.p.subscriptions", status="error"),
        ],
        success=False,
    )
    result = _sweep(tmp_path, summary, _StubAdapter([]))
    assert any("subscriptions failed or were skipped" in w for w in result.warnings), (
        result.warnings
    )
    assert result.payload()["scope"] == ["rpt_subscriptions"]
    assert result.payload()["scope_not_built"] == ["subscriptions"]


@pytest.mark.parametrize("status", ["error", "skipped", "unknown", "runtime error"])
def test_scope_reports_only_successful_models(tmp_path: Path, status: str):
    """Scope reports only successful models."""

    summary = _summary(
        [_node("model.p.good"), _node("model.p.other", status=status)],
        success=False,
    )
    result = _sweep(tmp_path, summary)
    assert result.payload()["scope"] == ["good"]
    assert result.payload()["scope_not_built"] == ["other"]
    assert built_models(summary) == {"model.p.good": "good", "model.p.other": "other"}


def test_scope_is_empty_when_no_model_built(tmp_path: Path):
    """Scope is empty when no model built."""

    result = _sweep(
        tmp_path,
        _summary(
            [_node("model.p.failed", "error"), _node("model.p.skipped", "skipped")],
            success=False,
        ),
    )
    assert result.scope == []
    assert result.scope_not_built == ["failed", "skipped"]


def test_a_build_holds_a_status_history_to_its_declared_policy(tmp_path: Path):
    """The build path reports a temporal contract, keeping the snapshot's own
    success apart from the history claim that is still wrong (#1027)."""

    import duckdb

    from exmergo_dex_core.adapters.duckdb import DuckDBAdapter

    path = tmp_path / "wh.duckdb"
    conn = duckdb.connect(str(path))
    conn.execute(
        "create table hosts_snapshot as select * from (values "
        "(1, true, timestamp '2026-01-01')) t(host_id, is_super, dbt_valid_from)"
    )
    # A first observation at the target, counted as a change it never made.
    conn.execute("create table host_history as select 1 as host_id, 1 as changes")
    conn.close()
    _artifacts(
        tmp_path,
        nodes={
            "snapshot.p.hosts_snapshot": {
                "name": "hosts_snapshot",
                "resource_type": "snapshot",
                "relation_name": '"wh"."main"."hosts_snapshot"',
                "config": {"strategy": "check"},
            },
            "model.p.host_history": {
                "name": "host_history",
                "resource_type": "model",
                "relation_name": '"wh"."main"."host_history"',
                "compiled_code": 'select * from "wh"."main"."hosts_snapshot"',
                "depends_on": {"nodes": ["snapshot.p.hosts_snapshot"]},
                "config": {
                    "materialized": "table",
                    "meta": {
                        "dex": {
                            "history": {
                                "snapshot": "hosts_snapshot",
                                "entity": {"host_id": "host_id"},
                                "status": {"column": "is_super", "target": True},
                                "initial_observation": "baseline",
                                "null_status": "ignore",
                                "measures": {"transition_count": "changes"},
                            }
                        }
                    },
                },
                "columns": {},
            },
        },
        results=[
            {"unique_id": "snapshot.p.hosts_snapshot", "status": "success"},
            {"unique_id": "model.p.host_history", "status": "success"},
        ],
    )

    adapter = DuckDBAdapter(path)
    try:
        result = verify_build(
            _FactsEngine(),
            tmp_path,
            _summary([_node("model.p.host_history")]),
            resolve_adapter=lambda: adapter,
        )
    finally:
        adapter.close()

    assert "temporal_transition_count_mismatch" in {f.code for f in result.findings}
    (record,) = result.payload()["temporal_contracts"]
    assert record["status"] == "contradicted"
    assert record["snapshot_execution"]["status"] == "success"


# --- what a full refresh just recomputed is comparable (#1020) ----------------------


def _incremental(
    project: Path,
    sql: str,
    *,
    counts: dict[str, int],
    full_refresh: dict | None,
    status: str = "success",
    config: dict | None = None,
):
    """A built incremental model over a parent, judged on the given counts."""

    uid = "model.p.events"
    _artifacts(
        project,
        nodes={
            uid: {
                "name": "events",
                "resource_type": "model",
                "relation_name": "wh.dbt_dev.events",
                "config": {"materialized": "incremental", **(config or {})},
                "compiled_code": sql,
            },
            "model.p.stg_events": {
                "name": "stg_events",
                "resource_type": "model",
                "relation_name": "wh.dbt_dev.stg_events",
                "config": {"materialized": "table"},
                "compiled_code": "select * from wh.raw.events",
            },
            "model.p.dim": {
                "name": "dim",
                "resource_type": "model",
                "relation_name": "wh.dbt_dev.dim",
                "config": {"materialized": "table"},
                "compiled_code": "select * from wh.raw.dim",
            },
        },
        results=[{"unique_id": uid, "status": status}],
    )
    summary = _summary([_node(uid, status)], success=status == "success")
    if full_refresh is not None:
        summary["full_refresh"] = full_refresh
    relations = {f"wh.dbt_dev.{name}": rows for name, rows in counts.items()}
    adapter = _StubAdapter([_Meta(r, rows) for r, rows in relations.items()], relations)
    return _sweep(project, summary, adapter)


_LOSES = (
    "select e.id from wh.dbt_dev.stg_events e join wh.dbt_dev.dim d on e.dim_id = d.id"
)
_REFRESHED = {"requested": True, "models": ["events"], "seeds": [], "not_refreshed": []}


def _codes(result) -> set[str]:
    return {finding.code for finding in result.findings}


def test_a_full_refresh_reports_row_loss_on_the_incremental_model_it_rebuilt(
    tmp_path: Path,
):
    result = _incremental(
        tmp_path,
        _LOSES,
        counts={"events": 10, "stg_events": 100, "dim": 5},
        full_refresh=_REFRESHED,
    )
    assert "row_loss" in _codes(result)
    assert not any("incremental" in w for w in result.warnings)


def test_a_full_refresh_reports_fanout_on_the_incremental_model_it_rebuilt(
    tmp_path: Path,
):
    result = _incremental(
        tmp_path,
        _LOSES,
        counts={"events": 500, "stg_events": 100, "dim": 5},
        full_refresh=_REFRESHED,
    )
    assert "row_fanout" in _codes(result)


def test_a_filter_in_the_rebuilt_model_still_explains_a_shortfall(tmp_path: Path):
    result = _incremental(
        tmp_path,
        _LOSES + " where e.id > 5",
        counts={"events": 10, "stg_events": 100, "dim": 5},
        full_refresh=_REFRESHED,
    )
    assert "row_loss" not in _codes(result)


@pytest.mark.parametrize(
    "full_refresh",
    [
        None,
        # The stale-seed step writes this key too, and rebuilt no model.
        {"seeds": ["countries"], "success": True},
        # `full_refresh: false` made dbt ignore the flag.
        {"requested": True, "models": [], "seeds": [], "not_refreshed": ["events"]},
        # Rebuilt, but a different model.
        {"requested": True, "models": ["other"], "seeds": [], "not_refreshed": []},
    ],
)
def test_an_incremental_model_not_rebuilt_is_still_skipped(tmp_path, full_refresh):
    result = _incremental(
        tmp_path,
        _LOSES,
        counts={"events": 10, "stg_events": 100, "dim": 5},
        full_refresh=full_refresh,
    )
    assert "row_loss" not in _codes(result)
    assert any(
        "holds what previous runs loaded" in w and "events" in w
        for w in result.warnings
    )


def test_a_copy_whose_own_setting_ignores_the_flag_keeps_the_skip(tmp_path: Path):
    """The label can be in the rebuilt list on behalf of another package's copy."""

    result = _incremental(
        tmp_path,
        _LOSES,
        counts={"events": 10, "stg_events": 100, "dim": 5},
        full_refresh=_REFRESHED,
        config={"full_refresh": False},
    )
    assert "row_loss" not in _codes(result)
    assert any(
        "holds what previous runs loaded" in w and "events" in w
        for w in result.warnings
    )


def test_a_rebuilt_model_is_compared_with_a_parent_outside_the_manifest(tmp_path: Path):
    """Quoted names and a raw parent, with the model's verdict stated whole."""

    uid = "model.shop.fct_events"
    _artifacts(
        tmp_path,
        nodes={
            uid: {
                "name": "fct_events",
                "resource_type": "model",
                "relation_name": '"warehouse"."dbt_dev"."fct_events"',
                "compiled_code": 'select * from "warehouse"."raw"."events"',
                "config": {"materialized": "incremental"},
            },
        },
        results=[],
    )
    adapter = _StubAdapter(
        [_Meta("warehouse.dbt_dev.fct_events"), _Meta("warehouse.raw.events")],
        counts={"warehouse.dbt_dev.fct_events": 10, "warehouse.raw.events": 100},
    )
    summary = _summary([_node(uid)])
    summary["full_refresh"] = {**_REFRESHED, "models": ["fct_events"]}

    result = _sweep(tmp_path, summary, adapter)
    assert result.scope == ["fct_events"]
    assert "row_population" not in result.suppressed
    assert [(f.code, f.identifier) for f in result.findings] == [
        ("row_loss", "fct_events")
    ]


def test_a_rebuilt_model_that_failed_is_not_judged(tmp_path: Path):
    result = _incremental(
        tmp_path,
        _LOSES,
        counts={"events": 10, "stg_events": 100, "dim": 5},
        full_refresh=_REFRESHED,
        status="error",
    )
    assert not {"row_loss", "row_fanout"} & _codes(result)
    assert "row_population" in result.suppressed


def test_a_rebuilt_microbatch_model_stays_skipped_and_says_why(tmp_path: Path):
    result = _incremental(
        tmp_path,
        _LOSES,
        counts={"events": 10, "stg_events": 100, "dim": 5},
        full_refresh=_REFRESHED,
        config={"incremental_strategy": "microbatch"},
    )
    assert "row_loss" not in _codes(result)
    assert any("microbatch" in w and "events" in w for w in result.warnings)


def test_a_microbatch_model_with_no_compiled_sql_is_not_sent_to_compile(tmp_path: Path):
    """dbt's manifest holds no compiled SQL for a microbatch model, even after a
    build that succeeded, so the skip has to be named ahead of that check."""

    from exmergo_dex_core.maintain import verify as verify_mod

    _artifacts(
        tmp_path,
        nodes={
            "model.p.events": {
                "name": "events",
                "resource_type": "model",
                "relation_name": "wh.dbt_dev.events",
                "config": {
                    "materialized": "incremental",
                    "incremental_strategy": "microbatch",
                },
                "compiled_code": None,
            }
        },
        results=[],
    )
    checks, notes, _ = verify_mod.row_population_plan(
        tmp_path, "duckdb", recomputed=["events"]
    )
    assert checks == []
    assert len(notes) == 1 and "microbatch" in notes[0] and "compile" not in notes[0]


def test_a_rebuilt_models_view_parent_is_priced_with_the_build(tmp_path: Path):
    """The count of a view parent is a scan, and without this the caller would
    confirm a number that leaves it out and be asked again after the build."""

    from exmergo_dex_core.transform.verify import price_verification

    _artifacts(
        tmp_path,
        nodes={
            "model.p.stg_events": {
                "name": "stg_events",
                "resource_type": "model",
                "relation_name": "wh.dbt_dev.stg_events",
                "config": {"materialized": "view"},
                "compiled_code": "select * from wh.raw.events",
            },
            "model.p.events": {
                "name": "events",
                "resource_type": "model",
                "relation_name": "wh.dbt_dev.events",
                "config": {"materialized": "incremental"},
                "compiled_code": "select * from wh.dbt_dev.stg_events",
            },
        },
        results=[],
    )
    scope = {"model.p.events"}

    adapter = _Estimator()
    assert price_verification(adapter, tmp_path, scope=scope) == (0.0, [])
    assert adapter.sql == []

    adapter = _Estimator()
    price, _ = price_verification(adapter, tmp_path, scope=scope, recomputed=["events"])
    assert price == 1024.0
    assert "stg_events" in adapter.sql[0]


_FILTERED_SQL = (
    'with active_accounts as (select * from "wh"."dbt_dev"."account_history" '
    "where is_active) "
    'select e.event_id, a.account_name from "wh"."dbt_dev"."events" e '
    "left join active_accounts a on e.account_id = a.account_id"
)


def test_a_build_measures_a_join_through_a_filtered_cte_over_its_filter(
    tmp_path: Path,
):
    """The same filtered-CTE support `maintain verify` has, through the build
    sweep (#1085): every event key exists in account history, but only in
    inactive rows, so over the rows the model joins nothing matches."""

    duckdb = pytest.importorskip("duckdb")
    from exmergo_dex_core.adapters.duckdb import DuckDBAdapter

    path = tmp_path / "wh.duckdb"
    conn = duckdb.connect(str(path))
    conn.execute("CREATE SCHEMA dbt_dev")
    conn.execute(
        "CREATE TABLE dbt_dev.account_history AS SELECT * FROM (VALUES "
        "('acc_a', 'Alder', FALSE), ('acc_b', 'Birch', TRUE)) "
        "t(account_id, account_name, is_active)"
    )
    conn.execute(
        "CREATE TABLE dbt_dev.events AS SELECT * FROM (VALUES "
        "(1, 'acc_a'), (2, 'acc_a')) t(event_id, account_id)"
    )
    conn.execute(
        "CREATE TABLE dbt_dev.rpt_events AS " + _FILTERED_SQL.replace('"wh".', "")
    )
    conn.close()
    _artifacts(
        tmp_path,
        nodes={
            "model.p.rpt_events": {
                "name": "rpt_events",
                "resource_type": "model",
                "relation_name": '"wh"."dbt_dev"."rpt_events"',
                "compiled_code": _FILTERED_SQL,
                "config": {"materialized": "table"},
            }
        },
        results=[{"unique_id": "model.p.rpt_events", "status": "success"}],
    )
    adapter = DuckDBAdapter(path)
    try:
        result = verify_build(
            _FactsEngine(),
            tmp_path,
            _summary([_node("model.p.rpt_events")]),
            resolve_adapter=lambda: adapter,
        )
    finally:
        adapter.close()

    codes = {f.code: f for f in result.findings}
    assert codes["join_no_match"].data["eligible_rows"] == 2
    (record,) = result.payload()["join_coverage"]
    assert record["status"] == "contradicted"
    assert record["measured"]["matched_rows"] == 0
    assert record["effective_input"]["to"]["filters"] == ['"is_active"']


_GROUPED_SQL = (
    "with orders_by_customer as (select customer_id, count(*) as order_count, "
    'sum(amount) as total_amount from "wh"."dbt_dev"."orders" '
    "where status = 'paid' group by customer_id) "
    'select c.customer_id, c.name, o.order_count from "wh"."dbt_dev"."customers" c '
    "left join orders_by_customer o on c.customer_id = o.customer_id"
)


def test_a_build_measures_a_join_through_a_grouped_cte_over_its_groups(
    tmp_path: Path,
):
    """The grouped-key support `maintain verify` has, through the build sweep
    (#1324): two parents have a paid group, one has none, and the record's
    denominator is the grouped input's groups, not the child's rows."""

    duckdb = pytest.importorskip("duckdb")
    from exmergo_dex_core.adapters.duckdb import DuckDBAdapter

    path = tmp_path / "wh.duckdb"
    conn = duckdb.connect(str(path))
    conn.execute("CREATE SCHEMA dbt_dev")
    conn.execute(
        "CREATE TABLE dbt_dev.customers AS SELECT * FROM (VALUES "
        "('c1', 'Ada'), ('c2', 'Grace'), ('c3', 'Edsger')) "
        "t(customer_id, name)"
    )
    conn.execute(
        "CREATE TABLE dbt_dev.orders AS SELECT * FROM (VALUES "
        "('c1', 10.0, 'paid'), ('c1', 5.0, 'paid'), ('c2', 7.0, 'cancelled'), "
        "('c2', 3.0, 'paid')) t(customer_id, amount, status)"
    )
    conn.execute(
        "CREATE TABLE dbt_dev.rpt_customers AS " + _GROUPED_SQL.replace('"wh".', "")
    )
    conn.close()
    _artifacts(
        tmp_path,
        nodes={
            "model.p.rpt_customers": {
                "name": "rpt_customers",
                "resource_type": "model",
                "relation_name": '"wh"."dbt_dev"."rpt_customers"',
                "compiled_code": _GROUPED_SQL,
                "config": {"materialized": "table"},
            }
        },
        results=[{"unique_id": "model.p.rpt_customers", "status": "success"}],
    )
    adapter = DuckDBAdapter(path)
    try:
        result = verify_build(
            _FactsEngine(),
            tmp_path,
            _summary([_node("model.p.rpt_customers")]),
            resolve_adapter=lambda: adapter,
        )
    finally:
        adapter.close()

    assert result.findings == []
    (record,) = result.payload()["join_coverage"]
    assert record["status"] == "satisfied"
    assert record["optional_unmatched"] is True
    assert record["measured"]["rows"] == 3
    assert record["measured"]["matched_rows"] == 2
    assert record["measured"]["group_rows"] == 2
    assert record["effective_input"]["to"]["grouped_by"] == ["customer_id"]


def _grouped_build(tmp_path: Path, *, customers: str, orders: str):
    """Build the grouped rollup against the given customers/orders rows.

    Returns the warehouse path and the adapter class, so a case can run
    ``verify_build`` itself and assert what it measured.
    """

    duckdb = pytest.importorskip("duckdb")
    from exmergo_dex_core.adapters.duckdb import DuckDBAdapter

    path = tmp_path / "wh.duckdb"
    conn = duckdb.connect(str(path))
    conn.execute("CREATE SCHEMA dbt_dev")
    conn.execute(
        "CREATE TABLE dbt_dev.customers AS SELECT * FROM (VALUES "  # noqa: S608
        f"{customers}) t(customer_id, name)"
    )
    conn.execute(
        "CREATE TABLE dbt_dev.orders AS SELECT * FROM (VALUES "  # noqa: S608
        f"{orders}) t(customer_id, amount, status)"
    )
    conn.execute(
        "CREATE TABLE dbt_dev.rpt_customers AS " + _GROUPED_SQL.replace('"wh".', "")
    )
    conn.close()
    _artifacts(
        tmp_path,
        nodes={
            "model.p.rpt_customers": {
                "name": "rpt_customers",
                "resource_type": "model",
                "relation_name": '"wh"."dbt_dev"."rpt_customers"',
                "compiled_code": _GROUPED_SQL,
                "config": {"materialized": "table"},
            }
        },
        results=[{"unique_id": "model.p.rpt_customers", "status": "success"}],
    )
    return path, DuckDBAdapter


def test_a_build_marks_a_grouped_input_with_no_groups_not_applicable(
    tmp_path: Path,
):
    """A zero-child fixture through the build sweep (#1324): every child row is
    filtered out, so the grouped input has no groups. That is an undefined
    coverage, not a zero-match join."""

    path, adapter_cls = _grouped_build(
        tmp_path,
        customers="('c1', 'Ada'), ('c2', 'Grace')",
        orders="('c1', 7.0, 'cancelled')",
    )
    adapter = adapter_cls(path)
    try:
        result = verify_build(
            _FactsEngine(),
            tmp_path,
            _summary([_node("model.p.rpt_customers")]),
            resolve_adapter=lambda: adapter,
        )
    finally:
        adapter.close()

    assert result.findings == []
    (record,) = result.payload()["join_coverage"]
    assert record["status"] == "not_applicable"
    assert record["reason_code"] == "empty_input"
    assert record["measured"]["rows"] == 2
    assert record["measured"]["group_rows"] == 0
    assert record["measured"]["matched_rows"] == 0


def test_a_build_reports_a_misjoined_grouped_key_as_join_no_match(
    tmp_path: Path,
):
    """A dropped/misjoined-key fixture through the build sweep (#1324): the
    grouped keys exist but no parent carries them, so the join matches
    nothing."""

    path, adapter_cls = _grouped_build(
        tmp_path,
        customers="('c1', 'Ada'), ('c2', 'Grace')",
        orders="('x9', 10.0, 'paid'), ('x8', 4.0, 'paid')",
    )
    adapter = adapter_cls(path)
    try:
        result = verify_build(
            _FactsEngine(),
            tmp_path,
            _summary([_node("model.p.rpt_customers")]),
            resolve_adapter=lambda: adapter,
        )
    finally:
        adapter.close()

    codes = {finding.code: finding for finding in result.findings}
    assert codes["join_no_match"].severity == "high"
    (record,) = result.payload()["join_coverage"]
    assert record["status"] == "contradicted"
    assert record["measured"]["group_rows"] == 2
    assert record["measured"]["matched_rows"] == 0


# --- a check that fails on a value says so without the value (#1070) ----------

_SENTINEL = "zq_sentinel_7"
_MASKED = "Could not convert string <value withheld> to INT32"


def test_a_built_view_that_fails_on_a_cast_names_the_failure_not_the_value(
    tmp_path: Path,
):
    duckdb = pytest.importorskip("duckdb")
    from exmergo_dex_core.adapters.duckdb import DuckDBAdapter

    path = tmp_path / "wh.duckdb"
    conn = duckdb.connect(str(path))
    conn.execute("CREATE SCHEMA dbt_dev")
    conn.execute(
        "CREATE TABLE dbt_dev.raw_orders AS SELECT CAST(i AS VARCHAR) AS ref, "
        "'paid' AS status FROM range(5) t(i)"
    )
    conn.execute("INSERT INTO dbt_dev.raw_orders VALUES (?, 'paid')", [_SENTINEL])
    conn.execute(
        "CREATE VIEW dbt_dev.fct_orders AS SELECT CAST(ref AS INTEGER) AS order_id, "
        "1 AS line, status, 0.5 AS share FROM dbt_dev.raw_orders"
    )
    conn.close()
    _declared_manifest(tmp_path)
    adapter = DuckDBAdapter(path)
    try:
        result = verify_build(
            _FactsEngine(),
            tmp_path,
            _summary([_node("model.p.fct_orders")]),
            resolve_adapter=lambda: adapter,
        )
    finally:
        adapter.close()
    said = json.dumps(
        {
            "payload": result.payload(),
            "warnings": result.warnings,
            "suppressed": result.suppressed,
        },
        default=str,
    )
    assert _SENTINEL not in said
    assert _MASKED in said


class _DriverErrorAdapter(_StubAdapter):
    """A count whose driver error escaped the adapter's translation."""

    def run_query(self, sql, max_rows=None, timeout_seconds=None):
        raise RuntimeError(f"Bad int64 value: {_SENTINEL}; error in writing field")


def test_a_driver_error_on_the_row_counts_is_masked(tmp_path: Path):
    project = tmp_path
    _artifacts(
        project,
        nodes={
            "model.p.stg": {
                "name": "stg",
                "resource_type": "model",
                "relation_name": "wh.dbt_dev.stg",
                "config": {"materialized": "view"},
                "compiled_code": "select * from wh.raw.src",
            }
        },
        results=[{"unique_id": "model.p.stg", "status": "success"}],
    )
    adapter = _DriverErrorAdapter(
        [_Meta("wh.dbt_dev.stg"), _Meta("wh.raw.src", row_count=None)]
    )
    result = _sweep(project, _summary([_node("model.p.stg")]), adapter)
    said = json.dumps(
        {"warnings": result.warnings, "suppressed": result.suppressed}, default=str
    )
    assert _SENTINEL not in said
    assert "Bad int64 value: <value withheld>" in said


def test_a_node_that_failed_on_a_cast_is_named_without_the_value(tmp_path: Path):
    """Found by the dogfood: `node_failed` relays dbt's message, which for a
    model that failed on a cast quotes the row's value (#1070)."""

    _artifacts(
        tmp_path,
        nodes={
            "model.shop.fct_orders": {"name": "fct_orders", "resource_type": "model"}
        },
        results=[
            {
                "unique_id": "model.shop.fct_orders",
                "status": "error",
                "message": "Runtime Error in model fct_orders\n  Conversion Error: "
                f"Could not convert string '{_SENTINEL}' to INT32",
            }
        ],
    )
    result = _sweep(tmp_path, _summary([_node("model.shop.fct_orders")]))
    (failed,) = [f for f in result.findings if f.code == "node_failed"]
    assert _SENTINEL not in failed.detail
    assert _MASKED in failed.detail


def test_a_row_count_failure_that_escapes_the_counter_is_suppressed_masked(
    tmp_path: Path, monkeypatch
):
    """A failure `relation_counts` does not catch itself (a pricing or guard
    error) reaches the sweep's own handler, which names it masked (#1070)."""

    from exmergo_dex_core.maintain import verify as verify_mod

    def refuse(*args, **kwargs):
        raise RuntimeError(f"Bad int64 value: {_SENTINEL}")

    monkeypatch.setattr(verify_mod, "relation_counts", refuse)
    _artifacts(
        tmp_path,
        nodes={
            "model.p.stg": {
                "name": "stg",
                "resource_type": "model",
                "relation_name": "wh.dbt_dev.stg",
                "config": {"materialized": "view"},
                "compiled_code": "select * from wh.raw.src",
            }
        },
        results=[{"unique_id": "model.p.stg", "status": "success"}],
    )
    adapter = _StubAdapter([_Meta("wh.dbt_dev.stg"), _Meta("wh.raw.src")])
    result = _sweep(tmp_path, _summary([_node("model.p.stg")]), adapter)
    said = json.dumps({"w": result.warnings, "s": result.suppressed}, default=str)
    assert _SENTINEL not in said
    assert (
        "the row counts could not be read "
        "(RuntimeError: Bad int64 value: <value withheld>)" in said
    )
