"""The orchestration fixture, loaded and materialized through Dagster (#1719).

Real Dagster and real dbt over the demo warehouse, in-process on an ephemeral
instance: opt-in with ``DEX_TEST_ORCHESTRATION=1``, which the fixture's CI job
sets. Each acceptance is a pair, a case built to break the guarantee and one
built to hold it.
"""

from __future__ import annotations

import json

import duckdb
import pytest

from exmergo_dex_core.semantic_declarations import Freshness

from .fixture import DUPLICATED_KEY_TEST, INCREMENTAL_MODEL, requires_orchestration
from .harness import (
    FixtureLoadError,
    asset_names,
    load_definitions,
    materialize,
    row_count,
)

pytestmark = requires_orchestration

#: The demo's dbt models, each an asset of the same name.
MODELS = ("stg_orders", "stg_order_items", "stg_shipments", "metricflow_time_spine")


@pytest.fixture(scope="module")
def loaded(built):
    """Load each variant's definitions once per module."""

    cache = {}

    def _loaded(name: str):
        if name not in cache:
            fixture = built(name)
            cache[name] = (fixture, load_definitions(fixture))
        return cache[name]

    return _loaded


def _manifest(fixture) -> dict:
    """The manifest the component's ``dbt parse`` wrote in the project."""

    return json.loads((fixture.dbt_dir / "target" / "manifest.json").read_text())


def _column_dex(fixture, model: str, column: str) -> dict:
    node = _manifest(fixture)["nodes"][f"model.analytics.{model}"]
    return node["columns"][column]["config"]["meta"]["dex"]


# --- loading -----------------------------------------------------------------------


def test_a_broken_defs_yaml_fails_the_harness(built):
    fixture = built("broken_defs")
    with pytest.raises(FixtureLoadError, match="broken_defs") as raised:
        load_definitions(fixture)
    assert raised.value.__cause__ is not None
    assert "projekt" in str(raised.value)


def test_the_clean_fixture_loads_every_model_and_source(loaded):
    fixture, definitions = loaded("clean")
    names = asset_names(definitions)
    assert set(MODELS) <= names
    assert {"shop/orders", "shop/order_items", "shop/shipments"} <= names
    # The project the harness loaded is the one .dex/config.yml names.
    assert fixture.config.orchestration.vendor == "dagster"
    assert fixture.orchestration_dir.is_dir()


# --- materializing -----------------------------------------------------------------


def test_the_clean_fixture_materializes_one_model(loaded):
    fixture, definitions = loaded("clean")
    result = materialize(definitions, ["stg_orders"])
    assert result.success
    assert result.materialized == ("stg_orders",)
    assert {c.check for c in result.checks} == {
        "not_null_stg_orders_order_id",
        "unique_stg_orders_order_id",
    }
    assert all(c.passed for c in result.checks)
    assert row_count(fixture, "main.stg_orders") == row_count(fixture, "main.orders")


def test_the_clean_fixture_builds_the_whole_project(loaded):
    _, definitions = loaded("clean")
    result = materialize(definitions, MODELS)
    assert result.success
    assert result.materialized == tuple(sorted(MODELS))
    # The demo's double-loaded batch fails the key's uniqueness, at warn here.
    duplicated = result.check(DUPLICATED_KEY_TEST)
    assert (duplicated.passed, duplicated.severity) == (False, "WARN")
    assert all(c.passed for c in result.checks if c.check != DUPLICATED_KEY_TEST)


def test_an_error_severity_test_the_data_fails_fails_the_run(loaded):
    _, definitions = loaded("failing_test")
    result = materialize(definitions, ["stg_order_items"])
    assert not result.success
    duplicated = result.check(DUPLICATED_KEY_TEST)
    assert (duplicated.passed, duplicated.severity) == (False, "ERROR")
    assert result.check("not_null_stg_order_items_order_item_id").passed
    # The same fixture's other models still build green.
    assert materialize(definitions, ["stg_orders"]).success


def test_an_incremental_model_appends_only_what_landed_since(loaded):
    fixture, definitions = loaded("incremental")
    first = materialize(definitions, ["stg_shipments", INCREMENTAL_MODEL])
    assert first.success
    before = row_count(fixture, f"main.{INCREMENTAL_MODEL}")
    assert before == row_count(fixture, "main.shipments")

    # The fixture owns its warehouse: land one shipment after the watermark.
    with duckdb.connect(str(fixture.warehouse)) as connection:
        connection.execute(
            "insert into main.shipments select 'shp_9999', carrier, parcels, "
            "shipped_at + interval 1 hour, loaded_at + interval 1 hour "
            "from main.shipments order by loaded_at desc limit 1"
        )
    second = materialize(definitions, [INCREMENTAL_MODEL])
    assert second.success
    assert second.materialized == (INCREMENTAL_MODEL,)
    assert row_count(fixture, f"main.{INCREMENTAL_MODEL}") == before + 1
    assert (
        row_count(
            fixture,
            f"(select distinct shipment_id from main.{INCREMENTAL_MODEL})",  # noqa: S608
        )
        == before + 1
    )


# --- what later items read from the manifest ---------------------------------------


def test_a_deadline_reaches_the_manifest_and_the_base_states_none(loaded):
    fixture, _ = loaded("deadline")
    freshness = Freshness.model_validate(
        _column_dex(fixture, "stg_shipments", "shipped_at")["freshness"]
    )
    assert (freshness.deadline, freshness.timezone) == ("07:00", "Europe/Rome")
    clean, _ = loaded("clean")
    assert (
        "deadline" not in _column_dex(clean, "stg_shipments", "shipped_at")["freshness"]
    )


def test_a_capture_lag_reaches_the_manifest_and_the_base_states_none(loaded):
    fixture, _ = loaded("capture_lag")
    freshness = Freshness.model_validate(
        _column_dex(fixture, "stg_shipments", "loaded_at")["freshness"]
    )
    assert (freshness.max_lag, freshness.basis) == ("6h", "capture")
    clean, _ = loaded("clean")
    assert "freshness" not in _column_dex(clean, "stg_shipments", "loaded_at")


def test_one_source_has_a_loaded_at_field_and_freshness_and_one_has_neither(loaded):
    fixture, definitions = loaded("source_freshness")
    sources = _manifest(fixture)["sources"]
    shipments = sources["source.analytics.shop.shipments"]
    orders = sources["source.analytics.shop.orders"]
    assert shipments["loaded_at_field"] == "loaded_at"
    assert shipments["freshness"]["error_after"] == {"count": 24, "period": "hour"}
    assert orders["loaded_at_field"] is None
    assert not (orders.get("freshness") or {}).get("error_after", {}).get("count")
    assert {"shop/shipments", "shop/orders"} <= asset_names(definitions)
