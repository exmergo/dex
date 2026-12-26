"""A dbt source's key aligned with the asset that loads it (#1747).

Real Dagster and real dbt over the fixture's ``scheduled`` variant, in-process:
opt-in with ``DEX_TEST_ORCHESTRATION=1``. ``shop.orders`` is unobserved and
``shop.shipments`` observed. Each acceptance is a pair: a mapped source shows
the ingestion asset upstream, and an unmapped one keeps its default key.
"""

from __future__ import annotations

import json
import shutil
from dataclasses import replace
from pathlib import Path
from typing import Any

import pytest
import yaml

from .fixture import GRAPH, SOURCES_YML, OrchestrationFixture, requires_orchestration
from .harness import FixtureLoadError, load_definitions

pytestmark = requires_orchestration

FIVETRAN_ORDERS = "fivetran/shop/orders"
SLING_SHIPMENTS = "sling/shop/shipments"


def _copy(fixture: OrchestrationFixture, into: Path) -> OrchestrationFixture:
    root = into / "copy"
    shutil.copytree(fixture.root, root, ignore=shutil.ignore_patterns("*.duckdb*"))
    return replace(fixture, root=root)


def _map(fixture: OrchestrationFixture, mapping: dict[str, Any]) -> None:
    path = fixture.root / ".dex" / "config.yml"
    config = yaml.safe_load(path.read_text(encoding="utf-8"))
    config.setdefault("orchestration", {})["source_keys"] = mapping
    path.write_text(yaml.safe_dump(config, sort_keys=False), encoding="utf-8")


def _meta_key(fixture: OrchestrationFixture, table: str, key: list[str]) -> None:
    path = fixture.dbt_dir / SOURCES_YML
    document = yaml.safe_load(path.read_text(encoding="utf-8"))
    [entry] = [
        t for s in document["sources"] for t in s["tables"] if t["name"] == table
    ]
    entry.setdefault("meta", {})["dagster"] = {"asset_key": key}
    path.write_text(yaml.safe_dump(document, sort_keys=False), encoding="utf-8")


def _deps(definitions: Any) -> dict[str, set[str]]:
    return {
        spec.key.to_user_string(): {d.asset_key.to_user_string() for d in spec.deps}
        for assets_def in definitions.assets or ()
        for spec in assets_def.specs
    }


def _graph(fixture: OrchestrationFixture) -> dict:
    return json.loads((fixture.orchestration_dir / GRAPH).read_text(encoding="utf-8"))


def test_a_mapped_source_shows_its_ingestion_asset_upstream(built, tmp_path):
    fixture = _copy(built("scheduled"), tmp_path)
    _map(fixture, {"shop.orders": FIVETRAN_ORDERS})
    definitions = load_definitions(fixture)
    deps = _deps(definitions)

    assert FIVETRAN_ORDERS in deps["stg_orders"]
    assert "shop/orders" not in deps["stg_orders"]
    # The unmapped source keeps its default key.
    assert "shop/shipments" in deps["stg_shipments"]
    keys = {s["key"] for s in _graph(fixture)["sources"]}
    assert FIVETRAN_ORDERS in keys
    assert "shop/shipments" in keys
    # An unobserved source is still ignored by its consumer's condition, under
    # its new key.
    assert FIVETRAN_ORDERS in _graph(fixture)["ignored_sources"]


def test_an_ingestion_asset_under_the_mapped_key_loads_beside_it(built, tmp_path):
    import dagster as dg

    fixture = _copy(built("scheduled"), tmp_path)
    _map(fixture, {"shop.orders": FIVETRAN_ORDERS})
    definitions = load_definitions(fixture)

    @dg.asset(key=dg.AssetKey.from_user_string(FIVETRAN_ORDERS))
    def fivetran_orders() -> None: ...

    merged = dg.Definitions.merge(definitions, dg.Definitions(assets=[fivetran_orders]))
    graph = merged.resolve_asset_graph()
    upstream = graph.get(dg.AssetKey("stg_orders")).parent_keys
    assert dg.AssetKey.from_user_string(FIVETRAN_ORDERS) in upstream


def test_meta_dagster_asset_key_on_the_source_is_honoured(built, tmp_path):
    fixture = _copy(built("scheduled"), tmp_path)
    _meta_key(fixture, "orders", ["fivetran", "shop", "orders"])
    deps = _deps(load_definitions(fixture))

    assert FIVETRAN_ORDERS in deps["stg_orders"]


def test_the_same_key_in_meta_and_config_loads(built, tmp_path):
    fixture = _copy(built("scheduled"), tmp_path)
    _meta_key(fixture, "orders", ["fivetran", "shop", "orders"])
    _map(fixture, {"shop.orders": FIVETRAN_ORDERS})

    assert FIVETRAN_ORDERS in _deps(load_definitions(fixture))["stg_orders"]


def test_two_different_keys_for_one_source_are_refused_naming_both(built, tmp_path):
    fixture = _copy(built("scheduled"), tmp_path)
    _meta_key(fixture, "orders", ["airbyte", "orders"])
    _map(fixture, {"shop.orders": FIVETRAN_ORDERS})
    with pytest.raises(FixtureLoadError) as raised:
        load_definitions(fixture)

    message = str(raised.value)
    assert "airbyte/orders" in message
    assert FIVETRAN_ORDERS in message


def test_a_mapping_naming_a_source_the_project_lacks_is_refused(built, tmp_path):
    fixture = _copy(built("scheduled"), tmp_path)
    _map(fixture, {"shop.returns": "fivetran/shop/returns"})
    with pytest.raises(FixtureLoadError) as raised:
        load_definitions(fixture)

    assert "shop.returns" in str(raised.value)


def test_an_observed_mapped_source_is_probed_with_no_asset_of_dexs_own(built, tmp_path):
    import dagster as dg

    fixture = _copy(built("scheduled"), tmp_path)
    _map(fixture, {"shop.shipments": SLING_SHIPMENTS})
    definitions = load_definitions(fixture)

    observable = [
        a for a in definitions.assets or () if getattr(a, "is_observable", False)
    ]
    assert observable == [], "the ingestion asset defines the mapped key"
    assert SLING_SHIPMENTS in _deps(definitions)["stg_shipments"]
    [sensor] = [
        s for s in definitions.sensors or () if s.name.startswith("dex_observe")
    ]
    with dg.instance_for_test() as instance:
        context = dg.build_sensor_context(instance=instance, definitions=definitions)
        result = sensor(context)
    keys = {event.asset_key.to_user_string() for event in result.asset_events}
    assert keys == {SLING_SHIPMENTS}


def test_a_key_asked_for_alone_is_the_mapped_key(built, tmp_path):
    # dagster-dbt reads get_asset_key, never get_asset_spec, for the
    # observations on a test's parents when the test ran outside the check
    # selection, so the component's translator maps it there too.
    from dagster_dbt.asset_utils import get_manifest_and_translator_from_dbt_assets

    fixture = _copy(built("scheduled"), tmp_path)
    _map(fixture, {"shop.orders": FIVETRAN_ORDERS})
    definitions = load_definitions(fixture)

    dbt_assets = [
        a
        for a in definitions.assets or ()
        if any(s.key.to_user_string() == "stg_orders" for s in a.specs)
    ]
    manifest, translator, _project = get_manifest_and_translator_from_dbt_assets(
        dbt_assets
    )
    keys = {
        f"{props['source_name']}.{props['name']}": translator.get_asset_key(
            props
        ).to_user_string()
        for props in manifest["sources"].values()
    }
    assert keys["shop.orders"] == FIVETRAN_ORDERS
    assert keys["shop.shipments"] == "shop/shipments"
