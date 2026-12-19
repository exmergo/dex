"""A dbt source's Dagster key aligned with the asset that loads it (#1747).

The rule (:mod:`exmergo_dex_core.orchestration_source_keys`), the config that
carries it, the ejected translator applying it to real dbt assets built from a
manifest (no dbt run), and the observation sensor defining no asset of its own
for a mapped source. The component itself is proved on the orchestration
fixture (``tests/orchestration/test_source_keys.py``).
"""

from __future__ import annotations

from typing import Any

import pytest
from pydantic import ValidationError

from exmergo_dex_core.config import OrchestrationConfig
from exmergo_dex_core.orchestration_source_keys import (
    SourceKeyError,
    parse_mapping,
    resolve,
)

ORDERS = "source.t.shop.orders"


def _node(unique_id: str, resource_type: str, name: str, **extra: Any) -> dict:
    node: dict[str, Any] = {
        "unique_id": unique_id,
        "resource_type": resource_type,
        "name": name,
        "package_name": "t",
        "fqn": ["t", name],
        "original_file_path": f"models/{name}.sql",
        "path": f"{name}.sql",
        "config": {"enabled": True, "materialized": "view", "meta": {}, "tags": []},
        "tags": [],
        "meta": {},
        "depends_on": {"nodes": [], "macros": []},
        "description": "",
        "columns": {},
        "schema": "main",
        "database": "d",
        "alias": name,
        "checksum": {"name": "sha256", "checksum": "x"},
    }
    node.update(extra)
    return node


def _manifest(meta_key: list[str] | None = None) -> dict:
    source = _node(
        ORDERS,
        "source",
        "orders",
        source_name="shop",
        identifier="orders",
        fqn=["t", "shop", "orders"],
    )
    source.pop("depends_on")
    if meta_key is not None:
        source["meta"] = {"dagster": {"asset_key": meta_key}}
    model = _node(
        "model.t.stg_orders",
        "model",
        "stg_orders",
        depends_on={"nodes": [ORDERS], "macros": []},
    )
    return {
        "metadata": {
            "project_name": "t",
            "adapter_type": "duckdb",
            "dbt_schema_version": "https://schemas.getdbt.com/dbt/manifest/v12.json",
        },
        "nodes": {model["unique_id"]: model},
        "sources": {ORDERS: source},
        "child_map": {ORDERS: [model["unique_id"]], model["unique_id"]: []},
        "parent_map": {model["unique_id"]: [ORDERS], ORDERS: []},
        **{
            key: {}
            for key in (
                "exposures",
                "metrics",
                "semantic_models",
                "saved_queries",
                "unit_tests",
                "macros",
                "groups",
                "selectors",
                "disabled",
            )
        },
    }


# --- the setting -----------------------------------------------------------------


def test_a_key_is_written_as_text_or_as_a_list():
    config = OrchestrationConfig(
        source_keys={"shop.orders": "fivetran/shop/orders", "shop.items": ["a", "b"]}
    )
    assert config.source_keys == {
        "shop.orders": ("fivetran", "shop", "orders"),
        "shop.items": ("a", "b"),
    }


@pytest.mark.parametrize(
    ("mapping", "says"),
    [
        ({"orders": "a/b"}, "source_name.table"),
        ({"shop.orders": "a/b c"}, "each part"),
        ({"shop.orders": ""}, "each part"),
        ({"shop.orders": 3}, "asset key"),
        ({"shop.a": "x/y", "shop.b": ["x", "y"]}, "both mapped"),
        (["shop.orders"], "maps a dbt source"),
    ],
)
def test_a_setting_the_component_could_not_apply_is_refused(mapping: Any, says: str):
    with pytest.raises(ValueError, match=says):
        parse_mapping(mapping)
    with pytest.raises(ValidationError):
        OrchestrationConfig(source_keys=mapping)


# --- the rule ------------------------------------------------------------------


def test_a_mapped_source_resolves_to_its_key():
    assert resolve(_manifest(), {"shop.orders": ("fivetran", "shop", "orders")}) == {
        ORDERS: ("fivetran", "shop", "orders")
    }


def test_a_key_written_as_text_resolves_to_its_parts():
    assert resolve(_manifest(), {"shop.orders": "fivetran/shop/orders"}) == {
        ORDERS: ("fivetran", "shop", "orders")
    }


def test_a_mapping_naming_a_source_the_project_lacks_is_refused():
    with pytest.raises(SourceKeyError, match=r"shop\.returns"):
        resolve(_manifest(), {"shop.returns": ("x",)})


def test_the_same_key_in_meta_and_the_setting_is_fine():
    key = ("fivetran", "shop", "orders")
    assert resolve(_manifest(meta_key=list(key)), {"shop.orders": key}) == {ORDERS: key}


def test_two_different_keys_for_one_source_are_refused_naming_both():
    with pytest.raises(SourceKeyError) as raised:
        resolve(
            _manifest(meta_key=["airbyte", "orders"]),
            {"shop.orders": ("fivetran", "shop", "orders")},
        )
    message = str(raised.value)
    assert "airbyte/orders" in message
    assert "fivetran/shop/orders" in message


# --- the ejected translator, on real dbt assets -------------------------------------


def _deps(translator: Any, manifest: dict) -> dict[str, set[str]]:
    from dagster_dbt import dbt_assets

    @dbt_assets(manifest=manifest, dagster_dbt_translator=translator)
    def assets(context): ...

    return {
        spec.key.to_user_string(): {d.asset_key.to_user_string() for d in spec.deps}
        for spec in assets.specs
    }


def _translator(**kwargs: Any) -> Any:
    pytest.importorskip("dagster_dbt")
    from exmergo_dex_core.dagster.ejected import ScheduleTranslator
    from exmergo_dex_core.orchestration_schedule import load_schedule

    schedule = load_schedule(
        "version: 1\nentries:\n  - model: stg_orders\n    trigger: on_cron\n"
        "    cron: '0 5 * * *'\n    tz: UTC\n"
    )
    return ScheduleTranslator(schedule, code_references=False, **kwargs)


def test_the_ejected_translator_puts_the_ingestion_asset_upstream():
    translator = _translator(
        source_keys={"shop.orders": ("fivetran", "shop", "orders")}
    )
    assert _deps(translator, _manifest()) == {"stg_orders": {"fivetran/shop/orders"}}


def test_an_unmapped_source_keeps_its_default_key():
    assert _deps(_translator(), _manifest()) == {"stg_orders": {"shop/orders"}}


def test_the_ejected_translator_honours_meta_dagster_asset_key():
    manifest = _manifest(meta_key=["fivetran", "shop", "orders"])
    assert _deps(_translator(), manifest) == {"stg_orders": {"fivetran/shop/orders"}}


def test_an_unobserved_mapped_source_is_ignored_under_its_new_key():
    pytest.importorskip("dagster_dbt")
    import dagster as dg

    translator = _translator(
        source_keys={"shop.orders": ("fivetran", "shop", "orders")}
    )
    condition, _policy = translator.applied(_manifest(), None)["model.t.stg_orders"]
    assert "fivetran" in str(condition)
    assert dg.AssetKey(["shop", "orders"]).to_user_string() not in str(condition)


def test_the_ejected_translator_refuses_two_keys_for_one_source():
    pytest.importorskip("dagster_dbt")
    from exmergo_dex_core.dagster.ejected import ScheduleRefusedError

    translator = _translator(
        source_keys={"shop.orders": ("fivetran", "shop", "orders")}
    )
    with pytest.raises(ScheduleRefusedError, match="airbyte/orders"):
        _deps(translator, _manifest(meta_key=["airbyte", "orders"]))


def test_the_ejected_translator_gives_a_key_alone_the_mapped_key():
    # dagster-dbt reads get_asset_key, not get_asset_spec, for the observations
    # it emits on a test's parents when the test ran outside the check selection.
    import dagster as dg

    translator = _translator(source_keys={"shop.orders": "fivetran/shop/orders"})
    manifest = _manifest()
    _deps(translator, manifest)
    assert translator.get_asset_key(manifest["sources"][ORDERS]) == dg.AssetKey(
        ["fivetran", "shop", "orders"]
    )
    assert translator.get_asset_key(manifest["nodes"]["model.t.stg_orders"]) == (
        dg.AssetKey(["stg_orders"])
    )


# --- the observation sensor --------------------------------------------------------


def test_a_source_another_asset_defines_gets_no_observable_asset():
    pytest.importorskip("dagster")
    from exmergo_dex_core.dagster import observation
    from exmergo_dex_core.orchestration_schedule import load_schedule

    schedule = load_schedule(
        "version: 1\nentries:\n  - source: shop.orders\n    trigger: observation\n"
        "    probe: {rung: scan, column: loaded_at}\n"
    )
    [entry] = list(schedule.sources())
    import dagster as dg

    keys = {ORDERS: dg.AssetKey(["fivetran", "shop", "orders"])}
    for external, defined in ((frozenset(), 1), (frozenset({ORDERS}), 0)):
        assets = observation.observed_assets(
            [entry], _manifest(), {entry.label: ORDERS}, keys, external=external
        )
        observer = observation.Observer(engine=lambda: None, assets=assets)  # type: ignore[arg-type,return-value]
        assert len(assets) == 1, "the sensor still observes it"
        assert assets[0].key == keys[ORDERS]
        assert len(observation.observable_assets(observer)) == defined
