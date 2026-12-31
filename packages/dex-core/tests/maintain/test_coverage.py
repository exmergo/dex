"""`maintain coverage`'s inventory, over hand-built manifests (#1280).

Each manifest here is shaped like dbt 1.12's parse output; the real-dbt
round trip is in `test_coverage_dbt.py`.
"""

from __future__ import annotations

import json
from typing import Any

import pytest

from exmergo_dex_core import dbt_tests
from exmergo_dex_core.maintain import coverage as coverage_mod

PROJECT = "shop"


def _model(name: str, *, columns=(), materialized="table", reads=(), **extra) -> dict:
    node = {
        "unique_id": None,
        "resource_type": "model",
        "name": name,
        "package_name": extra.pop("package", PROJECT),
        "original_file_path": f"models/{name}.sql",
        "config": {"materialized": materialized, "enabled": True},
        "columns": {c: {"name": c} for c in columns},
        "depends_on": {"nodes": list(reads)},
    }
    node.update(extra)
    return node


def _generic(
    test: str,
    on: str | None,
    column: str | None = None,
    *,
    reads=None,
    severity="ERROR",
    enabled=True,
    package=PROJECT,
    namespace=None,
    name=None,
    macros=(),
) -> dict:
    return {
        "resource_type": "test",
        "name": name or f"{test}_{column}",
        "package_name": package,
        "attached_node": on,
        "column_name": column,
        "test_metadata": {"name": test, "namespace": namespace, "kwargs": {}},
        "config": {"severity": severity, "enabled": enabled},
        "depends_on": {
            "nodes": list(reads if reads is not None else [on]),
            "macros": list(macros),
        },
    }


def _singular(name: str, reads, *, severity="ERROR") -> dict:
    return {
        "resource_type": "test",
        "name": name,
        "package_name": PROJECT,
        "attached_node": None,
        "column_name": None,
        "config": {"severity": severity, "enabled": True},
        "depends_on": {"nodes": list(reads)},
    }


def _unit(name: str, model: str, *, incremental=None, version=None) -> dict:
    overrides: dict[str, Any] = {"macros": {}}
    if incremental is not None:
        overrides["macros"]["is_incremental"] = incremental
    uid = f"model.{PROJECT}.{model}" + (f".v{version}" if version else "")
    return {
        "name": name,
        "model": model,
        "version": version,
        "package_name": PROJECT,
        "overrides": overrides,
        "depends_on": {"nodes": [uid]},
    }


def _source(name: str, *, columns=(), freshness=None) -> dict:
    return {
        "resource_type": "source",
        "name": name,
        "source_name": "raw",
        "identifier": name,
        "package_name": PROJECT,
        "original_file_path": "models/sources.yml",
        "config": {"enabled": True, "freshness": freshness},
        "freshness": freshness,
        "columns": {c: {"name": c} for c in columns},
    }


def _manifest(nodes=None, sources=None, units=None, disabled=None, macros=None) -> dict:
    return {
        "metadata": {"project_name": PROJECT},
        "nodes": nodes or {},
        "sources": sources or {},
        "unit_tests": units or {},
        "disabled": disabled or {},
        "macros": macros or {},
    }


def _record(inventory, section: str, name: str) -> dict:
    return next(r for r in inventory.sections[section] if r["name"] == name)


def _without_ids(tests: list[dict]) -> list[dict]:
    """Test entries without their ``test_id`` (#2138), for comparing the rest."""
    return [{k: v for k, v in t.items() if k != "test_id"} for t in tests]


M = f"model.{PROJECT}"


def test_each_test_kind_counts_apart_with_its_severity():
    manifest = _manifest(
        nodes={
            f"{M}.orders": _model("orders", columns=["id", "status"]),
            "test.a": _generic("unique", f"{M}.orders", "id"),
            "test.b": _generic("not_null", f"{M}.orders", "id", severity="warn"),
            "test.c": _singular("assert_ok", [f"{M}.orders"]),
        },
        units={"unit_test.a": _unit("ut_orders", "orders")},
    )
    inv = coverage_mod.inventory(manifest)
    orders = _record(inv, "models", "orders")
    assert orders["own_tests"] == {"generic": 2, "singular": 1, "unit": 1, "monitor": 0}
    assert orders["severity"] == {"error": 2, "warn": 1}
    assert inv.summary["tests"]["by_kind"] == {
        "generic": 2,
        "singular": 1,
        "unit": 1,
        "freshness": 0,
        "monitor": 0,
    }
    assert inv.summary["tests"]["by_severity"] == {"error": 2, "warn": 1}


def test_a_disabled_test_counts_nowhere_but_excluded():
    manifest = _manifest(
        nodes={
            f"{M}.orders": _model("orders", columns=["id"]),
            "test.a": _generic("unique", f"{M}.orders", "id", enabled=False),
        },
        disabled={"test.b": [_generic("not_null", f"{M}.orders", "id", enabled=False)]},
    )
    inv = coverage_mod.inventory(manifest)
    orders = _record(inv, "models", "orders")
    assert orders["tested"] is False
    assert orders["columns"]["asserted"] == 0
    assert inv.excluded["tests"]["disabled"] == 2


def test_package_and_disabled_resources_leave_every_denominator():
    manifest = _manifest(
        nodes={
            f"{M}.orders": _model("orders"),
            "model.utils.helper": _model("helper", package="utils"),
            "test.p": _generic("not_null", "model.utils.helper", "x", package="utils"),
            "test.q": _generic("not_null", "model.utils.helper", "x"),
        },
        disabled={f"{M}.old": [_model("old", config={"enabled": False})]},
    )
    inv = coverage_mod.inventory(manifest)
    assert [r["name"] for r in inv.sections["models"]] == ["orders"]
    assert inv.summary["models"]["with_own_tests"] == {
        "numerator": 0,
        "denominator": 1,
        "of": "enabled project models, Elementary monitors excluded",
    }
    reasons = {(e["name"], e["reason"]) for e in inv.excluded["resources"]}
    assert reasons == {("helper", "package"), ("old", "disabled")}
    assert inv.excluded["by_reason"] == {"package": 1, "disabled": 1}
    assert inv.excluded["tests"]["package"] == 1
    assert inv.excluded["tests"]["on_excluded_resource"] == 1


def test_an_ephemeral_model_is_counted_and_marked():
    manifest = _manifest(
        nodes={
            f"{M}.stg": _model("stg", columns=["id"], materialized="ephemeral"),
            "test.a": _generic("not_null", f"{M}.stg", "id"),
        }
    )
    inv = coverage_mod.inventory(manifest)
    stg = _record(inv, "models", "stg")
    assert stg["ephemeral"] is True
    assert stg["tested"] is True
    assert inv.summary["models"]["ephemeral"] == 1
    assert any("ephemeral" in note for note in inv.notes)


def test_downstream_tests_are_listed_apart_and_never_own_coverage():
    manifest = _manifest(
        nodes={
            f"{M}.stg": _model("stg", columns=["id"]),
            f"{M}.fct": _model("fct", columns=["id"], reads=[f"{M}.stg"]),
            f"{M}.agg": _model("agg", reads=[f"{M}.fct"]),
            "test.a": _generic("unique", f"{M}.fct", "id"),
            "test.b": _singular("assert_agg", [f"{M}.agg"]),
        },
        units={"unit_test.a": _unit("ut_fct", "fct")},
    )
    inv = coverage_mod.inventory(manifest)
    stg = _record(inv, "models", "stg")
    assert stg["tested"] is False
    assert stg["own_tests"] == {"generic": 0, "singular": 0, "unit": 0, "monitor": 0}
    # The unit test on fct reads fixtures, not stg, so it protects nothing here.
    assert stg["downstream_tests"] == {"count": 2, "on": ["agg", "fct"]}
    assert inv.summary["models"]["downstream_only"]["numerator"] == 1


def test_a_relationships_test_is_its_childs_own_and_its_parents_downstream():
    manifest = _manifest(
        nodes={
            f"{M}.customers": _model("customers", columns=["id"]),
            f"{M}.orders": _model("orders", columns=["customer_id"]),
            "test.r": _generic(
                "relationships",
                f"{M}.orders",
                "customer_id",
                reads=[f"{M}.customers", f"{M}.orders"],
            ),
        }
    )
    inv = coverage_mod.inventory(manifest)
    assert _record(inv, "models", "orders")["own_tests"]["generic"] == 1
    customers = _record(inv, "models", "customers")
    assert customers["tested"] is False
    assert customers["downstream_tests"]["count"] == 1


def test_an_incremental_model_reports_whether_any_unit_test_takes_the_branch():
    manifest = _manifest(
        nodes={
            f"{M}.full_only": _model("full_only", materialized="incremental"),
            f"{M}.both": _model("both", materialized="incremental"),
        },
        units={
            "unit_test.a": _unit("ut_full", "full_only", incremental=False),
            "unit_test.b": _unit("ut_b_full", "both", incremental=False),
            "unit_test.c": _unit("ut_b_incr", "both", incremental=True),
        },
    )
    inv = coverage_mod.inventory(manifest)
    assert _record(inv, "models", "full_only")["incremental"] == {
        "unit_tests": 1,
        "incremental_branch_tests": [],
        "incremental_branch_tested": False,
    }
    assert _record(inv, "models", "both")["incremental"][
        "incremental_branch_tests"
    ] == ["ut_b_incr"]
    assert inv.summary["models"]["incremental_branch_tested"] == {
        "numerator": 1,
        "denominator": 2,
        "of": "enabled incremental project models",
    }


def test_a_unit_test_binds_to_the_version_it_tests():
    manifest = _manifest(
        nodes={
            f"{M}.dim.v1": _model("dim", version=1),
            f"{M}.dim.v2": _model("dim", version=2),
        },
        units={"unit_test.a": _unit("ut_dim", "dim", version=2)},
    )
    inv = coverage_mod.inventory(manifest)
    assert _record(inv, "models", "dim.v2")["own_tests"]["unit"] == 1
    assert _record(inv, "models", "dim.v1")["tested"] is False


def test_source_tests_and_freshness_attach_through_their_dependency():
    fresh = {
        "warn_after": {"count": 12, "period": "hour"},
        "error_after": {"count": None, "period": None},
    }
    manifest = _manifest(
        nodes={
            # A source's generic test carries no attached_node.
            "test.s": _generic(
                "not_null", None, "id", reads=[f"source.{PROJECT}.raw.orders"]
            )
        },
        sources={
            f"source.{PROJECT}.raw.orders": _source(
                "orders", columns=["id"], freshness=fresh
            ),
            f"source.{PROJECT}.raw.events": _source("events"),
        },
    )
    inv = coverage_mod.inventory(manifest)
    orders = _record(inv, "sources", "raw.orders")
    assert orders["own_tests"] == {
        "generic": 1,
        "singular": 0,
        "freshness": 1,
        "monitor": 0,
    }
    assert {"kind": "freshness", "severity": "warn"} in _without_ids(orders["tests"])
    assert inv.summary["sources"]["with_freshness"] == {
        "numerator": 1,
        "denominator": 2,
        "of": "enabled project sources",
    }
    assert inv.summary["sources"]["columns_asserted"]["numerator"] == 1


def test_tests_on_snapshots_and_seeds_count_in_their_own_sections():
    snap = _model("snap", columns=["id"], resource_type="snapshot")
    seed = _model("countries", columns=["code"], resource_type="seed")
    manifest = _manifest(
        nodes={
            f"snapshot.{PROJECT}.snap": snap,
            f"seed.{PROJECT}.countries": seed,
            "test.a": _generic("not_null", f"snapshot.{PROJECT}.snap", "id"),
            "test.b": _generic("unique", f"seed.{PROJECT}.countries", "code"),
        }
    )
    inv = coverage_mod.inventory(manifest)
    assert _record(inv, "snapshots", "snap")["own_tests"] == {
        "generic": 1,
        "singular": 0,
        "monitor": 0,
    }
    assert inv.summary["seeds"]["columns_asserted"] == {
        "numerator": 1,
        "denominator": 1,
        "of": "documented columns of enabled project seeds, "
        "Elementary monitors excluded",
    }
    assert inv.summary["models"]["count"] == 0


def test_columns_asserted_against_documented_and_undocumented_listed_apart():
    manifest = _manifest(
        nodes={
            f"{M}.orders": _model("orders", columns=["id", "Amount", "status"]),
            "test.a": _generic("not_null", f"{M}.orders", "id"),
            "test.b": _generic("not_null", f"{M}.orders", "amount"),
            "test.c": _generic("not_null", f"{M}.orders", "ghost"),
            "test.d": _generic(
                "unique_combination_of_columns",
                f"{M}.orders",
                None,
                namespace="dbt_utils",
            ),
        }
    )
    inv = coverage_mod.inventory(manifest)
    columns = _record(inv, "models", "orders")["columns"]
    assert columns == {
        "documented": 3,
        "asserted": 2,
        "unasserted": ["status"],
        "undocumented_tested": ["ghost"],
    }
    assert inv.summary["models"]["columns_asserted"] == {
        "numerator": 2,
        "denominator": 3,
        "of": "documented columns of enabled project models, "
        "Elementary monitors excluded",
    }
    tests = _record(inv, "models", "orders")["tests"]
    assert {
        "kind": "generic",
        "severity": "error",
        "macro_digest": None,
        "test": ("dbt_utils.unique_combination_of_columns"),
    } in _without_ids(tests)


def test_a_generic_tests_node_name_never_reaches_the_payload():
    manifest = _manifest(
        nodes={
            f"{M}.orders": _model("orders", columns=["status"]),
            "test.a": _generic(
                "accepted_values",
                f"{M}.orders",
                "status",
                name="accepted_values_orders_status__SENTINEL_VALUE",
            ),
        }
    )
    inv = coverage_mod.inventory(manifest)
    payload = json.dumps(
        [inv.summary, inv.sections, inv.excluded, inv.notes, inv.warnings]
    )
    assert "SENTINEL_VALUE" not in payload
    assert "accepted_values" in payload


def test_the_selector_narrows_every_section_and_its_denominators():
    manifest = _manifest(
        nodes={
            f"{M}.orders": _model("orders"),
            f"{M}.customers": _model("customers"),
            f"{M}.dim.v2": _model(
                "dim", version=2, original_file_path="models/dim_v2.sql"
            ),
        },
        sources={f"source.{PROJECT}.raw.events": _source("events")},
    )
    inv = coverage_mod.inventory(
        manifest, selector=["orders", "raw.events", "dim_v2", "nope"]
    )
    assert inv.scope == {"selected": ["dim.v2", "orders", "raw.events"]}
    assert inv.summary["models"]["with_own_tests"] == {
        "numerator": 0,
        "denominator": 2,
        "of": "selected enabled project models, Elementary monitors excluded",
    }
    assert inv.summary["sources"]["count"] == 1
    assert any("'nope'" in warning for warning in inv.warnings)


def test_a_selected_models_downstream_tests_come_from_unselected_models():
    manifest = _manifest(
        nodes={
            f"{M}.stg": _model("stg"),
            f"{M}.fct": _model("fct", columns=["id"], reads=[f"{M}.stg"]),
            "test.a": _generic("unique", f"{M}.fct", "id"),
        }
    )
    inv = coverage_mod.inventory(manifest, selector=["stg"])
    assert _record(inv, "models", "stg")["downstream_tests"]["count"] == 1
    assert inv.summary["tests"]["by_kind"]["generic"] == 0


def test_caps_elide_untested_last_and_count_every_cut():
    nodes: dict[str, dict] = {}
    for index in range(coverage_mod.RESOURCE_CAP + 5):
        name = f"m{index:03d}"
        columns = [f"c{c}" for c in range(coverage_mod.COLUMN_CAP + 3)]
        nodes[f"{M}.{name}"] = _model(name, columns=columns)
    for index in range(coverage_mod.TEST_CAP + 2):
        nodes[f"test.t{index}"] = _generic("not_null", f"{M}.m000", f"c{index}")
    inv = coverage_mod.inventory(_manifest(nodes=nodes))
    models = inv.sections["models"]
    assert len(models) == coverage_mod.RESOURCE_CAP
    # Untested resources sort first, so the cut drops tested ones.
    assert "m000" not in {r["name"] for r in models}
    assert inv.elided["models"] == 5
    assert inv.summary["models"]["count"] == coverage_mod.RESOURCE_CAP + 5
    assert inv.elided["columns"] == 3 * coverage_mod.RESOURCE_CAP
    assert any("are not listed" in note for note in inv.notes)

    full = coverage_mod.inventory(_manifest(nodes=nodes), full=True)
    assert len(full.sections["models"]) == coverage_mod.RESOURCE_CAP + 5
    assert all(count == 0 for count in full.elided.values())
    m000 = _record(full, "models", "m000")
    assert len(m000["tests"]) == coverage_mod.TEST_CAP + 2


def test_a_per_resource_test_cut_is_counted():
    nodes = {f"{M}.orders": _model("orders")}
    for index in range(coverage_mod.TEST_CAP + 4):
        nodes[f"test.t{index}"] = _singular(f"s{index}", [f"{M}.orders"])
    inv = coverage_mod.inventory(_manifest(nodes=nodes))
    orders = _record(inv, "models", "orders")
    assert len(orders["tests"]) == coverage_mod.TEST_CAP
    assert orders["own_tests"]["singular"] == coverage_mod.TEST_CAP + 4
    assert inv.elided["tests"] == 4


def test_a_source_relationships_test_is_the_sources_own():
    source = f"source.{PROJECT}.raw.orders"
    manifest = _manifest(
        nodes={
            f"{M}.customers": _model("customers", columns=["id"]),
            # No attached_node, and it reads both the source and the model.
            "test.r": _generic(
                "relationships",
                None,
                "customer_id",
                reads=[f"{M}.customers", source],
            ),
        },
        sources={source: _source("orders", columns=["customer_id"])},
    )
    inv = coverage_mod.inventory(manifest)
    orders = _record(inv, "sources", "raw.orders")
    assert orders["own_tests"]["generic"] == 1
    assert orders["columns"]["asserted"] == 1
    assert inv.excluded["tests"]["on_excluded_resource"] == 0
    assert _record(inv, "models", "customers")["downstream_tests"]["count"] == 1


def test_a_relationships_test_between_two_sources_is_its_own_sources():
    orders_id, customers_id = (
        f"source.{PROJECT}.raw.{name}" for name in ("orders", "customers")
    )
    test = _generic(
        "relationships", None, "customer_id", reads=[customers_id, orders_id]
    )
    test["test_metadata"]["kwargs"] = {
        "to": "source('raw', 'customers')",
        "field": "id",
        "column_name": "customer_id",
        "model": "{{ get_where_subquery(source('raw', 'orders')) }}",
    }
    manifest = _manifest(
        nodes={
            "test.r": test,
            "model.utils.helper": _model("helper", package="utils"),
            "test.q": _generic("not_null", "model.utils.helper", "x"),
        },
        sources={
            orders_id: _source("orders", columns=["customer_id"]),
            customers_id: _source("customers", columns=["id"]),
        },
    )
    inv = coverage_mod.inventory(manifest)
    orders = _record(inv, "sources", "raw.orders")
    assert orders["own_tests"]["generic"] == 1
    assert [(t["test"], t["column"]) for t in orders["tests"]] == [
        ("relationships", "customer_id")
    ]
    assert inv.summary["tests"]["by_kind"]["generic"] == 1
    customers = _record(inv, "sources", "raw.customers")
    assert customers["tested"] is False
    assert customers["downstream_tests"]["count"] == 1
    # Only the test on the package's model.
    assert inv.excluded["tests"]["on_excluded_resource"] == 1


def test_the_incremental_branch_test_names_are_capped_and_counted():
    extra = 3
    units = {
        f"unit_test.{index}": _unit(f"ut_{index:02d}", "fct", incremental=True)
        for index in range(coverage_mod.TEST_CAP + extra)
    }
    manifest = _manifest(
        nodes={f"{M}.fct": _model("fct", materialized="incremental")}, units=units
    )
    inv = coverage_mod.inventory(manifest)
    incremental = _record(inv, "models", "fct")["incremental"]
    assert len(incremental["incremental_branch_tests"]) == coverage_mod.TEST_CAP
    assert incremental["unit_tests"] == coverage_mod.TEST_CAP + extra
    assert incremental["incremental_branch_tested"] is True
    # The branch names and the tests list are each cut by `extra`.
    assert inv.elided["tests"] == 2 * extra
    full = coverage_mod.inventory(manifest, full=True)
    assert (
        len(_record(full, "models", "fct")["incremental"]["incremental_branch_tests"])
        == coverage_mod.TEST_CAP + extra
    )


def test_elementary_history_monitors_count_apart_and_assert_nothing():
    # #1656: the build reads a history monitor's pass as checking nothing
    # (#1308, `history_unmeasured`); coverage must apply the same reasoning.
    # The wrapper reaches the package macro through the project's own macro,
    # and `data_freshness_sla` reads this run's rows, so it keeps counting.
    macros = {
        "macro.elementary.test_volume_anomalies": {
            "depends_on": {"macros": ["macro.elementary.test_table_anomalies"]},
        },
        "macro.elementary.test_table_anomalies": {"depends_on": {"macros": []}},
        "macro.elementary.test_data_freshness_sla": {
            "depends_on": {"macros": []},
        },
        "macro.shop.my_volume_check": {
            "depends_on": {"macros": ["macro.elementary.test_volume_anomalies"]},
        },
    }
    manifest = _manifest(
        nodes={
            f"{M}.orders": _model("orders", columns=["id", "ordered_at"]),
            f"{M}.events": _model("events", columns=["id", "ordered_at"]),
            "test.vol": _generic(
                "volume_anomalies",
                f"{M}.orders",
                macros=("macro.elementary.test_volume_anomalies",),
            ),
            "test.wrap": _generic(
                "my_volume_check",
                f"{M}.events",
                "ordered_at",
                macros=("macro.shop.my_volume_check",),
            ),
            "test.sla": _generic(
                "data_freshness_sla",
                f"{M}.orders",
                macros=("macro.elementary.test_data_freshness_sla",),
            ),
        },
        macros=macros,
    )
    inv = coverage_mod.inventory(manifest)
    orders = _record(inv, "models", "orders")
    events = _record(inv, "models", "events")
    assert orders["own_tests"] == {
        "generic": 1,
        "singular": 0,
        "unit": 0,
        "monitor": 1,
    }
    assert orders["tested"] is True
    assert events["own_tests"] == {
        "generic": 0,
        "singular": 0,
        "unit": 0,
        "monitor": 1,
    }
    assert events["tested"] is False
    assert events["columns"]["asserted"] == 0
    assert events["columns"]["unasserted"] == ["id", "ordered_at"]
    assert [t["test"] for t in events["tests"]] == ["my_volume_check"]
    assert inv.summary["tests"]["by_kind"] == {
        "generic": 1,
        "singular": 0,
        "unit": 0,
        "freshness": 0,
        "monitor": 2,
    }
    assert inv.summary["tests"]["by_severity"] == {"error": 1, "warn": 0}
    assert inv.summary["models"]["with_own_tests"] == {
        "numerator": 1,
        "denominator": 2,
        "of": "enabled project models, Elementary monitors excluded",
    }
    assert inv.summary["models"]["columns_asserted"] == {
        "numerator": 0,
        "denominator": 4,
        "of": "documented columns of enabled project models, "
        "Elementary monitors excluded",
    }


def test_a_monitor_wrapper_attaches_only_to_its_own_model():
    # CodeRabbit on #1763: a monitor wrapper attached to orders that also
    # reads events must not be listed on events. A monitor keeps the
    # generic ownership rule (attached_node), not the reads of every node.
    macros = {
        "macro.elementary.test_volume_anomalies": {
            "depends_on": {"macros": ["macro.elementary.test_table_anomalies"]},
        },
        "macro.elementary.test_table_anomalies": {"depends_on": {"macros": []}},
    }
    manifest = _manifest(
        nodes={
            f"{M}.orders": _model("orders", columns=["id"]),
            f"{M}.events": _model("events", columns=["id"]),
            "test.vol": _generic(
                "volume_anomalies",
                f"{M}.orders",
                reads=[f"{M}.orders", f"{M}.events"],
                macros=("macro.elementary.test_volume_anomalies",),
            ),
        },
        macros=macros,
    )
    inv = coverage_mod.inventory(manifest)
    orders = _record(inv, "models", "orders")
    events = _record(inv, "models", "events")
    assert orders["own_tests"]["monitor"] == 1
    assert events["own_tests"] == {
        "generic": 0,
        "singular": 0,
        "unit": 0,
        "monitor": 0,
    }


def test_monitor_only_downstream_coverage_is_not_downstream_only():
    # CodeRabbit on #1763: a model whose only downstream cover is a history
    # monitor is not downstream-covered (#1656 excludes monitors from
    # assertion counts). The monitor still shows in downstream_tests.
    macros = {
        "macro.elementary.test_volume_anomalies": {
            "depends_on": {"macros": ["macro.elementary.test_table_anomalies"]},
        },
        "macro.elementary.test_table_anomalies": {"depends_on": {"macros": []}},
    }
    manifest = _manifest(
        nodes={
            f"{M}.stg": _model("stg", columns=["id"]),
            f"{M}.fct": _model("fct", columns=["id"], reads=[f"{M}.stg"]),
            "test.vol": _generic(
                "volume_anomalies",
                f"{M}.fct",
                "id",
                macros=("macro.elementary.test_volume_anomalies",),
            ),
        },
        macros=macros,
    )
    inv = coverage_mod.inventory(manifest)
    stg = _record(inv, "models", "stg")
    assert stg["tested"] is False
    assert stg["downstream_tests"]["count"] == 1
    assert inv.summary["models"]["downstream_only"] == {
        "numerator": 0,
        "denominator": 2,
        "of": "enabled project models, Elementary monitors excluded",
    }


# --- test identity (#2138) ------------------------------------------------------


def _accepted(values, **config) -> dict:
    test = _generic("accepted_values", f"{M}.orders", "status")
    test["test_metadata"]["kwargs"] = {"column_name": "status", "values": list(values)}
    test["config"].update(config)
    return test


def _ids(manifest: dict, section: str = "models", name: str = "orders") -> list[str]:
    tests = _record(coverage_mod.inventory(manifest), section, name)["tests"]
    return [t["test_id"] for t in tests]


def test_two_tests_of_one_kind_on_one_column_have_two_ids():
    manifest = _manifest(
        nodes={
            f"{M}.orders": _model("orders", columns=["status"]),
            "test.a": _accepted(["placed", "shipped"]),
            "test.b": _accepted(["placed", "returned"]),
        }
    )
    first, second = _ids(manifest)
    assert first != second


def test_a_test_id_follows_what_the_test_asserts_not_where_it_is_written():
    def ids_with(test: dict) -> list[str]:
        nodes = {f"{M}.orders": _model("orders", columns=["status"]), "test.a": test}
        return _ids(_manifest(nodes=nodes))

    baseline = ids_with(_accepted(["placed"]))
    assert ids_with(_accepted(["placed"])) == baseline
    moved = _accepted(["placed"])
    moved["original_file_path"] = "models/marts/orders.yml"
    moved["patch_path"] = "shop://models/marts/orders.yml"
    assert ids_with(moved) == baseline
    described = _accepted(["placed"])
    described["description"] = "Only placed orders"
    assert ids_with(described) == baseline

    assert ids_with(_accepted(["placed", "shipped"])) != baseline
    assert ids_with(_accepted(["placed"], where="amount > 0")) != baseline


def test_a_test_id_is_what_the_public_function_returns_and_holds_no_value():
    sentinel = _accepted(["SENTINEL_VALUE"])
    sentinel["name"] = "accepted_values_orders_status__SENTINEL_VALUE"
    manifest = _manifest(
        nodes={
            f"{M}.orders": _model("orders", columns=["status"]),
            f"{M}.customers": _model("customers"),
            "test.a": sentinel,
            "test.b": _singular("assert_ok", [f"{M}.orders", f"{M}.customers"]),
        },
        units={"unit_test.a": _unit("ut_orders", "orders")},
        sources={"source.shop.raw.events": _source("events", freshness=_FRESH)},
    )
    inv = coverage_mod.inventory(manifest)
    orders = {
        t["kind"]: t["test_id"] for t in _record(inv, "models", "orders")["tests"]
    }
    customers = _record(inv, "models", "customers")["tests"]
    (events,) = _record(inv, "sources", "raw.events")["tests"]

    nodes, units = manifest["nodes"], manifest["unit_tests"]
    assert orders["generic"] == dbt_tests.test_id(manifest, nodes["test.a"])
    assert orders["singular"] == dbt_tests.test_id(
        manifest, nodes["test.b"], f"{M}.orders"
    )
    assert customers[0]["test_id"] == dbt_tests.test_id(
        manifest, nodes["test.b"], f"{M}.customers"
    )
    assert customers[0]["test_id"] != orders["singular"]
    assert orders["unit"] == dbt_tests.test_id(
        manifest, units["unit_test.a"], f"{M}.orders"
    )
    assert events["test_id"] == dbt_tests.freshness_test_id(
        manifest, "source.shop.raw.events"
    )
    with pytest.raises(ValueError, match="resource_id"):
        dbt_tests.test_id(manifest, nodes["test.b"])

    payload = json.dumps([inv.summary, inv.sections, inv.excluded, inv.notes])
    assert "SENTINEL_VALUE" not in payload


_FRESH = {"warn_after": {"count": 12, "period": "hour"}}


def test_a_freshness_id_changes_with_the_policy_it_checks():
    def freshness_id(freshness: dict, **measured_by) -> str:
        source = {**_source("events", freshness=freshness), **measured_by}
        sources = {"source.shop.raw.events": source}
        return _ids(_manifest(sources=sources), "sources", "raw.events")[0]

    assert freshness_id(_FRESH) == freshness_id(dict(_FRESH))
    assert freshness_id(_FRESH) != freshness_id(
        {"error_after": {"count": 12, "period": "hour"}}
    )
    by_loaded_at = freshness_id(_FRESH, loaded_at_query="select max(loaded_at)")
    assert by_loaded_at != freshness_id(_FRESH)
    assert by_loaded_at != freshness_id(
        _FRESH, loaded_at_query="select max(processed_at)"
    )


def test_tables_of_one_name_in_two_source_groups_have_two_ids():
    raw, archive = "source.shop.raw.orders", "source.shop.archive.orders"
    manifest = _manifest(
        nodes={"test.a": _singular("assert_orders", [raw, archive])},
        sources={
            raw: _source("orders", freshness=_FRESH),
            archive: {**_source("orders", freshness=_FRESH), "source_name": "archive"},
        },
    )
    raw_ids = _ids(manifest, "sources", "raw.orders")
    archive_ids = _ids(manifest, "sources", "archive.orders")
    assert len(raw_ids) == len(archive_ids) == 2
    assert not set(raw_ids) & set(archive_ids)


def test_a_test_id_without_a_resource_is_on_the_one_coverage_lists_it_on():
    events = "source.shop.raw.events"
    manifest = _manifest(
        nodes={
            f"{M}.orders": _model("orders"),
            "test.a": _singular("assert_orders", [f"{M}.orders"]),
            "test.b": _singular("assert_events", [f"{M}.orders", events]),
        },
        units={"unit_test.a": _unit("ut_orders", "orders")},
        sources={events: _source("events")},
    )
    nodes, units = manifest["nodes"], manifest["unit_tests"]
    inferred = [
        dbt_tests.test_id(manifest, nodes["test.a"]),
        dbt_tests.test_id(manifest, units["unit_test.a"]),
    ]
    assert inferred == [
        dbt_tests.test_id(manifest, nodes["test.a"], f"{M}.orders"),
        dbt_tests.test_id(manifest, units["unit_test.a"], f"{M}.orders"),
    ]
    assert set(inferred) <= set(_ids(manifest))
    # A singular test reading a model and a source is listed on both.
    with pytest.raises(ValueError, match="resource_id"):
        dbt_tests.test_id(manifest, nodes["test.b"])
