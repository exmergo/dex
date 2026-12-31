"""A key under ``meta.dex`` that nothing reads is named (#2206).

``maintain verify`` warns about each one and ``maintain coverage`` lists the
same keys in its declarations section, by file, resource, column and key,
never the value. Nothing is refused. A ``freshness`` or ``not_future`` block
the schema refuses is an ``unchecked`` record with a reason code, and no
finding, as an unreadable ``raw_log`` is.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

from exmergo_dex_core.maintain import declaration_keys as keys_mod
from exmergo_dex_core.maintain import declared_facts as facts_mod
from exmergo_dex_core.maintain.coverage_declarations import declarations
from exmergo_dex_core.semantic_declarations import COLUMN_FIELDS, MODEL_FIELDS

PROJECT = "shop"
SENTINEL = "ZQ7X_SENTINEL_VALUE"


def _dex(block: dict) -> dict:
    return {"config": {"meta": {"dex": block}}}


def _model(name: str = "fct_orders", *, dex=None, columns=None, reads=()) -> dict:
    cols: dict[str, Any] = {}
    for column, col_dex in (columns or {}).items():
        entry: dict[str, Any] = {"name": column}
        if col_dex is not None:
            entry.update(_dex(col_dex))
        cols[column] = entry
    node: dict[str, Any] = {
        "resource_type": "model",
        "name": name,
        "package_name": PROJECT,
        "original_file_path": f"models/{name}.sql",
        "patch_path": f"{PROJECT}://models/{name}.yml",
        "config": {"materialized": "table", "enabled": True},
        "columns": cols,
        "depends_on": {"nodes": list(reads)},
    }
    if dex is not None:
        node["config"]["meta"] = {"dex": dex}
    return node


def _source(*, dex=None, columns=None) -> dict:
    cols: dict[str, Any] = {}
    for column, col_dex in (columns or {}).items():
        entry: dict[str, Any] = {"name": column}
        if col_dex is not None:
            entry.update(_dex(col_dex))
        cols[column] = entry
    node: dict[str, Any] = {
        "resource_type": "source",
        "source_name": "shop_raw",
        "name": "orders",
        "package_name": PROJECT,
        "original_file_path": "models/_sources.yml",
        "config": {"enabled": True},
        "columns": cols,
    }
    if dex is not None:
        node["config"]["meta"] = {"dex": dex}
    return node


def _manifest(**overrides: Any) -> dict:
    manifest: dict[str, Any] = {
        "metadata": {"project_name": PROJECT},
        "nodes": {},
        "sources": {},
        "metrics": {},
    }
    manifest.update(overrides)
    return manifest


def _shop_manifest() -> dict:
    """The issue's project: a misspelt ``raw_lgo`` on a source table and a
    ``not_future`` on a source column, beside the same key where it is read
    on a model's time column."""

    return _manifest(
        nodes={
            f"model.{PROJECT}.fct_orders": _model(
                columns={
                    "ordered_at": {"role": "time", "not_future": True},
                    "payload": {"payload": True},
                },
                reads=[f"source.{PROJECT}.shop_raw.orders"],
            )
        },
        sources={
            f"source.{PROJECT}.shop_raw.orders": _source(
                dex={"raw_lgo": {"key": SENTINEL}},
                columns={"loaded_at": {"not_future": True}},
            )
        },
    )


def test_a_misspelt_key_on_a_source_table_is_named() -> None:
    records = keys_mod.unread_keys(_shop_manifest())
    [record] = [r for r in records if r["key"] == "raw_lgo"]
    assert record == {
        "resource": "shop_raw.orders",
        "resource_type": "source",
        "placement": "source_table",
        "key": "raw_lgo",
        "file": "models/_sources.yml",
    }
    warning = keys_mod.warning(record)
    assert "models/_sources.yml" in warning
    assert "shop_raw.orders" in warning
    assert "meta.dex.raw_lgo" in warning
    assert SENTINEL not in warning
    assert SENTINEL not in json.dumps(records)


def test_not_future_on_a_source_column_is_unread_and_on_a_model_is_not() -> None:
    records = keys_mod.unread_keys(_shop_manifest())
    assert [
        (r["placement"], r["resource"], r.get("column"), r["key"]) for r in records
    ] == [
        ("source_table", "shop_raw.orders", None, "raw_lgo"),
        ("source_column", "shop_raw.orders", "loaded_at", "not_future"),
    ]


def test_coverage_lists_the_same_keys_values_free() -> None:
    manifest = _shop_manifest()
    selected = {f"model.{PROJECT}.fct_orders"}
    for values_free in (False, True):
        out = declarations(manifest, selected=selected, values_free=values_free)
        assert [r["key"] for r in out["unread_keys"]] == ["raw_lgo", "not_future"]
        assert out["summary"]["unread_keys"] == 2
        assert SENTINEL not in json.dumps(out)


def test_every_known_key_where_it_is_read_gives_no_warning() -> None:
    """Each declaration field, ``raw_log``, ``payload``, a metric ``limit``
    and every marker Dex renders on a test it wrote."""

    from exmergo_dex_core.transform.claims import CLAIM_KEY
    from exmergo_dex_core.transform.monitors import MARKER

    assert set(MODEL_FIELDS) <= keys_mod.KNOWN_KEYS["model"]
    assert set(COLUMN_FIELDS) <= keys_mod.KNOWN_KEYS["model_column"]
    assert keys_mod.KNOWN_KEYS["test"] == {CLAIM_KEY, MARKER}

    model_dex = dict.fromkeys(MODEL_FIELDS, "x")
    column_dex = dict.fromkeys(COLUMN_FIELDS, "x")
    column_dex["payload"] = True
    manifest = _manifest(
        nodes={
            f"model.{PROJECT}.fct_orders": _model(
                dex=model_dex, columns={"ordered_at": column_dex}
            ),
            f"test.{PROJECT}.unique_fct_orders_order_id.abc": {
                "resource_type": "test",
                "name": "unique_fct_orders_order_id",
                "package_name": PROJECT,
                "attached_node": f"model.{PROJECT}.fct_orders",
                "original_file_path": "models/fct_orders.yml",
                **_dex({CLAIM_KEY: "abc123", MARKER: {"vendor": "elementary"}}),
            },
        },
        sources={
            f"source.{PROJECT}.shop_raw.orders": _source(
                dex={"raw_log": {"key": ["id"]}},
                columns={"payload": {"payload": {"depth": 4}}},
            )
        },
        metrics={
            f"metric.{PROJECT}.revenue": {
                "resource_type": "metric",
                "name": "revenue",
                "package_name": PROJECT,
                "original_file_path": "models/semantic.yml",
                **_dex({"limit": {"max": 1, "period": "all"}}),
            }
        },
    )
    assert keys_mod.unread_keys(manifest) == []


def test_a_key_known_elsewhere_is_unread_at_this_placement() -> None:
    manifest = _manifest(
        nodes={
            f"model.{PROJECT}.fct_orders": _model(
                dex={"raw_log": {}, "limit": {}, "grainn": ["id"]},
                columns={"amount": {"grain": ["id"], "limt": 1}},
            )
        },
        metrics={
            f"metric.{PROJECT}.revenue": {
                "resource_type": "metric",
                "name": "revenue",
                "package_name": PROJECT,
                "original_file_path": "models/semantic.yml",
                **_dex({"limt": {"max": 1}, "unit": "count"}),
            }
        },
    )
    assert [
        (r["placement"], r.get("column"), r["key"])
        for r in keys_mod.unread_keys(manifest)
    ] == [
        ("model", None, "grainn"),
        ("model", None, "limit"),
        ("model", None, "raw_log"),
        ("model_column", "amount", "grain"),
        ("model_column", "amount", "limt"),
        ("metric", None, "limt"),
        ("metric", None, "unit"),
    ]


def test_scope_names_a_resource_and_a_source_a_named_model_reads() -> None:
    manifest = _shop_manifest()
    assert keys_mod.unread_keys(manifest, scope={"fct_orders"}) == (
        keys_mod.unread_keys(manifest)
    )
    assert keys_mod.unread_keys(manifest, scope={"shop_raw.orders"}) == (
        keys_mod.unread_keys(manifest)
    )
    assert keys_mod.unread_keys(manifest, scope={"unrelated"}) == []


def test_a_package_or_disabled_resource_is_not_named() -> None:
    package_model = _model("helper", dex={"grainn": ["id"]})
    package_model["package_name"] = "helpers"
    disabled = _model("old", dex={"grainn": ["id"]})
    disabled["config"]["enabled"] = False
    manifest = _manifest(
        nodes={
            "model.helpers.helper": package_model,
            f"model.{PROJECT}.old": disabled,
        }
    )
    assert keys_mod.unread_keys(manifest) == []


# --- a freshness / not_future block that cannot be read ---------------------


def _run_facts(tmp_path: Path, columns: dict[str, dict]):
    duckdb = pytest.importorskip("duckdb")
    from exmergo_dex_core.adapters.duckdb import DuckDBAdapter

    node = _model("fct", columns=columns)
    node["relation_name"] = '"warehouse"."main"."fct"'
    target = tmp_path / "target"
    target.mkdir(parents=True, exist_ok=True)
    (target / "manifest.json").write_text(
        json.dumps({"nodes": {f"model.{PROJECT}.fct": node}}), encoding="utf-8"
    )
    path = tmp_path / "warehouse.duckdb"
    conn = duckdb.connect(str(path))
    conn.execute("create table fct as select current_timestamp as loaded_at")
    conn.close()
    adapter = DuckDBAdapter(path)
    try:
        models, notes = facts_mod.plan(tmp_path)
        assert notes == []
        live = [meta.identifier for meta in adapter.list_objects()]
        prepared = facts_mod.prepare(adapter, models, live)
        return facts_mod.findings(adapter, prepared)
    finally:
        adapter.close()


def test_freshness_with_a_typo_inside_is_unchecked_and_no_finding(
    tmp_path: Path,
) -> None:
    result = _run_facts(
        tmp_path,
        {"loaded_at": {"role": "time", "freshness": {"max_lagg": "6h"}}},
    )
    assert result.findings == []
    [record] = result.freshness
    assert record["status"] == "unchecked"
    assert record["reason_code"] == "invalid_declaration"
    assert record["model"] == "fct" and record["column"] == "loaded_at"
    assert "freshness.max_lagg" in record["reason"]
    assert "freshness" in result.suppressed


def test_a_not_future_the_schema_refuses_is_unchecked_and_no_finding(
    tmp_path: Path,
) -> None:
    result = _run_facts(
        tmp_path,
        {"loaded_at": {"role": "time", "not_future": {"toleranse": "5m"}}},
    )
    assert result.findings == []
    [record] = result.not_future
    assert record["status"] == "unchecked"
    assert record["reason_code"] == "invalid_declaration"
    assert "not_future.toleranse" in record["reason"]
    assert "not_future" in result.suppressed


def test_a_readable_block_beside_an_unreadable_one_still_judges(
    tmp_path: Path,
) -> None:
    result = _run_facts(
        tmp_path,
        {
            "loaded_at": {
                "role": "time",
                "freshness": {"max_lag": "6h", "basis": "capture"},
                "not_future": {"timezone": "Not/AZone"},
            }
        },
    )
    assert result.findings == []
    [freshness] = result.freshness
    assert freshness["status"] == "satisfied"
    [not_future] = result.not_future
    assert not_future["status"] == "unchecked"
    assert not_future["reason_code"] == "invalid_declaration"


# --- end to end through the CLI ----------------------------------------------


@pytest.fixture
def _assume_the_project_compiles(monkeypatch: pytest.MonkeyPatch):
    import exmergo_dex_core.maintain.verify as verify_mod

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


def test_verify_warns_and_the_findings_and_exit_code_are_unchanged(
    maintain_repo, _assume_the_project_compiles
) -> None:
    project = maintain_repo.project_dir
    model = _model(
        "stg_orders",
        columns={
            "order_id": {"role": "key"},
            "customer_id": None,
            "amount": None,
            "status": None,
            "ordered_at": {
                "role": "time",
                "freshness": {"max_lagg": "6h"},
                "not_future": {"toleranse": "5m"},
            },
        },
        reads=["source.maintain_test.main.orders"],
    )
    model["package_name"] = "maintain_test"
    model["relation_name"] = '"warehouse"."main"."stg_orders"'
    source = _source(
        dex={"raw_lgo": {"key": SENTINEL}},
        columns={"ordered_at": {"not_future": True}},
    )
    source["source_name"] = "main"
    source["package_name"] = "maintain_test"
    manifest = {
        "metadata": {"project_name": "maintain_test"},
        "nodes": {"model.maintain_test.stg_orders": model},
        "sources": {"source.maintain_test.main.orders": source},
        "metrics": {},
    }
    target = project / "target"
    target.mkdir(parents=True, exist_ok=True)
    (target / "manifest.json").write_text(json.dumps(manifest), encoding="utf-8")
    (target / "run_results.json").write_text(
        json.dumps({"results": []}), encoding="utf-8"
    )

    rc, payload = maintain_repo.dex("maintain", "verify")
    assert rc == 0 and payload["status"] == "ok", payload
    data = payload["data"]
    assert [r["key"] for r in data["unread_declaration_keys"]] == [
        "raw_lgo",
        "not_future",
    ]
    warnings = payload["warnings"]
    assert any("meta.dex.raw_lgo" in w and "main.orders" in w for w in warnings)
    assert any(
        "meta.dex.not_future" in w and "main.orders.ordered_at" in w for w in warnings
    )
    assert SENTINEL not in json.dumps(payload)
    # No finding for the unread keys or the unreadable blocks.
    codes = [f["code"] for f in data["findings"]]
    assert "freshness_exceeded" not in codes
    assert "future_values" not in codes
    [freshness] = data["freshness"]
    assert freshness["status"] == "unchecked"
    assert freshness["reason_code"] == "invalid_declaration"
    [not_future] = data["not_future"]
    assert not_future["status"] == "unchecked"
    assert not_future["reason_code"] == "invalid_declaration"
