"""`maintain` under `semantic.vendor: slayer` (#600).

What a SLayer layer beside a dbt project gets from every drift axis: a semantic
baseline recording the vendor, the SLayer release and the model format version;
definition drift on models and saved measures; declared keys and declared join
arity re-measured on the grain axis; the models held to the warehouse schema by
SLayer's own `validate-models` rules on the schema axis; and `maintain
reconcile` proposing SLayer's minimal removal as a `semantic slayer` plan. None
of it opens a SLayer datasource or SLayer storage.

Runs on a real DuckDB warehouse with the real `[slayer]` extra, so it skips
without either.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest
import yaml

from exmergo_dex_core.slayer import dependency
from exmergo_dex_core.slayer.dependency import SLAYER_VERSION

if dependency.installed_version() != SLAYER_VERSION:
    pytest.skip(
        f"the [slayer] extra (SLayer {SLAYER_VERSION}) is not installed",
        allow_module_level=True,
    )

duckdb = pytest.importorskip("duckdb")

from exmergo_dex_core.cli import main  # noqa: E402
from exmergo_dex_core.slayer.loader import FORMAT_VERSION  # noqa: E402
from exmergo_dex_core.slayer.removal import apply_removal  # noqa: E402
from exmergo_dex_core.slayer.schema import data_type  # noqa: E402

BASE = "semantics/slayer"
ORDERS = "models/wh/orders.yaml"
CUSTOMERS = "models/wh/customers.yaml"


def _orders(**overrides: Any) -> dict[str, Any]:
    entry: dict[str, Any] = {
        "version": FORMAT_VERSION,
        "name": "orders",
        "sql_table": "demo.main.orders",
        "data_source": "wh",
        "default_time_dimension": "ordered_at",
        "columns": [
            {"name": "order_id", "type": "INT", "primary_key": True},
            {"name": "customer_id", "type": "INT"},
            {"name": "amount", "type": "DOUBLE"},
            {"name": "status", "type": "TEXT"},
            {"name": "ordered_at", "type": "TIMESTAMP"},
        ],
        "measures": [
            {"name": "revenue", "formula": "amount:sum"},
            {"name": "order_count", "formula": "*:count"},
        ],
        "joins": [
            {
                "target_model": "customers",
                "join_pairs": [["customer_id", "id"]],
                "cardinality": "many_to_one",
            }
        ],
    }
    entry.update(overrides)
    return entry


def _customers(**overrides: Any) -> dict[str, Any]:
    entry: dict[str, Any] = {
        "version": FORMAT_VERSION,
        "name": "customers",
        "sql_table": "demo.main.customers",
        "data_source": "wh",
        "columns": [
            {"name": "id", "type": "INT", "primary_key": True},
            {"name": "region", "type": "TEXT"},
        ],
    }
    entry.update(overrides)
    return entry


def _write_model(
    root: Path, name: str, entry: dict[str, Any], comment: str = ""
) -> None:
    path = root / BASE / name
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(comment + yaml.safe_dump(entry, sort_keys=False), encoding="utf-8")


def _sql(root: Path, *statements: str) -> None:
    conn = duckdb.connect(str(root / "demo.duckdb"))
    try:
        for statement in statements:
            conn.execute(statement)
    finally:
        conn.close()


@pytest.fixture
def repo(tmp_path: Path) -> Path:
    """A DuckDB warehouse, SLayer models on it, and a dbt project beside them."""

    _sql(
        tmp_path,
        "CREATE TABLE customers (id INTEGER, region VARCHAR)",
        "INSERT INTO customers VALUES (1, 'north'), (2, 'south'), (3, 'east')",
        "CREATE TABLE orders (order_id INTEGER, customer_id INTEGER, "
        "amount DOUBLE, status VARCHAR, ordered_at TIMESTAMP)",
        "INSERT INTO orders VALUES "
        "(1, 1, 10.0, 'paid', '2026-01-01'), (2, 2, 20.0, 'paid', '2026-01-02'), "
        "(3, 3, 5.0, 'open', '2026-01-03'), (4, 1, 7.5, 'paid', '2026-01-04')",
    )
    _write_model(tmp_path, ORDERS, _orders(), comment="# orders, kept by hand\n")
    _write_model(tmp_path, CUSTOMERS, _customers())
    (tmp_path / "dbt_project.yml").write_text(
        'name: slayer_maintain\nversion: "1.0.0"\nmodel-paths: ["models"]\n',
        encoding="utf-8",
    )
    (tmp_path / "models").mkdir()
    (tmp_path / ".dex").mkdir()
    (tmp_path / ".dex" / "config.yml").write_text(
        "connector: duckdb\n"
        f"duckdb:\n  path: {tmp_path / 'demo.duckdb'}\n"
        "semantic:\n"
        "  vendor: slayer\n"
        "  slayer:\n"
        f"    base_dir: {BASE}\n"
        "    models:\n"
        f"      - {ORDERS}\n"
        f"      - {CUSTOMERS}\n",
        encoding="utf-8",
    )
    return tmp_path


def _cli(root: Path, capsys, *argv: str) -> dict:
    rc = main(["--repo-root", str(root), *argv])
    payload = json.loads(capsys.readouterr().out)
    payload["_exit"] = rc
    return payload


def _codes(payload: dict) -> list[str]:
    return [f["code"] for f in payload["data"]["findings"]]


def _finding(payload: dict, code: str, **match: Any) -> dict:
    found = [
        f
        for f in payload["data"]["findings"]
        if f["code"] == code and all(f.get(k) == v for k, v in match.items())
    ]
    assert len(found) == 1, (code, match, payload["data"]["findings"])
    return found[0]


# --- the baseline ----------------------------------------------------------------


def test_snapshot_pins_the_slayer_layer_with_its_vendor_release_and_format(
    repo: Path, capsys
):
    payload = _cli(repo, capsys, "maintain", "snapshot")

    assert payload["_exit"] == 0, payload
    stored = json.loads((repo / ".dex" / "snapshot.json").read_text())
    layer = stored["semantic_layer"]
    assert layer["vendor"] == "slayer"
    assert layer["vendor_release"] == SLAYER_VERSION
    assert layer["format_version"] == str(FORMAT_VERSION)
    assert {sm["name"] for sm in layer["semantic_models"]} == {"orders", "customers"}
    assert {m["name"] for m in layer["metrics"]} == {
        "orders.revenue",
        "orders.order_count",
    }
    (join,) = layer["relationships"]
    assert join["cardinality"] == "many_to_one"
    assert layer["relationship_cardinality_captured"] is True


def test_check_reports_every_axis_beside_a_dbt_project(repo: Path, capsys):
    _cli(repo, capsys, "maintain", "snapshot")

    payload = _cli(repo, capsys, "maintain", "check")

    assert payload["_exit"] == 0, payload
    assert set(payload["data"]["axes_run"]) >= {"schema", "volume", "grain", "semantic"}
    assert payload["data"]["findings"] == []


# --- semantic drift ---------------------------------------------------------------


def test_a_removed_measure_is_its_own_finding(repo: Path, capsys):
    _cli(repo, capsys, "maintain", "snapshot")
    _write_model(
        repo, ORDERS, _orders(measures=[{"name": "revenue", "formula": "amount:sum"}])
    )

    payload = _cli(repo, capsys, "maintain", "semantic")

    assert payload["_exit"] == 0, payload
    removed = _finding(payload, "definition_removed")
    assert removed["data"] == {"kind": "metric", "name": "orders.order_count"}
    changed = _finding(payload, "definition_changed")
    assert changed["data"]["name"] == "orders"


def test_a_format_change_is_reported_before_any_definition_is_compared(
    repo: Path, capsys
):
    _cli(repo, capsys, "maintain", "snapshot")
    path = repo / ".dex" / "snapshot.json"
    stored = json.loads(path.read_text())
    stored["semantic_layer"]["format_version"] = str(FORMAT_VERSION - 1)
    stored["semantic_layer"]["vendor_release"] = "1.1.0"
    # Every hash different, as an upgrade that changed the model dump would make
    # them: none of it may surface as a changed definition.
    for entry in stored["semantic_layer"]["semantic_models"]:
        entry["content_sha256"] = "0" * 64
    path.write_text(json.dumps(stored))

    payload = _cli(repo, capsys, "maintain", "semantic")

    assert payload["_exit"] == 0, payload
    assert _codes(payload) == ["semantic_format_changed"]
    finding = payload["data"]["findings"][0]
    assert finding["data"]["format_version_before"] == str(FORMAT_VERSION - 1)
    assert finding["data"]["format_version_after"] == str(FORMAT_VERSION)
    assert finding["data"]["vendor_release_before"] == "1.1.0"


def test_a_vendor_change_compares_no_definitions(repo: Path, capsys):
    _cli(repo, capsys, "maintain", "snapshot")
    path = repo / ".dex" / "snapshot.json"
    stored = json.loads(path.read_text())
    stored["semantic_layer"]["vendor"] = "ossie"
    stored["semantic_layer"]["semantic_models"][0]["name"] = "commerce.orders"
    path.write_text(json.dumps(stored))

    payload = _cli(repo, capsys, "maintain", "semantic")

    assert payload["_exit"] == 0, payload
    codes = _codes(payload)
    assert codes == ["semantic_vendor_changed"]


# --- grain drift ------------------------------------------------------------------


def test_a_widened_categorical_column_is_caught(repo: Path, capsys):
    """A SLayer model names its table, not a dbt model, and is re-counted (#912)."""

    assert _cli(repo, capsys, "explore", "map")["_exit"] == 0
    _cli(repo, capsys, "maintain", "snapshot")
    _sql(repo, "INSERT INTO customers VALUES (4, 'west')")

    payload = _cli(repo, capsys, "maintain", "semantic")

    assert payload["_exit"] == 0, payload
    finding = _finding(payload, "dimension_cardinality_changed", column="region")
    assert finding["data"]["semantic_model"] == "customers"
    assert finding["data"]["distinct_after"] == 4


def test_a_declared_primary_key_that_lost_uniqueness_is_caught(repo: Path, capsys):
    _cli(repo, capsys, "maintain", "snapshot")
    _sql(repo, "INSERT INTO orders VALUES (4, 2, 1.0, 'paid', '2026-01-05')")

    payload = _cli(repo, capsys, "maintain", "grain")

    assert payload["_exit"] == 0, payload
    finding = _finding(payload, "declared_grain_not_unique", column="order_id")
    assert finding["identifier"].endswith("orders")
    assert finding["data"]["distinct_count"] == 4
    assert finding["data"]["row_count"] == 5


def test_a_join_fanning_out_past_its_declared_cardinality_is_caught(repo: Path, capsys):
    _cli(repo, capsys, "maintain", "snapshot")
    _sql(repo, "INSERT INTO customers VALUES (1, 'west')")

    payload = _cli(repo, capsys, "maintain", "grain")

    assert payload["_exit"] == 0, payload
    finding = _finding(payload, "join_cardinality_exceeded")
    assert finding["identifier"].endswith("customers")
    assert finding["data"]["declared_cardinality"] == "many_to_one"
    assert finding["data"]["columns"] == ["id"]
    assert finding["data"]["side_model"] == "customers"


def test_a_one_to_many_join_is_checked_on_its_one_side(repo: Path, capsys):
    joins = [
        {
            "target_model": "orders",
            "join_pairs": [["id", "customer_id"]],
            "cardinality": "one_to_many",
        }
    ]
    _write_model(repo, ORDERS, _orders(joins=[]))
    _write_model(repo, CUSTOMERS, _customers(joins=joins))
    _cli(repo, capsys, "maintain", "snapshot")
    _sql(repo, "INSERT INTO customers VALUES (2, 'west')")

    payload = _cli(repo, capsys, "maintain", "grain")

    finding = _finding(payload, "join_cardinality_exceeded")
    assert finding["identifier"].endswith("customers")
    assert finding["data"]["declared_cardinality"] == "many_to_one"


def test_a_join_with_no_declared_cardinality_is_reported_unchecked(repo: Path, capsys):
    joins = [{"target_model": "customers", "join_pairs": [["customer_id", "id"]]}]
    _write_model(repo, ORDERS, _orders(joins=joins))
    _cli(repo, capsys, "maintain", "snapshot")
    _sql(repo, "INSERT INTO customers VALUES (1, 'west')")

    payload = _cli(repo, capsys, "maintain", "grain")

    assert "join_cardinality_exceeded" not in _codes(payload)
    assert any(
        "no cardinality is declared" in w and "fanout was not checked" in w
        for w in payload["warnings"]
    ), payload["warnings"]


# --- schema drift -----------------------------------------------------------------


def test_a_retyped_column_conflicts_with_its_declared_type(repo: Path, capsys):
    _cli(repo, capsys, "maintain", "snapshot")
    _sql(repo, "ALTER TABLE orders ALTER amount TYPE VARCHAR")

    payload = _cli(repo, capsys, "maintain", "schema")

    assert payload["_exit"] == 0, payload
    _finding(payload, "column_retyped", column="amount")
    conflict = _finding(payload, "declared_type_conflict", column="amount")
    assert conflict["data"]["declared_type"] == "DOUBLE"
    assert conflict["data"]["warehouse_type"] == "VARCHAR"
    # SLayer reports a retype and removes nothing: its remedy is the type.
    assert "removal" not in conflict["data"]
    assert conflict["data"]["remedy_kind"] == "set_type"
    # Setting the type alone would leave `revenue` summing a TEXT column, which
    # validates and fails every query, so the remedy names it.
    assert conflict["data"]["breaks_measures"] == [
        {"measure": "revenue", "aggregation": "sum"}
    ]
    assert conflict["data"]["remedy"].startswith("set the column's type to TEXT")
    assert "revenue (sum)" in conflict["data"]["remedy"]


def test_reconcile_proposes_a_retype_as_advisory_and_cuts_nothing(repo: Path, capsys):
    _cli(repo, capsys, "maintain", "snapshot")
    _sql(repo, "ALTER TABLE orders ALTER amount TYPE VARCHAR")
    _cli(repo, capsys, "maintain", "schema")
    before = (repo / BASE / ORDERS).read_text()

    payload = _cli(repo, capsys, "maintain", "reconcile")

    assert payload["_exit"] == 0, payload["errors"]
    proposals = [
        p
        for p in payload["data"]["proposals"]
        if p["finding_code"] == "declared_type_conflict"
    ]
    assert proposals and all(p["kind"] == "advisory" for p in proposals)
    assert "set the column's type to TEXT" in proposals[0]["action"]
    assert "revenue (sum)" in proposals[0]["action"]
    assert "semantic_plan_id" not in payload["data"]
    assert (repo / BASE / ORDERS).read_text() == before


def test_a_column_that_became_a_list_is_a_reingest_conflict(repo: Path, capsys):
    """A list is SLayer's fifth type bucket (#1246): a scalar column the
    warehouse now holds as a list is a re-type SLayer re-ingests, and dex states
    the declaration that leads to, never `slayer ingest` on a file it owns."""

    entry = _orders()
    entry["measures"].append({"name": "statuses", "formula": "status:count_distinct"})
    _write_model(repo, ORDERS, entry)
    _cli(repo, capsys, "maintain", "snapshot")
    _sql(repo, "ALTER TABLE orders ALTER status TYPE VARCHAR[] USING [status]")

    payload = _cli(repo, capsys, "maintain", "schema")

    assert payload["_exit"] == 0, payload
    conflict = _finding(payload, "declared_type_conflict", column="status")
    assert conflict["data"]["declared_type"] == "TEXT"
    assert conflict["data"]["warehouse_type"] == "VARCHAR[]"
    assert conflict["data"]["slayer_type"] == "ARRAY"
    assert conflict["data"]["remedy_kind"] == "reingest"
    assert conflict["data"]["element_type"] == "TEXT"
    # A list aggregates only by count: the distinct count would break.
    assert conflict["data"]["breaks_measures"] == [
        {"measure": "statuses", "aggregation": "count_distinct"}
    ]
    before = (repo / BASE / ORDERS).read_text()

    payload = _cli(repo, capsys, "maintain", "reconcile")

    assert payload["_exit"] == 0, payload["errors"]
    (proposal,) = [
        p
        for p in payload["data"]["proposals"]
        if p["finding_code"] == "declared_type_conflict"
    ]
    assert proposal["kind"] == "advisory"
    assert "`type: ARRAY` with `element_type: TEXT`" in proposal["action"]
    assert "status.value" in proposal["action"]
    assert "statuses (count_distinct)" in proposal["action"]
    assert "semantic slayer update" in proposal["action"]
    assert (repo / BASE / ORDERS).read_text() == before


def test_retyping_joined_column_lists_dependent_measures_in_breaks_measures(
    repo: Path, capsys
):
    """When a joined model column is retyped, dependent measures are listed."""

    _sql(
        repo,
        "ALTER TABLE customers ADD COLUMN score DOUBLE",
        "UPDATE customers SET score = 10.0",
    )
    cust = _customers()
    cust["columns"].append({"name": "score", "type": "DOUBLE"})
    _write_model(repo, CUSTOMERS, cust)

    ord_entry = _orders()
    ord_entry["measures"].append(
        {"name": "customer_score_sum", "formula": "customers.score:sum"}
    )
    _write_model(repo, ORDERS, ord_entry)

    _cli(repo, capsys, "maintain", "snapshot")
    _sql(repo, "ALTER TABLE customers ALTER score TYPE VARCHAR")

    payload = _cli(repo, capsys, "maintain", "schema")

    assert payload["_exit"] == 0, payload
    conflict = _finding(payload, "declared_type_conflict", column="score")
    assert conflict["data"]["semantic_model"] == "customers"
    assert conflict["data"]["breaks_measures"] == [
        {"measure": "orders.customer_score_sum", "aggregation": "sum"}
    ]
    assert "orders.customer_score_sum (sum)" in conflict["data"]["remedy"]


def test_retyping_joined_column_to_list_breaks_dependent_distinct_count(
    repo: Path, capsys
):
    """When a joined column becomes a list, dependent measures are listed."""

    _sql(
        repo,
        "ALTER TABLE customers ADD COLUMN tag VARCHAR",
        "UPDATE customers SET tag = 'vip'",
    )
    cust = _customers()
    cust["columns"].append({"name": "tag", "type": "TEXT"})
    _write_model(repo, CUSTOMERS, cust)

    ord_entry = _orders()
    ord_entry["measures"].append(
        {"name": "customer_tag_count", "formula": "customers.tag:count_distinct"}
    )
    _write_model(repo, ORDERS, ord_entry)

    _cli(repo, capsys, "maintain", "snapshot")
    _sql(repo, "ALTER TABLE customers ALTER tag TYPE VARCHAR[] USING [tag]")

    payload = _cli(repo, capsys, "maintain", "schema")

    assert payload["_exit"] == 0, payload
    conflict = _finding(payload, "declared_type_conflict", column="tag")
    assert conflict["data"]["semantic_model"] == "customers"
    assert conflict["data"]["slayer_type"] == "ARRAY"
    assert conflict["data"]["breaks_measures"] == [
        {"measure": "orders.customer_tag_count", "aggregation": "count_distinct"}
    ]
    assert "orders.customer_tag_count (count_distinct)" in conflict["data"]["remedy"]


def test_retyping_joined_column_breaks_expanded_named_measure(repo: Path, capsys):
    """When a joined column changes type, expanded named measures are listed."""

    _sql(
        repo,
        "ALTER TABLE customers ADD COLUMN score DOUBLE",
        "UPDATE customers SET score = 10.0",
    )
    cust = _customers()
    cust["columns"].append({"name": "score", "type": "DOUBLE"})
    cust.setdefault("measures", []).append(
        {"name": "cust_score", "formula": "score:sum"}
    )
    _write_model(repo, CUSTOMERS, cust)

    ord_entry = _orders()
    ord_entry["measures"].append(
        {"name": "expanded_score", "formula": "sum(customers.cust_score)"}
    )
    _write_model(repo, ORDERS, ord_entry)

    _cli(repo, capsys, "maintain", "snapshot")
    _sql(repo, "ALTER TABLE customers ALTER score TYPE VARCHAR")

    payload = _cli(repo, capsys, "maintain", "schema")

    assert payload["_exit"] == 0, payload
    conflict = _finding(payload, "declared_type_conflict", column="score")
    assert conflict["data"]["semantic_model"] == "customers"
    assert conflict["data"]["breaks_measures"] == [
        {"measure": "orders.expanded_score", "aggregation": "sum"},
        {"measure": "cust_score", "aggregation": "sum"},
    ]
    assert "cust_score (sum)" in conflict["data"]["remedy"]
    assert "orders.expanded_score (sum)" in conflict["data"]["remedy"]


def test_a_dropped_source_column_still_declared_is_caught(repo: Path, capsys):
    _cli(repo, capsys, "maintain", "snapshot")
    _sql(repo, "ALTER TABLE orders DROP COLUMN status")

    payload = _cli(repo, capsys, "maintain", "schema")

    assert payload["_exit"] == 0, payload
    _finding(payload, "column_dropped", column="status")
    missing = _finding(payload, "declared_column_missing", column="status")
    assert missing["data"]["semantic_model"] == "orders"
    assert missing["data"]["model_file"] == ORDERS


def test_a_dropped_join_column_takes_the_join_with_it(repo: Path, capsys):
    _cli(repo, capsys, "maintain", "snapshot")
    _sql(repo, "ALTER TABLE orders DROP COLUMN customer_id")

    payload = _cli(repo, capsys, "maintain", "schema")

    missing = _finding(payload, "declared_column_missing", column="customer_id")
    (edge,) = missing["data"]["removal"]["joins"]
    assert edge["target_model"] == "customers"


def test_a_vanished_table_is_a_whole_model_finding(repo: Path, capsys):
    _cli(repo, capsys, "maintain", "snapshot")
    _sql(repo, "DROP TABLE customers")

    payload = _cli(repo, capsys, "maintain", "schema")

    gone = _finding(payload, "declared_relation_missing")
    assert gone["data"]["semantic_model"] == "customers"
    assert gone["data"]["removal"] == {"whole_model": True}
    # orders loses its join to the model SLayer would drop.
    cascaded = _finding(payload, "declared_dependency_dropped")
    assert cascaded["data"]["semantic_model"] == "orders"


def test_check_carries_the_declared_schema_findings(repo: Path, capsys):
    _cli(repo, capsys, "maintain", "snapshot")
    _sql(repo, "ALTER TABLE orders DROP COLUMN status")

    payload = _cli(repo, capsys, "maintain", "check")

    _finding(payload, "declared_column_missing", column="status")


# --- reconcile --------------------------------------------------------------------


def test_reconcile_plans_the_removal_through_semantic_slayer(repo: Path, capsys):
    _cli(repo, capsys, "maintain", "snapshot")
    _sql(repo, "ALTER TABLE orders DROP COLUMN status")
    _cli(repo, capsys, "maintain", "schema")
    before = (repo / BASE / ORDERS).read_text()

    payload = _cli(repo, capsys, "maintain", "reconcile")

    assert payload["_exit"] == 0, payload
    plan_id = payload["data"]["semantic_plan_id"]
    proposal = next(
        p
        for p in payload["data"]["proposals"]
        if p["finding_code"] == "declared_column_missing"
    )
    assert proposal["kind"] == "mechanical"
    assert proposal["paths"] == [ORDERS]
    # Nothing is written until apply.
    assert (repo / BASE / ORDERS).read_text() == before

    applied = _cli(repo, capsys, "transform", "apply", plan_id)

    assert applied["_exit"] == 0, applied
    after = (repo / BASE / ORDERS).read_text()
    assert after.startswith("# orders, kept by hand\n")
    assert [c["name"] for c in yaml.safe_load(after)["columns"]] == [
        "order_id",
        "customer_id",
        "amount",
        "ordered_at",
    ]
    # The only lines that went are the column's own.
    assert len(before.splitlines()) - len(after.splitlines()) == 2


def test_a_selected_finding_plans_its_model_and_names_what_that_answers(
    repo: Path, capsys
):
    """SLayer computes one removal per model, so a second finding on the model is
    answered by the same edit, and one on another model is left out (#2048)."""

    _cli(repo, capsys, "maintain", "snapshot")
    _sql(
        repo,
        "ALTER TABLE orders DROP COLUMN status",
        "ALTER TABLE orders DROP COLUMN amount",
        "ALTER TABLE customers DROP COLUMN region",
    )
    found = {
        f["column"]: f["finding_id"]
        for f in _cli(repo, capsys, "maintain", "schema")["data"]["findings"]
        if f["code"] == "declared_column_missing"
    }

    data = _cli(repo, capsys, "maintain", "reconcile", "--finding", found["status"])[
        "data"
    ]

    assert data["selection"]["also_answered"] == [found["amount"]]
    assert data["selection"]["shared_files"] == []
    assert data["answers"] == [
        {
            "plan_id": data["semantic_plan_id"],
            "paths": [ORDERS],
            "finding_ids": [found["status"], found["amount"]],
        }
    ]


def test_reconcile_never_removes_a_whole_model(repo: Path, capsys):
    _cli(repo, capsys, "maintain", "snapshot")
    _sql(repo, "DROP TABLE customers")
    _cli(repo, capsys, "maintain", "schema")

    payload = _cli(repo, capsys, "maintain", "reconcile")

    by_code = {p["finding_code"]: p for p in payload["data"]["proposals"]}
    assert by_code["declared_relation_missing"]["kind"] == "advisory"
    # orders' join to customers is a mechanical removal, and validates: the set
    # it leaves still holds customers, so the edit stands on its own.
    assert by_code["declared_dependency_dropped"]["kind"] == "mechanical"
    assert "semantic_plan_id" in payload["data"]


# --- nothing SLayer-side is opened ------------------------------------------------


def test_no_maintain_path_opens_a_slayer_datasource_or_storage(
    repo: Path, capsys, monkeypatch
):
    import slayer.engine.schema_drift as schema_drift
    import slayer.sql.engine_factory as engine_factory
    import slayer.storage.yaml_storage as yaml_storage

    def refuse(*_args: Any, **_kwargs: Any) -> None:
        raise AssertionError("maintain opened SLayer storage or a datasource")

    monkeypatch.setattr(yaml_storage.YAMLStorage, "__init__", refuse)
    monkeypatch.setattr(engine_factory, "get_engine", refuse)
    for name in (
        "validate_datasource",
        "_live_schema_for_datasource",
        "_live_schema_refs",
    ):
        monkeypatch.setattr(schema_drift, name, refuse)

    assert _cli(repo, capsys, "maintain", "snapshot")["_exit"] == 0
    _sql(
        repo,
        "ALTER TABLE orders DROP COLUMN status",
        "INSERT INTO customers VALUES (1, 'west')",
    )
    for argv in (
        ("maintain", "check"),
        ("maintain", "schema"),
        ("maintain", "grain"),
        ("maintain", "semantic"),
        ("maintain", "volume"),
        ("maintain", "reconcile"),
    ):
        payload = _cli(repo, capsys, *argv)
        assert payload["_exit"] == 0, (argv, payload)


# --- the pieces -------------------------------------------------------------------


@pytest.mark.parametrize(
    ("spelled", "expected"),
    [
        ("INTEGER", "INT"),
        ("BIGINT", "INT"),
        ("INT64", "INT"),
        ("NUMBER(38,0)", "DOUBLE"),
        ("DECIMAL(10,2)", "DOUBLE"),
        ("double precision", "DOUBLE"),
        ("VARCHAR", "TEXT"),
        ("character varying", "TEXT"),
        ("STRING", "TEXT"),
        ("BOOLEAN", "BOOLEAN"),
        ("DATE", "DATE"),
        ("TIMESTAMP WITH TIME ZONE", "TIMESTAMP"),
        ("TIMESTAMP_NTZ", "TIMESTAMP"),
        ("DATETIME", "TIMESTAMP"),
        ("INTERVAL", None),
        ("JSON", None),
        ("STRUCT(a INTEGER)", None),
        # A list of anything is SLayer's ARRAY (#1246), whatever its element,
        # on every connector's spelling of one; Redshift's SUPER is a document.
        ("INTEGER[]", "ARRAY"),
        ("text[]", "ARRAY"),
        ("STRUCT(a INTEGER)[]", "ARRAY"),
        ("ARRAY<STRING>", "ARRAY"),
        ("ARRAY", "ARRAY"),
        ("array(varchar)", "ARRAY"),
        ("SUPER", None),
        ("GEOGRAPHY", None),
        ("", None),
    ],
)
def test_a_connector_type_maps_to_slayer_only_when_unambiguous(spelled, expected):
    mapped = data_type(spelled)
    assert (mapped.value if mapped is not None else None) == expected


def test_a_removal_cuts_only_the_entries_it_names():
    text = (
        "# kept\n"
        "name: orders\n"
        "columns:\n"
        "- name: a  # first\n"
        "  type: INT\n"
        "\n"
        "- name: b\n"
        "  type: TEXT\n"
        "measures:\n"
        "  - name: m\n"
        "    formula: a:sum\n"
    )

    edited = apply_removal(text, {"columns": ["b"], "measures": ["m"]})

    assert edited == (
        "# kept\n"
        "name: orders\n"
        "columns:\n"
        "- name: a  # first\n"
        "  type: INT\n"
        "\n"
        "measures: []\n"
    )


def test_a_removal_it_cannot_place_is_not_offered():
    flow = "name: orders\ncolumns: [{name: a}, {name: b}]\n"

    assert apply_removal(flow, {"columns": ["b"]}) is None


def test_a_join_is_matched_by_target_and_pairs():
    text = (
        "joins:\n"
        "- target_model: customers\n"
        "  join_pairs:\n"
        "  - [customer_id, id]\n"
        "- target_model: customers\n"
        "  name: billing\n"
        "  join_pairs:\n"
        "  - [billing_id, id]\n"
    )
    edge = {
        "target_model": "customers",
        "name": None,
        "join_pairs": [["billing_id", "id"]],
    }

    edited = apply_removal(text, {"joins": [edge]})

    assert yaml.safe_load(edited) == {
        "joins": [{"target_model": "customers", "join_pairs": [["customer_id", "id"]]}]
    }


# --- declaration drift on the native layer (#995) -----------------------------


def _declared_orders(
    excludes: tuple[str, ...] = ("test",), *, restated: bool = False, **overrides: Any
) -> dict[str, Any]:
    """The orders model declaring its population and a column's unit in
    ``meta.dex``. ``restated`` writes the same declaration with its keys and
    filter values reordered."""

    population: dict[str, Any] = {
        "rule": "Orders a customer placed.",
        "filters": [{"column": "status", "excludes": list(excludes)}],
    }
    if restated:
        population = {
            "filters": [
                {"excludes": sorted(excludes, reverse=True), "column": "status"}
            ],
            "rule": "Orders  a customer\nplaced.",
        }
    entry = _orders(meta={"dex": {"population": population}}, **overrides)
    for column in entry["columns"]:
        if column["name"] == "amount":
            column["meta"] = {"dex": {"unit": "currency:USD", "additivity": "additive"}}
    return entry


def _declarations(payload: dict) -> list[dict]:
    """The declaration findings of a drift payload, in ranked order."""

    return [
        f for f in payload["data"]["findings"] if f["code"].startswith("declaration_")
    ]


def test_a_changed_population_in_meta_dex_is_high_severity_drift(repo: Path, capsys):
    _write_model(repo, ORDERS, _declared_orders())
    _cli(repo, capsys, "maintain", "snapshot")
    _write_model(repo, ORDERS, _declared_orders(("test", "open")))

    payload = _cli(repo, capsys, "maintain", "semantic")

    assert payload["_exit"] == 0, payload
    [finding] = _declarations(payload)
    assert finding["code"] == "declaration_changed"
    assert (finding["identifier"], finding["severity"]) == ("orders", "high")
    assert finding["data"]["field"] == "population"
    # Beside a dbt project, the native layer's status rides under its own key.
    status = payload["data"]["declaration_drift"]
    assert status["checked"] is True
    assert status["semantic_layer"]["checked"] is True
    assert status["semantic_layer"]["vendor"] == "slayer"


def test_a_restated_meta_dex_block_is_not_drift(repo: Path, capsys):
    _write_model(repo, ORDERS, _declared_orders(("test", "open")))
    _cli(repo, capsys, "maintain", "snapshot")
    _write_model(repo, ORDERS, _declared_orders(("test", "open"), restated=True))

    payload = _cli(repo, capsys, "maintain", "semantic")

    assert payload["_exit"] == 0, payload
    assert _declarations(payload) == []
    assert payload["data"]["declaration_drift"]["checked"] is True


def test_a_changed_unit_names_the_column(repo: Path, capsys):
    _write_model(repo, ORDERS, _declared_orders())
    _cli(repo, capsys, "maintain", "snapshot")
    entry = _declared_orders()
    entry["columns"][2]["meta"]["dex"]["unit"] = "currency:EUR"
    _write_model(repo, ORDERS, entry)

    payload = _cli(repo, capsys, "maintain", "semantic")

    [finding] = _declarations(payload)
    assert finding["column"] == "amount"
    assert (finding["data"]["field"], finding["severity"]) == ("unit", "high")


def test_a_pre_declaration_baseline_is_unchecked_until_project_only(repo: Path, capsys):
    """A baseline with no native declarations is unchecked, never clean, until a
    project-only snapshot baselines them.
    """

    _write_model(repo, ORDERS, _declared_orders())
    _cli(repo, capsys, "maintain", "snapshot")
    path = repo / ".dex" / "snapshot.json"
    stored = json.loads(path.read_text())
    del stored["semantic_layer"]["declarations"]
    path.write_text(json.dumps(stored))

    payload = _cli(repo, capsys, "maintain", "semantic")

    status = payload["data"]["declaration_drift"]
    assert status["checked"] is False
    assert status["semantic_layer"]["checked"] is False
    assert "before the semantic layer's declarations" in status["reason"]
    assert any(
        w.startswith("declaration drift was not checked") for w in payload["warnings"]
    )

    assert _cli(repo, capsys, "maintain", "snapshot", "--project-only")["_exit"] == 0
    payload = _cli(repo, capsys, "maintain", "semantic")
    assert payload["data"]["declaration_drift"]["checked"] is True
    assert _declarations(payload) == []


def test_one_slayer_definition_advances_with_its_declaration(repo: Path, capsys):
    """The baseline accepts one model's edit and still reports the other's (#2049)."""

    _cli(repo, capsys, "maintain", "snapshot")
    for name in ("orders", "customers"):
        [path] = [p for p in repo.rglob(f"{name}.y*ml") if ".dex" not in p.parts]
        path.write_text(path.read_text() + "description: reworded\n")
    ids = {
        f["data"]["name"]: f["finding_id"]
        for f in _cli(repo, capsys, "maintain", "check")["data"]["findings"]
        if f["code"] == "definition_changed"
    }
    edited, other = ids["orders"], ids["customers"]

    # The relation under a definition is another part of the baseline.
    table = _cli(repo, capsys, "maintain", "snapshot", "--relation", "orders")
    assert table["data"]["advance"]["accepted_findings"] == []
    assert table["data"]["advance"]["still_reported"] == []

    advance = _cli(repo, capsys, "maintain", "snapshot", "--finding", edited)["data"][
        "advance"
    ]
    assert advance["accepted_findings"] == [edited]
    assert [(p["kind"], p["name"]) for p in advance["advanced"]] == [
        ("definition", "orders")
    ]
    left = {
        f["finding_id"]
        for f in _cli(repo, capsys, "maintain", "check")["data"]["findings"]
    }
    assert edited not in left and other in left
