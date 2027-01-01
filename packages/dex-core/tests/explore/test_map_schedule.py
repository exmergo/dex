"""`explore map` carries when each object runs, from `dex_schedule.yml` (#1750)."""

from __future__ import annotations

import json
import sys
from pathlib import Path

import pytest

from exmergo_dex_core.cli import main
from exmergo_dex_core.values_free_conformance import _unknown_paths

_SCHEDULE = """\
version: 1
entries:
  - model: fct_orders
    trigger: on_cron
    cron: "0 5 * * *"
    tz: Europe/Rome
    freshness:
      kind: materialized_by
      deadline_cron: "0 7 * * *"
      lower_bound_delta: 2h
    evidence: {kind: declaration, field: freshness.deadline, basis: capture}
  - model: dim_customers
    trigger: downstream
    evidence: {kind: consumer}
  - source: shop.payments
    trigger: observation
    probe: {rung: metadata, column: loaded_at}
    evidence: {kind: declaration, field: loaded_at_field}
  - model: gone_model
    trigger: none
"""

_ORDERS = {
    "trigger": "on_cron",
    "cron": "0 5 * * *",
    "tz": "Europe/Rome",
    "freshness": "materialized_by",
    "evidence": {
        "kind": "declaration",
        "field": "freshness.deadline",
        "basis": "capture",
    },
}


def _model(name: str, table: str, **extra: object) -> tuple[str, dict]:
    version = extra.get("version")
    unique_id = f"model.shop.{name}" + (f".v{version}" if version else "")
    return unique_id, {
        "resource_type": "model",
        "unique_id": unique_id,
        "name": name,
        "package_name": "shop",
        "relation_name": f'"wh"."main"."{table}"',
        "original_file_path": f"models/{name}.sql",
        "path": f"{name}.sql",
        "config": {"materialized": "table"},
        "columns": {},
        "depends_on": {"nodes": []},
        **extra,
    }


def _manifest() -> dict:
    versions = [
        _model("dim_customers", f"dim_customers_v{v}", version=v, latest_version=2)
        for v in (1, 2)
    ]
    return {
        "metadata": {"project_name": "shop", "adapter_type": "duckdb"},
        "nodes": dict([_model("fct_orders", "fct_orders"), *versions]),
        "sources": {
            "source.shop.shop.payments": {
                "resource_type": "source",
                "unique_id": "source.shop.shop.payments",
                "source_name": "shop",
                "name": "payments",
                "package_name": "shop",
                "relation_name": '"wh"."main"."payments"',
                "original_file_path": "models/sources.yml",
                "columns": {},
                "config": {},
            }
        },
    }


@pytest.fixture
def repo(tmp_path: Path) -> Path:
    duckdb = pytest.importorskip("duckdb")
    conn = duckdb.connect(str(tmp_path / "wh.duckdb"))
    for table in (
        "fct_orders",
        "dim_customers_v1",
        "dim_customers_v2",
        "payments",
        "by_hand",
    ):
        conn.execute(f"CREATE TABLE {table} AS SELECT range AS id FROM range(5)")  # noqa: S608
    conn.close()
    root = tmp_path / "repo"
    (root / "models").mkdir(parents=True)
    (root / "models" / "fct_orders.sql").write_text("select 1 as id\n", "utf-8")
    (root / "dbt_project.yml").write_text(
        'name: shop\nversion: "1.0.0"\nmodel-paths: ["models"]\n', encoding="utf-8"
    )
    (root / "target").mkdir()
    (root / "target" / "manifest.json").write_text(json.dumps(_manifest()), "utf-8")
    (root / ".dex").mkdir()
    (root / ".dex" / "config.yml").write_text(
        "orchestration:\n  vendor: dagster\n  path: orchestration\n", encoding="utf-8"
    )
    (root / "orchestration").mkdir()
    (root / "orchestration" / "dex_schedule.yml").write_text(_SCHEDULE, "utf-8")
    return root


def _map(repo: Path, capsys, *extra: str) -> dict:
    db = repo.parent / "wh.duckdb"
    argv = ["explore", "map", "--path", str(db), "--repo-root", str(repo), *extra]
    assert main(argv) == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload["status"] == "ok", payload
    return payload


def _schedules(payload: dict) -> dict[str, dict]:
    return {
        o["identifier"].rpartition(".")[2]: o["schedule"]
        for o in payload["data"]["objects"]
        if "schedule" in o
    }


def _said(payload: dict, channel: str) -> list[str]:
    lines = (payload["data"] if channel == "notes" else payload).get(channel, [])
    return [line for line in lines if "dex_schedule.yml" in line]


def test_each_object_carries_its_entry(repo, capsys):
    payload = _map(repo, capsys, "--use-project")
    assert not _said(payload, "warnings")
    # `gone_model` matches nothing, and the others do.
    assert not _said(payload, "notes")
    assert _schedules(payload) == {
        "fct_orders": _ORDERS,
        # A bare name is the version an unversioned ref() reads.
        "dim_customers_v2": {
            "trigger": "downstream",
            "evidence": {"kind": "consumer"},
        },
        "payments": {
            "trigger": "observation",
            "probe": "metadata",
            "evidence": {"kind": "declaration", "field": "loaded_at_field"},
        },
    }


def test_the_schedule_adds_nothing_else(repo, capsys):
    with_schedule = _map(repo, capsys, "--use-project")
    (repo / "orchestration" / "dex_schedule.yml").unlink()
    without = _map(repo, capsys, "--use-project")
    assert _schedules(without) == {}
    for shown in with_schedule["data"]["objects"]:
        shown.pop("schedule", None)
    assert with_schedule["data"]["objects"] == without["data"]["objects"]
    assert with_schedule.get("warnings") == without.get("warnings")


@pytest.mark.parametrize("off", ["project", "orchestration"])
def test_no_schedule_unless_both_are_read(repo, capsys, off):
    if off == "orchestration":
        (repo / ".dex" / "config.yml").write_text("{}\n", encoding="utf-8")
    payload = _map(repo, capsys, *(["--use-project"] if off != "project" else []))
    assert payload["data"]["objects"]
    assert _schedules(payload) == {}


def test_the_block_is_enough_without_a_vendor(repo, capsys):
    # As the demo writes it: the vendor decides what a plan derives.
    (repo / ".dex" / "config.yml").write_text(
        "orchestration:\n  path: orchestration\n", encoding="utf-8"
    )
    assert _schedules(_map(repo, capsys, "--use-project"))["fct_orders"] == _ORDERS


@pytest.mark.parametrize(
    "content",
    [
        "version: 1\nentries:\n  - model: fct_orders\n    trigger: sometimes\n",
        "version: 1\nentries: " + "[" * 2000,
        'version: 1\nentries: !!int ""\n',
        "version: 1\nentries: !!timestamp nope\n",
        "version: 1\nentries: !!bool nope\n",
        "version: 1\nentries: !!map [a]\n",
    ],
    ids=[
        "refused",
        "nested too deeply",
        "no integer",
        "no timestamp",
        "no boolean",
        "no mapping",
    ],
)
def test_a_malformed_file_is_a_warning_that_names_it(repo, capsys, content):
    (repo / "orchestration" / "dex_schedule.yml").write_text(content, "utf-8")
    payload = _map(repo, capsys, "--use-project")
    assert len(payload["data"]["objects"]) == 5
    assert _schedules(payload) == {}
    [warning] = [w for w in payload["warnings"] if "dex_schedule.yml" in w]
    assert warning.startswith("orchestration/dex_schedule.yml could not be read")


def test_an_edit_shows_at_once_and_is_never_cached(repo, capsys):
    _map(repo, capsys, "--use-project")
    path = repo / "orchestration" / "dex_schedule.yml"
    path.write_text(_SCHEDULE.replace("0 5 * * *", "0 6 * * *"), encoding="utf-8")
    payload = _map(repo, capsys, "--use-project")
    assert _schedules(payload)["fct_orders"]["cron"] == "0 6 * * *"
    cached = list((repo / ".dex").rglob("*.json"))
    assert cached
    assert not any("on_cron" in p.read_text(encoding="utf-8") for p in cached)


def test_without_a_manifest_nothing_is_guessed(repo, capsys):
    # A file name says neither which schema a model builds into nor whether a
    # source and a model of one name are the same table.
    (repo / "target" / "manifest.json").unlink()
    payload = _map(repo, capsys, "--use-project")
    assert _schedules(payload) == {}
    [warning] = [w for w in payload["warnings"] if "dex_schedule.yml" in w]
    assert "compiled manifest" in warning


@pytest.mark.parametrize("compiled", [True, False])
def test_an_alias_in_the_semantic_manifest_is_not_a_model_name(repo, capsys, compiled):
    # The model behind `by_hand` has the alias `gone_model`. The schedule means
    # another model, one that is called `gone_model`.
    semantic = {
        "semantic_models": [
            {
                "name": "orders",
                "node_relation": {
                    "alias": "gone_model",
                    "schema_name": "main",
                    "database": "wh",
                    "relation_name": '"wh"."main"."by_hand"',
                },
                "entities": [],
                "measures": [],
                "dimensions": [],
            }
        ],
        "metrics": [],
    }
    (repo / "target" / "semantic_manifest.json").write_text(
        json.dumps(semantic), "utf-8"
    )
    if not compiled:
        (repo / "target" / "manifest.json").unlink()
    payload = _map(repo, capsys, "--use-project")
    schedules = _schedules(payload)
    assert "by_hand" not in schedules
    assert ("fct_orders" in schedules) is compiled


def test_a_manifest_that_builds_no_relation_is_not_called_missing(repo, capsys):
    manifest = _manifest()
    for node in [*manifest["nodes"].values(), *manifest["sources"].values()]:
        node["relation_name"] = None
    (repo / "target" / "manifest.json").write_text(json.dumps(manifest), "utf-8")
    payload = _map(repo, capsys, "--use-project")
    assert _schedules(payload) == {}
    assert not [w for w in payload.get("warnings", []) if "dex_schedule.yml" in w]
    assert len(_said(payload, "notes")) == 1


def test_two_entries_for_one_model_are_a_warning_and_no_schedule(repo, capsys):
    path = repo / "orchestration" / "dex_schedule.yml"
    path.write_text(
        _SCHEDULE + "  - model: dim_customers.v2\n    trigger: none\n", encoding="utf-8"
    )
    payload = _map(repo, capsys, "--use-project")
    assert set(_schedules(payload)) == {"fct_orders", "payments"}
    [warning] = [w for w in payload["warnings"] if "dex_schedule.yml" in w]
    assert "dim_customers" in warning and "dim_customers.v2" in warning


@pytest.mark.parametrize("source_first", [True, False])
def test_a_model_wins_over_a_source_on_its_table(repo, capsys, source_first):
    manifest = _manifest()
    source = manifest["sources"]["source.shop.shop.payments"]
    source["relation_name"] = '"wh"."main"."fct_orders"'
    (repo / "target" / "manifest.json").write_text(json.dumps(manifest), "utf-8")
    if source_first:
        head, orders, customers, payments, gone = _SCHEDULE.replace(
            "  - ", "\0  - "
        ).split("\0")
        text = head + payments + orders + customers + gone
        (repo / "orchestration" / "dex_schedule.yml").write_text(text, "utf-8")
    payload = _map(repo, capsys, "--use-project")
    assert _schedules(payload)["fct_orders"] == _ORDERS
    assert not [w for w in payload.get("warnings", []) if "dex_schedule.yml" in w]


def test_a_table_of_the_same_name_in_another_schema_carries_none(repo, capsys):
    manifest = _manifest()
    orders = manifest["nodes"]["model.shop.fct_orders"]
    orders["relation_name"] = '"wh"."marts"."fct_orders"'
    (repo / "target" / "manifest.json").write_text(json.dumps(manifest), "utf-8")
    assert "fct_orders" not in _schedules(_map(repo, capsys, "--use-project"))


def test_another_database_name_still_matches(repo, capsys):
    # The manifest's database routinely differs from the adapter's.
    manifest = _manifest()
    orders = manifest["nodes"]["model.shop.fct_orders"]
    orders["relation_name"] = '"other"."main"."fct_orders"'
    (repo / "target" / "manifest.json").write_text(json.dumps(manifest), "utf-8")
    assert _schedules(_map(repo, capsys, "--use-project"))["fct_orders"] == _ORDERS


def test_dagster_is_not_imported(repo, capsys, monkeypatch):
    for name in [n for n in sys.modules if n.partition(".")[0] == "dagster"]:
        monkeypatch.delitem(sys.modules, name)
    monkeypatch.setitem(sys.modules, "dagster", None)
    assert _schedules(_map(repo, capsys, "--use-project"))


def _relations(repo: Path, **relations: str) -> None:
    """Build `fct_orders` and `dim_customers`, and read `payments`, where the
    keyword says. The fixture's database is `wh`."""

    manifest = _manifest()
    nodes = {
        "fct_orders": manifest["nodes"]["model.shop.fct_orders"],
        "dim_customers": manifest["nodes"]["model.shop.dim_customers.v2"],
        "payments": manifest["sources"]["source.shop.shop.payments"],
    }
    for name, relation in relations.items():
        nodes[name]["relation_name"] = relation
    (repo / "target" / "manifest.json").write_text(json.dumps(manifest), "utf-8")


def _entries(repo: Path, *kept: str) -> None:
    """Keep the schedule's entries of `kept`."""

    head, *entries = _SCHEDULE.replace("  - ", "\0  - ").split("\0")
    text = head + "".join(e for e in entries if e.split("\n")[0].endswith(kept))
    (repo / "orchestration" / "dex_schedule.yml").write_text(text, "utf-8")


_PAYMENTS = {
    "trigger": "observation",
    "probe": "metadata",
    "evidence": {"kind": "declaration", "field": "loaded_at_field"},
}


@pytest.mark.parametrize(
    ("model", "source", "kept", "expected"),
    [
        ("other", "wh", ["fct_orders"], None),
        ("other", "wh", ["fct_orders", "payments"], _PAYMENTS),
        ("wh", "other", ["payments"], None),
        ("wh", "other", ["fct_orders", "payments"], _ORDERS),
    ],
    ids=[
        "model's entry",
        "both, source mapped",
        "source's entry",
        "both, model mapped",
    ],
)
def test_the_other_database_keeps_its_schedule(
    repo, capsys, model, source, kept, expected
):
    # A source and a model with one schema and table in two databases, and only
    # one of the databases is mapped.
    _relations(
        repo,
        fct_orders=f"{model}.main.fct_orders",
        payments=f"{source}.main.fct_orders",
    )
    _entries(repo, *kept)
    payload = _map(repo, capsys, "--use-project")
    assert _schedules(payload).get("fct_orders") == expected
    assert not _said(payload, "warnings")


def test_two_models_in_two_databases_are_not_one_relation(repo, capsys):
    _relations(repo, dim_customers="other.main.fct_orders")
    payload = _map(repo, capsys, "--use-project")
    assert _schedules(payload)["fct_orders"] == _ORDERS
    assert not _said(payload, "warnings")


def test_an_object_that_could_be_either_of_two_relations_carries_none(repo, capsys):
    # Neither database is called what the adapter calls it.
    _relations(
        repo,
        fct_orders="analytics.main.fct_orders",
        payments="raw.main.fct_orders",
    )
    payload = _map(repo, capsys, "--use-project")
    assert set(_schedules(payload)) == {"dim_customers_v2"}
    [warning] = _said(payload, "warnings")
    assert "analytics.main.fct_orders or raw.main.fct_orders" in warning


def test_a_file_that_matches_nothing_is_a_note(repo, capsys):
    # Compiled for a dev schema, and the map is of production.
    _relations(
        repo,
        fct_orders="wh.dev.fct_orders",
        dim_customers="wh.dev.dim_customers_v2",
        payments="wh.dev.payments",
    )
    payload = _map(repo, capsys, "--use-project")
    assert _schedules(payload) == {}
    assert not _said(payload, "warnings")
    [note] = _said(payload, "notes")
    assert "none matches an object in this map" in note


def test_a_file_without_entries_is_no_note(repo, capsys):
    path = repo / "orchestration" / "dex_schedule.yml"
    path.write_text("version: 1\nentries: []\n", encoding="utf-8")
    payload = _map(repo, capsys, "--use-project")
    assert not _said(payload, "notes") + _said(payload, "warnings")


def test_every_field_of_a_schedule_is_a_known_one(repo, capsys):
    payload = _map(repo, capsys, "--use-project", "--values-free")
    assert len(_schedules(payload)) == 3
    assert _unknown_paths("map", payload["data"]) == []
