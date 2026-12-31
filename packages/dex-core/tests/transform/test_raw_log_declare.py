"""``transform plan --scaffold`` on a raw log only its column names say is one (#2114):
the declaration is written, and the model follows from it."""

from __future__ import annotations

import json
from pathlib import Path

import landed_layout as layout
import pytest
import yaml

from exmergo_dex_core.cli import main
from exmergo_dex_core.raw_log import parse_raw_log
from exmergo_dex_core.recognized_log import read_contract
from exmergo_dex_core.transform.raw_log_declare import insert_declaration

duckdb = pytest.importorskip("duckdb")
pytest.importorskip("dbt.adapters.duckdb")

SOURCES = "models/staging/_dex_sources.yml"


@pytest.fixture(scope="module")
def explored(tmp_path_factory) -> Path:
    """A project over the landed warehouse, its map made."""

    root = tmp_path_factory.mktemp("landed")
    layout.land_duckdb(root / "shop.duckdb")
    (root / ".dex").mkdir()
    (root / ".dex" / "config.yml").write_text(
        "connector: duckdb\nduckdb:\n  path: shop.duckdb\n"
    )
    (root / "models").mkdir()
    (root / "dbt_project.yml").write_text(
        "name: shop\nversion: '1.0'\nprofile: shop\nmodel-paths: [models]\n"
        "macro-paths: [macros]\n"
    )
    (root / "profiles.yml").write_text(
        "shop:\n  target: dev\n  outputs:\n    dev:\n      type: duckdb\n"
        f"      path: {root / 'shop.duckdb'}\n      schema: dbt_dev\n"
    )
    assert main(["--repo-root", str(root), "explore", "map"]) == 0
    return root


@pytest.fixture
def repo(explored: Path, tmp_path: Path) -> Path:
    import shutil

    root = tmp_path / "repo"
    shutil.copytree(explored, root)
    return root


@pytest.fixture
def dex(repo: Path, capsys):
    capsys.readouterr()

    def run(*argv: str) -> dict:
        main(["--repo-root", str(repo), *argv])
        return json.loads(capsys.readouterr().out)

    return run


def _plan(dex, *tables: str) -> dict:
    flags = [flag for table in tables for flag in ("--scaffold", table)]
    return dex("transform", "plan", "stage the logs", *flags)


def _written(planned: dict, repo: Path) -> dict:
    """The sources files as the plan leaves them, by path."""

    [stored] = (repo / ".dex" / "plans").glob("*.json")
    edits = json.loads(stored.read_text())["edits"]
    return {
        e["path"]: yaml.safe_load(e["new_content"])
        for e in edits
        if e["path"].endswith(".yml") and "sources" in e["new_content"]
    }


def test_each_log_is_declared_and_staged_by_its_rule_in_one_plan(repo: Path, dex):
    tables = [f"raw_{stream}" for stream in layout.CONTRACTS]
    planned = _plan(dex, *tables)
    assert planned["status"] == "ok", planned
    recipes = {r["model"]: r for r in planned["data"]["staging_recipes"]}
    assert {name: r["recipe"] for name, r in recipes.items()} == {
        "stg_events": "newest_version",
        "stg_orders": "newest_version",
        "stg_deals": "still_present",
        "stg_products": "latest_load",
        "stg_usage_daily": "latest_slices",
        "stg_notes": "latest_load",
    }
    assert {r["declaration_written"] for r in recipes.values()} == {SOURCES}

    sources = {s["name"]: s for s in _written(planned, repo)[SOURCES]["sources"]}
    assert set(sources) == {"raw_shop", "shop_log", "raw_crm", "crm_log"}
    for source in ("raw_shop", "raw_crm"):
        for table in sources[source]["tables"]:
            declared = parse_raw_log(table["config"]["meta"]["dex"]["raw_log"])
            assert declared.loads is not None and declared.freshness is None

    # Applied, the project says it and the recognition is not asked.
    applied = dex("transform", "apply", planned["data"]["plan_id"])
    assert applied["status"] == "ok", applied
    before = {}
    for entry in dex("explore", "inventory")["data"]["objects"]:
        if "raw_log" in entry:
            before[entry["identifier"]] = entry["raw_log"]
    assert {b["status"] for b in before.values()} == {"declared"}
    assert before["shop.raw_shop.deals"]["latest_complete_load"]["complete_loads"] == 2


def test_a_table_the_project_lists_is_extended_where_it_stands(repo: Path, dex):
    held = (
        "version: 2\n# ours\nsources:\n  - name: landing\n    schema: raw_shop\n"
        "    tables:\n      - name: deals  # the CRM's\n"
        "        description: Every version of a deal.\n      - name: orders\n"
        "  - name: loads\n    schema: shop_log\n    tables: [{name: runs}]\n"
    )
    (repo / "models" / "landing.yml").write_text(held)
    planned = _plan(dex, "raw_shop.deals")
    assert planned["status"] == "ok", planned
    [recipe] = planned["data"]["staging_recipes"]
    assert recipe["declared_on"] == "landing.deals"
    assert recipe["declaration_written"] == "models/landing.yml"
    written = _written(planned, repo)
    assert list(written) == ["models/landing.yml"]
    [stored] = (repo / ".dex" / "plans").glob("*.json")
    text = next(
        e["new_content"]
        for e in json.loads(stored.read_text())["edits"]
        if e["path"] == "models/landing.yml"
    )
    # Every line that was there still is, in order.
    kept = iter(text.splitlines())
    assert all(line in kept for line in held.splitlines())
    assert "source('loads', 'runs')" in text


@pytest.mark.parametrize("first", ["other", "ours"])
def test_the_source_of_the_same_database_is_the_one_extended(repo, dex, first):
    def source(name: str, database: str) -> dict:
        tables = [{"name": "deals"}]
        return {
            "name": name,
            "database": database,
            "schema": "raw_shop",
            "tables": tables,
        }

    listed = [source("other", "elsewhere"), source("ours", "shop")]
    listed.sort(key=lambda s: s["name"] != first)
    (repo / "models" / "landing.yml").write_text(yaml.safe_dump({"sources": listed}))
    planned = _plan(dex, "raw_shop.deals")
    assert planned["status"] == "ok", planned
    [recipe] = planned["data"]["staging_recipes"]
    assert recipe["declared_on"] == "ours.deals"


@pytest.mark.parametrize("parsed", [True, False])
def test_a_source_whose_schema_dbt_renders_is_known_by_the_manifest(repo, dex, parsed):
    (repo / "models" / "landing.yml").write_text(
        "sources:\n  - name: landing\n    schema: \"{{ 'raw_shop' }}\"\n"
        "    tables:\n      - name: deals\n"
    )
    (repo / "target").mkdir(exist_ok=True)
    source = {
        "resource_type": "source",
        "source_name": "landing",
        "name": "deals",
        "package_name": "shop",
        "relation_name": '"shop"."raw_shop"."deals"',
        "original_file_path": "models/landing.yml",
    }
    node = {
        "resource_type": "model",
        "name": "m",
        "package_name": "shop",
        "relation_name": '"shop"."dbt_dev"."m"',
        "original_file_path": "models/m.sql",
    }
    (repo / "models" / "m.sql").write_text("select 1 as id")
    (repo / "target" / "manifest.json").write_text(
        json.dumps(
            {
                "nodes": {"model.shop.m": node} if parsed else {},
                "sources": {"source.shop.landing.deals": source},
            }
        )
    )
    planned = _plan(dex, "raw_shop.deals")
    if not parsed:
        # Written beside it, the project would declare the table twice.
        assert planned["status"] == "error"
        assert "landing.deals" in planned["errors"][0]
        return
    assert planned["status"] == "ok", planned
    [recipe] = planned["data"]["staging_recipes"]
    assert recipe["declaration_written"] == "models/landing.yml"


def test_a_shape_that_cannot_be_extended_is_refused_with_what_to_paste(repo, dex):
    (repo / "models" / "landing.yml").write_text(
        "sources:\n  - {name: raw_shop, tables: [{name: deals}]}\n"
    )
    refused = _plan(dex, "raw_shop.deals")
    assert refused["status"] == "error"
    assert "raw_log:" in refused["errors"][0]
    assert not list((repo / ".dex").glob("plans/*.json"))


def test_a_log_whose_ledger_was_not_read_is_refused_naming_the_command(repo, dex):
    path = repo / ".dex" / "cache.json"
    cache = json.loads(path.read_text())
    for change in (
        [],
        [
            {"identifier": "shop.raw_shop.deals", "reason_code": code}
            for code in ("not_confirmed",)
        ],
    ):
        path.write_text(json.dumps({**cache, "recognized_logs": change}))
        refused = _plan(dex, "raw_shop.deals")
        assert refused["status"] == "error", refused
        assert "explore profile shop.raw_shop.deals" in refused["errors"][0]


def test_a_log_with_no_ledger_is_staged_as_any_table_and_says_so(repo: Path, dex):
    conn = duckdb.connect(str(repo / "shop.duckdb"))
    conn.execute("DROP SCHEMA shop_log CASCADE")
    conn.close()
    dex("explore", "profile", "raw_shop.deals", "--refresh")
    planned = _plan(dex, "raw_shop.deals")
    assert planned["status"] == "ok", planned
    assert "staging_recipes" not in planned["data"]
    assert any("stream_not_in_ledger" in w for w in planned["warnings"])


def test_an_ordinary_table_beside_a_log_keeps_its_plain_entry(repo: Path, dex):
    planned = _plan(dex, "raw_shop.deals", "main.customers")
    assert planned["status"] == "ok", planned
    sources = {s["name"]: s for s in _written(planned, repo)[SOURCES]["sources"]}
    assert sources["main"]["tables"] == [{"name": "customers"}]
    assert "config" in sources["raw_shop"]["tables"][0]


# --- the insertion --------------------------------------------------------------------


def _stated() -> dict:
    row = dict(
        zip(
            (name for name, _type in layout.STREAMS),
            layout.stream_row("shop.deals", "raw.deals"),
            strict=True,
        )
    )
    return read_contract("raw.deals", row).declaration("led", "runs")


HEAD = "sources:\n  - name: raw\n    tables:\n      - name: deals\n"


@pytest.mark.parametrize(
    ("rest", "where"),
    [
        ("", ("config", "meta")),
        ("        config:\n          enabled: true\n", ("config", "meta")),
        ("        meta:\n          owner: us\n", ("meta",)),
        ("        meta:\n          dex:\n            pii: true\n", ("meta",)),
        (
            "        config:\n          meta:\n            owner: us\n"
            "        meta:\n          dex:\n            pii: true\n",
            ("meta",),
        ),
    ],
)
@pytest.mark.parametrize("tail", ["", "\n# after\n      - name: other\n"])
def test_the_declaration_goes_where_meta_is_already_read(rest, where, tail):
    text = HEAD + rest + tail
    changed = insert_declaration(text, "raw", "deals", _stated())
    assert changed is not None
    table = yaml.safe_load(changed)["sources"][0]["tables"][0]
    for key in where:
        table = table[key]
    assert parse_raw_log(table["dex"]["raw_log"]) == parse_raw_log(_stated())
    kept = iter(changed.splitlines())
    assert all(line in kept for line in text.splitlines())


@pytest.mark.parametrize(
    "text",
    [
        HEAD + "        meta: {}\n",
        HEAD + "        meta: {owner: us}\n",
        HEAD + "        meta:\n",
        "sources: [{name: raw, tables: [{name: deals}]}]\n",
        HEAD + "        config: &c\n          enabled: true\n",
        "sources: [",
    ],
)
def test_what_cannot_be_extended_in_place_is_left_alone(text: str):
    assert insert_declaration(text, "raw", "deals", _stated()) is None
