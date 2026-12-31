"""`transform plan --scaffold` on a source declared a raw log (#2113).

Real dbt on DuckDB, through the CLI: the rows each recipe owes are in
``raw_log_harness.py``, which each connector's live case is held to as well.
"""

from __future__ import annotations

import json
import subprocess
import sys
from collections.abc import Iterable
from pathlib import Path
from typing import Any

import duckdb
import pytest
import yaml

from exmergo_dex_core.cli import main

from . import raw_log_harness as h

TYPES = {
    "text": "varchar",
    "timestamp": "timestamptz",
    "integer": "bigint",
    "boolean": "boolean",
}


class Project:
    """A dbt project whose warehouse holds the logs."""

    def __init__(self, root: Path, capsys: Any) -> None:
        self.root, self.capsys = root, capsys
        self.warehouse = root / "w.duckdb"
        self.dbt = root / "analytics"
        (self.dbt / "models" / "staging").mkdir(parents=True)
        (self.dbt / "dbt_project.yml").write_text(
            'name: shop\nversion: "1.0.0"\nprofile: shop\nmodel-paths: ["models"]\n'
        )
        (self.dbt / "profiles.yml").write_text(
            "shop:\n  target: dev\n  outputs:\n    dev:\n      type: duckdb\n"
            f"      path: {self.warehouse}\n      schema: dbt_dev\n"
        )
        with self.connect() as con:
            con.execute("create schema shop_raw")

    def connect(self, *, read_only: bool = False) -> duckdb.DuckDBPyConnection:
        con = duckdb.connect(str(self.warehouse), read_only=read_only)
        con.execute("set timezone = 'UTC'")
        return con

    def create(self, logs: Iterable[str] = h.LOGS) -> None:
        with self.connect() as con:
            for name, columns in (
                ("runs", h.RUN_COLUMNS),
                *((log, h.LOG_COLUMNS) for log in logs),
            ):
                spelled = ", ".join(f"{c} {TYPES[t]}" for c, t in columns)
                con.execute(f"create table shop_raw.{name} ({spelled})")

    def land(self, landing: h.Landing) -> None:
        with self.connect() as con:
            for name, rows in landing.rows.items():
                marks = ", ".join("?" for _ in rows[0])
                con.executemany(
                    f"insert into shop_raw.{name} values ({marks})",  # noqa: S608
                    rows,
                )

    def dex(self, *argv: str, ok: bool = True) -> dict[str, Any]:
        rc = main(["--repo-root", str(self.root), *argv])
        out = self.capsys.readouterr().out
        envelope = json.loads(out)
        if ok:
            assert rc == 0, json.dumps(
                {k: envelope[k] for k in ("errors", "data")}, indent=1
            )
            assert envelope["status"] == "ok", envelope
        return envelope

    def profile(self) -> None:
        self.dex("--path", str(self.warehouse), "explore", "map")

    def declare(self, text: str | None = None) -> None:
        (self.dbt / "models" / "staging" / "sources.yml").write_text(
            text if text is not None else h.sources("shop_raw")
        )

    def plan(self, *tables: str, ok: bool = True, **more: Any) -> dict[str, Any]:
        argv = ["transform", "plan", "stage the logs"]
        for table in tables:
            argv += ["--scaffold", table]
        for name, value in more.items():
            argv += [f"--{name.replace('_', '-')}", str(value)]
        return self.dex(*argv, ok=ok)

    def build(self, *argv: str) -> None:
        done = subprocess.run(  # noqa: S603
            [
                sys.executable,
                "-c",
                "from dbt.cli.main import cli; cli()",
                "build",
                "--profiles-dir",
                ".",
                *argv,
            ],
            cwd=self.dbt,
            capture_output=True,
            text=True,
        )
        assert done.returncode == 0, done.stdout[-6000:]

    def rows(self, model: str, columns: Iterable[str]) -> list[tuple[Any, ...]]:
        listed = ", ".join(columns)
        with self.connect(read_only=True) as con:
            found = con.execute(
                f"select {listed} from dbt_dev.{model}"  # noqa: S608
            ).fetchall()
        return sorted(
            tuple(int(v) if v in (True, False) else v for v in r) for r in found
        )

    def check(self, step: int) -> None:
        for model, columns in h.READ.items():
            assert self.rows(model, columns) == sorted(h.EXPECTED[step][model]), model


@pytest.fixture
def project(tmp_path: Path, capsys) -> Project:
    return Project(tmp_path, capsys)


def test_each_recipe_holds_its_rows_through_every_load(project: Project):
    project.create()
    project.land(h.first())
    project.declare()
    project.profile()
    planned = project.plan(*h.LOGS)
    recipes = {r["model"]: r for r in planned["data"]["staging_recipes"]}
    assert {m: (r["recipe"], r["materialized"]) for m, r in recipes.items()} == {
        "stg_orders": ("newest_version", "incremental"),
        "stg_products": ("latest_load", "table"),
        "stg_deals": ("still_present", "table"),
        "stg_usage_daily": ("latest_slices", "incremental"),
    }
    project.dex("transform", "apply")
    project.build()
    # Before its first complete full load, deals keeps every key.
    project.check(0)

    project.land(h.second())
    project.build()
    project.check(1)

    # An older version of a deleted key, past the window and inside it.
    project.land(h.third())
    project.build()
    project.check(1)

    incremental = {m: project.rows(m, c) for m, c in h.READ.items()}
    project.build("--full-refresh")
    assert incremental == {m: project.rows(m, c) for m, c in h.READ.items()}


# --- what the declaration changes ---


def _start(project: Project, *logs: str) -> None:
    project.create(logs)
    landing = h.first()
    project.land(
        h.Landing({k: v for k, v in landing.rows.items() if k in ("runs", *logs)})
    )


def test_a_log_declared_and_scaffolded_in_one_plan_is_the_same_from_python(
    project: Project,
):
    _start(project, "orders")
    project.profile()
    edits = [
        {
            "path": "models/staging/sources.yml",
            "kind": "schema_yml",
            "content": h.sources("shop_raw", logs=["orders"]),
        }
    ]
    payload = h.write_edits(project.root / "edits.json", edits)
    planned = project.plan("orders", edits_file=payload)
    assert planned["data"]["staging_recipes"][0]["recipe"] == "newest_version"
    # The source is where it was declared, and is not added a second time.
    assert not any("_dex_sources" in path for path in planned["data"]["paths"])

    from exmergo_dex_core import DexEngine
    from exmergo_dex_core.transform.plans import PlanEdit

    with DexEngine.from_repo(project.root) as engine:
        result = engine.plan(
            "stage the logs",
            edits=[
                PlanEdit(path=e["path"], kind=e["kind"], new_content=e["content"])
                for e in edits
            ],
            scaffold=["orders"],
        )
    own = {"plan_id", "plan_path", "next"}
    python = {k: v for k, v in result.data().items() if k not in own}
    assert python == {k: v for k, v in planned["data"].items() if k not in own}


def test_an_undeclared_source_scaffolds_as_before(project: Project):
    from exmergo_dex_core.storage import FilesystemStore
    from exmergo_dex_core.transform.scaffold import model_edits, scaffold

    _start(project, "orders")
    project.profile()
    store = FilesystemStore(project.root)
    project.declare(h.sources("shop_raw", logs=["deals"]))
    made = scaffold(["orders"], store, project.dbt)
    dataset = next(
        d for d in store.load_cache().datasets if d.identifier.endswith(".orders")
    )
    assert made.recipes == []
    assert made.edits[1:] == model_edits(dataset, "duckdb")
    assert made.edits[0].path == "models/staging/_dex_sources.yml"
    assert "staging_recipes" not in project.plan("orders")["data"]


def _changed(log: str, **changes: Any) -> str:
    def declare(name: str) -> dict[str, Any]:
        out = h.declaration(name)
        for key, value in changes.items():
            if value is None:
                out.pop(key)
            else:
                out[key] = value
        return out

    return h.sources("shop_raw", logs=[log], declare=declare)


@pytest.mark.parametrize(
    ("log", "changes", "reason"),
    [
        ("orders", {"key": "nope"}, "declared_column_missing"),
        ("orders", {"observed_at": "nope"}, "declared_column_missing"),
        ("orders", {"deletes": "sometimes"}, "declaration_unreadable"),
        (
            "orders",
            {"order": [{"payload_path": "items[].at", "type": "timestamp"}]},
            "payload_path_unsupported",
        ),
        (
            "orders",
            {"order": [{"payload_path": 'a"b', "type": "string"}]},
            "payload_path_unsupported",
        ),
        (
            "products",
            {
                "loads": {
                    **h.declaration("products")["loads"],
                    "relation": "source('elsewhere', 'runs')",
                }
            },
            "loads_relation_undeclared",
        ),
        (
            "products",
            {
                "loads": {
                    **h.declaration("products")["loads"],
                    "relation": "ref('stg_runs')",
                }
            },
            "loads_relation_undeclared",
        ),
    ],
)
def test_a_declaration_the_recipes_cannot_serve_is_refused(
    project: Project, log: str, changes: dict[str, Any], reason: str
):
    _start(project, log)
    project.declare(_changed(log, **changes))
    project.profile()
    refused = project.plan(log, ok=False)
    assert refused["status"] == "error"
    assert refused["reason"] == "request"
    assert refused["data"]["reason_code"] == reason
    assert project.dex("transform", "plans")["data"]["plans"] == []
    assert not (project.dbt / "macros").exists()


def test_logs_that_share_a_loads_relation_have_to_say_whose_load_is_whose(
    project: Project,
):
    _start(project, "products", "deals")
    text = yaml.safe_load(h.sources("shop_raw", logs=["products", "deals"]))
    for table in text["sources"][0]["tables"][1:]:
        del table["config"]["meta"]["dex"]["raw_log"]["loads"]["match"]
    project.declare(yaml.safe_dump(text))
    project.profile()
    refused = project.plan("products", ok=False)
    assert refused["data"]["reason_code"] == "loads_not_separated"


# --- payloads ---


def test_a_wide_number_keeps_its_row_and_a_broken_payload_fails_the_test(
    project: Project,
):
    _start(project, "orders")
    project.declare(h.sources("shop_raw", logs=["orders"]))
    project.profile()
    project.plan("orders")
    project.dex("transform", "apply")
    project.build()
    wide = "json_extract_string(_dex_payload_json, '$.status')"
    assert project.rows("stg_orders", ["_dex_key", wide]) == [
        ("a", "new"),
        ("b", "newer"),
        ("c", "new"),
    ]
    project.land(h.Landing().load("orders", "o9", 8, [("z", '{"cut": ')], day=2))
    with pytest.raises(AssertionError, match="dex_payload_parsed_stg_orders"):
        project.build()


def test_a_pinned_shape_drafts_the_payloads_columns(project: Project):
    _start(project, "orders")
    records = [
        (
            f"k{n}",
            json.dumps(
                {
                    "updated_at": "2026-03-01T00:00:00Z",
                    "customerEmail": "a@example.com",
                    "customer": {"id": "c1", "it's": n},
                    "paid": True,
                    "order": n,
                    "items": [{"sku": "s"}],
                    "either": n if n % 2 else "text",
                }
            ),
        )
        for n in range(20)
    ]
    with project.connect() as con:
        con.execute("delete from shop_raw.orders")
    project.land(h.Landing().load("orders", "o9", 8, records))
    project.declare(h.sources("shop_raw", logs=["orders"]))
    project.profile()
    project.dex("--path", str(project.warehouse), "maintain", "snapshot")
    planned = project.plan("orders")
    recipe = planned["data"]["staging_recipes"][0]
    assert recipe["payload_shape"] == "baseline"
    assert recipe["payload_columns"] == [
        "customer_id",
        "customer_it_s",
        "customer_email",
        "payload_order",
        "paid",
        "updated_at",
    ]
    assert recipe["payload_paths_unmapped"] == 2
    project.dex("transform", "apply")
    sql = (project.dbt / "models/staging/stg_orders.sql").read_text()
    assert "--   $.either" in sql
    assert "--   $.items" in sql
    document = yaml.safe_load(
        (project.dbt / "models/staging/stg_orders.yml").read_text()
    )
    columns = {c["name"]: c for c in document["models"][0]["columns"]}
    assert columns["customer_email"]["config"]["meta"]["contains_pii"] is True
    project.build()
    listed = ["customer_id", "customer_it_s", "paid", "payload_order"]
    assert project.rows("stg_orders", listed)[3] == ("c1", 3.0, 1, 3.0)


# --- other loaders ---


def test_a_log_with_its_own_names_and_a_composite_key(project: Project):
    """Another loader's names, two of them reserved words, and no ``observed_at``."""

    with project.connect() as con:
        con.execute(
            'create table shop_raw.changes (tenant varchar, "order" integer, '
            'payload varchar, "Changed" timestamp, batch integer)'
        )
        con.executemany(
            "insert into shop_raw.changes values (?, ?, ?, ?, ?)",
            [
                ("t1", 1, '{"v": 1}', h.at(1), 1),
                ("t1", 1, '{"v": 2}', h.at(2), 2),
                ("t1", 2, '{"v": 3}', h.at(1), 1),
                ("t2", 1, '{"v": 4}', h.at(1), 1),
            ],
        )
    declared = {
        "key": ["tenant", "order"],
        "payload": "payload",
        "order": ["Changed", "batch"],
        "deletes": "none",
    }
    project.declare(
        h.sources("shop_raw", logs=["changes"], declare=lambda _log: declared)
    )
    project.profile()
    planned = project.plan("changes")
    recipe = planned["data"]["staging_recipes"][0]
    assert (recipe["materialized"], recipe["incremental_unit_test"]) == (
        "table",
        "not_applicable",
    )
    assert any("declares no observed_at" in w for w in planned["warnings"])
    project.dex("transform", "apply")
    project.build()
    assert project.rows("stg_changes", ["tenant", '"order"', "batch"]) == [
        ("t1", 1, 2),
        ("t1", 2, 1),
        ("t2", 1, 1),
    ]


def test_without_observed_at_a_key_is_seen_by_the_start_of_its_load(project: Project):
    project.create(["deals", "orders"])
    for landing in (h.first(), h.second()):
        kept = {
            k: v for k, v in landing.rows.items() if k in ("runs", "deals", "orders")
        }
        project.land(h.Landing(kept))

    def declare(log: str) -> dict[str, Any]:
        out = h.declaration(log)
        del out["observed_at"]
        return out

    project.declare(h.sources("shop_raw", logs=["deals", "orders"], declare=declare))
    project.profile()
    project.plan("deals", "orders")
    project.dex("transform", "apply")
    project.build()
    for model in ("stg_deals", "stg_orders"):
        owed = sorted(h.EXPECTED[1][model])
        assert project.rows(model, h.READ[model]) == owed


def test_a_log_ordered_by_when_it_was_observed_alone(project: Project):
    """A change feed whose first order is its own arrival: the unit test of the next
    run has no older version that could be observed later."""

    _start(project, "orders")
    order = ["_dex_observed_at", "_dex_seq", "_dex_run_id"]
    project.declare(_changed("orders", order=order))
    project.profile()
    recipe = project.plan("orders")["data"]["staging_recipes"][0]
    assert recipe["incremental_unit_test"] == "written"
    project.dex("transform", "apply")
    project.build()
    project.land(h.Landing().load("orders", "o3", 9, [("c", None)], day=2, op="delete"))
    project.build()
    assert project.rows("stg_orders", ["_dex_key", "is_deleted"]) == [
        ("a", 0),
        ("b", 0),
        ("c", 1),
    ]


def test_a_payload_path_after_observed_at_and_a_payload_with_a_space(
    project: Project,
):
    with project.connect() as con:
        con.execute(
            'create table shop_raw.notes (id integer, "raw body" varchar, '
            "seen timestamp)"
        )
        con.executemany(
            "insert into shop_raw.notes values (?, ?, ?)",
            [(1, '{"n": 1}', h.at(1)), (1, '{"n": 2}', h.at(1)), (2, None, h.at(1))],
        )
    declared = {
        "key": "id",
        "payload": "raw body",
        "observed_at": "seen",
        "order": ["seen", {"payload_path": "n", "type": "integer"}],
        "deletes": "none",
    }
    project.declare(h.sources("shop_raw", logs=["notes"], declare=lambda _l: declared))
    project.profile()
    project.plan("notes")
    project.dex("transform", "apply")
    project.build()
    project.build()
    read = "json_extract_string(raw_body_json, '$.n')"
    assert project.rows("stg_notes", ["id", read]) == [(1, "2"), (2, None)]


@pytest.mark.parametrize(
    ("columns", "declared", "row"),
    [
        # The delete marker is the first value an integer example would take, the
        # payload starts with a digit, and a payload path follows observed_at.
        (
            'id integer, "1body" varchar, op integer, seen timestamp',
            {
                "key": "id",
                "payload": "1body",
                "operation": {"column": "op", "delete": 3},
                "order": ["seen", {"payload_path": "n", "type": "integer"}],
            },
            [(1, '{"n": 2}', 1, h.at(1)), (1, None, 3, h.at(1))],
        ),
        # A reserved key, and an order that starts with the key itself.
        (
            '"order" integer, op varchar, seen timestamp',
            {"key": "order", "operation": "op", "order": ["order", "seen"]},
            [(1, "upsert", h.at(1)), (1, "delete", h.at(2))],
        ),
    ],
)
def test_the_unit_test_of_the_next_run_passes_on_a_correct_model(
    project: Project, columns: str, declared: dict[str, Any], row: list[tuple[Any, ...]]
):
    with project.connect() as con:
        con.execute(f"create table shop_raw.feed ({columns})")
        marks = ", ".join("?" for _ in row[0])
        con.executemany(f"insert into shop_raw.feed values ({marks})", row)  # noqa: S608
    full = {**declared, "observed_at": "seen", "deletes": "tombstone"}
    project.declare(h.sources("shop_raw", logs=["feed"], declare=lambda _log: full))
    project.profile()
    recipe = project.plan("feed")["data"]["staging_recipes"][0]
    assert recipe["incremental_unit_test"] == "written"
    project.dex("transform", "apply")
    project.build()
    project.build()
    assert project.rows("stg_feed", ["is_deleted"]) == [(1,)]


# --- around the scaffold ---


def test_a_model_declared_in_another_file_keeps_its_payload_and_unit_tests(
    project: Project,
):
    _start(project, "orders")
    project.declare(h.sources("shop_raw", logs=["orders"]))
    (project.dbt / "models/schema.yml").write_text(
        "version: 2\nmodels:\n  - name: stg_orders\n    description: Ours.\n"
    )
    project.profile()
    planned = project.plan("orders")
    assert "tests/stg_orders_payload_parsed.sql" in planned["data"]["paths"]
    project.dex("transform", "apply")
    project.build()
    project.land(h.Landing().load("orders", "o9", 8, [("z", '{"cut": ')], day=2))
    with pytest.raises(AssertionError, match="stg_orders_payload_parsed"):
        project.build()


def test_a_project_with_no_test_path_still_scaffolds(project: Project):
    _start(project, "orders")
    project.declare(h.sources("shop_raw", logs=["orders"]))
    settings = project.dbt / "dbt_project.yml"
    settings.write_text(settings.read_text() + "test-paths: []\n")
    project.profile()
    assert "staging_recipes" in project.plan("orders")["data"]
    (project.dbt / "models/schema.yml").write_text(
        "version: 2\nmodels:\n  - name: stg_orders\n"
    )
    planned = project.plan("orders")
    assert any("no test of the payload" in w for w in planned["warnings"])


def test_a_source_moved_by_the_same_plan_is_read_where_it_goes(project: Project):
    from exmergo_dex_core.dbt_project import load
    from exmergo_dex_core.transform.plans import EditKind, PlanEdit
    from exmergo_dex_core.transform.raw_log_recipes import declared_logs

    project.declare(h.sources("old_raw", logs=["orders"]))
    (project.dbt / "target").mkdir()
    (project.dbt / "target/manifest.json").write_text(
        json.dumps(
            {
                "metadata": {},
                "nodes": {},
                "sources": {
                    "source.shop.shop_raw.orders": {
                        "resource_type": "source",
                        "source_name": "shop_raw",
                        "name": "orders",
                        "relation_name": '"w"."old_raw"."orders"',
                    }
                },
            }
        )
    )
    moved = PlanEdit(
        path="models/staging/sources.yml",
        kind=EditKind.SCHEMA_YML,
        new_content=h.sources("new_raw", logs=["orders"]),
    )
    view = load(project.dbt)
    assert declared_logs(view)[0].relation.endswith("old_raw.orders")
    assert declared_logs(view, [moved])[0].relation == "new_raw.orders"


def test_a_source_the_same_plan_leaves_to_jinja_is_no_longer_where_it_was(
    project: Project,
):
    from exmergo_dex_core.dbt_project import load
    from exmergo_dex_core.transform.plans import EditKind, PlanEdit
    from exmergo_dex_core.transform.raw_log_recipes import declared_logs

    project.declare(h.sources("old_raw", logs=["orders"]))
    source = {
        "resource_type": "source",
        "source_name": "shop_raw",
        "name": "orders",
        "relation_name": '"w"."old_raw"."orders"',
    }
    (project.dbt / "target").mkdir()
    (project.dbt / "target/manifest.json").write_text(
        json.dumps({"nodes": {}, "sources": {"source.shop.shop_raw.orders": source}})
    )
    moved = PlanEdit(
        path="models/staging/sources.yml",
        kind=EditKind.SCHEMA_YML,
        new_content=h.sources("{{ target.schema }}_raw", logs=["orders"]),
    )
    assert declared_logs(load(project.dbt), [moved])[0].relation is None


def test_a_source_whose_schema_only_dbt_knows_is_refused(project: Project):
    _start(project, "orders")
    project.declare(h.sources("{{ target.schema }}_raw", logs=["orders"]))
    project.profile()
    refused = project.plan("orders", ok=False)
    assert refused["data"]["reason_code"] == "source_relation_unresolved"


def test_a_column_named_as_the_macros_name_theirs_is_refused(project: Project):
    _start(project, "orders")
    with project.connect() as con:
        con.execute("alter table shop_raw.orders add column dex_version integer")
    project.declare(h.sources("shop_raw", logs=["orders"]))
    project.profile()
    refused = project.plan("orders", ok=False)
    assert refused["data"]["reason_code"] == "column_name_reserved"


def test_a_typed_declaration_of_the_model_stands_too(project: Project):
    from exmergo_dex_core import DexEngine
    from exmergo_dex_core.semantic_declarations import Declaration

    _start(project, "products")
    project.declare(h.sources("shop_raw", logs=["products"]))
    project.profile()
    said = Declaration(model="stg_products", description="Ours.", grain=["_dex_key"])
    with DexEngine.from_repo(project.root) as engine:
        result = engine.plan("stage", scaffold=["products"], declarations=[said])
    assert result.staging_recipes[0]["model"] == "stg_products"


def test_only_a_column_added_or_dropped_is_kept_from_the_splice():
    """A column that became nullable changes a test and no SQL."""

    from exmergo_dex_core.maintain.drift import DriftFinding
    from exmergo_dex_core.maintain.reconcile import _log_recipe_columns

    sql = (
        "select body from {{ dex_log_newest(log=source('a', 'b'), columns=['body']) }}"
    )

    def finding(code: str, column: str) -> DriftFinding:
        return DriftFinding(
            axis="schema", code=code, column=column, detail="", severity="low"
        )

    kept = [
        finding("nullability_changed", "body"),
        finding("column_added", "region"),
        finding("column_dropped", "body"),
    ]
    assert _log_recipe_columns(sql, kept) == kept[1:]
    # Whatever the order of the arguments, and by the list the macro returns: a word
    # in a comment or in the order is not a column.
    sql = """-- the newest region of each record
    select body from {{ dex_log_newest(key=['id'], order=['region'],
        columns=['id', "\\"Body\\""], log=source('a', 'b')) }}"""
    assert _log_recipe_columns(sql, kept) == kept[1:]
    reflected = [finding("column_added", "id"), finding("column_dropped", "gone")]
    assert _log_recipe_columns(sql, reflected) == []
    by_hand = "select body from {{ dex_log_newest(source('a', 'b'), cols) }}"
    assert _log_recipe_columns(by_hand, kept) == kept[1:]
    assert _log_recipe_columns("select body from x", kept) == []


def test_the_loads_relation_can_be_an_installed_packages_model(project: Project):
    from exmergo_dex_core.dbt_project import load
    from exmergo_dex_core.transform.raw_log_recipes import (
        RawLogRecipeError,
        _refuse_unknown_loads,
        declared_logs,
    )

    loads = {**h.declaration("products")["loads"], "relation": "ref('package_runs')"}
    project.declare(_changed("products", loads=loads))
    [log] = declared_logs(load(project.dbt))
    with pytest.raises(RawLogRecipeError):
        _refuse_unknown_loads(log, log.raw_log, load(project.dbt), [])
    (project.dbt / "target").mkdir()
    node = {"resource_type": "model", "name": "package_runs", "package_name": "loader"}
    (project.dbt / "target/manifest.json").write_text(
        json.dumps({"nodes": {"model.loader.package_runs": node}, "sources": {}})
    )
    _refuse_unknown_loads(log, log.raw_log, load(project.dbt), [])


# --- the macros alone ---


def _rows(statement: str, *setup: str) -> list[tuple[Any, ...]]:
    with duckdb.connect() as con:
        for sql in setup:
            con.execute(sql)
        return con.execute(statement).fetchall()


def test_a_delete_takes_the_version_one_earlier_row_had():
    """`(2, 1)` and a late `(1, 100)` never make `(2, 100)`, so `(2, 2)` wins."""

    rows = _macros("duckdb").dex_log_newest(
        "log",
        key=["id"],
        order=["dex_settled_1", "dex_settled_2", "seen"],
        columns=["id", "major", "minor", "op", "seen"],
        settle={"version_major": "major", "version_minor": "minor"},
        arrival=["seen"],
        gone="op = 'delete'",
    )
    log = "create table log(id int, major int, minor int, op varchar, seen int)"
    three = (
        "insert into log values (1,2,1,'u',1), (1,1,100,'u',2), "
        "(1,null,null,'delete',3)"
    )
    read = f"select op, version_major, version_minor from {rows} as r"  # noqa: S608
    assert _rows(read, log, three) == [("delete", 2, 1)]
    newer = "insert into log values (1,2,2,'u',4)"
    assert _rows(read, log, three, newer) == [("u", 2, 2)]


def test_a_delete_that_arrived_with_a_live_row_is_the_newer():
    rows = _macros("duckdb").dex_log_newest(
        "log",
        key=["id"],
        order=["dex_settled_1", "seen"],
        columns=["id", "v", "op", "seen"],
        settle={"version_v": "v"},
        arrival=["seen"],
        gone="op = 'delete'",
    )
    log = "create table log(id int, v int, op varchar, seen int)"
    read = f"select op, version_v from {rows} as r"  # noqa: S608
    live, gone = "(1, 5, 'u', 1)", "(1, null, 'delete', 1)"
    for pair in (f"{live}, {gone}", f"{gone}, {live}"):
        landed = f"insert into log values {pair}"  # noqa: S608
        assert _rows(read, log, landed) == [("delete", 5)]


@pytest.mark.parametrize(
    ("newer", "left"),
    [
        # It landed rows after the model read the ledger: the next run takes them.
        ("insert into log values ('x', 'L2', 'upsert', 1)", [("x", "L1")]),
        ("insert into log values ('x', 'L2', 'delete', 1)", []),
        # Added and deleted in one load: no row of it is left to take.
        (
            "insert into log values ('x', 'L2', 'upsert', 1), ('x', 'L2', 'delete', 2)",
            [],
        ),
        ("select 1", []),
    ],
)
def test_the_clean_up_waits_for_a_load_the_model_has_not_taken(
    newer: str, left: list[tuple[str, str]]
):
    drop = _macros("duckdb").dex_log_drop_superseded(
        "held",
        log="log",
        key=["k"],
        order=["seq"],
        columns=["k", "run", "op", "seq"],
        load="run",
        loads="runs",
        load_id="id",
        started_at="began",
        window="part",
        complete="done",
        gone="op = 'delete'",
    )
    with duckdb.connect() as con:
        for sql in (
            "create table log(k varchar, run varchar, op varchar, seq int)",
            "insert into log values ('x', 'L1', 'upsert', 1)",
            "create table runs(id varchar, began int, part varchar, done boolean)",
            "insert into runs values ('L1', 1, 'w', true), ('L2', 2, 'w', true)",
            "create table held as select 'x' k, 'L1' run, 'w' load_window",
            newer,
            drop,
        ):
            con.execute(sql)
        assert con.execute("select k, run from held").fetchall() == left


def test_motherduck_gets_the_models_duckdb_gets(project: Project):
    """Its models build on a DuckDB mirror, and its name is no SQL dialect."""

    from exmergo_dex_core.storage import FilesystemStore
    from exmergo_dex_core.transform.scaffold import scaffold

    _start(project, *h.LOGS)
    project.declare()
    project.profile()
    store = FilesystemStore(project.root)
    duckdb_edits = scaffold(list(h.LOGS), store, project.dbt).edits
    cache = store.load_cache()
    cache.provenance.connector = "motherduck"
    store.save_cache(cache)
    assert scaffold(list(h.LOGS), store, project.dbt).edits == duckdb_edits


def test_the_model_declares_its_grain_and_which_records_belong(project: Project):
    """Every log of one layout has the same key column, so left undeclared each model
    is drafted as the parent of the next, and a correct build is reported."""

    _start(project, "products", "deals")
    project.declare(h.sources("shop_raw", logs=["products", "deals"]))
    project.profile()
    planned = project.plan("products", "deals")
    project.dex("transform", "apply")
    [entry] = yaml.safe_load(
        (project.dbt / "models/staging/stg_products.yml").read_text()
    )["models"]
    stated = entry["config"]["meta"]["dex"]
    assert stated["grain"] == ["_dex_key"]
    assert stated["assumptions"][0]["evidence"] == "contract"
    assert stated["assumptions"][0]["column"] == "_dex_key"
    built = project.dex(
        "transform",
        "build",
        "--target",
        "dev",
        "--verify",
        "--for-plan",
        planned["data"]["plan_id"],
    )
    assert built["data"]["completion"]["outcome"] == "validated"
    assert built["data"]["verification"]["findings"] == []


def test_the_callers_own_declaration_of_the_model_stands(project: Project):
    _start(project, "products")
    project.declare(h.sources("shop_raw", logs=["products"]))
    project.profile()
    payload = project.root / "edits.json"
    said = {"model": "stg_products", "description": "Ours.", "grain": ["_dex_key"]}
    payload.write_text(json.dumps({"edits": [], "declarations": [said]}))
    project.plan("products", edits_file=payload)
    project.dex("transform", "apply")
    [entry] = yaml.safe_load(
        (project.dbt / "models/staging/stg_products.yml").read_text()
    )["models"]
    assert entry["description"] == "Ours."
    assert "assumptions" not in entry["config"]["meta"]["dex"]


def test_drift_on_a_log_is_not_spliced_into_its_model(project: Project):
    """The macro names the log's columns too, so an edit to the final select alone
    would break the build."""

    _start(project, "products")
    project.declare(h.sources("shop_raw", logs=["products"]))
    project.profile()
    project.plan("products")
    project.dex("transform", "apply")
    warehouse = ["--path", str(project.warehouse)]
    project.dex(*warehouse, "maintain", "snapshot")
    with project.connect() as con:
        con.execute("alter table shop_raw.products add column region varchar")
        con.execute("alter table shop_raw.products drop column _dex_stream")
    project.dex(*warehouse, "maintain", "schema")
    found = project.dex(*warehouse, "maintain", "reconcile", "schema")["data"]
    assert all(p["kind"] == "advisory" for p in found["proposals"])
    assert {
        p["column"]
        for p in found["proposals"]
        if p["reason_code"] == "column_read_by_logic"
    } == {"_dex_stream", "region"}
    assert found.get("plan_id") is None


def test_a_long_models_unit_test_fits_the_name_postgres_allows():
    from exmergo_dex_core.transform.raw_log_recipes import _test_name

    assert _test_name("stg_orders") == "stg_orders_next_run"
    names = {_test_name(f"stg_{'x' * 60}_{n}") for n in range(3)}
    assert len(names) == 3
    assert max(map(len, names)) <= 63


# --- every dialect ---

DIALECTS = (
    "duckdb",
    "bigquery",
    "snowflake",
    "databricks",
    "redshift",
    "postgres",
    "clickhouse",
    "trino",
)


def _macros(dialect: str) -> Any:
    """The shipped macros as dbt would dispatch them on ``dialect``."""

    from importlib import resources

    import jinja2

    folder = resources.files("exmergo_dex_core.transform") / "assets" / "macros"
    names = [
        "dex_payload",
        "dex_log_versions",
        "dex_log_newest",
        "dex_log_latest_load",
        "dex_log_still_present",
        "dex_log_latest_slices",
    ]
    text = "\n".join((folder / f"{n}.sql").read_text(encoding="utf-8") for n in names)
    text = text[: text.index("{% test ")] + text[text.index("{% endtest %}") + 13 :]

    class Adapter:
        @staticmethod
        def dispatch(name: str) -> Any:
            return getattr(module, f"{dialect}__{name}", None) or getattr(
                module, f"default__{name}"
            )

    env = jinja2.Environment(extensions=["jinja2.ext.do"])  # noqa: S701
    module = env.from_string(text, globals={"adapter": Adapter}).make_module()
    return module


@pytest.mark.parametrize("dialect", DIALECTS)
def test_every_recipe_is_one_statement_on_every_dialect(dialect: str):
    import sqlglot

    macros = _macros(dialect)
    parsed = macros.dex_payload("body")
    value = macros.dex_payload_value(parsed, ["it's", "a.b"], "timestamp")
    common = {
        "key": ["id"],
        "order": ["dex_settled_1", "seen_at"],
        "columns": ["id", "body", "seen_at", "run"],
        "settle": {"version_at": value},
        "arrival": ["seen_at"],
        "gone": "op = 'delete'",
    }
    loads = {
        "load": "run",
        "loads": "runs",
        "load_id": "run_id",
        "started_at": "started_at",
    }
    statements = [
        macros.dex_log_newest("log", **common, observed_at="seen_at", existing="held"),
        macros.dex_log_newest("log", **common),
        macros.dex_log_latest_load("log", **common, **loads, complete="done"),
        macros.dex_log_still_present("log", **common, **loads, full="done"),
        macros.dex_log_latest_slices(
            "log", **common, **loads, window="part", complete="done", existing="held"
        ),
    ]
    for kind in ("string", "integer", "number", "boolean", "date", "timestamp"):
        read = macros.dex_payload_value(parsed, ["a"], kind)
        statements.append(f"(select {read} as v from log)")  # noqa: S608
    for statement in statements:
        sql = f"select * from {statement} as dex_log"  # noqa: S608
        assert len(sqlglot.parse(sql, dialect=dialect)) == 1, sql
    dropped = macros.dex_log_drop_superseded(
        "held", "log", **common, **loads, window="part", complete="done"
    )
    assert len(sqlglot.parse(dropped, dialect=dialect)) == 1


def test_empty_macro_paths_refuse_the_scaffold_by_name(project: Project):
    _start(project, "orders")
    project.declare(h.sources("shop_raw", logs=["orders"]))
    settings = project.dbt / "dbt_project.yml"
    settings.write_text(settings.read_text() + "macro-paths: []\n")
    project.profile()
    refused = project.plan("orders", ok=False)
    assert refused["status"] == "error"
    assert refused["reason"] == "request"
    assert "`macro-paths` is empty" in refused["errors"][0]
    assert project.dex("transform", "plans")["data"]["plans"] == []
