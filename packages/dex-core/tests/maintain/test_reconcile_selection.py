"""maintain reconcile for selected findings (#2048): the plan holds their edits and
no others, and the result says what it means for the findings left out."""

from __future__ import annotations

import json

import pytest

from exmergo_dex_core import DexEngine
from exmergo_dex_core.errors import RequestError

_ORDERS_SQL = "models/staging/stg_orders.sql"
_ORDERS_YML = "models/staging/stg_orders.yml"
_CUSTOMERS_SQL = "models/staging/stg_customers.sql"
_CUSTOMERS_YML = "models/staging/stg_customers.yml"

_CUSTOMERS_MODEL = (
    "select\n    id,\n    name,\n    email,\n    created_at\n"
    "from {{ source('main', 'customers') }}\n"
)
_CUSTOMERS_ENTRY = (
    "  - name: stg_customers\n"
    "    columns:\n"
    "      - name: id\n"
    "        tests: [not_null]\n"
    "      - name: name\n"
)


@pytest.fixture
def two_tables(maintain_repo):
    """Both source tables staged, each declared in its own file."""

    maintain_repo.edit(_CUSTOMERS_SQL, _CUSTOMERS_MODEL)
    maintain_repo.edit(_CUSTOMERS_YML, f"version: 2\n\nmodels:\n{_CUSTOMERS_ENTRY}")
    maintain_repo.dex("explore", "map")
    maintain_repo.snapshot()
    return maintain_repo


def _drift(repo, *statements: str) -> dict[tuple[str, str, str], str]:
    """The drift ``statements`` make, as ``(code, table, column) -> finding_id``."""

    repo.sql(*statements)
    rc, payload = repo.dex("maintain", "check")
    assert rc == 0, payload
    return {
        (
            f["code"],
            (f["identifier"] or "").rsplit(".", 1)[-1],
            f["column"] or "",
        ): f["finding_id"]
        for f in payload["data"]["findings"]
    }


def _reconcile(repo, *argv: str) -> dict:
    rc, payload = repo.dex("maintain", "reconcile", *argv)
    assert rc == 0 and payload["status"] == "ok", payload
    return payload


def _apply(repo, plan_id: str) -> dict:
    return repo.dex("transform", "apply", plan_id)[1]


def _read(repo, path: str) -> str:
    return (repo.root / path).read_text(encoding="utf-8")


_ADD_BOTH = (
    "ALTER TABLE orders ADD COLUMN discount DOUBLE",
    "ALTER TABLE customers ADD COLUMN segment VARCHAR",
)


def test_one_finding_yields_a_plan_of_only_its_files(two_tables):
    ids = _drift(two_tables, *_ADD_BOTH)
    wanted = ids["column_added", "customers", "segment"]

    payload = _reconcile(two_tables, "--finding", wanted)
    data = payload["data"]

    assert {d["path"] for d in payload["diffs"]} == {_CUSTOMERS_SQL, _CUSTOMERS_YML}
    assert data["answers"] == [
        {
            "plan_id": data["plan_id"],
            "paths": [_CUSTOMERS_SQL, _CUSTOMERS_YML],
            "finding_ids": [wanted],
        }
    ]
    assert [p["finding_ids"] for p in data["proposals"]] == [[wanted]]
    assert data["selection"]["finding_ids"] == [wanted]
    assert data["selection"]["left_out"] == len(ids) - 1
    assert data["selection"]["also_answered"] == []
    assert data["selection"]["shared_files"] == []


@pytest.mark.parametrize("first", [0, 1])
def test_plans_for_two_tables_apply_in_either_order(two_tables, first):
    """Both plans are made before either is applied, as a host publishing one
    change per finding makes them."""

    ids = _drift(two_tables, *_ADD_BOTH)
    plans = [
        _reconcile(two_tables, "--finding", ids[key])["data"]["plan_id"]
        for key in (
            ("column_added", "orders", "discount"),
            ("column_added", "customers", "segment"),
        )
    ]
    for plan_id in (plans[first], plans[1 - first]):
        applied = _apply(two_tables, plan_id)
        assert applied["status"] == "ok", applied

    assert "discount" in _read(two_tables, _ORDERS_SQL)
    assert "segment" in _read(two_tables, _CUSTOMERS_SQL)


def test_the_drift_report_keeps_the_findings_left_out(two_tables):
    ids = _drift(two_tables, *_ADD_BOTH)
    path = two_tables.root / ".dex" / "drift.json"
    before = path.read_text(encoding="utf-8")

    _reconcile(two_tables, "--finding", ids["column_added", "orders", "discount"])

    assert path.read_text(encoding="utf-8") == before


def test_a_relation_selects_every_finding_on_it(two_tables):
    ids = _drift(two_tables, *_ADD_BOTH, "ALTER TABLE orders DROP COLUMN status")

    payload = _reconcile(two_tables, "schema", "--relation", "main.orders")

    chosen = set(payload["data"]["selection"]["finding_ids"])
    # The schema axis only: `orders` may drift on others too.
    assert ids["column_added", "orders", "discount"] in chosen
    assert ids["column_dropped", "orders", "status"] in chosen
    assert ids["column_added", "customers", "segment"] not in chosen
    assert {d["path"] for d in payload["diffs"]} == {_ORDERS_SQL, _ORDERS_YML}


def test_names_repeat_and_split_on_commas(two_tables):
    ids = _drift(two_tables, *_ADD_BOTH)
    orders = ids["column_added", "orders", "discount"]
    customers = ids["column_added", "customers", "segment"]

    repeated = _reconcile(two_tables, "--finding", orders, "--finding", customers)
    joined = _reconcile(two_tables, "--finding", f"{orders},{customers}")
    mixed = _reconcile(two_tables, "--finding", orders, "--relation", "customers")

    for payload in (repeated, joined, mixed):
        assert set(payload["data"]["selection"]["finding_ids"]) >= {orders, customers}
    assert repeated["data"]["plan_id"] == joined["data"]["plan_id"]


@pytest.mark.parametrize(
    ("argv", "named"),
    [
        (("--finding", "feedfacefeedface"), "no finding 'feedfacefeedface'"),
        (("--relation", "payments"), "relation named 'payments'"),
        (("--finding", " , "), "names no finding"),
    ],
)
def test_a_selection_that_matches_nothing_is_refused_by_name(two_tables, argv, named):
    _drift(two_tables, *_ADD_BOTH)
    rc, payload = two_tables.dex("maintain", "reconcile", *argv)
    assert rc != 0
    assert (payload["status"], payload["reason"]) == ("error", "request")
    assert named in payload["errors"][0]
    assert not (two_tables.root / ".dex" / "plans").exists()


def test_one_unmatched_name_refuses_the_whole_selection(two_tables):
    ids = _drift(two_tables, *_ADD_BOTH)
    rc, payload = two_tables.dex(
        "maintain",
        "reconcile",
        "--finding",
        ids["column_added", "orders", "discount"],
        "--finding",
        "gone",
    )
    assert rc != 0 and "no finding 'gone'" in payload["errors"][0]


def test_a_finding_of_another_class_is_refused_with_its_axis(two_tables):
    ids = _drift(two_tables, *_ADD_BOTH)
    wanted = ids["column_added", "orders", "discount"]
    rc, payload = two_tables.dex("maintain", "reconcile", "grain", "--finding", wanted)
    assert rc != 0
    assert "is on the schema axis, not grain" in payload["errors"][0]


def test_two_findings_in_one_file_say_the_second_plan_is_made_after(two_tables):
    ids = _drift(
        two_tables,
        "ALTER TABLE orders ADD COLUMN discount DOUBLE",
        "ALTER TABLE orders ADD COLUMN coupon VARCHAR",
    )
    first = ids["column_added", "orders", "discount"]
    second = ids["column_added", "orders", "coupon"]

    payload = _reconcile(two_tables, "--finding", first)
    data = payload["data"]

    assert "discount" in payload["diffs"][0]["unified"]
    assert all("coupon" not in d["unified"] for d in payload["diffs"])
    assert data["answers"][0]["finding_ids"] == [first]
    assert data["selection"]["shared_files"] == [
        {"path": path, "plan_id": data["plan_id"], "finding_ids": [second]}
        for path in (_ORDERS_SQL, _ORDERS_YML)
    ]
    assert any(_ORDERS_SQL in w and "again" in w for w in payload["warnings"])

    # What the warning says: the older plan conflicts, one made after applies.
    stale = _reconcile(two_tables, "--finding", second)["data"]["plan_id"]
    assert _apply(two_tables, data["plan_id"])["status"] == "ok"
    assert _apply(two_tables, stale)["status"] == "needs_confirmation"
    fresh = _reconcile(two_tables, "--finding", second)["data"]["plan_id"]
    assert _apply(two_tables, fresh)["status"] == "ok"
    written = _read(two_tables, _ORDERS_SQL)
    assert "discount" in written and "coupon" in written


def test_two_tables_declared_in_one_yaml_share_only_that_file(maintain_repo):
    orders = _read(maintain_repo, _ORDERS_YML)
    (maintain_repo.root / _ORDERS_YML).unlink()
    shared = "models/staging/schema.yml"
    maintain_repo.edit(shared, orders + _CUSTOMERS_ENTRY)
    maintain_repo.edit(_CUSTOMERS_SQL, _CUSTOMERS_MODEL)
    maintain_repo.dex("explore", "map")
    maintain_repo.snapshot()
    ids = _drift(maintain_repo, *_ADD_BOTH)

    data = _reconcile(
        maintain_repo, "--finding", ids["column_added", "orders", "discount"]
    )["data"]

    assert data["selection"]["shared_files"] == [
        {
            "path": shared,
            "plan_id": data["plan_id"],
            "finding_ids": [ids["column_added", "customers", "segment"]],
        }
    ]


def test_a_finding_that_needs_the_same_edit_is_answered_too(maintain_repo):
    """The source and the staging model built from it lose the same key, and one
    `unique` test on the staging model is the edit for both."""

    maintain_repo.edit(
        _ORDERS_YML, _read(maintain_repo, _ORDERS_YML).replace("unique, ", "")
    )
    maintain_repo.dex("explore", "map")
    maintain_repo.snapshot()
    ids = _drift(
        maintain_repo,
        "INSERT INTO orders SELECT * FROM orders WHERE order_id <= 10",
        "INSERT INTO stg_orders SELECT * FROM stg_orders WHERE order_id <= 10",
    )
    source = ids["key_lost_uniqueness", "orders", "order_id"]
    staged = ids["key_lost_uniqueness", "stg_orders", "order_id"]

    payload = _reconcile(maintain_repo, "--finding", source)
    data = payload["data"]

    assert data["selection"]["also_answered"] == [staged]
    assert data["selection"]["shared_files"] == []
    # The advisory's test edit counts: it is what the finding calls for.
    assert data["answers"][0]["finding_ids"] == [source, staged]
    assert any("the same edit" in w for w in payload["warnings"])


def test_a_dropped_column_does_not_answer_the_lost_key_on_it(maintain_repo):
    """The plan leaves the lost key's test nowhere to go, which is not a repair."""

    maintain_repo.edit(
        _ORDERS_YML, _read(maintain_repo, _ORDERS_YML).replace("unique, ", "")
    )
    maintain_repo.dex("explore", "map")
    maintain_repo.snapshot()
    ids = _drift(
        maintain_repo,
        "ALTER TABLE orders DROP COLUMN order_id",
        "INSERT INTO stg_orders SELECT * FROM stg_orders WHERE order_id <= 10",
    )
    lost = ids["key_lost_uniqueness", "stg_orders", "order_id"]

    data = _reconcile(
        maintain_repo, "--finding", ids["column_dropped", "orders", "order_id"]
    )["data"]

    assert lost not in data["selection"]["also_answered"]
    assert {s["path"]: s["finding_ids"] for s in data["selection"]["shared_files"]}.get(
        _ORDERS_YML
    ) == [lost]


def test_a_lost_key_on_another_table_does_not_answer_this_one(two_tables):
    """Same code, same column name, another model: the orders plan only drops the
    column, so the orders key is still open."""

    two_tables.edit(
        _ORDERS_YML,
        _read(two_tables, _ORDERS_YML)
        .replace("unique, ", "")
        .replace("order_id", "id"),
    )
    two_tables.edit(
        _ORDERS_SQL, _read(two_tables, _ORDERS_SQL).replace("order_id", "id")
    )
    two_tables.sql(
        "ALTER TABLE orders RENAME COLUMN order_id TO id",
        "ALTER TABLE stg_orders RENAME COLUMN order_id TO id",
    )
    two_tables.dex("explore", "map")
    two_tables.snapshot()
    ids = _drift(
        two_tables,
        "ALTER TABLE orders DROP COLUMN id",
        "INSERT INTO stg_orders SELECT * FROM stg_orders WHERE id <= 10",
        "INSERT INTO customers SELECT * FROM customers WHERE id <= 5",
    )
    lost = ids["key_lost_uniqueness", "stg_orders", "id"]

    data = _reconcile(
        two_tables,
        "--finding",
        ids["column_dropped", "orders", "id"],
        "--finding",
        ids["key_lost_uniqueness", "customers", "id"],
    )["data"]

    assert lost not in data["selection"]["also_answered"]
    shared = {s["path"]: s["finding_ids"] for s in data["selection"]["shared_files"]}
    assert lost in shared[_ORDERS_YML]


def test_a_left_out_drop_does_not_hide_the_lost_key_beside_it(maintain_repo):
    maintain_repo.edit(
        _ORDERS_YML, _read(maintain_repo, _ORDERS_YML).replace("unique, ", "")
    )
    maintain_repo.dex("explore", "map")
    maintain_repo.snapshot()
    ids = _drift(
        maintain_repo,
        "ALTER TABLE orders ADD COLUMN discount DOUBLE",
        "ALTER TABLE orders DROP COLUMN order_id",
        "INSERT INTO stg_orders SELECT * FROM stg_orders WHERE order_id <= 10",
    )

    data = _reconcile(
        maintain_repo, "--finding", ids["column_added", "orders", "discount"]
    )["data"]

    shared = {s["path"]: s["finding_ids"] for s in data["selection"]["shared_files"]}
    assert set(shared[_ORDERS_YML]) == {
        ids["column_dropped", "orders", "order_id"],
        ids["key_lost_uniqueness", "stg_orders", "order_id"],
    }


def test_a_test_change_the_project_already_holds_is_not_an_answer():
    from exmergo_dex_core.dbt_project import DbtProjectView, SourceFile
    from exmergo_dex_core.maintain.drift import DriftFinding
    from exmergo_dex_core.maintain.reconcile import build
    from exmergo_dex_core.maintain.selection import edited_paths
    from exmergo_dex_core.maintain.snapshot import Snapshot, WarehouseBaseline

    contents = {
        _CUSTOMERS_SQL: _CUSTOMERS_MODEL,
        _CUSTOMERS_YML: f"version: 2\n\nmodels:\n{_CUSTOMERS_ENTRY}",
        # The model's source() resolves through its declaration (#2213).
        "models/staging/_dex_sources.yml": (
            "version: 2\n\nsources:\n  - name: main\n    schema: main\n"
            "    tables:\n      - name: customers\n"
        ),
    }
    view = DbtProjectView(
        root=".",
        project_name="p",
        profile_name="p",
        files={
            path: SourceFile(path=path, content=text, sha256="x")
            for path, text in contents.items()
        },
    )
    added, nullable = (
        DriftFinding(
            axis="schema",
            code=code,
            identifier="db.main.customers",
            column=column,
            detail="",
            data=data,
        )
        for code, column, data in (
            ("column_added", "segment", {"data_type": "INTEGER"}),
            ("nullability_changed", "name", {"nullable_after": True}),
        )
    )
    snap = Snapshot(
        created_at="2026-07-03T10:00:00+00:00",
        connector="duckdb",
        warehouse=WarehouseBaseline(datasets=[]),
    )

    proposals, edits, _warnings = build([added, nullable], snap, None, view)

    assert set(edited_paths(proposals, edits)) == {added.finding_id}
    [covered] = [p for p in proposals if p.kind == "advisory"]
    assert covered.finding_ids == [nullable.finding_id]


def test_a_drop_whose_possible_rename_was_left_out_says_so(two_tables):
    ids = _drift(two_tables, "ALTER TABLE orders RENAME COLUMN status TO state")
    rename = ids["possible_rename", "orders", "state"]

    for key in (
        ("column_dropped", "orders", "status"),
        ("column_added", "orders", "state"),
    ):
        warnings = _reconcile(two_tables, "--finding", ids[key])["warnings"]
        assert any(rename in w and "rename" in w for w in warnings), key

    both = _reconcile(two_tables, "--relation", "main.orders")
    assert not any("is not selected" in w for w in both["warnings"])


def test_advice_to_re_baseline_counts_what_it_would_accept(two_tables):
    ids = _drift(two_tables, *_ADD_BOTH)
    wanted = ids["column_added", "orders", "discount"]
    assert (
        _apply(
            two_tables, _reconcile(two_tables, "--finding", wanted)["data"]["plan_id"]
        )["status"]
        == "ok"
    )

    payload = _reconcile(two_tables, "--finding", wanted)

    [proposal] = payload["data"]["proposals"]
    assert proposal["kind"] == "advisory" and proposal["finding_ids"] == [wanted]
    assert "plan_id" not in payload["data"] and "answers" not in payload["data"]
    assert any(
        f"accepts the {len(ids) - 1} finding(s)" in w for w in payload["warnings"]
    )


def test_without_a_selection_the_plan_still_lists_what_it_answers(two_tables):
    ids = _drift(two_tables, *_ADD_BOTH)

    data = _reconcile(two_tables, "schema")["data"]

    assert "selection" not in data
    assert set(data["answers"][0]["finding_ids"]) >= {
        ids["column_added", "orders", "discount"],
        ids["column_added", "customers", "segment"],
    }


def test_python_and_the_cli_return_the_same_selection(two_tables):
    ids = _drift(two_tables, *_ADD_BOTH)
    wanted = ids["column_added", "orders", "discount"]
    cli = _reconcile(two_tables, "--finding", wanted, "--relation", "customers")["data"]
    cli.pop("hint")

    with DexEngine.from_repo(str(two_tables.root)) as engine:
        result = engine.reconcile(findings=[wanted], relations=["customers"])
        with pytest.raises(RequestError, match="names no finding"):
            engine.reconcile(findings=[])

    assert json.loads(json.dumps(result.data())) == cli
