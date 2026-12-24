"""maintain reconcile for a rename a person confirmed (#2054): the plan renames the
column wherever it goes, and stores nothing where the finding does not hold."""

from __future__ import annotations

import json
from types import SimpleNamespace

import pytest

from exmergo_dex_core import DexEngine
from exmergo_dex_core.errors import RequestError

SQL = "models/staging/stg_orders.sql"
YML = "models/staging/stg_orders.yml"
SOURCES = "models/staging/_dex_sources.yml"
SEMANTIC = "models/marts/orders_semantic.yml"
MART = "models/marts/fct_orders.sql"
MART_YML = "models/marts/fct_orders.yml"

RENAME = "ALTER TABLE orders RENAME COLUMN status TO state"
CONFIRM = ("--rename", "main.orders.status=state")

MART_SQL = (
    "select\n    order_id,\n    status,\n    amount\n"
    "from {{ ref('stg_orders') }}\nwhere status <> 'returned'\n"
)


@pytest.fixture
def shop(maintain_repo):
    """The baseline, with a mart that passes `status` through and tests it."""

    maintain_repo.edit(MART, MART_SQL)
    maintain_repo.edit(
        MART_YML,
        "version: 2\n\nmodels:\n  - name: fct_orders\n"
        "    description: The status of each order.\n"
        "    columns:\n"
        "      - name: status  # shown on the dashboard\n"
        "        tests:\n          - not_null\n",
    )
    maintain_repo.snapshot()
    return maintain_repo


def _check(repo, *statements: str) -> dict[tuple[str, str], str]:
    repo.sql(*statements)
    rc, payload = repo.dex("maintain", "schema")
    assert rc == 0, payload
    return {
        (f["code"], f["column"] or ""): f["finding_id"]
        for f in payload["data"]["findings"]
    }


def _reconcile(repo, *argv: str) -> dict:
    rc, payload = repo.dex("maintain", "reconcile", *argv)
    assert rc == 0 and payload["status"] == "ok", payload
    return payload


def _refused(repo, *argv: str) -> str:
    before = _plans(repo)
    rc, payload = repo.dex("maintain", "reconcile", *argv)
    assert rc != 0 and payload["status"] == "error", payload
    assert payload["reason"] == "request", payload
    assert _plans(repo) == before, "a refusal stores nothing"
    return " ".join(payload["errors"])


def _plans(repo) -> set[str]:
    return {p.name for p in (repo.root / ".dex" / "plans").glob("*")}


def _read(repo, path: str) -> str:
    return (repo.root / path).read_text(encoding="utf-8")


def _apply(repo, payload: dict) -> None:
    rc, applied = repo.dex("transform", "apply", payload["data"]["plan_id"])
    assert rc == 0 and applied["status"] == "ok", applied


def _advisory(payload: dict, code: str = "possible_rename") -> dict:
    (proposal,) = [p for p in payload["data"]["proposals"] if p["finding_code"] == code]
    assert proposal["kind"] == "advisory", proposal
    return proposal


def test_a_confirmed_rename_updates_the_staging_model_and_the_references(shop):
    ids = _check(shop, RENAME)
    payload = _reconcile(shop, *CONFIRM)
    data = payload["data"]

    (proposal,) = data["proposals"]
    assert proposal["kind"] == "mechanical"
    assert proposal["finding_code"] == "possible_rename"
    assert proposal["reason_code"] is None and proposal["needs"] is None
    assert set(proposal["finding_ids"]) == set(ids.values())
    assert data["answers"][0]["finding_ids"] == sorted(ids.values())
    assert set(proposal["paths"]) == {SQL, SOURCES, SEMANTIC, MART, MART_YML}
    assert any("fct_orders" in w and "dashboard" in w for w in payload["warnings"])

    _apply(shop, payload)
    assert "        state,\n" in _read(shop, SQL)
    assert "status" not in _read(shop, SQL)
    assert "          - name: state\n" in _read(shop, SOURCES)
    assert _read(shop, MART) == MART_SQL.replace("status", "state")
    mart_yml = _read(shop, MART_YML)
    assert "- name: state  # shown on the dashboard\n" in mart_yml
    assert "The status of each order." in mart_yml


def test_a_dimension_keeps_its_name_and_states_the_column(shop):
    """Metrics and filters read the member's name, which did not change."""

    _check(shop, RENAME)
    _apply(shop, _reconcile(shop, *CONFIRM))
    assert (
        "      - name: status\n        expr: state\n        type: categorical\n"
        in _read(shop, SEMANTIC)
    )


def test_an_unconfirmed_rename_proposes_no_rename_edit(shop):
    _check(shop, RENAME)
    payload = _reconcile(shop)
    proposal = _advisory(payload)
    assert (proposal["reason_code"], proposal["needs"]) == (
        "rename_unconfirmed",
        "decision",
    )
    assert "orders.status=state" in proposal["action"]
    assert MART not in {d["path"] for d in payload["diffs"]}


def test_the_action_names_a_command_that_works(shop):
    _check(shop, RENAME)
    action = _advisory(_reconcile(shop))["action"]
    argument = action.split("--rename ")[1].split("`")[0]
    assert _reconcile(shop, "--rename", argument)["data"]["plan_id"]


def test_several_candidates_need_the_chosen_one_named(shop):
    _check(shop, RENAME, "ALTER TABLE orders ADD COLUMN channel VARCHAR")
    assert "<new column>" in _advisory(_reconcile(shop))["action"]
    message = _refused(shop, "--rename", "orders.status=phase")
    assert "channel" in message and "state" in message

    payload = _reconcile(shop, *CONFIRM)
    _apply(shop, payload)
    # The candidate not chosen is a column of its own.
    assert "channel" in _read(shop, SQL) and "state" in _read(shop, SQL)


@pytest.mark.parametrize(
    ("argument", "says"),
    [
        ("main.orders.status", "is not a rename"),
        ("status=state", "is not a rename"),
        ("main.orders.status=", "is not a rename"),
        ("main.customers.status=state", "no possible rename"),
        ("main.orders.amount=state", "no possible rename"),
        ("main.orders.status=amount", "is not a column"),
        (" , ", "names no rename"),
    ],
)
def test_a_confirmation_that_answers_no_finding_is_refused(shop, argument, says):
    _check(shop, RENAME)
    assert says in _refused(shop, "--rename", argument)


def test_one_bad_confirmation_plans_neither(shop):
    _check(shop, RENAME)
    _refused(shop, *CONFIRM, "--rename", "main.orders.amount=total")


def test_one_old_column_has_one_new_name(shop):
    _check(shop, RENAME, "ALTER TABLE orders ADD COLUMN channel VARCHAR")
    message = _refused(shop, *CONFIRM, "--rename", "main.orders.status=channel")
    assert "twice" in message


def test_another_axis_is_refused(shop):
    _check(shop, RENAME)
    assert "schema finding" in _refused(shop, "grain", *CONFIRM)


def test_a_finding_that_no_longer_holds_stores_nothing(shop):
    _check(shop, RENAME)
    _check(shop, "ALTER TABLE orders RENAME COLUMN state TO status")
    assert "no possible rename" in _refused(shop, *CONFIRM)


def test_a_report_from_another_baseline_stores_nothing(shop):
    _check(shop, RENAME)
    path = shop.root / ".dex" / "snapshot.json"
    snapshot = json.loads(path.read_text(encoding="utf-8"))
    snapshot["created_at"] = "2020-01-01T00:00:00+00:00"
    path.write_text(json.dumps(snapshot), encoding="utf-8")
    assert "another baseline" in _refused(shop, *CONFIRM)
    _reconcile(shop)  # without a confirmation it is a warning, as before


def test_the_walk_stops_where_the_column_gets_another_name(shop):
    shop.edit(SQL, _read(shop, SQL).replace("status,", "status as order_status,"))
    # This mart's own `status` is another column.
    shop.edit(
        MART,
        "select order_id, order_status, upper(order_status) as status\n"
        "from {{ ref('stg_orders') }}\n",
    )
    shop.edit(SEMANTIC, "")
    _check(shop, RENAME)
    payload = _reconcile(shop, *CONFIRM)
    assert {d["path"] for d in payload["diffs"]} == {SQL, SOURCES}
    _apply(shop, payload)
    assert "state as order_status," in _read(shop, SQL)


def test_a_model_already_naming_the_new_column_keeps_its_output(shop):
    shop.edit(SQL, _read(shop, SQL).replace("status,", "status as state,"))
    shop.edit(MART, MART_SQL.replace("status", "state"))
    shop.edit(MART_YML, _read(shop, MART_YML).replace("name: status", "name: state"))
    shop.edit(SEMANTIC, "")
    _check(shop, RENAME)
    payload = _reconcile(shop, *CONFIRM)
    assert {d["path"] for d in payload["diffs"]} == {SQL, SOURCES}


def test_a_join_to_another_input_with_the_name_is_not_written(shop):
    shop.edit(
        "models/staging/stg_refunds.sql",
        "select order_id, status from {{ source('main', 'refunds') }}\n",
    )
    shop.edit(
        MART,
        "select o.order_id, o.status, r.status as refund_status\n"
        "from {{ ref('stg_orders') }} o\n"
        "left join {{ ref('stg_refunds') }} r on r.order_id = o.order_id\n",
    )
    _check(shop, RENAME)
    payload = _reconcile(shop, *CONFIRM)
    proposal = _advisory(payload)
    assert (proposal["reason_code"], proposal["needs"]) == ("rename_not_placed", "edit")
    assert MART in proposal["action"] and "r.status" in proposal["action"]
    # Nor is the rename planned as the drop and the add it was said not to be.
    assert "plan_id" not in payload["data"]
    assert len(proposal["finding_ids"]) == 3


def test_a_join_whose_uses_are_all_the_renamed_column_is_written(shop):
    """Through import CTEs, against an input shown not to have the column."""

    shop.edit(
        MART,
        "with orders as (\n    select * from {{ ref('stg_orders') }}\n),\n"
        "customers as (\n    select * from {{ source('main', 'customers') }}\n)\n"
        "select orders.order_id, status, customers.name\n"
        "from orders\njoin customers on customers.id = orders.customer_id\n",
    )
    _check(shop, RENAME)
    _apply(shop, _reconcile(shop, *CONFIRM))
    assert "select orders.order_id, state, customers.name" in _read(shop, MART)


def test_a_new_name_already_taken_is_not_written(shop):
    shop.edit(
        MART,
        "select order_id, status, 'x' as state from {{ ref('stg_orders') }}\n",
    )
    _check(shop, RENAME)
    assert "leave two" in _advisory(_reconcile(shop, *CONFIRM))["action"]


@pytest.mark.parametrize(
    ("path", "content", "says"),
    [
        (
            MART,
            "{{ config(materialized='incremental', unique_key='status') }}\n"
            + MART_SQL,
            "named as text",
        ),
        (
            "models/marts/py_orders.py",
            "def model(dbt, session):\n    return dbt.ref('stg_orders')\n",
            "Python",
        ),
        (
            MART,
            "select {{ label('status') }} as x, status from {{ ref('stg_orders') }}\n",
            "passed to a macro",
        ),
        (MART_YML, "models: [\n", "YAML could not be parsed"),
    ],
)
def test_what_dex_cannot_rewrite_refuses_the_whole_rename(shop, path, content, says):
    _check(shop, RENAME)
    shop.edit(path, content)
    proposal = _advisory(_reconcile(shop, *CONFIRM))
    assert proposal["reason_code"] == "rename_not_placed"
    assert says in proposal["action"]


def test_a_package_model_reading_the_column_refuses(shop):
    shop.edit("packages.yml", "packages:\n  - package: acme/shop_source\n")
    package = "dbt_packages/shop_source"
    shop.edit(f"{package}/dbt_project.yml", 'name: shop_source\nversion: "1.0"\n')
    shop.edit(
        f"{package}/models/pkg_orders.sql",
        "select status from {{ source('main', 'orders') }}\n",
    )
    _check(shop, RENAME)
    assert "pkg_orders" in _advisory(_reconcile(shop, *CONFIRM))["action"]


def test_an_incremental_model_is_named_for_a_full_refresh(shop):
    shop.edit(MART, "{{ config(materialized='incremental') }}\n" + MART_SQL)
    _check(shop, RENAME)
    warnings = _reconcile(shop, *CONFIRM)["warnings"]
    assert any("fct_orders" in w and "--full-refresh" in w for w in warnings)


CUSTOMERS = "join {{ source('main', 'customers') }} c on o.customer_id = c.id\n"
JOINED = "from {{ source('main', 'orders') }} o\n" + CUSTOMERS


def test_a_star_over_another_input_does_not_carry_the_column(shop):
    shop.edit("models/marts/joined.sql", "select c.*\n" + JOINED)
    # Whatever this `status` is, it is not the renamed one.
    below = "select status from {{ ref('joined') }}\n"
    shop.edit("models/marts/below.sql", below)
    _check(shop, RENAME)
    payload = _reconcile(shop, *CONFIRM)
    assert not {"models/marts/joined.sql", "models/marts/below.sql"} & {
        d["path"] for d in payload["diffs"]
    }


def test_a_star_over_the_renamed_input_carries_it(shop):
    shop.edit("models/marts/joined.sql", "select o.*\n" + JOINED)
    shop.edit("models/marts/below.sql", "select status from {{ ref('joined') }}\n")
    _check(shop, RENAME)
    _apply(shop, _reconcile(shop, *CONFIRM))
    assert "select state from" in _read(shop, "models/marts/below.sql")


def test_a_star_that_may_bring_two_is_not_written(shop):
    shop.edit(
        "models/marts/joined.sql",
        "select * from {{ ref('stg_orders') }} o\n"
        "join {{ source('elsewhere', 'unknown') }} u on true\n",
    )
    _check(shop, RENAME)
    assert "Name the columns" in _advisory(_reconcile(shop, *CONFIRM))["action"]


@pytest.mark.parametrize(("column", "written"), [("name", True), ("email", False)])
def test_the_new_name_in_another_source_is_a_collision(shop, column, written):
    """`email` is a customers column, so an unqualified one would be ambiguous."""

    shop.edit("models/marts/joined.sql", "select status\n" + JOINED)
    new = "email" if not written else "state"
    _check(shop, f"ALTER TABLE orders RENAME COLUMN status TO {new}")
    payload = _reconcile(shop, "--rename", f"main.orders.status={new}")
    assert ("plan_id" in payload["data"]) is written
    if not written:
        assert "leave two" in _advisory(payload)["action"]


def test_an_inner_cte_of_the_same_name_is_not_the_outer_one(shop):
    """The outer `c.status` is not the renamed column, whatever the inner c reads."""

    sql = (
        "with c as (select * from {{ source('elsewhere', 'labels') }})\n"
        "select c.status, (with c as (select * from {{ source('main', 'orders') }}) "
        "select count(*) from c) as n\nfrom c\n"
    )
    shop.edit("models/marts/shadow.sql", sql)
    _check(shop, RENAME)
    assert "c.status" in _advisory(_reconcile(shop, *CONFIRM))["action"]


def test_a_star_mixed_inside_a_cte_is_not_written(shop):
    shop.edit(
        "models/marts/joined.sql",
        "with j as (\n  select * from {{ source('main', 'orders') }} o\n"
        "  join {{ source('elsewhere', 'unknown') }} u on true\n)\nselect * from j\n",
    )
    _check(shop, RENAME)
    assert "Name the columns" in _advisory(_reconcile(shop, *CONFIRM))["action"]


@pytest.mark.parametrize(
    ("derived", "written"),
    [
        ("(select 'x' as state) c", False),
        ("(select id from {{ source('main', 'customers') }}) c", True),
    ],
)
def test_the_new_name_in_a_derived_input_is_a_collision(shop, derived, written):
    base = "select status from {{ source('main', 'orders') }} o join DERIVED on 1=1\n"
    shop.edit("models/marts/joined.sql", base.replace("DERIVED", derived))
    _check(shop, RENAME)
    assert ("plan_id" in _reconcile(shop, *CONFIRM)["data"]) is written


def test_two_renames_to_one_name_see_each_other(shop):
    """Each source gains `state`, so an unqualified one would be ambiguous."""

    shop.edit(
        "models/marts/joined.sql",
        "select o.status as order_status, email as contact\n" + JOINED,
    )
    _check(shop, RENAME, "ALTER TABLE customers RENAME COLUMN email TO state")
    payload = _reconcile(shop, *CONFIRM, "--rename", "main.customers.email=state")
    refused = [
        p["identifier"].rsplit(".", 1)[-1]
        for p in payload["data"]["proposals"]
        if p["reason_code"] == "rename_not_placed"
    ]
    assert refused == ["customers"]


def test_another_databases_columns_prove_nothing(shop):
    from exmergo_dex_core.dbt_project import load
    from exmergo_dex_core.maintain import renames

    shop.edit(
        "models/staging/elsewhere.yml",
        "version: 2\nsources:\n  - name: far\n    database: other_db\n"
        "    schema: main\n    tables:\n      - name: customers\n",
    )

    held = SimpleNamespace(columns=[SimpleNamespace(name="id")])
    known = {"warehouse.main.customers": held}
    columns = renames._columns_of(load(shop.root), known, {})
    assert columns("main.customers") == {"id"}
    assert columns("far.customers") is None


@pytest.mark.parametrize(
    "sql",
    [
        "select o.order_id from {{ ref('stg_orders') }} o\n"
        "join {{ source('main', 'labels') }} l using (status)\n",
        "with c(status) as (select status from {{ ref('stg_orders') }})\n"
        "select status from c\n",
    ],
)
def test_a_name_the_rewrite_does_not_reach_refuses(shop, sql):
    shop.edit("models/marts/odd.sql", sql)
    _check(shop, RENAME)
    proposal = _advisory(_reconcile(shop, *CONFIRM))
    assert "does not rewrite" in proposal["action"]


@pytest.mark.parametrize(
    ("config", "refused"),
    [
        ("post_hook='delete from {{ this }} where status is null'", True),
        ("incremental_predicates=['t.status is not null']", True),
        ("tags=['status'], alias='status'", False),
    ],
)
def test_sql_in_a_config_counts_and_a_label_does_not(shop, config, refused):
    shop.edit(MART, "{{ config(" + config + ") }}\n" + MART_SQL)
    _check(shop, RENAME)
    assert ("plan_id" not in _reconcile(shop, *CONFIRM)["data"]) is refused


def test_a_source_dex_cannot_place_refuses(shop):
    """One relation in the baseline does not say where another source points."""

    shop.edit(
        "models/staging/archive.yml",
        "version: 2\nsources:\n  - name: archive\n"
        "    schema: \"{{ var('archive_schema') }}\"\n    tables:\n"
        "      - name: orders\n",
    )
    _check(shop, RENAME)
    proposal = _advisory(_reconcile(shop, *CONFIRM))
    assert "archive.orders" in proposal["action"]
    assert proposal["reason_code"] == "rename_not_placed"


def test_a_column_taken_out_and_not_replaced_is_a_decision(shop):
    """No old name left does not mean the new one is there, nor does its text."""

    shop.edit(
        SQL,
        _read(shop, SQL).replace("        status,\n", "        'state' as label,\n")
        + "-- state\n",
    )
    shop.edit(SOURCES, _read(shop, SOURCES).replace("          - name: status\n", ""))
    for path in (MART, MART_YML, SEMANTIC):
        (shop.root / path).unlink()
    _check(shop, RENAME)
    proposal = _advisory(_reconcile(shop, *CONFIRM))
    assert (proposal["reason_code"], proposal["needs"]) == (
        "renamed_column_not_read",
        "decision",
    )


def test_a_computed_semantic_expression_is_named(shop):
    shop.edit(
        SEMANTIC,
        _read(shop, SEMANTIC).replace(
            "expr: amount", "expr: case when status = 'paid' then amount end"
        ),
    )
    _check(shop, RENAME)
    assert "order_amount" in _advisory(_reconcile(shop, *CONFIRM))["action"]


def test_an_unreadable_model_in_another_lineage_does_not_matter(shop):
    shop.edit("models/marts/odd.sql", "select from where (\n")
    _check(shop, RENAME)
    assert _reconcile(shop, *CONFIRM)["data"]["plan_id"]


def test_tests_fixtures_and_declarations_follow(shop):
    shop.edit(
        YML,
        "version: 2\n\nmodels:\n  - name: stg_orders\n"
        "    config:\n      meta:\n        dex:\n"
        "          grain: [order_id, status]\n"
        "          population:\n            filters:\n"
        "              - column: status\n                excludes: [status]\n"
        "    columns:\n      - name: status\n"
        "unit_tests:\n  - name: passes_through\n    model: stg_orders\n    given:\n"
        "      - input: source('main', 'orders')\n        rows:\n"
        "          - {order_id: 1, status: paid}\n"
        "    expect:\n      rows:\n        - {order_id: 1, status: paid}\n",
    )
    shop.edit(
        "models/staging/other.yml",
        "version: 2\n\nmodels:\n  - name: other\n    columns:\n"
        "      - name: status\n        tests:\n          - relationships:\n"
        "              arguments:\n"
        "                to: ref('stg_orders')\n                field: status\n",
    )
    shop.edit("tests/no_blank.sql", "select status from {{ ref('stg_orders') }}\n")
    _check(shop, RENAME)
    _apply(shop, _reconcile(shop, *CONFIRM))
    yml = _read(shop, YML)
    assert "grain: [order_id, state]" in yml
    assert "- column: state\n                excludes: [status]" in yml
    assert yml.count("{order_id: 1, state: paid}") == 2
    other = _read(shop, "models/staging/other.yml")
    assert "- name: status" in other and "field: state" in other
    assert "select state from" in _read(shop, "tests/no_blank.sql")


def test_the_rest_of_the_report_is_planned_in_the_same_files(shop):
    ids = _check(shop, RENAME, "ALTER TABLE orders ADD COLUMN discount DOUBLE")
    payload = _reconcile(shop, *CONFIRM)
    assert [p["kind"] for p in payload["data"]["proposals"]] == ["mechanical"] * 2
    assert payload["data"]["answers"][0]["finding_ids"] == sorted(ids.values())
    paths = [d["path"] for d in payload["diffs"]]
    assert len(paths) == len(set(paths)), "one edit per file"
    _apply(shop, payload)
    sql = _read(shop, SQL)
    assert "discount" in sql and "state" in sql and "status" not in sql


def test_a_confirmation_joins_a_selection(shop):
    ids = _check(
        shop,
        RENAME,
        "ALTER TABLE orders ADD COLUMN discount DOUBLE",
        "ALTER TABLE customers ADD COLUMN age INTEGER",
    )
    discount = ids["column_added", "discount"]
    payload = _reconcile(shop, "--finding", discount, *CONFIRM)
    selection = payload["data"]["selection"]
    assert discount in selection["finding_ids"]
    assert len(selection["finding_ids"]) == 4 and selection["left_out"] == 1
    assert {d["path"] for d in payload["diffs"]} >= {SQL, YML, MART}


def test_two_renames_are_one_plan(shop):
    _check(shop, RENAME, "ALTER TABLE orders RENAME COLUMN amount TO total")
    payload = _reconcile(shop, *CONFIRM, "--rename", "orders.amount=total")
    _apply(shop, payload)
    assert "select\n    order_id,\n    state,\n    total\n" in _read(shop, MART)
    assert "        expr: total\n" in _read(shop, SEMANTIC)


def test_a_rename_already_applied_owes_no_edit(shop):
    _check(shop, RENAME)
    payload = _reconcile(shop, *CONFIRM)
    _apply(shop, payload)
    again = _reconcile(shop, *CONFIRM)
    assert "plan_id" not in again["data"]
    assert {(p["reason_code"], p["needs"]) for p in again["data"]["proposals"]} == {
        ("already_reflected", "nothing")
    }


def test_a_hand_edit_after_planning_is_a_conflict(shop):
    _check(shop, RENAME)
    payload = _reconcile(shop, *CONFIRM)
    shop.edit(MART, MART_SQL + "-- mine\n")
    applied = shop.dex("transform", "apply", payload["data"]["plan_id"])[1]
    assert applied["status"] == "needs_confirmation", applied
    assert _read(shop, MART).endswith("-- mine\n")


def test_the_project_spelling_is_kept(shop):
    """Snowflake reports STATUS where the project writes status."""

    from exmergo_dex_core.dbt_project import load
    from exmergo_dex_core.maintain import renames
    from exmergo_dex_core.maintain.drift import DriftFinding
    from exmergo_dex_core.maintain.snapshot import Snapshot

    finding = DriftFinding.builtin(
        axis="schema",
        code="possible_rename",
        identifier="DB.MAIN.ORDERS",
        column="STATE",
        detail="",
        data={"renamed_from": "STATUS", "renamed_to": "STATE"},
    )
    snap = Snapshot(created_at="now", connector="snowflake")
    (confirmed,) = renames.confirm(["orders.status=state"], [finding], None)
    planned = renames.plan_renames([confirmed], load(shop.root), snap)
    sql = next(e.new_content for e in planned.edits if e.path == SQL)
    assert "        state,\n" in sql and "STATE" not in sql

    quoted = finding.model_copy(
        update={"data": {"renamed_from": "STATUS", "renamed_to": "State"}}
    )
    (confirmed,) = renames.confirm(["orders.status=State"], [quoted], None)
    planned = renames.plan_renames([confirmed], load(shop.root), snap)
    assert planned.edits == [] and "quoted" in planned.proposals[0].action


def test_a_report_recorded_in_values_free_mode_is_enough(shop):
    shop.sql(RENAME)
    rc, payload = shop.dex("--values-free", "maintain", "schema")
    assert rc == 0, payload
    assert _reconcile(shop, *CONFIRM)["data"]["plan_id"]


def test_python_and_the_cli_return_the_same_data(shop):
    _check(shop, RENAME)
    cli = _reconcile(shop, *CONFIRM)["data"]
    cli.pop("hint")
    with DexEngine.from_repo(str(shop.root)) as engine:
        assert engine.reconcile(renames=[CONFIRM[1]]).data() == cli
        with pytest.raises(RequestError, match="names no rename"):
            engine.reconcile(renames=[])
