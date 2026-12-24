"""Drift the project already reflects: no edit, and the state that covers it (#729)."""

from __future__ import annotations

import json

import pytest

from exmergo_dex_core.engine import DexEngine

STG_SQL = "models/staging/stg_orders.sql"
STG_YML = "models/staging/stg_orders.yml"


STAGING = """\
with source as (
    select * from {{ source('main', 'orders') }}
),

renamed as (
    select
        COLUMNS
    from source
)

select * from renamed
"""


def _sql(*columns: str) -> str:
    return STAGING.replace("COLUMNS", ",\n        ".join(columns))


BASE = ("order_id", "customer_id", "amount", "status", "ordered_at")


def _apply(repo, path: str, content: str, *, kind: str = "model_sql", apply=True):
    """Plan one edit through the CLI, and apply it. Returns the plan id."""

    payload_file = repo.root.parent / "edits.json"
    payload_file.write_text(
        json.dumps({"edits": [{"path": path, "kind": kind, "content": content}]}),
        encoding="utf-8",
    )
    _rc, planned = repo.dex(
        "transform", "plan", f"edit {path}", "--edits-file", str(payload_file)
    )
    assert planned["status"] == "ok", planned["errors"]
    plan_id = planned["data"]["plan_id"]
    if apply:
        _rc, applied = repo.dex("transform", "apply", plan_id)
        assert applied["status"] == "ok", applied
    return plan_id


def _drift(repo, *statements: str) -> None:
    repo.dex("explore", "map")
    repo.snapshot()
    repo.sql(*statements)


def _reconcile(repo) -> dict:
    _rc, found = repo.dex("maintain", "schema")
    assert found["status"] == "ok", found["errors"]
    _rc, payload = repo.dex("maintain", "reconcile", "schema")
    assert payload["status"] == "ok", payload["errors"]
    return payload


def _covered(payload: dict) -> list[dict]:
    return [p for p in payload["data"]["proposals"] if p["covered"]]


def _credits(payload: dict) -> dict[tuple[str, str], str | None]:
    return {
        (f["finding_code"], f["column"]): f["plan_id"]
        for p in _covered(payload)
        for f in p["covered"]["findings"]
    }


def test_drift_an_applied_plan_absorbed_names_the_plan_and_proposes_nothing(
    maintain_repo,
):
    _drift(
        maintain_repo,
        "ALTER TABLE orders ADD COLUMN discount DOUBLE",
        "ALTER TABLE orders ADD COLUMN channel VARCHAR",
    )
    plan_id = _apply(maintain_repo, STG_SQL, _sql(*BASE, "discount", "channel"))

    payload = _reconcile(maintain_repo)

    data = payload["data"]
    assert data["mechanical_count"] == 0 and data.get("plan_id") is None
    assert not payload.get("diffs")
    (proposal,) = data["proposals"]
    assert proposal["kind"] == "advisory" and proposal["plan_id"] is None
    assert proposal["covered"]["model"] == "stg_orders"
    assert _credits(payload) == {
        ("column_added", "discount"): plan_id,
        ("column_added", "channel"): plan_id,
    }
    entry = proposal["covered"]["findings"][0]
    assert entry["path"] == STG_SQL and entry["applied_at"]
    assert plan_id in proposal["action"] and "maintain snapshot" in proposal["action"]
    assert not any("re-pins the whole baseline" in w for w in payload["warnings"])

    # The advice holds: the new baseline no longer reports the drift.
    maintain_repo.snapshot()
    _rc, checked = maintain_repo.dex("maintain", "schema")
    assert checked["data"]["findings"] == []


def test_the_python_result_is_the_cli_result(maintain_repo):
    _drift(maintain_repo, "ALTER TABLE orders ADD COLUMN discount DOUBLE")
    _apply(maintain_repo, STG_SQL, _sql(*BASE, "discount"))
    payload = _reconcile(maintain_repo)

    result = DexEngine.from_repo(maintain_repo.root).reconcile("schema")

    data = dict(payload["data"])
    data.pop("hint", None)
    assert result.data() == data
    assert result.proposals[0].covered is not None


def test_a_hand_edit_is_covered_and_credits_no_plan(maintain_repo):
    _drift(maintain_repo, "ALTER TABLE orders ADD COLUMN discount DOUBLE")
    maintain_repo.edit(STG_SQL, _sql(*BASE, "discount"))

    payload = _reconcile(maintain_repo)

    assert _credits(payload) == {("column_added", "discount"): None}
    assert "no applied plan on record" in _covered(payload)[0]["action"]


def test_a_star_that_carried_the_column_all_along_credits_no_plan(maintain_repo):
    star = "select * from {{ source('main', 'orders') }}\n"
    maintain_repo.edit(STG_SQL, star)
    _drift(maintain_repo, "ALTER TABLE orders ADD COLUMN discount DOUBLE")
    _apply(maintain_repo, STG_SQL, "-- reviewed\n" + star)

    assert _credits(_reconcile(maintain_repo)) == {("column_added", "discount"): None}


def test_each_plan_is_credited_with_its_own_column_only(maintain_repo):
    _drift(
        maintain_repo,
        "ALTER TABLE orders ADD COLUMN discount DOUBLE",
        "ALTER TABLE orders ADD COLUMN channel VARCHAR",
    )
    first = _apply(maintain_repo, STG_SQL, _sql(*BASE, "discount"))
    second = _apply(maintain_repo, STG_SQL, _sql(*BASE, "discount", "channel"))
    # A later plan on the same file that changes neither.
    later = _apply(
        maintain_repo,
        STG_SQL,
        "-- reviewed\n" + _sql(*BASE, "discount", "channel"),
    )
    assert len({first, second, later}) == 3

    assert _credits(_reconcile(maintain_repo)) == {
        ("column_added", "discount"): first,
        ("column_added", "channel"): second,
    }


def test_a_change_a_later_plan_undid_and_a_person_restored_credits_no_plan(
    maintain_repo,
):
    _drift(maintain_repo, "ALTER TABLE orders ADD COLUMN discount DOUBLE")
    _apply(maintain_repo, STG_SQL, _sql(*BASE, "discount"))
    _apply(maintain_repo, STG_SQL, "-- without it\n" + _sql(*BASE))
    maintain_repo.edit(STG_SQL, _sql(*BASE, "discount"))

    assert _credits(_reconcile(maintain_repo)) == {("column_added", "discount"): None}


def test_a_pending_plan_covers_nothing(maintain_repo):
    _drift(maintain_repo, "ALTER TABLE orders ADD COLUMN discount DOUBLE")
    _apply(maintain_repo, STG_SQL, _sql(*BASE, "discount"), apply=False)

    payload = _reconcile(maintain_repo)

    assert not _covered(payload)
    assert payload["data"]["mechanical_count"] == 1


def test_an_unreadable_plan_store_costs_the_name_and_not_the_reconcile(maintain_repo):
    _drift(maintain_repo, "ALTER TABLE orders ADD COLUMN discount DOUBLE")
    _apply(maintain_repo, STG_SQL, _sql(*BASE, "discount"))
    (maintain_repo.root / ".dex" / "plans" / "broken.json").write_text("{")

    payload = _reconcile(maintain_repo)

    assert _credits(payload) == {("column_added", "discount"): None}
    assert any("stored plans could not be read" in w for w in payload["warnings"])


def test_a_half_absorbed_table_gets_one_edit_for_the_rest(maintain_repo):
    _drift(
        maintain_repo,
        "ALTER TABLE orders ADD COLUMN discount DOUBLE",
        "ALTER TABLE orders ADD COLUMN channel VARCHAR",
    )
    plan_id = _apply(maintain_repo, STG_SQL, _sql(*BASE, "discount"))

    payload = _reconcile(maintain_repo)

    assert _credits(payload) == {("column_added", "discount"): plan_id}
    (edit,) = [p for p in payload["data"]["proposals"] if p["kind"] == "mechanical"]
    assert "channel" in edit["action"] and "discount" not in edit["action"]
    diff = next(d for d in payload["diffs"] if d["path"] == STG_SQL)
    assert "+        channel" in diff["unified"]
    assert any("re-pins the whole baseline" in w for w in payload["warnings"])


def test_a_drop_the_model_absorbed_is_covered_with_or_without_a_declaration(
    maintain_repo,
):
    _drift(maintain_repo, "ALTER TABLE orders DROP status")
    plan_id = _apply(maintain_repo, STG_SQL, _sql(*(c for c in BASE if c != "status")))
    assert _credits(_reconcile(maintain_repo)) == {
        ("column_dropped", "status"): plan_id
    }

    (maintain_repo.root / STG_YML).unlink()
    payload = _reconcile(maintain_repo)
    assert _credits(payload) == {("column_dropped", "status"): plan_id}
    assert payload["data"]["advisory_count"] == 1


def test_a_covered_drop_still_names_a_mart_reading_the_column(maintain_repo):
    maintain_repo.edit(
        "models/marts/fct_orders.sql",
        "select order_id, status from {{ ref('stg_orders') }}\n",
    )
    _drift(maintain_repo, "ALTER TABLE orders DROP status")
    maintain_repo.edit(STG_SQL, _sql(*(c for c in BASE if c != "status")))

    _reads_after_the_drop(maintain_repo)


def test_a_covered_drop_elsewhere_names_a_mart_reading_the_column(maintain_repo):
    path = _renamed_model(maintain_repo)
    maintain_repo.edit(
        "models/marts/fct_orders.sql",
        "select order_id, status from {{ ref('stg_main__orders') }}\n",
    )
    _drift(maintain_repo, "ALTER TABLE orders DROP status")
    maintain_repo.edit(path, _sql(*(c for c in BASE if c != "status")))

    _reads_after_the_drop(maintain_repo)


def _reads_after_the_drop(repo) -> None:
    payload = _reconcile(repo)
    assert _covered(payload)
    reader = next(w for w in payload["warnings"] if "still read it" in w)
    assert "no longer carries it" in reader and "is applied" not in reader


def test_a_declared_not_null_is_covered_beside_an_edit(maintain_repo):
    """Folded into the mechanical proposal before, as an edit nothing made."""

    maintain_repo.sql("ALTER TABLE orders ALTER customer_id DROP NOT NULL")
    _drift(
        maintain_repo,
        "ALTER TABLE orders ALTER customer_id SET NOT NULL",
        "ALTER TABLE orders ADD COLUMN discount DOUBLE",
    )

    payload = _reconcile(maintain_repo)

    assert _credits(payload) == {("nullability_changed", "customer_id"): None}
    entry = _covered(payload)[0]["covered"]["findings"][0]
    assert entry["path"] == STG_YML
    (edit,) = [p for p in payload["data"]["proposals"] if p["kind"] == "mechanical"]
    assert "nullability" not in edit["action"]


def _renamed_model(repo, name: str = "stg_main__orders") -> str:
    (repo.root / STG_SQL).unlink()
    (repo.root / STG_YML).unlink()
    path = f"models/staging/{name}.sql"
    repo.edit(path, _sql(*BASE))
    return path


def test_the_only_reader_covers_the_drift_whatever_it_is_called(maintain_repo):
    path = _renamed_model(maintain_repo)
    _drift(
        maintain_repo,
        "ALTER TABLE orders ADD COLUMN discount DOUBLE",
        "ALTER TABLE orders ADD COLUMN channel VARCHAR",
    )
    plan_id = _apply(maintain_repo, path, _sql(*BASE, "discount"))

    payload = _reconcile(maintain_repo)

    assert _covered(payload)[0]["covered"]["model"] == "stg_main__orders"
    assert _credits(payload) == {("column_added", "discount"): plan_id}
    # What it does not reflect keeps the advice, and it is never edited.
    assert payload["data"]["mechanical_count"] == 0
    (left,) = [p for p in payload["data"]["proposals"] if not p["covered"]]
    assert left["column"] == "channel" and "by hand" in left["action"]


@pytest.mark.parametrize(
    "why",
    [
        "two readers",
        "a join",
        "a raw join",
        "another schema",
        "another database",
        "jinja",
    ],
)
def test_a_reader_that_does_not_settle_it_covers_nothing(maintain_repo, why):
    path = _renamed_model(maintain_repo)
    sources = "models/staging/_dex_sources.yml"
    absorbed = _sql(*BASE, "discount")
    if why == "two readers":
        maintain_repo.edit("models/marts/other.sql", absorbed)
    elif why == "a join":
        absorbed = absorbed.replace(
            "from source\n",
            "from source join {{ source('main', 'customers') }} c on c.id = 1\n",
        )
    elif why == "a raw join":
        absorbed = absorbed.replace(
            "from source\n", "from source join main.customers c on c.id = 1\n"
        )
    else:
        schema = {
            "another schema": "legacy",
            "another database": "main\n    database: elsewhere",
            "jinja": "\"{{ var('raw') }}\"",
        }[why]
        text = (maintain_repo.root / sources).read_text(encoding="utf-8")
        maintain_repo.edit(
            sources, text.replace("    schema: main\n", f"    schema: {schema}\n")
        )
    _drift(maintain_repo, "ALTER TABLE orders ADD COLUMN discount DOUBLE")
    maintain_repo.edit(path, absorbed)

    payload = _reconcile(maintain_repo)

    assert not _covered(payload)
    assert "by hand" in payload["data"]["proposals"][0]["action"]


def test_a_drop_its_declaration_still_lists_is_not_covered_elsewhere(maintain_repo):
    path = _renamed_model(maintain_repo)
    maintain_repo.edit(
        "models/schema.yml",
        "models:\n  - name: stg_main__orders\n    columns:\n      - name: status\n",
    )
    _drift(maintain_repo, "ALTER TABLE orders DROP status")
    maintain_repo.edit(path, _sql(*(c for c in BASE if c != "status")))

    assert not _covered(_reconcile(maintain_repo))


def test_the_relation_the_project_rebuilt_is_covered_by_its_own_model(maintain_repo):
    """Building the absorbed change moves the staging relation too, and that drift
    is the model's own output rather than a source someone has to follow."""

    _manifest(maintain_repo, "main")
    _drift(
        maintain_repo,
        "ALTER TABLE orders ADD COLUMN discount DOUBLE",
        "ALTER TABLE stg_orders ADD COLUMN discount DOUBLE",
        "ALTER TABLE stg_orders ADD COLUMN stray DOUBLE",
    )
    plan_id = _apply(maintain_repo, STG_SQL, _sql(*BASE, "discount"))

    payload = _reconcile(maintain_repo)

    by_relation = {p["identifier"].rsplit(".", 1)[-1]: p for p in _covered(payload)}
    assert set(by_relation) == {"orders", "stg_orders"}
    (entry,) = by_relation["stg_orders"]["covered"]["findings"]
    assert (entry["column"], entry["plan_id"]) == ("discount", plan_id)
    (left,) = [p for p in payload["data"]["proposals"] if not p["covered"]]
    assert left["column"] == "stray"


def _manifest(repo, schema: str) -> None:
    repo.edit(
        "target/manifest.json",
        json.dumps(
            {
                "metadata": {},
                "nodes": {
                    "model.maintain_test.stg_orders": {
                        "resource_type": "model",
                        "name": "stg_orders",
                        "schema": schema,
                        "alias": "stg_orders",
                        "original_file_path": STG_SQL,
                    }
                },
                "sources": {},
            }
        ),
    )


@pytest.mark.parametrize("schema", [None, "marts"])
def test_a_same_named_model_is_not_taken_for_the_relation(maintain_repo, schema):
    if schema:
        _manifest(maintain_repo, schema)
    _drift(maintain_repo, "ALTER TABLE stg_orders ADD COLUMN discount DOUBLE")
    maintain_repo.edit(STG_SQL, _sql(*BASE, "discount"))

    assert not _covered(_reconcile(maintain_repo))


def test_a_semantic_change_a_snapshot_would_accept_is_warned_about(maintain_repo):
    _drift(maintain_repo, "ALTER TABLE orders ADD COLUMN discount DOUBLE")
    maintain_repo.edit(STG_SQL, _sql(*BASE, "discount"))
    semantic = "models/marts/orders_semantic.yml"
    text = (maintain_repo.root / semantic).read_text(encoding="utf-8")
    maintain_repo.edit(semantic, text.replace("expr: amount", "expr: amount * 2"))
    maintain_repo.dex("maintain", "semantic")

    payload = _reconcile(maintain_repo)

    assert any("re-pins the whole baseline" in w for w in payload["warnings"])


RENAME = (
    "ALTER TABLE orders ADD COLUMN st VARCHAR",
    "UPDATE orders SET st = status",
    "ALTER TABLE orders DROP status",
)


def test_an_absorbed_rename_is_covered_and_its_advice_dropped(maintain_repo):
    _drift(maintain_repo, *RENAME)
    aliased = [c if c != "status" else "st as status" for c in BASE]
    plan_id = _apply(maintain_repo, STG_SQL, _sql(*aliased))

    payload = _reconcile(maintain_repo)

    assert _credits(payload) == {
        ("column_added", "st"): plan_id,
        ("column_dropped", "status"): plan_id,
        ("possible_rename", "st"): plan_id,
    }
    assert payload["data"]["proposal_count"] == 1


def test_a_rename_two_plans_made_credits_each_half_and_not_the_whole(maintain_repo):
    _drift(maintain_repo, *RENAME)
    added = _apply(maintain_repo, STG_SQL, _sql(*BASE, "st"))
    dropped = _apply(
        maintain_repo, STG_SQL, _sql(*(c for c in BASE if c != "status"), "st")
    )

    assert _credits(_reconcile(maintain_repo)) == {
        ("column_added", "st"): added,
        ("column_dropped", "status"): dropped,
        ("possible_rename", "st"): None,
    }


def test_a_rename_nobody_absorbed_keeps_its_advice(maintain_repo):
    _drift(maintain_repo, *RENAME)

    payload = _reconcile(maintain_repo)

    assert not _covered(payload)
    assert any(
        p["finding_code"] == "possible_rename" for p in payload["data"]["proposals"]
    )


def test_a_covered_proposal_names_every_finding_it_holds(maintain_repo):
    """The rename it folds in included, so a selection of them is answered whole."""

    _drift(maintain_repo, "ALTER TABLE orders RENAME COLUMN status TO state")
    plan_id = _apply(
        maintain_repo,
        STG_SQL,
        _sql("order_id", "customer_id", "amount", "ordered_at", "state"),
    )
    (whole,) = _covered(_reconcile(maintain_repo))
    assert len(whole["finding_ids"]) == len(whole["covered"]["findings"]) == 3

    _rc, payload = maintain_repo.dex(
        "maintain", "reconcile", "--finding", ",".join(whole["finding_ids"])
    )

    assert payload["status"] == "ok", payload["errors"]
    (selected,) = _covered(payload)
    assert selected["finding_ids"] == whole["finding_ids"]
    assert set(_credits(payload).values()) == {plan_id}
