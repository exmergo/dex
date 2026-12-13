"""Declarations: what a model means, rendered into its existing YAML entry (#491)."""

from __future__ import annotations

import json
from pathlib import Path

import pytest
import yaml
from tests.dbt_artifacts import dex_target

from exmergo_dex_core.cli import main
from exmergo_dex_core.dbt_project import DbtProjectView, SourceFile
from exmergo_dex_core.transform.claims import claim_id
from exmergo_dex_core.transform.declarations import (
    DeclarationError,
    apply_declarations,
    decisions,
    parse_declarations,
    render,
    schema_path,
)
from exmergo_dex_core.transform.plans import EditKind, PlanEdit

ORDERS_SQL = (
    "select id as order_id, customer_id, status, total as order_total\n"
    "from {{ ref('stg_orders') }}\n"
)

FULL = {
    "model": "fct_orders",
    "description": "One row per order placed through the web store.",
    "grain": ["order_id"],
    "population": {
        "rule": "Completed and shipped orders; cancelled and returned are excluded.",
        "filters": [{"column": "status", "excludes": ["cancelled", "returned"]}],
    },
    "columns": {
        "order_id": {"role": "key", "description": "The order."},
        "customer_id": {
            "role": "foreign_key",
            "references": "dim_customers.customer_id",
            "null_rule": "never",
        },
        "status": {"role": "dimension"},
        "order_total": {
            "role": "measure",
            "aggregation": "sum",
            "additivity": "additive",
            "unit": "currency:USD",
        },
    },
    "assumptions": [
        {
            "decision": "Which order statuses count as revenue",
            "chosen": "completed and shipped",
            "evidence": "precedent",
            "detail": "every model reading stg_orders.status excludes them",
        }
    ],
}


def _view(files: dict[str, str]) -> DbtProjectView:
    return DbtProjectView(
        root=".",
        project_name="p",
        profile_name="p",
        files={
            path: SourceFile(path=path, content=content, sha256="x")
            for path, content in files.items()
        },
    )


def _project(schema: str | None = None) -> dict[str, str]:
    files = {
        "models/marts/fct_orders.sql": ORDERS_SQL,
        "models/marts/dim_customers.sql": "select 1 as customer_id, 'x' as name\n",
    }
    if schema is not None:
        files["models/marts/_marts.yml"] = schema
    return files


def _entry(content: str, model: str = "fct_orders") -> dict:
    parsed = yaml.safe_load(content)
    return next(m for m in parsed["models"] if m["name"] == model)


# --- the payload ----------------------------------------------------------------


@pytest.mark.parametrize(
    ("entry", "expected"),
    [
        ({"model": "m", "columns": {"a": {"role": "metric"}}}, "columns.a.role"),
        (
            {"model": "m", "columns": {"a": {"additivity": "mostly"}}},
            "columns.a.additivity",
        ),
        (
            {"model": "m", "assumptions": [{"evidence": "vibes"}]},
            "assumptions.0.evidence",
        ),
        ({"model": "m", "owner": "me"}, "owner is not a declaration field"),
        (
            {"model": "m", "assumptions": [{"decision": "d", "column": "  "}]},
            "assumptions.0.column",
        ),
        ({"description": "no model"}, "model is required"),
    ],
)
def test_a_malformed_declaration_is_refused_naming_the_field(entry, expected):
    with pytest.raises(DeclarationError, match="declarations\\[0\\]") as caught:
        parse_declarations([entry])

    assert expected in str(caught.value)


def test_a_model_declared_twice_in_one_payload_is_refused():
    with pytest.raises(DeclarationError, match="declared twice"):
        parse_declarations([{"model": "m"}, {"model": "m"}])


# --- rendering ------------------------------------------------------------------


#: What every test dex renders carries, so Elementary keeps no sample of its
#: failing rows (#1306).
UNSAMPLED = {"config": {"meta": {"disable_test_samples": True}}}


def claimed(model: str, field: str, columns: list[str], **params: str) -> dict:
    """``UNSAMPLED`` with the claim id of the fact the test checks (#1448)."""

    claim = claim_id(model, field, columns, params)
    return {"config": {"meta": {"disable_test_samples": True, "dex": {"claim": claim}}}}


HAND_WRITTEN = """version: 2

models:
  # orders, owned by the web team
  - name: fct_orders
    config:
      materialized: table
      meta:
        contains_pii: true
    columns:
      - name: order_id
        tests: [not_null]   # keep me

  - name: dim_customers
    description: untouched
"""


def test_a_declaration_lands_in_the_existing_entry_and_nothing_else_moves():
    [declaration] = parse_declarations([FULL])

    out = render(HAND_WRITTEN, declaration)
    entry = _entry(out)

    # Bytes dex does not own survive: the comments, the other model, the PII
    # stamp and the column's own test list under its own key.
    assert "  # orders, owned by the web team\n" in out
    unique = claim_id("fct_orders", "grain", ["order_id"], {"check": "unique"})
    assert (
        "tests: [not_null, {unique: {config: {meta: {disable_test_samples: true, "
        f"dex: {{claim: {unique}}}}}}}}}}}]"
        "   # keep me"
    ) in out
    assert _entry(out, "dim_customers") == {
        "name": "dim_customers",
        "description": "untouched",
    }
    assert entry["config"]["materialized"] == "table"
    assert entry["config"]["meta"]["contains_pii"] is True
    # Only one entry for the model, which dbt would otherwise refuse.
    assert [m["name"] for m in yaml.safe_load(out)["models"]].count("fct_orders") == 1

    dex = entry["config"]["meta"]["dex"]
    assert dex["grain"] == ["order_id"]
    assert dex["population"]["filters"] == [
        {"column": "status", "excludes": ["cancelled", "returned"]}
    ]
    assert dex["assumptions"][0]["evidence"] == "precedent"
    assert entry["description"] == FULL["description"]

    columns = {c["name"]: c for c in entry["columns"]}
    assert columns["order_id"]["description"] == "The order."
    assert columns["customer_id"]["config"]["meta"]["dex"] == {
        "role": "foreign_key",
        "null_rule": "never",
        "references": "dim_customers.customer_id",
    }
    # A new list follows the spelling the file already uses (`tests:` here).
    assert columns["customer_id"]["tests"] == [
        {
            "not_null": claimed(
                "fct_orders", "null_rule", ["customer_id"], null_rule="never"
            )
        },
        {
            "relationships": {
                "arguments": {"to": "ref('dim_customers')", "field": "customer_id"},
                **claimed(
                    "fct_orders",
                    "references",
                    ["customer_id"],
                    references="dim_customers.customer_id",
                ),
            }
        },
    ]
    assert columns["order_total"]["config"]["meta"]["dex"]["unit"] == "currency:USD"


def test_a_single_column_grain_is_tested_unique_and_not_null():
    [declaration] = parse_declarations([{"model": "fct_orders", "grain": ["order_id"]}])

    entry = _entry(render(None, declaration))

    assert entry["columns"] == [
        {
            "name": "order_id",
            "data_tests": [
                {
                    "unique": claimed(
                        "fct_orders", "grain", ["order_id"], check="unique"
                    )
                },
                {
                    "not_null": claimed(
                        "fct_orders", "grain", ["order_id"], check="not_null"
                    )
                },
            ],
        }
    ]


def test_a_grain_column_never_null_is_tested_not_null_once():
    [declaration] = parse_declarations(
        [
            {
                "model": "fct_orders",
                "grain": ["order_id"],
                "columns": {"order_id": {"role": "key", "null_rule": "never"}},
            }
        ]
    )

    [column] = _entry(render(None, declaration))["columns"]

    # One not_null, carrying the null rule's claim: the fact rendered first.
    assert column["data_tests"] == [
        {"unique": claimed("fct_orders", "grain", ["order_id"], check="unique")},
        {
            "not_null": claimed(
                "fct_orders", "null_rule", ["order_id"], null_rule="never"
            )
        },
    ]


def test_a_grain_extends_a_block_style_test_list_in_place():
    # Found dogfooding #501: an existing block list took the `block_end` path,
    # whose import had moved, so every such declaration crashed.
    [declaration] = parse_declarations([{"model": "fct_orders", "grain": ["order_id"]}])
    text = (
        "version: 2\nmodels:\n  - name: fct_orders\n    columns:\n"
        "      - name: order_id\n        tests:\n          - unique\n"
        "      - name: amount\n"
    )

    out = render(text, declaration)

    assert out == (
        "version: 2\nmodels:\n  - name: fct_orders\n    config:\n      meta:\n"
        "        dex:\n          grain:\n            - order_id\n    columns:\n"
        "      - name: order_id\n        tests:\n          - unique\n"
        "          - not_null:\n              config:\n                meta:\n"
        "                  disable_test_samples: true\n                  dex:\n"
        "                    claim: "
        f"{claim_id('fct_orders', 'grain', ['order_id'], {'check': 'not_null'})}\n"
        "      - name: amount\n"
    )


def test_a_composite_grain_is_declared_but_not_tested():
    [declaration] = parse_declarations(
        [{"model": "fct_orders", "grain": ["order_id", "status"]}]
    )

    entry = _entry(render(None, declaration))

    assert entry["config"]["meta"]["dex"]["grain"] == ["order_id", "status"]
    assert "columns" not in entry


def test_a_later_partial_declaration_keeps_what_an_earlier_one_said():
    [first] = parse_declarations([FULL])
    [second] = parse_declarations(
        [{"model": "fct_orders", "description": "Orders, restated."}]
    )

    out = render(render(HAND_WRITTEN, first), second)
    dex = _entry(out)["config"]["meta"]["dex"]

    assert _entry(out)["description"] == "Orders, restated."
    assert dex["grain"] == ["order_id"]
    assert dex["assumptions"][0]["chosen"] == "completed and shipped"


def test_rendering_the_same_declaration_twice_changes_nothing_the_second_time():
    [declaration] = parse_declarations([FULL])

    once = render(HAND_WRITTEN, declaration)

    assert render(once, declaration) == once


def test_a_flow_style_entry_is_rewritten_in_block_style():
    """#1203: the entry that would hold the declaration is converted to block
    style in the same edit, keeping its keys, instead of refusing the plan."""
    [declaration] = parse_declarations(
        [{"model": "fct_orders", "description": "x", "grain": ["order_id"]}]
    )

    out = render("models:\n  - {name: fct_orders}\n", declaration)

    assert "- {name: fct_orders}" not in out
    assert "name: fct_orders" in out
    entry = _entry(out)
    assert entry["description"] == "x"
    assert entry["config"]["meta"]["dex"]["grain"] == ["order_id"]


def test_a_flow_style_config_is_restyled_and_the_rest_of_the_file_kept():
    [declaration] = parse_declarations([{"model": "fct_orders", "grain": ["order_id"]}])
    content = (
        "version: 2\n"
        "models:\n"
        "  # hand-written, keep me\n"
        "  - name: fct_orders\n"
        "    config: {meta: {team: analytics, dex: {grain: [event_id]}}}\n"
        "  - name: other_model\n"
        "    description: untouched\n"
    )

    out = render(content, declaration)

    assert "# hand-written, keep me" in out
    assert "team: analytics" in out
    assert "- name: other_model" in out
    assert "description: untouched" in out
    entry = _entry(out)
    dex = entry["config"]["meta"]["dex"]
    assert dex["grain"] == ["order_id"]  # the declaration's key wins
    assert "{meta:" not in out  # the restyled mapping is block style now


def test_a_flow_style_meta_mapping_is_restyled():
    [declaration] = parse_declarations([{"model": "fct_orders", "grain": ["order_id"]}])
    content = (
        "models:\n  - name: fct_orders\n    config:\n      meta: {team: analytics}\n"
    )

    out = render(content, declaration)

    entry = _entry(out)
    assert entry["config"]["meta"]["team"] == "analytics"
    assert entry["config"]["meta"]["dex"]["grain"] == ["order_id"]
    assert "{team: analytics}" not in out


def test_a_flow_style_dex_mapping_is_replaced_wholesale():
    [declaration] = parse_declarations([{"model": "fct_orders", "grain": ["order_id"]}])
    content = (
        "models:\n"
        "  - name: fct_orders\n"
        "    config:\n"
        "      meta:\n"
        "        dex: {grain: [event_id]}\n"
    )

    out = render(content, declaration)

    entry = _entry(out)
    assert entry["config"]["meta"]["dex"]["grain"] == ["order_id"]
    assert "{grain:" not in out


def test_an_empty_flow_config_is_dropped_and_written_fresh():
    [declaration] = parse_declarations([{"model": "fct_orders", "grain": ["order_id"]}])
    content = "models:\n  - name: fct_orders\n    config: {}\n"

    out = render(content, declaration)

    entry = _entry(out)
    assert entry["config"]["meta"]["dex"]["grain"] == ["order_id"]
    assert "config: {}" not in out


def test_an_empty_flow_meta_leaves_a_config_that_is_written_fresh():
    """`config: {meta: {}}`: the restyle drops the only `meta` pair, so the
    `config` it leaves behind is null, and the declaration writes `config`
    afresh instead of refusing (#1203)."""
    [declaration] = parse_declarations([{"model": "fct_orders", "grain": ["order_id"]}])
    content = "models:\n  - name: fct_orders\n    config: {meta: {}}\n"

    out = render(content, declaration)

    entry = _entry(out)
    assert entry["config"]["meta"]["dex"]["grain"] == ["order_id"]


def test_an_empty_flow_pair_on_a_bullet_line_still_refuses():
    """Dropping an empty flow pair that shares its line with the entry's
    bullet would swallow the bullet and the keys after it (#1203)."""
    [declaration] = parse_declarations([{"model": "fct_orders", "grain": ["order_id"]}])
    from exmergo_dex_core.transform.rewrite import RewriteError

    content = "models:\n  - config: {}\n    name: fct_orders\n"
    with pytest.raises(RewriteError, match="shares its line"):
        render(content, declaration)


def test_a_flow_style_entry_that_uses_an_alias_still_refuses():
    """An aliased node cannot be restyled: the re-render would leave the
    anchor's other reference pointing at nothing (#1203)."""
    [declaration] = parse_declarations([{"model": "fct_orders", "grain": ["order_id"]}])
    from exmergo_dex_core.transform.rewrite import RewriteError

    content = "shared: &keep {a: 1}\nmodels:\n  - {name: fct_orders, meta: *keep}\n"
    with pytest.raises(RewriteError, match="anchor"):
        render(content, declaration)


def test_a_flow_style_entry_with_an_unused_anchor_renders():
    """An anchor nothing aliases is dropped by the restyle; nothing else
    references it, so the render is safe."""
    [declaration] = parse_declarations([{"model": "fct_orders", "grain": ["order_id"]}])

    out = render("models:\n  - {name: &me fct_orders}\n", declaration)

    entry = _entry(out)
    assert entry["name"] == "fct_orders"
    assert entry["config"]["meta"]["dex"]["grain"] == ["order_id"]


def test_an_entry_nested_in_a_flow_style_models_list_still_refuses():
    [declaration] = parse_declarations([{"model": "fct_orders", "grain": ["order_id"]}])
    from exmergo_dex_core.transform.rewrite import RewriteError

    with pytest.raises(RewriteError, match="flow style"):
        render("models: [{name: fct_orders}]\n", declaration)


# --- indentless lists (#1495) ---------------------------------------------------

# PyYAML's `safe_dump` writes a block list with its dashes at its key's own
# column. Each case renders into such a list and keeps every line the file had.


def _only_added_lines(before: str, after: str) -> None:
    import difflib

    ops = difflib.SequenceMatcher(
        None, before.splitlines(keepends=True), after.splitlines(keepends=True)
    ).get_opcodes()
    assert all(tag in ("equal", "insert") for tag, *_ in ops), after


def test_an_entry_with_an_indentless_data_tests_list_renders():
    [declaration] = parse_declarations([{"model": "m", "description": "x"}])
    content = "version: 2\nmodels:\n- name: m\n  data_tests:\n  - not_null_x\n"

    assert render(content, declaration) == content + "  description: x\n"


def test_an_indentless_model_test_list_is_extended_indentless():
    [declaration] = parse_declarations([{"model": "m", "grain": ["a", "b"]}])
    content = "version: 2\nmodels:\n- name: m\n  data_tests:\n  - not_null_x\n"

    out = render(content, declaration, render_tests=["dex_unique_combination"])

    _only_added_lines(content, out)
    assert "  - not_null_x\n  - dex_unique_combination:\n" in out
    assert [
        next(iter(t)) if isinstance(t, dict) else t
        for t in _entry(out, "m")["data_tests"]
    ] == ["not_null_x", "dex_unique_combination"]
    assert _entry(out, "m")["config"]["meta"]["dex"]["grain"] == ["a", "b"]


def test_an_indentless_column_test_list_is_extended_indentless():
    [declaration] = parse_declarations(
        [{"model": "m", "grain": ["id"], "columns": {"id": {"description": "d"}}}]
    )
    content = (
        "version: 2\n"
        "models:\n"
        "- name: m\n"
        "  columns:\n"
        "  - name: id\n"
        "    data_tests:\n"
        "    - not_null\n"
        "  - name: other\n"
    )

    out = render(content, declaration)

    _only_added_lines(content, out)
    assert "    - not_null\n    - unique:\n" in out
    [column, other] = _entry(out, "m")["columns"]
    assert column["description"] == "d"
    assert [
        t if isinstance(t, str) else next(iter(t)) for t in column["data_tests"]
    ] == ["not_null", "unique"]
    assert other == {"name": "other"}


def test_a_comment_between_indentless_items_stays_inside_the_list():
    [declaration] = parse_declarations([{"model": "m", "description": "x"}])
    head = (
        "version: 2\n"
        "models:\n"
        "- name: m\n"
        "  data_tests:\n"
        "  - not_null_x\n"
        "  # second test added by hand\n"
        "  - unique_y\n"
    )

    out = render(head + "- name: m2\n", declaration)

    assert out == head + "  description: x\n- name: m2\n"


def test_replacing_an_indentless_list_replaces_every_item():
    from exmergo_dex_core.transform.declarations import _model_entry, _set_key

    content = (
        "models:\n- name: m\n  data_tests:\n  - a\n  # note\n  - b\n  description: x\n"
    )

    out = _set_key(content, lambda r: _model_entry(r, "m"), "data_tests", ["z"])

    assert out == "models:\n- name: m\n  data_tests:\n    - z\n  description: x\n"


def test_an_indentless_pair_span_takes_inner_comments_but_not_a_trailing_one():
    from exmergo_dex_core.transform.rewrite import _pair_span

    content = "vars:\n  a:\n  - 1\n  # c\n  - 2\n  # trailing\n  b: 3\n"
    key = content.index("a:")

    start, end = _pair_span(content, (key, key + 1), None)

    assert content[start:end] == "  a:\n  - 1\n  # c\n  - 2\n"


def test_a_column_is_added_to_an_indentless_columns_list():
    [declaration] = parse_declarations(
        [{"model": "m", "columns": {"email": {"role": "attribute"}}}]
    )
    content = "version: 2\nmodels:\n- name: m\n  columns:\n  - name: id\n- name: n\n"

    out = render(content, declaration)

    _only_added_lines(content, out)
    assert "  - name: id\n  - name: email\n" in out
    assert [c["name"] for c in _entry(out, "m")["columns"]] == ["id", "email"]
    assert _entry(out, "n") == {"name": "n"}


def test_a_declaration_into_indentless_lists_passes_dbt_parse(
    dbt_project_dir: Path, tmp_path: Path, capsys
):
    pytest.importorskip("dbt.adapters.duckdb")
    from exmergo_dex_core.transform.build import shadow_parse

    schema = dbt_project_dir / "models/staging/schema.yml"
    before = (
        "version: 2\n"
        "models:\n"
        "- name: stg_customers\n"
        "  data_tests:\n"
        "  - not_null:\n"
        "      column_name: email\n"
        "  columns:\n"
        "  - name: id\n"
        "    data_tests:\n"
        "    - not_null\n"
    )
    schema.write_text(before, encoding="utf-8")
    rc, envelope = _run(
        [
            "--repo-root",
            str(tmp_path),
            "transform",
            "plan",
            "declare stg_customers",
            "--edits-file",
            _payload(tmp_path, {"declarations": [STAGING]}),
        ],
        capsys,
    )
    assert rc == 0, envelope
    rc, applied = _run(
        [
            "--repo-root",
            str(tmp_path),
            "transform",
            "apply",
            envelope["data"]["plan_id"],
        ],
        capsys,
    )
    assert rc == 0, applied

    after = schema.read_text(encoding="utf-8")
    _only_added_lines(before, after)
    assert "    - not_null\n    - unique:\n" in after
    parsed = shadow_parse(dbt_project_dir, [])
    assert parsed["available"], parsed
    assert parsed["success"], parsed


# --- where it lands -------------------------------------------------------------


def test_the_model_s_existing_entry_is_found_in_a_shared_file():
    files = _project(HAND_WRITTEN)

    assert schema_path(files, "fct_orders") == "models/marts/_marts.yml"


def test_a_model_with_no_entry_gets_one_beside_its_sql():
    [declaration] = parse_declarations([FULL])

    edits, _warnings = apply_declarations([declaration], _view(_project()), [])

    [edit] = edits
    assert edit.path == "models/marts/fct_orders.yml"
    assert edit.kind is EditKind.SCHEMA_YML
    assert _entry(edit.new_content)["config"]["meta"]["dex"]["grain"] == ["order_id"]


def test_a_declaration_folds_into_the_schema_edit_the_payload_already_carries():
    [declaration] = parse_declarations([{"model": "fct_orders", "description": "x"}])
    authored = PlanEdit(
        path="models/marts/_marts.yml",
        kind=EditKind.SCHEMA_YML,
        new_content=HAND_WRITTEN,
    )

    edits, _warnings = apply_declarations([declaration], _view(_project()), [authored])

    [edit] = edits
    assert edit.path == authored.path
    assert _entry(edit.new_content)["description"] == "x"


# --- refusals and warnings ------------------------------------------------------


@pytest.mark.parametrize(
    ("declaration", "expected"),
    [
        ({"model": "fct_nothing"}, "is not a model in this project"),
        (
            {"model": "fct_orders", "columns": {"margin": {"role": "measure"}}},
            "does not produce",
        ),
        ({"model": "fct_orders", "grain": ["order_key"]}, "grain column"),
        (
            {
                "model": "fct_orders",
                "columns": {"customer_id": {"references": "dim_people.id"}},
            },
            "an installed package has a model, seed or snapshot named 'dim_people'",
        ),
        (
            {
                "model": "fct_orders",
                "columns": {"customer_id": {"references": "dim_customers.cust_key"}},
            },
            "does not produce a column 'cust_key'",
        ),
        (
            {
                "model": "fct_orders",
                "columns": {"customer_id": {"references": "dim_customers"}},
            },
            "<model>.<column>",
        ),
    ],
)
def test_a_declaration_that_contradicts_the_project_is_refused(declaration, expected):
    parsed = parse_declarations([declaration])

    with pytest.raises(DeclarationError) as caught:
        apply_declarations(parsed, _view(_project()), [])

    assert expected in str(caught.value)


def test_a_declaration_against_a_union_model_refuses_an_absent_column():
    files = {
        "models/marts/fct_orders.sql": (
            "select 1 as order_id, 2 as customer_id\nunion all\nselect 3, 4\n"
        ),
    }
    parsed = parse_declarations(
        [
            {
                "model": "fct_orders",
                "grain": ["order_id"],
                "columns": {"absent": {"role": "dimension"}},
            }
        ]
    )
    with pytest.raises(DeclarationError, match="does not produce"):
        apply_declarations(parsed, _view(files), [])


def test_a_declaration_against_a_union_model_accepts_declared_columns():
    files = {
        "models/marts/fct_orders.sql": (
            "select 1 as order_id, 2 as customer_id\nunion all\nselect 3, 4\n"
        ),
    }
    parsed = parse_declarations(
        [
            {
                "model": "fct_orders",
                "grain": ["order_id"],
                "columns": {
                    "order_id": {"role": "key"},
                    "customer_id": {"role": "dimension"},
                },
            }
        ]
    )
    _edits, warnings = apply_declarations(parsed, _view(files), [])
    assert not any("not checked" in w for w in warnings)


def test_a_filter_on_a_column_that_looks_like_personal_data_is_refused():
    parsed = parse_declarations(
        [
            {
                "model": "fct_orders",
                "population": {
                    "filters": [{"column": "email", "excludes": ["a@example.com"]}]
                },
            }
        ]
    )

    with pytest.raises(DeclarationError, match="committed to git"):
        apply_declarations(parsed, _view(_project()), [])


def test_a_reviewed_filter_column_is_cleared_by_pii_overrides():
    parsed = parse_declarations(
        [
            {
                "model": "fct_orders",
                "population": {"filters": [{"column": "email", "excludes": ["x"]}]},
            }
        ]
    )

    apply_declarations(
        parsed, _view(_project()), [], pii_overrides={"fct_orders.email"}
    )


def test_missing_intent_warns_and_never_refuses():
    parsed = parse_declarations([{"model": "fct_orders"}])

    edits, warnings = apply_declarations(parsed, _view(_project()), [])

    assert edits == [] or all(e.kind is EditKind.SCHEMA_YML for e in edits)
    assert any("with no declared role" in w for w in warnings)


def test_partial_declaration_uses_existing_column_roles_for_warnings():
    [existing] = parse_declarations([FULL])
    existing_schema = render(None, existing)
    files = _project(existing_schema)

    [partial] = parse_declarations(
        [
            {
                "model": "fct_orders",
                "assumptions": [
                    {
                        "decision": "How order totals are interpreted",
                        "chosen": "Use the existing business definition",
                        "evidence": "data",
                    }
                ],
            }
        ]
    )

    _edits, warnings = apply_declarations([partial], _view(files), [])

    assert not any("with no declared role" in warning for warning in warnings)


# --- decisions ------------------------------------------------------------------


def test_decisions_are_read_back_from_the_rendered_yaml():
    [declaration] = parse_declarations([FULL])
    files = {"models/marts/_marts.yml": render(HAND_WRITTEN, declaration)}

    assert decisions(files, {"fct_orders"}) == [
        {
            "model": "fct_orders",
            "decision": "Which order statuses count as revenue",
            "chosen": "completed and shipped",
            "evidence": "precedent",
            # The one-line justification travels with the decision (#1115).
            "detail": "every model reading stg_orders.status excludes them",
        }
    ]
    assert decisions(files, {"dim_customers"}) == []


# --- reconcile agrees on the lookup ---------------------------------------------


def test_reconcile_finds_a_staging_model_declared_in_a_shared_file(tmp_path: Path):
    from exmergo_dex_core.adapters.project import DbtProject

    project = tmp_path / "p"
    (project / "models" / "staging").mkdir(parents=True)
    (project / "dbt_project.yml").write_text(
        "name: p\nversion: '1.0'\nprofile: p\n", encoding="utf-8"
    )
    (project / "models" / "staging" / "stg_orders.sql").write_text(
        "select 1 as id\n", encoding="utf-8"
    )
    (project / "models" / "staging" / "_staging.yml").write_text(
        "version: 2\nmodels:\n  - name: stg_orders\n    columns:\n      - name: id\n",
        encoding="utf-8",
    )

    placement = DbtProject(repo_root=project, project_dir=project)

    assert (
        placement.edit_path(EditKind.SCHEMA_YML, "orders")
        == "models/staging/_staging.yml"
    )
    # A model the project does not have yet goes where the scaffold puts one.
    assert (
        placement.edit_path(EditKind.SCHEMA_YML, "refunds")
        == "models/staging/stg_refunds.yml"
    )

    from exmergo_dex_core.dbt_project import load as load_project
    from exmergo_dex_core.maintain.declare import DeclarationEdits, Placed

    placed = DeclarationEdits(load_project(project), placement).resolve("orders")
    assert placed == Placed("models/staging/_staging.yml", "stg_orders")


# --- end to end -----------------------------------------------------------------


def _run(argv: list[str], capsys) -> tuple[int, dict]:
    rc = main(argv)
    out = capsys.readouterr().out
    assert out.count("\n") == 1, "exactly one line on stdout"
    return rc, json.loads(out)


def _payload(tmp_path: Path, body: dict) -> str:
    path = tmp_path / "payload.json"
    path.write_text(json.dumps(body), encoding="utf-8")
    return str(path)


STAGING = {
    "model": "stg_customers",
    "description": "One row per customer.",
    "grain": ["id"],
    "columns": {"id": {"role": "key"}, "email": {"role": "attribute"}},
    "assumptions": [
        {
            "decision": "Whether test accounts count as customers",
            "chosen": "they do",
            "evidence": "default",
        }
    ],
}


def test_plan_then_apply_declares_the_model_where_it_already_lives(
    dbt_project_dir: Path, tmp_path: Path, capsys
):
    rc, envelope = _run(
        [
            "--repo-root",
            str(tmp_path),
            "transform",
            "plan",
            "declare stg_customers",
            "--edits-file",
            _payload(tmp_path, {"declarations": [STAGING]}),
        ],
        capsys,
    )

    assert rc == 0, envelope
    # Into the shared schema.yml the project already declares it in, never a
    # second `stg_customers.yml` beside it.
    assert envelope["data"]["paths"] == ["models/staging/schema.yml"]
    assert envelope["data"]["decisions"] == [
        {
            "model": "stg_customers",
            "decision": "Whether test accounts count as customers",
            "chosen": "they do",
            "evidence": "default",
        }
    ]

    rc, applied = _run(
        [
            "--repo-root",
            str(tmp_path),
            "transform",
            "apply",
            envelope["data"]["plan_id"],
        ],
        capsys,
    )

    assert rc == 0, applied
    assert applied["data"]["decisions"] == envelope["data"]["decisions"]
    written = (dbt_project_dir / "models/staging/schema.yml").read_text(
        encoding="utf-8"
    )
    entry = _entry(written, "stg_customers")
    assert entry["config"]["meta"]["dex"]["grain"] == ["id"]
    # The column's own `tests:` list keeps its key and gains `unique`.
    id_column = next(c for c in entry["columns"] if c["name"] == "id")
    assert id_column["tests"] == [
        "not_null",
        {"unique": claimed("stg_customers", "grain", ["id"], check="unique")},
    ]


def test_a_malformed_declaration_is_an_error_envelope_naming_the_fix(
    dbt_project_dir: Path, tmp_path: Path, capsys
):
    rc, envelope = _run(
        [
            "--repo-root",
            str(tmp_path),
            "transform",
            "plan",
            "declare",
            "--edits-file",
            _payload(
                tmp_path,
                {
                    "declarations": [
                        {"model": "stg_customers", "columns": {"phone": {}}}
                    ]
                },
            ),
        ],
        capsys,
    )

    assert rc == 1
    assert envelope["status"] == "error"
    assert "does not produce" in envelope["errors"][0]


def test_a_plan_writing_model_sql_with_no_declaration_warns(
    dbt_project_dir: Path, tmp_path: Path, capsys
):
    rc, envelope = _run(
        [
            "--repo-root",
            str(tmp_path),
            "transform",
            "plan",
            "new mart",
            "--edits-file",
            _payload(
                tmp_path,
                {
                    "edits": [
                        {
                            "path": "models/marts/fct_customers.sql",
                            "kind": "model_sql",
                            "content": "select id from {{ ref('stg_customers') }}\n",
                        }
                    ]
                },
            ),
        ],
        capsys,
    )

    assert rc == 0, envelope
    assert any(
        "declares nothing about what it means" in w for w in envelope["warnings"]
    )
    assert envelope["data"]["decisions"] == []


def test_a_semantic_plan_carries_declarations_beside_its_definitions(
    dbt_project_dir: Path, tmp_path: Path, capsys
):
    semantic_yaml = (
        "semantic_models:\n"
        "  - name: customers\n"
        "    model: ref('stg_customers')\n"
        "    entities:\n"
        "      - name: customer\n"
        "        type: primary\n"
        "        expr: id\n"
        "    measures:\n"
        "      - name: customer_count\n"
        "        agg: count\n"
        "        expr: id\n"
    )
    rc, envelope = _run(
        [
            "--repo-root",
            str(tmp_path),
            "semantic",
            "define",
            "customers",
            "--edits-file",
            _payload(
                tmp_path,
                {
                    "edits": [
                        {
                            "path": "models/semantic/customers.yml",
                            "content": semantic_yaml,
                        }
                    ],
                    "declarations": [STAGING],
                },
            ),
        ],
        capsys,
    )

    assert rc == 0, envelope
    assert sorted(envelope["data"]["paths"]) == [
        "models/semantic/customers.yml",
        "models/staging/schema.yml",
    ]
    assert [d["model"] for d in envelope["data"]["decisions"]] == ["stg_customers"]


def test_a_schema_edit_dbt_cannot_parse_is_refused_before_it_is_stored(
    dbt_project_dir: Path, tmp_path: Path, capsys
):
    """A second entry for a model already declared elsewhere is dbt's
    `DuplicatePatchPathError`; the parse gate now runs for `schema_yml` edits, so
    it is refused at plan time rather than at build."""

    pytest.importorskip("dbt.adapters.duckdb")
    rc, envelope = _run(
        [
            "--repo-root",
            str(tmp_path),
            "transform",
            "plan",
            "second entry",
            "--edits-file",
            _payload(
                tmp_path,
                {
                    "edits": [
                        {
                            "path": "models/staging/stg_customers.yml",
                            "kind": "schema_yml",
                            "content": "version: 2\nmodels:\n  - name: stg_customers\n",
                        }
                    ]
                },
            ),
        ],
        capsys,
    )

    assert rc == 1
    assert "dbt parse failed" in envelope["errors"][0]


def test_build_reports_the_decisions_of_the_models_it_ran(
    dbt_project_dir: Path, tmp_path: Path, capsys, monkeypatch
):
    import importlib
    import subprocess

    rc, envelope = _run(
        [
            "--repo-root",
            str(tmp_path),
            "transform",
            "plan",
            "declare stg_customers",
            "--edits-file",
            _payload(tmp_path, {"declarations": [STAGING]}),
        ],
        capsys,
    )
    assert rc == 0, envelope
    _run(
        [
            "--repo-root",
            str(tmp_path),
            "transform",
            "apply",
            envelope["data"]["plan_id"],
        ],
        capsys,
    )

    run_results = dex_target(dbt_project_dir) / "run_results.json"
    build_module = importlib.import_module("exmergo_dex_core.transform.build")

    def fake(timeout: float, cwd, env=None):
        def run(argv: list[str]):
            run_results.parent.mkdir(parents=True, exist_ok=True)
            run_results.write_text(
                json.dumps(
                    {
                        "results": [
                            {
                                "unique_id": "model.dex_test.stg_customers",
                                "status": "success",
                                "execution_time": 0.1,
                                "adapter_response": {},
                            }
                        ]
                    }
                ),
                encoding="utf-8",
            )
            return subprocess.CompletedProcess(argv, 0, "", "")

        return run

    monkeypatch.setattr(build_module, "_default_runner", fake)
    rc, built = _run(
        [
            "--repo-root",
            str(tmp_path),
            "transform",
            "build",
            "--target",
            "dev",
            "--confirm",
        ],
        capsys,
    )

    assert rc == 0, built
    assert [d["decision"] for d in built["data"]["decisions"]] == [
        "Whether test accounts count as customers"
    ]


def test_a_command_that_takes_no_declarations_refuses_a_payload_carrying_them(
    dbt_project_dir: Path, tmp_path: Path, capsys
):
    _rc, envelope = _run(
        [
            "--repo-root",
            str(tmp_path),
            "transform",
            "rename",
            "model",
            "stg_customers",
            "stg_people",
            "--edits-file",
            _payload(tmp_path, {"edits": [], "declarations": [STAGING]}),
        ],
        capsys,
    )

    assert envelope["status"] == "error"
    assert "does not take declarations" in envelope["errors"][0]


# --- population.parent (#857) ------------------------------------------------------

PARENT = {"model": "dim_customers", "key": {"customer_id": "customer_id"}}


@pytest.mark.parametrize(
    ("parent", "expected"),
    [
        ({"model": "dim_customers"}, "population.parent.key is required"),
        ({"model": "dim_customers", "key": {}}, "map at least one output column"),
        ({"model": " ", "key": {"a": "b"}}, "name the parent model"),
        ({"model": "dim_customers", "key": {"a": "b"}, "kind": "x"}, "kind"),
    ],
)
def test_a_malformed_population_parent_is_refused_naming_the_field(parent, expected):
    with pytest.raises(DeclarationError, match="declarations\\[0\\]") as caught:
        parse_declarations([{"model": "m", "population": {"parent": parent}}])

    assert expected in str(caught.value)


@pytest.mark.parametrize(
    ("parent", "expected"),
    [
        (
            {"model": "dim_people", "key": {"customer_id": "customer_id"}},
            "an installed package has a model, seed or snapshot named 'dim_people'",
        ),
        (
            {"model": "dim_customers", "key": {"customer_id": "cust_key"}},
            "does not produce a column 'cust_key'",
        ),
        (
            {"model": "dim_customers", "key": {"cust": "customer_id"}},
            "population.parent key column(s) cust",
        ),
        (
            {"model": "fct_orders", "key": {"order_id": "order_id"}},
            "declares itself as its population.parent",
        ),
    ],
)
def test_a_population_parent_the_project_cannot_satisfy_is_refused(parent, expected):
    parsed = parse_declarations(
        [{"model": "fct_orders", "population": {"parent": parent}}]
    )

    with pytest.raises(DeclarationError) as caught:
        apply_declarations(parsed, _view(_project()), [])

    assert expected in str(caught.value)
    assert "population.parent" in str(caught.value)


def test_a_population_parent_renders_into_meta_and_warns_off_the_grain():
    parsed = parse_declarations(
        [
            {
                "model": "fct_orders",
                "grain": ["order_id"],
                "population": {"parent": PARENT},
            }
        ]
    )

    edits, warnings = apply_declarations(parsed, _view(_project()), [])

    entry = _entry(edits[0].new_content)
    assert entry["config"]["meta"]["dex"]["population"] == {"parent": PARENT}
    assert any("keyed on customer_id but its grain is order_id" in w for w in warnings)


def test_adding_a_parent_keeps_the_population_rule_and_filters_already_declared():
    [first] = parse_declarations([FULL])
    [second] = parse_declarations(
        [{"model": "fct_orders", "population": {"parent": PARENT}}]
    )

    population = _entry(render(render(HAND_WRITTEN, first), second))["config"]["meta"][
        "dex"
    ]["population"]

    assert population["rule"] == FULL["population"]["rule"]
    assert population["filters"] == FULL["population"]["filters"]
    assert population["parent"] == PARENT

    # And the other way round: restating the filters keeps the parent.
    [third] = parse_declarations(
        [
            {
                "model": "fct_orders",
                "population": {"filters": [{"column": "status", "excludes": ["x"]}]},
            }
        ]
    )
    again = _entry(render(render(HAND_WRITTEN, second), third))["config"]["meta"][
        "dex"
    ]["population"]
    assert again["parent"] == PARENT
    assert again["filters"] == [{"column": "status", "excludes": ["x"]}]


def test_a_population_with_only_a_parent_reads_back():
    from exmergo_dex_core.project_definitions import read_population

    population = read_population({"parent": PARENT})

    assert population is not None
    assert population.parent is not None
    assert population.parent.key == {"customer_id": "customer_id"}
    assert read_population({"parent": {"model": "x", "key": {"a": 1}}}) is None


# --- history: a temporal contract (#1027) -----------------------------------------

_SNAPSHOT = (
    "{% snapshot hosts_snapshot %}\n{{ config(unique_key='host_id', "
    "strategy='check', check_cols='all') }}\nselect 1 as host_id\n{% endsnapshot %}\n"
)
_HISTORY_SQL = "select 1 as host_id, 0 as changes, current_date as latest_at\n"
_HISTORY = {
    "snapshot": "hosts_snapshot",
    "entity": {"host_id": "host_id"},
    "status": {"column": "is_super", "target": True},
    "initial_observation": "baseline",
    "null_status": "ignore",
    "population": "ever_target",
    "time": {"column": "dbt_valid_from", "provenance": "capture"},
    "measures": {
        "transition_count": "changes",
        "latest_target_transition_at": "latest_at",
    },
}


def _history_view(**extra: str) -> DbtProjectView:
    view = _view(
        {
            "models/marts/host_history.sql": _HISTORY_SQL,
            "snapshots/hosts_snapshot.sql": _SNAPSHOT,
            **extra,
        }
    )
    return view.model_copy(update={"snapshot_paths": ["snapshots"]})


def _declare_history(history: dict, view: DbtProjectView | None = None):
    parsed = parse_declarations([{"model": "host_history", "history": history}])
    return apply_declarations(parsed, view or _history_view(), [])


def test_a_history_renders_into_meta_as_declared():
    edits, warnings = _declare_history(_HISTORY)
    entry = _entry(edits[0].new_content, "host_history")
    assert entry["config"]["meta"]["dex"]["history"] == _HISTORY
    assert not any("declares history without" in w for w in warnings)


def test_a_history_on_a_yaml_defined_snapshot_is_accepted():
    view = _view(
        {
            "models/marts/host_history.sql": _HISTORY_SQL,
            "snapshots/hosts.yml": (
                "snapshots:\n  - name: hosts_snapshot\n    relation: ref('x')\n"
            ),
        }
    )
    edits, _warnings = _declare_history(_HISTORY, view)
    assert _entry(edits[0].new_content, "host_history")


def test_a_population_parent_can_name_a_yaml_defined_snapshot():
    view = _view(
        {
            "models/marts/fct_orders.sql": ORDERS_SQL,
            "snapshots/hosts.yml": (
                "snapshots:\n  - name: hosts_snapshot\n    relation: ref('x')\n"
            ),
        }
    )
    parsed = parse_declarations(
        [
            {
                "model": "fct_orders",
                "population": {
                    "parent": {
                        "model": "hosts_snapshot",
                        "key": {"customer_id": "customer_id"},
                    }
                },
            }
        ]
    )
    assert apply_declarations(parsed, view, [])


@pytest.mark.parametrize(
    ("change", "expected"),
    [
        ({"initial_observation": "maybe"}, "initial_observation"),
        ({"null_status": "as_false"}, "null_status"),
        ({"population": "some"}, "population"),
        ({"time": {"column": "x", "provenance": "wall"}}, "provenance"),
        ({"entity": {}}, "entity"),
        ({"surprise": 1}, "surprise"),
    ],
)
def test_a_malformed_history_is_refused_naming_the_field(change, expected):
    with pytest.raises(DeclarationError) as caught:
        parse_declarations(
            [{"model": "host_history", "history": {**_HISTORY, **change}}]
        )
    assert expected in str(caught.value)


@pytest.mark.parametrize(
    ("change", "expected"),
    [
        ({"snapshot": "stg_hosts"}, "no snapshot by that name"),
        ({"entity": {"nope": "host_id"}}, "nope"),
        ({"measures": {"transition_count": "nope"}}, "nope"),
    ],
)
def test_a_history_the_project_cannot_satisfy_is_refused(change, expected):
    with pytest.raises(DeclarationError) as caught:
        _declare_history({**_HISTORY, **change})
    assert expected in str(caught.value)


def test_a_status_target_on_personal_data_is_refused():
    with pytest.raises(DeclarationError) as caught:
        _declare_history(
            {**_HISTORY, "status": {"column": "email", "target": "a@example.com"}}
        )
    assert "personal data" in str(caught.value)
    assert "history" in str(caught.value)


@pytest.mark.parametrize(
    ("dropped", "owed"),
    [
        ("initial_observation", "initial_observation"),
        ("null_status", "null_status"),
        ("population", "population"),
        ("time", "time, with its provenance"),
    ],
)
def test_a_policy_left_out_warns_and_is_never_assumed(dropped, owed):
    history = {k: v for k, v in _HISTORY.items() if k != dropped}
    edits, warnings = _declare_history(history)
    rendered = _entry(edits[0].new_content, "host_history")["config"]["meta"]["dex"]
    assert dropped not in rendered["history"]
    assert any(owed in w and "assumes no temporal policy" in w for w in warnings)


def test_a_declaration_with_no_history_renders_no_history_key():
    edits, _warnings = apply_declarations(
        parse_declarations([{"model": "fct_orders", "grain": ["order_id"]}]),
        _view(_project()),
        [],
    )
    assert "history" not in edits[0].new_content


@pytest.mark.parametrize(
    ("sql", "owed"),
    [
        ("select host_id, lag(s) over (order by t) from {{ ref('snap') }}", True),
        ("select host_id, min(dbt_valid_from) from {{ ref('snap') }} group by 1", True),
        ("select host_id from {{ ref('snap') }} where dbt_valid_to is null", False),
        ("select host_id, lag(s) over (order by t) from {{ ref('stg') }}", False),
    ],
)
def test_only_a_model_walking_a_snapshots_versions_is_asked_for_history(sql, owed):
    from exmergo_dex_core.transform import drafting

    files = {"snapshots/snap.sql": "{% snapshot snap %}select 1{% endsnapshot %}"}
    assert drafting._reads_snapshot_history(sql, files) is owed


@pytest.mark.parametrize(
    ("release", "materialization", "warns", "expected_msg"),
    [
        (
            "0.16.4",
            "elementary",
            True,
            (
                "installed Elementary release 0.16.4 ignores "
                "disable_test_samples; upgrade the package to 0.20.0 or later, or "
                "set test_sample_row_count: 0 for the project"
            ),
        ),
        (
            "0.20.0-rc.1",
            "elementary",
            True,
            (
                "installed Elementary release 0.20.0-rc.1 ignores "
                "disable_test_samples; upgrade the package to 0.20.0 or later, or "
                "set test_sample_row_count: 0 for the project"
            ),
        ),
        (
            "0.20.0",
            "elementary",
            False,
            None,
        ),
        (
            "0.26.1",
            "elementary",
            False,
            None,
        ),
        (
            "0.16.4",
            "dbt",
            False,
            None,
        ),
        # Above the newest release the fixture runs (#1445): that the flag is
        # still read is not taken from the releases before it.
        (
            "0.26.2",
            "elementary",
            True,
            (
                "installed Elementary release 0.26.2 is newer than the newest "
                "release dex was run against (0.26.1), so whether it honours "
                "disable_test_samples is unchecked (elementary_release_untested); "
                "set test_sample_row_count: 0 for the project to keep samples off "
                "whatever it does"
            ),
        ),
        (
            "0.26.2",
            "dbt",
            False,
            None,
        ),
        (
            None,
            "elementary",
            True,
            (
                "could not tell the installed Elementary release; releases "
                "below 0.20.0 ignore disable_test_samples; upgrade the package "
                "to 0.20.0 or later, or set test_sample_row_count: 0 for the project"
            ),
        ),
        (
            "unknown-build-42",
            "elementary",
            True,
            (
                "could not tell the installed Elementary release; releases "
                "below 0.20.0 ignore disable_test_samples; upgrade the package "
                "to 0.20.0 or later, or set test_sample_row_count: 0 for the project"
            ),
        ),
    ],
)
def test_elementary_sampling_warning_when_declaring_model(
    tmp_path: Path, release, materialization, warns, expected_msg
):
    """When Elementary ignores disable_test_samples on rendered tests, warn (#1381)."""
    from tests.transform.test_elementary import _write, manifest, project_yml

    install = "dbt_packages"
    flag = "false" if materialization == "elementary" else "true"
    _write(tmp_path, "dbt_project.yml", project_yml(flag=flag))
    if release is not None:
        _write(
            tmp_path,
            f"{install}/elementary/dbt_project.yml",
            f'name: elementary\nversion: "{release}"\n',
        )
    else:
        _write(
            tmp_path,
            f"{install}/elementary/dbt_project.yml",
            "name: elementary\n",
        )

    m = manifest(elementary=True)
    project_files = _project()
    view = DbtProjectView(
        root=str(tmp_path),
        project_name="p",
        profile_name="p",
        files={
            path: SourceFile(path=path, content=content, sha256="x")
            for path, content in project_files.items()
        },
        manifest=m,
    )

    parsed = parse_declarations([{"model": "fct_orders", "grain": ["order_id"]}])
    _edits, warnings = apply_declarations(parsed, view, [])

    if warns:
        assert any("disable_test_samples" in w for w in warnings)
        assert expected_msg in warnings
    else:
        assert not any("disable_test_samples" in w for w in warnings)


@pytest.mark.parametrize(("release", "warns"), [("0.26.1", False), ("0.26.2", True)])
def test_a_disabled_package_s_materialization_off_the_tested_releases_warns(
    tmp_path: Path, release: str, warns: bool
):
    """The package's materialization is picked while its models are disabled.
    On a tested release it hands each test to dbt's, so samples are not its to
    take; on an untested one nothing says so, and the warning stays (#1445)."""
    from tests.transform.test_elementary import _write, manifest, project_yml

    _write(tmp_path, "dbt_project.yml", project_yml(flag="false"))
    _write(
        tmp_path,
        "dbt_packages/elementary/dbt_project.yml",
        f'name: elementary\nversion: "{release}"\n',
    )
    view = DbtProjectView(
        root=str(tmp_path),
        project_name="p",
        profile_name="p",
        files={
            path: SourceFile(path=path, content=content, sha256="x")
            for path, content in _project().items()
        },
        manifest=manifest(models="disabled", hooks="disabled"),
    )

    parsed = parse_declarations([{"model": "fct_orders", "grain": ["order_id"]}])
    _edits, warnings = apply_declarations(parsed, view, [])

    assert any("elementary_release_untested" in w for w in warnings) is warns


def test_elementary_sampling_warning_not_emitted_when_no_unsampled_tests_rendered(
    tmp_path: Path,
):
    """No warning when declarations render no tests carrying the sampling flag."""
    from tests.transform.test_elementary import _write, manifest, project_yml

    _write(tmp_path, "dbt_project.yml", project_yml(flag="false"))
    _write(
        tmp_path,
        "dbt_packages/elementary/dbt_project.yml",
        'name: elementary\nversion: "0.16.4"\n',
    )
    m = manifest(elementary=True)
    project_files = _project()
    view = DbtProjectView(
        root=str(tmp_path),
        project_name="p",
        profile_name="p",
        files={
            path: SourceFile(path=path, content=content, sha256="x")
            for path, content in project_files.items()
        },
        manifest=m,
    )

    # Multi-column grain renders no unique or not_null test
    parsed = parse_declarations(
        [{"model": "fct_orders", "grain": ["order_id", "customer_id"]}]
    )
    _edits, warnings = apply_declarations(parsed, view, [])
    assert not any("disable_test_samples" in w for w in warnings)


def test_no_warning_when_existing_plain_tests_are_preserved(tmp_path: Path):
    """Preserving plain unique/not_null tests adds no flag, so emit no warning."""
    from tests.transform.test_elementary import _write, manifest, project_yml

    _write(tmp_path, "dbt_project.yml", project_yml(flag="false"))
    _write(
        tmp_path,
        "dbt_packages/elementary/dbt_project.yml",
        'name: elementary\nversion: "0.16.4"\n',
    )
    schema_with_plain_tests = (
        "version: 2\nmodels:\n  - name: fct_orders\n    columns:\n"
        "      - name: order_id\n        data_tests: [unique, not_null]\n"
    )
    project_files = _project()
    project_files["models/marts/fct_orders.yml"] = schema_with_plain_tests
    view = DbtProjectView(
        root=str(tmp_path),
        project_name="p",
        profile_name="p",
        files={
            path: SourceFile(path=path, content=content, sha256="x")
            for path, content in project_files.items()
        },
        manifest=manifest(elementary=True),
    )

    parsed = parse_declarations([{"model": "fct_orders", "grain": ["order_id"]}])
    _edits, warnings = apply_declarations(parsed, view, [])
    assert not any("disable_test_samples" in w for w in warnings)


def test_warning_when_no_manifest_available(tmp_path: Path):
    """Detect Elementary 0.16.4 from packages when manifest is absent."""
    from tests.transform.test_elementary import _write, project_yml

    _write(tmp_path, "dbt_project.yml", project_yml(flag="false"))
    _write(
        tmp_path,
        "dbt_packages/elementary/dbt_project.yml",
        'name: elementary\nversion: "0.16.4"\n',
    )
    project_files = _project()
    view = DbtProjectView(
        root=str(tmp_path),
        project_name="p",
        profile_name="p",
        files={
            path: SourceFile(path=path, content=content, sha256="x")
            for path, content in project_files.items()
        },
        manifest=None,
    )

    parsed = parse_declarations([{"model": "fct_orders", "grain": ["order_id"]}])
    _edits, warnings = apply_declarations(parsed, view, [])
    assert any("0.16.4" in w and "disable_test_samples" in w for w in warnings)

    # Variant b: flag is true, so dbt materialization is confirmed even without manifest
    _write(tmp_path, "dbt_project.yml", project_yml(flag="true"))
    _edits_b, warnings_b = apply_declarations(parsed, view, [])
    assert not any("disable_test_samples" in w for w in warnings_b)


def test_malformed_manifest_does_not_abort_declarations(tmp_path: Path):
    """A malformed manifest does not raise; declarations are safely rendered."""
    from tests.transform.test_elementary import _write, project_yml

    _write(tmp_path, "dbt_project.yml", project_yml(flag="false"))
    _write(
        tmp_path,
        "dbt_packages/elementary/dbt_project.yml",
        'name: elementary\nversion: "0.16.4"\n',
    )
    project_files = _project()
    view = DbtProjectView(
        root=str(tmp_path),
        project_name="p",
        profile_name="p",
        files={
            path: SourceFile(path=path, content=content, sha256="x")
            for path, content in project_files.items()
        },
        manifest={"nodes": ["invalid"]},
    )

    parsed = parse_declarations([{"model": "fct_orders", "grain": ["order_id"]}])
    edits, _warnings = apply_declarations(parsed, view, [])
    assert len(edits) > 0


def test_warning_uses_proposed_project_config(tmp_path: Path):
    """The check evaluates the configuration proposed by edits in the plan."""
    from tests.transform.test_elementary import _write, manifest, project_yml

    _write(tmp_path, "dbt_project.yml", project_yml(flag="true"))
    _write(
        tmp_path,
        "dbt_packages/elementary/dbt_project.yml",
        'name: elementary\nversion: "0.16.4"\n',
    )
    project_files = _project()
    view = DbtProjectView(
        root=str(tmp_path),
        project_name="p",
        profile_name="p",
        files={
            path: SourceFile(path=path, content=content, sha256="x")
            for path, content in project_files.items()
        },
        manifest=manifest(elementary=True),
    )

    # Plan includes an edit changing flag to false
    proposed_edit = PlanEdit(
        path="dbt_project.yml",
        kind=EditKind.PROJECT_YML,
        new_content=project_yml(flag="false"),
    )
    parsed = parse_declarations([{"model": "fct_orders", "grain": ["order_id"]}])
    _edits, warnings = apply_declarations(parsed, view, [proposed_edit])
    assert any("0.16.4" in w and "disable_test_samples" in w for w in warnings)


def test_warning_when_plan_adds_root_materialization_shim(tmp_path: Path):
    """A proposed root test materialization delegates to Elementary.

    This triggers the warning when declaring single-column grain.
    """
    from tests.transform.elementary_fixture import SHIM_SQL
    from tests.transform.test_elementary import _write, manifest, project_yml

    _write(tmp_path, "dbt_project.yml", project_yml(flag="true"))
    _write(
        tmp_path,
        "dbt_packages/elementary/dbt_project.yml",
        'name: elementary\nversion: "0.16.4"\n',
    )
    project_files = _project()
    view = DbtProjectView(
        root=str(tmp_path),
        project_name="p",
        profile_name="p",
        macro_paths=["macros"],
        files={
            path: SourceFile(path=path, content=content, sha256="x")
            for path, content in project_files.items()
        },
        manifest=manifest(elementary=True),
    )

    proposed_shim = PlanEdit(
        path="macros/shim.sql",
        kind=EditKind.MACRO_SQL,
        new_content=SHIM_SQL,
    )
    parsed = parse_declarations([{"model": "fct_orders", "grain": ["order_id"]}])
    _edits, warnings = apply_declarations(parsed, view, [proposed_shim])
    assert any("0.16.4" in w and "disable_test_samples" in w for w in warnings)


def test_no_warning_when_macro_contains_only_comment(tmp_path: Path):
    """Jinja and SQL comments referencing materialization must not trigger warning."""
    from tests.transform.test_elementary import _write, manifest, project_yml

    _write(tmp_path, "dbt_project.yml", project_yml(flag="true"))
    _write(
        tmp_path,
        "dbt_packages/elementary/dbt_project.yml",
        'name: elementary\nversion: "0.16.4"\n',
    )
    project_files = _project()
    project_files["macros/notes.sql"] = (
        "{# {% materialization test, default %} elementary #}\n"
        "/* materialization test elementary */\n"
    )
    view = DbtProjectView(
        root=str(tmp_path),
        project_name="p",
        profile_name="p",
        macro_paths=["macros"],
        files={
            path: SourceFile(path=path, content=content, sha256="x")
            for path, content in project_files.items()
        },
        manifest=manifest(elementary=True),
    )

    parsed = parse_declarations([{"model": "fct_orders", "grain": ["order_id"]}])
    _edits, warnings = apply_declarations(parsed, view, [])
    assert not any("disable_test_samples" in w for w in warnings)


def test_no_warning_on_description_containing_sampling_flag_text(tmp_path: Path):
    """A description edit containing flag text must not trigger warning."""
    from tests.transform.test_elementary import _write, manifest, project_yml

    _write(tmp_path, "dbt_project.yml", project_yml(flag="false"))
    _write(
        tmp_path,
        "dbt_packages/elementary/dbt_project.yml",
        'name: elementary\nversion: "0.16.4"\n',
    )
    schema_with_plain_tests = (
        "version: 2\nmodels:\n  - name: fct_orders\n    columns:\n"
        "      - name: order_id\n        data_tests: [unique, not_null]\n"
    )
    project_files = _project()
    project_files["models/marts/fct_orders.yml"] = schema_with_plain_tests
    view = DbtProjectView(
        root=str(tmp_path),
        project_name="p",
        profile_name="p",
        files={
            path: SourceFile(path=path, content=content, sha256="x")
            for path, content in project_files.items()
        },
        manifest=manifest(elementary=True),
    )

    parsed = parse_declarations(
        [
            {
                "model": "fct_orders",
                "grain": ["order_id"],
                "description": "Mentions disable_test_samples: true in prose",
            }
        ]
    )
    _edits, warnings = apply_declarations(parsed, view, [])
    assert not any("disable_test_samples" in w for w in warnings)


def test_warning_when_description_with_flag_text_replaced_and_test_added(
    tmp_path: Path,
):
    """Warning triggers when test is added even if flag count in file decreases."""
    from tests.transform.test_elementary import _write, manifest, project_yml

    _write(tmp_path, "dbt_project.yml", project_yml(flag="false"))
    _write(
        tmp_path,
        "dbt_packages/elementary/dbt_project.yml",
        'name: elementary\nversion: "0.16.4"\n',
    )
    schema_with_flag_in_desc = (
        "version: 2\nmodels:\n  - name: fct_orders\n"
        "    description: 'disable_test_samples: true and disable_test_samples: true'\n"
        "    columns:\n      - name: order_id\n"
    )
    project_files = _project()
    project_files["models/marts/fct_orders.yml"] = schema_with_flag_in_desc
    view = DbtProjectView(
        root=str(tmp_path),
        project_name="p",
        profile_name="p",
        files={
            path: SourceFile(path=path, content=content, sha256="x")
            for path, content in project_files.items()
        },
        manifest=manifest(elementary=True),
    )

    parsed = parse_declarations(
        [
            {
                "model": "fct_orders",
                "grain": ["order_id"],
                "description": "Clean description without flag phrase",
            }
        ]
    )
    _edits, warnings = apply_declarations(parsed, view, [])
    assert any("0.16.4" in w and "disable_test_samples" in w for w in warnings)


def test_target_dependent_elementary_sampling_warning_without_manifest_uncertain(
    tmp_path: Path,
):
    """Without dbt_prod_target, target-dependent enablement conveys uncertainty."""
    from tests.transform.test_elementary import _write, project_yml

    from exmergo_dex_core.transform.elementary_install import enabled_expression

    project_text = (
        project_yml(flag="false")
        + f'models:\n  elementary:\n    +enabled: "{enabled_expression("dev")}"\n'
    )
    _write(tmp_path, "dbt_project.yml", project_text)
    _write(
        tmp_path,
        "dbt_packages/elementary/dbt_project.yml",
        'name: elementary\nversion: "0.16.4"\n',
    )
    project_files = _project()
    view = DbtProjectView(
        root=str(tmp_path),
        project_name="shop",
        profile_name="shop",
        files={
            path: SourceFile(path=path, content=content, sha256="x")
            for path, content in project_files.items()
        },
        manifest=None,
    )

    parsed = parse_declarations([{"model": "fct_orders", "grain": ["order_id"]}])
    _edits, warnings = apply_declarations(parsed, view, [])
    assert any(
        "whether installed Elementary release 0.16.4 is enabled in production "
        "is unknown"
        in w
        and "set dbt_prod_target in .dex/config.yml" in w
        and "whether it honours disable_test_samples is uncertain" in w
        for w in warnings
    )


def test_target_dependent_elementary_sampling_warning_uses_dbt_prod_target(
    tmp_path: Path,
):
    """Production enablement for the sampling warning resolves from dbt_prod_target."""
    from tests.transform.test_elementary import _write, manifest, project_yml

    from exmergo_dex_core.transform.elementary_install import enabled_expression

    def _setup(
        root: Path, expr: str, *, with_config: str | None = None
    ) -> DbtProjectView:
        project_text = (
            project_yml(flag="false")
            + f'models:\n  elementary:\n    +enabled: "{expr}"\n'
        )
        _write(root, "dbt_project.yml", project_text)
        _write(
            root,
            "dbt_packages/elementary/dbt_project.yml",
            'name: elementary\nversion: "0.16.4"\n',
        )
        if with_config is not None:
            _write(root, ".dex/config.yml", with_config)
        project_files = _project()
        return DbtProjectView(
            root=str(root),
            project_name="shop",
            profile_name="shop",
            files={
                path: SourceFile(path=path, content=content, sha256="x")
                for path, content in project_files.items()
            },
            manifest=None,
        )

    parsed = parse_declarations([{"model": "fct_orders", "grain": ["order_id"]}])

    # 1. Without manifest, dbt_prod_target: prod enables != 'dev' -> certainty warning
    view_a = _setup(
        tmp_path / "a",
        enabled_expression("dev"),
        with_config="dbt_prod_target: prod\n",
    )
    _edits, warnings_a = apply_declarations(parsed, view_a, [])
    assert any(
        "installed Elementary release 0.16.4 ignores disable_test_samples" in w
        for w in warnings_a
    )

    # 2. Without manifest, dbt_prod_target: prod disables == 'staging' -> no warning
    view_b = _setup(
        tmp_path / "b",
        "{{ target.name == 'staging' }}",
        with_config="dbt_prod_target: prod\n",
    )
    _edits, warnings_b = apply_declarations(parsed, view_b, [])
    assert not any("disable_test_samples" in w for w in warnings_b)

    # 3. Guessing Jinja stays unknown even when dbt_prod_target is set
    view_c = _setup(
        tmp_path / "c",
        "{{ target.type | default('duckdb') == 'duckdb' }}",
        with_config="dbt_prod_target: prod\n",
    )
    _edits, warnings_c = apply_declarations(parsed, view_c, [])
    assert any(
        "whether installed Elementary release 0.16.4 is enabled in production "
        "is unknown"
        in w
        and "dbt_prod_target" not in w
        for w in warnings_c
    )

    # 4. With a real dbt-shaped dev manifest (no target_name field)
    dev_m = manifest(elementary=True, models="disabled")
    view_d = _setup(tmp_path / "d", enabled_expression("dev")).model_copy(
        update={"manifest": dev_m}
    )
    _edits, warnings_d_unset = apply_declarations(parsed, view_d, [])
    assert any(
        "whether installed Elementary release 0.16.4 is enabled in production "
        "is unknown"
        in w
        and "set dbt_prod_target in .dex/config.yml" in w
        for w in warnings_d_unset
    )

    _edits, warnings_d_prod = apply_declarations(parsed, view_d, [], prod_target="prod")
    assert any(
        "installed Elementary release 0.16.4 ignores disable_test_samples" in w
        for w in warnings_d_prod
    )

    view_e = _setup(tmp_path / "e", "{{ target.name == 'staging' }}").model_copy(
        update={"manifest": dev_m}
    )
    _edits, warnings_e = apply_declarations(parsed, view_e, [], prod_target="prod")
    assert not any("disable_test_samples" in w for w in warnings_e)

    # 5. Without manifest, target-dependent False stays quiet on supported releases
    # and keeps the untested-release warning on untested releases
    for idx, (rel, warns) in enumerate([("0.26.1", False), ("0.26.2", True)]):
        rdir = tmp_path / f"f_{idx}"
        view_f = _setup(
            rdir,
            "{{ target.name == 'staging' }}",
            with_config="dbt_prod_target: prod\n",
        )
        _write(
            rdir,
            "dbt_packages/elementary/dbt_project.yml",
            f'name: elementary\nversion: "{rel}"\n',
        )
        _edits, warnings_f = apply_declarations(parsed, view_f, [])
        assert any("elementary_release_untested" in w for w in warnings_f) is warns


def test_target_dependent_elementary_sampling_warning_with_root_shim(tmp_path: Path):
    """A root materialization delegating to Elementary warns when enablement
    is unknown.
    """
    from tests.transform.test_elementary import (
        ELEMENTARY_MAT,
        _macro,
        _write,
        manifest,
        project_yml,
    )

    from exmergo_dex_core.transform.elementary_install import enabled_expression

    project_text = (
        project_yml(flag="true")
        + f'models:\n  elementary:\n    +enabled: "{enabled_expression("dev")}"\n'
    )
    _write(tmp_path, "dbt_project.yml", project_text)
    _write(
        tmp_path,
        "dbt_packages/elementary/dbt_project.yml",
        'name: elementary\nversion: "0.16.4"\n',
    )
    project_files = _project()
    shim = _macro("shop", "materialization_test_default", depends=(ELEMENTARY_MAT,))
    shim_manifest = manifest(elementary=True, extra_macros=(shim,))
    view = DbtProjectView(
        root=str(tmp_path),
        project_name="shop",
        profile_name="shop",
        files={
            path: SourceFile(path=path, content=content, sha256="x")
            for path, content in project_files.items()
        },
        manifest=shim_manifest,
    )

    parsed = parse_declarations([{"model": "fct_orders", "grain": ["order_id"]}])
    _edits, warnings = apply_declarations(parsed, view, [])
    assert any(
        "whether installed Elementary release 0.16.4 is enabled in production "
        "is unknown"
        in w
        and "set dbt_prod_target in .dex/config.yml" in w
        for w in warnings
    )


def test_target_dependent_package_model_parent_check_advises_when_unresolved(
    tmp_path: Path,
):
    """Target-dependent package model enablement reports advisory when target
    is unknown.
    """
    from exmergo_dex_core.transform.elementary_install import enabled_expression

    project_text = (
        "name: shop\nversion: '1.0.0'\nprofile: shop\nmodel-paths: ['models']\n"
        f'models:\n  pkg:\n    +enabled: "{enabled_expression("dev")}"\n'
    )
    (tmp_path / "dbt_project.yml").write_text(project_text, encoding="utf-8")
    pkg_dir = tmp_path / "dbt_packages" / "pkg"
    (pkg_dir / "models").mkdir(parents=True)
    (pkg_dir / "dbt_project.yml").write_text(
        "name: pkg\nversion: '1.0.0'\nmodel-paths: ['models']\n", encoding="utf-8"
    )
    (pkg_dir / "models" / "parent_m.sql").write_text(
        "select 1 as id, 2 as val\n", encoding="utf-8"
    )

    view = DbtProjectView(
        root=str(tmp_path),
        project_name="shop",
        profile_name="shop",
        files={
            "dbt_project.yml": SourceFile(
                path="dbt_project.yml", content=project_text, sha256="x"
            ),
            "models/child.sql": SourceFile(
                path="models/child.sql",
                content="select id from {{ ref('parent_m') }}\n",
                sha256="y",
            ),
        },
        manifest=None,
    )

    parsed = parse_declarations(
        [
            {
                "model": "child",
                "columns": {"id": {"references": "parent_m.id"}},
            }
        ]
    )
    _edits, warnings = apply_declarations(parsed, view, [])
    assert any(
        (
            "whether 'parent_m' (model of package pkg, "
            "`dbt_packages/pkg/models/parent_m.sql`) is enabled is unknown for "
            "this target"
        )
        in w
        and "whether it produces 'id' was not checked here" in w
        and "set dbt_target in .dex/config.yml" in w
        and "`transform build --verify`" in w
        for w in warnings
    )


def test_target_dependent_package_model_parent_check_uses_configured_dbt_target(
    tmp_path: Path,
):
    """_check_reference reads configured dbt_target from .dex/config.yml."""
    (tmp_path / ".dex").mkdir()
    (tmp_path / ".dex" / "config.yml").write_text("dbt_target: dev\n", encoding="utf-8")
    pkg_dir = tmp_path / "dbt_packages" / "pkg"
    (pkg_dir / "models").mkdir(parents=True)
    (pkg_dir / "dbt_project.yml").write_text(
        "name: pkg\nversion: '1.0.0'\nmodel-paths: ['models']\n", encoding="utf-8"
    )
    (pkg_dir / "models" / "parent_m.sql").write_text(
        "select 1 as id, 2 as val\n", encoding="utf-8"
    )

    def _run_with(expr: str, ref_col: str) -> list[str]:
        project_text = (
            "name: shop\nversion: '1.0.0'\nprofile: shop\nmodel-paths: ['models']\n"
            f'models:\n  pkg:\n    +enabled: "{expr}"\n'
        )
        (tmp_path / "dbt_project.yml").write_text(project_text, encoding="utf-8")
        view = DbtProjectView(
            root=str(tmp_path),
            project_name="shop",
            profile_name="shop",
            files={
                "dbt_project.yml": SourceFile(
                    path="dbt_project.yml", content=project_text, sha256="x"
                ),
                "models/child.sql": SourceFile(
                    path="models/child.sql",
                    content="select id from {{ ref('parent_m') }}\n",
                    sha256="y",
                ),
            },
            manifest=None,
        )
        parsed = parse_declarations(
            [
                {
                    "model": "child",
                    "columns": {"id": {"references": f"parent_m.{ref_col}"}},
                }
            ]
        )
        _edits, warnings = apply_declarations(parsed, view, [])
        return warnings

    with pytest.raises(DeclarationError, match="is disabled in this project"):
        _run_with("{{ target.name != 'dev' }}", "id")

    warnings = _run_with("{{ target.name == 'dev' }}", "id")
    assert not any("whether it produces" in w for w in warnings)

    with pytest.raises(DeclarationError, match="does not produce a column 'missing'"):
        _run_with("{{ target.name == 'dev' }}", "missing")
