"""A changed ``references`` moves Dex's own ``relationships`` test with it (#1490).

The test a ``references`` renders carries the claim of that fact (#1448). When
the declaration names another parent, a listed test carrying the old fact's
claim is Dex's stale render: its ``to:``, ``field:`` and claim are rewritten in
the same ``schema_yml`` edit. A test with no claim, or the claim of another
fact, is someone's, and stays as written with a warning that the column's test
and its declaration disagree.
"""

from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path

import pytest
import yaml

from exmergo_dex_core.cli import main
from exmergo_dex_core.transform.claims import claim_id, claim_of
from exmergo_dex_core.transform.declarations import parse_declarations, render


def _render(content: str | None, references: str, notes: list[str] | None = None):
    [declaration] = parse_declarations(
        [
            {
                "model": "fct_orders",
                "columns": {
                    "customer_id": {"role": "foreign_key", "references": references}
                },
            }
        ]
    )
    return render(content, declaration, notes=notes)


def _tests(content: str, column: str = "customer_id") -> list:
    [entry] = yaml.safe_load(content)["models"]
    found = next(c for c in entry["columns"] if c["name"] == column)
    return found.get("data_tests") or found["tests"]


def _claim(references: str, model: str = "fct_orders") -> str:
    return claim_id(model, "references", ["customer_id"], {"references": references})


def _relationships(content: str) -> list[dict]:
    return [t["relationships"] for t in _tests(content) if "relationships" in t]


def test_a_changed_reference_rewrites_the_test_dex_rendered_for_the_old_one():
    first = _render(None, "dim_customers.customer_id")
    notes: list[str] = []

    second = _render(first, "dim_accounts.account_id", notes)

    [test] = _relationships(second)
    assert test["arguments"] == {"to": "ref('dim_accounts')", "field": "account_id"}
    assert claim_of({"relationships": test}) == _claim("dim_accounts.account_id")
    assert notes == []
    # Only the three scalars moved: every other line is as it was.
    changed = [
        (a, b)
        for a, b in zip(first.splitlines(), second.splitlines(), strict=True)
        if a != b
    ]
    assert [b.strip() for _a, b in changed] == [
        "references: dim_accounts.account_id",
        "to: ref('dim_accounts')",
        "field: account_id",
        f"claim: {_claim('dim_accounts.account_id')}",
    ]


def test_declaring_the_same_reference_again_changes_no_byte():
    first = _render(None, "dim_customers.customer_id")
    notes: list[str] = []

    assert _render(first, "dim_customers.customer_id", notes) == first
    assert notes == []


def test_a_respelled_reference_is_the_same_fact():
    first = _render(None, "dim_customers.customer_id")

    again = _render(first, "DIM_Customers.Customer_ID")

    # The claim folds case, so the listed test already checks this fact.
    assert _relationships(again) == _relationships(first)


def test_the_test_keeps_what_a_person_added_to_it():
    first = _render(None, "dim_customers.customer_id")
    edited = first.replace(
        "              config:\n",
        "              name: orders_have_a_customer\n"
        "              config:\n"
        "                severity: warn\n",
    )
    assert edited != first

    out = _render(edited, "dim_accounts.account_id")

    [test] = _relationships(out)
    assert test["name"] == "orders_have_a_customer"
    assert test["config"]["severity"] == "warn"
    assert test["config"]["meta"]["disable_test_samples"] is True
    assert test["arguments"] == {"to": "ref('dim_accounts')", "field": "account_id"}


def test_a_flow_style_render_is_rewritten_and_reads_back():
    content = (
        "version: 2\n"
        "models:\n"
        "  - name: fct_orders\n"
        "    columns:\n"
        "      - name: customer_id\n"
        "        config: {meta: {dex: {references: dim_customers.customer_id}}}\n"
        "        data_tests: [{relationships: {arguments: {to: ref('dim_customers'), "
        "field: customer_id}, config: {meta: {dex: {claim: "
        + _claim("dim_customers.customer_id")
        + "}}}}}]  # kept\n"
    )

    # A version's ref() carries a comma, which a flow list cannot hold bare.
    out = _render(content, "dim_teams.v2.team_id")

    [test] = _relationships(out)
    assert test["arguments"] == {"to": "ref('dim_teams', v=2)", "field": "team_id"}
    assert claim_of({"relationships": test}) == _claim("dim_teams.v2.team_id")
    assert out.rstrip().endswith("# kept")


def test_the_old_fact_is_read_from_the_test_when_the_yaml_no_longer_states_it():
    # The column's meta was edited by hand to the new parent; the test's own
    # arguments still name the fact its claim was derived from.
    first = _render(None, "dim_customers.customer_id")
    hand = first.replace(
        "references: dim_customers.customer_id", "references: dim_accounts.account_id"
    )

    out = _render(hand, "dim_accounts.account_id")

    [test] = _relationships(out)
    assert test["arguments"]["to"] == "ref('dim_accounts')"


HAND_WRITTEN = (
    "version: 2\n"
    "models:\n"
    "  - name: fct_orders\n"
    "    columns:\n"
    "      - name: customer_id\n"
    "        data_tests:\n"
    "          - relationships:\n"
    "              arguments:\n"
    "                to: ref('dim_customers')\n"
    "                field: customer_id\n"
)


def test_a_hand_written_test_is_left_as_written_and_named():
    notes: list[str] = []

    out = _render(HAND_WRITTEN, "dim_accounts.account_id", notes)

    assert _relationships(out) == _relationships(HAND_WRITTEN)
    [note] = notes
    assert "'fct_orders.customer_id' declares references dim_accounts.account_id" in (
        note
    )
    assert "checks dim_customers.customer_id" in note


def test_a_test_claiming_another_fact_is_left_as_written_and_named():
    content = HAND_WRITTEN + (
        "              config:\n                meta:\n                  dex:\n"
        "                    claim: set-by-hand\n"
    )
    notes: list[str] = []

    out = _render(content, "dim_accounts.account_id", notes)

    assert _relationships(out) == _relationships(content)
    assert len(notes) == 1


def test_a_hand_written_test_that_agrees_raises_no_warning():
    notes: list[str] = []

    out = _render(HAND_WRITTEN, "dim_customers.customer_id", notes)

    assert _relationships(out) == _relationships(HAND_WRITTEN)
    assert notes == []


def test_a_second_test_on_the_declared_parent_settles_the_disagreement():
    content = HAND_WRITTEN + (
        "          - relationships:\n"
        "              arguments:\n"
        '                to: ref("dim_accounts")\n'
        "                field: account_id\n"
    )
    notes: list[str] = []

    _render(content, "dim_accounts.account_id", notes)

    assert notes == []


def test_a_stale_render_beside_a_test_on_the_new_parent_is_left_and_named():
    # Pointing the stale render at the new parent too would give dbt two tests
    # of one name, since it names a test after its arguments.
    first = _render(None, "dim_customers.customer_id")
    both = first + (
        "          - relationships:\n"
        "              arguments:\n"
        "                to: ref('dim_accounts')\n"
        "                field: account_id\n"
    )
    notes: list[str] = []

    out = _render(both, "dim_accounts.account_id", notes)

    assert _relationships(out) == _relationships(both)
    [note] = notes
    assert "dim_customers.customer_id beside one that checks" in note


def test_a_render_whose_arguments_were_already_moved_by_hand_gets_the_new_claim():
    # Someone pointed the test at the new parent and kept the old claim: the
    # test itself is no second test, so it takes the claim, with no note.
    first = _render(None, "dim_customers.customer_id")
    moved = first.replace("ref('dim_customers')", "ref('dim_accounts')").replace(
        "field: customer_id", "field: account_id"
    )
    notes: list[str] = []

    out = _render(moved, "dim_accounts.account_id", notes)

    [test] = _relationships(out)
    assert test["arguments"] == {"to": "ref('dim_accounts')", "field": "account_id"}
    assert claim_of({"relationships": test}) == _claim("dim_accounts.account_id")
    assert notes == []


def test_a_second_stale_render_is_named_rather_than_moved_too():
    first = _render(None, "dim_customers.customer_id")
    second = (
        "          - relationships:\n"
        "              arguments:\n"
        "                to: ref('dim_people')\n"
        "                field: person_id\n"
        "              config:\n"
        "                meta:\n"
        "                  dex:\n"
        f"                    claim: {_claim('dim_people.person_id')}\n"
    )
    notes: list[str] = []

    out = _render(first + second, "dim_accounts.account_id", notes)

    tests = _relationships(out)
    assert [t["arguments"]["to"] for t in tests] == [
        "ref('dim_accounts')",
        "ref('dim_people')",
    ]
    [note] = notes
    assert "references dim_people.person_id beside one that checks" in note


def test_a_package_qualified_test_does_not_pass_for_the_projects_parent():
    content = HAND_WRITTEN.replace(
        "ref('dim_customers')", "ref('other_pkg', 'dim_accounts')"
    ).replace("field: customer_id", "field: account_id")
    notes: list[str] = []

    _render(content, "dim_accounts.account_id", notes)

    [note] = notes
    assert "checks other_pkg.dim_accounts.account_id" in note


def test_a_render_whose_arguments_were_extended_is_left_and_named():
    first = _render(None, "dim_customers.customer_id")
    extended = first.replace(
        "                field: customer_id\n",
        "                field: customer_id\n                extra: 1\n",
    )
    notes: list[str] = []

    out = _render(extended, "dim_accounts.account_id", notes)

    assert _relationships(out) == _relationships(extended)
    assert len(notes) == 1


def test_a_test_whose_yaml_is_aliased_is_left_and_named():
    # Another column lists the same test through an alias: rewritten in
    # place, it would move that column's test too.
    first = _render(None, "dim_customers.customer_id")
    aliased = first.replace(
        "          - relationships:\n", "          - &r\n            relationships:\n"
    )
    aliased += "      - name: other_id\n        data_tests: [*r]\n"
    assert _relationships(aliased) == _relationships(first)
    notes: list[str] = []

    out = _render(aliased, "dim_accounts.account_id", notes)

    assert _relationships(out) == _relationships(aliased)
    assert len(notes) == 1


VERSIONED = (
    "version: 2\n"
    "models:\n"
    "  - name: fct_orders\n"
    "    latest_version: 1\n"
    "    columns:\n"
    "      - name: customer_id\n"
    "        config:\n"
    "          meta:\n"
    "            dex:\n"
    "              references: dim_customers.customer_id\n"
    "        data_tests:\n"
    "          - relationships:\n"
    "              arguments:\n"
    "                to: ref('dim_customers')\n"
    "                field: customer_id\n"
    "              config:\n"
    "                meta:\n"
    "                  dex:\n"
    f"                    claim: {_claim('dim_customers.customer_id')}\n"
    "    versions:\n"
    "      - v: 1\n"
    "      - v: 2\n"
)


def test_a_version_forking_the_shared_render_moves_its_own_copy_only():
    [declaration] = parse_declarations(
        [
            {
                "model": "fct_orders.v2",
                "columns": {"customer_id": {"references": "dim_accounts.account_id"}},
            }
        ]
    )
    notes: list[str] = []

    out = render(VERSIONED, declaration, notes=notes)

    [entry] = yaml.safe_load(out)["models"]
    shared = entry["columns"][0]["data_tests"][0]["relationships"]
    assert shared["arguments"]["to"] == "ref('dim_customers')"
    v2 = next(v for v in entry["versions"] if v["v"] == 2)
    [own] = [c for c in v2["columns"] if c.get("name") == "customer_id"]
    [test] = own["data_tests"]
    assert test["relationships"]["arguments"] == {
        "to": "ref('dim_accounts')",
        "field": "account_id",
    }
    assert claim_of(test) == _claim("dim_accounts.account_id", "fct_orders.v2")
    assert not any("disagree" in n or "declares references" in n for n in notes)


# --- end to end ---------------------------------------------------------------


def _dex(argv: list[str], capsys) -> dict:
    main(argv)
    return json.loads(capsys.readouterr().out)


def _project(dbt_project_dir: Path) -> None:
    staging = dbt_project_dir / "models" / "staging"
    (staging / "stg_customers.sql").write_text(
        "select 1 as id union all select 2 as id\n", encoding="utf-8"
    )
    (staging / "stg_accounts.sql").write_text(
        "select 1 as account_id\n", encoding="utf-8"
    )
    (staging / "stg_orders.sql").write_text(
        "select 10 as order_id, 2 as customer_id\n", encoding="utf-8"
    )


def _declare(tmp_path: Path, references: str, capsys) -> dict:
    payload = tmp_path / "payload.json"
    payload.write_text(
        json.dumps(
            {
                "declarations": [
                    {
                        "model": "stg_orders",
                        "columns": {"customer_id": {"references": references}},
                    }
                ]
            }
        ),
        encoding="utf-8",
    )
    planned = _dex(
        [
            "--repo-root",
            str(tmp_path),
            "transform",
            "plan",
            "declare stg_orders",
            "--edits-file",
            str(payload),
        ],
        capsys,
    )
    assert planned["status"] == "ok", planned
    if planned["data"]["plan_id"] is None:
        return planned
    applied = _dex(
        [
            "--repo-root",
            str(tmp_path),
            "transform",
            "apply",
            planned["data"]["plan_id"],
        ],
        capsys,
    )
    assert applied["status"] == "ok", applied["errors"]
    return planned


def test_the_build_tests_the_new_parent(dbt_project_dir: Path, tmp_path: Path, capsys):
    dbt = Path(sys.executable).parent / "dbt"
    if not dbt.is_file():
        pytest.skip("needs dbt beside the interpreter")
    _project(dbt_project_dir)
    _declare(tmp_path, "stg_customers.id", capsys)

    second = _declare(tmp_path, "stg_accounts.account_id", capsys)

    [diff] = second["diffs"]
    changed = [
        line
        for line in diff["unified"].splitlines()
        if line[:1] in "+-" and line[:3] not in ("+++", "---")
    ]
    assert any("to: ref('stg_accounts')" in line for line in changed)
    assert any("claim: " in line for line in changed if line.startswith("+"))
    assert not any("declares references" in w for w in second["warnings"])

    third = _declare(tmp_path, "stg_accounts.account_id", capsys)
    assert third["data"]["plan_id"] is None and not third["diffs"]

    args = [
        "--project-dir",
        str(dbt_project_dir),
        "--profiles-dir",
        str(dbt_project_dir),
    ]
    subprocess.run(  # noqa: S603 - the venv's own dbt, on a fixture project
        [str(dbt), "build", "--target", "dev", *args],
        cwd=dbt_project_dir,
        capture_output=True,
        check=False,
    )
    results = json.loads(
        (dbt_project_dir / "target" / "run_results.json").read_text(encoding="utf-8")
    )
    manifest = json.loads(
        (dbt_project_dir / "target" / "manifest.json").read_text(encoding="utf-8")
    )
    [uid] = [
        uid
        for uid, node in manifest["nodes"].items()
        if node["resource_type"] == "test"
        and node.get("test_metadata", {}).get("name") == "relationships"
    ]
    assert (
        "model.dex_test.stg_accounts" in manifest["nodes"][uid]["depends_on"]["nodes"]
    )
    assert (
        "model.dex_test.stg_customers"
        not in (manifest["nodes"][uid]["depends_on"]["nodes"])
    )
    # Customer 2 exists in stg_customers and not in stg_accounts: the test that
    # now runs is the one against the declared parent, and it finds the orphan.
    [result] = [r for r in results["results"] if r["unique_id"] == uid]
    assert result["status"] == "fail"


def test_a_hand_written_test_survives_a_plan_with_a_warning(
    dbt_project_dir: Path, tmp_path: Path, capsys
):
    _project(dbt_project_dir)
    schema = dbt_project_dir / "models" / "staging" / "schema.yml"
    schema.write_text(
        schema.read_text(encoding="utf-8") + "  - name: stg_orders\n"
        "    columns:\n"
        "      - name: customer_id\n"
        "        data_tests:\n"
        "          - relationships:\n"
        "              arguments:\n"
        "                to: ref('stg_customers')\n"
        "                field: id\n",
        encoding="utf-8",
    )

    planned = _declare(tmp_path, "stg_accounts.account_id", capsys)

    [diff] = planned["diffs"]
    assert "ref('stg_accounts')" not in diff["unified"]
    assert any(
        "'stg_orders.customer_id' declares references stg_accounts.account_id" in w
        for w in planned["warnings"]
    )
