"""``finding_id``: the same finding on the next run, never two at once (#2046)."""

from __future__ import annotations

import json

import pytest

from exmergo_dex_core import DexEngine
from exmergo_dex_core.cache import Relationship, RelationshipKind
from exmergo_dex_core.maintain.drift import (
    DriftFinding,
    DriftReport,
    GrainPlan,
    grain_drift,
    rank_findings,
)
from exmergo_dex_core.maintain.drift_codes import DriftCode
from exmergo_dex_core.maintain.finding_identity import _DERIVED, identity_fields
from exmergo_dex_core.maintain.orchestration_drift import _definitions, _hand, _stale

#: Codes about the whole project: there is only ever one in a report.
PROJECT_WIDE = {DriftCode.PROJECT_DOES_NOT_COMPILE, DriftCode.SEMANTIC_VENDOR_CHANGED}


def _finding(code: str, *, axis: str = "schema", **fields) -> DriftFinding:
    return DriftFinding(axis=axis, code=code, **{"detail": "d", **fields})


def _ids(findings: list[DriftFinding]) -> list[str]:
    return [f.finding_id for f in rank_findings(findings)]


# --- the registry ---------------------------------------------------------------


def test_every_code_states_what_identifies_its_findings():
    known = {"identifier", "column", *_DERIVED}
    for code in DriftCode:
        assert bool(code.identity) != (code in PROJECT_WIDE), code
        for field in code.identity:
            assert field in known or field.startswith("data."), (code, field)


@pytest.mark.parametrize(
    "measured",
    ["before", "after", "count", "fraction", "rows", "type", "severity", "detail"],
)
def test_no_identity_reads_a_measurement(measured):
    for code in DriftCode:
        for field in code.identity:
            assert measured not in field.split(".")[-1].split("_"), (code, field)


def test_the_recipe_is_pinned():
    """These literals are a published promise: a host stores them. If this fails,
    the change loses every host's open findings (see the command contract)."""

    assert _finding(
        "column_dropped", identifier="db.main.orders", column="amount"
    ).finding_id == ("70160ff8ec7b401eb5de798533432cc5")
    assert _finding(
        "definition_changed",
        axis="semantic",
        data={"kind": "metric", "name": "revenue"},
    ).finding_id == ("2e02c7d9b788f02aacea70f5205b59e3")
    assert _finding(
        "join_orphans_increased",
        axis="grain",
        identifier="db.main.lines",
        column="order_id",
        data={
            "from_columns": ["order_id", "line_no"],
            "to_dataset": "db.main.orders",
            "to_columns": ["id", "line"],
        },
    ).finding_id == ("ab84b679df2df417847a557a3aebfbaf")


# --- two findings never share one -------------------------------------------------


def _join(*pairs: tuple[str, str], to: str = "p") -> dict:
    return {
        "from_columns": [a for a, _ in pairs],
        "to_columns": [b for _, b in pairs],
        "to_dataset": to,
    }


@pytest.mark.parametrize(
    ("code", "common", "one", "other"),
    [
        (
            "join_orphans_increased",
            {"identifier": "c", "column": "a"},
            _join(("a", "x"), ("b", "y")),
            _join(("a", "x"), ("c", "z")),
        ),
        # The same columns paired the other way round are another join.
        (
            "declared_join_orphans",
            {"identifier": "c", "column": "a"},
            _join(("a", "x"), ("b", "y")),
            _join(("a", "y"), ("b", "x")),
        ),
        (
            "possible_rename",
            {"identifier": "t", "column": "total"},
            {"renamed_from": "amount", "renamed_to": "total"},
            {"renamed_from": "gross", "renamed_to": "total"},
        ),
        (
            "definition_changed",
            {},
            {"kind": "metric", "name": "orders"},
            {"kind": "semantic_model", "name": "orders"},
        ),
        (
            "dangling_reference",
            {},
            {"metric": "margin", "missing_measure": "cost"},
            {"metric": "margin", "missing_metric": "cost"},
        ),
        (
            "declaration_changed",
            {"identifier": "orders", "column": "amount"},
            {"field": "unit"},
            {"field": "additivity"},
        ),
        # A dbt model and a native definition can have the same name.
        (
            "declaration_removed",
            {"identifier": "orders"},
            {"model": "orders"},
            {"model": "orders", "layer": "semantic"},
        ),
        (
            "join_cardinality_exceeded",
            {"identifier": "address", "column": "id"},
            {"columns": ["id"], "relationship": "billing", "model": "orders"},
            {"columns": ["id"], "relationship": "shipping", "model": "orders"},
        ),
        # `a, b` as one oddly named column, and as a key of two.
        (
            "key_lost_uniqueness",
            {"identifier": "t", "column": "a, b"},
            {},
            {"columns": ["a", "b"]},
        ),
        (
            "declared_column_missing",
            {"identifier": "t", "column": "amount"},
            {"semantic_model": "sales", "declared_member": "revenue"},
            {"semantic_model": "sales", "declared_member": "average"},
        ),
        (
            "declared_column_missing",
            {"identifier": "t", "column": "a"},
            {"element": "tables['t'].unique_keys[0]", "key_columns": ["a", "b"]},
            {"element": "tables['t'].unique_keys[1]", "key_columns": ["a", "c"]},
        ),
        (
            "population_contradicted",
            {"identifier": "m", "column": "status"},
            {"includes": ["paid"]},
            {"excludes": ["void"]},
        ),
        (
            "grain_broken",
            {"identifier": "m", "column": "id"},
            {"columns": ["id"], "source": "unique_test"},
            {"columns": ["id"], "source": "primary_entity"},
        ),
        (
            "join_orphans",
            {"identifier": "m", "column": "id"},
            {"to_relation": "p", "from_columns": ["id"], "to_columns": ["id"]},
            {
                "to_relation": "p",
                "from_columns": ["id"],
                "to_columns": ["id"],
                "effective_input": {"to": {"filters": ["active"]}},
            },
        ),
        (
            "node_failed",
            {"identifier": "not_null_id"},
            {"unique_id": "test.a.not_null_id"},
            {"unique_id": "test.b.not_null_id"},
        ),
        (
            "orchestration_stale",
            {"identifier": "orders"},
            {"kind": "model"},
            {"kind": "source"},
        ),
        (
            "version_ref_misresolved",
            {"identifier": "mart"},
            {"base": "dim_a", "ref": "ref('dim_a')"},
            {"base": "dim_b", "ref": "ref('dim_b')"},
        ),
    ],
)
def test_findings_alike_in_axis_code_identifier_and_column_are_told_apart(
    code, common, one, other
):
    """The four fields a host would hash on its own are equal in every pair."""

    ids = _ids(
        [_finding(code, **common, data=one), _finding(code, **common, data=other)]
    )
    assert len(set(ids)) == 2
    assert not any("-" in i for i in ids), "the numbering is not what separates them"


# --- the same finding keeps it ------------------------------------------------------


@pytest.mark.parametrize(
    ("code", "common", "before", "after"),
    [
        (
            "column_retyped",
            {"identifier": "t", "column": "a"},
            {"type_before": "INTEGER", "type_after": "VARCHAR"},
            {"type_before": "INTEGER", "type_after": "DATE"},
        ),
        # The best candidate moved; the dropped column did not.
        (
            "possible_rename",
            {"identifier": "t"},
            {"renamed_from": "amount", "renamed_to": "total"},
            {"renamed_from": "amount", "renamed_to": "amount_usd"},
        ),
        (
            "declared_grain_not_unique",
            {"identifier": "t"},
            {"columns": ["a", "b"], "distinct_count": 4},
            {"columns": ["b", "a"], "distinct_count": 3},
        ),
        (
            "declared_join_orphans",
            {"identifier": "c"},
            {**_join(("a", "x"), ("b", "y")), "orphan_fraction": 0.3},
            {**_join(("b", "y"), ("a", "x")), "orphan_fraction": 0.9},
        ),
        # Another key declared above this one moves its position only.
        (
            "declared_column_missing",
            {"identifier": "t", "column": "a"},
            {"element": "tables['t'].unique_keys[0]", "key_columns": ["a", "b"]},
            {"element": "tables['t'].unique_keys[1]", "key_columns": ["b", "a"]},
        ),
        (
            "column_undeclared",
            {"identifier": "m"},
            {"columns": ["a"]},
            {"columns": ["a", "b"]},
        ),
    ],
)
def test_a_divergence_that_moves_again_is_the_same_finding(code, common, before, after):
    first = _finding(code, **common, data=before, severity="low", detail="then")
    second = _finding(code, **common, data=after, severity="high", detail="now")
    assert first.finding_id == second.finding_id


def test_a_copy_and_a_stored_report_keep_the_identity():
    finding = _finding("definition_added", data={"kind": "metric", "name": "revenue"})
    reduced = finding.model_copy(update={"data": {}, "detail": "withheld"})
    assert reduced.finding_id == finding.finding_id

    stored = {"axes": {"schema": {"run_at": "t", "findings": [reduced.model_dump()]}}}
    held = DriftReport.model_validate_json(json.dumps(stored))
    assert held.axes["schema"].findings[0].finding_id == finding.finding_id


def test_a_report_written_before_identities_is_read_with_them():
    old = _finding("column_added", identifier="t", column="a").model_dump()
    expected = old.pop("finding_id")
    report = DriftReport.model_validate(
        {"axes": {"schema": {"run_at": "t", "findings": [old]}}}
    )
    assert report.axes["schema"].findings[0].finding_id == expected


# --- what a report does with a clash ------------------------------------------------


def test_an_unknown_code_is_never_left_sharing_an_identity():
    """A third-party provider's codes are not in the registry, so what tells its
    findings apart is not known: they are numbered, and never merged."""

    def external(detail: str, severity: str = "low") -> DriftFinding:
        return _finding("external", identifier="t", detail=detail, severity=severity)

    assert identity_fields("external") == ("identifier", "column")
    first, second = external("one"), external("two", "high")
    ranked = rank_findings([first, second])
    # Numbered as detected, so a severity that moves does not swap them.
    by_detail = {f.detail: f.finding_id for f in ranked}
    assert by_detail == {"one": first.finding_id, "two": f"{first.finding_id}-2"}
    # A report ranked again, as the merged list is, is not numbered again.
    assert rank_findings(ranked) == ranked


def test_a_provider_can_name_its_own_findings():
    ids = _ids([_finding("external", finding_id=i, detail=i) for i in ("x", "y")])
    assert sorted(ids) == ["x", "y"]


def test_a_finding_repeated_word_for_word_is_reported_once():
    """A ratio of one missing metric to itself reads it twice."""

    data = {"metric": "share", "missing_metric": "gone"}
    twice = [_finding("dangling_reference", axis="semantic", data=data)] * 2
    assert len(rank_findings(twice)) == 1


# --- each axis, through the command ---------------------------------------------------


def _check(repo, *argv: str) -> dict[str, dict]:
    """One run's findings by id, after the checks every report has to pass."""

    rc, payload = repo.dex("maintain", *(argv or ("check",)))
    assert rc == 0, payload
    findings = payload["data"]["findings"]
    ids = [f["finding_id"] for f in findings]
    assert all(ids) and len(set(ids)) == len(ids)
    if "axes" in payload["data"]:
        split = [
            f["finding_id"]
            for axis in payload["data"]["axes"].values()
            for f in axis["findings"]
        ]
        assert sorted(split) == sorted(ids)
    return dict(zip(ids, findings, strict=True))


def test_schema_and_a_repair(maintain_repo):
    maintain_repo.snapshot()
    maintain_repo.sql(
        "ALTER TABLE customers DROP COLUMN name",
        "ALTER TABLE customers DROP COLUMN email",
        "ALTER TABLE customers ADD COLUMN full_name VARCHAR",
        "ALTER TABLE orders ALTER amount TYPE VARCHAR",
    )
    first = _check(maintain_repo)
    renames = [f for f in first.values() if f["code"] == "possible_rename"]
    assert [f["column"] for f in renames] == ["full_name", "full_name"]
    assert _check(maintain_repo).keys() == first.keys()
    assert _check(maintain_repo, "schema").keys() <= first.keys()

    # Retyped again: the same finding, with its new state in `data`.
    maintain_repo.sql("ALTER TABLE orders ALTER amount TYPE DECIMAL(9, 1)")
    again = _check(maintain_repo)
    assert again.keys() == first.keys()
    (retyped,) = [i for i, f in first.items() if f["code"] == "column_retyped"]
    assert again[retyped]["data"] != first[retyped]["data"]

    # Repaired: only its own identity goes.
    maintain_repo.sql("ALTER TABLE orders ALTER amount TYPE DOUBLE")
    assert first.keys() - _check(maintain_repo).keys() == {retyped}


def test_volume_and_grain_as_they_grow(maintain_repo):
    maintain_repo.snapshot()
    maintain_repo.sql(
        "INSERT INTO orders SELECT * FROM orders WHERE order_id <= 30",
        "UPDATE orders SET customer_id = 9999 WHERE order_id <= 20",
        "UPDATE customers SET name = NULL",
    )
    first = _check(maintain_repo)
    assert {f["axis"] for f in first.values()} >= {"volume", "grain"}
    maintain_repo.sql(
        "INSERT INTO orders SELECT * FROM orders WHERE order_id <= 60",
        "UPDATE orders SET customer_id = 9999 WHERE order_id <= 90",
    )
    grown = _check(maintain_repo)
    assert first.keys() <= grown.keys()
    assert any(first[i]["detail"] != grown[i]["detail"] for i in first)


def test_semantic_findings_that_name_no_object(maintain_repo):
    maintain_repo.snapshot()
    path = "models/marts/orders_semantic.yml"
    text = (maintain_repo.root / path).read_text(encoding="utf-8")
    text = text.replace("label: Revenue", "label: Net").replace(
        "label: Order volume", "label: Orders"
    )
    maintain_repo.edit(path, text)
    maintain_repo.sql("UPDATE orders SET status = 'x' || order_id")
    maintain_repo.sql("UPDATE stg_orders SET status = 'x' || order_id")
    first = _check(maintain_repo, "semantic")
    changed = [f for f in first.values() if f["code"] == "definition_changed"]
    assert len(changed) == 2 and {f["identifier"] for f in changed} == {None}
    assert "dimension_cardinality_changed" in {f["code"] for f in first.values()}
    # Edited a second time: the same two divergences from the baseline.
    maintain_repo.edit(path, text.replace("label: Net", "label: Net revenue"))
    assert _check(maintain_repo, "semantic").keys() == first.keys()


def test_orchestration_findings():
    def row(kind: str, reason: str, **extra) -> dict:
        return {"kind": kind, "name": "orders", "reason": reason, **extra}

    path = "orch/dex_schedule.yml"
    first = [
        _stale(row("model", "changed", line=4, fields=["cron"]), path),
        _stale(row("source", "changed", line=9, fields=["probe"]), path),
        _hand(row("model", "edited", line=4), path),
        *_definitions({"a.yaml": "1", "b.yaml": "1"}, {"a.yaml": "2"}),
    ]
    ids = _ids(first)
    assert len(set(ids)) == len(first) == 5
    # Lower in the file, and stale for another reason.
    later = _stale(row("model", "not_derived", line=40), path)
    assert later.finding_id == first[0].finding_id


def test_verify_findings(maintain_repo, monkeypatch):
    from exmergo_dex_core.maintain import verify

    parsed = {"available": True, "reason": None, "success": True, "messages": []}
    monkeypatch.setattr(verify, "shadow_parse", lambda *a, **k: parsed)
    # Two packages can each hold a test of one name: only `unique_id` differs.
    failed = [f"test.{package}.not_null_id" for package in ("shop", "vendor")]
    model = {
        "name": "stg_orders",
        "resource_type": "model",
        "relation_name": '"warehouse"."main"."stg_orders"',
    }
    target = maintain_repo.root / "target"
    target.mkdir()
    (target / "manifest.json").write_text(
        json.dumps(
            {
                "nodes": {
                    "model.shop.stg_orders": model,
                    **{
                        uid: {"name": "not_null_id", "resource_type": "test"}
                        for uid in failed
                    },
                }
            }
        ),
        encoding="utf-8",
    )
    (target / "run_results.json").write_text(
        json.dumps(
            {"results": [{"unique_id": uid, "status": "fail"} for uid in failed]}
        ),
        encoding="utf-8",
    )
    maintain_repo.sql("INSERT INTO stg_orders SELECT * FROM stg_orders LIMIT 9")
    first = _check(maintain_repo, "verify")
    codes = [f["code"] for f in first.values()]
    assert "grain_broken" in codes and codes.count("node_failed") == 2
    maintain_repo.sql("INSERT INTO stg_orders SELECT * FROM stg_orders LIMIT 50")
    assert _check(maintain_repo, "verify").keys() == first.keys()


def test_the_library_returns_the_identities_the_cli_does(maintain_repo):
    maintain_repo.snapshot()
    maintain_repo.sql("ALTER TABLE customers DROP COLUMN name")
    engine = DexEngine.from_repo(maintain_repo.root)
    result = engine.check()
    assert {f.finding_id for f in result.findings} == _check(maintain_repo).keys()
    assert [f["finding_id"] for f in result.data()["findings"]] == [
        f.finding_id for f in result.findings
    ]


def test_two_composite_joins_that_share_a_first_column(maintain_repo):
    """Measured, not constructed: the finding carries every column of its join."""

    maintain_repo.sql(
        "CREATE TABLE parent AS SELECT i AS a, i AS b, i AS c FROM range(5) t(i)",
        "CREATE TABLE child AS SELECT i AS a, i AS b, i AS c FROM range(10) t(i)",
    )

    def edge(second: str) -> Relationship:
        return Relationship(
            from_dataset="warehouse.main.child",
            from_columns=["a", second],
            to_dataset="warehouse.main.parent",
            to_columns=["a", second],
            kind=RelationshipKind.DECLARED,
            confidence=1.0,
            verified=True,
            orphan_fraction=0.1,
        )

    pairs = [(edge(c), edge(c)) for c in ("b", "c")]
    plan = GrainPlan([], pairs, [], [], [])
    adapter = DexEngine.from_repo(maintain_repo.root)._adapter("test")
    found = grain_drift(adapter, plan)
    assert {(f.code, f.column) for f in found} == {("join_orphans_increased", "a")}
    assert len(set(_ids(found))) == 2
    assert found[0].data["from_columns"] == ["a", "b"]
