"""maintain snapshot for selected findings or relations (#2049): what they name
advances, everything else is carried forward, and the result says which is which."""

from __future__ import annotations

import json

import pytest

from exmergo_dex_core import DexEngine
from exmergo_dex_core.cache import ColumnProfile, Dataset, DexCache, Relationship
from exmergo_dex_core.errors import RequestError
from exmergo_dex_core.maintain import advance
from exmergo_dex_core.maintain.drift import DriftFinding
from exmergo_dex_core.maintain.snapshot import (
    MetricDef,
    SemanticLayer,
    SemanticModelDef,
    WarehouseBaseline,
)

_ADD_ORDERS = "ALTER TABLE orders ADD COLUMN discount DOUBLE DEFAULT 1"
_ADD_CUSTOMERS = "ALTER TABLE customers ADD COLUMN segment VARCHAR DEFAULT 'a'"
_DUPLICATE_ORDER = (
    "INSERT INTO orders SELECT * FROM orders WHERE order_id = 1",
    "UPDATE orders SET amount = 7 WHERE order_id = 2",
)
_STG = "models/staging/stg_orders.sql"
_SEMANTIC = "models/marts/orders_semantic.yml"


@pytest.fixture
def repo(maintain_repo):
    maintain_repo.snapshot()
    return maintain_repo


def _check(repo) -> dict[tuple[str, str, str], str]:
    """``(code, name, column) -> finding_id`` of a check, a definition's name
    standing in for the relation it does not have."""

    rc, payload = repo.dex("maintain", "check")
    assert rc == 0, payload
    return {
        (
            f["code"],
            (f["identifier"] or f["data"].get("name") or "").rsplit(".", 1)[-1],
            f["column"] or "",
        ): f["finding_id"]
        for f in payload["data"]["findings"]
    }


def _advance(repo, *argv: str) -> dict:
    rc, payload = repo.dex("maintain", "snapshot", *argv)
    assert rc == 0 and payload["status"] == "ok", payload
    return payload


def _refused(repo, *argv: str) -> str:
    """The refusal's text, once nothing on disk is shown to have moved."""

    files = [repo.root / ".dex" / n for n in ("snapshot.json", "drift.json")]
    before = [f.read_bytes() if f.exists() else None for f in files]
    rc, payload = repo.dex("maintain", "snapshot", *argv)
    assert rc != 0 and payload["status"] == "error", payload
    assert [f.read_bytes() if f.exists() else None for f in files] == before
    return payload["errors"][0]


def _baseline(repo) -> dict:
    return json.loads((repo.root / ".dex" / "snapshot.json").read_text())


def _entry(repo, table: str) -> dict:
    [entry] = [
        d
        for d in _baseline(repo)["warehouse"]["datasets"]
        if d["identifier"].endswith(f".{table}")
    ]
    return entry


# --- acceptance ------------------------------------------------------------------


@pytest.mark.parametrize("by", ["finding", "relation"])
def test_advancing_one_table_keeps_the_others_drift(repo, by):
    repo.sql(_ADD_ORDERS, _ADD_CUSTOMERS)
    ids = _check(repo)
    orders = ids["column_added", "orders", "discount"]
    customers = _entry(repo, "customers")
    earlier = _baseline(repo)

    chosen = ("--finding", orders) if by == "finding" else ("--relation", "main.orders")
    data = _advance(repo, *chosen)["data"]["advance"]

    assert [(p["kind"], p["name"], p["state"]) for p in data["advanced"]] == [
        ("relation", _entry(repo, "orders")["identifier"], "pinned")
    ]
    carried = data["carried_forward"]
    assert carried["relation_count"] == 2 and carried["elided"] == 0
    assert [
        (r["relation"].rsplit(".", 1)[-1], r["open_findings"])
        for r in carried["relations"]
    ] == [("customers", 1), ("stg_orders", 0)]
    assert {r["pinned_at"] for r in carried["relations"]} == {earlier["created_at"]}
    assert data["accepted_findings"] == [orders]
    assert data["still_reported"] == []
    assert _entry(repo, "customers") == customers

    after = _check(repo)
    assert ids.items() - after.items() == {
        (("column_added", "orders", "discount"), orders)
    }
    assert not after.items() - ids.items()


def test_the_drift_report_keeps_what_was_not_accepted(repo):
    repo.sql(_ADD_ORDERS, _ADD_CUSTOMERS)
    ids = _check(repo)
    data = _advance(repo, "--relation", "orders")["data"]["advance"]

    report = json.loads((repo.root / ".dex" / "drift.json").read_text())
    left = {f["finding_id"] for a in report["axes"].values() for f in a["findings"]}
    assert left == set(ids.values()) - {ids["column_added", "orders", "discount"]}
    assert data["findings_kept"] == len(left)
    # Measured against the new baseline as far as any reader can tell, so the
    # findings left are still reconcilable without another check.
    assert report["snapshot_created_at"] == _baseline(repo)["created_at"]
    rc, payload = repo.dex(
        "maintain",
        "reconcile",
        "--finding",
        ids["column_added", "customers", "segment"],
    )
    assert rc == 0
    assert not any("older snapshot" in w for w in payload["warnings"])


# --- a table advances whole ------------------------------------------------------


def test_a_finding_whose_table_holds_other_drift_is_refused_by_name(repo):
    repo.sql(_ADD_ORDERS, "ALTER TABLE orders DROP COLUMN amount")
    ids = _check(repo)
    said = _refused(repo, "--finding", ids["column_added", "orders", "discount"])

    dropped = ids["column_dropped", "orders", "amount"]
    rename = ids["possible_rename", "orders", "discount"]
    assert dropped in said and rename in said and "--relation" in said

    both = ",".join(
        [ids["column_added", "orders", "discount"], dropped, rename],
    )
    data = _advance(repo, "--finding", both)["data"]["advance"]
    assert set(data["accepted_findings"]) == set(both.split(","))


def test_drift_since_the_check_is_refused_and_says_to_check_again(repo):
    repo.sql(_ADD_ORDERS)
    ids = _check(repo)
    repo.sql("ALTER TABLE orders ADD COLUMN coupon VARCHAR")
    said = _refused(repo, "--finding", ids["column_added", "orders", "discount"])
    assert "coupon" in said and "re-run `maintain check`" in said


def test_a_relation_lists_everything_it_accepted(repo):
    repo.sql(_ADD_ORDERS, "DELETE FROM orders WHERE order_id > 50")
    ids = _check(repo)
    data = _advance(repo, "--relation", "orders")["data"]["advance"]
    assert set(data["accepted_findings"]) >= {
        ids["column_added", "orders", "discount"],
        ids["row_count_changed", "orders", ""],
    }


# --- the warehouse's parts -------------------------------------------------------


def test_a_new_and_a_dropped_table_advance(repo):
    repo.sql("CREATE TABLE refunds (id INTEGER)", "DROP TABLE customers")
    ids = _check(repo)
    added, gone = (
        ids["table_added", "refunds", ""],
        ids["table_dropped", "customers", ""],
    )

    payload = _advance(repo, "--finding", added, "--finding", gone)
    assert any("not in the warehouse read" in w for w in payload["warnings"])
    parts = payload["data"]["advance"]
    assert {(p["name"].rsplit(".", 1)[-1], p["state"]) for p in parts["advanced"]} == {
        ("refunds", "pinned"),
        ("customers", "removed"),
    }
    baseline = _baseline(repo)
    assert not any(
        "customers" in r["to_dataset"] for r in baseline["warehouse"]["relationships"]
    )
    after = set(_check(repo).values())
    assert not {added, gone} & after


def test_a_changed_row_count_clears_without_profiling_again(repo):
    repo.sql("DELETE FROM customers WHERE id > 10")
    ids = _check(repo)
    count = ids["row_count_changed", "customers", ""]
    keys = _entry(repo, "customers")["candidate_keys"]

    _advance(repo, "--finding", count)
    entry = _entry(repo, "customers")
    assert entry["row_count"] == 10
    assert entry["candidate_keys"] == keys != []
    assert count not in _check(repo).values()


def test_a_lost_key_clears_only_once_the_table_is_profiled_again(repo):
    repo.sql(*_DUPLICATE_ORDER)
    ids = _check(repo)
    lost = ids["key_lost_uniqueness", "orders", "order_id"]

    said = _refused(repo, "--finding", lost)
    assert "explore profile" in said and "--refresh" in said

    rc, _ = repo.dex("explore", "profile", "orders", "--refresh")
    assert rc == 0
    data = _advance(repo, "--finding", lost)["data"]["advance"]
    assert data["accepted_findings"] == [lost]
    assert lost not in _check(repo).values()


def test_a_key_lost_since_the_report_is_not_accepted_in_passing(repo):
    """The re-profiled table shows the loss, and no report holds it yet."""

    repo.sql(_ADD_ORDERS)
    ids = _check(repo)
    repo.sql("UPDATE orders SET order_id = 1 WHERE order_id = 2")
    repo.dex("explore", "profile", "orders", "--refresh")
    said = _refused(repo, "--finding", ids["column_added", "orders", "discount"])
    assert "key_lost_uniqueness" in said and "order_id" in said


def test_a_key_still_open_on_an_advanced_relation_is_said(repo):
    repo.sql(*_DUPLICATE_ORDER)
    ids = _check(repo)
    lost = ids["key_lost_uniqueness", "orders", "order_id"]
    payload = _advance(repo, "--relation", "orders")
    assert {
        "finding_id": lost,
        "code": "key_lost_uniqueness",
        "reason": "evidence_not_refreshed",
    } in payload["data"]["advance"]["still_reported"]
    assert any("explore profile" in w for w in payload["warnings"])
    assert lost in _check(repo).values()


def test_without_a_cache_the_earlier_profile_keeps_the_keys(repo):
    keys = _entry(repo, "customers")["candidate_keys"]
    (repo.root / ".dex" / "cache.json").unlink()
    repo.sql("DELETE FROM customers WHERE id > 10")
    _check(repo)
    _advance(repo, "--relation", "customers")
    assert _entry(repo, "customers")["candidate_keys"] == keys != []


def test_a_join_moves_with_the_table_it_starts_from(repo):
    def fraction() -> float:
        [join] = [
            r
            for r in _baseline(repo)["warehouse"]["relationships"]
            if r["from_dataset"].endswith(".orders")
            and r["to_dataset"].endswith(".customers")
        ]
        return join["orphan_fraction"]

    assert fraction() == 0
    repo.sql("DELETE FROM customers WHERE id > 20")
    ids = _check(repo)
    orphans = ids["join_orphans_increased", "orders", "customer_id"]
    repo.dex("explore", "map", "--verify", "--refresh")

    _advance(repo, "--relation", "customers")
    assert fraction() == 0
    assert orphans in _check(repo).values()

    data = _advance(repo, "--relation", "orders")["data"]["advance"]
    assert orphans in data["accepted_findings"]
    assert fraction() > 0
    assert orphans not in _check(repo).values()


def test_keys_stay_checked_when_the_advanced_table_was_not_profiled_again(repo):
    keys = _entry(repo, "orders")["candidate_keys"]
    repo.sql(_ADD_ORDERS)
    ids = _check(repo)
    payload = _advance(repo, "--finding", ids["column_added", "orders", "discount"])
    assert any("earlier baseline's" in w for w in payload["warnings"])
    assert sorted(_entry(repo, "orders")["candidate_keys"]) == sorted(keys) != []

    repo.sql("UPDATE orders SET order_id = 1 WHERE order_id = 2")
    assert ("key_lost_uniqueness", "orders", "order_id") in _check(repo)


def test_a_composite_key_lost_since_the_check_is_still_reported(repo):
    repo.sql(
        "CREATE TABLE lines AS SELECT (i // 3) AS order_key, (i % 3) AS line_number "
        "FROM range(0, 150) t(i)"
    )
    repo.dex("explore", "map", "--verify", "--refresh")
    repo.snapshot()
    pair = ["line_number", "order_key"]
    assert pair in [sorted(k) for k in _entry(repo, "lines")["candidate_keys"]]
    repo.sql("ALTER TABLE lines ADD COLUMN note INTEGER DEFAULT 1")
    ids = _check(repo)
    repo.sql("UPDATE lines SET line_number = 1 WHERE order_key = 0")
    repo.dex("explore", "profile", "lines", "--refresh")
    _advance(repo, "--finding", ids["column_added", "lines", "note"])

    after = _check(repo)
    [lost] = [
        i
        for (c, t, _), i in after.items()
        if (c, t) == ("key_lost_uniqueness", "lines")
    ]
    # Reported now, and the profile already shows it, so it can be accepted.
    assert _advance(repo, "--finding", lost)["data"]["advance"][
        "accepted_findings"
    ] == [lost]
    assert lost not in _check(repo).values()


def test_a_join_from_a_table_not_named_is_not_added():
    def join(start: str, end: str) -> Relationship:
        return Relationship(
            from_dataset=start,
            from_columns=["k"],
            to_dataset=end,
            to_columns=["k"],
            verified=True,
            orphan_fraction=0.5,
        )

    tables = [
        Dataset(identifier=i, columns=[ColumnProfile(name="k", data_type="INTEGER")])
        for i in ("a", "b")
    ]
    cache = DexCache(datasets=tables, relationships=[join("a", "b"), join("b", "a")])
    got = advance.advance_warehouse(
        WarehouseBaseline(datasets=tables), {"a"}, {"a": tables[0]}, cache
    )
    assert got.relationships == [join("a", "b")]


# --- the project's parts ---------------------------------------------------------


def test_a_model_and_its_declaration_advance_alone(repo):
    sql = (repo.root / _STG).read_text()
    repo.edit(_STG, sql.replace("        status,\n", ""))
    repo.edit("models/marts/fct.sql", "select 1 as id\n")
    ids = _check(repo)
    changed, added = (
        ids["model_changed", "stg_orders", ""],
        ids["model_added", "fct", ""],
    )

    data = _advance(repo, "--finding", changed)["data"]["advance"]
    assert data["advanced"][0]["kind"] == "model"
    assert data["accepted_findings"] == [changed]
    after = set(_check(repo).values())
    assert changed not in after and added in after


def test_a_removed_model_advances(repo):
    (repo.root / _STG).unlink()
    ids = _check(repo)
    removed = ids["model_removed", "stg_orders", ""]
    # The built table lost its model too: one baseline entry backs both findings.
    orphan = ids["orphan_relation", "stg_orders", ""]
    assert orphan in _refused(repo, "--finding", removed)
    data = _advance(repo, "--finding", f"{removed},{orphan}")["data"]["advance"]
    assert {(p["kind"], p["state"]) for p in data["advanced"]} == {
        ("model", "removed"),
        ("relation", "pinned"),
    }
    assert not {removed, orphan} & set(_check(repo).values())


def test_an_orphaned_table_takes_its_model_entry_with_it(repo):
    (repo.root / _STG).unlink()
    ids = _check(repo)
    data = _advance(repo, "--relation", "stg_orders")["data"]["advance"]
    assert {
        ids["orphan_relation", "stg_orders", ""],
        ids["model_removed", "stg_orders", ""],
    } <= set(data["accepted_findings"])


def test_one_metric_advances_and_another_stays(repo):
    text = (repo.root / _SEMANTIC).read_text()
    repo.edit(
        _SEMANTIC,
        text.replace("label: Revenue", "label: Sales").replace(
            "label: Order volume", "label: Orders"
        ),
    )
    ids = _check(repo)
    revenue = ids["definition_changed", "revenue", ""]
    volume = ids["definition_changed", "order_volume", ""]
    data = _advance(repo, "--finding", revenue)["data"]["advance"]
    assert [(p["kind"], p["name"]) for p in data["advanced"]] == [
        ("definition", "revenue")
    ]
    after = set(_check(repo).values())
    assert revenue not in after and volume in after


def test_a_project_finding_is_not_accepted_when_the_project_does_not_read(repo):
    repo.edit(_STG, (repo.root / _STG).read_text().replace("        status,\n", ""))
    changed = _check(repo)["model_changed", "stg_orders", ""]
    project = repo.root / "dbt_project.yml"
    project.rename(repo.root / "moved.yml")
    assert "could not be read" in _refused(repo, "--finding", changed)


def test_a_definition_is_not_accepted_across_a_change_of_vendor(repo):
    text = (repo.root / _SEMANTIC).read_text()
    repo.edit(_SEMANTIC, text.replace("label: Revenue", "label: Sales"))
    changed = _check(repo)["definition_changed", "revenue", ""]
    path = repo.root / ".dex" / "snapshot.json"
    baseline = _baseline(repo)
    baseline["semantic_layer"]["vendor"] = "cube"
    path.write_text(json.dumps(baseline))
    assert "--project-only" in _refused(repo, "--finding", changed)


def test_a_definition_does_not_advance_across_a_change_of_vendor():
    before = SemanticLayer(
        vendor="cube", metrics=[MetricDef(name="m", content_sha256="a")]
    )
    now = SemanticLayer(
        vendor="slayer", metrics=[MetricDef(name="m", content_sha256="b")]
    )
    assert advance.advance_definitions(before, now, {("metric", "m")}) == before
    finding = DriftFinding(
        axis="semantic",
        code="definition_changed",
        detail="",
        data={"kind": "metric", "name": "m"},
    )
    assert advance.still_reason(finding, layer_comparable=False) == "whole_layer"


def test_a_definition_keeps_its_place_in_the_layer():
    def layer(*names: tuple[str, str]) -> SemanticLayer:
        return SemanticLayer(
            semantic_models=[
                SemanticModelDef(name=n, content_sha256=h) for n, h in names
            ]
        )

    got = advance.advance_definitions(
        layer(("a", "1"), ("b", "1"), ("c", "1")),
        layer(("c", "2"), ("b", "2"), ("a", "2")),
        {("semantic_model", "b")},
    )
    assert got == layer(("a", "1"), ("b", "2"), ("c", "1"))


def test_a_defs_file_advances_alone_and_never_unread(repo):
    config = repo.root / ".dex" / "config.yml"
    config.write_text(
        config.read_text()
        + "orchestration:\n  vendor: dagster\n  path: orchestration\n"
    )
    for name in ("one", "two"):
        repo.edit(f"orchestration/{name}/defs.yaml", "type: a\n")
    repo.snapshot()
    for name in ("one", "two"):
        repo.edit(f"orchestration/{name}/defs.yaml", "type: b\n")
    _rc, payload = repo.dex("maintain", "check")
    ids = {
        f["identifier"]: f["finding_id"]
        for f in payload["data"]["findings"]
        if f["code"] == "orchestration_definition_changed"
    }
    one, two = (ids[f"orchestration/{n}/defs.yaml"] for n in ("one", "two"))
    data = _advance(repo, "--finding", one)["data"]["advance"]
    assert data["advanced"][0]["kind"] == "orchestration_definition"
    after = set(_check(repo).values())
    assert one not in after and two in after

    (repo.root / "orchestration/two/defs.yaml").unlink()
    (repo.root / "orchestration/two/defs.yaml").symlink_to("defs.yaml")
    assert "could not be read" in _refused(repo, "--finding", two)


# --- what no baseline change can clear -------------------------------------------


def test_a_finding_not_measured_against_the_baseline_is_refused_alone(repo):
    repo.sql("ALTER TABLE stg_orders DROP COLUMN amount")
    ids = _check(repo)
    dangling = ids["dangling_reference", "stg_orders", "amount"]
    assert "only a repair clears it" in _refused(repo, "--finding", dangling)

    dropped = ids["column_dropped", "stg_orders", "amount"]
    data = _advance(repo, "--finding", dangling, "--finding", dropped)["data"][
        "advance"
    ]
    assert data["accepted_findings"] == [dropped]
    assert [f["reason"] for f in data["still_reported"]] == [
        "not_measured_against_baseline"
    ]
    assert dangling in _check(repo).values()


# --- refusals --------------------------------------------------------------------


@pytest.mark.parametrize(
    ("argv", "named"),
    [
        (("--finding", "nope"), "'nope'"),
        (("--relation", "nope"), "'nope'"),
        (("--finding", ""), "names no finding"),
        (("--relation", " , "), "names no relation"),
        (("--relation", "orders", "--project-only"), "--project-only"),
    ],
)
def test_a_selection_that_cannot_be_read_is_refused(repo, argv, named):
    _check(repo)
    assert named in _refused(repo, *argv)


def test_a_finding_needs_a_report_on_this_baseline(repo):
    assert "run `maintain check`" in _refused(repo, "--finding", "x")
    repo.sql(_ADD_ORDERS)
    ids = _check(repo)
    repo.snapshot()
    said = _refused(repo, "--finding", ids["column_added", "orders", "discount"])
    assert "run `maintain check`" in said


def test_there_is_nothing_to_advance_without_a_baseline(maintain_repo):
    assert "no drift baseline yet" in _refused(maintain_repo, "--relation", "orders")


def test_a_baseline_from_another_connector_does_not_advance(repo):
    path = repo.root / ".dex" / "snapshot.json"
    path.write_text(json.dumps({**_baseline(repo), "connector": "postgres"}))
    assert "'postgres'" in _refused(repo, "--relation", "orders")


# --- how old each part is --------------------------------------------------------


def test_each_relation_keeps_its_own_time(repo):
    first = _baseline(repo)
    repo.sql(_ADD_ORDERS, _ADD_CUSTOMERS)
    _advance(repo, "--relation", "orders")
    second = _baseline(repo)
    data = _advance(repo, "--relation", "customers")["data"]["advance"]
    third = _baseline(repo)

    assert third["warehouse_pinned_at"] == first["created_at"]
    assert third["cache_updated_at"] == first["cache_updated_at"]
    orders = _entry(repo, "orders")["identifier"]
    assert third["advanced"][orders] == second["advanced"][orders]
    times = {
        r["relation"]: r["pinned_at"] for r in data["carried_forward"]["relations"]
    }
    assert times[orders] == second["advanced"][orders]
    assert set(times.values()) == {first["created_at"], second["advanced"][orders]}

    repo.dex("maintain", "snapshot", "--project-only")
    carried = _baseline(repo)
    assert carried["advanced"] == third["advanced"]
    assert carried["warehouse_pinned_at"] == first["created_at"]

    repo.snapshot()
    assert _baseline(repo)["advanced"] == {}
    assert _baseline(repo)["warehouse_pinned_at"] is None


def test_the_release_that_wrote_the_carried_part_is_kept(repo):
    path = repo.root / ".dex" / "snapshot.json"
    path.write_text(json.dumps({**_baseline(repo), "tool_version": "1.0.0"}))
    _advance(repo, "--relation", "orders")
    assert _baseline(repo)["tool_version"] == "1.0.0"


# --- the two surfaces, and values-free mode --------------------------------------


def test_python_and_the_cli_return_the_same_payload(repo):
    repo.sql(_ADD_ORDERS)
    ids = _check(repo)
    wanted = ids["column_added", "orders", "discount"]
    files = {n: repo.root / ".dex" / n for n in ("snapshot.json", "drift.json")}
    before = {n: f.read_bytes() for n, f in files.items()}
    cli = _advance(repo, "--finding", wanted)["data"]["advance"]
    for name, path in files.items():
        path.write_bytes(before[name])
    result = DexEngine.from_repo(repo.root).snapshot(findings=[wanted])

    python = result.data()["advance"]
    for payload in (cli, python):
        payload["advanced"][0].pop("pinned_at")
    assert python == cli
    with pytest.raises(RequestError):
        DexEngine.from_repo(repo.root).snapshot(relations=[], project_only=True)


def test_values_free_mode_advances_and_stores_no_value(repo):
    repo.sql(_ADD_ORDERS, "DELETE FROM customers WHERE id > 10")
    keys = _entry(repo, "orders")["candidate_keys"]
    rc, _ = repo.dex("maintain", "schema", "--values-free")
    assert rc == 0
    payload = _advance(repo, "--relation", "customers", "--values-free")
    assert payload["data"]["baseline"]["values"] == "none"
    baseline = _baseline(repo)
    assert baseline["warehouse"]["values_withheld"] is True
    assert "user1@example.com" not in json.dumps(baseline)
    assert _entry(repo, "orders")["candidate_keys"] == keys

    # A second advance reads its own value-free entry, and loses no key to it.
    (repo.root / ".dex" / "cache.json").unlink()
    _advance(repo, "--relation", "customers", "--values-free")
    assert _entry(repo, "customers")["candidate_keys"]
