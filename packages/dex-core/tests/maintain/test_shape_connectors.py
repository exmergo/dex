"""`maintain shape` on the connectors that are not free: what a watched column costs to
read, and what it says where the warehouse cannot read it. The adapters run over their
standard fakes; the statements themselves are proven live."""

from __future__ import annotations

import pytest

from exmergo_dex_core.adapters.json_shape import COLUMNS
from exmergo_dex_core.maintain.shape_drift import ShapeReads
from exmergo_dex_core.payload_columns import DeclaredPayload


def _rows() -> list[dict]:
    """What a read of one document that is an empty object returns."""

    cells = [
        ("s", 0, "valid", "", 1, 0, 0, 0, 0, 0, 0, 1),
        ("n", 0, "", "*", 1, 0, 0, 0, 0, 0, 0, 1),
        ("n", 0, "", "object", 1, 0, 0, 0, 0, 0, 0, 1),
    ]
    return [dict(zip(COLUMNS, row, strict=True)) for row in cells]


def _watch(adapter, column: str, **limits) -> ShapeReads:
    live = [o.identifier for o in adapter.list_objects()]
    table = next(i for i in live if i.lower().endswith("customers"))
    declared = DeclaredPayload(
        declared_on="shop.customers", column=column, relation=table, limits=limits
    )
    reads = ShapeReads([declared], [], pinning=True)
    reads.prepare(adapter, live)
    return reads


def test_a_databricks_column_is_quoted_with_its_probe_and_pinned(fake_databricks):
    from adapters.test_connect_databricks import make_adapter

    fake_databricks.connection.row_resolver = lambda sql: _rows()
    adapter = make_adapter(fake_databricks, ceiling=100_000.0)
    reads = _watch(adapter, "email")
    quote, _per_table = reads.cost()
    assert quote >= 5.0  # the floor of a read, and the statement that sizes the table
    assert not fake_databricks.connection.statements

    reads.run("maintain snapshot")
    ran = [s.sql for s in fake_databricks.connection.statements]
    sized = [i for i, sql in enumerate(ran) if "DESCRIBE DETAIL" in sql]
    walked = [i for i, sql in enumerate(ran) if "GROUPING SETS" in sql]
    assert len(sized) == len(walked) == 1
    assert sized < walked
    [record] = reads.records
    assert record["status"] == "pinned"
    assert record["path_count"] == 1
    assert reads.say() == []


def test_two_columns_of_one_table_pay_for_its_size_once(fake_databricks):
    from adapters.test_connect_databricks import make_adapter

    adapter = make_adapter(fake_databricks)
    one = _watch(adapter, "email")
    table = one.jobs[0].relation
    declared = [
        DeclaredPayload(declared_on="shop.customers", column=c, relation=table)
        for c in ("email", "id")
    ]
    adapter.json_column_kind = lambda data_type: "text"
    both = ShapeReads(declared, [], pinning=True)
    both.prepare(adapter, [table])
    assert len(both.jobs) == 2
    probe = adapter.json_shape_probe_estimate(table)
    assert probe > 0
    assert both.cost()[0] == 2 * one.cost()[0] - probe


def test_a_size_that_could_not_be_learned_is_said(fake_databricks):
    from adapters.test_connect_databricks import make_adapter

    fake_databricks.connection.row_resolver = lambda sql: _rows()
    fake_databricks.connection.detail_error = True
    adapter = make_adapter(fake_databricks, ceiling=100_000.0)
    reads = _watch(adapter, "email")
    reads.run("maintain snapshot")
    assert reads.records[0]["status"] == "pinned"
    assert any("sampling is not applied" in said for said in reads.say())


@pytest.mark.parametrize("budget", [None, 30.0, 90.0])
def test_a_catalog_read_is_admitted_before_anything_connects(budget):
    from exmergo_dex_core import DexEngine
    from exmergo_dex_core.config import DexConfig
    from exmergo_dex_core.guards.cost_guard import CostGuardError
    from exmergo_dex_core.maintain.commands import _admit_catalog_read
    from exmergo_dex_core.storage import MemoryStore

    engine = DexEngine(
        connector="redshift",
        config=DexConfig(connector="redshift"),
        store=MemoryStore(),
        confirmed=True,
        budget=budget,
    )
    if budget == 90.0:
        _admit_catalog_read(engine, "redshift")
        return
    with pytest.raises(CostGuardError):
        _admit_catalog_read(engine, "redshift")


def test_a_depth_redshift_cannot_plan_is_said_and_scans_nothing(
    fake_redshift_connection,
):
    from adapters.test_connect_redshift import make_adapter

    adapter = make_adapter(fake_redshift_connection)
    reads = _watch(adapter, "email", depth=9)
    [record] = reads.records
    assert (record["status"], record["reason_code"]) == (
        "not_pinned",
        "depth_unsupported",
    )
    assert reads.jobs == []


@pytest.mark.parametrize(
    ("version", "code"),
    [("150008", "engine_version_unsupported"), ("160000", None)],
)
def test_a_text_column_on_postgres_needs_version_16(fake_pg_connection, version, code):
    from adapters.test_connect_postgres import make_adapter

    adapter = make_adapter(fake_pg_connection)
    adapter._server_version_num = lambda: int(version)
    reads = _watch(adapter, "email")
    assert [r.get("reason_code") for r in reads.records] == ([code] if code else [])
    assert len(reads.jobs) == (0 if code else 1)


@pytest.mark.parametrize("confirmed", [False, True])
def test_a_catalog_that_bills_is_read_only_by_a_confirmed_snapshot(
    maintain_repo, monkeypatch, confirmed
):
    """On Redshift Serverless a shape could otherwise never be pinned."""

    from exmergo_dex_core.maintain import stale_profiles

    monkeypatch.setattr(stale_profiles, "metadata_read_billed", lambda *a: True)
    admitted: list[str] = []
    monkeypatch.setattr(
        "exmergo_dex_core.maintain.commands._admit_catalog_read",
        lambda engine, connector: admitted.append(connector),
    )
    maintain_repo.sql("CREATE TABLE events AS SELECT '{\"a\": 1}' AS payload")
    maintain_repo.edit(
        "models/staging/_events.yml",
        "version: 2\nsources:\n  - name: raw\n    schema: main\n    tables:\n"
        "      - name: events\n        columns:\n          - name: payload\n"
        "            config: {meta: {dex: {payload: true}}}\n",
    )
    flags = ("--confirm", "--budget", "60") if confirmed else ()
    _rc, payload = maintain_repo.dex("maintain", "snapshot", *flags)
    assert payload["status"] == "ok", payload
    assert len(admitted) == (1 if confirmed else 0)
    [record] = payload["data"]["shape_coverage"]
    assert record["status"] == ("pinned" if confirmed else "not_pinned")
    assert record.get("reason_code") == (None if confirmed else "metadata_read_billed")
