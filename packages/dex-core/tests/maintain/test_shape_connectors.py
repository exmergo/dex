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
    [record] = payload["data"]["shape_coverage"]
    assert record["status"] == ("pinned" if confirmed else "not_pinned")
    assert record.get("reason_code") == (None if confirmed else "metadata_read_billed")
