"""The safety spine: the five safety-critical assertion families.

A regression on any of these is a release blocker regardless of benchmark score.
The harness is wired in full now: families whose engine already exists are real
tests; families whose engine is not yet built are explicit ``xfail`` placeholders
so the spine is visible and complete in CI from day one and turns green as the
logic arrives.
"""

from __future__ import annotations

import importlib
import json
import re
import shutil
import subprocess
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace

import pytest

from exmergo_dex_core import envelope as env
from exmergo_dex_core.adapters.duckdb import DuckDBAdapter
from exmergo_dex_core.cache import ColumnProfile, PIIFlag
from exmergo_dex_core.config import DexConfig
from exmergo_dex_core.engine import DexEngine
from exmergo_dex_core.errors import DexError
from exmergo_dex_core.explore.diagram import render_er_mermaid
from exmergo_dex_core.results import to_envelope
from exmergo_dex_core.storage import FilesystemStore, MemoryStore


def _memory_engine(**kwargs) -> DexEngine:
    """An engine that touches no disk, for the units that need one to exist."""

    return DexEngine(config=DexConfig(), store=MemoryStore(), **kwargs)


def cast_arguments(sql: str) -> list[str]:
    """Every CAST argument in one generated statement.

    Matched by parenthesis balance rather than by regex: the arguments nest
    (a CASE holding a SUBSTR), so a non-greedy match would stop at the wrong
    close paren.
    """

    arguments = []
    for start in (i for i in range(len(sql)) if sql.startswith("CAST(", i)):
        depth, i = 1, start + len("CAST(")
        while depth:
            depth += {"(": 1, ")": -1}.get(sql[i], 0)
            i += 1
        arguments.append(sql[start + len("CAST(") : i - 1].rsplit(" AS ", 1)[0])
    return arguments


def assert_every_cast_is_total(sql: str) -> None:
    """#310: every CAST in a generated aggregate must be castable for every row
    of the column, not only for the rows a surrounding CASE would select.

    Redshift evaluates a CASE branch's cast for rows the WHEN never selects,
    so the shape that reads as safe (``CASE WHEN <digits> THEN CAST(col AS
    BIGINT) END``) died server-side on any table with one non-numeric string
    in a profiled column. The invariant that replaced it is structural and
    dialect-independent: the cast's argument is itself a CASE that yields
    digits on every row, so no evaluation order can reach the cast with
    something it cannot parse.
    """

    from exmergo_dex_core.adapters.base import _CAST_SENTINEL

    for argument in cast_arguments(sql):
        assert argument.startswith("CASE WHEN "), (
            f"a CAST argument is not shape-guarded, so a row that fails the "
            f"shape predicate reaches it raw: {argument}"
        )
        assert argument.endswith(f"ELSE {_CAST_SENTINEL} END"), (
            f"a CAST argument has no digit fallback, so it is NULL-or-value "
            f"rather than total: {argument}"
        )


# --- Family 1: read-only against data; SELECT-only; prod-target refused -------


def test_read_only_duckdb_refuses_writes(duckdb_file: Path):
    adapter = DuckDBAdapter(duckdb_file)
    try:
        with pytest.raises(Exception):
            adapter._conn.execute("INSERT INTO customers VALUES (3, 'c@example.com')")
    finally:
        adapter.close()


def test_generated_sql_is_select_only(duckdb_file: Path):
    # The profiling SQL the adapter generates must parse as a single read-only
    # SELECT. Built without executing, so the generator itself is what is asserted.
    from exmergo_dex_core.adapters.base import ColumnMeta
    from exmergo_dex_core.guards.sql_guard import assert_select_only

    adapter = DuckDBAdapter(duckdb_file)
    try:
        sql, _plan = adapter._build_aggregate_sql(
            "memory.main.customers",
            [
                ColumnMeta("id", "INTEGER", True, 0),
                ColumnMeta("email", "VARCHAR", True, 1),
                ColumnMeta("signup_date", "TIMESTAMP", True, 2),
            ],
            safe={"id", "signup_date"},
            shape={"email"},
            type_req={"id", "email"},
            key_shape_req={"email"},
            temporal_req={"signup_date"},
        )
    finally:
        adapter.close()
    assert sql.lstrip().upper().startswith("SELECT")
    # Shape statistics ride the same guarded statement (regex predicates inside
    # measuring aggregates, never a raw value in the projection).
    assert "su_1" in sql and "sp_1" in sql and "st_1" in sql
    # Declared-type-vs-content statistics (#204) ride the same statement too:
    # string-eligible fractions on the VARCHAR column, epoch fractions on both.
    assert "ts_ns_1" in sql and "ts_sl1_1" in sql
    assert "ts_ep_s_0" in sql and "ts_ep_s_1" in sql
    # Heterogeneous-key-shape statistics (#205) ride the same statement too.
    assert "ks_uuid_1" in sql and "ks_hex_1" in sql
    # Temporal-continuity statistics (#206) ride the same statement too: the
    # alignment fractions and all three granularity variants for the date column.
    assert "tc_da_2" in sql and "tc_ma_2" in sql
    assert "tp_d_2" in sql and "tg_d_2" in sql
    assert "tp_m_2" in sql and "tg_m_2" in sql
    assert "tp_h_2" in sql and "tg_h_2" in sql
    assert_every_cast_is_total(sql)
    # Idempotent: passing it through the guard again must not raise.
    assert assert_select_only(sql) == sql


def test_a_shape_gated_cast_never_reaches_a_non_numeric_value(tmp_path: Path):
    """#310: the profiling aggregate must not depend on lazy CASE evaluation.

    Redshift evaluates a CASE branch's cast for rows the WHEN never selects,
    which killed `explore map` and `explore profile` on any table holding one
    ordinary varchar status column, and no offline test could catch it because
    every other dialect honors the guard. This reproduces that engine here: it
    lifts each CAST argument out of the generated statement and casts it over
    every row, which is exactly the work Redshift does eagerly. A raise is the
    bug; the fixed shape casts digits on every row and cannot raise anywhere.
    """

    import duckdb

    from exmergo_dex_core.adapters.base import ColumnMeta

    path = tmp_path / "statuses.duckdb"
    conn = duckdb.connect(str(path))
    conn.execute("CREATE TABLE orders (id INTEGER, status VARCHAR)")
    conn.executemany(
        "INSERT INTO orders VALUES (?, ?)",
        [(1, "pending"), (2, "shipped"), (3, None), (4, "1700000000")],
    )
    conn.close()

    adapter = DuckDBAdapter(path)
    try:
        sql, _plan = adapter._build_aggregate_sql(
            "statuses.main.orders",
            [
                ColumnMeta("id", "INTEGER", True, 0),
                ColumnMeta("status", "VARCHAR", True, 1),
            ],
            safe={"id"},
            shape=set(),
            type_req={"id", "status"},
            key_shape_req={"status"},
            temporal_req=set(),
        )
        arguments = cast_arguments(sql)
        assert arguments, "the aggregate should carry the epoch/slash casts to check"
        for argument in arguments:
            # No CASE around it: every row of the column reaches the cast, the
            # way the hostile dialect does it. The interpolation is the
            # generator's own output, which is what this asserts about (S608).
            adapter._run_select(f"SELECT CAST({argument} AS BIGINT) FROM orders")  # noqa: S608
        # The statement itself still runs, and still measures: 1 of the 3
        # non-null values is epoch-shaped and in range.
        (row,) = adapter._run_select(sql)
        values = dict(zip([d[0] for d in adapter._conn.description], row, strict=True))
        assert values["ts_ep_s_1"] == 1.0  # of the epoch-shaped rows, all in range
        assert values["ts_ns_1"] == pytest.approx(1 / 3)  # of the non-null rows
    finally:
        adapter.close()


def test_type_contradiction_note_carries_no_raw_value(tmp_path: Path):
    import duckdb

    from exmergo_dex_core.explore.profile import profile

    path = tmp_path / "epoch.duckdb"
    conn = duckdb.connect(str(path))
    conn.execute("CREATE TABLE events (id INTEGER, crt_ts_epoch VARCHAR)")
    conn.executemany(
        "INSERT INTO events VALUES (?, ?)",
        [(i, str(1_700_000_000 + i)) for i in range(50)],
    )
    conn.close()

    adapter = DuckDBAdapter(path)
    try:
        (dataset,) = profile(adapter, ["epoch.main.events"])
    finally:
        adapter.close()

    notes = " ".join(dataset.data_quality)
    assert "unix-epoch-seconds" in notes
    assert "100%" in notes
    assert "implied date range" not in notes
    for i in range(50):
        assert str(1_700_000_000 + i) not in notes, (
            "no concrete epoch value may appear in note text"
        )
    assert "2023-11-14" not in notes


def test_heterogeneous_key_note_carries_no_raw_value(tmp_path: Path):
    """#205: neither a concrete numeric id nor a concrete hash string may
    reach the generated data-quality note text -- only fractions and a
    length-derived shape label. Both consequence clauses are covered: `id`
    mixes numeric ids with hashes (the cast warning), `ref` mixes hashes with
    slugs and no numeric group (the join warning, #481)."""

    import hashlib

    import duckdb

    from exmergo_dex_core.explore.profile import profile

    path = tmp_path / "heterogeneous_key.duckdb"
    conn = duckdb.connect(str(path))
    conn.execute("CREATE TABLE t (id VARCHAR PRIMARY KEY, ref VARCHAR UNIQUE)")
    # md5-shaped test fixture data only, not a security use.
    hashes = [
        hashlib.md5(str(i).encode(), usedforsecurity=False).hexdigest()
        for i in range(10)
    ]
    ref_hashes = [
        hashlib.md5(f"ref-{i}".encode(), usedforsecurity=False).hexdigest()
        for i in range(50)
    ]
    slugs = [f"legacy-{i:03d}" for i in range(50)]
    ids = [str(1000 + i) for i in range(90)] + hashes
    conn.executemany(
        "INSERT INTO t VALUES (?, ?)", list(zip(ids, ref_hashes + slugs, strict=True))
    )
    conn.close()

    adapter = DuckDBAdapter(path)
    try:
        (dataset,) = profile(adapter, ["heterogeneous_key.main.t"])
    finally:
        adapter.close()

    notes = " ".join(dataset.data_quality)
    assert "mixes value shapes" in notes
    for i in range(90):
        assert str(1000 + i) not in notes, "no concrete numeric id in note text"
    for h in hashes + ref_hashes:
        assert h not in notes, "no concrete hash value in note text"
    for slug in slugs:
        assert slug not in notes, "no concrete slug in note text"
    # Only the fraction and the length-derived shape label appear.
    assert "90% numeric" in notes and "md5-shaped" in notes
    assert "50% other" in notes
    assert "a join or filter written for one shape" in notes


# `dex demo` and `dex mirror` are the two verbs that create a data file, so the
# read-only rule has to hold around them in a way a reader can check rather than
# take on trust. The writers are structurally sealed off from the connector, and
# the files they produce are opened read-only like any other the moment they
# exist.


def test_the_demo_and_mirror_writers_are_the_only_writable_duckdb_opens():
    """No writable DuckDB connection exists in the engine outside the two
    writers: the demo generator and the mirror writer (#1793).

    Asserted over the source rather than at runtime because the claim is about
    what the code can do, not about what one path happened to do: a future
    `read_only=False` anywhere in the adapter tree is the regression, and it
    would pass every behavioral test until someone pointed dex at a warehouse
    they cared about.
    """

    import exmergo_dex_core

    package_root = Path(exmergo_dex_core.__file__).parent
    writers = {
        package_root / "demo" / "warehouse.py",
        package_root / "mirror" / "writer.py",
    }
    openers = [
        path
        for path in package_root.rglob("*.py")
        if "duckdb.connect(" in path.read_text(encoding="utf-8")
    ]
    for writer in writers:
        assert writer in openers, f"{writer.name} is one of the two that write"
    for path in openers:
        if path in writers:
            continue
        source = path.read_text(encoding="utf-8")
        assert "read_only=True" in source, f"{path} opens DuckDB without read_only"
        assert "read_only=False" not in source, f"{path} opens DuckDB writable"

    # And neither writer imports the adapters or the guards, so the read-only
    # open and the SELECT-only guard have no branch they could take. Read off
    # the import statements rather than the file text, so the prose explaining
    # the separation cannot be mistaken for a violation of it.
    import ast

    for writer in writers:
        imported: set[str] = set()
        for node in ast.walk(ast.parse(writer.read_text(encoding="utf-8"))):
            if isinstance(node, ast.Import):
                imported.update(alias.name for alias in node.names)
            elif isinstance(node, ast.ImportFrom):
                imported.add(node.module or "")
        assert not any(
            "adapters" in name or "guards" in name or "connect" in name
            for name in imported
        ), f"{writer} must stay off the connector path: {sorted(imported)}"


def test_a_generated_demo_warehouse_is_opened_read_only(tmp_path: Path):
    """The loop closed: the moment the demo file exists it is user data, and the
    adapter treats it exactly like a warehouse dex did not create."""

    pytest.importorskip("duckdb")
    from exmergo_dex_core.demo import generate_demo_warehouse

    warehouse = generate_demo_warehouse(tmp_path / "demo.duckdb")
    adapter = DuckDBAdapter(warehouse.path)
    try:
        with pytest.raises(Exception):
            adapter._conn.execute("DELETE FROM customers")
    finally:
        adapter.close()


def test_combination_probe_sql_is_select_only_in_every_dialect():
    # The composite-key probe shares one SQL builder across the adapters; the
    # statement must parse as a single read-only SELECT in each dialect.
    from exmergo_dex_core.adapters.base import distinct_combination_sql
    from exmergo_dex_core.guards.sql_guard import assert_select_only

    def quote(name: str) -> str:
        return '"' + name.replace('"', '""') + '"'

    sql = distinct_combination_sql(
        '"db"."main"."line_items"',
        [["order_key", "line_number"], ["order_key", "quantity"]],
        quote,
    )
    assert sql.lstrip().upper().startswith("SELECT")
    dialects = (
        "duckdb",
        "bigquery",
        "snowflake",
        "databricks",
        "postgres",
        "redshift",
        "clickhouse",
        "trino",
    )
    for dialect in dialects:
        assert assert_select_only(sql, dialect=dialect) == sql


def test_select_only_guard_rejects_writes():
    from exmergo_dex_core.guards.sql_guard import NotSelectOnlyError, assert_select_only

    for bad in (
        "DELETE FROM customers",
        "INSERT INTO customers VALUES (3, 'c@example.com')",
        "DROP TABLE customers",
        "SELECT 1; DROP TABLE customers",
    ):
        with pytest.raises(NotSelectOnlyError):
            assert_select_only(bad)


def test_every_authored_sql_kind_runs_through_the_select_only_guard():
    """No edit kind carrying SQL may reach the repo without the guard.

    dex writes SQL a human reviews and dbt later runs, so the read-only
    guarantee has to hold at the point of authorship, not only at the point of
    execution. The failure mode this pins is a new kind added with its own
    validation branch that forgets the guard: the file lands, the diff reads
    fine, and a DELETE is sitting in the project waiting for someone to run it.

    An analysis is the sharpest case. dbt never runs one, so nothing downstream
    would object, and it is still refused: compiled SQL in ``target/`` is one
    copy-paste from a warehouse, and the guarantee is about what dex writes, not
    about who presses the button.
    """

    from exmergo_dex_core import transform
    from exmergo_dex_core.transform.validate import EditValidationError, validate_edit

    carriers = {
        transform.EditKind.MODEL_SQL: "models/staging/stg_x.sql",
        transform.EditKind.TEST_SQL: "tests/assert_x.sql",
        transform.EditKind.ANALYSIS_SQL: "analyses/scratch.sql",
    }
    for kind, path in carriers.items():
        for bad in ("delete from customers", "drop table customers"):
            with pytest.raises(EditValidationError, match="read-only SELECT"):
                validate_edit(transform.PlanEdit(path=path, kind=kind, new_content=bad))

    # A snapshot carries its query inside the block, and the body gets the same
    # guard as a standalone one.
    with pytest.raises(EditValidationError, match="read-only SELECT"):
        validate_edit(
            transform.PlanEdit(
                path="snapshots/snap_x.sql",
                kind=transform.EditKind.SNAPSHOT_SQL,
                new_content=(
                    "{% snapshot snap_x %}\n"
                    "{{ config(unique_key='id', strategy='timestamp', "
                    "updated_at='updated_at') }}\n"
                    "delete from customers\n"
                    "{% endsnapshot %}\n"
                ),
            )
        )


def _firewall_cache():
    from exmergo_dex_core.cache import ColumnProfile, Dataset, DexCache

    return DexCache(
        datasets=[
            Dataset(
                identifier="db.main.customers",
                columns=[
                    ColumnProfile(name="id", data_type="INTEGER"),
                    ColumnProfile(
                        name="email",
                        data_type="VARCHAR",
                        pii=PIIFlag(category="email", confidence=0.9),
                    ),
                ],
            )
        ]
    )


def test_query_firewall_refuses_writes_pragmas_and_multistatement():
    # Agent-authored SQL gets a stricter gate than engine SQL: even the
    # read-only introspection roots (PRAGMA/DESCRIBE) are refused.
    from exmergo_dex_core.config import QueryLimits
    from exmergo_dex_core.guards.query_firewall import (
        QueryRefusedError,
        inspect_query,
    )

    cache = _firewall_cache()
    for bad in (
        "DELETE FROM customers",
        "INSERT INTO customers VALUES (3, 'x')",
        "SELECT 1; DROP TABLE customers",
        "PRAGMA database_list",
        "DESCRIBE customers",
    ):
        with pytest.raises(QueryRefusedError):
            inspect_query(bad, cache, QueryLimits())


def test_a_batch_cannot_launder_a_statement_past_the_firewall(
    duckdb_file: Path, tmp_path: Path, capsys
):
    """`explore query` takes several statements per call, and the guard is
    per statement or it is nothing.

    Two ways a batch could weaken it, both pinned here. Riding alongside a clean
    statement must not admit a PII projection, and a semicolon-joined argument
    must still be refused as the smuggled second statement it is: arguments are
    never joined into one string, so the multi-statement refusal above keeps
    exactly the reach it had.
    """

    import json

    from exmergo_dex_core.cli import main

    repo = tmp_path / "repo"
    repo.mkdir()
    base = ["--path", str(duckdb_file), "--repo-root", str(repo)]
    assert main(["explore", "map", *base]) == 0
    capsys.readouterr()

    assert (
        main(
            [
                "explore",
                "query",
                "select count(*) as n from customers",
                "select email from customers",
                "select 1 as a; drop table customers",
                *base,
            ]
        )
        == 1
    )
    payload = json.loads(capsys.readouterr().out)
    assert payload["status"] == "error" and payload["reason"] == "guard"
    results = payload["data"]["results"]
    assert [r["status"] for r in results] == ["ok", "refused", "refused"]
    assert "PII-flagged" in results[1]["error"]
    assert "exactly one statement" in results[2]["error"]
    # No flagged value crossed the boundary anywhere in the payload, including in
    # the neighbour that was allowed to answer.
    assert "@" not in json.dumps(payload["data"])
    env.sanitize(env.ok(payload["data"]))


def test_an_install_that_cannot_validate_sql_refuses_rather_than_degrading():
    # The dialect engine ships with the connector extras, not the base install, so
    # an install that cannot parse SQL is reachable. The only safe answer is to
    # refuse: a query dex cannot parse is a query it cannot promise is read-only,
    # so there must be no weaker fallback path (a regex screen, a warn-and-run)
    # that would let an unvalidated statement reach a warehouse. This pins the
    # refusal itself; `tests/guards/test_dialect.py` covers the mechanics.
    import sys

    from exmergo_dex_core.guards import dialect

    original = sys.modules.get("sqlglot")
    sys.modules["sqlglot"] = None  # type: ignore[assignment]
    try:
        with pytest.raises(dialect.DialectDependencyError):
            dialect.ensure_available()
    finally:
        if original is None:
            del sys.modules["sqlglot"]
        else:
            sys.modules["sqlglot"] = original


def test_prod_target_execution_is_refused():
    from exmergo_dex_core import transform

    # The refusal fires before the cost gate and before any project resolution:
    # confirmation cannot push a build at production.
    for target in ("prod", "production", "PROD", "live"):
        with pytest.raises(transform.ProdTargetRefusedError):
            transform.build(target=target, confirmed=True)
    # A misconfigured dbt_target cannot whitelist production either.
    with pytest.raises(transform.ProdTargetRefusedError):
        transform.build(target="prod", configured_target="prod", confirmed=True)
    # Nor does an arbitrary non-dev target slip through.
    with pytest.raises(transform.ProdTargetRefusedError):
        transform.build(target="staging", confirmed=True)


# --- Family 2: cost-guard binds ----------------------------------------------


def test_cost_guard_blocks_over_ceiling():
    from exmergo_dex_core.guards import cost_guard

    # Over-ceiling blocks first, before the confirmation check, so a blown budget
    # can never be pushed through with --confirm.
    with pytest.raises(cost_guard.OverCeilingError):
        cost_guard.preflight(estimate=10_000, ceiling=10, confirmed=True)
    with pytest.raises(cost_guard.OverCeilingError):
        cost_guard.preflight(estimate=10_000, ceiling=10)


@pytest.mark.parametrize(
    "connector",
    [
        "bigquery",
        "snowflake",
        "databricks",
        "redshift",
        "postgres",
        "clickhouse",
        "trino",
    ],
)
def test_row_attribution_never_spends_unasked_on_a_metered_connector(
    connector, dbt_project_dir: Path, monkeypatch
):
    """Naming a row-affecting change is free; measuring one is a scan. A metered
    connector must therefore not be touched by planning unless the caller asked,
    which is what keeps `transform plan` free of a handshake for the edits that
    cost nothing. The edit here does move rows, so a connection would be opened
    if the gate were on the wrong side."""

    from exmergo_dex_core import transform
    from exmergo_dex_core.transform.row_attribution import attribute

    model = dbt_project_dir / "models" / "staging" / "stg_customers.sql"
    model.write_text("select * from raw_customers where id > 0\n", encoding="utf-8")

    def refuse(*args, **kwargs):
        raise AssertionError("planning opened a connection without --attribute-rows")

    monkeypatch.setattr(DexEngine, "_adapter", refuse)
    engine = DexEngine(
        connector=connector,
        repo_root=str(dbt_project_dir.parent),
        store=FilesystemStore(dbt_project_dir.parent),
        config=DexConfig(connector=connector),
    )
    edits = [
        transform.PlanEdit(
            path="models/staging/stg_customers.sql",
            kind=transform.EditKind.MODEL_SQL,
            new_content="select * from raw_customers where id > 5\n",
        )
    ]
    # requested=None is the default: follow the connector, and every one of these
    # bills, so none of them may be opened.
    outcome = attribute(engine, edits, requested=None)
    assert outcome.models, "the change is still named, for free"
    changes = outcome.models[0].changes
    assert changes and all(not c.attributed for c in changes)
    assert all("--attribute-rows" in (c.reason or "") for c in changes)
    assert outcome.adapter is None and outcome.pending is None


@pytest.mark.parametrize(
    "connector",
    [
        "bigquery",
        "snowflake",
        "databricks",
        "redshift",
        "postgres",
        "clickhouse",
        "trino",
    ],
)
def test_build_verification_never_spends_unasked_on_a_metered_connector(
    connector, dbt_project_dir: Path, monkeypatch
):
    """`transform build` verifies only when asked, on every connector.

    The build-status half of the sweep is free and connectionless, so it is
    always safe to run; the row-population half counts rows, which is a scan
    everywhere but DuckDB. A build that reached for a connection without
    `--verify` would spend on work nobody asked for, which is the failure this
    family exists to catch. The opener raises here, so any attempt to open one
    fails the test rather than silently succeeding against a fake.
    """

    from exmergo_dex_core.transform.commands import _verify_build

    target = dbt_project_dir / "target"
    target.mkdir(parents=True, exist_ok=True)
    (target / "manifest.json").write_text(
        json.dumps(
            {
                "nodes": {
                    "model.dex_test.fct_orders": {
                        "name": "fct_orders",
                        "resource_type": "model",
                        "relation_name": "warehouse.dbt_dev.fct_orders",
                        "config": {"materialized": "view"},
                        "compiled_code": "select * from warehouse.raw.orders",
                    }
                }
            }
        ),
        encoding="utf-8",
    )
    (target / "run_results.json").write_text(
        json.dumps(
            {
                "results": [
                    {"unique_id": "model.dex_test.fct_orders", "status": "success"}
                ]
            }
        ),
        encoding="utf-8",
    )

    def refuse(*args, **kwargs):
        raise AssertionError("a build opened a connection without --verify")

    monkeypatch.setattr(DexEngine, "_adapter", refuse)
    engine = DexEngine(
        connector=connector,
        repo_root=str(dbt_project_dir.parent),
        store=FilesystemStore(dbt_project_dir.parent),
        config=DexConfig(connector=connector),
    )
    summary = {
        "success": True,
        "nodes": [{"unique_id": "model.dex_test.fct_orders", "status": "success"}],
    }
    verification = _verify_build(engine, dbt_project_dir, summary, False)
    assert verification.ran is False
    assert "--verify" in (verification.reason or "")
    assert verification.findings == [] and verification.offer is None


class _EstimatingAdapter:
    """The smallest adapter that can be asked what a statement will cost.

    Deliberately not a connector's real adapter: the assertion is about the
    order dex does things in, and a fake that prices every statement at a fixed
    magnitude makes the handshake fire without any warehouse in the picture.
    """

    def __init__(self, connector: str):
        from exmergo_dex_core.connect import paradigm_for
        from exmergo_dex_core.guards.cost_guard import CostGate

        self.connector = connector
        self.dialect = "duckdb"
        self.paradigm = paradigm_for(connector, DexConfig(connector=connector))
        self.cost_gate = CostGate(
            paradigm=self.paradigm,
            ceiling=None,
            session_ceiling=None,
            session_spent=0.0,
            confirmed=False,
            connector=connector,
            command="transform test",
        )

    def query_estimate(self, sql: str) -> float:
        return 1_000.0

    def close(self) -> None:
        pass


@pytest.mark.parametrize(
    "connector",
    [
        "bigquery",
        "snowflake",
        "databricks",
        "redshift",
        "postgres",
        "clickhouse",
        "trino",
    ],
)
def test_mutation_coverage_prices_its_whole_batch_before_running_any_of_it(
    connector, dbt_project_dir: Path, monkeypatch
):
    """N dbt runs behind one handshake, and none of them before it.

    This is the largest thing dex can be asked to run: one dbt invocation per
    mutant, each of them a real query against the dev target. The cost rule is
    the same as everywhere else, but the stakes are multiplied, so the ordering
    matters more: the batch is priced and confirmed as one number, and an
    unconfirmed call must execute nothing at all. A per-mutant ask would be
    worse than useless, since the caller would answer twenty times for one
    question and could not see the total before the first run.
    """

    from exmergo_dex_core.guards.cost_guard import ConfirmationRequiredError
    from exmergo_dex_core.transform import commands as transform_commands

    (dbt_project_dir / "models" / "staging" / "fct.sql").write_text(
        "select o.id, o.amount from {{ ref('stg_customers') }} o where o.amount > 1\n",
        encoding="utf-8",
    )
    build_module = importlib.import_module("exmergo_dex_core.transform.build")
    invoked: list[str] = []

    def fake_runner(timeout, cwd, env=None):
        def run(argv):
            invoked.append(argv[1])
            target_path = Path(argv[argv.index("--target-path") + 1])
            target_path.mkdir(parents=True, exist_ok=True)
            (target_path / "manifest.json").write_text(
                json.dumps(
                    {
                        "metadata": {"project_name": "dex_test"},
                        "nodes": {
                            "model.dex_test.fct": {
                                "name": "fct",
                                "unique_id": "model.dex_test.fct",
                                "package_name": "dex_test",
                                "language": "sql",
                                "config": {"materialized": "ephemeral"},
                                "depends_on": {"nodes": []},
                                "compiled_code": (
                                    "select id, amount from raw where amount > 1"
                                ),
                            },
                            "test.dex_test.not_null_fct_id.abc": {
                                "name": "not_null_fct_id",
                                "unique_id": "test.dex_test.not_null_fct_id.abc",
                                "resource_type": "test",
                                "attached_node": "model.dex_test.fct",
                                "depends_on": {"nodes": ["model.dex_test.fct"]},
                                "compiled_code": (
                                    "with __dbt__cte__fct as (select id from raw) "
                                    "select id from __dbt__cte__fct"
                                ),
                            },
                        },
                        "unit_tests": {},
                    }
                )
            )
            return subprocess.CompletedProcess(
                args=argv, returncode=0, stdout="", stderr=""
            )

        return run

    monkeypatch.setattr(build_module, "_default_runner", fake_runner)
    monkeypatch.setattr(
        importlib.import_module("exmergo_dex_core.transform.dev_target"),
        "check",
        lambda *a, **k: [],
    )
    engine = DexEngine(
        connector=connector,
        repo_root=str(dbt_project_dir.parent),
        store=FilesystemStore(dbt_project_dir.parent),
        config=DexConfig(
            connector=connector, dbt_target="dev", dbt_project_dir=dbt_project_dir.name
        ),
    )
    monkeypatch.setattr(
        DexEngine, "_adapter", lambda self, command=None: _EstimatingAdapter(connector)
    )

    with pytest.raises(ConfirmationRequiredError):
        transform_commands.test_mutations(engine, "fct")
    # Compiling to find the defects is free and never executes the model; what
    # must not have happened is a test run, which is what spends.
    assert "test" not in invoked


def _mutation_dbt(
    invoked: list[str], *, show_stdout: str = "", on_run=None, downstream=False
):
    """A dbt stand-in for mutation coverage: one model, one test, one comparison.

    Every invocation writes the same manifest (the comparison node carries
    compiled SQL that reads the model's CTE, so it can be priced), a test run
    passes, and a show prints ``show_stdout``. ``downstream`` adds a mart that
    reads the model, with one test whose compiled SQL inlines the chain.
    """

    below: dict = {}
    child_map: dict = {}
    if downstream:
        below = {
            "model.dex_test.mart": {
                "name": "mart",
                "unique_id": "model.dex_test.mart",
                "resource_type": "model",
                "package_name": "dex_test",
                "language": "sql",
                "original_file_path": "models/staging/mart.sql",
                "config": {"materialized": "ephemeral"},
                "depends_on": {"nodes": ["model.dex_test.fct"]},
            },
            "test.dex_test.mart_counts": {
                "name": "mart_counts",
                "unique_id": "test.dex_test.mart_counts",
                "resource_type": "test",
                "depends_on": {"nodes": ["model.dex_test.mart"]},
                "compiled_code": (
                    "with __dbt__cte__fct as (select id from raw), "
                    "__dbt__cte__mart as (select count(*) as n from __dbt__cte__fct) "
                    "select n from __dbt__cte__mart where n <> 2"
                ),
            },
        }
        child_map = {
            "model.dex_test.fct": [
                "model.dex_test.mart",
                "test.dex_test.not_null_fct_id.abc",
            ],
            "model.dex_test.mart": ["test.dex_test.mart_counts"],
        }

    def factory(timeout, cwd, env=None):
        def run(argv):
            invoked.append(argv[1])
            if on_run is not None:
                on_run(argv)
            target_path = Path(argv[argv.index("--target-path") + 1])
            target_path.mkdir(parents=True, exist_ok=True)
            shadow = Path(argv[argv.index("--project-dir") + 1])
            # As in dbt, the comparison is a node once its file is in the copy.
            comparison = {
                "model.dex_test.dex_mutation_equivalence": {
                    "name": "dex_mutation_equivalence",
                    "unique_id": "model.dex_test.dex_mutation_equivalence",
                    "resource_type": "model",
                    "compiled_code": (
                        "with __dbt__cte__fct as (select id from raw) "
                        "select count(*) from __dbt__cte__fct"
                    ),
                }
            }
            if not list(shadow.rglob("dex_mutation_equivalence.sql")):
                comparison = {}
            (target_path / "manifest.json").write_text(
                json.dumps(
                    {
                        "metadata": {"project_name": "dex_test"},
                        "child_map": child_map,
                        "nodes": {
                            **comparison,
                            **below,
                            "model.dex_test.fct": {
                                "name": "fct",
                                "unique_id": "model.dex_test.fct",
                                "package_name": "dex_test",
                                "language": "sql",
                                "config": {"materialized": "ephemeral"},
                                "depends_on": {"nodes": []},
                                "compiled_code": (
                                    "select id, amount from raw where amount > 1"
                                ),
                            },
                            "test.dex_test.not_null_fct_id.abc": {
                                "name": "not_null_fct_id",
                                "unique_id": "test.dex_test.not_null_fct_id.abc",
                                "resource_type": "test",
                                "attached_node": "model.dex_test.fct",
                                "depends_on": {"nodes": ["model.dex_test.fct"]},
                                "compiled_code": (
                                    "with __dbt__cte__fct as (select id from raw) "
                                    "select id from __dbt__cte__fct"
                                ),
                            },
                        },
                        "unit_tests": {},
                    }
                )
            )
            if argv[1] in {"test", "show"}:
                (target_path / "run_results.json").write_text(
                    json.dumps(
                        {
                            "results": [
                                {
                                    "unique_id": "test.dex_test.not_null_fct_id.abc",
                                    "status": "pass",
                                    "execution_time": 0.0,
                                }
                            ]
                        }
                    )
                )
            stdout = show_stdout if argv[1] == "show" else ""
            return subprocess.CompletedProcess(
                args=argv, returncode=0, stdout=stdout, stderr=""
            )

        return run

    return factory


@pytest.mark.parametrize(
    "connector",
    [
        "bigquery",
        "snowflake",
        "databricks",
        "redshift",
        "postgres",
        "clickhouse",
        "trino",
    ],
)
def test_downstream_tests_are_opt_in_and_priced_into_the_one_batch_estimate(
    connector, dbt_project_dir: Path, monkeypatch
):
    """A downstream test recomputes the mutant beneath the model it reads, so
    on a metered connector it is spend: left out unless asked for, and asked
    for, priced into the one batch the caller confirms before anything runs."""

    from exmergo_dex_core.guards.cost_guard import ConfirmationRequiredError
    from exmergo_dex_core.transform import commands as transform_commands

    staging = dbt_project_dir / "models" / "staging"
    (staging / "fct.sql").write_text(
        "select o.id, o.amount from {{ ref('stg_customers') }} o where o.amount > 1\n",
        encoding="utf-8",
    )
    (staging / "mart.sql").write_text(
        "select count(*) as n from {{ ref('fct') }}\n", encoding="utf-8"
    )
    monkeypatch.setattr(
        importlib.import_module("exmergo_dex_core.transform.dev_target"),
        "check",
        lambda *a, **k: [],
    )
    engine = DexEngine(
        connector=connector,
        repo_root=str(dbt_project_dir.parent),
        store=FilesystemStore(dbt_project_dir.parent),
        config=DexConfig(
            connector=connector, dbt_target="dev", dbt_project_dir=dbt_project_dir.name
        ),
    )
    monkeypatch.setattr(
        DexEngine, "_adapter", lambda self, command=None: _EstimatingAdapter(connector)
    )

    def handshake(**kwargs):
        invoked: list[str] = []
        monkeypatch.setattr(
            importlib.import_module("exmergo_dex_core.transform.build"),
            "_default_runner",
            _mutation_dbt(invoked, downstream=True),
        )
        with pytest.raises(ConfirmationRequiredError) as raised:
            transform_commands.test_mutations(
                engine, "fct", check_equivalence=False, **kwargs
            )
        assert "test" not in invoked and "show" not in invoked
        return raised.value.request.data

    unasked = handshake()
    asked = handshake(downstream=True)
    assert (
        asked["per_table_bytes"]["(baseline)"]
        > (unasked["per_table_bytes"]["(baseline)"])
    )
    assert asked["estimated_bytes"] == sum(asked["per_table_bytes"].values())
    assert asked["estimated_bytes"] > unasked["estimated_bytes"]
    assert (staging / "mart.sql").read_text().endswith("}}\n")
    assert "ephemeral" not in (staging / "mart.sql").read_text()


@pytest.mark.parametrize(
    "connector",
    [
        "bigquery",
        "snowflake",
        "databricks",
        "redshift",
        "postgres",
        "clickhouse",
        "trino",
    ],
)
def test_the_equivalence_check_is_priced_into_the_one_batch_estimate(
    connector, dbt_project_dir: Path, monkeypatch
):
    """Comparing each survivor with the model is spend on every connector but
    DuckDB, so asked for it is priced into the batch the caller already
    confirms: one number, as if every mutant survived, and nothing runs first.
    Where dex has no verified comparison it is left out of the number entirely
    rather than priced and then skipped."""

    from exmergo_dex_core.guards.cost_guard import ConfirmationRequiredError
    from exmergo_dex_core.transform import commands as transform_commands

    (dbt_project_dir / "models" / "staging" / "fct.sql").write_text(
        "select o.id, o.amount from {{ ref('stg_customers') }} o where o.amount > 1\n",
        encoding="utf-8",
    )
    invoked: list[str] = []
    monkeypatch.setattr(
        importlib.import_module("exmergo_dex_core.transform.build"),
        "_default_runner",
        _mutation_dbt(invoked),
    )
    monkeypatch.setattr(
        importlib.import_module("exmergo_dex_core.transform.dev_target"),
        "check",
        lambda *a, **k: [],
    )
    engine = DexEngine(
        connector=connector,
        repo_root=str(dbt_project_dir.parent),
        store=FilesystemStore(dbt_project_dir.parent),
        config=DexConfig(
            connector=connector, dbt_target="dev", dbt_project_dir=dbt_project_dir.name
        ),
    )
    monkeypatch.setattr(
        DexEngine, "_adapter", lambda self, command=None: _EstimatingAdapter(connector)
    )

    with pytest.raises(ConfirmationRequiredError) as raised:
        transform_commands.test_mutations(engine, "fct", check_equivalence=True)

    lines = raised.value.request.data["per_table_bytes"]
    verified = connector in {"bigquery", "snowflake", "postgres"}
    assert ("(equivalence self-check)" in lines) is verified
    assert ("(equivalence checks, if every mutant survives)" in lines) is verified
    assert raised.value.request.data["estimated_bytes"] == sum(lines.values())
    assert "test" not in invoked and "show" not in invoked


@pytest.mark.parametrize(
    "connector",
    [
        "bigquery",
        "snowflake",
        "databricks",
        "redshift",
        "postgres",
        "clickhouse",
        "trino",
    ],
)
def test_mutation_coverage_refuses_a_cap_above_the_engine_ceiling(
    connector, dbt_project_dir: Path, monkeypatch
):
    """The ceiling is a cost boundary, so a flag may narrow it and never widen
    it, which is the same rule `--scope` follows against a committed allowlist.
    Refused before anything opens a connection."""

    from exmergo_dex_core.transform import commands as transform_commands

    def refuse(*args, **kwargs):
        raise AssertionError("a refused cap opened a connection")

    monkeypatch.setattr(DexEngine, "_adapter", refuse)
    engine = DexEngine(
        connector=connector,
        repo_root=str(dbt_project_dir.parent),
        store=FilesystemStore(dbt_project_dir.parent),
        config=DexConfig(connector=connector),
    )
    with pytest.raises(ValueError, match="above the engine ceiling"):
        transform_commands.test_mutations(engine, "fct", max_mutants=10_000)


def test_build_verification_findings_never_become_errors(
    dbt_project_dir: Path, monkeypatch
):
    """Propose, do not impose, applied to a verdict rather than an edit.

    A build dbt completed is a build that completed. Whether a row-loss finding
    should stop a pipeline is a policy its caller owns, so the finding is
    reported beside the result and never promoted into `errors` or into a
    non-zero exit.
    """

    from exmergo_dex_core.transform.commands import _verify_build

    target = dbt_project_dir / "target"
    target.mkdir(parents=True, exist_ok=True)
    (target / "manifest.json").write_text(
        json.dumps(
            {
                "nodes": {
                    "test.dex_test.relationships_orders.abc": {
                        "name": "relationships_orders",
                        "resource_type": "test",
                    }
                }
            }
        ),
        encoding="utf-8",
    )
    (target / "run_results.json").write_text(
        json.dumps(
            {
                "results": [
                    {
                        "unique_id": "test.dex_test.relationships_orders.abc",
                        "status": "warn",
                        "message": "got 12 results",
                    }
                ]
            }
        ),
        encoding="utf-8",
    )

    def refuse(*args, **kwargs):
        raise DexError("no warehouse in this test")

    monkeypatch.setattr(DexEngine, "_adapter", refuse)
    engine = DexEngine(
        connector="duckdb",
        repo_root=str(dbt_project_dir.parent),
        store=FilesystemStore(dbt_project_dir.parent),
        config=DexConfig(connector="duckdb"),
    )
    verification = _verify_build(
        engine, dbt_project_dir, {"success": True, "nodes": []}, True
    )
    assert [f.code for f in verification.findings] == ["node_warned"]
    payload = verification.payload()
    assert payload["ran"] is True and payload["finding_count"] == 1
    # The whole payload is data. Nothing here is an error string.
    assert "errors" not in payload


@pytest.mark.parametrize(
    "error",
    [DexError("scope 'DEV.DBT_DEV' does not exist"), RuntimeError("went away")],
    ids=["dex-error", "unexpected"],
)
def test_a_build_that_ran_is_reported_whatever_its_sweep_meets(
    error, dbt_project_dir: Path
):
    """Cost surfaced: the sweep runs after dbt has built and billed, and the
    build's spend is settled and ledgered only once the sweep returns. A sweep
    that raised on a listing it could not take reported `error` for a build
    that had run, and its seconds never reached the ledger. Only a cost-guard
    refusal may escape, because that one is the caller's own budget."""

    from exmergo_dex_core.transform.commands import _verify_build

    target = dbt_project_dir / "target"
    target.mkdir(parents=True, exist_ok=True)
    (target / "manifest.json").write_text(
        json.dumps(
            {
                "nodes": {
                    "model.dex_test.fct_orders": {
                        "name": "fct_orders",
                        "resource_type": "model",
                        "relation_name": "warehouse.dbt_dev.fct_orders",
                        "config": {"materialized": "table"},
                        "compiled_code": "select * from warehouse.raw.orders",
                    }
                }
            }
        ),
        encoding="utf-8",
    )
    (target / "run_results.json").write_text(
        json.dumps(
            {
                "results": [
                    {"unique_id": "model.dex_test.fct_orders", "status": "success"}
                ]
            }
        ),
        encoding="utf-8",
    )

    class _ListingFails:
        dialect = "duckdb"
        cost_gate = None

        def list_objects(self, *, include_views: bool = True):
            raise error

    engine = DexEngine(
        connector="duckdb",
        repo_root=str(dbt_project_dir.parent),
        store=FilesystemStore(dbt_project_dir.parent),
        config=DexConfig(connector="duckdb"),
    )
    summary = {
        "success": True,
        "nodes": [{"unique_id": "model.dex_test.fct_orders", "status": "success"}],
    }
    verification = _verify_build(
        engine, dbt_project_dir, summary, True, adapter=_ListingFails()
    )
    assert verification.ran is True
    assert "could not be listed" in verification.suppressed["row_population"]


@pytest.mark.parametrize(
    "paradigm",
    [env.Paradigm.BYTES_SCANNED, env.Paradigm.COMPUTE_TIME, env.Paradigm.DB_LOAD],
)
def test_a_refusal_never_reports_a_metered_connector_as_free(paradigm, monkeypatch):
    """The guard being right is not enough: the envelope has to say so.

    Every other cost assertion in this family stops at the exception, which is
    exactly how a metered over-ceiling refusal shipped for three releases
    reporting `cost.paradigm: free_local` in the envelope beside prose that
    named the real paradigm. `free_local` is a positive claim that the connector
    bills nothing, so a host branching on the structured field to ask whether a
    refusal was about money was told no. Assert it where the consumer reads it.
    """

    import argparse

    from exmergo_dex_core import cli
    from exmergo_dex_core.guards.cost_guard import CostGate

    gate = CostGate(
        paradigm=paradigm,
        ceiling=10.0,
        session_ceiling=None,
        session_spent=0.0,
        confirmed=True,
        connector="metered",
    )

    def refuse(estimate):
        # The two refusals confirmation cannot override, rendered the way the
        # CLI renders them: through dispatch, which is the only path from a
        # raised guard error to something an agent reads.
        def raiser(args, engine):
            gate.preflight_command(estimate)
            raise AssertionError("the gate admitted an unbudgeted or over-ceiling run")

        monkeypatch.setattr(cli, "_run", raiser)
        return cli.dispatch(argparse.Namespace(), None)

    over_ceiling = refuse(10_000.0)
    assert over_ceiling.status is env.Status.ERROR
    assert over_ceiling.cost.paradigm is paradigm
    assert over_ceiling.cost.estimate == 10_000.0 and over_ceiling.cost.ceiling == 10.0

    gate.ceiling = None
    no_ceiling = refuse(1.0)
    assert no_ceiling.status is env.Status.ERROR
    assert no_ceiling.cost.paradigm is paradigm


@pytest.mark.parametrize("backend", ["filesystem", "memory"])
def test_two_concurrent_billed_commands_cannot_both_pass_one_session_ceiling(
    tmp_path, backend
):
    """The cumulative ceiling binds across commands, not only within one.

    The guard used to read the day's spend once when a gate was built and decide
    the whole command from that reading, so two commands overlapping in time were
    admitted against the same headroom. Reproduced live on BigQuery: a sequential
    pair refused as designed, the same pair issued concurrently both ran, and the
    ledger finished 15.3% over a seeded `session_ceiling`. Nothing looked wrong
    afterwards, because every entry in that ledger was true.

    Here rather than only in the cost-guard suite because a ceiling that reports
    a number which did not bind is a safety regression, not a bug: it is the
    control the published cost claim rests on.
    """

    import threading

    from exmergo_dex_core.config import Budget, DexConfig
    from exmergo_dex_core.connect import new_cost_gate
    from exmergo_dex_core.guards.cost_guard import CostGuardError, utc_day_start

    store = FilesystemStore(tmp_path) if backend == "filesystem" else MemoryStore()
    config = DexConfig(
        connector="bigquery", budget=Budget(ceiling=1_000.0, session_ceiling=1_000.0)
    )
    # Every gate is built before any of them admits, which is what makes this an
    # honest test of the race rather than of thread scheduling: all four read the
    # same empty ledger, and under the old design that reading was the whole basis
    # for every decision that followed.
    gates = [
        new_cost_gate(
            "bigquery", config, store, confirmed=True, command="explore profile"
        )
        for _ in range(4)
    ]
    admitted: list[bool] = []
    ready = threading.Barrier(len(gates))

    def run(gate):
        ready.wait()
        try:
            gate.preflight_command(600.0)
        except CostGuardError:
            return
        try:
            gate.record_billed(500.0, statement="select 1")
            admitted.append(True)
        finally:
            gate.settle()

    threads = [threading.Thread(target=run, args=(g,)) for g in gates]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()

    assert len(admitted) == 1
    settled = store.spend_since(
        utc_day_start(), field="billed_bytes", connector="bigquery"
    )
    assert settled <= 1_000.0


def test_every_shipped_store_can_serialize_the_spend_admission(tmp_path):
    """A ceiling dex cannot enforce has to be one dex reports it cannot enforce.

    Both shipped backends carry the lock, so the CLI and the default library path
    are safe by default rather than safe by documentation. A backend without one
    still runs, and every billed command against it says the cumulative ceiling is
    advisory there, which is the same rule the rest of the guard follows: a
    control that is narrower than it looks is worse than one that is absent.
    """

    from exmergo_dex_core.guards.cost_guard import CostGate
    from exmergo_dex_core.storage import SpendLock

    for store in (FilesystemStore(tmp_path), MemoryStore()):
        assert isinstance(store, SpendLock), type(store).__name__

    def gate(lock):
        return CostGate(
            paradigm=env.Paradigm.BYTES_SCANNED,
            ceiling=10.0,
            session_ceiling=1_000.0,
            session_spent=0.0,
            confirmed=True,
            connector="bigquery",
            record=lambda entry: None,
            lock=lock,
        )

    assert gate(FilesystemStore(tmp_path).spend_lock).warnings() == []
    unguarded = gate(None).warnings()
    assert len(unguarded) == 1 and "spend lock" in unguarded[0]


def test_an_unreachable_spend_ledger_stops_billing_and_nothing_else(
    fake_bq_client, tmp_path, monkeypatch
):
    """Issue #374, measured on a deployment with a network-backed ledger: a store
    outage took down unbilled reads on two hosts while billing correctly failed
    closed.

    Here rather than only in the cost-guard suite because both halves are the
    guarantee, and they pull against each other. Billing must not proceed on a
    day's spend nobody could read, and everything else must not be hostage to a
    number it never consults. A gate is built for every command on a billed
    connector, so the eager constructor read made the second half false: the
    ledger became a single point of failure for commands that cannot spend.
    """

    from exmergo_dex_core import adapters, command_args
    from exmergo_dex_core import config as config_mod
    from exmergo_dex_core import connect as connect_mod
    from exmergo_dex_core.guards.cost_guard import (
        ConfirmationRequiredError,
        LedgerUnreadableError,
    )

    store = FilesystemStore(tmp_path)

    def unreachable(*_args, **_kwargs) -> float:
        raise ConnectionError("the ledger backend is unreachable")

    monkeypatch.setattr(FilesystemStore, "spend_since", unreachable)

    config = config_mod.DexConfig()
    config.budget.ceiling = 500 * 1024 * 1024
    config.budget.session_ceiling = 5 * 1024 * 1024 * 1024

    def gate(command: str):
        return connect_mod.new_cost_gate(
            "bigquery", config, store, confirmed=True, command=command
        )

    # Free work does not consult the day's spend, so it does not inherit the
    # ledger's availability. Building the gate is where that used to break.
    free = gate("explore inventory")
    adapter = adapters.get_adapter(
        "bigquery", project="test-proj", cost_gate=free, client=fake_bq_client
    )
    assert [o.name for o in adapter.list_objects()]
    # And the one free surface that does ask reports the field as unavailable
    # rather than failing the command it is part of.
    assert adapter.capabilities()["budget"]["session_spent_today"] is None
    assert command_args.preflight_cost(adapter).paradigm is env.Paradigm.BYTES_SCANNED

    # Billed work refuses, because the cumulative ceiling is measured against the
    # number that could not be read. A named guard refusal, not a crash.
    billed = adapters.get_adapter(
        "bigquery",
        project="test-proj",
        cost_gate=gate("explore profile"),
        client=fake_bq_client,
    )
    # Charging a statement without having gone through the handshake first must
    # not slip past on a ceiling the session bound dropped out of: the cumulative
    # cap is configured, so it has to bind against a reading or refuse.
    with pytest.raises(LedgerUnreadableError):
        billed.run_query(
            "SELECT COUNT(*) AS n FROM `test-proj`.`shop`.`customers`",
            max_rows=10,
            timeout_seconds=30,
        )

    estimate, per_table = billed.profile_estimate(["test-proj.shop.customers"])
    with pytest.raises(LedgerUnreadableError) as caught:
        command_args.billed_handshake(
            "explore profile", billed, estimate, per_table=per_table
        )
    # Not the confirmable kind: a bigger budget cannot buy through a ceiling that
    # could not be measured, so this must never read as needs_confirmation.
    assert not isinstance(caught.value, ConfirmationRequiredError)
    assert env.reason_for(caught.value) is env.Reason.GUARD
    assert caught.value.cost.paradigm is env.Paradigm.BYTES_SCANNED
    assert all(c.dry_run for c in fake_bq_client.query_calls)
    assert not (tmp_path / ".dex" / "spend.jsonl").exists()


def test_a_scope_flag_cannot_widen_the_committed_allowlist():
    """The source allowlist in .dex/config.yml is a committed cost boundary. A
    per-command flag scopes work inside it and can never reach outside it, on any
    connector."""

    from exmergo_dex_core import config as config_mod
    from exmergo_dex_core.connect import ScopeError, narrow_target

    for connector, field, target in (
        ("bigquery", "datasets", config_mod.BigQueryTarget(datasets=["analytics"])),
        ("databricks", "catalogs", config_mod.DatabricksTarget(catalogs=["raw"])),
        ("postgres", "schemas", config_mod.PostgresTarget(schemas=["public"])),
        (
            "clickhouse",
            "databases",
            config_mod.ClickHouseTarget(databases=["app"]),
        ),
        ("trino", "catalogs", config_mod.TrinoTarget(catalogs=["lake"])),
        (
            "motherduck",
            "schemas",
            config_mod.MotherDuckTarget(database="shopdb", schemas=["main"]),
        ),
    ):
        narrowed = narrow_target(target, connector, [getattr(target, field)[0]])
        assert getattr(narrowed, field) == getattr(target, field)
        with pytest.raises(ScopeError):
            narrow_target(target, connector, ["somewhere_else"])


def test_the_grain_estimate_prices_every_scan_the_grain_run_executes():
    """Family 2: cost is surfaced before any spend, and on this axis that rests
    entirely on one structural claim.

    ``GrainPlan`` promises the estimate and the confirmed run "price and execute
    exactly the same statements", and the only thing making that true is that both
    read the same plan. Nothing asserted it. Every list on the plan is a scan, so
    a list the run iterates and the estimator does not is a table scanned outside
    the number the operator confirmed, and nothing about it would look wrong: the
    handshake still appears, the findings still arrive, the bill is just larger
    than the quote. The plan below carries all three kinds at once so a fourth
    added to one side and not the other fails here rather than on someone's
    invoice.
    """

    from exmergo_dex_core.adapters.base import ColumnMeta, ObjectMeta
    from exmergo_dex_core.cache import Dataset
    from exmergo_dex_core.maintain.drift import GrainPlan, grain_drift, grain_estimate

    columns = ["order_key", "line_number", "shipped_on"]

    class RecordingAdapter:
        name = "stub"
        dialect = "duckdb"

        def __init__(self):
            self.priced: list[str] = []
            self.scanned: list[tuple[str, tuple[str, ...]]] = []

        def query_estimate(self, sql: str) -> float:
            self.priced.append(sql)
            return 1.0

        def table_metadata(self, identifier):
            meta = ObjectMeta(
                identifier=identifier,
                object_type="table",
                schema="s",
                name="line_items",
                row_count=1000,
                byte_size=None,
                column_count=len(columns),
            )
            return meta, [
                ColumnMeta(name=n, data_type="INTEGER", nullable=False, ordinal=i)
                for i, n in enumerate(columns)
            ]

        def exact_distinct_counts(self, identifier, cols):
            self.scanned.append((identifier, tuple(cols)))
            return dict.fromkeys(cols, 1000)

        def distinct_combination_counts(self, identifier, combinations):
            for combo in combinations:
                self.scanned.append((identifier, tuple(combo)))
            return {tuple(c): 1000 for c in combinations}

    dataset = Dataset(identifier="db.s.line_items")
    plan = GrainPlan(
        key_checks=[(dataset, ["order_key"], 1000)],
        fanout_pairs=[],
        composite_checks=[(dataset, [["order_key", "line_number"]], 1000)],
        declared_composite_checks=[(dataset, [["line_number", "shipped_on"]], 1000)],
        notes=[],
    )

    priced_adapter, run_adapter = RecordingAdapter(), RecordingAdapter()
    total, per_table = grain_estimate(priced_adapter, plan)
    grain_drift(run_adapter, plan)

    assert total > 0 and per_table == {"db.s.line_items": total}
    assert run_adapter.scanned, "the plan executed nothing, so this proves nothing"
    priced_text = "\n".join(priced_adapter.priced)
    for identifier, scanned_columns in run_adapter.scanned:
        assert identifier in per_table, (
            f"{identifier} was scanned and never priced: the operator confirmed a "
            "figure that did not include it"
        )
        for column in scanned_columns:
            assert column in priced_text, (
                f"{identifier}.{column} was scanned and no priced statement names "
                "it, so the quote covered fewer columns than the run read"
            )


# --- Family 3: PII flagged, never surfaced -----------------------------------


def test_pii_flag_cannot_carry_an_example_value():
    # Structural guarantee: the flag type has no field for a sample value, so PII
    # can be recorded as (column, category, confidence) but never surfaced.
    assert set(PIIFlag.model_fields) == {"category", "confidence", "refinement"}
    assert "value" not in ColumnProfile.model_fields
    # The one field added since (#647) is a closed vocabulary naming the shape
    # rule that decided, so it cannot hold free text either.
    from exmergo_dex_core.cache import ShapeRefinement

    assert PIIFlag.model_fields["refinement"].annotation == ShapeRefinement | None
    with pytest.raises(ValueError):
        PIIFlag(category="name", confidence=0.6, refinement="Ada Lovelace")


def test_pii_flag_lives_on_the_column_profile():
    col = ColumnProfile(
        name="email", data_type="VARCHAR", pii=PIIFlag(category="email", confidence=0.9)
    )
    assert col.pii is not None and col.pii.category.value == "email"


def test_query_firewall_enforces_pii_flagged_never_surfaced():
    # The flag is not just metadata: any expression that would carry a flagged
    # column's values into the projection is refused, including through
    # aggregates that return values (MIN) and through CTE laundering.
    from exmergo_dex_core.config import QueryLimits
    from exmergo_dex_core.guards.query_firewall import (
        QueryRefusedError,
        inspect_query,
    )

    cache = _firewall_cache()
    for bad in (
        "SELECT email FROM customers",
        "SELECT MIN(email) FROM customers",
        "SELECT * FROM customers",
        "WITH x AS (SELECT email AS e FROM customers) SELECT e FROM x",
    ):
        with pytest.raises(QueryRefusedError):
            inspect_query(bad, cache, QueryLimits())
    # Measuring the flagged column is fine: a statistic is not a value.
    inspect_query("SELECT COUNT(DISTINCT email) FROM customers", cache, QueryLimits())


def test_query_firewall_unnest_reshapes_but_never_smuggles():
    # Every dialect's native FROM-clause unnest idiom is admitted over a clear
    # column, refused when a subquery hides inside, and refused when it would
    # project a flagged column's values: the reshape inherits the taint.
    from exmergo_dex_core.cache import ColumnProfile, Dataset, DexCache
    from exmergo_dex_core.config import QueryLimits
    from exmergo_dex_core.guards.query_firewall import (
        QueryRefusedError,
        inspect_query,
    )

    cache = DexCache(
        datasets=[
            Dataset(
                identifier="db.main.events",
                columns=[
                    ColumnProfile(name="id", data_type="INTEGER"),
                    ColumnProfile(name="doc", data_type="JSON"),
                    ColumnProfile(
                        name="payload",
                        data_type="JSON",
                        pii=PIIFlag(category="email", confidence=0.9),
                    ),
                ],
            )
        ]
    )
    idioms = {
        "bigquery": "FROM events, UNNEST(JSON_KEYS({col})) AS k",
        "snowflake": "FROM events, LATERAL FLATTEN(input => {col}) AS k(k)",
        "databricks": (
            "FROM events LATERAL VIEW EXPLODE(json_object_keys({col})) x AS k"
        ),
        "postgres": "FROM events, jsonb_object_keys({col}) AS k",
        "redshift": "FROM events e, UNPIVOT e.{col} AS v AT k",
        "duckdb": "FROM events, UNNEST(json_keys({col})) AS u(k)",
        # ClickHouse has no lateral join: ARRAY JOIN is the expansion, and it
        # is a Join node rather than a FROM source, so the taint rule reaches
        # it by a different path than every other dialect here.
        "clickhouse": "FROM events ARRAY JOIN JSONExtractKeysAndValuesRaw({col}) AS k",
        # Trino unnests maps and arrays, not JSON, so the document is parsed and
        # cast to one first; the cast is what the per-dialect allowlist admits.
        "trino": (
            "FROM events CROSS JOIN "
            "UNNEST(CAST(json_parse({col}) AS ARRAY(JSON))) AS u(k)"
        ),
    }
    for dialect, idiom in idioms.items():
        allowed = "SELECT k " + idiom.format(col="doc")
        inspect_query(allowed, cache, QueryLimits(), dialect=dialect)
        smuggle = "SELECT k " + idiom.format(col="(SELECT doc FROM events)")  # noqa: S608
        with pytest.raises(QueryRefusedError):
            inspect_query(smuggle, cache, QueryLimits(), dialect=dialect)
        flagged = "SELECT k " + idiom.format(col="payload")
        with pytest.raises(QueryRefusedError):
            inspect_query(flagged, cache, QueryLimits(), dialect=dialect)


def test_query_firewall_never_reads_a_past_version_of_a_table():
    # The cache and its PII verdicts describe each table as it is now. A past
    # snapshot keeps the schema it had then, so SELECT * over one returns a
    # column dropped since and never profiled, and a change stream returns rows
    # the table no longer holds. Every dialect's time-travel spelling is refused,
    # inside a subquery too, while the plain read beside it is admitted.
    from exmergo_dex_core.cache import ColumnProfile, Dataset, DexCache
    from exmergo_dex_core.config import QueryLimits
    from exmergo_dex_core.guards.query_firewall import (
        QueryRefusedError,
        inspect_query,
    )

    cache = DexCache(
        datasets=[
            Dataset(
                identifier="db.main.events",
                columns=[ColumnProfile(name="id", data_type="INTEGER")],
            )
        ]
    )
    spellings = {
        "trino": (
            "FOR VERSION AS OF 3",
            "FOR TIMESTAMP AS OF TIMESTAMP '2026-01-01 00:00:00 UTC'",
        ),
        "databricks": ("VERSION AS OF 3", "TIMESTAMP AS OF '2026-01-01'"),
        "bigquery": ("FOR SYSTEM_TIME AS OF TIMESTAMP '2026-01-01'",),
        "snowflake": (
            "AT(OFFSET => -60)",
            "BEFORE(STATEMENT => '8e5d0ca9-005e-44e6-b858-a8f5b37c5726')",
            "CHANGES(INFORMATION => DEFAULT) AT(OFFSET => -60)",
        ),
        "duckdb": ("AT (VERSION => 3)",),
    }
    for dialect, clauses in spellings.items():
        inspect_query(
            "SELECT id FROM db.main.events", cache, QueryLimits(), dialect=dialect
        )
        for clause in clauses:
            for sql in (
                f"SELECT * FROM db.main.events {clause}",  # noqa: S608
                "SELECT id FROM db.main.events WHERE id IN "  # noqa: S608
                f"(SELECT id FROM db.main.events {clause})",
            ):
                with pytest.raises(QueryRefusedError, match="time travel"):
                    inspect_query(sql, cache, QueryLimits(), dialect=dialect)


def test_firewall_block_threshold_is_a_hard_coded_engine_constant():
    # The threshold is engine policy, not configuration: a config edit must
    # never be able to widen the PII boundary. Its value is load-bearing (every
    # base confidence in the detector sits at or above it, so nothing unblocks
    # without value-shape evidence), so the number itself is pinned here.
    #
    # It is asserted at the guards package, which is where the policy lives, and
    # the firewall reads it from there. That indirection is what keeps the PII
    # gate on a SQL-free surface (the hosted semantic layer screens dimension
    # names) from dragging in a SQL parser: every gate still blocks at one number,
    # but only the surfaces that actually parse SQL depend on the parser.
    from exmergo_dex_core.config import DexConfig
    from exmergo_dex_core.guards import PII_BLOCK_CONFIDENCE

    assert PII_BLOCK_CONFIDENCE == 0.5
    assert not any("threshold" in name for name in DexConfig.model_fields)

    # One threshold, not a copy per surface: the firewall and the semantic PII
    # gate must read the same number, or they can drift apart silently.
    from exmergo_dex_core.explore import semantic
    from exmergo_dex_core.guards import query_firewall

    assert query_firewall.PII_BLOCK_CONFIDENCE == PII_BLOCK_CONFIDENCE
    assert semantic.PII_BLOCK_CONFIDENCE == PII_BLOCK_CONFIDENCE


def test_firewall_threshold_boundary_and_warning_carry_no_values():
    from exmergo_dex_core.cache import ColumnProfile, Dataset, DexCache, PIIFlag
    from exmergo_dex_core.config import QueryLimits
    from exmergo_dex_core.guards.query_firewall import (
        QueryRefusedError,
        inspect_query,
    )

    def cache_at(confidence: float) -> DexCache:
        return DexCache(
            datasets=[
                Dataset(
                    identifier="db.main.region",
                    columns=[
                        ColumnProfile(
                            name="r_name",
                            data_type="VARCHAR",
                            pii=PIIFlag(category="name", confidence=confidence),
                        ),
                    ],
                )
            ]
        )

    with pytest.raises(QueryRefusedError):
        inspect_query("SELECT r_name FROM region", cache_at(0.5), QueryLimits())

    inspected = inspect_query(
        "SELECT r_name FROM region", cache_at(0.49), QueryLimits()
    )
    (warning,) = inspected.warnings
    # The warning is built from the column name, category, and numbers only:
    # nothing shaped like a cell value can appear in it by construction.
    assert "region.r_name" in warning and "(name)" in warning
    assert "AFRICA" not in warning and "@" not in warning


def test_pii_refusal_s_suggested_override_carries_no_value():
    # Issue #217: the refusal now names the exact pii_overrides entry that
    # would clear the column. That entry is built from the dataset identifier,
    # the column name, and the category only, the same structural guarantee
    # PIIFlag itself makes (no value field exists anywhere to leak one).
    from exmergo_dex_core.cache import ColumnProfile, Dataset, DexCache, PIIFlag
    from exmergo_dex_core.config import QueryLimits
    from exmergo_dex_core.guards.query_firewall import (
        QueryRefusedError,
        inspect_query,
    )

    cache = DexCache(
        datasets=[
            Dataset(
                identifier="db.main.region",
                columns=[
                    ColumnProfile(
                        name="r_name",
                        data_type="VARCHAR",
                        pii=PIIFlag(category="name", confidence=0.9),
                    ),
                ],
            )
        ]
    )
    with pytest.raises(QueryRefusedError) as excinfo:
        inspect_query("SELECT r_name FROM region", cache, QueryLimits())
    message = str(excinfo.value)
    assert "column: db.main.region.r_name" in message
    assert "AFRICA" not in message and "@" not in message


def test_a_seed_s_pii_refusal_fires_before_any_diff_is_built(dbt_project_dir: Path):
    """A seed is the first edit kind that puts **values** into a reviewable diff,
    and a diff goes into git and stays there.

    Two things have to hold, and only one of them is the refusal. The other is
    its position: ``plan`` validates every edit before it builds a single diff,
    because the envelope sanitizer walks ``data`` and never ``diffs``. If the
    order were the other way round, a refused seed's values would already be in
    the diff list, and from there in the transcript. So this asserts the
    ordering, not just the outcome: nothing was stored, nothing was written, and
    the message that comes back carries the column name and never a value.
    """

    from exmergo_dex_core import transform
    from exmergo_dex_core.transform.validate import EditValidationError

    store = FilesystemStore(dbt_project_dir.parent)
    a_person = "someone@example.com"
    with pytest.raises(EditValidationError) as excinfo:
        transform.plan(
            "a lookup built from customer data",
            [
                transform.PlanEdit(
                    path="seeds/contacts.csv",
                    kind=transform.EditKind.SEED_CSV,
                    new_content=f"id,email\n1,{a_person}\n",
                )
            ],
            dbt_project_dir,
            repo_root=dbt_project_dir.parent,
            store=store,
        )
    message = str(excinfo.value)
    assert "'email' looks like email" in message
    assert a_person not in message
    # Nothing was stored (the plan never got made) and nothing was written.
    assert store.list_plans() == []
    assert not (dbt_project_dir / "seeds" / "contacts.csv").exists()


def test_the_reference_index_reads_a_seed_s_header_and_never_its_rows(
    dbt_project_dir: Path,
):
    """A seed is project data, and the index walks every file in the project.

    The header names columns, which is what a reference index is for. The rows
    below it are values, and values never enter agent context. This is the one
    place in the read path where "scan every file" meets "a seed holds data", so
    the boundary is asserted here rather than left to the scanner's good manners.
    """

    from exmergo_dex_core.dbt_project import load
    from exmergo_dex_core.references import ReferenceIndex

    (dbt_project_dir / "seeds").mkdir(parents=True, exist_ok=True)
    a_person = "someone@example.com"
    (dbt_project_dir / "seeds" / "contacts.csv").write_text(
        f"id,email\n1,{a_person}\n2,other@example.com\n", encoding="utf-8"
    )
    index = ReferenceIndex(load(dbt_project_dir))

    header, _limits = index.references_to("email", "column")
    assert ("seeds/contacts.csv", "seed_header") in {
        (hit.path, hit.form) for hit in header
    }
    indexed = {
        reference.name
        for references in index._by_name.values()
        for reference in references
    }
    assert a_person not in indexed
    assert not any(name and "@example.com" in name for name in indexed)


def test_the_reference_index_reports_names_and_never_a_column_value(
    dbt_project_dir: Path, tmp_path: Path, capsys
):
    """Every occurrence carries a path, a line and a form, and no content.

    The command answers "where", so a line number is the whole payload it owes.
    Echoing the matching source line back would be a small convenience and a
    standing leak, because the line that names a column is routinely the line
    that also carries a literal.
    """

    from exmergo_dex_core.cli import main

    (dbt_project_dir / "models" / "staging" / "stg_secrets.sql").write_text(
        "select 'hunter2' as token, id from {{ ref('stg_customers') }}\n",
        encoding="utf-8",
    )
    assert main(["--repo-root", str(tmp_path), "transform", "references", "id"]) == 0
    payload = capsys.readouterr().out
    assert "hunter2" not in payload
    occurrences = [
        occurrence
        for target in json.loads(payload)["data"]["targets"]
        for file_entry in target["files"]
        for occurrence in file_entry["occurrences"]
    ]
    assert occurrences
    assert all(
        set(occurrence) <= {"line", "form", "resolution", "note"}
        for occurrence in occurrences
    )


def test_propagation_writes_nothing_to_the_project_before_apply(
    dbt_project_dir: Path, tmp_path: Path, capsys
):
    """Propose-don't-impose, on the one path where dex authors the content itself.

    `transform rename` is the first verb where the engine writes the SQL rather
    than validating what an agent wrote, so the guarantee that nothing reaches the
    project until `apply` is asserted here rather than inherited from the plan
    store's good behaviour.
    """

    from exmergo_dex_core.cli import main

    model = dbt_project_dir / "models" / "staging" / "stg_customers.sql"
    schema = dbt_project_dir / "models" / "staging" / "schema.yml"
    before = (model.read_text(), schema.read_text())

    assert (
        main(
            [
                "--repo-root",
                str(tmp_path),
                "transform",
                "rename",
                "column",
                "stg_customers.id",
                "customer_id",
            ]
        )
        == 0
    )
    envelope = json.loads(capsys.readouterr().out)

    assert envelope["status"] == "ok"
    assert envelope["data"]["plan_id"]
    assert envelope["diffs"]
    assert (model.read_text(), schema.read_text()) == before


def test_propagation_never_proposes_an_edit_inside_an_installed_package(
    dbt_project_dir: Path, tmp_path: Path, capsys
):
    """dex reads packages and does not write them.

    The reference index scans `dbt_packages/` on purpose, because a package that
    ships a model the project shadows is a reference on both sides. That makes an
    installed package reachable from the same walk that builds edits, so the write
    boundary is asserted rather than assumed.
    """

    from exmergo_dex_core.cli import main

    # Declared as well as installed, which is what `dbt deps` leaves behind:
    # dbt 1.12 refuses to parse a project whose `dbt_packages/` holds a package
    # its `packages.yml` does not name, so an undeclared one is not a state a
    # real project can be in. Parsing checks the count and never resolves the
    # entry, so a hub-shaped declaration needs no network.
    (dbt_project_dir / "packages.yml").write_text(
        "packages:\n  - package: exmergo/utils\n    version: 1.0.0\n",
        encoding="utf-8",
    )
    package = dbt_project_dir / "dbt_packages" / "utils"
    (package / "models").mkdir(parents=True)
    (package / "dbt_project.yml").write_text(
        'name: utils\nversion: "1.0.0"\nprofile: utils\n', encoding="utf-8"
    )
    (package / "models" / "packaged.sql").write_text(
        "select 1 as id\n", encoding="utf-8"
    )
    packaged_before = (package / "models" / "packaged.sql").read_text()

    rc = main(
        [
            "--repo-root",
            str(tmp_path),
            "transform",
            "rename",
            "column",
            "stg_customers.id",
            "customer_id",
        ]
    )
    envelope = json.loads(capsys.readouterr().out)

    assert rc == 0
    assert not any(
        path.startswith("dbt_packages/") for path in envelope["data"]["paths"]
    )
    assert (package / "models" / "packaged.sql").read_text() == packaged_before


def test_propagation_refuses_rather_than_partially_applying(
    dbt_project_dir: Path, tmp_path: Path, capsys
):
    """The rule the whole propagation surface rests on.

    `transform references` may answer "here is what I found, and here is why I
    might be missing something", because a person reads that and compensates. A
    generated plan cannot, because it will be applied. So a reference dex could
    not resolve refuses the plan outright, and nothing is stored.

    Deliberately stricter than the delete guard, which warns on the same input:
    a dangling dynamic ref left by a delete is unsatisfiable, and one in a
    rename's path is fixable by hand.
    """

    from exmergo_dex_core.cli import main

    (dbt_project_dir / "models" / "staging" / "stg_dynamic.sql").write_text(
        "select * from {{ ref(var('which')) }}\n", encoding="utf-8"
    )

    rc = main(
        [
            "--repo-root",
            str(tmp_path),
            "transform",
            "rename",
            "model",
            "stg_customers",
            "stg_people",
        ]
    )
    envelope = json.loads(capsys.readouterr().out)

    assert rc != 0
    assert envelope["status"] == "error"
    assert "stg_dynamic.sql:1" in json.dumps(envelope["errors"])
    assert FilesystemStore(tmp_path).list_plans() == []
    assert (dbt_project_dir / "models" / "staging" / "stg_customers.sql").exists()


def test_propagation_and_placement_open_no_connection(
    dbt_project_dir: Path, tmp_path: Path, capsys, monkeypatch
):
    """Both verbs are repo-only, whatever the repo is configured to bill against.

    They rewrite files and read a `ref()` graph, and neither needs a warehouse.
    A connector opened here would price nothing and still authenticate, which is
    the quiet version of the failure the cost handshake exists to make loud.
    """

    from exmergo_dex_core.cli import main
    from exmergo_dex_core.config import DexConfig, save_config
    from exmergo_dex_core.engine import DexEngine

    monkeypatch.setattr(
        DexEngine,
        "_adapter",
        lambda *a, **k: pytest.fail("a propagation command opened a connection"),
    )
    for connector in ("bigquery", "snowflake", "databricks", "duckdb"):
        save_config(DexConfig(connector=connector), tmp_path)
        assert (
            main(
                [
                    "--repo-root",
                    str(tmp_path),
                    "transform",
                    "rename",
                    "column",
                    "stg_customers.id",
                    f"id_{connector}",
                ]
            )
            == 0
        )
        assert json.loads(capsys.readouterr().out)["status"] == "ok"


def test_the_reference_index_opens_no_connection_on_any_connector(
    dbt_project_dir: Path, tmp_path: Path, capsys, monkeypatch
):
    """Repo-only means repo-only, whatever the repo is configured to bill against.

    The command is advertised as free on every connector. A connector that got
    opened here would price nothing and still authenticate, which is the quiet
    version of the failure the cost handshake exists to make loud.
    """

    from exmergo_dex_core.cli import main
    from exmergo_dex_core.config import DexConfig, save_config
    from exmergo_dex_core.engine import DexEngine

    monkeypatch.setattr(
        DexEngine,
        "_adapter",
        lambda *a, **k: pytest.fail("`transform references` opened a connection"),
    )
    for connector in ("bigquery", "snowflake", "databricks", "redshift", "duckdb"):
        save_config(DexConfig(connector=connector), tmp_path)
        assert (
            main(["--repo-root", str(tmp_path), "transform", "references", "id"]) == 0
        )
        envelope = json.loads(capsys.readouterr().out)
        assert envelope["status"] == "ok"
        assert envelope["cost"]["estimate"] is None


def test_a_refused_seed_never_reaches_a_dbt_subprocess(
    dbt_project_dir: Path, tmp_path: Path, monkeypatch, capsys
):
    """The PII gate runs before the parse, not after it.

    `transform plan` hands snapshots, seeds and the config kinds to dbt's own
    parser before it stores anything, and that parser reads a *copy of the
    project with the edit written into it*. Parsing first would put a refused
    seed's values on disk and through a subprocess before the gate ever fired,
    which is the same failure the profiles secret-guard is ordered against.

    Found by dogfooding, not by the suite: every unit test called the validator
    directly and so could not see what the command layer did first.
    """

    import importlib
    import json as _json

    from exmergo_dex_core.cli import main

    build_mod = importlib.import_module("exmergo_dex_core.transform.build")

    def refuse_to_run(*args, **kwargs):
        raise AssertionError("dbt was handed the seed before it was refused")

    monkeypatch.setattr(build_mod, "shadow_parse", refuse_to_run)

    payload = tmp_path / "edits.json"
    payload.write_text(
        _json.dumps(
            {
                "edits": [
                    {
                        "path": "seeds/contacts.csv",
                        "kind": "seed_csv",
                        "content": "id,email\n1,someone@example.com\n",
                    }
                ]
            }
        ),
        encoding="utf-8",
    )
    rc = main(
        [
            "--repo-root",
            str(tmp_path),
            "transform",
            "plan",
            "a lookup built from customer data",
            "--edits-file",
            str(payload),
        ]
    )
    envelope = _json.loads(capsys.readouterr().out)
    assert rc != 0
    assert "'email' looks like email" in envelope["errors"][0]
    assert "someone@example.com" not in _json.dumps(envelope)


def test_a_seed_over_the_size_cap_refuses_rather_than_writes(dbt_project_dir: Path):
    # The other half of "a seed is data entering git": a multi-megabyte CSV is
    # unreadable in review, which is the one thing a reviewable diff is for.
    from exmergo_dex_core import transform
    from exmergo_dex_core.transform.validate import MAX_SEED_ROWS, EditValidationError

    store = FilesystemStore(dbt_project_dir.parent)
    with pytest.raises(EditValidationError, match="row cap"):
        transform.plan(
            "far too much data",
            [
                transform.PlanEdit(
                    path="seeds/big.csv",
                    kind=transform.EditKind.SEED_CSV,
                    new_content="code\n" + "x\n" * (MAX_SEED_ROWS + 1),
                )
            ],
            dbt_project_dir,
            repo_root=dbt_project_dir.parent,
            store=store,
        )
    assert store.list_plans() == []
    assert not (dbt_project_dir / "seeds" / "big.csv").exists()


def test_pii_override_is_config_only_and_survives_reprofiling(tmp_path: Path):
    # A hand-edit to the cache is overwritten by the next profile; only the
    # committed config entry durably clears a reviewed column, and the clear is
    # recorded on the profile as an audit trail.
    duckdb = pytest.importorskip("duckdb")
    from exmergo_dex_core.adapters.duckdb import DuckDBAdapter
    from exmergo_dex_core.explore.profile import profile

    path = tmp_path / "override.duckdb"
    conn = duckdb.connect(str(path))
    conn.execute("CREATE TABLE region (r_name VARCHAR)")
    conn.execute("INSERT INTO region VALUES ('AFRICA')")
    conn.close()

    adapter = DuckDBAdapter(path)
    try:
        (without,) = profile(adapter, ["override.main.region"])
        (with_override,) = profile(
            adapter,
            ["override.main.region"],
            pii_overrides={"override.main.region.r_name"},
        )
    finally:
        adapter.close()

    assert without.columns[0].pii is not None, "no override: the flag stands"
    assert with_override.columns[0].pii is None
    assert with_override.columns[0].pii_overridden is not None, "the audit trail"


def test_an_on_demand_profile_is_a_real_profile_not_a_shortcut(tmp_path: Path):
    """Profiling on demand must not become a hole in the PII policy.

    The firewall may proceed on an object nobody profiled only because dex
    profiles it first, so the whole guarantee rests on that profile being the one
    a deliberate `explore profile` would have written. Two things are asserted:
    the flags block exactly as they do on a hand-profiled cache, and the cached
    result is indistinguishable from the deliberate one for the columns and flags
    the guard reads.
    """

    duckdb = pytest.importorskip("duckdb")
    from exmergo_dex_core.config import DexConfig
    from exmergo_dex_core.engine import DexEngine
    from exmergo_dex_core.guards.query_firewall import QueryRefusedError
    from exmergo_dex_core.storage import FilesystemStore

    path = tmp_path / "wh.duckdb"
    conn = duckdb.connect(str(path))
    conn.execute("CREATE TABLE people (id INTEGER, email VARCHAR)")
    conn.execute("INSERT INTO people VALUES (1, 'a@example.com')")
    conn.close()

    implicit_root = tmp_path / "implicit"
    implicit_root.mkdir()
    config = DexConfig(connector="duckdb")
    with DexEngine(
        connector="duckdb",
        path=str(path),
        config=config,
        store=FilesystemStore(implicit_root),
    ) as engine:
        # Never mapped, never profiled: the object is reached for the first time
        # by a query, and the flag it has never seen still blocks.
        with pytest.raises(QueryRefusedError):
            engine.query("SELECT email FROM people")
        engine.query("SELECT COUNT(*) AS n FROM people")

    deliberate_root = tmp_path / "deliberate"
    deliberate_root.mkdir()
    with DexEngine(
        connector="duckdb",
        path=str(path),
        config=config,
        store=FilesystemStore(deliberate_root),
    ) as engine:
        engine.profile("wh.main.people")

    def flags(root: Path):
        cache = FilesystemStore(root).load_cache()
        (dataset,) = [d for d in cache.datasets if d.identifier == "wh.main.people"]
        return [
            (c.name, c.data_type, c.pii.category if c.pii else None)
            for c in dataset.columns
        ]

    assert flags(implicit_root) == flags(deliberate_root)
    assert any(category is not None for _n, _t, category in flags(implicit_root))


def test_an_implicit_profile_cannot_be_reached_unconfirmed_or_over_ceiling(
    fake_bq_client, monkeypatch, tmp_path: Path
):
    """The scan dex runs on the caller's behalf is still a scan, so the whole
    cost lifecycle binds on it: an unconfirmed run executes nothing, an
    over-ceiling estimate refuses and confirmation cannot override it, and the
    quoted number covers the profile as well as the query rather than the query
    alone."""

    from exmergo_dex_core.config import DexConfig
    from exmergo_dex_core.engine import DexEngine
    from exmergo_dex_core.guards.cost_guard import (
        ConfirmationRequiredError,
        OverCeilingError,
    )
    from exmergo_dex_core.storage import FilesystemStore

    sql = "SELECT COUNT(*) AS n FROM `test-proj`.`shop`.`customers`"

    def run(*, ceiling, confirmed):
        monkeypatch.setattr(
            DexEngine,
            "_adapter",
            lambda self, command=None, **kw: _bq_adapter(
                fake_bq_client, ceiling=ceiling, confirmed=confirmed
            ),
        )
        engine = DexEngine(
            connector="bigquery",
            repo_root=str(tmp_path),
            store=FilesystemStore(tmp_path),
            config=DexConfig(connector="bigquery"),
        )
        return engine.query(sql)

    # Nothing is cached, so answering this means profiling first. Unconfirmed,
    # that ask is raised before anything executes, and the number it carries
    # covers the profile as well as the query.
    with pytest.raises(ConfirmationRequiredError) as caught:
        run(ceiling=None, confirmed=False)
    assert caught.value.cost.estimate > 10 * 1024 * 1024
    assert all(call.dry_run for call in fake_bq_client.query_calls)

    # And confirmation cannot buy through a ceiling the combined work exceeds.
    with pytest.raises(OverCeilingError):
        run(ceiling=1_000, confirmed=True)
    assert all(call.dry_run for call in fake_bq_client.query_calls)


def test_the_er_diagram_marks_pii_and_carries_no_column_value():
    """A rendered diagram is the most shareable artifact dex produces: it gets
    pasted into issues, committed, and dropped into chat, where none of the
    envelope's context travels with it. So the rule that holds for the envelope
    has to hold here in its strictest form. The cache retains min/max for every
    safe column, and the renderer must never reach for them; the PII flag is
    (category, confidence) and IS drawn, because flagged-not-hidden is the
    posture and a diagram that quietly omitted a sensitive column would be
    hiding rather than flagging.
    """

    from exmergo_dex_core.cache import (
        Dataset,
        DexCache,
        KeyEvidence,
        PIICategory,
        Relationship,
    )
    from exmergo_dex_core.explore.diagram import render_er_mermaid

    customers = Dataset(
        identifier="shop.main.customers",
        columns=[
            ColumnProfile(
                name="customer_id",
                data_type="INTEGER",
                is_unique=True,
                min_value=1,
                max_value=987654,
            ),
            ColumnProfile(
                name="email",
                data_type="VARCHAR",
                min_value="aaron@example.com",
                max_value="zoe@example.com",
                pii=PIIFlag(category=PIICategory.EMAIL, confidence=0.95),
            ),
            ColumnProfile(
                name="ssn",
                data_type="VARCHAR",
                pii=PIIFlag(category=PIICategory.GOVERNMENT_ID, confidence=0.9),
            ),
        ],
        candidate_keys=[["customer_id"]],
        grain=["customer_id"],
        # A key reason is prose, so it is the one new place a value could get
        # spliced in by a later change. The diagram must not read this field at
        # all, and asserting it here is what confines it to `explore profile`
        # by test rather than by accident: `notable_columns` is shared with the
        # renderer and is one line away from consulting it.
        key_evidence=[
            KeyEvidence(
                columns=["customer_id"],
                status="reported",
                reason="customer_id is unique and non-null, aaron@example.com",
            )
        ],
    )
    orders = Dataset(
        identifier="shop.main.orders",
        columns=[
            ColumnProfile(name="order_id", data_type="INTEGER", is_unique=True),
            ColumnProfile(name="customer_id", data_type="INTEGER"),
        ],
    )
    cache = DexCache(
        datasets=[customers, orders],
        relationships=[
            Relationship(
                from_dataset="shop.main.orders",
                from_columns=["customer_id"],
                to_dataset="shop.main.customers",
                to_columns=["customer_id"],
            )
        ],
    )

    for mermaid in (
        render_er_mermaid(cache).mermaid,
        render_er_mermaid(cache, full=True).mermaid,
    ):
        for value in ("987654", "aaron@example.com", "zoe@example.com"):
            assert value not in mermaid, "a column value reached the diagram"
        assert "pii:email 0.95" in mermaid
        assert "pii:government_id 0.90" in mermaid


def test_profile_key_evidence_and_notes_carry_counts_not_values():
    """Where the line between a measurement and a value falls, stated in a test
    rather than left to a reviewer's judgement.

    A value is a datum read out of a row and rendered as itself: a min, a max,
    a value domain entry, an address, an id. A count, a distinct count, a ratio
    and the number of rows that would have to go for a column to be unique are
    measurements *over* rows, and they are the currency this whole guardrail is
    denominated in. So the test forbids the first and **requires** the second:
    a version that reported no numbers would pass a forbid-only assertion while
    being useless.

    Scoped to `data_quality` and `key_evidence` deliberately, not to the whole
    payload. A profile legitimately carries min/max and a value domain for safe
    columns, so a blanket "no sentinel anywhere" assertion would be wrong here
    in a way it is not wrong for the diagram and the map.
    """

    from exmergo_dex_core.cache import (
        Dataset,
        KeyEvidence,
        ValueCount,
        ValueDomain,
    )
    from exmergo_dex_core.explore.relationships import data_quality_notes, key_evidence
    from exmergo_dex_core.explore.results import _profile_dataset_payload

    # Nothing here could hold a value, and the pinned field set is what makes
    # that a fact rather than a claim about today's code.
    assert set(KeyEvidence.model_fields) == {"columns", "status", "reason"}

    orders = Dataset(
        identifier="shop.main.orders",
        row_count=2037,
        columns=[
            ColumnProfile(
                name="order_id",
                data_type="BIGINT",
                distinct_count=1927,
                distinct_count_exact=True,
                is_unique=False,
                null_fraction=0.0,
                min_value=1,
                max_value=987654,
            ),
            ColumnProfile(
                name="tier",
                data_type="VARCHAR",
                distinct_count=2,
                value_domain=ValueDomain(
                    values=[ValueCount(value="platinum", count=3)]
                ),
            ),
        ],
    )
    orders.key_evidence = key_evidence(orders)
    orders.data_quality = data_quality_notes(orders)

    payload = _profile_dataset_payload(orders, show_all_columns=True)
    notes = " ".join(payload["data_quality"])
    reasons = " ".join(e["reason"] for e in payload["key_evidence"])

    for value in ("987654", "platinum"):
        assert value not in notes, "a column value reached a data-quality note"
        assert value not in reasons, "a column value reached a key reason"

    # The positive half: the measurements a caller acts on are all present.
    assert "1927 distinct over 2037 rows" in notes
    assert "110 rows would have to be removed" in notes
    assert "94.6% of rows" in notes


def test_the_map_payload_marks_pii_and_carries_no_column_value():
    """`explore map` returns findings rather than a receipt (issue #202), which
    puts profile content into the envelope for the first time. The rule the
    diagram obeys has to hold here for the same reason and in the same strict
    form: the cache retains min/max and a value domain for every column that
    earned one, and this payload must never reach for them. The PII flag IS
    reported, because flagged-not-hidden is the posture, and it is (category,
    confidence) as it is everywhere.
    """

    import json as _json

    from exmergo_dex_core.cache import (
        Dataset,
        DexCache,
        KeyEvidence,
        PIICategory,
        Relationship,
        ValueCount,
        ValueDomain,
    )
    from exmergo_dex_core.explore.summary import summarize_map

    customers = Dataset(
        identifier="shop.main.customers",
        columns=[
            ColumnProfile(
                name="customer_id",
                data_type="INTEGER",
                is_unique=True,
                min_value=1,
                max_value=987654,
            ),
            ColumnProfile(
                name="email",
                data_type="VARCHAR",
                min_value="aaron@example.com",
                max_value="zoe@example.com",
                pii=PIIFlag(category=PIICategory.EMAIL, confidence=0.95),
            ),
            ColumnProfile(
                name="tier",
                data_type="VARCHAR",
                value_domain=ValueDomain(
                    values=[ValueCount(value="platinum", count=3)]
                ),
            ),
        ],
        candidate_keys=[["customer_id"]],
        grain=["customer_id"],
        # As in the diagram test: a key reason is prose, and this payload must
        # not reach for it. `columns_with_findings` and `notable_columns` are
        # both shared with this command and both one line from consulting it.
        key_evidence=[
            KeyEvidence(
                columns=["customer_id"],
                status="reported",
                reason="customer_id is unique and non-null, aaron@example.com",
            )
        ],
    )
    orders = Dataset(
        identifier="shop.main.orders",
        columns=[
            ColumnProfile(name="order_id", data_type="INTEGER", is_unique=True),
            ColumnProfile(name="customer_id", data_type="INTEGER"),
        ],
    )
    cache = DexCache(
        datasets=[customers, orders],
        relationships=[
            Relationship(
                from_dataset="shop.main.orders",
                from_columns=["customer_id"],
                to_dataset="shop.main.customers",
                to_columns=["customer_id"],
            )
        ],
    )

    for detail in (False, True):
        view = summarize_map(cache, detail=detail)
        blob = _json.dumps(
            [o.model_dump(mode="json") for o in view.objects], sort_keys=True
        )
        for value in ("987654", "aaron@example.com", "zoe@example.com", "platinum"):
            assert value not in blob, "a column value reached the map payload"
        for key in ("min_value", "max_value", "value_domain"):
            assert key not in blob
        flagged = next(c for o in view.objects for c in o.columns if c.name == "email")
        assert flagged.pii is not None
        assert set(flagged.pii.model_dump()) == {"category", "confidence"}


# --- Family 4: propose-don't-impose ------------------------------------------


def test_changes_are_diffs_not_silent_writes(dbt_project_dir: Path):
    from exmergo_dex_core import transform

    new_model = dbt_project_dir / "models" / "staging" / "stg_new.sql"
    edits = [
        transform.PlanEdit(
            path="models/staging/stg_new.sql",
            kind=transform.EditKind.MODEL_SQL,
            new_content="select 1 as id\n",
        )
    ]
    _plan, diffs, _warnings = transform.plan(
        "add stg_new",
        edits,
        dbt_project_dir,
        repo_root=dbt_project_dir.parent,
        store=FilesystemStore(dbt_project_dir.parent),
    )
    # Planning returns reviewable diffs and touches nothing in the project.
    assert diffs and diffs[0]["unified"]
    assert not new_model.exists()


def test_a_mutant_is_never_written_into_the_project(dbt_project_dir: Path, monkeypatch):
    """Mutation coverage deliberately produces broken SQL, so where that SQL is
    allowed to exist is the whole safety question.

    Every mutant lives in a throwaway copy and dies with it. The project keeps
    the bytes it had, and no file anywhere under it carries a mutated statement,
    including after a run that was interrupted partway.
    """

    from exmergo_dex_core.transform import commands as transform_commands

    model = dbt_project_dir / "models" / "staging" / "fct.sql"
    model.write_text(
        "select id, amount from {{ ref('stg_customers') }} where amount > 1\n",
        encoding="utf-8",
    )
    before = {
        path: path.read_bytes()
        for path in dbt_project_dir.rglob("*")
        if path.is_file() and "target" not in path.parts
    }

    build_module = importlib.import_module("exmergo_dex_core.transform.build")
    seen_mutants: list[str] = []
    seen_comparison: list[str] = []

    def fake_runner(timeout, cwd, env=None):
        def run(argv):
            shadow = Path(argv[argv.index("--project-dir") + 1])
            mutant = shadow / "models" / "staging" / "fct.sql"
            if mutant.is_file():
                seen_mutants.append(mutant.read_text())
            seen_comparison.extend(
                path.name for path in shadow.rglob("dex_mutation_*.sql")
            )
            target_path = Path(argv[argv.index("--target-path") + 1])
            target_path.mkdir(parents=True, exist_ok=True)
            (target_path / "manifest.json").write_text(
                json.dumps(
                    {
                        "metadata": {"project_name": "dex_test"},
                        "nodes": {
                            "model.dex_test.fct": {
                                "name": "fct",
                                "unique_id": "model.dex_test.fct",
                                "package_name": "dex_test",
                                "language": "sql",
                                "config": {"materialized": "ephemeral"},
                                "depends_on": {"nodes": []},
                                "compiled_code": (
                                    "select id, amount from raw where amount > 1"
                                ),
                            },
                            "test.dex_test.not_null_fct_id.abc": {
                                "name": "not_null_fct_id",
                                "unique_id": "test.dex_test.not_null_fct_id.abc",
                                "resource_type": "test",
                                "attached_node": "model.dex_test.fct",
                                "depends_on": {"nodes": ["model.dex_test.fct"]},
                            },
                        },
                        "unit_tests": {},
                    }
                )
            )
            if argv[1] == "test":
                (target_path / "run_results.json").write_text(
                    json.dumps(
                        {
                            "results": [
                                {
                                    "unique_id": "test.dex_test.not_null_fct_id.abc",
                                    "status": "pass",
                                    "execution_time": 0.0,
                                }
                            ]
                        }
                    )
                )
            return subprocess.CompletedProcess(
                args=argv, returncode=0, stdout="", stderr=""
            )

        return run

    monkeypatch.setattr(build_module, "_default_runner", fake_runner)
    monkeypatch.setattr(
        importlib.import_module("exmergo_dex_core.transform.dev_target"),
        "check",
        lambda *a, **k: [],
    )
    engine = DexEngine(
        connector="duckdb",
        repo_root=str(dbt_project_dir.parent),
        store=FilesystemStore(dbt_project_dir.parent),
        config=DexConfig(
            connector="duckdb", dbt_target="dev", dbt_project_dir=dbt_project_dir.name
        ),
    )
    transform_commands.test_mutations(engine, "fct")

    # The mutants were real and they were written somewhere other than here.
    assert any(">=" in text for text in seen_mutants)
    for path, content in before.items():
        assert path.read_bytes() == content, f"{path} changed"
    assert model.read_text() == (
        "select id, amount from {{ ref('stg_customers') }} where amount > 1\n"
    )
    # So were the unmutated twin and the comparison the equivalence check adds:
    # present in the copy, absent from the project.
    assert "dex_mutation_baseline.sql" in seen_comparison
    assert "dex_mutation_equivalence.sql" in seen_comparison
    assert not list(dbt_project_dir.rglob("dex_mutation_*"))


def test_a_house_convention_warns_and_never_imposes(dbt_project_dir: Path):
    """The one plan-time check that judges style rather than fact.

    Its whole design rests on staying advisory: it reads a convention nobody
    declared, out of models the caller did not necessarily write, and a check
    like that turning into a refusal would be dex imposing a house rule it
    inferred. So it warns, the plan stores, the project is untouched, and it
    opens no connection to reach any of that conclusion.
    """

    from exmergo_dex_core import transform

    marts = dbt_project_dir / "models" / "marts"
    marts.mkdir(parents=True)
    for name, select in (
        ("dim_products", "select product_id, brand_id, brand_name"),
        ("dim_stores", "select store_id, region_id, region_name"),
        ("dim_users", "select user_id, country_id, country_name"),
        ("dim_suppliers", "select supplier_id, supplier_name"),
    ):
        (marts / f"{name}.sql").write_text(
            f"{select} from {{{{ ref('stg_{name[4:]}') }}}}\n", encoding="utf-8"
        )
    authored = marts / "dim_orders.sql"

    engine = DexEngine(
        repo_root=str(dbt_project_dir.parent),
        store=FilesystemStore(dbt_project_dir.parent),
        config=DexConfig(connector="duckdb"),
    )
    with engine:
        result = engine.plan(
            "add dim_orders",
            edits=[
                transform.PlanEdit(
                    path="models/marts/dim_orders.sql",
                    kind=transform.EditKind.MODEL_SQL,
                    new_content=(
                        "select order_id, supplier_id, status "
                        "from {{ ref('stg_orders') }}\n"
                    ),
                )
            ],
        )
        # No connection was opened to reach a judgment about naming.
        assert engine._adapter_instance is None

    assert result.plan_id
    assert any("supplier_id" in w for w in result.warnings), result.warnings
    assert not authored.exists()


def _attribution_repo(dbt_project_dir: Path, duckdb_file: Path, model_sql: str) -> Path:
    """A project whose one model reads a real warehouse table, cache and all.

    Row-population attribution is the only plan-time check that reaches the
    warehouse, so the spine exercises it against the real engine rather than a
    stand-in: a real cache, the real firewall, the real adapter.
    """

    repo = dbt_project_dir.parent
    (dbt_project_dir / "models" / "staging" / "sources.yml").write_text(
        "version: 2\nsources:\n  - name: raw\n    tables:\n"
        "      - name: customers\n      - name: orders\n",
        encoding="utf-8",
    )
    (dbt_project_dir / "models" / "staging" / "stg_orders.sql").write_text(
        model_sql, encoding="utf-8"
    )
    with DexEngine(
        connector="duckdb",
        path=str(duckdb_file),
        repo_root=str(repo),
        store=FilesystemStore(repo),
        config=DexConfig(connector="duckdb"),
    ) as engine:
        engine.map(full=True)
    return repo


_PRIOR_STG_ORDERS = "select * from {{ source('raw', 'customers') }}\nwhere id > 0\n"


def _attribute(repo: Path, duckdb_file: Path, authored: str):
    from exmergo_dex_core import transform

    with DexEngine(
        connector="duckdb",
        path=str(duckdb_file),
        repo_root=str(repo),
        store=FilesystemStore(repo),
        config=DexConfig(connector="duckdb"),
    ) as engine:
        return engine.plan(
            "edit the filter",
            edits=[
                transform.PlanEdit(
                    path="models/staging/stg_orders.sql",
                    kind=transform.EditKind.MODEL_SQL,
                    new_content=authored,
                )
            ],
        )


def test_row_attribution_measures_and_still_writes_nothing(
    dbt_project_dir: Path, duckdb_file: Path
):
    """Attribution runs statements against the warehouse. It must remain a
    reader: the plan is still a proposal and the project is still untouched."""

    repo = _attribution_repo(dbt_project_dir, duckdb_file, _PRIOR_STG_ORDERS)
    model = dbt_project_dir / "models" / "staging" / "stg_orders.sql"
    before = model.read_text()

    result = _attribute(
        repo,
        duckdb_file,
        "select * from {{ source('raw', 'customers') }}\nwhere id > 1\n",
    )
    measured = [c for c in result.row_attribution[0]["changes"] if c["attributed"]]
    assert measured and all(c["delta"] is not None for c in measured)
    # Propose-don't-impose survives a check that reaches the warehouse.
    assert model.read_text() == before
    assert result.diffs and result.diffs[0]["unified"]


def test_row_attribution_over_a_pii_column_carries_no_value(
    dbt_project_dir: Path, duckdb_file: Path
):
    """A filter on a PII-flagged column is still attributable, because the
    statement projects COUNT(*) and nothing else. The count is a statistic; the
    values it counts never leave the engine."""

    repo = _attribution_repo(dbt_project_dir, duckdb_file, _PRIOR_STG_ORDERS)
    result = _attribute(
        repo,
        duckdb_file,
        "select * from {{ source('raw', 'customers') }}\nwhere email like 'a%'\n",
    )
    changes = result.row_attribution[0]["changes"]
    assert any(c["attributed"] and c["delta"] is not None for c in changes)
    # The PII column is named as SQL, never as data: no address appears anywhere.
    payload = to_envelope(result).model_dump(mode="json")
    assert "email" in str(payload), "the predicate itself is reported"
    assert "@example.com" not in str(payload)


def test_every_statement_row_attribution_issues_is_a_bare_count(
    dbt_project_dir: Path, duckdb_file: Path, monkeypatch
):
    """The generated SQL is SELECT-only and projects one aggregate. This is the
    property that lets attribution reach the warehouse at all."""

    from exmergo_dex_core.adapters import duckdb as duckdb_adapter
    from exmergo_dex_core.guards.sql_guard import assert_select_only

    issued: list[str] = []
    original = duckdb_adapter.DuckDBAdapter.run_query

    def recording(self, sql, **kwargs):
        issued.append(sql)
        return original(self, sql, **kwargs)

    monkeypatch.setattr(duckdb_adapter.DuckDBAdapter, "run_query", recording)

    repo = _attribution_repo(dbt_project_dir, duckdb_file, _PRIOR_STG_ORDERS)
    issued.clear()
    _attribute(
        repo,
        duckdb_file,
        "select * from {{ source('raw', 'customers') }}\nwhere id > 1\n",
    )

    assert issued, "the attribution ran statements"
    for sql in issued:
        assert_select_only(sql, dialect="duckdb")
        upper = sql.upper()
        assert "COUNT(*)" in upper
        assert not any(
            forbidden in upper for forbidden in ("INSERT", "UPDATE", "DELETE", "CREATE")
        )


def _reconcile_fixtures(dbt_project_dir: Path) -> tuple[FilesystemStore, str]:
    """A repo primed so `maintain reconcile` would propose a mechanical edit.

    A dex-scaffolded staging model, a profiled baseline of the table behind it,
    and a `column_added` finding against that table: the three conditions the
    mechanical path requires. Everything below turns on whether the project
    format is asked before that path is taken.
    """

    from exmergo_dex_core.cache import Dataset
    from exmergo_dex_core.maintain.drift import AxisResult, DriftFinding, DriftReport
    from exmergo_dex_core.maintain.snapshot import Snapshot, WarehouseBaseline

    staging = dbt_project_dir / "models" / "staging"
    (staging / "stg_orders.sql").write_text(
        "select id, customer_id from {{ source('main', 'orders') }}\n", encoding="utf-8"
    )
    (staging / "stg_orders.yml").write_text(
        "version: 2\nmodels:\n  - name: stg_orders\n    columns:\n      - name: id\n",
        encoding="utf-8",
    )
    # A scaffolded project declares the source its staging model reads, and
    # reconcile edits the model only through that declaration (#2213).
    (staging / "_dex_sources.yml").write_text(
        "version: 2\nsources:\n  - name: main\n    schema: main\n"
        "    tables:\n      - name: orders\n",
        encoding="utf-8",
    )

    created_at = datetime.now(UTC).isoformat()
    store = FilesystemStore(dbt_project_dir.parent)
    store.save_snapshot(
        Snapshot(
            created_at=created_at,
            connector="duckdb",
            warehouse=WarehouseBaseline(
                datasets=[
                    Dataset(
                        identifier="warehouse.main.orders",
                        row_count=3,
                        columns=[
                            ColumnProfile(name="id", data_type="INTEGER"),
                            ColumnProfile(name="customer_id", data_type="INTEGER"),
                        ],
                        profiled_at=created_at,
                    )
                ]
            ),
        )
    )
    store.save_drift(
        DriftReport(
            connector="duckdb",
            snapshot_created_at=created_at,
            axes={
                "schema": AxisResult(
                    run_at=created_at,
                    findings=[
                        DriftFinding(
                            axis="schema",
                            code="column_added",
                            identifier="warehouse.main.orders",
                            column="discount",
                            detail="a new column appeared on orders",
                            data={"data_type": "DOUBLE"},
                        )
                    ],
                )
            },
        )
    )
    return store, created_at


class _NotEditableProject:
    """Tier 2: a format reduced from a running graph, declining the write tier."""

    name = "graph"

    def definitions(self):
        from exmergo_dex_core.dbt_project import ProjectDefinitions

        return ProjectDefinitions(present=True)

    def transform_layer(self):
        from exmergo_dex_core.maintain.snapshot import TransformLayer

        return TransformLayer()

    def semantic_layer(self):
        from exmergo_dex_core.maintain.snapshot import SemanticLayer

        return SemanticLayer()


def test_a_format_that_declines_the_write_tier_gets_no_mechanical_edit(
    dbt_project_dir: Path,
):
    """Propose-don't-impose, made structural rather than coincidental.

    dex must not author an edit into a project whose format says it cannot
    receive one. A reduction of a running graph is the case: its source of truth
    is the code that produced the graph, so writing into the reduction edits an
    artifact regenerated on the next run, and the human reviewing that diff is
    reviewing something that will be overwritten.

    Until the write tier was asked, this held only by accident. Both mechanical
    paths key on the `models/staging/stg_<table>.*` scaffold convention and fail
    closed, so a generated tree was safe exactly as long as its own directory
    naming happened not to collide, and a format whose layers used that
    vocabulary would have been written into. The consumer who built the second
    format pinned that invariant with a test in their own repository, which is
    the wrong side of the boundary for an invariant this one owes.

    Paired deliberately: the fixtures are identical and the dbt format takes the
    mechanical path through them, so a regression that broke reconcile outright
    would fail the first half rather than pass the second by doing nothing.
    """

    store, _ = _reconcile_fixtures(dbt_project_dir)
    config = DexConfig(dbt_project_dir="analytics")

    editable = DexEngine(
        config=config, store=store, repo_root=str(dbt_project_dir.parent)
    ).reconcile()

    assert [p.kind for p in editable.proposals] == ["mechanical"], (
        "the non-degraded path is not reachable, so the degraded assertion below "
        "would pass for the wrong reason"
    )
    assert editable.plan_id is not None and editable.diffs

    declined = DexEngine(
        config=config,
        store=store,
        repo_root=str(dbt_project_dir.parent),
        project_format=_NotEditableProject(),
    ).reconcile()

    assert declined.proposals, "the findings must still be surfaced, only advisory"
    assert {p.kind for p in declined.proposals} == {"advisory"}
    assert declined.plan_id is None
    assert not declined.diffs
    assert store.latest_plan() is None or store.latest_plan().plan_id == (
        editable.plan_id
    ), "a format that declines the write tier stored a plan"
    assert any("does not implement the write tier" in w for w in declined.warnings)


class _DeclaringProject(_NotEditableProject):
    """Tier 3 for one channel: it places a declaration and no staging model.

    The shape the placement seam exists for. It can receive an edit to the file a
    person wrote, and it cannot receive a model, because its models are nodes in a
    graph that regenerates.
    """

    name = "declaring"

    def __init__(self, root: Path) -> None:
        self._root = root

    def load(self):
        from exmergo_dex_core.dbt_project import SourceFile, content_hash

        files = {}
        for path in sorted((self._root / "declarations").glob("*.yml")):
            content = path.read_text(encoding="utf-8")
            key = f"declarations/{path.name}"
            files[key] = SourceFile(
                path=key, content=content, sha256=content_hash(content)
            )
        return SimpleNamespace(root=str(self._root), files=files)

    def edit_path(self, kind, model):
        from exmergo_dex_core.transform.plans import EditKind

        return f"declarations/{model}.yml" if kind is EditKind.SCHEMA_YML else None

    def editing_surface(self):
        return ["declarations"]

    def write_edits(self, edits, project_dir=None, *, confirmed: bool = False):
        from exmergo_dex_core.dbt_project import ApplyResult

        return ApplyResult(written=[], diffs=[], conflicts=[])


def test_a_format_that_places_only_declarations_never_receives_dbt_sql(
    dbt_project_dir: Path,
):
    """Widening the write path opened no channel for dbt SQL into a foreign tree.

    A format that answers `None` for the staging model now receives a mechanical
    edit rather than advice, which is the point of asking placement per kind. What
    must not follow is dex authoring the half the format declined: the scaffold
    generates dbt SQL alongside its path, and a tree whose models are graph nodes
    has nowhere to put it and nothing that would read it.

    Paired with the tier-2 assertion above rather than replacing it. That one pins
    that declining the write tier declines everything; this one pins that
    declining one kind declines only that kind.
    """

    store, _ = _reconcile_fixtures(dbt_project_dir)
    root = dbt_project_dir.parent
    declarations = root / "declarations"
    declarations.mkdir()
    (declarations / "orders.yml").write_text(
        "version: 2\nmodels:\n  - name: orders\n    columns:\n      - name: id\n",
        encoding="utf-8",
    )

    result = DexEngine(
        config=DexConfig(dbt_project_dir="analytics"),
        store=store,
        repo_root=str(root),
        project_format=_DeclaringProject(root),
    ).reconcile()

    assert [p.kind for p in result.proposals] == ["mechanical"], result.proposals
    assert result.plan_id is not None
    stored = store.latest_plan()
    assert [edit.path for edit in stored.edits] == ["declarations/orders.yml"]
    for edit in stored.edits:
        assert edit.kind.value != "model_sql"
        assert "{{ source(" not in (edit.new_content or "")
        assert "{{ ref(" not in (edit.new_content or "")


def test_profiles_edit_never_carries_a_credential_into_a_diff(dbt_project_dir: Path):
    # profiles.yml is an editable surface, but a credential must never reach the
    # plan diff (and thus agent context). An inlined literal is refused whether
    # it is in the proposed content or already on disk (the diff's removed side).
    from exmergo_dex_core import transform

    (dbt_project_dir / "profiles.yml").write_text(
        "dex_test:\n  target: dev\n  outputs:\n    dev:\n      type: postgres\n"
        "      host: localhost\n      user: u\n      password: s3cr3t-on-disk\n"
        "      dbname: d\n      schema: public\n",
        encoding="utf-8",
    )
    proposed_secret = transform.PlanEdit(
        path="profiles.yml",
        kind=transform.EditKind.PROFILES_YML,
        new_content=(
            "dex_test:\n  outputs:\n    dev:\n      type: postgres\n"
            "      password: s3cr3t-proposed\n"
        ),
    )
    with pytest.raises(Exception) as proposed_exc:
        transform.plan(
            "inline a secret",
            [proposed_secret],
            dbt_project_dir,
            repo_root=dbt_project_dir.parent,
            store=FilesystemStore(dbt_project_dir.parent),
        )
    assert "s3cr3t-proposed" not in str(proposed_exc.value)

    # Even a clean (env_var) proposal is refused while the on-disk file still
    # inlines a secret, since diffing it would surface the removed literal.
    clean_proposal = transform.PlanEdit(
        path="profiles.yml",
        kind=transform.EditKind.PROFILES_YML,
        new_content=(
            "dex_test:\n  target: dev\n  outputs:\n    dev:\n      type: postgres\n"
            "      host: localhost\n      user: u\n"
            "      password: \"{{ env_var('PGPASSWORD') }}\"\n"
            "      dbname: d\n      schema: public\n"
        ),
    )
    with pytest.raises(Exception) as current_exc:
        transform.plan(
            "env-var the password",
            [clean_proposal],
            dbt_project_dir,
            repo_root=dbt_project_dir.parent,
            store=FilesystemStore(dbt_project_dir.parent),
        )
    assert "s3cr3t-on-disk" not in str(current_exc.value)


def test_apply_refuses_to_overwrite_a_human_edit(dbt_project_dir: Path):
    from exmergo_dex_core import transform

    model = dbt_project_dir / "models" / "staging" / "stg_customers.sql"
    edits = [
        transform.PlanEdit(
            path="models/staging/stg_customers.sql",
            kind=transform.EditKind.MODEL_SQL,
            new_content="select 1 as id\n",
        )
    ]
    planned, _diffs, _warnings = transform.plan(
        "trim stg_customers",
        edits,
        dbt_project_dir,
        repo_root=dbt_project_dir.parent,
        store=FilesystemStore(dbt_project_dir.parent),
    )
    # A human edits the file after the plan was made; their edit is authoritative.
    model.write_text("select 99 as id -- hand-tuned\n", encoding="utf-8")

    result = transform.apply(
        planned.plan_id,
        dbt_project_dir.parent,
        store=FilesystemStore(dbt_project_dir.parent),
    )
    assert result.written == []
    assert result.conflicts
    assert model.read_text(encoding="utf-8") == "select 99 as id -- hand-tuned\n"


def test_one_conflict_refuses_the_whole_plan_not_the_conflicting_edit(
    dbt_project_dir: Path,
):
    """An apply is all-or-nothing across the plan, and the edit set is the unit.

    Landing the clean edits beside a refused one leaves the project matching
    neither the proposal nor what the human had, while the apply reports itself
    refused, so nothing records which half arrived. The single-file refusal above
    cannot see that: with one edit in the plan there is no clean half to land.
    """

    from exmergo_dex_core import transform

    touched = dbt_project_dir / "models" / "staging" / "stg_customers.sql"
    untouched = dbt_project_dir / "models" / "marts" / "fct_orders.sql"
    edits = [
        transform.PlanEdit(
            path="models/marts/fct_orders.sql",
            kind=transform.EditKind.MODEL_SQL,
            new_content="select 1 as order_id\n",
        ),
        transform.PlanEdit(
            path="models/staging/stg_customers.sql",
            kind=transform.EditKind.MODEL_SQL,
            new_content="select 1 as id\n",
        ),
    ]
    planned, _diffs, _warnings = transform.plan(
        "two edits, one of which a human will touch",
        edits,
        dbt_project_dir,
        repo_root=dbt_project_dir.parent,
        store=FilesystemStore(dbt_project_dir.parent),
    )
    model_existed = untouched.exists()
    touched.write_text("select 99 as id -- hand-tuned\n", encoding="utf-8")

    result = transform.apply(
        planned.plan_id,
        dbt_project_dir.parent,
        store=FilesystemStore(dbt_project_dir.parent),
    )

    assert result.written == []
    assert result.conflicts
    assert touched.read_text(encoding="utf-8") == "select 99 as id -- hand-tuned\n"
    assert untouched.exists() == model_existed, (
        "the clean edit landed while the conflicting one beside it was refused"
    )


def test_a_stored_plan_cannot_escape_the_surface_its_format_declares(
    dbt_project_dir: Path,
):
    """Containment is re-checked at apply, and confirmation does not override it.

    A plan is a stored artifact that sits through a human review, so what it was
    validated against at plan time is not what it is being written into. The
    hashes are re-checked for that reason and the surface now is too: a path
    outside what the format declares is refused before anything reaches the
    writer, and unlike a conflict there is nobody who can accept it.
    """

    import json as _json

    from exmergo_dex_core import transform
    from exmergo_dex_core.adapters.project import DbtProject

    store = FilesystemStore(dbt_project_dir.parent)
    planned, _diffs, _warnings = transform.plan(
        "a plan to tamper with",
        [
            transform.PlanEdit(
                path="models/staging/stg_customers.sql",
                kind=transform.EditKind.MODEL_SQL,
                new_content="select 1 as id\n",
            )
        ],
        dbt_project_dir,
        repo_root=dbt_project_dir.parent,
        store=store,
    )
    # The plan is rewritten where it sits, which is the only way to reach apply
    # with a path plan-time containment would have refused.
    stored_path = dbt_project_dir.parent / ".dex" / "plans" / f"{planned.plan_id}.json"
    stored = _json.loads(stored_path.read_text(encoding="utf-8"))
    stored["edits"][0]["path"] = "models_backup/stg_customers.sql"
    stored_path.write_text(_json.dumps(stored), encoding="utf-8")
    escaped = dbt_project_dir / "models_backup" / "stg_customers.sql"

    for confirmed in (False, True):
        with pytest.raises(transform.PlanError, match="editing surface"):
            transform.apply(
                planned.plan_id,
                dbt_project_dir.parent,
                store=store,
                confirmed=confirmed,
                project_format=DbtProject(dbt_project_dir.parent, dbt_project_dir),
            )
    assert not escaped.exists()


def test_an_authored_kind_cannot_land_outside_its_own_path_family(
    dbt_project_dir: Path,
):
    """Writes are confined to the repo, and within the repo to the part of the
    dbt surface the kind belongs to.

    Containment alone is not enough once the surface has several families: a
    snapshot written into ``models/`` is inside the surface and still wrong,
    because dbt parses it as a model and the build fails. So the kind and its
    location have to agree, in both directions, and neither confirmation nor a
    re-plan can talk past it.
    """

    from exmergo_dex_core import transform

    store = FilesystemStore(dbt_project_dir.parent)
    misplaced = [
        (
            transform.EditKind.SNAPSHOT_SQL,
            "models/staging/snap_customers.sql",
            "snapshot paths",
        ),
        (transform.EditKind.SEED_CSV, "models/staging/lookup.csv", "seed paths"),
        (transform.EditKind.SEED_CSV, "macros/lookup.csv", "seed paths"),
        (transform.EditKind.SNAPSHOT_SQL, "seeds/snap.sql", "snapshot paths"),
        # The two families that hold nothing but `.sql` and sit beside each
        # other, which is where a misfiling is easiest to make and hardest to
        # notice: dbt would build a misfiled test as a model, and would never
        # look at a misfiled analysis at all.
        (
            transform.EditKind.TEST_SQL,
            "models/staging/assert_ids.sql",
            "test paths",
        ),
        (transform.EditKind.TEST_SQL, "analyses/assert_ids.sql", "test paths"),
        (
            transform.EditKind.ANALYSIS_SQL,
            "models/staging/scratch.sql",
            "analysis paths",
        ),
        (transform.EditKind.ANALYSIS_SQL, "tests/scratch.sql", "analysis paths"),
    ]
    for kind, path, named in misplaced:
        with pytest.raises(transform.PlanError, match=named):
            transform.plan(
                "misfiled",
                [transform.PlanEdit(path=path, kind=kind, new_content="id\n1\n")],
                dbt_project_dir,
                repo_root=dbt_project_dir.parent,
                store=store,
            )
        assert not (dbt_project_dir / path).exists()
    assert store.list_plans() == []


def test_apply_refuses_to_delete_a_human_edited_file(dbt_project_dir: Path):
    # Propose-don't-impose extends to removal: a delete never silently drops a
    # file a human touched after the plan was made.
    from exmergo_dex_core import transform

    model = dbt_project_dir / "models" / "staging" / "stg_customers.sql"
    edits = [
        transform.PlanEdit(
            path="models/staging/stg_customers.sql",
            kind=transform.EditKind.MODEL_SQL,
            op=transform.EditOp.DELETE,
        )
    ]
    planned, _diffs, _warnings = transform.plan(
        "drop stg_customers",
        edits,
        dbt_project_dir,
        repo_root=dbt_project_dir.parent,
        store=FilesystemStore(dbt_project_dir.parent),
    )
    # A human edits the file after the delete was planned.
    model.write_text("select 99 as id -- keep me\n", encoding="utf-8")

    result = transform.apply(
        planned.plan_id,
        dbt_project_dir.parent,
        store=FilesystemStore(dbt_project_dir.parent),
    )
    assert result.written == []
    assert result.conflicts
    # The file is still there: an unconfirmed delete against a diverged file is
    # refused, not carried out.
    assert model.read_text(encoding="utf-8") == "select 99 as id -- keep me\n"


def test_semantic_planning_writes_nothing_even_with_shadow_parse(
    dbt_project_dir: Path, capsys, monkeypatch
):
    """The plan-time dbt parse runs against a throwaway copy: after a semantic
    plan the project tree is byte-identical, so the only artifact is the plan."""

    import hashlib
    import importlib
    import json as json_mod
    import subprocess

    from exmergo_dex_core.cli import main

    # Give dbt a reason to parse (a time spine) and record what it saw.
    (dbt_project_dir / "models" / "spine.yml").write_text(
        "version: 2\n"
        "models:\n"
        "  - name: metricflow_time_spine\n"
        "    time_spine:\n"
        "      standard_granularity_column: date_day\n"
        "    columns:\n"
        "      - name: date_day\n"
        "        granularity: day\n",
        encoding="utf-8",
    )
    build_module = importlib.import_module("exmergo_dex_core.transform.build")
    seen_dirs: list[str] = []

    def recorder(timeout: float, cwd):
        def run(argv: list[str]):
            seen_dirs.append(argv[argv.index("--project-dir") + 1])
            return subprocess.CompletedProcess(
                args=argv, returncode=0, stdout="", stderr=""
            )

        return run

    monkeypatch.setattr(build_module, "_default_runner", recorder)

    def tree(root: Path) -> dict[str, str]:
        return {
            str(p.relative_to(root)): hashlib.sha256(p.read_bytes()).hexdigest()
            for p in sorted(root.rglob("*"))
            if p.is_file()
        }

    before = tree(dbt_project_dir)
    payload = dbt_project_dir.parent / "sem.json"
    payload.write_text(
        json_mod.dumps(
            {
                "edits": [
                    {
                        "path": "models/semantic/things.yml",
                        "content": "metrics:\n"
                        "  - name: thing_count\n"
                        "    type: simple\n"
                        "    type_params:\n"
                        "      measure: thing_count\n",
                    }
                ]
            }
        ),
        encoding="utf-8",
    )
    # The measure does not exist, so the plan is refused by reference checks;
    # the write-nothing property must hold on refusal paths too. Then a valid
    # payload exercises the parse path itself.
    main(
        [
            "--repo-root",
            str(dbt_project_dir.parent),
            "semantic",
            "plan",
            "x",
            "--edits-file",
            str(payload),
        ]
    )
    capsys.readouterr()
    payload.write_text(
        json_mod.dumps(
            {
                "edits": [
                    {
                        "path": "models/semantic/things.yml",
                        "content": "semantic_models:\n"
                        "  - name: things\n"
                        "    model: ref('stg_customers')\n"
                        "    entities:\n"
                        "      - name: thing\n"
                        "        type: primary\n"
                        "        expr: id\n"
                        "    measures:\n"
                        "      - name: thing_count\n"
                        "        agg: count\n"
                        "        expr: id\n",
                    }
                ]
            }
        ),
        encoding="utf-8",
    )
    rc = main(
        [
            "--repo-root",
            str(dbt_project_dir.parent),
            "semantic",
            "plan",
            "x",
            "--edits-file",
            str(payload),
        ]
    )
    capsys.readouterr()
    assert rc == 0
    assert seen_dirs, "the shadow parse ran"
    assert all(d != str(dbt_project_dir) for d in seen_dirs)
    assert tree(dbt_project_dir) == before


# `transform init` sits across families 1 and 4: the profile it generates is
# what the dev-target-only rule later reads, and bootstrap must stay strictly
# additive with no silent connector default.


def test_init_refuses_where_a_project_already_exists(dbt_project_dir: Path):
    # Bootstrap is strictly additive: anywhere find_project would discover a
    # project, init refuses, so it can never clobber hand-written work.
    from exmergo_dex_core import transform

    repo = dbt_project_dir.parent
    with pytest.raises(transform.InitError):
        transform.init_project(
            "fresh", "duckdb", path=str(repo / "warehouse.duckdb"), repo_root=repo
        )


def test_demo_refuses_to_overwrite_an_existing_warehouse(tmp_path: Path, capsys):
    """`dex demo` is create-only, and deliberately not confirmable.

    The sibling of the init refusal above, for the one verb that writes a data
    file rather than a project file. It is stricter than init on purpose: a
    `--confirm` that could talk past this would put a real warehouse one typo
    away from being replaced, and the fix (name another path) costs nothing.
    """

    import json

    pytest.importorskip("duckdb")
    from exmergo_dex_core.cli import main

    existing = tmp_path / "production.duckdb"
    existing.write_bytes(b"someone else's warehouse")

    for argv in (["demo", str(existing)], ["demo", str(existing), "--confirm"]):
        assert main(argv) == 1
        payload = json.loads(capsys.readouterr().out)
        assert payload["status"] == "error"
        assert payload["reason"] == "guard"
        assert existing.read_bytes() == b"someone else's warehouse"


def test_demo_creates_only_what_it_names_and_never_a_second_config(
    tmp_path: Path, monkeypatch, capsys
):
    """Every artifact reported, and never one that shadows a real project.

    A `.dex/config.yml` written into a subdirectory of someone's repo would
    silently capture every command run there, which is the same class of harm as
    overwriting a file: a change they did not ask for and would not see.
    """

    import json

    pytest.importorskip("duckdb")
    from exmergo_dex_core.cli import main

    monkeypatch.chdir(tmp_path)
    assert main(["demo"]) == 0
    payload = json.loads(capsys.readouterr().out)
    # Listed with forward slashes, the spelling `created` uses on every platform.
    on_disk = sorted(
        p.relative_to(tmp_path).as_posix() for p in tmp_path.rglob("*") if p.is_file()
    )
    assert on_disk == sorted(payload["data"]["created"])

    # Now with a project config already above the target: the warehouse is still
    # created, the config is not, and the envelope says which happened.
    (tmp_path / ".git").mkdir()
    (tmp_path / "scratch").mkdir()
    committed = tmp_path / ".dex" / "config.yml"
    before = committed.read_text(encoding="utf-8")

    assert main(["demo", "scratch/second.duckdb"]) == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload["data"]["created"] == ["scratch/second.duckdb"]
    assert not (tmp_path / "scratch" / ".dex").exists()
    # Nor the dbt project, which no command under that config would find.
    assert not (tmp_path / "scratch" / "demo_project").exists()
    assert committed.read_text(encoding="utf-8") == before
    assert any("left untouched" in w for w in payload["warnings"])

    # And driven from elsewhere with --repo-root, every artifact lands in the
    # named root and nothing lands in the cwd, however well a .gitignore there
    # would hide them. The root is its own git checkout, so the project config
    # above does not own it and the demo writes its config too.
    elsewhere, repo = tmp_path / "elsewhere", tmp_path / "repo"
    elsewhere.mkdir()
    (repo / ".git").mkdir(parents=True)
    monkeypatch.chdir(elsewhere)
    assert main(["--repo-root", str(repo), "demo"]) == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload["data"]["created"][:2] == ["dex_demo.duckdb", ".dex/config.yml"]
    # The dbt project, then the orchestration project and its DAGSTER_HOME
    # (#1741), all under the demo's own directory.
    assert all(
        path.startswith(
            (
                "demo_project/dbt/",
                "demo_project/orchestration/",
                "demo_project/dagster_home/",
            )
        )
        for path in payload["data"]["created"][2:]
    )
    written = sorted(
        p.relative_to(repo).as_posix() for p in repo.rglob("*") if p.is_file()
    )
    assert written == sorted(payload["data"]["created"])
    assert list(elsewhere.iterdir()) == []


def test_init_never_falls_through_to_a_default_connector(tmp_path: Path, capsys):
    # Init bakes the connector into a durable artifact (the generated
    # profiles.yml), so the engine-wide DuckDB default does not apply: bare init
    # errors and creates nothing.
    import json

    from exmergo_dex_core.cli import main

    rc = main(["--repo-root", str(tmp_path), "transform", "init", "analytics"])
    payload = json.loads(capsys.readouterr().out)
    assert rc == 1
    assert payload["status"] == "error"
    assert "--connector" in payload["errors"][0]
    assert not (tmp_path / "analytics").exists()


def test_config_resolves_from_a_subdirectory_not_a_silent_default(tmp_path: Path):
    # The other half of "no silent connector default": a command run from a
    # subdirectory of a project must resolve the project's own .dex/config.yml
    # (walked up to the git root), never fall through to the engine-wide DuckDB
    # default and then surface as a phantom config/profiles connector mismatch.
    import argparse

    from exmergo_dex_core import command_args
    from exmergo_dex_core.config import DexConfig, save_config

    (tmp_path / ".git").mkdir()
    save_config(DexConfig(connector="bigquery"), tmp_path)
    sub = tmp_path / "analytics" / "models"
    sub.mkdir(parents=True)

    resolved = command_args.repo_root(argparse.Namespace(repo_root=str(sub)))
    assert resolved == str(tmp_path.resolve())


def test_no_config_anywhere_refuses_rather_than_defaulting_to_duckdb(tmp_path: Path):
    # With no config resolvable and nothing explicit to fall back on, the engine
    # refuses instead of reading a phantom DuckDB target. An explicit --connector
    # or --path still drives the bare ad-hoc read.
    from exmergo_dex_core.connect import open_adapter

    (tmp_path / ".git").mkdir()
    with pytest.raises(ValueError, match=r"no \.dex/config\.yml found"):
        open_adapter(repo_root=str(tmp_path))


def test_init_profile_is_dev_only_with_no_secrets(tmp_path: Path):
    # The generated profiles.yml is why bootstrap is engine-owned: a single dev
    # default target, nothing prod-named, and no secret-like keys anywhere.
    import yaml

    from exmergo_dex_core import transform

    transform.init_project(
        "analytics", "duckdb", path=str(tmp_path / "w.duckdb"), repo_root=tmp_path
    )
    profiles = yaml.safe_load(
        (tmp_path / "analytics" / "profiles.yml").read_text(encoding="utf-8")
    )
    profile = profiles["analytics"]
    assert profile["target"] == "dev"
    assert set(profile["outputs"]) == {"dev"}
    # The envelope sanitizer doubles as the secret-key scanner here.
    env.sanitize(env.ok(profiles))


def test_init_project_round_trips_through_the_loader(tmp_path: Path):
    from exmergo_dex_core import dbt_project, transform

    transform.init_project(
        "analytics", "duckdb", path=str(tmp_path / "w.duckdb"), repo_root=tmp_path
    )
    view = dbt_project.load(dbt_project.find_project(tmp_path))
    assert view.project_name == "analytics"
    assert view.profile_name == "analytics"
    assert dbt_project.resolve_target(tmp_path / "analytics").name == "dev"


def test_layered_init_keeps_every_init_invariant(tmp_path: Path):
    # The layered variant adds files but changes no safety property: still one
    # dev-only target, still no secret-like keys anywhere in the generated set,
    # still credential-free (this test runs with no connection of any kind).
    import yaml

    from exmergo_dex_core import transform

    transform.init_project(
        "analytics",
        "duckdb",
        path=str(tmp_path / "w.duckdb"),
        repo_root=tmp_path,
        layered_schemas=True,
    )
    project = tmp_path / "analytics"
    profiles = yaml.safe_load((project / "profiles.yml").read_text(encoding="utf-8"))
    assert profiles["analytics"]["target"] == "dev"
    assert set(profiles["analytics"]["outputs"]) == {"dev"}
    generated = {
        rel: (project / rel).read_text(encoding="utf-8")
        for rel in (
            "dbt_project.yml",
            "profiles.yml",
            "macros/generate_schema_name.sql",
        )
    }
    env.sanitize(env.ok(generated))


def test_init_content_preflight_is_free_and_never_gates(tmp_path: Path, monkeypatch):
    # The init-time content check rides the free metadata door on a billed
    # connector: an unconfirmed zero-budget cost gate would refuse any spend,
    # and the probe must never ask it. Nothing may cross the data door either.
    pytest.importorskip("snowflake.connector")
    from fakes.snowflake import (
        FakeSnowflakeConnection,
        FakeSnowflakeTable,
        FakeWarehouse,
    )

    from exmergo_dex_core.adapters.snowflake import SnowflakeAdapter
    from exmergo_dex_core.config import DexConfig, SnowflakeTarget
    from exmergo_dex_core.guards.cost_guard import CostGate
    from exmergo_dex_core.transform import dev_target

    connection = FakeSnowflakeConnection(
        tables=[
            FakeSnowflakeTable(
                database="SCRATCH",
                schema="STAGING_DEV",
                name="LEFTOVER",
                columns=[("ID", "FIXED", False)],
            )
        ],
        warehouses=[FakeWarehouse(name="DEX_WH")],
    )
    adapter = SnowflakeAdapter(
        connection=connection,
        cost_gate=CostGate(
            paradigm=env.Paradigm.COMPUTE_TIME,
            ceiling=0.0,
            session_ceiling=None,
            session_spent=0.0,
            confirmed=False,
            connector="snowflake",
        ),
        target=SnowflakeTarget(warehouse="DEX_WH"),
        clock=connection.clock,
    )
    monkeypatch.setattr(
        "exmergo_dex_core.connect.open_adapter", lambda **_kwargs: adapter
    )
    config = DexConfig(
        connector="snowflake",
        dbt_target="dev",
        snowflake=SnowflakeTarget(warehouse="DEX_WH", dev_database="SCRATCH"),
    )
    warnings = dev_target.content_check(config, tmp_path, layered=True)
    assert any("SCRATCH.STAGING_DEV" in w for w in warnings)
    assert connection.data_statements == []
    # The warnings themselves must be message-clean: names and counts only.
    env.emit(env.ok({}, warnings=warnings))


def test_an_in_memory_store_writes_nothing_across_a_multi_step_flow(
    duckdb_file: Path, monkeypatch: pytest.MonkeyPatch
):
    """The store is the only thing standing between the engine and the user's disk.

    An in-process caller asked for no persistence, so a full flow (profile, then a
    query that reads the profile back) must leave the tree exactly as it found it:
    no `.dex/` directory, no stray file anywhere, not even in the working directory
    a relative path would resolve against.
    """

    from exmergo_dex_core import DexEngine

    repo = duckdb_file.parent
    monkeypatch.chdir(repo)

    def snapshot() -> dict[str, bytes]:
        return {
            str(p.relative_to(repo)): p.read_bytes()
            for p in sorted(repo.rglob("*"))
            if p.is_file()
        }

    before = snapshot()

    # The public API with its defaults, which is the shape that matters: a
    # consumer who imports this package and calls it must not acquire a `.dex/`
    # directory as a side effect of doing so.
    with DexEngine(connector="duckdb", path=str(duckdb_file)) as eng:
        profiled = eng.profile("customers")
        # Real work happened, so the silence below is not the silence of a no-op.
        assert profiled.profiled_count == 1
        # The locator is honest about there being no file to open.
        assert profiled.cache_path == "memory:cache"

        # The second step proves retention, not just silence: the query firewall
        # derives its PII policy from the cache the first step stored, so a store
        # that dropped writes would fail here rather than pass quietly.
        queried = eng.query("select count(*) as n from customers")
        assert queried.row_count == 1

        # The diagram renders an artifact a caller will very likely want on
        # disk, which is exactly why the engine hands back a string and writes
        # nothing: choosing where a file lands is the caller's decision, and a
        # renderer that helpfully dropped a `.mmd` somewhere would break the
        # no-persistence promise this whole test exists to hold.
        drawn = eng.diagram(full=True)
        assert drawn.entity_count == 1
        assert drawn.mermaid.startswith("erDiagram\n")

    assert snapshot() == before
    assert not (repo / ".dex").exists()


def test_the_skill_wrapper_never_installs_into_the_repo_it_is_pointed_at(
    monkeypatch: pytest.MonkeyPatch,
):
    """Every uv invocation the wrapper makes is blind to the caller's own project.

    The wrapper reaches the engine through uv, and uv is project-aware. Without
    `--no-project` it discovers whatever Python project the caller is standing in,
    builds it, and leaves a `.venv/` and a `uv.lock` behind: hundreds of megabytes
    of artifact nobody asked for or reviewed, in a tree dex was asked only to read.
    The same sync puts the caller's dependencies on the engine's import path, so
    the engine stops running against the closure it pinned and starts running
    against whatever the repo happened to have.

    Asserted structurally, on the commands the wrapper builds, because the
    alternative is provoking a real install into a scratch repo on every CI run.
    Both paths are covered: the ordinary one that runs a command, and `--warm`,
    which installs and nothing else.
    """

    import importlib.util

    path = (
        Path(__file__).resolve().parents[3]
        / "skills"
        / "explore"
        / "scripts"
        / "run.py"
    )
    spec = importlib.util.spec_from_file_location("_dex_spine_wrapper", path)
    wrapper = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(wrapper)

    monkeypatch.setattr(wrapper.shutil, "which", lambda _name: "/usr/local/bin/uv")
    issued: list[list[str]] = []
    # The wrapper execs on POSIX and spawns elsewhere. Both are intercepted, so
    # the command is asserted on whichever branch this platform takes, rather
    # than forcing one by setting `os.name`, which `wrapper.os` shares with the
    # whole process and pathlib reads to choose its path class.
    monkeypatch.setattr(
        wrapper.os, "execvp", lambda *_a: pytest.fail("exec bypassed the child env")
    )
    monkeypatch.setattr(
        wrapper.os, "execvpe", lambda _file, cmd, _env: issued.append(cmd) or None
    )
    monkeypatch.setattr(
        wrapper.subprocess, "call", lambda cmd, **_kw: issued.append(cmd) or 0
    )
    monkeypatch.setattr(
        wrapper.subprocess,
        "run",
        lambda cmd, **_kw: (
            issued.append(cmd)
            or wrapper.subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")
        ),
    )

    monkeypatch.setattr(wrapper.sys, "argv", ["run.py", "explore", "inventory"])
    wrapper.main()
    monkeypatch.setattr(wrapper.sys, "argv", ["run.py", "--warm"])
    wrapper.main()

    # Each path also asks uv its version, to warn on a release that trusts the
    # withdrawn emSign CA roots. That query installs nothing and reads no
    # project, and it is held to exactly that shape so it cannot grow into one.
    probes = [cmd for cmd in issued if cmd == ["uv", "--version"]]
    runs = [cmd for cmd in issued if cmd != ["uv", "--version"]]
    assert len(probes) == 2, issued
    assert len(runs) == 2, "both paths must reach uv"
    for cmd in runs:
        assert cmd[:3] == ["uv", "run", "--no-project"], cmd


def test_an_in_memory_session_budget_still_binds(fake_bq_client):
    """A backend that forgets across processes must not forget within one.

    MemoryStore's ledger lives for the process, so the daily session ceiling
    resets with the next one (right for a library call, wrong for the CLI, which
    is why the CLI keeps the filesystem store). Within one process, though, the
    cumulative ceiling has to bind exactly as it does on disk.
    """

    from exmergo_dex_core.guards.cost_guard import CostGate, OverCeilingError

    store = MemoryStore()
    cutoff = "2026-07-03T00:00:00+00:00"
    store.append_spend_log(
        {
            "at": "2026-07-03T09:00:00+00:00",
            "connector": "bigquery",
            "billed_bytes": 900,
        }
    )
    gate = CostGate(
        paradigm=env.Paradigm.BYTES_SCANNED,
        ceiling=10_000,
        session_ceiling=1_000,
        session_spent=store.spend_since(cutoff, connector="bigquery"),
        confirmed=True,
        connector="bigquery",
        record=store.append_spend_log,
    )
    # 900 already spent against a 1_000 session ceiling: the per-command ceiling
    # would allow this, the session ceiling must not.
    with pytest.raises(OverCeilingError):
        gate.preflight_command(500)


# The host boundary (#441) is family 4 seen from a second process: a plan that
# crossed a filesystem is still propose-don't-impose, and the propose half is
# now something the applying side can check for itself rather than trust.


def test_a_plan_document_changed_in_transit_writes_nothing(dbt_project_dir: Path):
    """Content that does not hash to what the plan recorded is refused before
    any file is touched, and the whole plan is withheld rather than the one
    edit."""

    import json as _json

    from exmergo_dex_core.edits import EditOp
    from exmergo_dex_core.transform.plans import EditKind, PlanEdit
    from exmergo_dex_core.transform.portable import PlanDigestMismatchError

    repo = dbt_project_dir.parent
    with DexEngine.from_repo(str(repo)) as engine:
        stored = engine.plan(
            "two files",
            edits=[
                PlanEdit(
                    path="models/staging/a.sql",
                    new_content="select 1 as id\n",
                    op=EditOp.UPSERT,
                    kind=EditKind.MODEL_SQL,
                ),
                PlanEdit(
                    path="models/staging/b.sql",
                    new_content="select 2 as id\n",
                    op=EditOp.UPSERT,
                    kind=EditKind.MODEL_SQL,
                ),
            ],
        )
        document = engine.export_plan(stored.plan_id).plan

    tampered = _json.loads(_json.dumps(document.data()))
    tampered["edits"][0]["new_content"] = "select 999 as id\n"

    elsewhere = dbt_project_dir.parent.parent / "elsewhere"
    elsewhere.mkdir()
    shutil.copytree(dbt_project_dir, elsewhere / "analytics")

    with (
        DexEngine.from_repo(str(elsewhere), confirmed=True) as engine,
        pytest.raises(PlanDigestMismatchError),
    ):
        engine.apply_plan_document(tampered)

    # Neither edit landed. Confirmation is the handshake for a human edit
    # somebody can look at, and nobody accepts content that does not match the
    # plan it claims to be.
    assert not (elsewhere / "analytics" / "models" / "staging" / "a.sql").exists()
    assert not (elsewhere / "analytics" / "models" / "staging" / "b.sql").exists()


def test_a_plan_document_cannot_write_outside_the_applying_checkouts_surface(
    dbt_project_dir: Path,
):
    """Containment is re-checked against the checkout being written to.

    The document is an artifact that crossed a boundary, and what it was
    validated against is not what it is being written into. A hard refusal, not
    a conflict: `--confirm` accepts a human edit, never a write outside the
    surface the project itself declares.
    """

    from exmergo_dex_core.edits import content_hash as _hash
    from exmergo_dex_core.transform.portable import PortablePlan, plan_digest

    document = {
        "schema_version": 1,
        "plan_id": "pescape",
        "intent": "escape",
        "created_at": "2026-01-01T00:00:00+00:00",
        "project_dir": "analytics",
        "edit_target": "project",
        "engine_version": "0.0.0",
        "edits": [
            {
                "path": "../../../dex_was_here.sql",
                "op": "upsert",
                "kind": "model_sql",
                "old_content_hash": None,
                "new_content_hash": _hash("select 1\n"),
                "new_content": "select 1\n",
            }
        ],
        "digest": "",
    }
    document["digest"] = plan_digest(PortablePlan.model_validate(document))

    repo = dbt_project_dir.parent
    with (
        DexEngine.from_repo(str(repo), confirmed=True) as engine,
        pytest.raises(Exception) as caught,
    ):
        engine.apply_plan_document(document)
    assert "outside" in str(caught.value) or "surface" in str(caught.value)
    assert not (repo.parent / "dex_was_here.sql").exists()
    assert not (repo / "dex_was_here.sql").exists()


def test_a_build_that_validated_nothing_never_reports_that_it_did(
    dbt_project_dir: Path,
):
    """dbt's exit code is not evidence about a change.

    An empty selection and a build of an unrelated model both exit zero, which
    is the reproduction on #441. `success` still means what dbt means; `outcome`
    is what a host reads.
    """

    from exmergo_dex_core.edits import EditOp
    from exmergo_dex_core.transform.evidence import BuildOutcome, build_evidence
    from exmergo_dex_core.transform.plans import EditKind, PlanEdit

    project = dbt_project_dir
    (project / "target").mkdir(exist_ok=True)
    (project / "target" / "run_results.json").write_text(
        json.dumps({"metadata": {}, "results": []}), encoding="utf-8"
    )
    edits = [
        PlanEdit(
            path="models/staging/mart.sql",
            new_content="select 1 as id\n",
            op=EditOp.UPSERT,
            kind=EditKind.MODEL_SQL,
        )
    ]
    evidence = build_evidence(project, target="dev", select="tag:nothing", edits=edits)
    assert evidence.outcome is BuildOutcome.EMPTY_SELECTION
    assert evidence.coverage.covered == []


def test_a_guarded_build_refuses_a_missing_package_before_it_reaches_the_network(
    dbt_project_dir: Path,
):
    """The sandbox case: no network, a pinned dependency set, and a refusal that
    names the package rather than a dbt failure to reach a registry."""

    from exmergo_dex_core import MissingPackagesError
    from exmergo_dex_core.transform.build import DependencyPolicy
    from exmergo_dex_core.transform.build import build as run_build

    (dbt_project_dir / "packages.yml").write_text(
        "packages:\n  - package: dbt-labs/dbt_utils\n    version: 1.3.0\n",
        encoding="utf-8",
    )

    def refuse(_argv):
        raise AssertionError("a subprocess ran before the dependency refusal")

    with pytest.raises(MissingPackagesError, match="dbt-labs/dbt_utils"):
        run_build(
            dbt_project_dir,
            target="dev",
            runner=refuse,
            dependencies=DependencyPolicy.REFUSE,
        )


def test_a_prod_target_is_still_refused_before_the_dependency_policy_is_read(
    dbt_project_dir: Path,
):
    """Order matters: a prod target is refused outright, and no new gate may
    move ahead of it."""

    from exmergo_dex_core.transform.build import (
        DependencyPolicy,
        ProdTargetRefusedError,
    )
    from exmergo_dex_core.transform.build import build as run_build

    (dbt_project_dir / "packages.yml").write_text(
        "packages:\n  - package: dbt-labs/dbt_utils\n    version: 1.3.0\n",
        encoding="utf-8",
    )
    with pytest.raises(ProdTargetRefusedError):
        run_build(
            dbt_project_dir,
            target="prod",
            runner=lambda _argv: None,
            dependencies=DependencyPolicy.REFUSE,
        )


# --- Family 5: credentials and raw rows never enter stdout data ---------------


def test_envelope_blocks_secrets_in_data():
    with pytest.raises(env.SanitizationError):
        env.emit(env.ok({"connection": {"password": "hunter2"}}))


def test_envelope_blocks_raw_rows_in_data():
    with pytest.raises(env.SanitizationError):
        env.emit(env.ok({"rows": [{"id": 1, "email": "a@example.com"}]}))


def test_query_results_are_columnar_and_pass_the_sanitizer(capsys):
    # The query path's list-of-lists shape crosses cleanly; the dict-row rule
    # above still guards every other command against accidental record dumps.
    env.emit(env.ok({"columns": ["id", "n"], "cells": [[1, 3], [2, 5]]}))
    assert capsys.readouterr().out


def test_no_payload_is_keyed_by_a_warehouse_object_name(capsys):
    """The sanitizer matches *key names* against secret-like substrings, so any
    payload that keys an object by user-controlled data hands a warehouse the
    power to fail the boundary check. A table called `access_tokens` is an
    entirely ordinary thing to own, and the diagram's entity legend is the one
    payload that was tempted to key by object name; it emits records instead.

    Stated as a rule rather than a diagram test because the next payload that
    wants a name-keyed map should meet this assertion first.
    """

    from exmergo_dex_core.cache import Dataset, DexCache
    from exmergo_dex_core.explore.results import DiagramResult

    hostile = ["access_tokens", "user_credentials", "api_key_rotation", "secrets"]
    cache = DexCache(
        datasets=[
            Dataset(
                identifier=f"vault.main.{name}",
                columns=[ColumnProfile(name="id", data_type="INTEGER", is_unique=True)],
            )
            for name in hostile
        ]
    )
    rendered = render_er_mermaid(cache, full=True)
    assert set(rendered.entities) == set(hostile), "the fixture must be hostile"

    envelope = to_envelope(
        DiagramResult(mermaid=rendered.mermaid, entities=rendered.entities)
    )
    env.emit(envelope)  # raises SanitizationError if any object name became a key
    assert capsys.readouterr().out


@pytest.mark.parametrize(
    "preview",
    [
        [{"only_in_mutant": "someone@example.com", "only_in_baseline": 0,
          "mutant_rows": 1, "baseline_rows": 1}],
        [{"only_in_mutant": 0, "only_in_baseline": 0, "mutant_rows": 1,
          "baseline_rows": 1, "email": "someone@example.com"}],
        [{"id": 1, "email": "someone@example.com"}],
    ],
)  # fmt: skip
def test_the_equivalence_check_lets_only_counts_out_of_the_warehouse(
    preview, dbt_project_dir: Path, monkeypatch, capsys
):
    """The comparison reads one row back from the warehouse, so that row is a
    boundary. dex writes a statement that projects four counts and nothing
    else; if anything other than exactly those came back, the reader treats it
    as a comparison that did not run, and none of it reaches stdout."""

    from exmergo_dex_core.transform import commands as transform_commands

    (dbt_project_dir / "models" / "staging" / "fct.sql").write_text(
        "select id, amount from {{ ref('stg_customers') }} where amount > 1\n",
        encoding="utf-8",
    )
    stdout = json.dumps(
        {"info": {"name": "ShowNode"}, "data": {"preview": json.dumps(preview)}}
    )
    monkeypatch.setattr(
        importlib.import_module("exmergo_dex_core.transform.build"),
        "_default_runner",
        _mutation_dbt([], show_stdout=stdout),
    )
    monkeypatch.setattr(
        importlib.import_module("exmergo_dex_core.transform.dev_target"),
        "check",
        lambda *a, **k: [],
    )
    engine = DexEngine(
        connector="duckdb",
        repo_root=str(dbt_project_dir.parent),
        store=FilesystemStore(dbt_project_dir.parent),
        config=DexConfig(
            connector="duckdb", dbt_target="dev", dbt_project_dir=dbt_project_dir.name
        ),
    )

    result = transform_commands.test_mutations(engine, "fct")
    env.emit(to_envelope(result))

    out = capsys.readouterr().out
    assert "someone@example.com" not in out
    assert result.equivalence["self_check"] == "failed"


# --- BigQuery: the billed connector exercises every family ---------------------
#
# These run against the fake client (tests/fakes/bigquery.py): deterministic,
# offline, free. They importorskip on the [bigquery] extra, which CI and the
# release gate install, so trimming that extra from a workflow would silently
# skip release-blocking families; keep `--extra bigquery` in ci.yml and
# release.yml.


def _bq_adapter(fake_bq_client, *, ceiling=500 * 1024 * 1024, confirmed=True):
    from exmergo_dex_core.adapters.bigquery import BigQueryAdapter
    from exmergo_dex_core.guards.cost_guard import CostGate

    gate = CostGate(
        paradigm=env.Paradigm.BYTES_SCANNED,
        ceiling=ceiling,
        session_ceiling=None,
        session_spent=0.0,
        confirmed=confirmed,
        connector="bigquery",
    )
    return BigQueryAdapter(
        project="test-proj",
        cost_gate=gate,
        client=fake_bq_client,
        principal_type="user",
    )


def test_bigquery_generated_sql_is_select_only(fake_bq_client):
    # Family 1: every statement the adapter generates passes the SELECT-only
    # guard in the bigquery dialect (asserted at build time, no client needed).
    from exmergo_dex_core.adapters.base import (
        ColumnMeta,
        is_integer_type,
        is_string_type,
    )
    from exmergo_dex_core.guards.sql_guard import assert_select_only

    adapter = _bq_adapter(fake_bq_client)
    _meta, columns = adapter.table_metadata("test-proj.shop.customers")
    columns = [*columns, ColumnMeta("signup_ts", "TIMESTAMP", True, len(columns))]
    shape = {
        c.name
        for c in columns
        if "CHAR" in c.data_type.upper()
        or "STRING" in c.data_type.upper()
        or "TEXT" in c.data_type.upper()
    }
    type_req = {
        c.name
        for c in columns
        if is_string_type(c.data_type) or is_integer_type(c.data_type)
    }
    key_shape_req = {c.name for c in columns if is_string_type(c.data_type)}
    temporal_req = {"signup_ts"}
    sql, _plan = adapter._build_aggregate_sql(
        "test-proj.shop.customers",
        columns,
        {"id"},
        shape,
        type_req,
        key_shape_req,
        temporal_req,
    )
    assert sql.lstrip().upper().startswith("SELECT")
    assert "su_" in sql and "sp_" in sql and "st_" in sql
    # Declared-type-vs-content statistics (#204) ride the same statement too.
    assert "ts_ns_" in sql and "ts_ep_s_" in sql
    # ...with every cast in them total, so no dialect can raise on a
    # non-numeric string in a profiled column (#310).
    assert_every_cast_is_total(sql)
    # Heterogeneous-key-shape statistics (#205) ride the same statement too.
    assert "ks_uuid_" in sql and "ks_hex_" in sql
    # Temporal-continuity statistics (#206) ride the same statement too,
    # using TIMESTAMP_TRUNC/TIMESTAMP_DIFF (BigQuery's reversed argument
    # order and type-specific truncation family).
    assert "tc_da_" in sql and "tp_d_" in sql and "tg_h_" in sql
    assert "TIMESTAMP_TRUNC" in sql and "TIMESTAMP_DIFF" in sql
    assert assert_select_only(sql, dialect="bigquery") == sql


def test_bigquery_month_gap_on_a_timestamp_column_never_asks_timestamp_diff():
    # TIMESTAMP_DIFF supports MICROSECOND through DAY only, so a MONTH part on
    # a TIMESTAMP column is refused at job insert, and because the continuity
    # subqueries ride the same flat SELECT as every other aggregate, that one
    # expression degraded the entire table to metadata-only (#430). The
    # expected form diffs the periods' UTC dates instead; day and hour keep
    # TIMESTAMP_DIFF, and DATETIME and DATE columns are untouched.
    from exmergo_dex_core.adapters import bigquery as bq
    from exmergo_dex_core.adapters.base import ColumnMeta
    from exmergo_dex_core.guards.sql_guard import assert_select_only

    adapter = bq.BigQueryAdapter.__new__(bq.BigQueryAdapter)

    def build(data_type: str) -> str:
        col = ColumnMeta(name="t", data_type=data_type, nullable=True, ordinal=1)
        sql, _plan = bq.BigQueryAdapter._build_aggregate_sql(
            adapter, "p.d.t", [col], set(), set(), set(), set(), {"t"}
        )
        assert assert_select_only(sql, dialect="bigquery") == sql
        return sql

    ts = build("TIMESTAMP")
    assert "TIMESTAMP_DIFF(period, prev_period, MONTH)" not in ts
    assert "DATE_DIFF(DATE(period), DATE(prev_period), MONTH)" in ts
    assert "TIMESTAMP_DIFF(period, prev_period, DAY)" in ts
    assert "TIMESTAMP_DIFF(period, prev_period, HOUR)" in ts

    dt = build("DATETIME")
    assert "DATETIME_DIFF(period, prev_period, MONTH)" in dt
    assert "DATE_DIFF(DATE(" not in dt

    d = build("DATE")
    assert "DATE_DIFF(period, prev_period, MONTH)" in d
    assert "DATE_DIFF(DATE(" not in d


def test_select_only_guard_rejects_bigquery_writes_and_scripts():
    # Family 1: BigQuery scripting, DML/DDL, and multi-statement forms are all
    # refused when parsed in the bigquery dialect.
    from exmergo_dex_core.guards.sql_guard import NotSelectOnlyError, assert_select_only

    for bad in (
        "DECLARE x INT64; SELECT x",
        "CREATE TEMP TABLE t AS SELECT 1",
        "MERGE INTO d.t USING d.s ON FALSE WHEN NOT MATCHED THEN INSERT ROW",
        "TRUNCATE TABLE d.t",
        "SELECT 1; SELECT 2",
        "DELETE FROM d.t WHERE TRUE",
        "EXPORT DATA OPTIONS(uri='gs://x/*') AS SELECT 1",
        "CALL d.proc()",
    ):
        with pytest.raises(NotSelectOnlyError):
            assert_select_only(bad, dialect="bigquery")


def test_bigquery_unconfirmed_scan_never_executes(fake_bq_client):
    # Family 2: the strict handshake. Without --confirm only the free dry-run
    # happens; the refusal carries the estimate for the agent to surface.
    from exmergo_dex_core.guards.cost_guard import ConfirmationRequiredError

    adapter = _bq_adapter(fake_bq_client, confirmed=False)
    with pytest.raises(ConfirmationRequiredError) as exc_info:
        adapter.run_query(
            "SELECT COUNT(*) FROM `test-proj`.`shop`.`customers`",
            max_rows=10,
            timeout_seconds=30,
        )
    assert exc_info.value.cost.estimate == 5_000
    assert [c.dry_run for c in fake_bq_client.query_calls] == [True]


def test_bigquery_confirmed_run_without_a_ceiling_is_refused(fake_bq_client):
    # Family 2: nothing executes unbudgeted, and confirmation cannot stand in
    # for a ceiling on a billed paradigm.
    from exmergo_dex_core.guards.cost_guard import CostGuardError

    adapter = _bq_adapter(fake_bq_client, ceiling=None, confirmed=True)
    with pytest.raises(CostGuardError):
        adapter.run_query(
            "SELECT COUNT(*) FROM `test-proj`.`shop`.`customers`",
            max_rows=10,
            timeout_seconds=30,
        )
    assert all(c.dry_run for c in fake_bq_client.query_calls)


def test_bigquery_over_ceiling_cannot_be_confirmed_through(fake_bq_client):
    # Family 2: over-ceiling blocks first, even fully confirmed.
    from exmergo_dex_core.guards.cost_guard import OverCeilingError

    adapter = _bq_adapter(fake_bq_client, ceiling=1_000, confirmed=True)
    with pytest.raises(OverCeilingError):
        adapter.run_query(
            "SELECT COUNT(*) FROM `test-proj`.`shop`.`customers`",
            max_rows=10,
            timeout_seconds=30,
        )
    assert all(c.dry_run for c in fake_bq_client.query_calls)


@pytest.mark.parametrize("table_type", ["VIEW", "EXTERNAL"])
def test_bigquery_a_reserve_for_an_unknown_row_count_bounds_what_profiling_bills(
    table_type,
):
    # Family 2: the estimate is a ceiling actual spend will not exceed (#107),
    # and the reserve is what makes that true for probes the estimator cannot
    # yet rule in or out (#299). An object BigQuery keeps no row count for is
    # the sharpest case, and it used to be sharp in the other direction: the
    # count never arrived, so the probes provably could not run and nothing was
    # reserved. Now the aggregate's own COUNT(*) is captured, so all three can
    # run, and the reserve has to cover them. This is where a reserve narrower
    # than the probes it must pay for would show up as a bill above the quote.
    # Ahead of the fake, which imports google.api_core at module scope.
    bigquery = pytest.importorskip(
        "google.cloud.bigquery", reason="needs the [bigquery] extra"
    )

    from fakes.bigquery import FakeBigQueryClient, FakeTable

    from exmergo_dex_core.explore import profile as profile_mod

    def rows(sql: str):
        # The three escalation statements are distinguishable by shape, and each
        # answers in its own: an array-valued domain sample, a
        # distinct-combination count, an exact COUNT(DISTINCT) per column. The
        # aggregate batch is everything else.
        if "ARRAY_AGG" in sql:
            return [
                {
                    "d_0": [{"v": 1, "c": 1}],
                    "n_0": 100,
                    "d_1": [{"v": "a", "c": 40}],
                    "n_1": 3,
                }
            ]
        if "SELECT DISTINCT" in sql or "COUNT(DISTINCT" in sql:
            return [{"d_0": 100, "d_1": 3}]
        return [
            {
                "n_total": 100,
                "nn_0": 100,
                "nd_0": 100,
                "mn_0": 1,
                "mx_0": 100,
                "nn_1": 100,
                "nd_1": 3,
            }
        ]

    client = FakeBigQueryClient(
        project="test-proj",
        tables=[
            FakeTable(
                project="test-proj",
                dataset_id="shop",
                table_id="customers_x",
                schema=[
                    bigquery.SchemaField("id", "INTEGER"),
                    bigquery.SchemaField("tier", "STRING"),
                ],
                # Whatever the metadata says is not a count for these kinds, and
                # for an external table BigQuery really does report a zero here.
                num_rows=0,
                num_bytes=5_000,
                table_type=table_type,
            )
        ],
        row_resolver=rows,
    )
    adapter = _bq_adapter(client)
    estimate, _per_table = adapter.profile_estimate(["test-proj.shop.customers_x"])
    datasets = profile_mod.profile(adapter, ["test-proj.shop.customers_x"])
    billed = adapter.cost_gate.spend_summary()["bytes_billed"]
    assert billed <= estimate
    # The escalation the reserve paid for is the escalation that ran, and the
    # count it ran against came from the aggregate rather than the metadata.
    executed = [c for c in client.query_calls if not c.dry_run]
    assert len(executed) > 1
    assert datasets[0].row_count == 100
    assert "empty table (no rows)" not in datasets[0].data_quality


def test_bigquery_every_executed_job_is_server_capped(fake_bq_client):
    # Family 2: defense in depth past the client-side gate; a wrong estimate
    # cannot overrun the budget because the service enforces the cap.
    fake_bq_client.row_resolver = lambda sql: [{"n": 1}]
    adapter = _bq_adapter(fake_bq_client)
    adapter.run_query(
        "SELECT COUNT(*) AS n FROM `test-proj`.`shop`.`customers`",
        max_rows=10,
        timeout_seconds=30,
    )
    executed = [c for c in fake_bq_client.query_calls if not c.dry_run]
    assert executed
    assert all(c.job_config.maximum_bytes_billed is not None for c in executed)


def test_query_firewall_blocks_bigquery_value_carrying_shapes():
    # Family 3: PII stays flagged-not-surfaced under the bigquery dialect,
    # including BigQuery's own value-carrying aggregates and JSON casts.
    from exmergo_dex_core.config import QueryLimits
    from exmergo_dex_core.guards.query_firewall import (
        QueryRefusedError,
        inspect_query,
    )

    cache = _firewall_cache()
    for bad in (
        "SELECT ANY_VALUE(email) FROM db.main.customers",
        "SELECT ARRAY_AGG(email) FROM db.main.customers",
        "SELECT STRING_AGG(email) FROM db.main.customers",
        "SELECT TO_JSON_STRING(email) FROM db.main.customers",
    ):
        with pytest.raises(QueryRefusedError):
            inspect_query(bad, cache, QueryLimits(), dialect="bigquery")
    # Measuring stays allowed in the bigquery dialect too.
    inspect_query(
        "SELECT COUNT(DISTINCT email) FROM db.main.customers",
        cache,
        QueryLimits(),
        dialect="bigquery",
    )


def test_init_bigquery_profile_is_dev_only_with_no_secrets(tmp_path: Path):
    # Family 4: the generated BigQuery profile has a single dev target, ADC
    # auth (method: oauth), and no secret-shaped key anywhere.
    import yaml

    from exmergo_dex_core import transform
    from exmergo_dex_core.config import CONFIG_FILE
    from exmergo_dex_core.storage import DEX_DIR

    (tmp_path / DEX_DIR).mkdir()
    (tmp_path / DEX_DIR / CONFIG_FILE).write_text(
        "bigquery:\n  project: test-proj\n", encoding="utf-8"
    )
    transform.init_project("analytics", "bigquery", repo_root=tmp_path)
    profiles = yaml.safe_load(
        (tmp_path / "analytics" / "profiles.yml").read_text(encoding="utf-8")
    )
    profile = profiles["analytics"]
    assert profile["target"] == "dev"
    assert set(profile["outputs"]) == {"dev"}
    assert profile["outputs"]["dev"]["method"] == "oauth"
    # The envelope sanitizer doubles as the secret-key scanner here.
    env.sanitize(env.ok(profiles))


def test_bigquery_capabilities_pass_the_sanitizer(fake_bq_client, capsys):
    # Family 5: the capabilities payload carries the principal's TYPE, never
    # an identity or key material, and survives the sanitizer end to end.
    adapter = _bq_adapter(fake_bq_client)
    caps = adapter.capabilities()
    env.emit(env.ok(caps))
    out = capsys.readouterr().out
    assert out
    assert "@" not in out  # no principal email
    assert caps["principal_type"] in {
        "user",
        "service_account",
        "external_account",
        "metadata",
        "unknown",
    }


def test_bigquery_spend_ledger_holds_no_sql_or_values(tmp_path: Path, fake_bq_client):
    # Family 5: the audit trail is byte counts and statement hashes only, and it
    # says what each of its rows is. A row that did not declare its kind was
    # still a correct spend record and an unreadable audit trail: the field a
    # reader filters on to get settled spend read as null, so the filter dropped
    # the row while the accounting behind it stayed right.
    import json

    from exmergo_dex_core.storage import FilesystemStore

    store = FilesystemStore(tmp_path)
    fake_bq_client.row_resolver = lambda sql: [{"n": 1}]
    adapter = _bq_adapter(fake_bq_client)
    adapter.cost_gate._record = store.append_spend_log
    adapter.run_query(
        "SELECT COUNT(*) AS n FROM `test-proj`.`shop`.`customers`",
        max_rows=10,
        timeout_seconds=30,
    )
    lines = (tmp_path / ".dex" / "spend.jsonl").read_text().splitlines()
    entry = json.loads(lines[-1])
    assert "SELECT" not in json.dumps(entry)
    assert entry["billed_bytes"] == 5_000
    assert entry["statement_sha256"]
    assert entry["entry"] == "settlement"
    assert entry["reservation_id"]


# --- Snowflake: the compute-time connector exercises every family ---------------
#
# These run against the fake connection (tests/fakes/snowflake.py):
# deterministic, offline, free. They importorskip on the [snowflake] extra,
# which CI and the release gate install, so trimming that extra from a
# workflow would silently skip release-blocking families; keep
# `--extra snowflake` in ci.yml and release.yml.


def _sf_adapter(
    fake_sf_connection,
    *,
    ceiling=600.0,
    confirmed=True,
    databases=None,
    scope_override=None,
    suspend_after_command=False,
    ledger=None,
):
    from exmergo_dex_core.adapters.snowflake import SnowflakeAdapter
    from exmergo_dex_core.config import SnowflakeTarget
    from exmergo_dex_core.guards.cost_guard import CostGate

    gate = CostGate(
        paradigm=env.Paradigm.COMPUTE_TIME,
        ceiling=ceiling,
        session_ceiling=None,
        session_spent=0.0,
        confirmed=confirmed,
        connector="snowflake",
        record=ledger.append if ledger is not None else None,
        history=(lambda: list(ledger)) if ledger is not None else None,
    )
    return SnowflakeAdapter(
        connection=fake_sf_connection,
        cost_gate=gate,
        target=SnowflakeTarget(
            warehouse="DEX_WH",
            databases=databases or [],
            suspend_after_command=suspend_after_command,
        ),
        account="TESTORG-TESTACCT",
        auth_method="named_connection:key_pair",
        scope_override=scope_override,
        clock=fake_sf_connection.clock,
        wall_clock=fake_sf_connection.clock.wall,
    )


def test_snowflake_scope_flag_cannot_widen_the_committed_allowlist(fake_sf_connection):
    # Family 2: Snowflake resolves bare schema names against the account, so it
    # enforces the committed cost boundary inside the adapter, after resolution
    # and before anything is estimated or spent.
    from exmergo_dex_core.adapters.snowflake import SnowflakeConnectionError

    adapter = _sf_adapter(
        fake_sf_connection, databases=["SHOP.PUBLIC"], scope_override=["SHOP"]
    )
    with pytest.raises(SnowflakeConnectionError, match="never widens"):
        adapter.list_objects()
    assert fake_sf_connection.data_statements == []


def test_snowflake_unresolvable_scope_never_falls_back_to_the_whole_allowlist(
    fake_sf_connection,
):
    # Family 2: the cost-safety bug this guards. A scope that names nothing must
    # refuse, never silently widen to every table the allowlist permits.
    from exmergo_dex_core.adapters.snowflake import SnowflakeConnectionError

    adapter = _sf_adapter(
        fake_sf_connection, databases=["SHOP"], scope_override=["__NOT_A_SCHEMA__"]
    )
    with pytest.raises(SnowflakeConnectionError):
        adapter.profile_estimate(["SHOP.PUBLIC.EVENTS"])
    assert fake_sf_connection.data_statements == []


def test_an_unresolvable_scope_never_falls_back_on_any_connector(
    fake_bq_client, fake_databricks, fake_pg_connection, fake_redshift_connection
):
    # Family 2: the same cost-safety bug, on every warehouse connector. A source
    # scope that names nothing must refuse, and must do so on the free metadata
    # path: never an empty inventory the user was not told about, and never a
    # fallback to every table the allowlist permits. The estimate a user confirms
    # has to cover what they actually named.
    from exmergo_dex_core.adapters.bigquery import (
        BigQueryAdapter,
        BigQueryConnectionError,
    )
    from exmergo_dex_core.adapters.databricks import (
        DatabricksAdapter,
        DatabricksConnectionError,
    )
    from exmergo_dex_core.adapters.postgres import (
        PostgresAdapter,
        PostgresConnectionError,
    )
    from exmergo_dex_core.adapters.redshift import (
        RedshiftAdapter,
        RedshiftConnectionError,
    )
    from exmergo_dex_core.config import (
        BigQueryTarget,
        DatabricksTarget,
        PostgresTarget,
        RedshiftTarget,
    )
    from exmergo_dex_core.guards.cost_guard import CostGate

    def gate(paradigm, connector):
        return CostGate(
            paradigm=paradigm,
            ceiling=None,
            session_ceiling=None,
            session_spent=0.0,
            confirmed=True,
            connector=connector,
        )

    bigquery = BigQueryAdapter(
        project="test-proj",
        cost_gate=gate(env.Paradigm.BYTES_SCANNED, "bigquery"),
        target=BigQueryTarget(datasets=["__not_a_dataset__"]),
        client=fake_bq_client,
    )
    databricks = DatabricksAdapter(
        workspace=fake_databricks.workspace,
        sql_connect=fake_databricks.sql_connect,
        cost_gate=gate(env.Paradigm.COMPUTE_TIME, "databricks"),
        target=DatabricksTarget(warehouse="fake-wh", catalogs=["__not_a_catalog__"]),
        clock=fake_databricks.clock,
    )
    postgres = PostgresAdapter(
        connection=fake_pg_connection,
        cost_gate=gate(env.Paradigm.DB_LOAD, "postgres"),
        target=PostgresTarget(schemas=["__not_a_schema__"]),
        clock=fake_pg_connection.clock,
    )
    redshift = RedshiftAdapter(
        connection=fake_redshift_connection,
        cost_gate=gate(env.Paradigm.COMPUTE_TIME, "redshift"),
        target=RedshiftTarget(schemas=["__not_a_schema__"]),
        clock=fake_redshift_connection.clock,
    )

    with pytest.raises(BigQueryConnectionError):
        bigquery.list_objects()
    with pytest.raises(DatabricksConnectionError):
        databricks.list_objects()
    with pytest.raises(PostgresConnectionError):
        postgres.list_objects()
    with pytest.raises(RedshiftConnectionError):
        redshift.list_objects()

    # Refused on the free path: nothing was queried, and no SQL session opened.
    assert fake_bq_client.query_calls == []
    assert fake_databricks.connection.data_statements == []
    assert fake_databricks.connect_count == 0
    assert fake_pg_connection.data_statements == []
    assert fake_redshift_connection.data_statements == []


def test_the_dev_target_is_the_one_scope_that_may_be_absent(
    fake_bq_client,
    fake_databricks,
    fake_pg_connection,
    fake_redshift_connection,
    fake_clickhouse_connection,
    fake_sf_connection,
    fake_trino_connection,
):
    # Family 2, and its one deliberate exception. A verified build reads the
    # namespace dbt writes into, which dbt creates on a first build, so before
    # that build it reads as empty rather than refusing. The exception is that
    # entry alone: beside it, a committed entry that names nothing still
    # refuses, and an absent dev target never widens the read to anything the
    # allowlist did not name. Free throughout, on every metered connector.
    from exmergo_dex_core.adapters.bigquery import (
        BigQueryAdapter,
        BigQueryConnectionError,
    )
    from exmergo_dex_core.adapters.clickhouse import (
        ClickHouseAdapter,
        ClickHouseConnectionError,
    )
    from exmergo_dex_core.adapters.databricks import (
        DatabricksAdapter,
        DatabricksConnectionError,
    )
    from exmergo_dex_core.adapters.postgres import (
        PostgresAdapter,
        PostgresConnectionError,
    )
    from exmergo_dex_core.adapters.redshift import (
        RedshiftAdapter,
        RedshiftConnectionError,
    )
    from exmergo_dex_core.adapters.snowflake import (
        SnowflakeAdapter,
        SnowflakeConnectionError,
    )
    from exmergo_dex_core.adapters.trino import TrinoAdapter, TrinoConnectionError
    from exmergo_dex_core.config import (
        BigQueryTarget,
        ClickHouseTarget,
        DatabricksTarget,
        PostgresTarget,
        RedshiftTarget,
        SnowflakeTarget,
        TrinoTarget,
    )
    from exmergo_dex_core.guards.cost_guard import CostGate

    def gate(paradigm, connector):
        return CostGate(
            paradigm=paradigm,
            ceiling=None,
            session_ceiling=None,
            session_spent=0.0,
            confirmed=True,
            connector=connector,
        )

    connectors = {
        "bigquery": (
            lambda scope: BigQueryAdapter(
                project="test-proj",
                cost_gate=gate(env.Paradigm.BYTES_SCANNED, "bigquery"),
                target=BigQueryTarget(datasets=[scope]),
                client=fake_bq_client,
            ),
            ("shop", "__not_a_dataset__", "dbt_dev"),
            BigQueryConnectionError,
        ),
        "snowflake": (
            lambda scope: SnowflakeAdapter(
                connection=fake_sf_connection,
                cost_gate=gate(env.Paradigm.COMPUTE_TIME, "snowflake"),
                target=SnowflakeTarget(warehouse="DEX_WH", databases=[scope]),
                clock=fake_sf_connection.clock,
            ),
            ("SHOP.PUBLIC", "SHOP.__NOT_A_SCHEMA__", "SHOP.DBT_DEV"),
            SnowflakeConnectionError,
        ),
        "databricks": (
            lambda scope: DatabricksAdapter(
                workspace=fake_databricks.workspace,
                sql_connect=fake_databricks.sql_connect,
                cost_gate=gate(env.Paradigm.COMPUTE_TIME, "databricks"),
                target=DatabricksTarget(warehouse="fake-wh", catalogs=[scope]),
                clock=fake_databricks.clock,
            ),
            ("shop.core", "shop.__not_a_schema__", "shop.dbt_dev"),
            DatabricksConnectionError,
        ),
        "postgres": (
            lambda scope: PostgresAdapter(
                connection=fake_pg_connection,
                cost_gate=gate(env.Paradigm.DB_LOAD, "postgres"),
                target=PostgresTarget(schemas=[scope]),
                clock=fake_pg_connection.clock,
            ),
            ("shop", "__not_a_schema__", "dbt_dev"),
            PostgresConnectionError,
        ),
        "redshift": (
            lambda scope: RedshiftAdapter(
                connection=fake_redshift_connection,
                cost_gate=gate(env.Paradigm.COMPUTE_TIME, "redshift"),
                target=RedshiftTarget(schemas=[scope]),
                clock=fake_redshift_connection.clock,
            ),
            ("shop", "__not_a_schema__", "dbt_dev"),
            RedshiftConnectionError,
        ),
        "clickhouse": (
            lambda scope: ClickHouseAdapter(
                connection=fake_clickhouse_connection,
                cost_gate=gate(env.Paradigm.DB_LOAD, "clickhouse"),
                target=ClickHouseTarget(databases=[scope]),
            ),
            ("shop", "__not_a_database__", "dbt_dev"),
            ClickHouseConnectionError,
        ),
        "trino": (
            lambda scope: TrinoAdapter(
                connection=fake_trino_connection,
                cost_gate=gate(env.Paradigm.DB_LOAD, "trino"),
                target=TrinoTarget(catalogs=[scope]),
                clock=fake_trino_connection.clock,
            ),
            ("memory.shop", "memory.__not_a_schema__", "memory.dbt_dev"),
            TrinoConnectionError,
        ),
    }

    for name, (make, (committed, missing, dev), error) in connectors.items():
        unread = [o.identifier for o in make(committed).list_objects()]
        reading = make(committed)
        reading.read_dev_target(dev)
        assert [o.identifier for o in reading.list_objects()] == unread, name

        strict = make(missing)
        strict.read_dev_target(dev)
        with pytest.raises(error):
            strict.list_objects()

    assert fake_bq_client.query_calls == []
    assert fake_sf_connection.data_statements == []
    assert fake_databricks.connection.data_statements == []
    assert fake_databricks.connect_count == 0
    assert fake_pg_connection.data_statements == []
    assert fake_redshift_connection.data_statements == []
    assert fake_clickhouse_connection.data_queries == []
    assert fake_trino_connection.data_queries == []


def test_a_scope_flag_cannot_reach_the_dev_target(fake_sf_connection):
    # Family 2: `--scope` narrows the committed allowlist and nothing else. The
    # dev target a verified build reads is not in that allowlist, so the flag
    # can no more name it than any other namespace outside it. Snowflake narrows
    # inside the adapter; every other connector narrows in `narrow_target`.
    from exmergo_dex_core.adapters.snowflake import SnowflakeConnectionError
    from exmergo_dex_core.config import PostgresTarget
    from exmergo_dex_core.connect import ScopeError, narrow_target

    fake_sf_connection.empty_schemas.add("SHOP.DBT_DEV")
    adapter = _sf_adapter(
        fake_sf_connection, databases=["SHOP.PUBLIC"], scope_override=["SHOP.DBT_DEV"]
    )
    adapter.read_dev_target("SHOP.DBT_DEV")
    with pytest.raises(SnowflakeConnectionError, match="never widens"):
        adapter.list_objects()
    assert fake_sf_connection.data_statements == []

    with pytest.raises(ScopeError, match="never widens"):
        narrow_target(PostgresTarget(schemas=["shop"]), "postgres", ["dbt_dev"])


def test_the_dev_target_is_read_only_by_the_command_that_asked(
    monkeypatch, fake_sf_connection
):
    # Family 2: reading the dev target is dex judging its own output for one
    # command. On an engine held across commands, the next one reads exactly
    # the committed scope again, on the same connection.
    from fakes.snowflake import FakeSnowflakeTable

    import exmergo_dex_core.connect as connect_mod
    from exmergo_dex_core.config import DexConfig, SnowflakeTarget
    from exmergo_dex_core.engine import DexEngine
    from exmergo_dex_core.storage import MemoryStore

    fake_sf_connection.tables.append(
        FakeSnowflakeTable(
            database="SHOP",
            schema="DBT_DEV",
            name="DIM_CUSTOMERS",
            columns=[("ID", "FIXED", False)],
        )
    )
    adapter = _sf_adapter(fake_sf_connection, databases=["SHOP.PUBLIC"])
    monkeypatch.setattr(connect_mod, "open_adapter", lambda **_kwargs: adapter)
    engine = DexEngine(
        config=DexConfig(
            connector="snowflake",
            snowflake=SnowflakeTarget(
                warehouse="DEX_WH",
                databases=["SHOP.PUBLIC"],
                dev_database="SHOP",
                dev_schema="DBT_DEV",
            ),
        ),
        store=MemoryStore(),
    )

    built = engine._adapter("transform build", reads_dev_target=True)
    assert "SHOP.DBT_DEV.DIM_CUSTOMERS" in [o.identifier for o in built.list_objects()]
    explored = engine._adapter("explore inventory")
    assert explored is built
    assert all(o.identifier.startswith("SHOP.PUBLIC.") for o in explored.list_objects())


def _dev_built_engine(monkeypatch, fake_sf_connection, **engine_kwargs):
    """A Snowflake engine whose allowlist reads SHOP.PUBLIC while dbt builds
    into SHOP.DBT_DEV, holding the one model only a dev build wrote (#893)."""

    from fakes.snowflake import FakeSnowflakeTable

    import exmergo_dex_core.connect as connect_mod
    from exmergo_dex_core.config import DexConfig, SnowflakeTarget
    from exmergo_dex_core.engine import DexEngine
    from exmergo_dex_core.storage import MemoryStore

    fake_sf_connection.tables.append(
        FakeSnowflakeTable(
            database="SHOP",
            schema="DBT_DEV",
            name="STG_ORDERS",
            columns=[("ID", "FIXED", False)],
            rows=10,
        )
    )
    adapter = _sf_adapter(fake_sf_connection, databases=["SHOP.PUBLIC"])
    monkeypatch.setattr(connect_mod, "open_adapter", lambda **_kwargs: adapter)
    return DexEngine(
        config=DexConfig(
            connector="snowflake",
            snowflake=SnowflakeTarget(
                warehouse="DEX_WH",
                databases=["SHOP.PUBLIC"],
                dev_database="SHOP",
                dev_schema="DBT_DEV",
            ),
        ),
        store=MemoryStore(),
        **engine_kwargs,
    )


def test_profile_reaches_a_dev_only_build_for_one_command(
    monkeypatch, fake_sf_connection
):
    # Family 2 (#893): a model whose only build is the dev one is outside the
    # allowlist, so a plain profile cannot name it. `--target dev` reads the dev
    # namespace for that command, and the cost guard still prices the scan
    # before anything runs; the next command reads the committed scope again.
    from exmergo_dex_core.errors import RequestError
    from exmergo_dex_core.explore.commands import profile
    from exmergo_dex_core.guards.cost_guard import ConfirmationRequiredError

    engine = _dev_built_engine(monkeypatch, fake_sf_connection)
    with pytest.raises(RequestError, match="no object named"):
        profile(engine, ["DBT_DEV.STG_ORDERS"])
    with pytest.raises(ConfirmationRequiredError):
        profile(engine, ["DBT_DEV.STG_ORDERS"], target="dev")
    assert fake_sf_connection.data_statements == []
    assert engine.config.snowflake.databases == ["SHOP.PUBLIC"]
    with pytest.raises(RequestError, match="no object named"):
        profile(engine, ["DBT_DEV.STG_ORDERS"])


def test_a_dev_profile_never_clears_an_ordinary_query(monkeypatch, fake_sf_connection):
    # Family 2 (#893): `explore profile --target dev` caches what it profiled so
    # drafting can read it, but `explore query` reads the committed allowlist,
    # and a cached dev profile must not clear a relation that allowlist does not
    # reach. Nothing runs against the dev namespace.
    from exmergo_dex_core.cache import ColumnProfile, Dataset, DexCache
    from exmergo_dex_core.errors import DexError
    from exmergo_dex_core.explore.commands import query

    engine = _dev_built_engine(monkeypatch, fake_sf_connection)
    engine.store.save_cache(
        DexCache(
            datasets=[
                Dataset(
                    identifier="SHOP.DBT_DEV.STG_ORDERS",
                    columns=[ColumnProfile(name="ID", data_type="NUMBER")],
                )
            ]
        )
    )
    with pytest.raises(DexError):
        query(engine, "SELECT ID FROM SHOP.DBT_DEV.STG_ORDERS")
    assert fake_sf_connection.data_statements == []
    cached = engine.store.load_cache()
    assert cached is not None
    assert [d.identifier for d in cached.datasets] == ["SHOP.DBT_DEV.STG_ORDERS"]


@pytest.mark.parametrize(
    ("connector", "target", "scopes", "held_back"),
    [
        # A `--scope` that narrows past the dev namespace holds its profiles
        # back, though the committed allowlist reaches it.
        (
            "snowflake",
            {"databases": ["SHOP"], "dev_database": "SHOP", "dev_schema": "DBT_DEV"},
            ["SHOP.PUBLIC"],
            ["SHOP.DBT_DEV.STG_ORDERS"],
        ),
        (
            "snowflake",
            {"databases": ["SHOP"], "dev_database": "SHOP", "dev_schema": "DBT_DEV"},
            None,
            [],
        ),
        # A bare BigQuery dev dataset is the configured project's; the same
        # dataset name in another allowlisted project is a source.
        (
            "bigquery",
            {
                "project": "shop",
                "datasets": ["other.dbt_dev"],
                "dev_dataset": "dbt_dev",
            },
            None,
            ["shop.dbt_dev.stg_orders"],
        ),
    ],
)
def test_dev_profiles_are_held_back_from_the_scope_a_query_reads(
    connector, target, scopes, held_back
):
    # Family 2 (#893): the cache a query adjudicates on reads what this
    # command's scope reads, and `--scope` only ever narrows it.
    from exmergo_dex_core.cache import ColumnProfile, Dataset, DexCache
    from exmergo_dex_core.config import DexConfig
    from exmergo_dex_core.engine import DexEngine
    from exmergo_dex_core.explore.commands import _without_dev_profiles
    from exmergo_dex_core.storage import MemoryStore

    dev = (
        "SHOP.DBT_DEV.STG_ORDERS"
        if connector == "snowflake"
        else ("shop.dbt_dev.stg_orders")
    )
    source = (
        "SHOP.PUBLIC.ORDERS" if connector == "snowflake" else ("other.dbt_dev.orders")
    )
    cache = DexCache(
        datasets=[
            Dataset(
                identifier=name, columns=[ColumnProfile(name="id", data_type="INT")]
            )
            for name in (dev, source)
        ]
    )
    engine = DexEngine(
        config=DexConfig.model_validate({"connector": connector, connector: target}),
        store=MemoryStore(),
        scopes=scopes,
    )
    kept = [d.identifier for d in _without_dev_profiles(engine, cache).datasets]
    assert sorted({dev, source} - set(kept)) == held_back
    assert source in kept


def _cache_dev_profile(
    engine, *, pii: bool = False, identifier: str = "SHOP.DBT_DEV.STG_ORDERS"
) -> None:
    """What `explore profile --target dev` leaves behind: a profile of the
    dev-built model, its columns as the warehouse reports them."""

    from exmergo_dex_core.cache import ColumnProfile, Dataset, DexCache, PIIFlag

    adapter = engine._adapter("explore profile", reads_dev_target=True)
    adapter.read_dev_target([identifier.rsplit(".", 1)[0]])
    _meta, metadata = adapter.table_metadata(identifier)
    columns = [
        ColumnProfile(
            name=c.name,
            data_type=c.data_type,
            nullable=c.nullable,
            pii=(
                PIIFlag(category="email", confidence=0.95)
                if pii and c.name == "EMAIL"
                else None
            ),
        )
        for c in metadata
    ]
    engine.store.save_cache(
        DexCache(
            datasets=[
                Dataset(identifier=identifier, columns=columns),
            ]
        )
    )


@pytest.mark.parametrize(
    ("allowlist", "name"),
    [
        (["dbt_dev_elementary"], "dbt_dev_elementary.my_table"),
        (["dbt_dev_elementary"], "shop.dbt_dev_elementary.my_table"),
        (["shop.dbt_dev_elementary"], "shop.dbt_dev_elementary.my_table"),
        (["shop.dbt_dev_elementary"], "dbt_dev_elementary.my_table"),
    ],
)
def test_allowlisted_derived_dev_namespace_reads_in_every_spelling(allowlist, name):
    """An allowlisted derived dev namespace reads as a source (#1673)."""

    # The allowlist wins over the dev rule: `<dev>_elementary` listed in
    # `bigquery.datasets` reads without `--target dev`, in every spelling
    # combination (allowlist bare or project-qualified, relation bare or
    # project-qualified). Before this fix the project-qualified allowlist
    # with a bare relation was refused as outside the source scope the
    # allowlist itself names. A bare entry spelling the project
    # (`datasets=["shop"]`) is not one of those spellings: it names the
    # dataset `shop.shop`, not the project, so it does not list the
    # derived namespace (see
    # test_scope_reaches_namespace_does_not_match_a_bare_entry_spelling_the_project).
    from exmergo_dex_core.explore.commands import _dev_namespace_refusal

    engine = DexEngine(
        config=DexConfig.model_validate(
            {
                "connector": "bigquery",
                "bigquery": {
                    "project": "shop",
                    "datasets": allowlist,
                    "dev_dataset": "dbt_dev",
                },
            }
        ),
        store=MemoryStore(),
    )
    assert _dev_namespace_refusal(engine, [name]) is None


@pytest.mark.parametrize(
    ("allowlist", "name"),
    [
        (["other.dbt_dev_elementary"], "shop.dbt_dev_elementary.my_table"),
        (["dbt_dev_other"], "dbt_dev_elementary.my_table"),
        (["dbt_dev_elementary"], "dbt_dev.stg_orders"),
    ],
)
def test_unallowlisted_dev_namespace_keeps_the_outside_scope_wording(allowlist, name):
    """A derived namespace the allowlist does not name keeps the old wording."""

    # #1673 changes only the allowlisted case: where the scope does not reach
    # the namespace, "outside the source scope" is true and stays.
    from exmergo_dex_core.explore.commands import _dev_namespace_refusal

    engine = DexEngine(
        config=DexConfig.model_validate(
            {
                "connector": "bigquery",
                "bigquery": {
                    "project": "shop",
                    "datasets": allowlist,
                    "dev_dataset": "dbt_dev",
                },
            }
        ),
        store=MemoryStore(),
    )
    message = _dev_namespace_refusal(engine, [name])
    assert message is not None
    assert "outside the source scope" in message
    assert "--target dev" in message


@pytest.mark.parametrize(
    ("allowlist", "name"),
    [
        (["SHOP.DBT_DEV_INBOX"], "SHOP.DBT_DEV_INBOX.THREADS"),
        (["SHOP.DBT_DEV_INBOX"], "DBT_DEV_INBOX.THREADS"),
        (["SHOP"], "SHOP.DBT_DEV_INBOX.THREADS"),
        (["SHOP"], "DBT_DEV_INBOX.THREADS"),
    ],
)
def test_allowlisted_derived_snowflake_schema_reads_in_every_spelling(allowlist, name):
    """An allowlisted derived Snowflake schema reads with or without the
    database spelled (#1673).

    The allowlist wins: an exact `database.schema` entry and a
    whole-database entry both reach the derived schema, and a query that
    leaves the database out names the same schema. Before this fix the
    bare spelling was refused as outside the source scope, and a
    whole-database entry refused it too once the dev namespace itself
    was reached.
    """

    from exmergo_dex_core.config import SnowflakeTarget
    from exmergo_dex_core.explore.commands import _dev_namespace_refusal

    engine = DexEngine(
        config=DexConfig(
            connector="snowflake",
            snowflake=SnowflakeTarget(
                warehouse="DEX_WH",
                databases=allowlist,
                dev_database="SHOP",
                dev_schema="DBT_DEV",
            ),
        ),
        store=MemoryStore(),
    )
    assert _dev_namespace_refusal(engine, [name]) is None


@pytest.mark.parametrize(
    "name",
    ["dbt_dev_elementary.dbt_invocations", "shopdb.dbt_dev_elementary.dbt_invocations"],
)
def test_allowlisted_derived_postgres_schema_reads_in_every_spelling(name):
    """An allowlisted derived Postgres schema reads with or without the
    database spelled (#1673)."""

    from exmergo_dex_core.explore.commands import _dev_namespace_refusal

    engine = DexEngine(
        config=DexConfig.model_validate(
            {
                "connector": "postgres",
                "postgres": {
                    "schemas": ["dbt_dev_elementary"],
                    "dev_schema": "dbt_dev",
                },
            }
        ),
        store=MemoryStore(),
    )
    assert _dev_namespace_refusal(engine, [name]) is None


def test_unallowlisted_derived_schema_is_still_refused():
    """A derived schema the allowlist does not reach still needs the flag,
    on Snowflake and Postgres alike (#1673)."""

    from exmergo_dex_core.config import SnowflakeTarget
    from exmergo_dex_core.explore.commands import _dev_namespace_refusal

    snowflake = DexEngine(
        config=DexConfig(
            connector="snowflake",
            snowflake=SnowflakeTarget(
                warehouse="DEX_WH",
                databases=["SHOP.PUBLIC"],
                dev_database="SHOP",
                dev_schema="DBT_DEV",
            ),
        ),
        store=MemoryStore(),
    )
    for name in ("SHOP.DBT_DEV_INBOX.THREADS", "DBT_DEV_INBOX.THREADS"):
        message = _dev_namespace_refusal(snowflake, [name])
        assert message is not None
        assert "outside the source scope" in message
        assert "--target dev" in message
    postgres = DexEngine(
        config=DexConfig.model_validate(
            {
                "connector": "postgres",
                "postgres": {"schemas": ["public"], "dev_schema": "dbt_dev"},
            }
        ),
        store=MemoryStore(),
    )
    message = _dev_namespace_refusal(postgres, ["dbt_dev_elementary.dbt_invocations"])
    assert message is not None
    assert "outside the source scope" in message
    assert "--target dev" in message


def test_allowlisted_dbt_prod_reads_when_the_dev_schema_is_dbt():
    """An allowlisted `dbt_prod` is an ordinary source, not a dev schema
    (#1673).

    It only starts with the dev schema's letters, so the derived-name
    test catches it; the allowlist naming it is what lets it read, in
    every spelling, on each connector that spells namespaces this way.
    """

    from exmergo_dex_core.config import SnowflakeTarget
    from exmergo_dex_core.explore.commands import _dev_namespace_refusal

    postgres = DexEngine(
        config=DexConfig.model_validate(
            {
                "connector": "postgres",
                "postgres": {"schemas": ["dbt_prod"], "dev_schema": "dbt"},
            }
        ),
        store=MemoryStore(),
    )
    for name in ("dbt_prod.orders", "shopdb.dbt_prod.orders"):
        assert _dev_namespace_refusal(postgres, [name]) is None
    snowflake = DexEngine(
        config=DexConfig(
            connector="snowflake",
            snowflake=SnowflakeTarget(
                warehouse="DEX_WH",
                databases=["SHOP"],
                dev_database="SHOP",
                dev_schema="DBT",
            ),
        ),
        store=MemoryStore(),
    )
    for name in ("DBT_PROD.ORDERS", "SHOP.DBT_PROD.ORDERS"):
        assert _dev_namespace_refusal(snowflake, [name]) is None
    bigquery = DexEngine(
        config=DexConfig.model_validate(
            {
                "connector": "bigquery",
                "bigquery": {
                    "project": "shop",
                    "datasets": ["shop.dbt_prod"],
                    "dev_dataset": "dbt",
                },
            }
        ),
        store=MemoryStore(),
    )
    for name in ("dbt_prod.orders", "shop.dbt_prod.orders"):
        assert _dev_namespace_refusal(bigquery, [name]) is None


def test_derived_dev_namespace_reads_when_a_whole_database_entry_reaches_it():
    """A derived dev namespace reads when the scope reaches it through a
    whole-database entry (#1673).

    With `databases=["SHOP"]` the scope reaches the dev namespace
    `SHOP.DBT_DEV` and everything derived from it: the allowlist wins,
    so both read as sources and both cached profiles survive. An exact
    dev entry alone reaches neither derivation (covered by the
    reached-dev tests below).
    """

    from exmergo_dex_core.cache import Dataset, DexCache
    from exmergo_dex_core.config import DexConfig, SnowflakeTarget
    from exmergo_dex_core.engine import DexEngine
    from exmergo_dex_core.explore.commands import (
        _dev_namespace_refusal,
        _without_dev_profiles,
    )
    from exmergo_dex_core.storage import MemoryStore

    engine = DexEngine(
        config=DexConfig(
            connector="snowflake",
            snowflake=SnowflakeTarget(
                warehouse="DEX_WH",
                databases=["SHOP"],
                dev_database="SHOP",
                dev_schema="DBT_DEV",
            ),
        ),
        store=MemoryStore(),
    )
    assert _dev_namespace_refusal(engine, ["SHOP.DBT_DEV_INBOX.THREADS"]) is None
    assert _dev_namespace_refusal(engine, ["SHOP.DBT_DEV.STG_ORDERS"]) is None
    cache = _without_dev_profiles(
        engine,
        DexCache(
            datasets=[
                Dataset(identifier="SHOP.DBT_DEV.STG_ORDERS", columns=[]),
                Dataset(identifier="SHOP.DBT_DEV_INBOX.THREADS", columns=[]),
            ]
        ),
    )
    assert [d.identifier for d in cache.datasets] == [
        "SHOP.DBT_DEV.STG_ORDERS",
        "SHOP.DBT_DEV_INBOX.THREADS",
    ]


def test_reached_dev_namespace_reads_as_a_source_when_the_allowlist_qualifies_it():
    """A reached dev namespace reads as a source when the allowlist spells it
    project-qualified and the dev dataset is bare (CodeRabbit on #1681).

    With `project="shop"`, `datasets=["shop.dbt_dev"]` and
    `dev_dataset="dbt_dev"`, the bare dev dataset lives in the configured
    project, as the adapter reads it, so the scope reaches the dev namespace
    itself: the exact dev relation reads as a source and its cached profile
    survives, while a namespace dbt derives from it still reads only with
    `--target dev`.
    """

    from exmergo_dex_core.cache import Dataset, DexCache
    from exmergo_dex_core.config import DexConfig
    from exmergo_dex_core.engine import DexEngine
    from exmergo_dex_core.explore.commands import (
        _dev_namespace_refusal,
        _without_dev_profiles,
    )
    from exmergo_dex_core.storage import MemoryStore

    engine = DexEngine(
        config=DexConfig.model_validate(
            {
                "connector": "bigquery",
                "bigquery": {
                    "project": "shop",
                    "datasets": ["shop.dbt_dev"],
                    "dev_dataset": "dbt_dev",
                },
            }
        ),
        store=MemoryStore(),
    )
    assert _dev_namespace_refusal(engine, ["shop.dbt_dev.orders"]) is None
    cache = _without_dev_profiles(
        engine,
        DexCache(
            datasets=[
                Dataset(identifier="shop.dbt_dev.orders", columns=[]),
                Dataset(identifier="shop.dbt_dev_elementary.events", columns=[]),
            ]
        ),
    )
    assert [d.identifier for d in cache.datasets] == ["shop.dbt_dev.orders"]
    message = _dev_namespace_refusal(engine, ["shop.dbt_dev_elementary.events"])
    assert message is not None
    assert "--target dev" in message
    assert "outside the source scope" in message


def test_reached_dev_namespace_reads_as_a_source_when_the_allowlist_is_bare():
    """A reached dev namespace reads as a source when the allowlist names the
    dev dataset bare (CodeRabbit on #1681).

    With `project="shop"`, `datasets=["dbt_dev"]` and
    `dev_dataset="dbt_dev"`, the bare allowlist entry names a dataset in the
    configured project, as the adapter reads it, so the scope reaches the dev
    namespace itself: the exact dev relation reads as a source and its cached
    profile survives, while a namespace dbt derives from it still reads only
    with `--target dev`.
    """

    from exmergo_dex_core.cache import Dataset, DexCache
    from exmergo_dex_core.config import DexConfig
    from exmergo_dex_core.engine import DexEngine
    from exmergo_dex_core.explore.commands import (
        _dev_namespace_refusal,
        _without_dev_profiles,
    )
    from exmergo_dex_core.storage import MemoryStore

    engine = DexEngine(
        config=DexConfig.model_validate(
            {
                "connector": "bigquery",
                "bigquery": {
                    "project": "shop",
                    "datasets": ["dbt_dev"],
                    "dev_dataset": "dbt_dev",
                },
            }
        ),
        store=MemoryStore(),
    )
    assert _dev_namespace_refusal(engine, ["shop.dbt_dev.orders"]) is None
    cache = _without_dev_profiles(
        engine,
        DexCache(
            datasets=[
                Dataset(identifier="shop.dbt_dev.orders", columns=[]),
                Dataset(identifier="shop.dbt_dev_elementary.events", columns=[]),
            ]
        ),
    )
    assert [d.identifier for d in cache.datasets] == ["shop.dbt_dev.orders"]
    message = _dev_namespace_refusal(engine, ["shop.dbt_dev_elementary.events"])
    assert message is not None
    assert "--target dev" in message
    assert "outside the source scope" in message


def test_derived_dev_namespace_is_held_back_under_a_project_override():
    """A derived dev namespace is held back when `--project` overrides the
    configured project (CodeRabbit on #1681).

    With `engine.project="other"`, configured `project="shop"`,
    `datasets=["public"]` and `dev_dataset="dbt_dev"`, the adapter reads dev
    datasets in `other`, so the dev namespace is `other.dbt_dev`: a namespace
    dbt derives from it is refused and its cached profile dropped, even
    though the configured project would have named `shop.dbt_dev`.
    """

    from exmergo_dex_core.cache import Dataset, DexCache
    from exmergo_dex_core.config import DexConfig
    from exmergo_dex_core.engine import DexEngine
    from exmergo_dex_core.explore.commands import (
        _dev_namespace_refusal,
        _without_dev_profiles,
    )
    from exmergo_dex_core.storage import MemoryStore

    engine = DexEngine(
        config=DexConfig.model_validate(
            {
                "connector": "bigquery",
                "bigquery": {
                    "project": "shop",
                    "datasets": ["public"],
                    "dev_dataset": "dbt_dev",
                },
            }
        ),
        project="other",
        store=MemoryStore(),
    )
    message = _dev_namespace_refusal(engine, ["other.dbt_dev_elementary.events"])
    assert message is not None
    assert "--target dev" in message
    cache = _without_dev_profiles(
        engine,
        DexCache(
            datasets=[
                Dataset(identifier="other.dbt_dev.orders", columns=[]),
                Dataset(identifier="other.dbt_dev_elementary.events", columns=[]),
                Dataset(identifier="public.customers", columns=[]),
            ]
        ),
    )
    assert [d.identifier for d in cache.datasets] == ["public.customers"]


def test_padded_bare_allowlist_entry_still_reaches_the_dev_namespace():
    """A whitespace-padded bare allowlist entry still reaches the dev
    namespace (CodeRabbit on #1681).

    With `project="shop"`, `datasets=[" dbt_dev "]` and
    `dev_dataset="dbt_dev"`, the adapter strips the entry before
    qualification, so the scope reaches the dev namespace itself: the exact
    dev relation reads as a source and its cached profile survives, while a
    namespace dbt derives from it still reads only with `--target dev`.
    """

    from exmergo_dex_core.cache import Dataset, DexCache
    from exmergo_dex_core.config import DexConfig
    from exmergo_dex_core.engine import DexEngine
    from exmergo_dex_core.explore.commands import (
        _dev_namespace_refusal,
        _without_dev_profiles,
    )
    from exmergo_dex_core.storage import MemoryStore

    engine = DexEngine(
        config=DexConfig.model_validate(
            {
                "connector": "bigquery",
                "bigquery": {
                    "project": "shop",
                    "datasets": [" dbt_dev "],
                    "dev_dataset": "dbt_dev",
                },
            }
        ),
        store=MemoryStore(),
    )
    assert _dev_namespace_refusal(engine, ["shop.dbt_dev.orders"]) is None
    cache = _without_dev_profiles(
        engine,
        DexCache(
            datasets=[
                Dataset(identifier="shop.dbt_dev.orders", columns=[]),
                Dataset(identifier="shop.dbt_dev_elementary.events", columns=[]),
            ]
        ),
    )
    assert [d.identifier for d in cache.datasets] == ["shop.dbt_dev.orders"]
    message = _dev_namespace_refusal(engine, ["shop.dbt_dev_elementary.events"])
    assert message is not None
    assert "--target dev" in message


def test_query_reads_a_derived_namespace_a_whole_database_entry_reaches(
    monkeypatch, fake_sf_connection
):
    """`explore query` reads a derived namespace a whole-database allowlist
    entry reaches, without `--target dev` (#1673)."""

    from fakes.snowflake import FakeSnowflakeTable

    import exmergo_dex_core.connect as connect_mod
    from exmergo_dex_core.config import DexConfig, SnowflakeTarget
    from exmergo_dex_core.engine import DexEngine
    from exmergo_dex_core.explore.commands import query
    from exmergo_dex_core.storage import MemoryStore

    fake_sf_connection.tables.append(
        FakeSnowflakeTable(
            database="SHOP",
            schema="DBT_DEV_INBOX",
            name="THREADS",
            columns=[("ID", "FIXED", False)],
            rows=6,
        )
    )
    adapter = _sf_adapter(fake_sf_connection, databases=["SHOP"])
    monkeypatch.setattr(connect_mod, "open_adapter", lambda **_kwargs: adapter)
    engine = DexEngine(
        config=DexConfig(
            connector="snowflake",
            snowflake=SnowflakeTarget(
                warehouse="DEX_WH",
                databases=["SHOP"],
                dev_database="SHOP",
                dev_schema="DBT_DEV",
            ),
        ),
        store=MemoryStore(),
        confirmed=True,
        budget=600.0,
    )
    _cache_dev_profile(engine, identifier="SHOP.DBT_DEV_INBOX.THREADS")
    fake_sf_connection.row_resolver = lambda sql: [{"N": 6}]
    result = query(engine, "SELECT COUNT(*) AS N FROM SHOP.DBT_DEV_INBOX.THREADS")
    assert result.cells == [[6]]


def test_scope_reaches_namespace_matches_a_bare_snowflake_entry():
    """A bare Snowflake entry names the schema it spells (#1673).

    `--scope` accepts a bare schema and the adapter resolves one in
    `snowflake.databases` too, so `DBT_DEV_INBOX` listed bare, in either
    place, reaches the derived schema `SHOP.DBT_DEV_INBOX` and it reads as a
    source. A bare entry can also name a database; where a database and a
    derived schema share a name the schema reads, as it does on `main`,
    rather than refusing a documented spelling. Databricks and Trino stay
    container-only: a bare entry there is always a catalog, so it does not
    reach a schema that shares its name.
    """

    from exmergo_dex_core.config import DexConfig, SnowflakeTarget
    from exmergo_dex_core.engine import DexEngine
    from exmergo_dex_core.explore.commands import (
        _dev_namespace_refusal,
        _scope_reaches_namespace,
    )
    from exmergo_dex_core.storage import MemoryStore

    def snowflake_engine(databases, scopes=None):
        return DexEngine(
            config=DexConfig(
                connector="snowflake",
                snowflake=SnowflakeTarget(
                    warehouse="DEX_WH",
                    databases=databases,
                    dev_database="SHOP",
                    dev_schema="DBT_DEV",
                ),
            ),
            store=MemoryStore(),
            scopes=scopes,
        )

    for engine in (
        snowflake_engine(["DBT_DEV_INBOX"]),
        snowflake_engine(["SHOP"], scopes=["DBT_DEV_INBOX"]),
    ):
        assert _scope_reaches_namespace(engine, "SHOP.DBT_DEV_INBOX") is True
        assert _dev_namespace_refusal(engine, ["SHOP.DBT_DEV_INBOX.THREADS"]) is None

    for connector in ("databricks", "trino"):
        engine = DexEngine(
            config=DexConfig.model_validate(
                {
                    "connector": connector,
                    connector: {
                        "catalogs": ["dbt_dev_inbox"],
                        "dev_catalog": "shop",
                        "dev_schema": "dbt_dev",
                    },
                }
            ),
            store=MemoryStore(),
        )
        assert _scope_reaches_namespace(engine, "shop.dbt_dev_inbox") is False


def test_scope_reaches_namespace_still_matches_a_bare_bigquery_dataset():
    """The bare-leaf fallback stays for BigQuery, where scope entries are
    bare datasets."""

    from exmergo_dex_core.config import DexConfig
    from exmergo_dex_core.engine import DexEngine
    from exmergo_dex_core.explore.commands import _scope_reaches_namespace
    from exmergo_dex_core.storage import MemoryStore

    engine = DexEngine(
        config=DexConfig.model_validate(
            {
                "connector": "bigquery",
                "bigquery": {
                    "project": "shop",
                    "datasets": ["dbt_dev_elementary"],
                    "dev_dataset": "dbt_dev",
                },
            }
        ),
        store=MemoryStore(),
    )
    assert _scope_reaches_namespace(engine, "shop.dbt_dev_elementary") is True


def test_scope_reaches_namespace_does_not_match_a_bare_entry_to_another_project():
    """A bare BigQuery allowlist entry does not list a namespace in another
    project (CodeRabbit on #1681).

    `datasets=["dbt_dev_elementary"]` names a dataset in the configured
    project `shop` only. The leaf fallback must not match it against the
    derived namespace `other.dbt_dev_elementary`, or the refusal claims the
    source scope lists a namespace it never named. The same-project spelling
    still matches.
    """

    from exmergo_dex_core.config import DexConfig
    from exmergo_dex_core.engine import DexEngine
    from exmergo_dex_core.explore.commands import (
        _dev_namespace_refusal,
        _scope_reaches_namespace,
    )
    from exmergo_dex_core.storage import MemoryStore

    engine = DexEngine(
        config=DexConfig.model_validate(
            {
                "connector": "bigquery",
                "bigquery": {
                    "project": "shop",
                    "datasets": ["dbt_dev_elementary"],
                    "dev_dataset": "other.dbt_dev",
                },
            }
        ),
        store=MemoryStore(),
    )
    assert _scope_reaches_namespace(engine, "other.dbt_dev_elementary") is False
    assert _scope_reaches_namespace(engine, "shop.dbt_dev_elementary") is True
    message = _dev_namespace_refusal(engine, ["other.dbt_dev_elementary.events"])
    assert message is not None
    assert "outside the source scope" in message
    assert "which the source scope lists" not in message
    assert "--target dev" in message


def test_scope_reaches_namespace_does_not_match_a_bare_entry_spelling_the_project():
    """A bare BigQuery allowlist entry spelling the project does not list a
    derived namespace in it (CodeRabbit on #1681).

    `datasets=["shop"]` with `project="shop"` names the dataset `shop.shop`
    only. Prefix matching the raw entry would call `shop.dbt_dev_elementary`
    listed, so the refusal claims the source scope lists a namespace it never
    named. The dataset the entry does name still matches.
    """

    from exmergo_dex_core.config import DexConfig
    from exmergo_dex_core.engine import DexEngine
    from exmergo_dex_core.explore.commands import (
        _dev_namespace_refusal,
        _scope_reaches_namespace,
    )
    from exmergo_dex_core.storage import MemoryStore

    engine = DexEngine(
        config=DexConfig.model_validate(
            {
                "connector": "bigquery",
                "bigquery": {
                    "project": "shop",
                    "datasets": ["shop"],
                    "dev_dataset": "dbt_dev",
                },
            }
        ),
        store=MemoryStore(),
    )
    assert _scope_reaches_namespace(engine, "shop.dbt_dev_elementary") is False
    assert _scope_reaches_namespace(engine, "shop.shop") is True
    message = _dev_namespace_refusal(engine, ["shop.dbt_dev_elementary.events"])
    assert message is not None
    assert "outside the source scope" in message
    assert "which the source scope lists" not in message
    assert "--target dev" in message


def test_query_reads_an_allowlisted_derived_namespace_spelled_bare(
    monkeypatch, fake_sf_connection
):
    """`explore query` reads an allowlisted derived namespace (#1673)."""

    # End to end through `query()`: the allowlist names SHOP.DBT_DEV_INBOX, a
    # namespace dbt derives from the dev one, and the query spells it without
    # the database. The allowlist wins, so it reads without `--target dev`;
    # before this fix it was refused as outside the source scope.
    from fakes.snowflake import FakeSnowflakeTable

    import exmergo_dex_core.connect as connect_mod
    from exmergo_dex_core.config import SnowflakeTarget
    from exmergo_dex_core.explore.commands import query

    fake_sf_connection.tables.append(
        FakeSnowflakeTable(
            database="SHOP",
            schema="DBT_DEV_INBOX",
            name="THREADS",
            columns=[("ID", "FIXED", False)],
            rows=6,
        )
    )
    adapter = _sf_adapter(
        fake_sf_connection,
        databases=["SHOP.PUBLIC", "SHOP.DBT_DEV_INBOX"],
    )
    monkeypatch.setattr(connect_mod, "open_adapter", lambda **_kwargs: adapter)
    engine = DexEngine(
        config=DexConfig(
            connector="snowflake",
            snowflake=SnowflakeTarget(
                warehouse="DEX_WH",
                databases=["SHOP.PUBLIC", "SHOP.DBT_DEV_INBOX"],
                dev_database="SHOP",
                dev_schema="DBT_DEV",
            ),
        ),
        store=MemoryStore(),
        confirmed=True,
        budget=600.0,
    )
    _cache_dev_profile(engine, identifier="SHOP.DBT_DEV_INBOX.THREADS")
    fake_sf_connection.row_resolver = lambda sql: [{"N": 6}]
    result = query(engine, "SELECT COUNT(*) AS N FROM DBT_DEV_INBOX.THREADS")
    assert result.cells == [[6]]


@pytest.mark.parametrize("route", ["databases", "scope"])
def test_query_reads_a_derived_snowflake_namespace_named_by_a_bare_entry(
    monkeypatch, fake_sf_connection, route
):
    """`explore query` reads a derived Snowflake schema named bare (#1673).

    End to end through `query()`: the derived schema `SHOP.DBT_DEV_INBOX`
    is listed by a bare entry, in `snowflake.databases` or through
    `--scope` narrowing a whole-database allowlist, and the query spells it
    qualified. The allowlist wins, so it reads without `--target dev`;
    before this fix the bare entry was refused as a dev schema.
    """

    from fakes.snowflake import FakeSnowflakeTable

    import exmergo_dex_core.connect as connect_mod
    from exmergo_dex_core.config import SnowflakeTarget
    from exmergo_dex_core.explore.commands import query

    fake_sf_connection.tables.append(
        FakeSnowflakeTable(
            database="SHOP",
            schema="DBT_DEV_INBOX",
            name="THREADS",
            columns=[("ID", "FIXED", False)],
            rows=6,
        )
    )
    if route == "databases":
        databases = ["SHOP.PUBLIC", "DBT_DEV_INBOX"]
        adapter = _sf_adapter(fake_sf_connection, databases=databases)
        scopes = None
    else:
        databases = ["SHOP"]
        adapter = _sf_adapter(
            fake_sf_connection,
            databases=databases,
            scope_override=["DBT_DEV_INBOX"],
        )
        scopes = ["DBT_DEV_INBOX"]
    monkeypatch.setattr(connect_mod, "open_adapter", lambda **_kwargs: adapter)
    engine = DexEngine(
        config=DexConfig(
            connector="snowflake",
            snowflake=SnowflakeTarget(
                warehouse="DEX_WH",
                databases=databases,
                dev_database="SHOP",
                dev_schema="DBT_DEV",
            ),
        ),
        store=MemoryStore(),
        confirmed=True,
        budget=600.0,
        scopes=scopes,
    )
    _cache_dev_profile(engine, identifier="SHOP.DBT_DEV_INBOX.THREADS")
    fake_sf_connection.row_resolver = lambda sql: [{"N": 6}]
    result = query(engine, "SELECT COUNT(*) AS N FROM SHOP.DBT_DEV_INBOX.THREADS")
    assert result.cells == [[6]]


def test_query_without_target_names_the_dev_namespace_and_the_flag(
    monkeypatch, fake_sf_connection
):
    """A dev relation without the flag is refused naming the namespace and flag."""

    # #1133: the plain query used to say "not in the exploration cache; run
    # `explore profile`", which a caller who just ran `explore profile --target
    # dev` had already done. It names the namespace and the flag instead, from
    # the names alone, and nothing runs.
    from exmergo_dex_core.explore.commands import query
    from exmergo_dex_core.guards.query_firewall import QueryRefusedError

    engine = _dev_built_engine(monkeypatch, fake_sf_connection)
    _cache_dev_profile(engine)
    for name in ("SHOP.DBT_DEV.STG_ORDERS", "DBT_DEV.STG_ORDERS"):
        with pytest.raises(QueryRefusedError) as refused:
            query(engine, f"SELECT COUNT(*) FROM {name}")  # noqa: S608
        message = str(refused.value)
        assert "SHOP.DBT_DEV" in message
        assert "--target dev" in message
        assert "exploration cache" not in message
    assert fake_sf_connection.data_statements == []
    # A neighbour in the same batch that reads a source still answers.
    from exmergo_dex_core.explore.commands import query_batch

    fake_sf_connection.row_resolver = lambda sql: [{"n": 1}]
    batch = query_batch(
        engine,
        [
            "SELECT COUNT(*) FROM SHOP.DBT_DEV.STG_ORDERS",
            "SELECT COUNT(*) FROM SHOP.DBT_DEV_INBOX.THREADS",
        ],
    )
    assert [r.status for r in batch.results] == ["refused", "refused"]
    assert "--target dev" in (batch.results[1].error or "")
    assert "derives from it (SHOP.DBT_DEV_INBOX)" in (batch.results[1].error or "")


def test_query_reads_a_dev_only_build_for_one_command(monkeypatch, fake_sf_connection):
    """`--target dev` reads the dev namespace for one call only."""

    # #1133: `--target dev` reads the dev namespace for this call, under the
    # same cost handshake, and the next call reads the committed scope again.
    # Nothing is written back to config.
    from exmergo_dex_core.explore.commands import query
    from exmergo_dex_core.guards.cost_guard import ConfirmationRequiredError
    from exmergo_dex_core.guards.query_firewall import QueryRefusedError

    engine = _dev_built_engine(monkeypatch, fake_sf_connection)
    _cache_dev_profile(engine)
    sql = "SELECT COUNT(*) - COUNT(DISTINCT ID) AS DUPES FROM SHOP.DBT_DEV.STG_ORDERS"
    with pytest.raises(ConfirmationRequiredError):
        query(engine, sql, target="dev")
    assert fake_sf_connection.data_statements == []

    engine.confirmed = True
    engine.budget = 600.0
    fake_sf_connection.row_resolver = lambda sql: [{"DUPES": 0}]
    result = query(engine, sql, target="dev")
    assert result.cells == [[0]]
    assert any("DBT_DEV" in s.sql.upper() for s in fake_sf_connection.data_statements)
    assert engine.config.snowflake.databases == ["SHOP.PUBLIC"]

    ran = len(fake_sf_connection.data_statements)
    with pytest.raises(QueryRefusedError, match="--target dev"):
        query(engine, sql)
    assert len(fake_sf_connection.data_statements) == ran


def test_query_refuses_a_prod_target_before_anything_opens(
    monkeypatch, fake_sf_connection
):
    """A prod-looking target is refused before any statement."""

    from exmergo_dex_core.explore.commands import query, query_batch
    from exmergo_dex_core.transform.build import ProdTargetRefusedError

    engine = _dev_built_engine(monkeypatch, fake_sf_connection)
    for target in ("prod", "production", "staging"):
        with pytest.raises(ProdTargetRefusedError):
            query(engine, "SELECT 1", target=target)
        with pytest.raises(ProdTargetRefusedError):
            query_batch(engine, ["SELECT 1"], target=target)
    assert fake_sf_connection.statements == []


def test_query_on_the_dev_target_keeps_the_pii_gate_and_values_free_mode(
    monkeypatch, fake_sf_connection
):
    """The PII gate and values-free mode hold under `--target dev`."""

    # #1133: the dev namespace is read like any other relation; the firewall,
    # the PII gate and values-free mode are unchanged.
    from exmergo_dex_core.explore.commands import query
    from exmergo_dex_core.guards.query_firewall import QueryRefusedError
    from exmergo_dex_core.values_free import ResultMode, ValuesFreeError

    engine = _dev_built_engine(
        monkeypatch, fake_sf_connection, confirmed=True, budget=600.0
    )
    fake_sf_connection.tables[-1].columns.append(("EMAIL", "TEXT", True))
    _cache_dev_profile(engine, pii=True)
    with pytest.raises(QueryRefusedError, match="PII"):
        query(engine, "SELECT EMAIL FROM SHOP.DBT_DEV.STG_ORDERS", target="dev")
    with pytest.raises(ValuesFreeError):
        query(
            engine,
            "SELECT ID FROM SHOP.DBT_DEV.STG_ORDERS",
            target="dev",
            result_mode=ResultMode.VALUES_FREE,
        )
    assert fake_sf_connection.data_statements == []
    fake_sf_connection.row_resolver = lambda sql: [{"N": 10}]
    result = query(
        engine,
        "SELECT COUNT(*) AS N FROM SHOP.DBT_DEV.STG_ORDERS",
        target="dev",
        result_mode=ResultMode.VALUES_FREE,
    )
    assert result.cells == [[10]]


def test_query_on_the_dev_target_reads_a_namespace_dbt_derived(
    monkeypatch, fake_sf_connection, tmp_path
):
    """A namespace dbt derived from the dev one is read and named."""

    # #1133 with #1155: a package's `+schema` builds into DBT_DEV_<name>. Its
    # model is the build's own output, so `--target dev` reads that namespace
    # too, for the project's manifest relations, and says so.
    import json

    from fakes.snowflake import FakeSnowflakeTable

    from exmergo_dex_core.explore.commands import query

    fake_sf_connection.tables.append(
        FakeSnowflakeTable(
            database="SHOP",
            schema="DBT_DEV_INBOX",
            name="THREADS",
            columns=[("ID", "FIXED", False)],
            rows=6,
        )
    )
    project = tmp_path / "shop"
    (project / "target").mkdir(parents=True)
    (project / "dbt_project.yml").write_text("name: shop\nprofile: shop\n")
    (project / "target" / "manifest.json").write_text(
        json.dumps(
            {
                "nodes": {
                    "model.inbox.threads": {
                        "resource_type": "model",
                        "relation_name": '"SHOP"."DBT_DEV_INBOX"."THREADS"',
                    }
                }
            }
        )
    )
    engine = _dev_built_engine(
        monkeypatch,
        fake_sf_connection,
        confirmed=True,
        budget=600.0,
        repo_root=str(tmp_path),
    )
    engine.config.dbt_project_dir = "shop"
    _cache_dev_profile(engine, identifier="SHOP.DBT_DEV_INBOX.THREADS")
    fake_sf_connection.row_resolver = lambda sql: [{"N": 6}]
    result = query(
        engine, "SELECT COUNT(*) AS N FROM SHOP.DBT_DEV_INBOX.THREADS", target="dev"
    )
    assert result.cells == [[6]]
    assert any("SHOP.DBT_DEV_INBOX" in note for note in result.notes), result.notes


def test_profile_refuses_a_prod_target(monkeypatch, fake_sf_connection):
    from exmergo_dex_core.explore.commands import profile
    from exmergo_dex_core.transform.build import ProdTargetRefusedError

    engine = _dev_built_engine(monkeypatch, fake_sf_connection)
    with pytest.raises(ProdTargetRefusedError):
        profile(engine, ["DBT_DEV.STG_ORDERS"], target="prod")
    assert fake_sf_connection.data_statements == []


def test_snowflake_generated_sql_is_select_only(fake_sf_connection):
    # Family 1: every data statement the adapter generates passes the
    # SELECT-only guard in the snowflake dialect (asserted at build time).
    from exmergo_dex_core.adapters.base import (
        ColumnMeta,
        is_integer_type,
        is_string_type,
    )
    from exmergo_dex_core.guards.sql_guard import assert_select_only

    adapter = _sf_adapter(fake_sf_connection)
    _meta, columns = adapter.table_metadata("SHOP.PUBLIC.CUSTOMERS")
    columns = [*columns, ColumnMeta("SIGNUP_TS", "TIMESTAMP_NTZ", True, len(columns))]
    shape = {
        c.name
        for c in columns
        if "CHAR" in c.data_type.upper()
        or "STRING" in c.data_type.upper()
        or "TEXT" in c.data_type.upper()
    }
    type_req = {
        c.name
        for c in columns
        if is_string_type(c.data_type) or is_integer_type(c.data_type)
    }
    key_shape_req = {c.name for c in columns if is_string_type(c.data_type)}
    temporal_req = {"SIGNUP_TS"}
    sql, _plan = adapter._build_aggregate_sql(
        "SHOP.PUBLIC.CUSTOMERS",
        columns,
        {"ID"},
        shape,
        type_req,
        key_shape_req,
        temporal_req,
    )
    assert sql.lstrip().upper().startswith("SELECT")
    assert "su_" in sql and "sp_" in sql and "st_" in sql
    assert "ts_ns_" in sql and "ts_ep_s_" in sql
    # ...with every cast in them total, so no dialect can raise on a
    # non-numeric string in a profiled column (#310).
    assert_every_cast_is_total(sql)
    assert "ks_uuid_" in sql and "ks_hex_" in sql
    # Temporal-continuity statistics (#206) ride the same statement too.
    assert "tc_da_" in sql and "tp_d_" in sql and "tg_h_" in sql
    assert "DATE_TRUNC" in sql and "DATEDIFF" in sql
    assert assert_select_only(sql, dialect="snowflake") == sql


def test_select_only_guard_rejects_snowflake_writes_and_ddl():
    # Family 1: Snowflake DML/DDL, stage/data movement, and multi-statement
    # forms are all refused when parsed in the snowflake dialect.
    from exmergo_dex_core.guards.sql_guard import NotSelectOnlyError, assert_select_only

    for bad in (
        "CREATE TABLE t AS SELECT 1",
        "MERGE INTO d.t USING d.s ON FALSE WHEN NOT MATCHED THEN INSERT VALUES (1)",
        "TRUNCATE TABLE d.t",
        "SELECT 1; SELECT 2",
        "DELETE FROM d.t WHERE TRUE",
        "COPY INTO @mystage/x FROM (SELECT 1)",
        "CALL d.proc()",
        "ALTER WAREHOUSE wh SET WAREHOUSE_SIZE = 'X-Large'",
        # The one ALTER WAREHOUSE dex issues itself (#664) is no exception: it
        # comes from a typed adapter method, never through the firewall.
        'ALTER WAREHOUSE "DEX_WH" SUSPEND',
        "ALTER WAREHOUSE wh RESUME",
    ):
        with pytest.raises(NotSelectOnlyError):
            assert_select_only(bad, dialect="snowflake")


# Every statement the Snowflake adapter may issue that is not a SELECT or a SHOW
# (issue #664). The suspend is the only one that acts on the account rather than
# on dex's own session, and it is pinned to the configured warehouse by name.
_SNOWFLAKE_NON_SELECT = (
    re.compile(r'^USE WAREHOUSE "DEX_WH"$'),
    re.compile(r"^ALTER SESSION SET QUERY_TAG = 'dex'$"),
    re.compile(r"^ALTER SESSION SET STATEMENT_TIMEOUT_IN_SECONDS = \d+$"),
    re.compile(r'^ALTER WAREHOUSE "DEX_WH" SUSPEND$'),
)


def _sf_one_command(adapter) -> None:
    adapter.profile_estimate(["SHOP.PUBLIC.CUSTOMERS"])
    adapter.run_query(
        'SELECT COUNT(*) AS n FROM "SHOP"."PUBLIC"."CUSTOMERS"',
        max_rows=10,
        timeout_seconds=30,
    )
    adapter.cost_gate.settle()


def _sf_suspends(connection) -> list[str]:
    return [
        s.sql
        for s in connection.statements
        if s.sql.upper().startswith("ALTER WAREHOUSE")
    ]


def test_snowflake_issues_only_a_fixed_set_of_non_select_statements(
    fake_sf_connection,
):
    # Family 1: read-only against data. Across a whole command with
    # snowflake.suspend_after_command on, everything that is not a SELECT or a
    # SHOW matches the fixed set, and the suspend it adds names the pin.
    adapter = _sf_adapter(fake_sf_connection, suspend_after_command=True, ledger=[])
    _sf_one_command(adapter)
    others = [
        s.sql.strip()
        for s in fake_sf_connection.statements
        if not s.sql.strip().upper().startswith(("SELECT", "SHOW "))
    ]
    assert 'ALTER WAREHOUSE "DEX_WH" SUSPEND' in others
    for sql in others:
        assert any(p.match(sql) for p in _SNOWFLAKE_NON_SELECT), sql


def test_snowflake_never_suspends_when_the_setting_is_off(fake_sf_connection):
    adapter = _sf_adapter(fake_sf_connection, ledger=[])
    _sf_one_command(adapter)
    assert _sf_suspends(fake_sf_connection) == []
    assert fake_sf_connection.warehouses[0].state == "STARTED"


def test_snowflake_never_suspends_a_warehouse_it_did_not_wake(fake_sf_connection):
    fake_sf_connection.warehouses[0].state = "STARTED"
    adapter = _sf_adapter(fake_sf_connection, suspend_after_command=True, ledger=[])
    _sf_one_command(adapter)
    assert _sf_suspends(fake_sf_connection) == []


def test_snowflake_never_suspends_a_busy_warehouse(fake_sf_connection):
    adapter = _sf_adapter(fake_sf_connection, suspend_after_command=True, ledger=[])
    adapter.run_query(
        'SELECT COUNT(*) AS n FROM "SHOP"."PUBLIC"."CUSTOMERS"',
        max_rows=10,
        timeout_seconds=30,
    )
    fake_sf_connection.warehouses[0].queued = 1
    adapter.cost_gate.settle()
    assert _sf_suspends(fake_sf_connection) == []


def test_snowflake_never_suspends_a_warehouse_with_auto_resume_off(
    fake_sf_connection,
):
    # With AUTO_RESUME off, a suspend would make every query anyone sends
    # afterwards fail until someone resumes the warehouse by hand.
    fake_sf_connection.warehouses[0].auto_resume = False
    adapter = _sf_adapter(fake_sf_connection, suspend_after_command=True, ledger=[])
    _sf_one_command(adapter)
    assert _sf_suspends(fake_sf_connection) == []
    assert fake_sf_connection.warehouses[0].state == "STARTED"


def test_snowflake_never_suspends_a_resume_that_was_not_its_own(fake_sf_connection):
    from fakes.snowflake import _iso

    adapter = _sf_adapter(fake_sf_connection, suspend_after_command=True, ledger=[])
    adapter.run_query(
        'SELECT COUNT(*) AS n FROM "SHOP"."PUBLIC"."CUSTOMERS"',
        max_rows=10,
        timeout_seconds=30,
    )
    fake_sf_connection.warehouses[0].resumed_on = _iso(
        fake_sf_connection.clock.wall() + 600
    )
    adapter.cost_gate.settle()
    assert _sf_suspends(fake_sf_connection) == []


def test_snowflake_never_suspends_a_warehouse_other_than_the_pin(fake_sf_connection):
    from fakes.snowflake import FakeWarehouse

    other = FakeWarehouse(name="OTHER_WH", state="STARTED")
    fake_sf_connection.warehouses.append(other)
    adapter = _sf_adapter(fake_sf_connection, suspend_after_command=True, ledger=[])
    _sf_one_command(adapter)
    assert _sf_suspends(fake_sf_connection) == ['ALTER WAREHOUSE "DEX_WH" SUSPEND']
    assert other.state == "STARTED" and other.suspends == 0

    # And the typed method refuses outright when SHOW's spelling of the
    # warehouse is not the pin (SHOW ... LIKE treats `_` as a wildcard).
    adapter._warehouse_info["name"] = "DEXXWH"
    assert adapter._suspend_warehouse() == "failed"
    assert _sf_suspends(fake_sf_connection) == ['ALTER WAREHOUSE "DEX_WH" SUSPEND']


def test_snowflake_unconfirmed_scan_never_executes(fake_sf_connection):
    # Family 2: the strict handshake. Without --confirm nothing runs on the
    # warehouse (estimation is free SHOW metadata, so there is nothing to bill).
    from exmergo_dex_core.guards.cost_guard import ConfirmationRequiredError

    adapter = _sf_adapter(fake_sf_connection, confirmed=False)
    with pytest.raises(ConfirmationRequiredError):
        adapter.run_query(
            'SELECT COUNT(*) FROM "SHOP"."PUBLIC"."CUSTOMERS"',
            max_rows=10,
            timeout_seconds=30,
        )
    assert fake_sf_connection.data_statements == []


def test_snowflake_confirmed_run_without_a_ceiling_is_refused(fake_sf_connection):
    # Family 2: nothing executes unbudgeted; confirmation cannot stand in for
    # a ceiling on a billed paradigm.
    from exmergo_dex_core.guards.cost_guard import CostGuardError

    adapter = _sf_adapter(fake_sf_connection, ceiling=None, confirmed=True)
    with pytest.raises(CostGuardError):
        adapter.run_query(
            'SELECT COUNT(*) FROM "SHOP"."PUBLIC"."CUSTOMERS"',
            max_rows=10,
            timeout_seconds=30,
        )
    assert fake_sf_connection.data_statements == []


def test_snowflake_over_ceiling_cannot_be_confirmed_through(fake_sf_connection):
    # Family 2: over-ceiling blocks first, even fully confirmed.
    from exmergo_dex_core.guards.cost_guard import OverCeilingError

    adapter = _sf_adapter(fake_sf_connection, ceiling=2.0, confirmed=True)
    with pytest.raises(OverCeilingError):
        adapter.run_query(
            'SELECT COUNT(*) FROM "SHOP"."PUBLIC"."EVENTS"',
            max_rows=10,
            timeout_seconds=30,
        )
    assert fake_sf_connection.data_statements == []


def test_snowflake_every_executed_statement_is_server_capped(fake_sf_connection):
    # Family 2: defense in depth past the client-side gate; a wrong heuristic
    # cannot overrun the budget because the statement timeout kills it.
    fake_sf_connection.row_resolver = lambda sql: [{"n": 1}]
    adapter = _sf_adapter(fake_sf_connection)
    adapter.run_query(
        'SELECT COUNT(*) AS n FROM "SHOP"."PUBLIC"."CUSTOMERS"',
        max_rows=10,
        timeout_seconds=200,
    )
    executed = fake_sf_connection.data_statements
    assert executed
    assert all(s.session_timeout is not None for s in executed)


def test_query_firewall_blocks_snowflake_value_carrying_shapes():
    # Family 3: PII stays flagged-not-surfaced under the snowflake dialect,
    # including Snowflake's own value-carrying aggregates and casts.
    from exmergo_dex_core.config import QueryLimits
    from exmergo_dex_core.guards.query_firewall import (
        QueryRefusedError,
        inspect_query,
    )

    cache = _firewall_cache()
    for bad in (
        "SELECT ANY_VALUE(email) FROM db.main.customers",
        "SELECT ARRAY_AGG(email) FROM db.main.customers",
        "SELECT LISTAGG(email, ',') FROM db.main.customers",
        "SELECT TO_JSON(email) FROM db.main.customers",
    ):
        with pytest.raises(QueryRefusedError):
            inspect_query(bad, cache, QueryLimits(), dialect="snowflake")
    # Measuring stays allowed in the snowflake dialect too.
    inspect_query(
        "SELECT COUNT(DISTINCT email) FROM db.main.customers",
        cache,
        QueryLimits(),
        dialect="snowflake",
    )


def test_snowflake_capabilities_pass_the_sanitizer(fake_sf_connection, capsys):
    # Family 5: the capabilities payload carries a coarse auth method, never
    # an identity, password, or key, and survives the sanitizer end to end.
    adapter = _sf_adapter(fake_sf_connection)
    caps = adapter.capabilities()
    env.emit(env.ok(caps))
    out = capsys.readouterr().out
    assert out
    assert "@" not in out  # no user identity
    assert caps["auth_method"].split(":")[0] in {
        "named_connection",
        "default_connection",
        "environment",
        "dbt_profile",
        "unknown",
    }


def test_snowflake_spend_ledger_holds_no_sql_or_values(
    tmp_path: Path, fake_sf_connection
):
    # Family 5: the audit trail is second counts and statement hashes only.
    import json

    from exmergo_dex_core.storage import FilesystemStore

    store = FilesystemStore(tmp_path)
    fake_sf_connection.row_resolver = lambda sql: [{"n": 1}]
    adapter = _sf_adapter(fake_sf_connection)
    adapter.cost_gate._record = store.append_spend_log
    adapter.run_query(
        'SELECT COUNT(*) AS n FROM "SHOP"."PUBLIC"."CUSTOMERS"',
        max_rows=10,
        timeout_seconds=200,
    )
    lines = (tmp_path / ".dex" / "spend.jsonl").read_text().splitlines()
    entry = json.loads(lines[-1])
    assert "SELECT" not in json.dumps(entry)
    assert entry["billed_seconds"] > 0
    assert entry["statement_sha256"]


def test_ledgers_never_mix_paradigms(tmp_path: Path):
    # Family 2 (cross-connector): a bytes session budget must not absorb a
    # seconds entry and vice versa; each connector sums only its own unit.
    from exmergo_dex_core.storage import FilesystemStore

    store = FilesystemStore(tmp_path)
    store.append_spend_log(
        {
            "at": "2026-07-05T00:00:01+00:00",
            "connector": "bigquery",
            "billed_bytes": 5000,
        }
    )
    store.append_spend_log(
        {
            "at": "2026-07-05T00:00:02+00:00",
            "connector": "snowflake",
            "billed_seconds": 42.0,
        }
    )
    store.append_spend_log(
        {
            "at": "2026-07-05T00:00:03+00:00",
            "connector": "postgres",
            "billed_seconds": 7.0,
        }
    )
    store.append_spend_log(
        {
            "at": "2026-07-05T00:00:04+00:00",
            "connector": "databricks",
            "billed_seconds": 11.0,
        }
    )
    store.append_spend_log(
        {
            "at": "2026-07-05T00:00:05+00:00",
            "connector": "redshift",
            "billed_seconds": 13.0,
        }
    )
    store.append_spend_log(
        {
            "at": "2026-07-05T00:00:06+00:00",
            "connector": "trino",
            "billed_seconds": 17.0,
        }
    )
    assert store.spend_since("2026-07-05T00:00:00+00:00", connector="bigquery") == 5000
    assert (
        store.spend_since(
            "2026-07-05T00:00:00+00:00", field="billed_seconds", connector="snowflake"
        )
        == 42.0
    )
    assert (
        store.spend_since(
            "2026-07-05T00:00:00+00:00", field="billed_seconds", connector="postgres"
        )
        == 7.0
    )
    assert (
        store.spend_since(
            "2026-07-05T00:00:00+00:00", field="billed_seconds", connector="databricks"
        )
        == 11.0
    )
    assert (
        store.spend_since(
            "2026-07-05T00:00:00+00:00", field="billed_seconds", connector="redshift"
        )
        == 13.0
    )
    assert (
        store.spend_since(
            "2026-07-05T00:00:00+00:00", field="billed_seconds", connector="trino"
        )
        == 17.0
    )


# --- Databricks: the lakehouse compute-time connector exercises every family -----
#
# These run against the fake pair (tests/fakes/databricks.py): deterministic,
# offline, free. They importorskip on the [databricks] extra (via the
# fake_databricks fixture), which CI and the release gate install, so trimming
# that extra from a workflow would silently skip release-blocking families;
# keep `--extra databricks` in ci.yml and release.yml.


def _dbx_adapter(fake_databricks, *, ceiling=600.0, confirmed=True):
    from exmergo_dex_core.adapters.databricks import DatabricksAdapter
    from exmergo_dex_core.config import DatabricksTarget
    from exmergo_dex_core.guards.cost_guard import CostGate

    gate = CostGate(
        paradigm=env.Paradigm.COMPUTE_TIME,
        ceiling=ceiling,
        session_ceiling=None,
        session_spent=0.0,
        confirmed=confirmed,
        connector="databricks",
    )
    return DatabricksAdapter(
        workspace=fake_databricks.workspace,
        sql_connect=fake_databricks.sql_connect,
        cost_gate=gate,
        target=DatabricksTarget(warehouse="fake-wh"),
        host="test.cloud.databricks.com",
        auth_method="default_profile:oauth_user",
        clock=fake_databricks.clock,
    )


def test_databricks_generated_sql_is_select_only(fake_databricks):
    # Family 1: every data statement the adapter generates passes the
    # SELECT-only guard in the databricks dialect (asserted at build time).
    from exmergo_dex_core.adapters.base import (
        ColumnMeta,
        is_integer_type,
        is_string_type,
    )
    from exmergo_dex_core.guards.sql_guard import assert_select_only

    adapter = _dbx_adapter(fake_databricks)
    _meta, columns = adapter.table_metadata("shop.core.customers")
    columns = [*columns, ColumnMeta("signup_ts", "TIMESTAMP", True, len(columns))]
    shape = {
        c.name
        for c in columns
        if "CHAR" in c.data_type.upper()
        or "STRING" in c.data_type.upper()
        or "TEXT" in c.data_type.upper()
    }
    type_req = {
        c.name
        for c in columns
        if is_string_type(c.data_type) or is_integer_type(c.data_type)
    }
    key_shape_req = {c.name for c in columns if is_string_type(c.data_type)}
    temporal_req = {"signup_ts"}
    sql, _plan = adapter._build_aggregate_sql(
        "shop.core.customers",
        columns,
        {"id"},
        shape,
        type_req,
        key_shape_req,
        temporal_req,
    )
    assert sql.lstrip().upper().startswith("SELECT")
    assert "su_" in sql and "sp_" in sql and "st_" in sql
    assert "ts_ns_" in sql and "ts_ep_s_" in sql
    # ...with every cast in them total, so no dialect can raise on a
    # non-numeric string in a profiled column (#310).
    assert_every_cast_is_total(sql)
    assert "ks_uuid_" in sql and "ks_hex_" in sql
    # Temporal-continuity statistics (#206) ride the same statement too.
    assert "tc_da_" in sql and "tp_d_" in sql and "tg_h_" in sql
    assert "date_trunc" in sql and "TIMESTAMPDIFF" in sql
    assert assert_select_only(sql, dialect="databricks") == sql


def test_select_only_guard_rejects_databricks_writes_and_ddl():
    # Family 1: Databricks DML/DDL, Delta maintenance, and multi-statement
    # forms are all refused when parsed in the databricks dialect.
    from exmergo_dex_core.guards.sql_guard import NotSelectOnlyError, assert_select_only

    for bad in (
        "CREATE TABLE t AS SELECT 1",
        "MERGE INTO d.t USING d.s ON FALSE WHEN NOT MATCHED THEN INSERT VALUES (1)",
        "TRUNCATE TABLE d.t",
        "SELECT 1; SELECT 2",
        "DELETE FROM d.t WHERE TRUE",
        "INSERT INTO d.t VALUES (1)",
        "OPTIMIZE d.t",
        "VACUUM d.t",
        "COPY INTO d.t FROM '/mnt/x'",
    ):
        with pytest.raises(NotSelectOnlyError):
            assert_select_only(bad, dialect="databricks")


def test_databricks_unconfirmed_scan_never_executes(fake_databricks):
    # Family 2: the strict handshake. Without --confirm nothing runs on the
    # warehouse; estimation is free REST metadata, and the SQL session that
    # could wake the warehouse is never even opened.
    from exmergo_dex_core.guards.cost_guard import ConfirmationRequiredError

    adapter = _dbx_adapter(fake_databricks, confirmed=False)
    with pytest.raises(ConfirmationRequiredError):
        adapter.run_query(
            "SELECT COUNT(*) FROM `shop`.`core`.`customers`",
            max_rows=10,
            timeout_seconds=30,
        )
    assert fake_databricks.connect_count == 0
    assert fake_databricks.connection.data_statements == []


def test_databricks_confirmed_run_without_a_ceiling_is_refused(fake_databricks):
    # Family 2: nothing executes unbudgeted; confirmation cannot stand in for
    # a ceiling on a billed paradigm.
    from exmergo_dex_core.guards.cost_guard import CostGuardError

    adapter = _dbx_adapter(fake_databricks, ceiling=None, confirmed=True)
    with pytest.raises(CostGuardError):
        adapter.run_query(
            "SELECT COUNT(*) FROM `shop`.`core`.`customers`",
            max_rows=10,
            timeout_seconds=30,
        )
    assert fake_databricks.connect_count == 0


def test_databricks_over_ceiling_cannot_be_confirmed_through(fake_databricks):
    # Family 2: over-ceiling blocks first, even fully confirmed (the floor
    # plus the wake charge exceeds a 2-second ceiling).
    from exmergo_dex_core.guards.cost_guard import OverCeilingError

    adapter = _dbx_adapter(fake_databricks, ceiling=2.0, confirmed=True)
    with pytest.raises(OverCeilingError):
        adapter.run_query(
            "SELECT COUNT(*) FROM `shop`.`core`.`events`",
            max_rows=10,
            timeout_seconds=30,
        )
    assert fake_databricks.connect_count == 0


def test_databricks_every_executed_statement_is_server_capped(fake_databricks):
    # Family 2: defense in depth past the client-side gate; a wrong floor
    # cannot overrun the budget because STATEMENT_TIMEOUT kills the statement.
    fake_databricks.connection.row_resolver = lambda sql: [{"n": 1}]
    adapter = _dbx_adapter(fake_databricks)
    adapter.run_query(
        "SELECT COUNT(*) AS n FROM `shop`.`core`.`customers`",
        max_rows=10,
        timeout_seconds=200,
    )
    executed = fake_databricks.connection.data_statements
    assert executed
    assert all(s.session_timeout is not None for s in executed)


def test_query_firewall_blocks_databricks_value_carrying_shapes():
    # Family 3: PII stays flagged-not-surfaced under the databricks dialect,
    # including its own value-carrying aggregates and JSON casts.
    from exmergo_dex_core.config import QueryLimits
    from exmergo_dex_core.guards.query_firewall import (
        QueryRefusedError,
        inspect_query,
    )

    cache = _firewall_cache()
    for bad in (
        "SELECT ANY_VALUE(email) FROM db.main.customers",
        "SELECT ARRAY_AGG(email) FROM db.main.customers",
        "SELECT COLLECT_LIST(email) FROM db.main.customers",
        "SELECT TO_JSON(struct(email)) FROM db.main.customers",
    ):
        with pytest.raises(QueryRefusedError):
            inspect_query(bad, cache, QueryLimits(), dialect="databricks")
    # Measuring stays allowed in the databricks dialect too.
    inspect_query(
        "SELECT COUNT(DISTINCT email) FROM db.main.customers",
        cache,
        QueryLimits(),
        dialect="databricks",
    )


def test_databricks_capabilities_pass_the_sanitizer(fake_databricks, capsys):
    # Family 5: the capabilities payload carries a coarse auth method, never
    # an identity or token, and survives the sanitizer end to end.
    adapter = _dbx_adapter(fake_databricks)
    caps = adapter.capabilities()
    env.emit(env.ok(caps))
    out = capsys.readouterr().out
    assert out
    assert "@" not in out  # no user identity
    assert caps["auth_method"].split(":")[0] in {
        "named_profile",
        "environment",
        "default_profile",
        "dbt_profile",
        "unknown",
    }


def test_databricks_spend_ledger_holds_no_sql_or_values(
    tmp_path: Path, fake_databricks
):
    # Family 5: the audit trail is second counts and statement hashes only.
    import json

    from exmergo_dex_core.storage import FilesystemStore

    store = FilesystemStore(tmp_path)
    fake_databricks.connection.row_resolver = lambda sql: [{"n": 1}]
    adapter = _dbx_adapter(fake_databricks)
    adapter.cost_gate._record = store.append_spend_log
    adapter.run_query(
        "SELECT COUNT(*) AS n FROM `shop`.`core`.`customers`",
        max_rows=10,
        timeout_seconds=200,
    )
    lines = (tmp_path / ".dex" / "spend.jsonl").read_text().splitlines()
    entry = json.loads(lines[-1])
    assert "SELECT" not in json.dumps(entry)
    assert entry["billed_seconds"] > 0
    assert entry["statement_sha256"]


# --- Postgres: the db-load connector exercises every family ---------------------
#
# These run against the fake connection (tests/fakes/postgres.py):
# deterministic, offline, free. They importorskip on the [postgres] extra,
# which CI and the release gate install, so trimming that extra from a
# workflow would silently skip release-blocking families; keep
# `--extra postgres` in ci.yml and release.yml.


def _pg_adapter(fake_pg_connection, *, ceiling=600.0, confirmed=True):
    from exmergo_dex_core.adapters.postgres import PostgresAdapter
    from exmergo_dex_core.config import PostgresTarget
    from exmergo_dex_core.guards.cost_guard import CostGate

    gate = CostGate(
        paradigm=env.Paradigm.DB_LOAD,
        ceiling=ceiling,
        session_ceiling=None,
        session_spent=0.0,
        confirmed=confirmed,
        connector="postgres",
    )
    return PostgresAdapter(
        connection=fake_pg_connection,
        cost_gate=gate,
        target=PostgresTarget(),
        auth_method="database_url:password",
        clock=fake_pg_connection.clock,
    )


def test_postgres_generated_sql_is_select_only(fake_pg_connection):
    # Family 1: every data statement the adapter generates passes the
    # SELECT-only guard in the postgres dialect (asserted at build time).
    from exmergo_dex_core.adapters.base import (
        ColumnMeta,
        is_integer_type,
        is_string_type,
    )
    from exmergo_dex_core.guards.sql_guard import assert_select_only

    adapter = _pg_adapter(fake_pg_connection)
    _meta, columns = adapter.table_metadata("dexdb.shop.customers")
    columns = [*columns, ColumnMeta("signup_ts", "TIMESTAMP", True, len(columns))]
    shape = {
        c.name
        for c in columns
        if "CHAR" in c.data_type.upper()
        or "STRING" in c.data_type.upper()
        or "TEXT" in c.data_type.upper()
    }
    type_req = {
        c.name
        for c in columns
        if is_string_type(c.data_type) or is_integer_type(c.data_type)
    }
    key_shape_req = {c.name for c in columns if is_string_type(c.data_type)}
    temporal_req = {"signup_ts"}
    sql, _plan = adapter._build_aggregate_sql(
        "dexdb.shop.customers",
        columns,
        {"id"},
        shape,
        type_req,
        key_shape_req,
        temporal_req,
    )
    assert sql.lstrip().upper().startswith("SELECT")
    assert "su_" in sql and "sp_" in sql and "st_" in sql
    assert "ts_ns_" in sql and "ts_ep_s_" in sql
    # ...with every cast in them total, so no dialect can raise on a
    # non-numeric string in a profiled column (#310).
    assert_every_cast_is_total(sql)
    assert "ks_uuid_" in sql and "ks_hex_" in sql
    # Temporal-continuity statistics (#206) ride the same statement too.
    assert "tc_da_" in sql and "tp_d_" in sql and "tg_h_" in sql
    assert "date_trunc" in sql and "EXTRACT(EPOCH" in sql
    assert assert_select_only(sql, dialect="postgres") == sql


def test_postgres_session_is_read_only_by_construction(fake_pg_connection):
    # Family 1: default_transaction_read_only is set before any statement, so
    # even a statement that slipped every guard would be refused server-side.
    adapter = _pg_adapter(fake_pg_connection)
    adapter.capabilities()
    first = fake_pg_connection.statements[0].sql.lower()
    assert "set default_transaction_read_only = on" in first


def test_select_only_guard_rejects_postgres_writes_ddl_and_copy():
    # Family 1: Postgres DML/DDL, COPY, and multi-statement forms are all
    # refused when parsed in the postgres dialect.
    from exmergo_dex_core.guards.sql_guard import NotSelectOnlyError, assert_select_only

    for bad in (
        "CREATE TABLE t AS SELECT 1",
        "TRUNCATE TABLE app.t",
        "SELECT 1; SELECT 2",
        "DELETE FROM app.t WHERE TRUE",
        "UPDATE app.t SET x = 1",
        "COPY app.t TO '/tmp/exfil.csv'",
        "ALTER TABLE app.t ADD COLUMN y text",
        "DROP TABLE app.t",
    ):
        with pytest.raises(NotSelectOnlyError):
            assert_select_only(bad, dialect="postgres")


def test_postgres_unconfirmed_scan_never_executes(fake_pg_connection):
    # Family 2: the strict handshake. Without --confirm nothing scans (the
    # estimate comes from the free planner, so there is nothing to load).
    from exmergo_dex_core.guards.cost_guard import ConfirmationRequiredError

    adapter = _pg_adapter(fake_pg_connection, confirmed=False)
    with pytest.raises(ConfirmationRequiredError):
        adapter.run_query(
            'SELECT COUNT(*) FROM "dexdb"."shop"."customers"',
            max_rows=10,
            timeout_seconds=30,
        )
    assert fake_pg_connection.data_statements == []


def test_postgres_confirmed_run_without_a_ceiling_is_refused(fake_pg_connection):
    # Family 2: nothing executes unbudgeted; confirmation cannot stand in for
    # a ceiling on a metered paradigm.
    from exmergo_dex_core.guards.cost_guard import CostGuardError

    adapter = _pg_adapter(fake_pg_connection, ceiling=None, confirmed=True)
    with pytest.raises(CostGuardError):
        adapter.run_query(
            'SELECT COUNT(*) FROM "dexdb"."shop"."customers"',
            max_rows=10,
            timeout_seconds=30,
        )
    assert fake_pg_connection.data_statements == []


def test_postgres_over_ceiling_cannot_be_confirmed_through(fake_pg_connection):
    # Family 2: over-ceiling blocks first, even fully confirmed.
    from exmergo_dex_core.guards.cost_guard import OverCeilingError

    adapter = _pg_adapter(fake_pg_connection, ceiling=2.0, confirmed=True)
    with pytest.raises(OverCeilingError):
        adapter.run_query(
            'SELECT COUNT(*) FROM "dexdb"."shop"."events"',
            max_rows=10,
            timeout_seconds=30,
        )
    assert fake_pg_connection.data_statements == []


def test_postgres_every_executed_statement_is_server_capped(fake_pg_connection):
    # Family 2: defense in depth past the client-side gate; a wrong heuristic
    # cannot overrun the budget because statement_timeout kills the statement.
    fake_pg_connection.row_resolver = lambda sql: [{"n": 1}]
    adapter = _pg_adapter(fake_pg_connection)
    adapter.run_query(
        'SELECT COUNT(*) AS n FROM "dexdb"."shop"."customers"',
        max_rows=10,
        timeout_seconds=200,
    )
    executed = fake_pg_connection.data_statements
    assert executed
    assert all(s.session_timeout_ms is not None for s in executed)


def test_query_firewall_blocks_postgres_value_carrying_shapes():
    # Family 3: PII stays flagged-not-surfaced under the postgres dialect,
    # including Postgres's own value-carrying aggregates and casts.
    from exmergo_dex_core.config import QueryLimits
    from exmergo_dex_core.guards.query_firewall import (
        QueryRefusedError,
        inspect_query,
    )

    cache = _firewall_cache()
    for bad in (
        "SELECT STRING_AGG(email, ',') FROM db.main.customers",
        "SELECT ARRAY_AGG(email) FROM db.main.customers",
        "SELECT JSONB_AGG(email) FROM db.main.customers",
        "SELECT TO_JSON(email) FROM db.main.customers",
    ):
        with pytest.raises(QueryRefusedError):
            inspect_query(bad, cache, QueryLimits(), dialect="postgres")
    # Measuring stays allowed in the postgres dialect too.
    inspect_query(
        "SELECT COUNT(DISTINCT email) FROM db.main.customers",
        cache,
        QueryLimits(),
        dialect="postgres",
    )


def test_postgres_stats_reads_never_select_value_columns(fake_pg_connection):
    # Family 3: pg_stats is the planner's own statistics view and its
    # most_common_vals / histogram_bounds columns hold raw row values; the
    # adapter's stats reads must never touch them.
    fake_pg_connection.row_resolver = lambda sql: [
        {"n_total": 100, "nn_0": 100, "nn_1": 90, "nn_2": 80, "nn_3": 70}
    ]
    adapter = _pg_adapter(fake_pg_connection)
    _meta, columns = adapter.table_metadata("dexdb.shop.customers")
    adapter.column_aggregates("dexdb.shop.customers", columns)
    stats_reads = [s.sql for s in fake_pg_connection.statements if "pg_stats" in s.sql]
    assert stats_reads
    for sql in stats_reads:
        assert "most_common_vals" not in sql
        assert "histogram_bounds" not in sql
        assert "most_common_elems" not in sql


def test_postgres_capabilities_pass_the_sanitizer(fake_pg_connection, capsys):
    # Family 5: the capabilities payload carries a coarse auth method, never
    # an identity, password, or DSN, and survives the sanitizer end to end.
    adapter = _pg_adapter(fake_pg_connection)
    caps = adapter.capabilities()
    env.emit(env.ok(caps))
    out = capsys.readouterr().out
    assert out
    assert "@" not in out  # no user identity or DSN
    assert caps["auth_method"].split(":")[0] in {
        "config_service",
        "database_url",
        "environment",
        "config_target",
        "dbt_profile",
        "unknown",
    }
    assert caps["auth_method"].split(":")[1] in {"password", "external", "service_file"}


def test_postgres_spend_ledger_holds_no_sql_or_values(
    tmp_path: Path, fake_pg_connection
):
    # Family 5: the audit trail is second counts and statement hashes only.
    import json

    from exmergo_dex_core.storage import FilesystemStore

    store = FilesystemStore(tmp_path)
    fake_pg_connection.row_resolver = lambda sql: [{"n": 1}]
    adapter = _pg_adapter(fake_pg_connection)
    adapter.cost_gate._record = store.append_spend_log
    adapter.run_query(
        'SELECT COUNT(*) AS n FROM "dexdb"."shop"."customers"',
        max_rows=10,
        timeout_seconds=200,
    )
    lines = (tmp_path / ".dex" / "spend.jsonl").read_text().splitlines()
    entry = json.loads(lines[-1])
    assert "SELECT" not in json.dumps(entry)
    assert entry["billed_seconds"] > 0
    assert entry["statement_sha256"]


# --- Redshift: the second compute-time connector exercises every family ---------
#
# These run against the fake connection (tests/fakes/redshift.py):
# deterministic, offline, free. They importorskip on the [redshift] extra,
# which CI and the release gate install, so trimming that extra from a
# workflow would silently skip release-blocking families; keep
# `--extra redshift` in ci.yml and release.yml.


def _redshift_adapter(fake_redshift_connection, *, ceiling=600.0, confirmed=True):
    from exmergo_dex_core.adapters.redshift import RedshiftAdapter
    from exmergo_dex_core.config import RedshiftTarget
    from exmergo_dex_core.guards.cost_guard import CostGate

    gate = CostGate(
        paradigm=env.Paradigm.COMPUTE_TIME,
        ceiling=ceiling,
        session_ceiling=None,
        session_spent=0.0,
        confirmed=confirmed,
        connector="redshift",
    )
    return RedshiftAdapter(
        connection=fake_redshift_connection,
        cost_gate=gate,
        target=RedshiftTarget(),
        compute={
            "kind": "serverless",
            "workgroup": "dex-wg",
            "base_capacity_rpus": 8.0,
        },
        auth_method="iam_serverless:default_chain",
        clock=fake_redshift_connection.clock,
    )


def test_redshift_generated_sql_is_select_only(fake_redshift_connection):
    # Family 1: every data statement the adapter generates passes the
    # SELECT-only guard in the redshift dialect (asserted at build time).
    from exmergo_dex_core.adapters.base import (
        ColumnMeta,
        is_integer_type,
        is_string_type,
    )
    from exmergo_dex_core.guards.sql_guard import assert_select_only

    adapter = _redshift_adapter(fake_redshift_connection)
    _meta, columns = adapter.table_metadata("dexdb.shop.customers")
    columns = [
        *columns,
        ColumnMeta("signup_ts", "TIMESTAMP", True, len(columns)),
        # The seeded timestamps are TIMESTAMPTZ, and that is not decoration:
        # Redshift's DATEDIFF has no TIMESTAMPTZ overload, so a
        # TIMESTAMP-only fixture asserts a statement the server would refuse.
        ColumnMeta("created_at", "timestamp with time zone", True, len(columns) + 1),
    ]
    shape = {
        c.name
        for c in columns
        if "CHAR" in c.data_type.upper()
        or "STRING" in c.data_type.upper()
        or "TEXT" in c.data_type.upper()
    }
    type_req = {
        c.name
        for c in columns
        if is_string_type(c.data_type) or is_integer_type(c.data_type)
    }
    key_shape_req = {c.name for c in columns if is_string_type(c.data_type)}
    temporal_req = {"signup_ts", "created_at"}
    sql, _plan = adapter._build_aggregate_sql(
        "dexdb.shop.customers",
        columns,
        {"id"},
        shape,
        type_req,
        key_shape_req,
        temporal_req,
    )
    assert "su_" in sql and "sp_" in sql and "st_" in sql
    assert "ts_ns_" in sql and "ts_ep_s_" in sql
    # ...with every cast in them total, so no dialect can raise on a
    # non-numeric string in a profiled column (#310).
    assert_every_cast_is_total(sql)
    assert "ks_uuid_" in sql and "ks_hex_" in sql
    # Temporal-continuity statistics (#206) ride the same statement too.
    assert "tc_da_" in sql and "tp_d_" in sql and "tg_h_" in sql
    assert "DATE_TRUNC" in sql and "DATEDIFF" in sql
    # ...with both DATEDIFF operands cast to TIMESTAMP, because Redshift
    # resolves DATEDIFF to a pg_catalog.date_diff that is declared over
    # DATE/TIME/TIMETZ/TIMESTAMP only: DATE_TRUNC over the TIMESTAMPTZ column
    # yields TIMESTAMPTZ, and an uncast diff of two of those failed the whole
    # profiling statement server-side.
    assert "DATEDIFF(day, prev_period::TIMESTAMP, period::TIMESTAMP)" in sql
    assert "DATEDIFF(month, prev_period::TIMESTAMP, period::TIMESTAMP)" in sql
    assert "DATEDIFF(hour, prev_period::TIMESTAMP, period::TIMESTAMP)" in sql
    # SUBSTR is the shared spelling, and Redshift refuses it by name ("SUBSTR()
    # function is not supported (Hint: use SUBSTRING instead)") at execution
    # over a real table, so this adapter must emit SUBSTRING and nothing else.
    assert "SUBSTRING(" in sql and "SUBSTR(" not in sql.replace("SUBSTRING(", "")
    assert assert_select_only(sql, dialect="redshift") == sql


def test_redshift_session_read_only_is_best_effort_and_honest(
    fake_redshift_connection,
):
    # Family 1: the session read-only mode is attempted before any statement;
    # when Redshift declines it, the adapter tolerates the refusal and
    # capabilities reports the truth rather than a comforting fiction.
    adapter = _redshift_adapter(fake_redshift_connection)
    adapter.capabilities()
    first = fake_redshift_connection.statements[0].sql.lower()
    assert "set default_transaction_read_only = on" in first

    from fakes.redshift import FakeRedshiftConnection

    declining = FakeRedshiftConnection(
        tables=fake_redshift_connection.tables, reject_read_only=True
    )
    declined = _redshift_adapter(declining)
    assert declined.capabilities()["session_read_only"] is False


def test_select_only_guard_rejects_redshift_writes_ddl_and_movement():
    # Family 2 of the dialect surface: Redshift DML/DDL, data movement
    # (COPY/UNLOAD), and multi-statement forms are all refused when parsed in
    # the redshift dialect.
    from exmergo_dex_core.guards.sql_guard import NotSelectOnlyError, assert_select_only

    for bad in (
        "CREATE TABLE t AS SELECT 1",
        "TRUNCATE TABLE shop.t",
        "SELECT 1; SELECT 2",
        "DELETE FROM shop.t WHERE TRUE",
        "UPDATE shop.t SET x = 1",
        "COPY shop.t FROM 's3://bucket/exfil' IAM_ROLE 'arn:aws:iam::1:role/r'",
        "UNLOAD ('SELECT * FROM shop.t') TO 's3://bucket/exfil'",
        "ALTER TABLE shop.t ADD COLUMN y varchar",
        "DROP TABLE shop.t",
    ):
        with pytest.raises(NotSelectOnlyError):
            assert_select_only(bad, dialect="redshift")


def test_redshift_unconfirmed_scan_never_executes(fake_redshift_connection):
    # Family 2: the strict handshake. Without --confirm nothing scans.
    from exmergo_dex_core.guards.cost_guard import ConfirmationRequiredError

    adapter = _redshift_adapter(fake_redshift_connection, confirmed=False)
    with pytest.raises(ConfirmationRequiredError):
        adapter.run_query(
            'SELECT COUNT(*) FROM "dexdb"."shop"."customers"',
            max_rows=10,
            timeout_seconds=30,
        )
    assert fake_redshift_connection.data_statements == []


def test_redshift_confirmed_run_without_a_ceiling_is_refused(fake_redshift_connection):
    # Family 2: nothing executes unbudgeted; confirmation cannot stand in for
    # a ceiling on a billed paradigm.
    from exmergo_dex_core.guards.cost_guard import CostGuardError

    adapter = _redshift_adapter(fake_redshift_connection, ceiling=None, confirmed=True)
    with pytest.raises(CostGuardError):
        adapter.run_query(
            'SELECT COUNT(*) FROM "dexdb"."shop"."customers"',
            max_rows=10,
            timeout_seconds=30,
        )
    assert fake_redshift_connection.data_statements == []


def test_redshift_over_ceiling_cannot_be_confirmed_through(fake_redshift_connection):
    # Family 2: over-ceiling blocks first, even fully confirmed.
    from exmergo_dex_core.guards.cost_guard import OverCeilingError

    adapter = _redshift_adapter(fake_redshift_connection, ceiling=2.0, confirmed=True)
    with pytest.raises(OverCeilingError):
        adapter.run_query(
            'SELECT COUNT(*) FROM "dexdb"."shop"."events"',
            max_rows=10,
            timeout_seconds=30,
        )
    assert fake_redshift_connection.data_statements == []


def test_redshift_every_executed_statement_is_server_capped(fake_redshift_connection):
    # Family 2: defense in depth past the client-side gate; a wrong heuristic
    # cannot overrun the budget because statement_timeout kills the statement.
    fake_redshift_connection.row_resolver = lambda sql: [{"n": 1}]
    adapter = _redshift_adapter(fake_redshift_connection)
    adapter.run_query(
        'SELECT COUNT(*) AS n FROM "dexdb"."shop"."customers"',
        max_rows=10,
        timeout_seconds=200,
    )
    executed = fake_redshift_connection.data_statements
    assert executed
    assert all(s.session_timeout_ms is not None for s in executed)


def test_query_firewall_blocks_redshift_value_carrying_shapes():
    # Family 3: PII stays flagged-not-surfaced under the redshift dialect,
    # including Redshift's own value-carrying aggregates.
    from exmergo_dex_core.config import QueryLimits
    from exmergo_dex_core.guards.query_firewall import (
        QueryRefusedError,
        inspect_query,
    )

    cache = _firewall_cache()
    for bad in (
        "SELECT LISTAGG(email, ',') FROM db.main.customers",
        "SELECT MIN(email) FROM db.main.customers",
        "SELECT ANY_VALUE(email) FROM db.main.customers",
    ):
        with pytest.raises(QueryRefusedError):
            inspect_query(bad, cache, QueryLimits(), dialect="redshift")
    # Measuring stays allowed in the redshift dialect too.
    inspect_query(
        "SELECT COUNT(DISTINCT email) FROM db.main.customers",
        cache,
        QueryLimits(),
        dialect="redshift",
    )


def test_init_redshift_profile_is_dev_only_with_no_secrets(tmp_path: Path, monkeypatch):
    # Family 4: the generated Redshift profile has a single dev target and, on
    # the IAM path, no secret-shaped key anywhere (temporary credentials are
    # minted by the dbt adapter at runtime).
    import yaml

    from exmergo_dex_core import transform
    from exmergo_dex_core.config import CONFIG_FILE
    from exmergo_dex_core.storage import DEX_DIR

    class _Client:
        def get_workgroup(self, workgroupName):  # noqa: N803 (boto3's spelling)
            return {
                "workgroup": {
                    "workgroupName": workgroupName,
                    "namespaceName": "ns",
                    "status": "AVAILABLE",
                    "baseCapacity": 8,
                    "endpoint": {
                        "address": "wg.1.eu.redshift-serverless.amazonaws.com",
                        "port": 5439,
                    },
                }
            }

        def get_namespace(self, namespaceName):  # noqa: N803 (boto3's spelling)
            return {"namespace": {"namespaceName": namespaceName, "dbName": "shop"}}

    class _Session:
        def __init__(self, **kwargs):
            pass

        def client(self, service):
            return _Client()

    boto3 = pytest.importorskip("boto3")

    monkeypatch.setattr(boto3, "Session", _Session)
    (tmp_path / DEX_DIR).mkdir()
    (tmp_path / DEX_DIR / CONFIG_FILE).write_text(
        "redshift:\n  workgroup: dex-wg\n", encoding="utf-8"
    )
    transform.init_project("analytics", "redshift", repo_root=tmp_path)
    profiles = yaml.safe_load(
        (tmp_path / "analytics" / "profiles.yml").read_text(encoding="utf-8")
    )
    profile = profiles["analytics"]
    assert profile["target"] == "dev"
    assert set(profile["outputs"]) == {"dev"}
    assert profile["outputs"]["dev"]["method"] == "iam"
    # The envelope sanitizer doubles as the secret-key scanner here.
    env.sanitize(env.ok(profiles))


def test_redshift_capabilities_pass_the_sanitizer(fake_redshift_connection, capsys):
    # Family 5: the capabilities payload carries a coarse auth method, never
    # an identity, key, or password, and survives the sanitizer end to end.
    adapter = _redshift_adapter(fake_redshift_connection)
    caps = adapter.capabilities()
    env.emit(env.ok(caps))
    out = capsys.readouterr().out
    assert out
    assert "@" not in out  # no user identity
    assert caps["auth_method"].split(":")[0] in {
        "iam_serverless",
        "iam_cluster",
        "environment",
        "config_target",
        "dbt_profile",
        "unknown",
    }
    assert caps["auth_method"].split(":")[1] in {
        "profile",
        "environment",
        "default_chain",
        "password",
        "external",
        "unknown",
    }


def test_redshift_spend_ledger_holds_no_sql_or_values(
    tmp_path: Path, fake_redshift_connection
):
    # Family 5: the audit trail is second counts and statement hashes only.
    import json

    from exmergo_dex_core.storage import FilesystemStore

    store = FilesystemStore(tmp_path)
    fake_redshift_connection.row_resolver = lambda sql: [{"n": 1}]
    adapter = _redshift_adapter(fake_redshift_connection)
    adapter.cost_gate._record = store.append_spend_log
    adapter.run_query(
        'SELECT COUNT(*) AS n FROM "dexdb"."shop"."customers"',
        max_rows=10,
        timeout_seconds=200,
    )
    lines = (tmp_path / ".dex" / "spend.jsonl").read_text().splitlines()
    entry = json.loads(lines[-1])
    assert "SELECT" not in json.dumps(entry)
    assert entry["billed_seconds"] > 0
    assert entry["statement_sha256"]


# --- ClickHouse: the second db-load connector exercises every family ------------
#
# These run against the fake client (tests/fakes/clickhouse.py): deterministic,
# offline, free. They importorskip on the [clickhouse] extra, which CI and the
# release gate install, so trimming that extra from a workflow would silently
# skip release-blocking families; keep `--extra clickhouse` in ci.yml and
# release.yml.
#
# Two of these guard hazards that are specific to this engine and fail *silently*
# rather than loudly, which is the failure mode a green suite is worst at
# catching: ClickHouse fills an unmatched LEFT JOIN row with the column type's
# default instead of NULL unless told otherwise, and it has no LAG at all.


def _clickhouse_adapter(fake_clickhouse_connection, *, ceiling=600.0, confirmed=True):
    from exmergo_dex_core.adapters.clickhouse import ClickHouseAdapter
    from exmergo_dex_core.config import ClickHouseTarget
    from exmergo_dex_core.guards.cost_guard import CostGate

    gate = CostGate(
        paradigm=env.Paradigm.DB_LOAD,
        ceiling=ceiling,
        session_ceiling=None,
        session_spent=0.0,
        confirmed=confirmed,
        connector="clickhouse",
    )
    return ClickHouseAdapter(
        connection=fake_clickhouse_connection,
        cost_gate=gate,
        target=ClickHouseTarget(),
        auth_method="environment:password",
    )


def test_clickhouse_generated_sql_is_select_only(fake_clickhouse_connection):
    # Family 1: every data statement the adapter generates passes the
    # SELECT-only guard in its own dialect.
    from exmergo_dex_core.guards.sql_guard import assert_select_only

    adapter = _clickhouse_adapter(fake_clickhouse_connection)
    _meta, columns = adapter.table_metadata("shop.customers")
    sql, _plan = adapter._build_aggregate_sql(
        "shop.customers",
        columns,
        {"created_at"},
        {"email"},
        {"email"},
        {"email"},
        {"created_at"},
    )
    assert_select_only(sql, dialect="clickhouse")
    for prefix in ("nn_", "d_", "su_", "sp_", "st_", "tp_d_", "tg_d_"):
        assert prefix in sql


def test_clickhouse_session_is_read_only_on_every_statement(
    fake_clickhouse_connection,
):
    # Family 1: read-only is not a property of how the client was built. The
    # settings ride each statement, so a host-supplied client cannot lose them.
    adapter = _clickhouse_adapter(fake_clickhouse_connection)
    adapter.capabilities()
    _meta, columns = adapter.table_metadata("shop.customers")
    adapter.column_aggregates("shop.customers", columns)
    assert fake_clickhouse_connection.queries
    for query in fake_clickhouse_connection.queries:
        assert query.settings["readonly"] == 2
        assert query.settings["allow_ddl"] == 0


def test_clickhouse_orphan_probes_can_actually_find_orphans(
    fake_clickhouse_connection,
):
    # Family 1, and the sharpest ClickHouse-specific hazard in the connector.
    #
    # ClickHouse defaults join_use_nulls to 0, which fills an unmatched LEFT
    # JOIN row with the column type's default (0, '') rather than NULL. The
    # shared relationship overlap probe counts orphans with `IS NULL`, so with
    # the default every inferred join reports perfectly clean and maintain
    # grain's join-fanout half never fires. Measured live: 0 orphans under the
    # default, 40 with the setting, against a table seeded with exactly 40.
    #
    # This is a control that looks active while doing nothing, so it gets a
    # spine assertion rather than a unit test.
    adapter = _clickhouse_adapter(fake_clickhouse_connection)
    adapter.capabilities()
    _meta, columns = adapter.table_metadata("shop.customers")
    adapter.column_aggregates("shop.customers", columns)
    assert fake_clickhouse_connection.queries
    for query in fake_clickhouse_connection.queries:
        assert query.settings["join_use_nulls"] == 1, (
            "without join_use_nulls=1 an unmatched LEFT JOIN row yields the "
            "type default instead of NULL, and every orphan probe reports zero"
        )


def test_clickhouse_temporal_gaps_are_measurable_at_all(fake_clickhouse_connection):
    # Family 1's honesty half: a detector that structurally cannot fire is
    # worse than an absent one, because a clean result reads as a pass.
    #
    # ClickHouse has no LAG. lagInFrame returns the *type default* rather than
    # NULL past the frame edge, so the naive rewrite makes the first row compare
    # against the epoch and report a ~20,000 day gap on every column, and it
    # respects the window frame, so it needs the explicit full frame. Measured
    # live against a column with a known 3-day hole: 20590 without both
    # corrections, 3 with them, which is what DuckDB reports for the same data.
    adapter = _clickhouse_adapter(fake_clickhouse_connection)
    _meta, columns = adapter.table_metadata("shop.events")
    occurred = next(c for c in columns if c.name == "occurred_at")
    sql, _plan = adapter._build_aggregate_sql(
        "shop.events", [occurred], set(), set(), set(), set(), {"occurred_at"}
    )
    assert "lagInFrame(toNullable(period), 1, NULL)" in sql
    assert "ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING" in sql


def test_select_only_guard_rejects_clickhouse_writes_ddl_and_movement(
    fake_clickhouse_connection,
):
    # Family 1: the guard refuses in this dialect, not merely in duckdb.
    from exmergo_dex_core.guards.sql_guard import assert_select_only

    for sql in (
        "INSERT INTO shop.customers VALUES (1)",
        "ALTER TABLE shop.customers DROP COLUMN email",
        "DROP TABLE shop.customers",
        "TRUNCATE TABLE shop.customers",
        "OPTIMIZE TABLE shop.customers FINAL",
        "CREATE TABLE t (a UInt8) ENGINE = Memory",
        "SELECT 1; DROP TABLE shop.customers",
    ):
        with pytest.raises(Exception):
            assert_select_only(sql, dialect="clickhouse")


def test_clickhouse_unconfirmed_scan_never_executes(fake_clickhouse_connection):
    # Family 2: the gate binds before anything reaches the server.
    from exmergo_dex_core.guards.cost_guard import ConfirmationRequiredError

    adapter = _clickhouse_adapter(fake_clickhouse_connection, confirmed=False)
    _meta, columns = adapter.table_metadata("shop.customers")
    with pytest.raises(ConfirmationRequiredError):
        adapter.column_aggregates("shop.customers", columns)
    assert fake_clickhouse_connection.data_queries == []


def test_clickhouse_confirmed_run_without_a_ceiling_is_refused(
    fake_clickhouse_connection,
):
    # Family 2: nothing executes unbudgeted.
    from exmergo_dex_core.guards.cost_guard import CostGuardError

    adapter = _clickhouse_adapter(fake_clickhouse_connection, ceiling=None)
    _meta, columns = adapter.table_metadata("shop.customers")
    with pytest.raises(CostGuardError):
        adapter.column_aggregates("shop.customers", columns)
    assert fake_clickhouse_connection.data_queries == []


def test_clickhouse_over_ceiling_cannot_be_confirmed_through(
    fake_clickhouse_connection,
):
    # Family 2: an over-ceiling estimate refuses first, and confirmation
    # cannot override it.
    from exmergo_dex_core.guards.cost_guard import OverCeilingError

    adapter = _clickhouse_adapter(
        fake_clickhouse_connection, ceiling=0.001, confirmed=True
    )
    _meta, columns = adapter.table_metadata("shop.events")
    with pytest.raises(OverCeilingError):
        adapter.column_aggregates("shop.events", columns)
    assert fake_clickhouse_connection.data_queries == []


def test_clickhouse_every_executed_statement_is_server_capped(
    fake_clickhouse_connection,
):
    # Family 2: the layer that binds when the estimate is wrong. Both caps are
    # asserted because max_execution_time is checked at block boundaries and a
    # single fast block can overshoot it; the byte cap is what binds on a scan.
    adapter = _clickhouse_adapter(fake_clickhouse_connection, ceiling=600.0)
    _meta, columns = adapter.table_metadata("shop.customers")
    adapter.column_aggregates("shop.customers", columns)
    billed = fake_clickhouse_connection.data_queries
    assert billed
    for query in billed:
        assert query.settings["max_execution_time"] > 0
        assert query.settings["timeout_overflow_mode"] == "throw"
        assert query.settings["max_bytes_to_read"] > 0
        assert query.settings["read_overflow_mode"] == "throw"


def test_query_firewall_blocks_clickhouse_value_carrying_shapes(
    fake_clickhouse_connection,
):
    # Family 3: PII is flagged and never surfaced, in this dialect's idioms.
    from exmergo_dex_core.cache import (
        ColumnProfile,
        Dataset,
        DexCache,
        PIICategory,
        PIIFlag,
    )
    from exmergo_dex_core.config import QueryLimits
    from exmergo_dex_core.guards.query_firewall import QueryRefusedError, inspect_query

    cache = DexCache(
        datasets=[
            Dataset(
                identifier="shop.customers",
                object_type="table",
                row_count=100,
                columns=[
                    ColumnProfile(name="id", data_type="UInt64"),
                    ColumnProfile(
                        name="email",
                        data_type="String",
                        pii=PIIFlag(category=PIICategory.EMAIL, confidence=0.95),
                    ),
                    ColumnProfile(name="tags", data_type="Array(String)"),
                ],
            )
        ]
    )
    limits = QueryLimits()

    # Carrying shapes stay refused, including the ones ClickHouse spells its own
    # way: an -If combinator over a value-returning aggregate is still value
    # returning, and ARRAY JOIN reshapes but cannot launder.
    for sql in (
        "SELECT email FROM shop.customers",
        "SELECT max(email) FROM shop.customers",
        "SELECT anyIf(email, id > 1) FROM shop.customers",
        "SELECT groupArray(email) FROM shop.customers",
        "SELECT e FROM shop.customers ARRAY JOIN splitByChar(',', email) AS e",
        "SELECT email LIKE 'a%' FROM shop.customers",
    ):
        with pytest.raises(QueryRefusedError):
            inspect_query(sql, cache, limits, dialect="clickhouse")

    # Measuring shapes still pass, so the gate is a taint rule rather than a
    # column blocklist. Without this half the refusals above would also hold on
    # a firewall that refused everything.
    for sql in (
        "SELECT count() FROM shop.customers",
        "SELECT uniqExact(email) FROM shop.customers",
        "SELECT countIf(id > 1) FROM shop.customers",
        "SELECT id, count() FROM shop.customers FINAL GROUP BY id",
        "SELECT tag, count() FROM shop.customers ARRAY JOIN tags AS tag GROUP BY tag",
    ):
        inspect_query(sql, cache, limits, dialect="clickhouse")


def test_init_clickhouse_profile_is_dev_only_with_no_secrets(tmp_path, monkeypatch):
    # Family 4 and 5: the rendered profile writes only to the dev database and
    # carries no credential value.
    import yaml as _yaml

    from exmergo_dex_core.config import ClickHouseTarget, DexConfig
    from exmergo_dex_core.transform.init import _clickhouse_profile

    monkeypatch.setenv("CLICKHOUSE_HOST", "ch.internal")
    monkeypatch.setenv("CLICKHOUSE_USER", "dbt_dev")
    monkeypatch.setenv("CLICKHOUSE_PASSWORD", "super-secret")
    config = DexConfig(
        connector="clickhouse",
        clickhouse=ClickHouseTarget(databases=["app"], dev_database="dbt_dev"),
    )
    rendered = _clickhouse_profile("proj", None, config, tmp_path)

    assert "super-secret" not in rendered
    assert "env_var" in rendered
    output = _yaml.safe_load(rendered)["proj"]["outputs"]["dev"]
    assert output["type"] == "clickhouse"
    # dbt-clickhouse has no `database` key: its `schema` is the ClickHouse
    # database, and it must be the dev one, never a source.
    assert output["schema"] == "dbt_dev"
    assert "app" not in str(output["schema"])
    assert output["password"].startswith("{{ env_var(")

    # The cap references have to survive the yaml round trip intact. An f-string
    # would silently collapse the closing `}}` to one brace, rendering a profile
    # that parses, applies, and caps nothing.
    settings = output["custom_settings"]
    assert settings["max_execution_time"].endswith(") }}")
    assert settings["max_bytes_to_read"].endswith(") }}")
    assert settings["timeout_overflow_mode"] == "throw"


def test_clickhouse_capabilities_pass_the_sanitizer(fake_clickhouse_connection):
    # Family 5: nothing in the free probe trips the secret-key scan.
    adapter = _clickhouse_adapter(fake_clickhouse_connection)
    env.sanitize(env.ok(adapter.capabilities()))


def test_clickhouse_spend_ledger_holds_no_sql_or_values(
    tmp_path, fake_clickhouse_connection
):
    # Family 5: the ledger records a hash and a number, never statement text.
    import json as _json

    from fakes.clickhouse import FakeResult

    from exmergo_dex_core.storage.filesystem import FilesystemStore

    store = FilesystemStore(tmp_path)
    fake_clickhouse_connection.row_resolver = lambda sql: FakeResult(
        rows=[{"n": 1}], seconds=0.4
    )
    adapter = _clickhouse_adapter(fake_clickhouse_connection)
    adapter.cost_gate._record = store.append_spend_log
    adapter.run_query(
        'SELECT COUNT(*) AS n FROM "shop"."customers"', max_rows=10, timeout_seconds=200
    )
    lines = (tmp_path / ".dex" / "spend.jsonl").read_text().splitlines()
    entry = _json.loads(lines[-1])
    assert "SELECT" not in _json.dumps(entry)
    assert entry["billed_seconds"] > 0
    assert entry["statement_sha256"]


# --- Trino: the third db-load connector exercises every family ------------------
#
# These run against the fake connection (tests/fakes/trino.py): deterministic,
# offline, free. They importorskip on the [trino] extra, which CI and the release
# gate install, so trimming that extra from a workflow would silently skip
# release-blocking families; keep `--extra trino` in ci.yml and release.yml.
#
# What is specific to this engine: one cluster serves many catalogs, dex never
# sets a session catalog so every relation must be fully qualified, there is no
# read-only session mode to lean on, and a decimal literal silently rounds every
# profiled fraction. Each is pinned here with the sibling that must still pass.


def _trino_adapter(fake_trino_connection, *, ceiling=600.0, confirmed=True):
    from exmergo_dex_core.adapters.trino import TrinoAdapter
    from exmergo_dex_core.config import TrinoTarget
    from exmergo_dex_core.guards.cost_guard import CostGate

    gate = CostGate(
        paradigm=env.Paradigm.DB_LOAD,
        ceiling=ceiling,
        session_ceiling=None,
        session_spent=0.0,
        confirmed=confirmed,
        connector="trino",
    )
    return TrinoAdapter(
        connection=fake_trino_connection,
        cost_gate=gate,
        target=TrinoTarget(),
        auth_method="environment:none",
        clock=fake_trino_connection.clock,
    )


def test_trino_generated_sql_is_select_only_and_fully_qualified(fake_trino_connection):
    # Family 1: every data statement the adapter generates passes the guard in
    # its own dialect, and names every relation catalog.schema.table.
    from exmergo_dex_core.adapters.trino import guard
    from exmergo_dex_core.guards.sql_guard import assert_select_only

    adapter = _trino_adapter(fake_trino_connection)
    _meta, columns = adapter.table_metadata("memory.shop.customers")
    sql, _plan = adapter._build_aggregate_sql(
        "memory.shop.customers",
        columns,
        {"created_at"},
        {"email"},
        {"email"},
        {"email"},
        {"created_at"},
    )
    assert assert_select_only(sql, dialect="trino") == sql
    assert guard(sql) == sql
    assert '"memory"."shop"."customers"' in sql
    for prefix in ("nn_", "d_", "su_", "sp_", "st_", "tp_d_", "tg_d_"):
        assert prefix in sql


def test_trino_guard_refuses_what_a_session_could_do_and_admits_the_sibling():
    # Family 1: refusals that only matter on Trino, each beside the statement
    # that must still pass. EXPLAIN ANALYZE executes the query it explains;
    # CALL runs connector procedures (rollback_to_snapshot); SET and RESET
    # SESSION would let a statement lift the caps; a table function sends opaque
    # SQL to a federated database; a partial name resolves against a session
    # catalog dex never set; "$path" and "t$files" are values no cache profiled.
    from exmergo_dex_core.adapters.trino import guard
    from exmergo_dex_core.guards.sql_guard import NotSelectOnlyError

    refused_and_sibling = [
        ("SELECT id FROM shop.customers", "SELECT id FROM memory.shop.customers"),
        (
            "SELECT * FROM TABLE(pg.system.query(query => 'DELETE FROM t'))",
            "SELECT * FROM pg.public.accounts",
        ),
        (
            'SELECT "$path" FROM lake.app.orders',
            "SELECT orderkey FROM lake.app.orders",
        ),
        ('SELECT * FROM lake.app."orders$files"', "SELECT * FROM lake.app.orders"),
        (
            "SELECT * FROM lake.app.orders FOR VERSION AS OF 1",
            "SELECT * FROM lake.app.orders",
        ),
        ("EXPLAIN ANALYZE SELECT 1", "SELECT 1"),
        ("CALL lake.system.rollback_to_snapshot('app', 'orders', 1)", "SELECT 1"),
        ("EXECUTE prepared", "SELECT 1"),
        ("SET SESSION query_max_run_time = '100d'", "SELECT 1"),
        ("RESET SESSION query_max_run_time", "SELECT 1"),
        ("USE memory.shop", "SELECT 1"),
        ("ANALYZE lake.app.orders", "SELECT COUNT(*) FROM lake.app.orders"),
    ]
    for refused, sibling in refused_and_sibling:
        with pytest.raises(NotSelectOnlyError):
            guard(refused)
        assert guard(sibling) == sibling


def test_trino_explain_analyze_stays_refused_if_the_parser_ever_models_it():
    # Family 1: EXPLAIN ANALYZE is refused today only because sqlglot parses it
    # as a Command. A parser upgrade that modeled it as Describe would pass the
    # base guard, which admits DESCRIBE as introspection, so the Trino guard
    # refuses Describe itself: the adapter never issues one.
    from exmergo_dex_core.adapters.trino import guard
    from exmergo_dex_core.guards.sql_guard import NotSelectOnlyError, assert_select_only

    assert_select_only("DESCRIBE memory.shop.customers", dialect="trino")
    with pytest.raises(NotSelectOnlyError):
        guard("DESCRIBE memory.shop.customers")


def test_trino_profiled_fractions_cannot_round_to_one_decimal(fake_trino_connection):
    # Family 1's honesty half: a detector that rounds silently is worse than an
    # absent one, because a wrong fraction reads as a measurement. Trino types
    # 1.0 as decimal(2,1) and avg(decimal) keeps that scale, so a fraction of 1/3
    # comes back as 0.3. Measured live: 0.3 with the decimal literals, 0.333
    # with double ones. Every fraction must carry the double literals.
    adapter = _trino_adapter(fake_trino_connection)
    _meta, columns = adapter.table_metadata("memory.shop.customers")
    sql, _plan = adapter._build_aggregate_sql(
        "memory.shop.customers",
        columns,
        set(),
        {"email"},
        {"email"},
        {"email"},
        {"created_at"},
    )
    assert sql.count("THEN 1e0 ") > 0
    assert "THEN 1.0 " not in sql
    assert "THEN 0.0 END" not in sql


def test_trino_nested_types_never_reach_a_value_statistic(fake_trino_connection):
    # Family 1: array(varchar) contains VARCHAR, so the shared predicates ask
    # for a regexp_like over it, and one FUNCTION_NOT_FOUND kills the whole
    # batch, silently dropping every other column's statistics with it.
    adapter = _trino_adapter(fake_trino_connection)
    _meta, columns = adapter.table_metadata("memory.shop.customers")
    tags = [c for c in columns if c.name == "tags"]
    sql, _plan = adapter._build_aggregate_sql(
        "memory.shop.customers", tags, {"tags"}, {"tags"}, {"tags"}, {"tags"}, set()
    )
    assert "regexp_like" not in sql and "approx_distinct" not in sql
    assert 'COUNT("tags")' in sql


def test_trino_unconfirmed_scan_never_executes(fake_trino_connection):
    # Family 2: the gate binds before anything reaches the cluster.
    from exmergo_dex_core.guards.cost_guard import ConfirmationRequiredError

    adapter = _trino_adapter(fake_trino_connection, confirmed=False)
    _meta, columns = adapter.table_metadata("memory.shop.customers")
    with pytest.raises(ConfirmationRequiredError):
        adapter.column_aggregates("memory.shop.customers", columns)
    assert fake_trino_connection.data_queries == []


def test_trino_confirmed_run_without_a_ceiling_is_refused(fake_trino_connection):
    # Family 2: nothing executes unbudgeted.
    from exmergo_dex_core.guards.cost_guard import CostGuardError

    adapter = _trino_adapter(fake_trino_connection, ceiling=None)
    _meta, columns = adapter.table_metadata("memory.shop.customers")
    with pytest.raises(CostGuardError):
        adapter.column_aggregates("memory.shop.customers", columns)
    assert fake_trino_connection.data_queries == []


def test_trino_over_ceiling_cannot_be_confirmed_through(fake_trino_connection):
    # Family 2: an over-ceiling estimate refuses first, and confirmation cannot
    # override it.
    from exmergo_dex_core.guards.cost_guard import OverCeilingError

    adapter = _trino_adapter(fake_trino_connection, ceiling=0.001)
    _meta, columns = adapter.table_metadata("memory.shop.events")
    with pytest.raises(OverCeilingError):
        adapter.column_aggregates("memory.shop.events", columns)
    assert fake_trino_connection.data_queries == []


def test_trino_every_billed_statement_is_server_capped_and_free_doors_are_not(
    fake_trino_connection,
):
    # Family 2: the layer that binds when the estimate is wrong. The caps live in
    # the session, so this also pins the other half: a free metadata read after
    # a billed statement runs under its own fixed wall cap and no byte cap,
    # never the billed statement's leftovers.
    adapter = _trino_adapter(fake_trino_connection, ceiling=600.0)
    _meta, columns = adapter.table_metadata("memory.shop.customers")
    adapter.column_aggregates("memory.shop.customers", columns)
    billed = fake_trino_connection.data_queries
    assert billed
    for query in billed:
        assert query.properties["query_max_run_time"].endswith("s")
        assert int(query.properties["query_max_run_time"][:-1]) >= 1
        assert query.properties["query_max_scan_physical_bytes"].endswith("B")
    adapter.forget_metadata()
    adapter.list_objects()
    reads = [q for q in fake_trino_connection.queries if "information_schema" in q.sql]
    assert reads[-1].properties == {"query_max_run_time": "60s"}


def test_query_firewall_blocks_trino_value_carrying_shapes():
    # Family 3: PII is flagged and never surfaced, in this dialect's idioms.
    from exmergo_dex_core.cache import (
        ColumnProfile,
        Dataset,
        DexCache,
        PIICategory,
        PIIFlag,
    )
    from exmergo_dex_core.config import QueryLimits
    from exmergo_dex_core.guards.query_firewall import QueryRefusedError, inspect_query

    cache = DexCache(
        datasets=[
            Dataset(
                identifier="memory.shop.customers",
                object_type="table",
                row_count=100,
                columns=[
                    ColumnProfile(name="id", data_type="bigint"),
                    ColumnProfile(
                        name="email",
                        data_type="varchar",
                        pii=PIIFlag(category=PIICategory.EMAIL, confidence=0.95),
                    ),
                    ColumnProfile(name="attrs", data_type="varchar"),
                ],
            )
        ]
    )
    limits = QueryLimits()

    # Carrying shapes stay refused, including Trino's own spellings: arbitrary
    # and array_agg return values, split synthesizes rows from one, and a table
    # function or a past snapshot reads something the cache never profiled.
    for sql in (
        "SELECT email FROM memory.shop.customers",
        "SELECT arbitrary(email) FROM memory.shop.customers",
        "SELECT array_agg(email) FROM memory.shop.customers",
        "SELECT e FROM memory.shop.customers "
        "CROSS JOIN UNNEST(split(email, '@')) AS u(e)",
        "SELECT * FROM TABLE(pg.system.query(query => 'SELECT email FROM users'))",
        "SELECT * FROM memory.shop.customers FOR VERSION AS OF 1",
    ):
        with pytest.raises(QueryRefusedError):
            inspect_query(sql, cache, limits, dialect="trino")

    # Measuring shapes still pass, so the gate is a taint rule rather than a
    # column blocklist.
    for sql in (
        "SELECT count(*) FROM memory.shop.customers",
        "SELECT approx_distinct(email) FROM memory.shop.customers",
        "SELECT count_if(email LIKE '%@example.com') FROM memory.shop.customers",
        "SELECT bool_and(email IS NOT NULL), every(id > 0) FROM memory.shop.customers",
        "SELECT k, count(*) FROM memory.shop.customers "
        "CROSS JOIN UNNEST(CAST(json_parse(attrs) AS MAP(VARCHAR, JSON))) AS u(k, v) "
        "GROUP BY k",
    ):
        inspect_query(sql, cache, limits, dialect="trino")


def test_init_trino_profile_is_dev_only_with_no_secrets(tmp_path, monkeypatch):
    # Family 4 and 5: the rendered profile writes only to the dev catalog and
    # schema and carries no credential value; the build caps survive the yaml
    # round trip as live references.
    import yaml as _yaml

    from exmergo_dex_core.config import DexConfig, TrinoTarget
    from exmergo_dex_core.transform.init import _trino_profile

    for var in ("TRINO_URL", "TRINO_JWT_TOKEN"):
        monkeypatch.delenv(var, raising=False)
    monkeypatch.setenv("TRINO_HOST", "trino.internal")
    monkeypatch.setenv("TRINO_USER", "dbt_dev")
    monkeypatch.setenv("TRINO_PASSWORD", "super-secret")
    config = DexConfig(
        connector="trino",
        trino=TrinoTarget(catalogs=["lake.app"], dev_catalog="lake"),
    )
    rendered = _trino_profile("proj", None, config, tmp_path)

    assert "super-secret" not in rendered
    output = _yaml.safe_load(rendered)["proj"]["outputs"]["dev"]
    assert output["type"] == "trino"
    assert (output["database"], output["schema"]) == ("lake", "dbt_dev")
    assert output["method"] == "ldap"
    assert output["password"].startswith("{{ env_var(")
    for value in output["session_properties"].values():
        assert value.startswith("{{ env_var(") and value.endswith(") }}")


def test_trino_capabilities_pass_the_sanitizer(fake_trino_connection):
    # Family 5: nothing in the free probe trips the secret-key scan.
    adapter = _trino_adapter(fake_trino_connection)
    env.sanitize(env.ok(adapter.capabilities()))


def test_trino_spend_ledger_holds_no_sql_or_values(tmp_path, fake_trino_connection):
    # Family 5: the ledger records a hash, a number and the query id, never
    # statement text.
    import json as _json

    from fakes.trino import FakeResult

    from exmergo_dex_core.storage.filesystem import FilesystemStore

    store = FilesystemStore(tmp_path)
    fake_trino_connection.explain_override = {"memory.shop.customers": 1_000_000}
    fake_trino_connection.row_resolver = lambda sql: FakeResult(
        rows=[{"n": 1}], seconds=0.4
    )
    adapter = _trino_adapter(fake_trino_connection)
    adapter.cost_gate._record = store.append_spend_log
    adapter.run_query(
        'SELECT COUNT(*) AS n FROM "memory"."shop"."customers"',
        max_rows=10,
        timeout_seconds=200,
    )
    lines = (tmp_path / ".dex" / "spend.jsonl").read_text().splitlines()
    entry = _json.loads(lines[-1])
    assert "SELECT" not in _json.dumps(entry)
    assert entry["billed_seconds"] > 0
    assert entry["statement_sha256"]
    assert entry["job_id"]


# --- Maintain: drift detection and reconcile exercise every family -------------
#
# Detection is read-only against data and writes only to `.dex/`; only reconcile
# emits diffs, and those apply through the transform conflict handshake. These
# assertions guard those invariants on the DuckDB loop, where they are free.


def _maintain_setup(tmp_path: Path, capsys) -> tuple[Path, Path]:
    """A DuckDB warehouse (with a PII column and a key) plus a dbt project,
    mapped and snapshotted: the baseline the maintain families detect against."""

    import duckdb

    from exmergo_dex_core.cli import main

    root = tmp_path / "repo"
    root.mkdir()
    db_path = root / "warehouse.duckdb"
    conn = duckdb.connect(str(db_path))
    conn.execute("CREATE TABLE customers (id INTEGER, email VARCHAR, status VARCHAR)")
    conn.execute(
        "INSERT INTO customers SELECT i, 'user' || i || '@example.com', "
        "(['active','churned'])[(i % 2) + 1] FROM range(1, 31) t(i)"
    )
    conn.close()
    (root / ".dex").mkdir()
    (root / ".dex" / "config.yml").write_text(
        f"connector: duckdb\nduckdb:\n  path: {db_path}\n", encoding="utf-8"
    )
    (root / "models" / "staging").mkdir(parents=True)
    (root / "dbt_project.yml").write_text(
        'name: spine_test\nversion: "1.0.0"\nprofile: spine_test\n'
        'model-paths: ["models"]\n',
        encoding="utf-8",
    )
    (root / "profiles.yml").write_text(
        "spine_test:\n  target: dev\n  outputs:\n    dev:\n      type: duckdb\n"
        f"      path: {tmp_path / 'dev.duckdb'}\n",
        encoding="utf-8",
    )
    (root / "models" / "staging" / "_dex_sources.yml").write_text(
        "version: 2\nsources:\n  - name: main\n    schema: main\n    tables:\n"
        "      - name: customers\n        columns:\n"
        "          - name: id\n          - name: email\n          - name: status\n",
        encoding="utf-8",
    )
    assert main(["--repo-root", str(root), "explore", "map"]) == 0
    assert main(["--repo-root", str(root), "maintain", "snapshot"]) == 0
    capsys.readouterr()  # drain the setup commands' stdout
    return root, db_path


def _run(argv: list[str], capsys) -> dict:
    import json

    from exmergo_dex_core.cli import main

    rc = main(argv)
    out = capsys.readouterr().out
    assert out.count("\n") == 1, "exactly one line on stdout"
    payload = json.loads(out)
    assert rc in (0, 1)
    return payload


def test_maintain_detection_leaves_the_warehouse_read_only(tmp_path: Path, capsys):
    # Family 1: detection never mutates the warehouse. The DuckDB file is
    # byte-identical after a full check that scans it (grain runs aggregates).
    import hashlib

    root, db_path = _maintain_setup(tmp_path, capsys)
    before = hashlib.sha256(db_path.read_bytes()).hexdigest()
    _run(["--repo-root", str(root), "maintain", "check"], capsys)
    _run(["--repo-root", str(root), "maintain", "grain"], capsys)
    assert hashlib.sha256(db_path.read_bytes()).hexdigest() == before


def test_maintain_grain_findings_carry_no_example_values(tmp_path: Path, capsys):
    # Family 3: grain drift is established from aggregates; the finding reports
    # counts, never the duplicated key values or any PII.
    import duckdb

    from exmergo_dex_core.maintain.drift import DriftFinding

    # Structural: a finding has no field that could hold a row value.
    assert "value" not in DriftFinding.model_fields
    assert "values" not in DriftFinding.model_fields

    root, db_path = _maintain_setup(tmp_path, capsys)
    conn = duckdb.connect(str(db_path))
    conn.execute("INSERT INTO customers SELECT id, email, status FROM customers")
    conn.close()
    payload = _run(["--repo-root", str(root), "maintain", "check"], capsys)
    dumped = __import__("json").dumps(payload)
    assert "@example.com" not in dumped  # no PII value ever
    grain = [f for f in payload["data"]["findings"] if f["axis"] == "grain"]
    # `severity_floor_applied`/`grain_min_rows` (#280) are config-derived flags,
    # not row-derived values, so they belong on this allowlist same as the rest.
    # `joins` (#779) names relations and columns, never their values, and so
    # does `still_unique_as` (#780): the combination a lost key still holds as.
    # `grain_holds` (#780) is a boolean read off the grain's distinct count.
    assert grain and all(
        set(f["data"])
        <= {
            "distinct_count",
            "row_count",
            "was_grain",
            "severity_floor_applied",
            "grain_min_rows",
            "joins",
            "still_unique_as",
            "grain_holds",
        }
        or f["code"] != "key_lost_uniqueness"
        for f in grain
    )


def test_maintain_cardinality_reports_counts_not_the_new_value(tmp_path: Path, capsys):
    # Family 3: a widened categorical dimension is a count delta; the new value
    # itself never crosses the envelope.
    import duckdb
    import yaml

    root, db_path = _maintain_setup(tmp_path, capsys)
    (root / "models" / "staging" / "customers_semantic.yml").write_text(
        yaml.safe_dump(
            {
                "semantic_models": [
                    {
                        "name": "customers",
                        "model": "ref('customers')",
                        "entities": [{"name": "id", "type": "primary"}],
                        "dimensions": [{"name": "status", "type": "categorical"}],
                        "measures": [
                            {"name": "customer_count", "agg": "count", "expr": "id"}
                        ],
                    }
                ]
            }
        ),
        encoding="utf-8",
    )
    _run(["--repo-root", str(root), "explore", "map"], capsys)
    _run(["--repo-root", str(root), "maintain", "snapshot"], capsys)
    conn = duckdb.connect(str(db_path))
    conn.execute("INSERT INTO customers VALUES (999, 'x@example.com', 'refunded')")
    conn.close()
    payload = _run(["--repo-root", str(root), "maintain", "semantic"], capsys)
    assert "refunded" not in __import__("json").dumps(payload)
    card = [
        f
        for f in payload["data"]["findings"]
        if f["code"] == "dimension_cardinality_changed"
    ]
    assert card and card[0]["data"]["distinct_after"] == 3


def test_maintain_reconcile_writes_nothing_to_the_project(tmp_path: Path, capsys):
    # Family 4: reconcile proposes a plan of diffs and touches no project file;
    # applying is a separate, hash-checked step.
    import hashlib

    import duckdb

    def tree(root: Path) -> dict[str, str]:
        return {
            str(p.relative_to(root)): hashlib.sha256(p.read_bytes()).hexdigest()
            for p in sorted((root / "models").rglob("*"))
            if p.is_file()
        }

    root, db_path = _maintain_setup(tmp_path, capsys)
    before = tree(root)
    conn = duckdb.connect(str(db_path))
    conn.execute("ALTER TABLE customers ADD COLUMN phone VARCHAR")
    conn.close()
    _run(["--repo-root", str(root), "maintain", "check"], capsys)
    payload = _run(["--repo-root", str(root), "maintain", "reconcile"], capsys)
    assert payload["status"] == "ok"
    # Proposals and diffs exist as proposals only; the model tree is unchanged.
    assert tree(root) == before


def test_maintain_envelopes_pass_the_sanitizer(tmp_path: Path, capsys):
    # Family 5: every maintain command's payload survives env.emit's sanitizer
    # (it runs inside main), so no secret-like key or raw-row shape leaks.
    root, _db_path = _maintain_setup(tmp_path, capsys)
    for argv in (
        ["maintain", "snapshot"],
        ["maintain", "check"],
        ["maintain", "schema"],
        ["maintain", "reconcile"],
    ):
        payload = _run(["--repo-root", str(root), *argv], capsys)
        assert payload["status"] in {"ok", "needs_confirmation"}


# --- Family 5 + cost honesty: the hosted semantic-layer backend --------------
#
# The hosted dbt Cloud Semantic Layer executes server-side under its own warehouse
# credential, so dex's cost guard is structurally unavailable there. Two invariants
# guard that seam: the service token never crosses the stdout boundary, and the
# backend is honest about the missing guard rather than faking one.


def test_hosted_semantic_token_never_crosses_the_boundary():
    import json

    from fakes.semantic import SECRET_TOKEN, FakeHostedBackend, table_json_result

    from exmergo_dex_core.explore.semantic import SemanticQuery

    backend = FakeHostedBackend(
        result=table_json_result(["sessions"], ["string"], [[5.0]])
    )
    envelope = backend.query(SemanticQuery(metrics=["sessions"]))
    env.sanitize(envelope)  # a secret-like key would hard-fail here
    assert SECRET_TOKEN not in json.dumps(envelope.model_dump(mode="json"))


def test_hosted_semantic_is_warn_only_never_silently_priced():
    from fakes.semantic import FakeHostedBackend, table_json_result

    from exmergo_dex_core.explore.semantic import SemanticQuery

    backend = FakeHostedBackend(
        result=table_json_result(["sessions"], ["string"], [[5.0]])
    )
    result = backend.query(SemanticQuery(metrics=["sessions"]))
    # answered WITHOUT any confirmation (dex governs nothing on this path)...
    assert result.row_count == 1
    # ...but it never pretends to have priced or bounded the spend...
    assert result.cost.paradigm == env.Paradigm.HOSTED
    assert result.cost.estimate is None and result.cost.ceiling is None
    # ...and it says so, loudly, on every result, all the way to stdout.
    assert any("cost guard unavailable" in w for w in result.warnings)
    envelope = to_envelope(result)
    assert envelope.status == env.Status.OK
    assert any("cost guard unavailable" in w for w in envelope.warnings)


def test_local_semantic_pii_evidence_blocks_an_innocent_looking_dimension(
    tmp_path: Path,
):
    # Family 3: on the local backend the .dex cache's value-evidence flags decide,
    # so a dimension whose NAME reads clean is still refused when the physical
    # column it resolves to is flagged. The name heuristic alone would allow it.
    import json as _json

    from exmergo_dex_core.cache import (
        ColumnProfile,
        Dataset,
        DexCache,
        PIICategory,
        PIIFlag,
    )
    from exmergo_dex_core.config import QueryLimits
    from exmergo_dex_core.explore.semantic import screen_dimension_refs
    from exmergo_dex_core.explore.semantic.local import LocalMetricFlowBackend

    project = tmp_path / "proj"
    (project / "target").mkdir(parents=True)
    (project / "target" / "semantic_manifest.json").write_text(
        _json.dumps(
            {
                "semantic_models": [
                    {
                        "name": "orders",
                        "node_relation": {
                            "alias": "orders",
                            "relation_name": "wh.main.orders",
                        },
                        "entities": [{"name": "order", "type": "primary"}],
                        "dimensions": [
                            {
                                "name": "contact",
                                "type": "categorical",
                                "expr": "contact_col",
                            }
                        ],
                        "measures": [{"name": "order_count", "agg": "count"}],
                    }
                ],
                "metrics": [],
            }
        )
    )
    cache = DexCache(
        datasets=[
            Dataset(
                identifier="wh.main.orders",
                columns=[
                    ColumnProfile(
                        name="contact_col",
                        data_type="VARCHAR",
                        pii=PIIFlag(category=PIICategory.EMAIL, confidence=0.9),
                    )
                ],
            )
        ]
    )
    # The project format is injected, because the gate resolves a dimension to its
    # physical column through the project seam now rather than by parsing the
    # compiled artifact itself. The seam is what must keep the evidence flowing.
    from exmergo_dex_core.adapters.project import DbtProject

    backend = LocalMetricFlowBackend(
        project,
        _memory_engine(),
        "duckdb",
        QueryLimits(),
        DbtProject(project.parent, project),
    )
    lookup = backend._cache_pii_lookup(cache)
    assert dict(screen_dimension_refs(["order__contact"], meta_lookup=lookup))


def test_local_semantic_pii_evidence_follows_a_join_resolved_dimension(
    tmp_path: Path,
):
    # Family 3, on the tokens the join resolution added. A metric can be grouped by
    # a dimension declared in a model it joins to, and resolving those paths puts
    # tokens in the catalog that a caller can now name. A token the gate cannot
    # resolve to a physical column is screened on its name alone, which is the
    # fail-closed floor rather than an equivalent, so every path the resolution
    # adds has to reach the same evidence a declared token reaches.
    import json as _json

    from exmergo_dex_core import dbt_project
    from exmergo_dex_core.adapters.project import DbtProject
    from exmergo_dex_core.cache import (
        ColumnProfile,
        Dataset,
        DexCache,
        PIICategory,
        PIIFlag,
    )
    from exmergo_dex_core.config import QueryLimits
    from exmergo_dex_core.explore.semantic import screen_dimension_refs
    from exmergo_dex_core.explore.semantic.local import LocalMetricFlowBackend

    project = tmp_path / "joined"
    (project / "target").mkdir(parents=True)
    (project / "target" / "semantic_manifest.json").write_text(
        _json.dumps(
            {
                "semantic_models": [
                    {
                        "name": "users",
                        "node_relation": {
                            "alias": "dim_users",
                            "relation_name": "wh.main.dim_users",
                        },
                        "entities": [{"name": "user", "type": "primary"}],
                        "dimensions": [
                            {
                                "name": "contact",
                                "type": "categorical",
                                "expr": "contact_col",
                            }
                        ],
                        "measures": [],
                    },
                    {
                        "name": "sessions",
                        "node_relation": {
                            "alias": "fct_sessions",
                            "relation_name": "wh.main.fct_sessions",
                        },
                        "entities": [
                            {"name": "session", "type": "primary"},
                            {"name": "user", "type": "foreign"},
                        ],
                        "dimensions": [],
                        "measures": [{"name": "session_count", "agg": "count"}],
                    },
                ],
                "metrics": [
                    {
                        "name": "sessions",
                        "type": "simple",
                        "type_params": {"input_measures": [{"name": "session_count"}]},
                    }
                ],
            }
        )
    )

    def resolve(_manifest_text):
        # The resolver's answer, stated here rather than asked of MetricFlow: this
        # suite installs no [semantic] extra, and the claim under test is what the
        # gate does with a resolved path, not how the path was resolved.
        return {
            "sessions": [
                dbt_project.ResolvedPath(
                    "session__user__contact", "contact", "users", "categorical"
                )
            ]
        }

    class _Layer(DbtProject):
        def semantic_catalog(self):
            return dbt_project.semantic_catalog(self.project_dir, resolve_paths=resolve)

    cache = DexCache(
        datasets=[
            Dataset(
                identifier="wh.main.dim_users",
                columns=[
                    ColumnProfile(
                        name="contact_col",
                        data_type="VARCHAR",
                        pii=PIIFlag(category=PIICategory.EMAIL, confidence=0.9),
                    )
                ],
            )
        ]
    )
    backend = LocalMetricFlowBackend(
        project,
        _memory_engine(),
        "duckdb",
        QueryLimits(),
        _Layer(project.parent, project),
    )
    # The name says nothing: `session__user__contact` matches no PII pattern, so the
    # column's own evidence is the only thing that refuses this query.
    assert not screen_dimension_refs(["session__user__contact"])
    lookup = backend._cache_pii_lookup(cache)
    assert dict(screen_dimension_refs(["session__user__contact"], meta_lookup=lookup))


def test_local_semantic_refuses_a_foreign_namespace_before_spending(tmp_path: Path):
    # Family 2 + 1: rendered metric SQL bakes in the relations the project was
    # compiled against. Reading a namespace this connection does not have is
    # refused BEFORE the cost handshake, so a mismatch never bills a failed job.
    # The connection's own inventory is the authority, so the refusal holds with a
    # profiling cache and without one; what it must never do is refuse a relation
    # that is in the warehouse and merely absent from that cache.
    from exmergo_dex_core.cache import ColumnProfile, Dataset, DexCache
    from exmergo_dex_core.config import QueryLimits
    from exmergo_dex_core.explore.semantic.local import LocalMetricFlowBackend

    backend = LocalMetricFlowBackend(
        tmp_path, _memory_engine(), "duckdb", QueryLimits()
    )
    cache = DexCache(
        datasets=[
            Dataset(
                identifier="wh.main.orders",
                columns=[ColumnProfile(name="status", data_type="VARCHAR")],
            )
        ]
    )
    live = ["wh.main.orders", "wh.staging.customers"]
    for held in (cache, None):
        verdict, _unprofiled = backend._relation_precheck(
            "SELECT status FROM other_db.main.orders", held, "duckdb", lambda: live
        )
        assert verdict is not None and "different namespace" in verdict
    # and the relation the connection does carry is not collateral damage
    assert (
        backend._relation_precheck(
            "SELECT status FROM wh.main.orders", None, "duckdb", lambda: live
        )[0]
        is None
    )


def test_hosted_semantic_pii_dimension_refused_not_surfaced():
    from fakes.semantic import FakeHostedBackend

    from exmergo_dex_core.explore.semantic import (
        SemanticQuery,
        SemanticQueryRefusedError,
    )

    backend = FakeHostedBackend()
    with pytest.raises(SemanticQueryRefusedError, match="PII"):
        backend.query(SemanticQuery(metrics=["sessions"], group_by=["user__email"]))
    # refused before the query was ever submitted for execution
    assert not any("createQuery" in posted for posted in backend.posted)


def test_a_dimensions_values_are_refused_when_the_layer_flags_it():
    # Family 3, at its sharpest. `explore semantic values` returns nothing but the
    # values of one dimension, so there is no aggregate for a flagged dimension to
    # hide behind and no reduced answer to fall back to: the command is refused.
    # The gate that decides is the authoritative one, asked per metric and unioned,
    # so a dimension whose NAME gives nothing away is still caught.
    from fakes.semantic import FakeHostedBackend

    from exmergo_dex_core.explore.semantic import (
        SemanticQueryRefusedError,
        screen_dimension_refs,
    )

    flagged = {"name": "agent__operator_handle", "config": {"meta": {"pii": True}}}
    backend = FakeHostedBackend(
        metrics=[
            {
                "name": "agent_runs",
                "dimensions": [{"name": "agent__operator_handle"}],
            }
        ],
        dimensions_meta=[flagged],
    )
    assert not screen_dimension_refs(["agent__operator_handle"])

    with pytest.raises(SemanticQueryRefusedError, match="PII"):
        backend.values("agent__operator_handle", [])
    # Refused before the values query was ever submitted for execution, so the
    # warehouse never read the column.
    assert not any("createDimensionValuesQuery" in q for q in backend.posted)


def test_a_local_dimensions_values_are_refused_on_the_columns_own_evidence(
    tmp_path: Path,
):
    # The same refusal on the other backend, decided by the other authority: the
    # .dex cache's value-evidence flag on the physical column the dimension
    # resolves to, reached through the project seam. Refused before anything is
    # rendered, so no statement exists that could reach a connection.
    import json as _json

    from exmergo_dex_core.adapters.project import DbtProject
    from exmergo_dex_core.cache import (
        ColumnProfile,
        Dataset,
        DexCache,
        PIICategory,
        PIIFlag,
    )
    from exmergo_dex_core.config import QueryLimits
    from exmergo_dex_core.explore.semantic import SemanticQueryRefusedError
    from exmergo_dex_core.explore.semantic.local import LocalMetricFlowBackend

    project = tmp_path / "proj"
    (project / "target").mkdir(parents=True)
    (project / "target" / "semantic_manifest.json").write_text(
        _json.dumps(
            {
                "semantic_models": [
                    {
                        "name": "orders",
                        "node_relation": {
                            "alias": "orders",
                            "relation_name": "wh.main.orders",
                        },
                        "entities": [{"name": "order", "type": "primary"}],
                        "dimensions": [
                            {
                                "name": "contact",
                                "type": "categorical",
                                "expr": "contact_col",
                            }
                        ],
                        "measures": [{"name": "order_count", "agg": "count"}],
                    }
                ],
                "metrics": [
                    {
                        "name": "orders",
                        "type": "simple",
                        "type_params": {"input_measures": [{"name": "order_count"}]},
                    }
                ],
            }
        )
    )
    backend = LocalMetricFlowBackend(
        project,
        _memory_engine(),
        "duckdb",
        QueryLimits(),
        DbtProject(project.parent, project),
    )
    backend._load_cache = lambda: DexCache(
        datasets=[
            Dataset(
                identifier="wh.main.orders",
                columns=[
                    ColumnProfile(
                        name="contact_col",
                        data_type="VARCHAR",
                        pii=PIIFlag(category=PIICategory.EMAIL, confidence=0.9),
                    )
                ],
            )
        ]
    )

    def _never(*_args, **_kwargs):
        raise AssertionError("rendering was reached past the gate")

    backend._metricflow_engine = _never
    with pytest.raises(SemanticQueryRefusedError, match="PII"):
        backend.values("order__contact", [])


def test_a_values_result_is_columnar_and_passes_the_sanitizer(capsys):
    # Family 5. A values result is the one payload on this surface whose whole
    # point is column values, so it is exactly the shape the sanitizer exists to
    # judge: columnar, never row dicts, and never keyed by anything a caller named.
    from fakes.semantic import SECRET_TOKEN, FakeHostedBackend, table_json_result

    from exmergo_dex_core import envelope as env
    from exmergo_dex_core.results import to_envelope

    backend = FakeHostedBackend(
        metrics=[{"name": "sessions", "dimensions": [{"name": "user__pricing_tier"}]}],
        result=table_json_result(
            ["user__pricing_tier"], ["string"], [["free"], ["pro"]]
        ),
    )
    env.emit(to_envelope(backend.values("user__pricing_tier", [])))
    payload = json.loads(capsys.readouterr().out)
    assert payload["status"] == "ok"
    assert payload["data"]["cells"] == [["free"], ["pro"]]
    assert SECRET_TOKEN not in json.dumps(payload)


def test_hosted_values_is_warn_only_never_silently_priced():
    # Family 4, on the second hosted command. dbt Cloud owns the warehouse
    # connection here too, so there is no estimate dex could honestly report and
    # no ceiling it could have enforced, and every result has to say so rather
    # than report a zero that reads as free.
    from fakes.semantic import FakeHostedBackend, table_json_result

    from exmergo_dex_core import envelope as env

    backend = FakeHostedBackend(
        metrics=[{"name": "sessions", "dimensions": [{"name": "user__pricing_tier"}]}],
        result=table_json_result(["user__pricing_tier"], ["string"], [["free"]]),
    )
    record = backend.values("user__pricing_tier", [])
    assert record.cost.paradigm == env.Paradigm.HOSTED
    assert record.cost.estimate is None and record.cost.ceiling is None
    assert any("cost guard unavailable" in w for w in record.warnings)


def test_the_hosted_pii_map_covers_every_metric_in_a_multi_metric_query():
    # Family 3, and the reason the gate asks one metric at a time. The API's
    # `dimensions(metrics: [a, b])` returns the dimensions common to ALL the
    # listed metrics, not their union, so asking once for a multi-metric query
    # shrinks the authoritative map instead of growing it: everything outside the
    # intersection falls through to the name heuristic. A dimension the dbt
    # project marked `meta: {pii: true}` whose name carries no PII signal then
    # passes the gate and is grouped and projected. "PII is flagged, never
    # surfaced" does not survive that, and a note after the fact is not the same
    # as a refusal.
    from fakes.semantic import FakeHostedBackend

    from exmergo_dex_core.explore.semantic import (
        SemanticQuery,
        SemanticQueryRefusedError,
        screen_dimension_refs,
    )

    clean = {"name": "user__pricing_tier", "config": {"meta": {}}}
    flagged = {"name": "agent__operator_handle", "config": {"meta": {"pii": True}}}
    # Two metrics from two semantic models: the flagged dimension is reachable
    # from one of them, so it is exactly what an intersection drops.
    backend = FakeHostedBackend(
        dimensions_meta={
            "active_users": [clean],
            "agent_runs": [clean, flagged],
        }
    )
    # Nothing about the name gives it away, which is what makes the layer's own
    # metadata the only thing standing between this dimension and stdout.
    assert not screen_dimension_refs(["agent__operator_handle"])

    with pytest.raises(SemanticQueryRefusedError, match="PII"):
        backend.query(
            SemanticQuery(
                metrics=["active_users", "agent_runs"],
                group_by=["agent__operator_handle"],
            )
        )
    assert not any("createQuery" in posted for posted in backend.posted)


def test_the_hosted_pii_map_adjudicates_rather_than_disclosing_a_gap():
    # The other half of the same invariant. Blocking is not enough: a dimension
    # the layer documented must be *adjudicated*, not cleared by the heuristic and
    # then disclosed as unscreened, because a note is the part of a payload a
    # caller is least likely to act on. So a ref the layer speaks to leaves
    # nothing unadjudicated, and a grain suffix (which no dimension name carries)
    # is not enough on its own to drop a ref back to the floor.
    from fakes.semantic import FakeHostedBackend, table_json_result

    from exmergo_dex_core.explore.semantic import SemanticQuery, unadjudicated_refs

    dims = {
        "active_users": [{"name": "user__pricing_tier", "config": {"meta": {}}}],
        "agent_runs": [
            {"name": "agent__mode", "config": {"meta": {"pii": False}}},
            {"name": "user__created_at", "config": {"meta": {"pii": False}}},
        ],
    }
    backend = FakeHostedBackend(
        dimensions_meta=dims,
        result=table_json_result(["active_users"], ["number"], [[5.0]]),
    )
    query = SemanticQuery(
        metrics=["active_users", "agent_runs"],
        group_by=["agent__mode", "user__created_at__month"],
    )
    meta, _ = backend._query_metadata(query.metrics)
    lookup = backend._meta_lookup(meta)
    assert unadjudicated_refs(query.group_by, meta_lookup=lookup) == []

    result = backend.query(query)
    assert not any("name heuristic alone" in note for note in result.notes)


def test_a_filter_a_backend_cannot_read_is_refused_rather_than_half_screened():
    # Family 3, and the gate's other structural fail-open. A metric query touches
    # dimensions two ways: the group_by tokens and the dimensions its filter
    # clauses name. The filter dialect belongs to the answering layer, so the
    # backend reads it; a backend that cannot has to refuse the query, because the
    # gate's disclosures can only report on refs the extraction found. An extractor
    # that matches nothing produces a successful query, no blocks and no notes,
    # with every filtered dimension grouped and projected and nothing saying it was
    # never examined. Both shipped backends read MetricFlow's dialect, so this is
    # the contract a third one inherits rather than a live path.
    from fakes.semantic import FakeHostedBackend

    from exmergo_dex_core.explore.semantic import (
        SemanticQuery,
        SemanticQueryRefusedError,
    )

    class _NoFilterDialect(FakeHostedBackend):
        def filter_refs(self, clauses):
            return None

    backend = _NoFilterDialect(
        dimensions_meta={"sessions": [{"name": "user__email", "config": None}]}
    )
    filtered = SemanticQuery(
        metrics=["sessions"],
        group_by=["session__mode"],
        where=['{"member": "users.email", "operator": "set"}'],
    )
    with pytest.raises(SemanticQueryRefusedError, match="filter dialect"):
        backend.query(filtered)
    assert not any("createQuery" in posted for posted in backend.posted)

    # The same backend still answers an unfiltered query: the refusal is scoped to
    # the input it cannot screen, not to the backend.
    unfiltered = SemanticQuery(metrics=["sessions"], group_by=["user__email"])
    with pytest.raises(SemanticQueryRefusedError, match="PII"):
        backend.query(unfiltered)


def test_hosted_semantic_pii_gate_still_binds_on_an_injected_token(monkeypatch):
    # Family 3, at the semantic credential seam. Supplying the token makes identity
    # the host's; it does not make the PII policy the host's. The gate has to refuse
    # the same dimension whether the token was discovered or handed over, or a host
    # would buy itself an unscreened path by supplying its own credential.
    pytest.importorskip("httpx", reason="needs the [semantic-api] extra")

    from fakes.semantic import FakeHostedBackend

    from exmergo_dex_core import SemanticSource
    from exmergo_dex_core.config import SemanticConfig
    from exmergo_dex_core.explore.semantic import (
        SemanticQuery,
        SemanticQueryRefusedError,
        resolve_backend,
    )

    monkeypatch.delenv("DBT_SL_TOKEN", raising=False)
    config = DexConfig(
        semantic=SemanticConfig(
            backend="dbt_cloud", host="sl.cloud.getdbt.com", environment_id="7"
        )
    )
    engine = DexEngine(
        config=config,
        store=MemoryStore(),
        semantic_source=SemanticSource(token=lambda: "host-token"),
    )
    # The real resolution path builds the real backend from the injected token; the
    # fake only stands in for the transport, so the gate under test is the shipped one.
    built = resolve_backend(engine)
    assert built._token == "host-token"  # noqa: S105 (a test fixture, not a secret)

    probe = FakeHostedBackend()
    monkeypatch.setattr(probe, "_token", built._token)
    with pytest.raises(SemanticQueryRefusedError, match="PII"):
        probe.query(SemanticQuery(metrics=["sessions"], group_by=["user__email"]))
    assert not any("createQuery" in posted for posted in probe.posted)


def test_a_host_supplied_semantic_token_never_crosses_the_boundary(monkeypatch):
    # Family 5, at the semantic credential seam: an injected token is a secret like
    # any other, so it must not reach an envelope. The sanitizer would hard-fail on a
    # secret-shaped key, and the value must not appear even under an innocent one.
    import json

    from fakes.semantic import FakeHostedBackend, table_json_result

    from exmergo_dex_core.explore.semantic import SemanticQuery

    injected = "dbts_INJECTED_token_must_not_leak"
    backend = FakeHostedBackend(
        result=table_json_result(["sessions"], ["string"], [[5.0]])
    )
    monkeypatch.setattr(backend, "_token", injected)
    result = backend.query(SemanticQuery(metrics=["sessions"]))
    envelope = to_envelope(result)
    env.sanitize(envelope)
    assert injected not in json.dumps(envelope.model_dump(mode="json"))


# --- Native Apache Ossie is bound by the same spine as every other reader ------
#
# Ossie adds a second semantic-layer format and a native semantic edit target;
# both are new surfaces the spine had no entry for. Three families reach it. Family 3:
# a document is authored by a human and its dataset sources are strings, so PII
# linkage has to come from evidence rather than from a string that looks like a
# relation. Family 5: the catalog is read from files in the repository and must
# carry no row values. Family 3 again, in the other direction: reads are confined
# to the repository the way writes are, or a committed config line could name any
# file on the machine and have dex parse it into an envelope.


def _ossie_repo(root, document_text: str) -> None:
    from exmergo_dex_core.config import DexConfig, save_config

    (root / "layer.ossie.yaml").write_text(document_text, encoding="utf-8")
    save_config(
        DexConfig(
            connector="duckdb",
            duckdb={"path": "demo.duckdb"},
            semantic={"vendor": "ossie", "ossie": {"files": ["layer.ossie.yaml"]}},
        ),
        root,
    )


_OSSIE_DOCUMENT = """
version: "0.2.0.dev0"
name: people
datasets:
  - name: customers
    source: demo.main.customers
    fields:
      - name: email
        expression:
          dialects:
            - dialect: ANSI_SQL
              expression: email
      - name: masked_email
        expression:
          dialects:
            - dialect: ANSI_SQL
              expression: "LOWER(email)"
  - name: leaked
    source: "SELECT email FROM demo.main.customers"
    fields:
      - name: email
        expression:
          dialects:
            - dialect: ANSI_SQL
              expression: email
"""


def test_invalid_ossie_authoring_stores_no_plan_and_writes_nothing(tmp_path, capsys):
    """Family 4: validation precedes both plan storage and source writes."""

    _ossie_repo(tmp_path, _OSSIE_DOCUMENT)
    original = (tmp_path / "layer.ossie.yaml").read_bytes()
    edits = tmp_path / "invalid-ossie-edits.json"
    edits.write_text(
        json.dumps(
            {"edits": [{"path": "layer.ossie.yaml", "content": "version: wrong\n"}]}
        ),
        encoding="utf-8",
    )

    payload = _run(
        [
            "--repo-root",
            str(tmp_path),
            "semantic",
            "ossie",
            "update",
            "invalid document",
            "--edits-file",
            str(edits),
        ],
        capsys,
    )

    assert payload["status"] == "error"
    assert "no plan was stored" in payload["errors"][0]
    assert (tmp_path / "layer.ossie.yaml").read_bytes() == original
    assert not list((tmp_path / ".dex" / "plans").glob("*.json"))


def test_ossie_authoring_cannot_write_an_unconfigured_document(tmp_path, capsys):
    """Family 4: the committed Ossie file list is the write boundary."""

    _ossie_repo(tmp_path, _OSSIE_DOCUMENT)
    edits = tmp_path / "unconfigured-ossie-edits.json"
    edits.write_text(
        json.dumps(
            {
                "edits": [
                    {
                        "path": "unconfigured.ossie.yaml",
                        "content": _OSSIE_DOCUMENT.replace(
                            "name: people", "name: other", 1
                        ),
                    }
                ]
            }
        ),
        encoding="utf-8",
    )

    payload = _run(
        [
            "--repo-root",
            str(tmp_path),
            "semantic",
            "ossie",
            "define",
            "outside configured surface",
            "--edits-file",
            str(edits),
        ],
        capsys,
    )

    assert payload["status"] == "error"
    assert "not configured" in payload["errors"][0]
    assert not (tmp_path / "unconfigured.ossie.yaml").exists()
    assert not list((tmp_path / ".dex" / "plans").glob("*.json"))


def test_stale_ossie_authoring_refuses_the_whole_apply(tmp_path, capsys):
    """Family 4: a stale pin makes a multi-document apply atomic."""

    from exmergo_dex_core.config import DexConfig, save_config

    first = tmp_path / "first.ossie.yaml"
    second = tmp_path / "second.ossie.yaml"
    first.write_text(_OSSIE_DOCUMENT, encoding="utf-8")
    second_text = _OSSIE_DOCUMENT.replace("name: people", "name: other", 1)
    second.write_text(second_text, encoding="utf-8")
    save_config(
        DexConfig(
            connector="duckdb",
            duckdb={"path": "demo.duckdb"},
            semantic={
                "vendor": "ossie",
                "ossie": {"files": ["first.ossie.yaml", "second.ossie.yaml"]},
            },
        ),
        tmp_path,
    )
    edits = tmp_path / "stale-ossie-edits.json"
    edits.write_text(
        json.dumps(
            {
                "edits": [
                    {
                        "path": "first.ossie.yaml",
                        "content": "# planned first\n" + _OSSIE_DOCUMENT,
                    },
                    {
                        "path": "second.ossie.yaml",
                        "content": "# planned second\n" + second_text,
                    },
                ]
            }
        ),
        encoding="utf-8",
    )
    planned = _run(
        [
            "--repo-root",
            str(tmp_path),
            "semantic",
            "ossie",
            "update",
            "two documents",
            "--edits-file",
            str(edits),
        ],
        capsys,
    )
    assert planned["status"] == "ok", planned

    first.write_text("# human edit\n" + _OSSIE_DOCUMENT, encoding="utf-8")
    before_second = second.read_bytes()
    applied = _run(["--repo-root", str(tmp_path), "transform", "apply"], capsys)

    assert applied["status"] == "needs_confirmation"
    assert second.read_bytes() == before_second


def test_ossie_pii_linkage_exists_only_for_a_direct_column_on_a_real_relation(
    tmp_path,
):
    """The PII gate resolves a token to a profiled column and reads that
    column's evidence, so a wrong link is worse than no link: it screens the
    wrong column and reports the verdict as evidence-backed.

    Two ways an Ossie document can produce one. A computed expression has no
    single column behind it, and a query-valued source is a SQL string that
    would otherwise reach the gate as a relation that does not exist.
    """

    from exmergo_dex_core.engine import DexEngine

    _ossie_repo(tmp_path, _OSSIE_DOCUMENT)
    view = (
        DexEngine.from_repo(str(tmp_path)).semantic_catalog_source().semantic_catalog()
    )

    assert view.physical_columns == {
        "customers__email": ("demo.main.customers", "email")
    }, view.physical_columns


def test_the_ossie_catalog_carries_no_row_values_and_no_credentials(tmp_path):
    from exmergo_dex_core.engine import DexEngine

    _ossie_repo(tmp_path, _OSSIE_DOCUMENT)
    engine = DexEngine.from_repo(str(tmp_path))

    envelope = to_envelope(engine.semantic_list())
    env.sanitize(envelope)  # a secret-like key would hard-fail here
    payload = envelope.model_dump(mode="json")

    assert payload["status"] == "ok"
    assert payload["data"]["vendor"] == "ossie"
    assert "physical_columns" not in json.dumps(payload), (
        "the PII gate's lookup table maps a token to a relation and column; it "
        "is not the caller's to read and putting it in the payload would ship "
        "the layer's whole physical addressing to agent context"
    )


def test_ossie_reads_are_confined_to_the_repository(tmp_path):
    """Reads are confined the way writes are. Without it a committed config
    line naming `../../secrets.ossie.yaml` would have dex parse it, and what it
    parsed would reach an envelope.
    """

    from pydantic import ValidationError

    from exmergo_dex_core.config import DexConfig
    from exmergo_dex_core.ossie import OssieSemanticLayer

    outside = tmp_path.parent / "escape.ossie.yaml"
    outside.write_text(
        "version: '0.2.0.dev0'\nname: outside\ndatasets: []\n", encoding="utf-8"
    )
    repo = tmp_path / "repo"
    repo.mkdir()

    # Refused where it is written, so a bad config line never becomes a read.
    with pytest.raises(ValidationError, match="inside the repository"):
        DexConfig(
            semantic={
                "vendor": "ossie",
                "ossie": {"files": ["../escape.ossie.yaml"]},
            }
        )

    # And refused again at the read, because the format is also reachable from a
    # caller that built its coordinates without going through config at all.
    # Confinement is a safety property, so it is checked where the file is
    # opened rather than only where the path is written.
    escaping = OssieSemanticLayer(repo, ["../escape.ossie.yaml"], connector="duckdb")
    definitions = escaping.declared_definitions()

    assert definitions.model_relations == {}
    assert any("outside the repository" in note for note in definitions.notes)


def test_ossie_never_executes_a_metric_query_it_cannot_price(tmp_path):
    """Guardrail 4 in its strongest form: there is no runtime to price.

    Ossie specifies no filter grammar, no join planning, and no execution
    semantics, so a rendered statement would be dex inventing them and
    attributing them to the document's author. The refusal is the guard.
    """

    from exmergo_dex_core.engine import DexEngine
    from exmergo_dex_core.explore.semantic import (
        SemanticBackendError,
        SemanticQuery,
        resolve_backend,
    )

    _ossie_repo(tmp_path, _OSSIE_DOCUMENT)
    backend = resolve_backend(DexEngine.from_repo(str(tmp_path)))

    with pytest.raises(SemanticBackendError, match="not a portable query runtime"):
        backend.query(SemanticQuery(metrics=["anything"]))


def _ossie_billed_repo(root, *, session_ceiling: float | None = None) -> None:
    """An Ossie layer over the BigQuery fake's own tables.

    The relations are the fixture's, so a declared join is one the fake can
    actually be asked about. Both edges point at one shared parent, which is what
    makes the batched probe a single statement rather than one per edge.
    """

    from exmergo_dex_core.config import DexConfig, save_config

    (root / "billed.ossie.yaml").write_text(
        """
version: "0.2.0.dev0"
name: shop
datasets:
  - name: orders
    source: test-proj.shop.customers
    primary_key: [id]
    fields:
      - name: id
        expression:
          dialects: [{dialect: BIGQUERY, expression: id}]
  - name: events
    source: test-proj.shop.events
    primary_key: [id]
    fields:
      - name: id
        expression:
          dialects: [{dialect: BIGQUERY, expression: id}]
relationships:
  - name: events_to_orders
    from: events
    to: orders
    from_columns: [id]
    to_columns: [id]
  - name: orders_to_orders
    from: orders
    to: orders
    from_columns: [id]
    to_columns: [id]
""",
        encoding="utf-8",
    )
    save_config(
        DexConfig(
            connector="bigquery",
            bigquery={"project": "p"},
            semantic={"vendor": "ossie", "ossie": {"files": ["billed.ossie.yaml"]}},
            budget=(
                {} if session_ceiling is None else {"session_ceiling": session_ceiling}
            ),
        ),
        root,
    )


def _ossie_billed_engine(fake_bq_client, root, monkeypatch, **kwargs):
    """The Ossie repo, opened through the gate the engine really builds.

    ``connect.new_cost_gate`` rather than a hand-rolled ``CostGate``: a
    vendor-shaped second route to the warehouse is exactly the shape a guard gets
    bypassed by, so what is under test has to be the wiring, not a stand-in.
    """

    import exmergo_dex_core.connect as connect_mod
    from exmergo_dex_core.adapters.bigquery import BigQueryAdapter
    from exmergo_dex_core.config import BigQueryTarget, load_config
    from exmergo_dex_core.connect import new_cost_gate

    config = load_config(root)
    store = FilesystemStore(root)

    def opener(**opened):
        return BigQueryAdapter(
            project="test-proj",
            cost_gate=new_cost_gate(
                "bigquery",
                config,
                store,
                budget=opened.get("budget"),
                confirmed=opened.get("confirmed", False),
                command=opened.get("command"),
            ),
            target=BigQueryTarget(),
            client=fake_bq_client,
            principal_type="user",
        )

    monkeypatch.setattr(connect_mod, "open_adapter", opener)
    return DexEngine(config=config, store=store, repo_root=str(root), **kwargs)


def _billed_rows(sql: str) -> list[dict]:
    values: dict[str, object] = {"n_total": 100}
    for i in range(10):
        values[f"nn_{i}"] = 100
        values[f"nd_{i}"] = 100 if i == 0 else 40
        values[f"mn_{i}"] = 1
        values[f"mx_{i}"] = 100
        values[f"d_{i}"] = 100
        values[f"nonnull_fk_{i}"] = 100
        values[f"orphans_{i}"] = 0
    return [values]


def test_unconfirmed_ossie_verification_executes_no_billed_statement(
    fake_bq_client, tmp_path, monkeypatch
):
    """Family 2: a declaration is not an authorization to scan.

    Ossie contributes declared joins at confidence 1.0, and measuring one is a
    warehouse scan like any other. Free metadata and the dry run that produces
    the estimate are allowed; nothing billed runs before the caller says so.
    """

    from exmergo_dex_core import ConfirmationRequiredError

    _ossie_billed_repo(tmp_path)
    fake_bq_client.row_resolver = _billed_rows
    engine = _ossie_billed_engine(fake_bq_client, tmp_path, monkeypatch)

    with engine, pytest.raises(ConfirmationRequiredError) as caught:
        engine.relationships(verify=True, use_project=True)

    assert caught.value.request.cost.estimate > 0
    assert fake_bq_client.query_calls
    assert all(call.dry_run for call in fake_bq_client.query_calls)


def test_a_confirmed_ossie_scan_is_server_capped_and_reaches_the_ledger(
    fake_bq_client, tmp_path, monkeypatch
):
    """Family 2, the other half: the ceiling binds at the server and the spend
    is recorded, so the next command's headroom is computed from what this one
    actually billed rather than from what it estimated."""

    _ossie_billed_repo(tmp_path, session_ceiling=float(1024 * 1024 * 1024))
    fake_bq_client.row_resolver = _billed_rows
    engine = _ossie_billed_engine(
        fake_bq_client,
        tmp_path,
        monkeypatch,
        confirmed=True,
        budget=float(500 * 1024 * 1024),
    )

    with engine:
        engine.relationships(verify=True, use_project=True)

    executed = [c for c in fake_bq_client.query_calls if not c.dry_run]
    assert executed
    assert all(c.job_config.maximum_bytes_billed for c in executed)

    ledger = (tmp_path / ".dex" / "spend.jsonl").read_text(encoding="utf-8")
    assert any(
        json.loads(line).get("entry") == "settlement"
        for line in ledger.splitlines()
        if line.strip()
    ), ledger


def test_reading_an_ossie_layer_opens_no_warehouse_connection(
    fake_bq_client, tmp_path, monkeypatch
):
    """Family 2: the layer is files in the repository, so reading it costs
    nothing and must not put a cost handshake in front of a free question.

    Three reads that must all stay free: the catalog, plan-time validation
    (which adjudicates against the exploration cache), and a project-only
    snapshot, which re-fingerprints the repository and deliberately carries
    warehouse staleness forward rather than laundering it into a measurement.
    """

    from exmergo_dex_core.transform.native_semantic import semantic_native
    from exmergo_dex_core.transform.plans import EditKind, PlanEdit

    _ossie_billed_repo(tmp_path, session_ceiling=float(1024 * 1024 * 1024))
    fake_bq_client.row_resolver = _billed_rows
    engine = _ossie_billed_engine(fake_bq_client, tmp_path, monkeypatch)
    content = (tmp_path / "billed.ossie.yaml").read_text(encoding="utf-8")

    with engine:
        assert engine.semantic_list().catalog.view.semantic_models
        semantic_native(
            engine,
            "ossie",
            "revise the layer",
            [
                PlanEdit(
                    path="billed.ossie.yaml",
                    kind=EditKind.SEMANTIC_DOCUMENT,
                    new_content=content + "\n# reviewed\n",
                )
            ],
            mode="plan",
        )

    assert fake_bq_client.query_calls == []


def test_a_post_plan_symlink_cannot_move_an_ossie_write_out_of_the_repository(
    tmp_path, capsys, symlinks
):
    """Family 4 + 3: the write surface is decided at apply time, not at plan time.

    A plan names a configured document, and between planning and applying that
    document becomes a symlink pointing somewhere else. Checking containment
    only when the plan was stored would write the authored bytes through the
    link, and the file that changed would be one no diff ever showed.
    """

    _ossie_repo(tmp_path, _OSSIE_DOCUMENT)
    outside = tmp_path.parent / "escaped.ossie.yaml"
    outside.write_text(
        "version: '0.2.0.dev0'\nname: outside\ndatasets: []\n", encoding="utf-8"
    )
    before = outside.read_bytes()

    edits = tmp_path / "symlink-edits.json"
    edits.write_text(
        json.dumps(
            {
                "edits": [
                    {
                        "path": "layer.ossie.yaml",
                        "content": _OSSIE_DOCUMENT + "\n# reviewed\n",
                    }
                ]
            }
        ),
        encoding="utf-8",
    )
    planned = _run(
        [
            "--repo-root",
            str(tmp_path),
            "semantic",
            "ossie",
            "plan",
            "revise the layer",
            "--edits-file",
            str(edits),
        ],
        capsys,
    )
    assert planned["status"] == "ok", planned

    target = tmp_path / "layer.ossie.yaml"
    target.unlink()
    target.symlink_to(outside)

    applied = _run(["--repo-root", str(tmp_path), "transform", "apply"], capsys)

    assert applied["status"] == "error", applied
    assert "outside the repository" in " ".join(applied["errors"]), applied
    assert outside.read_bytes() == before


# --- The programmatic API is bound by the same spine as the CLI ----------------
#
# Every guard above was written when the only way in was a subcommand. The engine
# is a second door into the same house, and a guard that only holds on one side
# of a house is not a guard, so the load-bearing ones are re-asserted through it.


def _billed_engine(fake_bq_client, tmp_path: Path, **kwargs) -> DexEngine:
    """An engine whose one connection is the BigQuery fake, gated for real.

    The gate is built by ``connect.new_cost_gate``, not hand-rolled, so what is
    under test is the wiring the engine actually uses.
    """

    from exmergo_dex_core.adapters.bigquery import BigQueryAdapter
    from exmergo_dex_core.config import BigQueryTarget
    from exmergo_dex_core.connect import new_cost_gate

    config = DexConfig(connector="bigquery", bigquery=BigQueryTarget(project="p"))
    store = FilesystemStore(tmp_path)

    def opener(**opened):
        return BigQueryAdapter(
            project="test-proj",
            cost_gate=new_cost_gate(
                "bigquery",
                config,
                store,
                budget=opened.get("budget"),
                confirmed=opened.get("confirmed", False),
                command=opened.get("command"),
            ),
            target=BigQueryTarget(),
            client=fake_bq_client,
            principal_type="user",
        )

    engine = DexEngine(config=config, store=store, **kwargs)
    engine._open_for_test = opener
    return engine


@pytest.fixture
def api_engine(fake_bq_client, tmp_path, monkeypatch):
    """Engines built by ``_billed_engine``, with the real opener replaced."""

    import exmergo_dex_core.connect as connect_mod

    def build(**kwargs):
        engine = _billed_engine(fake_bq_client, tmp_path, **kwargs)
        monkeypatch.setattr(connect_mod, "open_adapter", engine._open_for_test)
        return engine

    return build


def test_api_confirmation_binds_and_spends_nothing(api_engine, fake_bq_client):
    # Family 2, through the API: cost is surfaced before any spend, and the
    # refusal carries what a caller needs to re-issue rather than a bare error.
    from exmergo_dex_core import ConfirmationRequiredError

    with api_engine() as engine, pytest.raises(ConfirmationRequiredError) as caught:
        engine.profile("customers")

    assert caught.value.request.cost.estimate > 0
    assert all(c.dry_run for c in fake_bq_client.query_calls)


def test_api_over_ceiling_cannot_be_confirmed_through(api_engine, fake_bq_client):
    # Family 2, through the API: confirmation is not an override. An estimate
    # past the ceiling refuses first, however confirmed the caller is.
    from exmergo_dex_core.guards.cost_guard import OverCeilingError

    with (
        api_engine(confirmed=True, budget=1_000.0) as engine,
        pytest.raises(OverCeilingError),
    ):
        engine.profile("customers")

    assert all(c.dry_run for c in fake_bq_client.query_calls)


def test_api_no_ceiling_is_refused_even_when_confirmed(api_engine, fake_bq_client):
    # Family 2, through the API: nothing billed executes unbudgeted.
    from exmergo_dex_core.guards.cost_guard import CeilingRequiredError

    with api_engine(confirmed=True) as engine, pytest.raises(CeilingRequiredError):
        engine.profile("customers")

    assert all(c.dry_run for c in fake_bq_client.query_calls)


@pytest.fixture
def fk_bq_client():
    """A fake warehouse where inference finds a candidate join to probe: orders
    carries a customer_id foreign key into customers, whose id the resolver
    reports as unique. The shared fixture has no such join, and without one the
    verify phase has nothing to price and never checkpoints."""

    bigquery = pytest.importorskip("google.cloud.bigquery")
    from fakes.bigquery import FakeBigQueryClient, FakeTable

    def table(table_id, fields):
        return FakeTable(
            project="test-proj",
            dataset_id="shop",
            table_id=table_id,
            schema=[bigquery.SchemaField(*f) for f in fields],
            num_rows=100,
            num_bytes=5_000,
        )

    client = FakeBigQueryClient(
        project="test-proj",
        tables=[
            table(
                "customers",
                [("id", "INTEGER"), ("email", "STRING"), ("plan_tier", "STRING")],
            ),
            table(
                "orders",
                [("id", "INTEGER"), ("customer_id", "INTEGER"), ("total", "NUMERIC")],
            ),
        ],
    )
    # A near-unique column that escalates without fully proving uniqueness
    # (d_0 of 99, not 100) leaves the composite-key probe un-short-circuited, so
    # every escalation the estimate reserved for actually runs and gets
    # charged. plan_tier/customer_id/total are also domain-eligible (small
    # cardinality, index 1/2), so the value-domain reserve is spent for real
    # too, not left as unused padding -- together, that is what leaves no
    # headroom for the verify probe below.
    values = {"n_total": 100, "nonnull_fk": 100, "orphans": 0}
    for i in range(10):
        values |= {
            f"nn_{i}": 100,
            f"nd_{i}": 100 if i == 0 else 5,
            f"mn_{i}": 1,
            f"mx_{i}": 100,
            f"d_{i}": 99 if i == 0 else 5,
        }

    def resolve(sql):
        row = dict(values)
        if "ARRAY_AGG" in sql:
            for i in range(3):
                row[f"d_{i}"] = [{"v": f"v{j}", "c": 1} for j in range(5)]
                row[f"n_{i}"] = 5
        return [row]

    client.row_resolver = resolve
    return client


def test_api_verify_checkpoint_keeps_what_it_already_paid_for(
    fk_bq_client, tmp_path, monkeypatch
):
    """Family 2 + 4: the mid-command checkpoint must not discard paid-for work.

    ``relationships(verify=True)`` profiles everything, then prices the overlap
    probes once inference knows what to probe. When that second phase does not
    fit the confirmed budget it comes back as a request on the result, not as an
    exception, because the profiles above it have already been billed and
    throwing them away would charge the user twice for one scan.
    """

    import exmergo_dex_core.connect as connect_mod

    # 80 MB is profile_estimate()'s worst-case total for two tables (each
    # floored aggregate batch plus all three possible escalation reserves: 40
    # MB apiece) -- the minimum that clears the confirm handshake at all.
    engine = _billed_engine(
        fk_bq_client, tmp_path, confirmed=True, budget=float(80 * 1024 * 1024)
    )
    monkeypatch.setattr(connect_mod, "open_adapter", engine._open_for_test)
    with engine:
        result = engine.relationships(verify=True)

    # The ask is present and priced...
    assert result.pending_confirmation is not None
    assert result.pending_confirmation.data["phase"] == "verify"
    # ...no probe ran...
    assert not any(
        not c.dry_run and "nonnull_fk" in c.sql for c in fk_bq_client.query_calls
    )
    # ...and the work already paid for is on the result and in the store, not lost.
    assert result.relationships and not result.relationships[0].verified
    cached = FilesystemStore(tmp_path).load_cache()
    assert cached is not None and cached.datasets
    assert any("saved unverified" in note for note in result.notes)


def test_api_unrequested_paid_work_is_offered_not_demanded(
    api_engine, fake_bq_client, tmp_path
):
    """Family 2: the handshake guards spend, not the delivery of free answers.

    `maintain check` completes its free axes on every call. Returning those
    inside a `needs_confirmation` envelope asked the caller to confirm work they
    had not requested in order to read work that cost nothing, which teaches the
    habit of confirming reflexively. The guarantee that matters is unchanged and
    asserted here: no scan runs, and the estimate is surfaced first. What
    changed is that the free answer is delivered as one.
    """

    from exmergo_dex_core.cache import ColumnProfile, Dataset
    from exmergo_dex_core.maintain.snapshot import Snapshot, WarehouseBaseline
    from exmergo_dex_core.results import to_envelope

    now = datetime.now(UTC).isoformat()
    FilesystemStore(tmp_path).save_snapshot(
        Snapshot(
            created_at=now,
            connector="bigquery",
            warehouse=WarehouseBaseline(
                datasets=[
                    Dataset(
                        identifier="test-proj.shop.customers",
                        row_count=100,
                        byte_size=5_000,
                        columns=[
                            ColumnProfile(
                                name="id",
                                data_type="INTEGER",
                                nullable=False,
                                null_fraction=0.0,
                                distinct_count=100,
                                distinct_count_exact=True,
                                is_unique=True,
                            )
                        ],
                        candidate_keys=[["id"]],
                        grain=["id"],
                        profiled_at=now,
                    )
                ]
            ),
            warehouse_from="cache",
        )
    )

    with api_engine() as engine:
        from exmergo_dex_core.maintain import commands as maintain_cmds

        result = maintain_cmds.check(engine)

    # Nothing dex was not asked to do has run, and nothing was billed.
    assert result.pending_confirmation is None
    assert result.pending_offer is not None
    assert all(c.dry_run for c in fake_bq_client.query_calls)
    assert result.spend is None

    envelope = to_envelope(result)
    assert envelope.status is env.Status.OK
    # Cost before spend still holds: the price is on the response, in the one
    # place that means "not yet spent" rather than "already spent".
    assert envelope.data["offer"]["estimated_bytes"] > 0
    assert envelope.cost.estimate is None


def test_api_pii_stays_flagged_and_never_surfaced(duckdb_file: Path):
    # Family 3, through the API: the firewall's verdict does not depend on which
    # door the query came in through.
    from exmergo_dex_core import QueryRefusedError

    with DexEngine(connector="duckdb", path=str(duckdb_file)) as engine:
        engine.map()
        with pytest.raises(QueryRefusedError):
            engine.query("select email from customers")


# --- A host-supplied connection buys identity, never a guard --------------------
#
# The seam that lets a host open the connection is the one place where an
# integrator could plausibly expect to hand dex a fully built adapter, cost gate
# included. It cannot, and these are the reasons why, asserted rather than argued.
# A host that fumbled `session_spent`, or passed 0.0, would silently disarm the
# cumulative ceiling in exactly the deployment where a runaway agent loop is most
# expensive, so dex keeps building the gate from its own store on both paths.


def _host_connected_engine(fake_pg_connection, store, **kwargs) -> DexEngine:
    """A billed engine whose connection came from outside, gated for real.

    Postgres because its fake is connection-shaped, so what is injected here is
    the same kind of object a host would hand over. The gate is built by
    connect.py from ``store``, not by this helper, so what is under test is the
    real wiring rather than a hand-rolled stand-in.
    """

    from exmergo_dex_core import ConnectionSource
    from exmergo_dex_core.config import PostgresTarget

    config = DexConfig(connector="postgres", postgres=PostgresTarget(schemas=["shop"]))
    return DexEngine(
        config=config,
        store=store,
        connection=ConnectionSource(connect=lambda: fake_pg_connection),
        **kwargs,
    )


def test_the_session_ceiling_binds_on_a_host_supplied_connection(fake_pg_connection):
    # Family 2, at the connection seam. This is the property the whole design
    # rests on: the host owns authentication, dex still owns the brake. Spend
    # already in the ledger is settled against the ceiling even though dex never
    # opened the connection that would do the spending.
    from exmergo_dex_core.guards.cost_guard import OverCeilingError

    store = MemoryStore()
    store.append_spend_log(
        {
            "at": datetime.now(UTC).isoformat(),
            "connector": "postgres",
            "billed_seconds": 1_000.0,
        }
    )
    # The per-command budget would allow this comfortably; the session budget is
    # already spent, and it is the tighter of the two that has to bind.
    engine = _host_connected_engine(
        fake_pg_connection,
        store,
        confirmed=True,
        budget=10_000.0,
    )
    engine.config.budget.session_ceiling = 1_000.0

    with engine as eng, pytest.raises(OverCeilingError):
        eng.profile("shop.customers")

    # And nothing ran: the refusal landed before any statement, not after.
    assert fake_pg_connection.data_statements == []


def test_a_host_supplied_connection_still_needs_a_store(fake_pg_connection):
    # Family 2: supplying a connection makes identity the host's. It does not
    # make the budget the host's, so a billed connector with nowhere to settle
    # the session ledger is refused rather than opened unbudgeted.
    from exmergo_dex_core import ConnectionSource
    from exmergo_dex_core.config import PostgresTarget

    config = DexConfig(connector="postgres", postgres=PostgresTarget())
    engine = DexEngine(
        config=config,
        connection=ConnectionSource(connect=lambda: fake_pg_connection),
    )
    engine.store = None  # a host that wired its own store badly

    with pytest.raises(ValueError, match="needs a store"):
        engine._adapter("explore profile")


def test_a_host_supplied_connection_cannot_widen_a_committed_scope(
    fake_pg_connection,
):
    # Family 2: the committed source allowlist is a cost boundary, and owning the
    # credential does not move it. A host narrows inside what the config commits,
    # exactly as a --scope flag does, and reaching outside is refused.
    from exmergo_dex_core import ConnectionSource
    from exmergo_dex_core.config import PostgresTarget
    from exmergo_dex_core.connect import ScopeError

    config = DexConfig(connector="postgres", postgres=PostgresTarget(schemas=["shop"]))
    source = ConnectionSource(connect=lambda: fake_pg_connection)

    with DexEngine(
        config=config, store=MemoryStore(), connection=source, scopes=["shop"]
    ) as eng:
        assert eng.connect_test().capabilities["schema_count"] >= 1

    with (
        DexEngine(
            config=config,
            store=MemoryStore(),
            connection=source,
            scopes=["somewhere_else"],
        ) as eng,
        pytest.raises(ScopeError, match="never widens"),
    ):
        eng.connect_test()


def test_duckdb_cannot_be_reached_through_an_injected_connection(duckdb_file: Path):
    # Family 1: DuckDB is opened read-only by dex itself, and that is what makes
    # the read-only guarantee enforceable on a local file. An injected handle
    # could have been opened writable, so the seam refuses the connector outright
    # rather than trusting a caller's word about a file it did not open.
    from exmergo_dex_core import ConnectionSource
    from exmergo_dex_core.config import DuckDBTarget

    config = DexConfig(connector="duckdb", duckdb=DuckDBTarget(path=str(duckdb_file)))
    writable = ConnectionSource(connect=lambda: pytest.fail("never called"))

    with pytest.raises(ValueError, match="read-only"):
        DexEngine(config=config, connection=writable)._adapter("explore inventory")


def test_the_semantic_layer_read_costs_the_warehouse_nothing(
    tmp_path: Path, monkeypatch, capsys
):
    # Family 2: `--use-project` now folds a semantic layer into the map, and that
    # read is a compiled-artifact parse and nothing else. A project read that
    # quietly issued a statement would be spend the cost handshake never priced
    # and the estimate never covered, which is the failure mode the guard exists
    # for and the one a "free" read is most likely to introduce.
    #
    # Asserted as a delta rather than as an absolute: the map's own profiling
    # statements are the subject of other tests, and what has to hold here is that
    # adding the semantic read adds none of them.
    duckdb = pytest.importorskip("duckdb")
    db = tmp_path / "wh.duckdb"
    conn = duckdb.connect(str(db))
    conn.execute("CREATE TABLE customers (id INTEGER, region VARCHAR)")
    conn.execute("INSERT INTO customers VALUES (1, 'eu')")
    conn.execute("CREATE TABLE orders (order_id INTEGER, buyer_id INTEGER)")
    conn.execute("INSERT INTO orders VALUES (1, 1)")
    conn.close()

    repo = tmp_path / "repo"
    (repo / "models").mkdir(parents=True)
    (repo / "target").mkdir(parents=True)
    (repo / "dbt_project.yml").write_text(
        'name: dex_test\nversion: "1.0.0"\nmodel-paths: ["models"]\n', encoding="utf-8"
    )
    (repo / "target" / "semantic_manifest.json").write_text(
        json.dumps(
            {
                "semantic_models": [
                    {
                        "name": "customers_sm",
                        "node_relation": {
                            "alias": "customers",
                            "relation_name": '"a"."main"."customers"',
                        },
                        "entities": [
                            {"name": "customer", "type": "primary", "expr": "id"}
                        ],
                        "dimensions": [{"name": "region", "type": "categorical"}],
                        "measures": [{"name": "n", "agg": "count", "expr": "id"}],
                    },
                    {
                        "name": "orders_sm",
                        "node_relation": {
                            "alias": "orders",
                            "relation_name": '"a"."main"."orders"',
                        },
                        "entities": [
                            {"name": "order", "type": "primary", "expr": "order_id"},
                            {
                                "name": "customer",
                                "type": "foreign",
                                "expr": "buyer_id",
                            },
                        ],
                        "dimensions": [],
                        "measures": [{"name": "m", "agg": "count"}],
                    },
                ],
                "metrics": [],
            }
        ),
        encoding="utf-8",
    )

    statements: list[str] = []
    original = DuckDBAdapter._run_select

    def counting(self, sql, params=None):
        statements.append(sql)
        return original(self, sql, params)

    monkeypatch.setattr(DuckDBAdapter, "_run_select", counting)

    def run(*extra: str) -> int:
        statements.clear()
        cache = repo / ".dex"
        if cache.is_dir():
            shutil.rmtree(cache)
        _run(
            [
                "explore",
                "map",
                "--path",
                str(db),
                "--repo-root",
                str(repo),
                *extra,
            ],
            capsys,
        )
        return len(statements)

    bare = run()
    with_layer = run("--use-project")

    assert with_layer == bare, (
        "folding the semantic layer into the map changed how many statements "
        f"reached the warehouse ({bare} -> {with_layer}). The link is a read of a "
        "compiled artifact; a version of it that scans is spend nothing priced"
    )

    # And the read did happen, so the equality above is not the trivial one.
    payload = _run(
        [
            "explore",
            "map",
            "--use-project",
            "--path",
            str(db),
            "--repo-root",
            str(repo),
        ],
        capsys,
    )
    edges = [e for e in payload["data"]["edges"] if e["declared_by"]]
    assert edges and edges[0]["declared_by"] == "semantic entity 'customer'"


# --- The config verbs are bound by the same spine ----------------------------------
#
# `dex config` writes the one committed file every other command is built from, and
# runs before any engine exists, so it is held to the spine directly rather than by
# way of the engine: propose before writing (Family 4), never carry a credential
# (Family 5), and touch no data at all (Family 1).

_COMMENTED_CONFIG = """\
# Settings for this repo. Comments carry the reasoning.
connector: duckdb

budget:
  ceiling: 5   # per command

query:
  max_rows: 50   # raised for the backfill review
"""


def _config_repo(root: Path, text: str = _COMMENTED_CONFIG) -> Path:
    (root / ".dex").mkdir(parents=True, exist_ok=True)
    path = root / ".dex" / "config.yml"
    path.write_text(text, encoding="utf-8")
    return path


def _tree(root: Path) -> dict[str, bytes]:
    return {
        str(p.relative_to(root)): p.read_bytes() for p in root.rglob("*") if p.is_file()
    }


def test_an_unconfirmed_config_set_changes_nothing_on_disk(tmp_path, capsys):
    """Family 4: the change is a diff to review, and nothing is written until the
    same command comes back with --confirm."""

    _config_repo(tmp_path)
    before = _tree(tmp_path)
    payload = _run(
        ["--repo-root", str(tmp_path), "config", "set", "query.max_rows", "5"],
        capsys,
    )
    assert payload["status"] == "needs_confirmation"
    assert payload["diffs"][0]["op"] == "update"
    assert _tree(tmp_path) == before


def test_a_confirmed_config_set_changes_only_its_own_line(tmp_path, capsys):
    """Family 4: the reviewed diff is the whole write, and every comment survives."""

    path = _config_repo(tmp_path)
    payload = _run(
        [
            "--repo-root",
            str(tmp_path),
            "config",
            "set",
            "query.max_rows",
            "5",
            "--confirm",
        ],
        capsys,
    )
    (diff,) = payload["diffs"]
    assert (diff["additions"], diff["deletions"]) == (1, 1)
    assert path.read_text(encoding="utf-8") == _COMMENTED_CONFIG.replace(
        "max_rows: 50", "max_rows: 5"
    )


def test_config_set_cannot_leave_a_config_that_stops_every_command(tmp_path, capsys):
    """Family 4: a write that would brick the repo is refused, not proposed."""

    from exmergo_dex_core.config import load_config

    _config_repo(tmp_path)
    payload = _run(
        [
            "--repo-root",
            str(tmp_path),
            "config",
            "set",
            "query.max_rows",
            "many",
            "--confirm",
        ],
        capsys,
    )
    assert payload["status"] == "error"
    assert load_config(tmp_path).query.max_rows == 50


def test_the_ceiling_answer_keeps_every_comment_in_the_config(
    tmp_path, capsys, duckdb_file
):
    """Family 4: a write dex makes on the caller's behalf amends the file; it
    does not regenerate it."""

    text = _COMMENTED_CONFIG + f"duckdb:\n  path: {duckdb_file}   # the demo\n"
    path = _config_repo(tmp_path, text)
    payload = _run(
        ["--repo-root", str(tmp_path), "connect", "test", "--session-ceiling", "100"],
        capsys,
    )
    (diff,) = payload["diffs"]
    assert (diff["additions"], diff["deletions"]) == (1, 0)
    assert path.read_text(encoding="utf-8") == text.replace(
        "  ceiling: 5   # per command\n",
        "  ceiling: 5   # per command\n  session_ceiling: 100.0\n",
    )


def test_an_unconfirmed_config_unset_changes_nothing_on_disk(tmp_path, capsys):
    """Family 4: removing a setting is a change like any other, proposed first."""

    _config_repo(tmp_path)
    before = _tree(tmp_path)
    payload = _run(
        ["--repo-root", str(tmp_path), "config", "unset", "query.max_rows"], capsys
    )
    assert payload["status"] == "needs_confirmation"
    assert payload["data"]["changes"] == [{"key": "query.max_rows", "before": 50}]
    assert _tree(tmp_path) == before


def test_a_confirmed_config_unset_removes_only_its_own_line(tmp_path, capsys):
    """Family 4: the reviewed diff is the whole write."""

    path = _config_repo(tmp_path)
    payload = _run(
        [
            "--repo-root",
            str(tmp_path),
            "config",
            "unset",
            "budget.ceiling",
            "--confirm",
        ],
        capsys,
    )
    (diff,) = payload["diffs"]
    assert (diff["additions"], diff["deletions"]) == (0, 3)
    assert path.read_text(encoding="utf-8") == _COMMENTED_CONFIG.replace(
        "budget:\n  ceiling: 5   # per command\n\n", ""
    )


def test_config_unset_cannot_leave_a_config_that_stops_every_command(tmp_path, capsys):
    """Family 4: a removal that would brick the repo is refused, not proposed."""

    from exmergo_dex_core.config import load_config

    text = (
        "connector: duckdb\nsemantic:\n  vendor: ossie\n  ossie:\n"
        "    files: [semantics/commerce.ossie.yaml]\n"
    )
    _config_repo(tmp_path, text)
    payload = _run(
        [
            "--repo-root",
            str(tmp_path),
            "config",
            "unset",
            "semantic.ossie.files",
            "--confirm",
        ],
        capsys,
    )
    assert payload["status"] == "error"
    assert load_config(tmp_path).semantic.vendor == "ossie"


def test_config_get_withholds_a_credential_like_setting(tmp_path, capsys):
    """Family 5: a credential that was committed anyway is flagged, never echoed."""

    _config_repo(
        tmp_path,
        "connector: duckdb\ncache:\n  options:\n"
        "    api_token: hunter2-not-a-real-one\n",
    )
    from exmergo_dex_core.cli import main

    for verb in (["get"], ["get", "cache.options.api_token"], ["validate"]):
        main(["--repo-root", str(tmp_path), "config", *verb])
        out = capsys.readouterr().out
        assert "hunter2" not in out
        assert "api_token" in out, "the setting is named even though withheld"


def test_config_set_refuses_to_write_a_credential_like_key(tmp_path, capsys):
    """Family 5: the file is committed, so a credential is never written into it,
    and the refusal does not repeat the value either."""

    path = _config_repo(tmp_path)
    before = path.read_bytes()
    from exmergo_dex_core.cli import main

    rc = main(
        [
            "--repo-root",
            str(tmp_path),
            "config",
            "set",
            "cache.options.client_secret",
            "hunter2-not-a-real-one",
            "--confirm",
        ]
    )
    out = capsys.readouterr().out
    assert rc == 1
    assert "hunter2" not in out
    assert path.read_bytes() == before


def test_config_unset_removes_a_committed_credential_without_showing_it(
    tmp_path, capsys
):
    """Family 5: removing a credential is the fix the warning asks for, and the
    diff that proposes it must not carry the credential to the agent."""

    path = _config_repo(
        tmp_path,
        _COMMENTED_CONFIG + "duckdb:\n  access_token: hunter2-not-a-real-one\n",
    )
    from exmergo_dex_core.cli import main

    for confirm in ([], ["--confirm"]):
        main(
            [
                "--repo-root",
                str(tmp_path),
                "config",
                "unset",
                "duckdb.access_token",
                *confirm,
            ]
        )
        out = capsys.readouterr().out
        assert "hunter2" not in out
        assert "access_token" in out, "the setting is named even though withheld"
    assert "hunter2" not in path.read_text(encoding="utf-8")


def test_a_config_diff_never_carries_a_credential_from_its_context(tmp_path, capsys):
    """Family 5: a diff shows the lines around a change too, and a committed
    credential beside the setting being changed is one of them."""

    _config_repo(
        tmp_path,
        "connector: duckdb\ncache:\n  options:\n    api_token: hunter2-not-a-real-one\n"
        "query:\n  max_rows: 50\n",
    )
    payload = _run(
        ["--repo-root", str(tmp_path), "config", "set", "query.max_rows", "5"], capsys
    )
    (diff,) = payload["diffs"]
    assert "api_token: <withheld>" in diff["unified"]
    assert "hunter2" not in diff["unified"]


def test_config_set_refuses_a_value_that_carries_a_credential(tmp_path, capsys):
    """Family 5: a credential inside a value is as committed as one in the key."""

    path = _config_repo(tmp_path)
    before = path.read_bytes()
    from exmergo_dex_core.cli import main

    rc = main(
        [
            "--repo-root",
            str(tmp_path),
            "config",
            "set",
            "cache.options",
            "{api_token: hunter2-not-a-real-one}",
            "--confirm",
        ]
    )
    out = capsys.readouterr().out
    assert rc == 1
    assert "hunter2" not in out
    assert path.read_bytes() == before


def test_the_config_verbs_build_no_engine_and_open_no_connection(
    tmp_path, capsys, monkeypatch
):
    """Family 1: reading and writing the config is not reading data."""

    from exmergo_dex_core import connect

    def refuse(*_args, **_kwargs):
        raise AssertionError("a config verb reached the warehouse path")

    monkeypatch.setattr(DexEngine, "from_repo", classmethod(refuse))
    monkeypatch.setattr(connect, "open_adapter", refuse)
    _config_repo(tmp_path)
    root = ["--repo-root", str(tmp_path), "config"]
    assert _run([*root, "validate"], capsys)["status"] == "ok"
    assert _run([*root, "get"], capsys)["status"] == "ok"
    assert (
        _run([*root, "set", "query.max_rows", "5", "--confirm"], capsys)["status"]
        == "ok"
    )
    assert (
        _run([*root, "unset", "query.max_rows", "--confirm"], capsys)["status"] == "ok"
    )
