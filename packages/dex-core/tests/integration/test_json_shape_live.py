"""Live `explore shape` on every connector but DuckDB (the unit suite runs it) and
BigQuery (test_bigquery_explore.py): each shared case written to a scratch table and
read back through the engine.

The unit suite cannot see any of this. Its fakes never run SQL, so how a warehouse
parses a document, walks it and matches a pattern is only proven here. A run writes
tables of at most six rows into the schema the suite may write, drops them, and is
capped per command by the suite's own ceilings.
"""

from __future__ import annotations

import os
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any
from urllib.parse import quote, urlsplit, urlunsplit

import pytest
from explore.json_shape_conformance import CASES, Case, assert_case

from exmergo_dex_core.config import DexConfig
from exmergo_dex_core.engine import DexEngine
from exmergo_dex_core.results import to_envelope
from exmergo_dex_core.storage import MemoryStore

from .conftest import (
    CH_MAX_SECONDS,
    DBX_MAX_SECONDS,
    RS_MAX_SECONDS,
    SF_MAX_SECONDS,
    TRINO_MAX_SECONDS,
    trino_client,
)

pytestmark = [pytest.mark.integration]

PREFIX = "dex_shape_case_"
#: The case also read from a native JSON column, which skips the parsing.
NATIVE = "map-inside-a-map"
#: Warehouses whose string literals read a backslash as an escape.
_BACKSLASH = {"snowflake", "databricks", "redshift", "clickhouse"}


def _literal(connector: str, text: str | None, text_type: str) -> str:
    if text is None:
        return f"CAST(NULL AS {text_type})"
    if connector in _BACKSLASH:
        text = text.replace("\\", "\\\\")
    text = text.replace("'", "\\'" if connector == "databricks" else "''")
    return f"CAST('{text}' AS {text_type})"


def _run_every_case(
    connector: str,
    execute: Callable[[str], Any],
    namespace: str,
    target: Any,
    *,
    budget: float,
    text_type: str,
    native: str,
    create: str = "CREATE TABLE {} AS {}",
    readers: int = 1,
) -> None:
    """``native`` is the SQL that makes the warehouse's own JSON type of ``c``.
    ``readers`` commands run at once, for a warehouse where each takes seconds. A
    caller whose ``create`` replaces a table owns the schema, and drops it whole."""

    tables = {case.name: f"{PREFIX}{i}" for i, case in enumerate(CASES)}
    replaces = "OR REPLACE" in create

    def write(table: str, select: str) -> None:
        if not replaces:
            execute(f"DROP TABLE IF EXISTS {table}")
        execute(create.format(table, select))

    def check(item: tuple[Case, str]) -> None:
        case, table = item
        with DexEngine(
            connector=connector,
            config=DexConfig(connector=connector, **{connector: target}),
            store=MemoryStore(),
            confirmed=True,
            budget=budget,
            result_mode="values_free",
        ) as engine:
            result = engine.shape(f"{namespace}.{table}", column="c", **case.options)
            data = to_envelope(result).data
        assert_case(case, data, connector)
        assert data["result_mode"] == "values_free"

    items = [(case, tables[case.name]) for case in CASES]
    try:
        for case, table in items:
            rows = " UNION ALL ".join(
                f"SELECT {_literal(connector, row, text_type)} AS c"
                for row in case.rows
            )
            write(f"{namespace}.{table}", rows)
        source = f"{namespace}.{tables[NATIVE]}"
        typed = f"SELECT {native} AS c FROM {source} AS s"  # noqa: S608
        write(f"{namespace}.{PREFIX}native", typed)
        items.append((next(c for c in CASES if c.name == NATIVE), f"{PREFIX}native"))
        with ThreadPoolExecutor(readers) as pool:
            list(pool.map(check, items))
    finally:
        if not replaces:
            for table in (*tables.values(), f"{PREFIX}native"):
                execute(f"DROP TABLE IF EXISTS {namespace}.{table}")


@pytest.mark.postgres
def test_postgres(pg_dsn: str, pg_dev_password: str | None, monkeypatch):
    import psycopg

    from exmergo_dex_core.config import PostgresTarget

    if not pg_dev_password:
        pytest.skip("set DEX_TEST_PG_DEV_PASSWORD (the dbt_dev role's password)")
    parts = urlsplit(pg_dsn)
    netloc = f"dbt_dev:{quote(pg_dev_password)}@{parts.hostname}:{parts.port or 5432}"
    dsn = urlunsplit(parts._replace(netloc=netloc))
    monkeypatch.setenv("DATABASE_URL", dsn)
    with psycopg.connect(dsn, autocommit=True) as writer:
        _run_every_case(
            "postgres",
            writer.execute,
            "dbt_dev",
            PostgresTarget(schemas=["dbt_dev"]),
            budget=60.0,
            text_type="text",
            native="CAST(c AS jsonb)",
        )


@pytest.mark.clickhouse
def test_clickhouse(ch_dsn: str, ch_dev_password: str, monkeypatch):
    import clickhouse_connect

    from exmergo_dex_core.config import ClickHouseTarget

    monkeypatch.setenv("CLICKHOUSE_URL", ch_dsn)
    parts = urlsplit(ch_dsn)
    writer = clickhouse_connect.get_client(
        host=parts.hostname,
        port=parts.port or 8123,
        username="dbt_dev",
        password=ch_dev_password,
    )
    try:
        _run_every_case(
            "clickhouse",
            writer.command,
            "dbt_dev",
            ClickHouseTarget(databases=["dbt_dev"]),
            budget=float(CH_MAX_SECONDS),
            text_type="Nullable(String)",
            native="CAST(assumeNotNull(c) AS JSON)",
            create="CREATE TABLE {} ENGINE = MergeTree ORDER BY tuple() AS {}",
        )
    finally:
        writer.close()


@pytest.mark.trino
def test_trino(trino_url: str, trino_dev_user: str, monkeypatch):
    from exmergo_dex_core.config import TrinoTarget

    monkeypatch.setenv("TRINO_URL", trino_url)
    writer = trino_client(trino_url, user=trino_dev_user)

    def execute(sql: str) -> None:
        cursor = writer.cursor()
        cursor.execute(sql)
        cursor.fetchall()

    try:
        execute("CREATE SCHEMA IF NOT EXISTS memory.dbt_dev")
        _run_every_case(
            "trino",
            execute,
            "memory.dbt_dev",
            TrinoTarget(catalogs=["memory.dbt_dev"]),
            budget=float(TRINO_MAX_SECONDS),
            text_type="varchar",
            native="json_parse(c)",
        )
    finally:
        writer.close()


@pytest.mark.snowflake
def test_snowflake(
    tmp_path: Path, sf_scratch_database, sf_warehouse, sf_connection_name
):
    import snowflake.connector

    from exmergo_dex_core.config import SnowflakeTarget
    from exmergo_dex_core.connect import resolve_snowflake_connection

    params, _method = resolve_snowflake_connection(
        SnowflakeTarget(connection_name=sf_connection_name), os.environ, tmp_path
    )
    schema = f"{sf_scratch_database}.DEX_SHAPE"
    writer = snowflake.connector.connect(**params)
    try:
        execute = writer.cursor().execute
        execute(f'USE WAREHOUSE "{sf_warehouse}"')
        execute(f"CREATE SCHEMA IF NOT EXISTS {schema}")
        _run_every_case(
            "snowflake",
            execute,
            schema,
            SnowflakeTarget(
                connection_name=sf_connection_name,
                warehouse=sf_warehouse,
                databases=[schema],
            ),
            budget=max(SF_MAX_SECONDS * 5, 300.0),
            text_type="VARCHAR",
            native="PARSE_JSON(c)",
            create="CREATE OR REPLACE TRANSIENT TABLE {} AS {}",
            readers=6,
        )
    finally:
        try:
            writer.cursor().execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        finally:
            writer.close()


@pytest.mark.databricks
def test_databricks(tmp_path: Path, dbx_warehouse, dbx_scratch_catalog):
    from databricks import sql as dbsql

    from exmergo_dex_core.adapters.databricks import warehouse_http_path
    from exmergo_dex_core.config import DatabricksTarget
    from exmergo_dex_core.connect import (
        _databricks_hostname,
        resolve_databricks_connection,
    )

    if not dbx_scratch_catalog:
        pytest.skip("set DEX_TEST_DATABRICKS_CATALOG (the scratch catalog)")
    sdk_config, _method = resolve_databricks_connection(
        DatabricksTarget(), os.environ, tmp_path
    )
    schema = f"{dbx_scratch_catalog.lower()}.dex_shape"
    writer = dbsql.connect(
        server_hostname=_databricks_hostname(sdk_config.host),
        http_path=warehouse_http_path(dbx_warehouse),
        credentials_provider=lambda: sdk_config.authenticate,
        user_agent_entry="dex",
    )
    try:
        execute = writer.cursor().execute
        execute(f"CREATE SCHEMA IF NOT EXISTS {schema}")
        _run_every_case(
            "databricks",
            execute,
            schema,
            DatabricksTarget(warehouse=dbx_warehouse, catalogs=[schema]),
            budget=max(DBX_MAX_SECONDS * 5, 300.0),
            text_type="STRING",
            native="parse_json(c)",
            create="CREATE OR REPLACE TABLE {} AS {}",
            readers=6,
        )
    finally:
        try:
            writer.cursor().execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        finally:
            writer.close()


@pytest.mark.redshift
def test_redshift(rs_host, rs_database, rs_dev_password, monkeypatch):
    import redshift_connector

    from exmergo_dex_core.config import RedshiftTarget

    if not rs_host or not rs_database or not rs_dev_password:
        pytest.skip(
            "set DEX_TEST_REDSHIFT_HOST, DEX_TEST_REDSHIFT_DATABASE, and "
            "DEX_TEST_REDSHIFT_DEV_PASSWORD (a user that writes dbt_dev)"
        )
    user = os.environ.get("DEX_TEST_REDSHIFT_DEV_USER") or "dbt_dev"
    monkeypatch.setenv("REDSHIFT_HOST", rs_host)
    monkeypatch.setenv("REDSHIFT_DATABASE", rs_database)
    monkeypatch.setenv("REDSHIFT_USER", user)
    monkeypatch.setenv("REDSHIFT_PASSWORD", rs_dev_password)
    writer = redshift_connector.connect(
        host=rs_host, database=rs_database, user=user, password=rs_dev_password
    )
    writer.autocommit = True
    try:
        _run_every_case(
            "redshift",
            writer.cursor().execute,
            "dbt_dev",
            RedshiftTarget(schemas=["dbt_dev"]),
            budget=RS_MAX_SECONDS * 5,
            text_type="VARCHAR(4000)",
            native="JSON_PARSE(c)",
            readers=4,
        )
    finally:
        writer.close()
