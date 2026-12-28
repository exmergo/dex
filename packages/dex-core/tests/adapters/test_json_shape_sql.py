"""The statements behind `explore shape`: read-only, quoted, and with nothing a
column supplied written into them."""

from __future__ import annotations

import hashlib

import pytest
from adapters.test_connect_bigquery import make_adapter

from exmergo_dex_core.adapters import json_shape, json_shape_dialects
from exmergo_dex_core.adapters.base import (
    ColumnMeta,
    is_json_type,
    is_plain_text_type,
)
from exmergo_dex_core.adapters.duckdb import DuckDBAdapter
from exmergo_dex_core.config import BigQueryTarget
from exmergo_dex_core.errors import ShapeRefusedError
from exmergo_dex_core.guards.sql_guard import assert_select_only

CUSTOMERS = "test-proj.shop.customers"
_ARGS = {"depth": 12, "key_cap": 100, "limit": 4008}
_SHALLOW = _ARGS | {"depth": 3}


def _column(name: str = "email", data_type: str = "STRING") -> ColumnMeta:
    return ColumnMeta(name=name, data_type=data_type, nullable=True, ordinal=0)


@pytest.mark.parametrize("parents", [[], [json_shape.encode_path(["k'); DROP"])]])
def test_both_statements_are_one_select(parents, fake_bq_client):
    duck = json_shape.duckdb_statement('"t"', '"c"', map_parents=parents, **_ARGS)
    big = make_adapter(fake_bq_client).json_shape_statement(
        CUSTOMERS, _column(), map_parents=parents, **_ARGS
    )
    assert_select_only(duck, dialect="duckdb")
    assert_select_only(big.sql, dialect="bigquery")
    # A parent's path holds key names, so only its digest is written.
    assert "DROP" not in duck + big.sql


def test_bigquery_quotes_the_relation_and_the_column(fake_bq_client):
    built = make_adapter(fake_bq_client).json_shape_statement(
        CUSTOMERS, _column("odd`name"), map_parents=[], **_ARGS
    )
    assert "`test-proj`.`shop`.`customers`" in built.sql
    assert "`odd\\`name`" in built.sql
    assert built.sample_percent is None
    assert "TABLESAMPLE" not in built.sql


def test_bigquery_parses_text_and_reads_a_json_column_as_it_is(fake_bq_client):
    adapter = make_adapter(fake_bq_client)
    text = adapter.json_shape_statement(CUSTOMERS, _column(), map_parents=[], **_ARGS)
    native = adapter.json_shape_statement(
        CUSTOMERS, _column(data_type="JSON"), map_parents=[], **_ARGS
    )
    assert "SAFE.PARSE_JSON(`email`, wide_number_mode => 'round')" in text.sql
    assert "SAFE.PARSE_JSON" not in native.sql


def test_bigquery_samples_above_the_profile_threshold(fake_bq_client):
    adapter = make_adapter(
        fake_bq_client, target=BigQueryTarget(max_full_profile_bytes=500)
    )
    built = adapter.json_shape_statement(CUSTOMERS, _column(), map_parents=[], **_ARGS)
    assert built.sample_percent == 10.0
    assert "`customers` TABLESAMPLE SYSTEM (10.0 PERCENT)" in built.sql


def test_bigquery_refuses_a_table_that_requires_a_partition_filter(fake_bq_client):
    with pytest.raises(ShapeRefusedError) as refused:
        make_adapter(fake_bq_client).json_shape_statement(
            "test-proj.logs.requests", _column(), map_parents=[], **_ARGS
        )
    assert refused.value.reason_code == "partition_filter_required"


def _statement(name: str, **kwargs):
    build = getattr(json_shape_dialects, f"{name}_statement")
    kwargs = {"map_parents": [], "depth": 6, "key_cap": 100, "limit": 4008} | kwargs
    if name == "postgres":
        kwargs.setdefault("checked", True)
    elif name != "clickhouse":
        kwargs.setdefault("native", False)
    return build("the_source", "the_column", **kwargs)


DIALECTS = ("snowflake", "databricks", "postgres", "redshift", "clickhouse", "trino")


@pytest.mark.parametrize("name", DIALECTS)
def test_every_dialect_is_one_select_that_holds_no_key(name):
    parent = json_shape.encode_path(["k'); DROP"])
    for depth in (1, 12):
        sql = _statement(name, depth=depth, map_parents=[parent])
        assert_select_only(sql, dialect=name)
        assert "DROP" not in sql
        assert hashlib.sha256(parent.encode()).hexdigest() in sql


@pytest.mark.parametrize("name", DIALECTS)
def test_a_statement_grows_with_the_depth_and_no_faster(name):
    """A level that names the one before it twice doubles the plan at every level."""

    sizes = [len(_statement(name, depth=d)) for d in (4, 8, 12)]
    assert sizes[2] - sizes[1] <= 1.1 * (sizes[1] - sizes[0]) + 20


@pytest.mark.parametrize("name", DIALECTS)
def test_the_source_is_read_once(name):
    # A second read of a sample would be a second sample, and of a table a second bill.
    assert _statement(name).count("the_source") == 1


def _adapters(request) -> dict:
    from adapters import (
        test_connect_clickhouse,
        test_connect_databricks,
        test_connect_postgres,
        test_connect_redshift,
        test_connect_snowflake,
        test_connect_trino,
    )

    return {
        "snowflake": (test_connect_snowflake, "fake_sf_connection"),
        "databricks": (test_connect_databricks, "fake_databricks"),
        "postgres": (test_connect_postgres, "fake_pg_connection"),
        "redshift": (test_connect_redshift, "fake_redshift_connection"),
        "clickhouse": (test_connect_clickhouse, "fake_clickhouse_connection"),
        "trino": (test_connect_trino, "fake_trino_connection"),
    }


@pytest.fixture
def adapter_of(request):
    """The adapter of a connector over its standard fake, and its customers table."""

    def build(name: str, **options):
        module, fixture = _adapters(request)[name]
        adapter = module.make_adapter(request.getfixturevalue(fixture), **options)
        table = next(
            o.identifier
            for o in adapter.list_objects()
            if o.identifier.lower().endswith("customers")
        )
        return adapter, table

    return build


@pytest.mark.parametrize("name", DIALECTS)
def test_each_adapter_quotes_the_relation_and_the_column(name, adapter_of):
    adapter, table = adapter_of(name)
    if name == "postgres":
        adapter._server_version_num = lambda: 160000
    column = _column("odd name", "text" if name == "postgres" else "VARCHAR")
    built = adapter.json_shape_statement(table, column, map_parents=[], **_SHALLOW)
    quote = "`" if name == "databricks" else '"'
    assert adapter._quote(table) in built.sql
    assert f"{quote}odd name{quote}" in built.sql
    assert built.sample_percent is None
    assert_select_only(built.sql, dialect=name)


@pytest.mark.parametrize(
    ("name", "target", "clause"),
    [
        ("snowflake", "SnowflakeTarget", "SAMPLE SYSTEM (0.02) SEED (0)"),
        ("databricks", "DatabricksTarget", "PERCENT)"),
        ("postgres", "PostgresTarget", "TABLESAMPLE SYSTEM (0.02)"),
        ("trino", "TrinoTarget", "TABLESAMPLE BERNOULLI ("),
    ],
)
def test_a_table_over_the_profile_threshold_is_sampled(
    name, target, clause, adapter_of
):
    from exmergo_dex_core import config

    options = {"max_full_profile_bytes": 1_000_000}
    if name in ("snowflake", "databricks"):
        options["warehouse"] = "DEX_WH" if name == "snowflake" else "fake-wh"
    adapter, table = adapter_of(name, target=getattr(config, target)(**options))
    if name == "postgres":
        adapter._server_version_num = lambda: 170000
    if name == "databricks":
        # The catalog holds no size, so a probe learns it.
        assert adapter.json_shape_probe_estimate(table) > 0
        adapter.json_shape_probe(table)
        assert adapter.json_shape_probe_estimate(table) == 0
    built = adapter.json_shape_statement(
        table, _column(data_type="VARCHAR"), map_parents=[], **_SHALLOW
    )
    assert clause in built.sql
    assert 0 < built.sample_percent < 100


def test_clickhouse_says_when_it_cannot_sample(adapter_of):
    from exmergo_dex_core.config import ClickHouseTarget

    adapter, table = adapter_of(
        "clickhouse", target=ClickHouseTarget(max_full_profile_bytes=1)
    )
    built = adapter.json_shape_statement(
        table, _column(data_type="String"), map_parents=[], **_SHALLOW
    )
    if built.sample_percent is None:
        assert "no sampling key" in built.notes[0]
    else:
        assert " SAMPLE " in built.sql


def test_postgres_before_16_refuses_text_and_reads_jsonb(adapter_of):
    adapter, table = adapter_of("postgres")
    adapter._server_version_num = lambda: 150008
    with pytest.raises(ShapeRefusedError) as refused:
        adapter.json_shape_statement(
            table, _column(data_type="text"), map_parents=[], **_SHALLOW
        )
    assert refused.value.reason_code == "engine_version_unsupported"
    built = adapter.json_shape_statement(
        table, _column("payload", "jsonb"), map_parents=[], **_SHALLOW
    )
    assert "pg_input_is_valid" not in built.sql


def test_redshift_refuses_a_depth_it_cannot_plan(adapter_of):
    adapter, table = adapter_of("redshift")
    deepest = json_shape_dialects.REDSHIFT_MAX_DEPTH
    options = {"map_parents": [], "key_cap": 100, "limit": 4008}
    column = _column(data_type="super")
    assert adapter.json_shape_statement(table, column, depth=deepest, **options).sql
    with pytest.raises(ShapeRefusedError) as refused:
        adapter.json_shape_statement(table, column, depth=deepest + 1, **options)
    assert refused.value.reason_code == "depth_unsupported"


@pytest.mark.parametrize(
    ("name", "data_type", "kind"),
    [
        ("snowflake", "TEXT", "text"),
        ("snowflake", "VARIANT", "native"),
        ("snowflake", "OBJECT", "native"),
        ("snowflake", "ARRAY", "native"),
        ("snowflake", "FIXED", None),
        ("databricks", "string", "text"),
        ("databricks", "variant", "native"),
        ("databricks", "array<variant>", None),
        ("redshift", "character varying(256)", "text"),
        ("redshift", "super", "native"),
        ("redshift", "integer", None),
        ("clickhouse", "Nullable(String)", "text"),
        ("clickhouse", "LowCardinality(Nullable(String))", "text"),
        ("clickhouse", "JSON", "native"),
        ("clickhouse", "JSON(max_dynamic_paths=8)", "native"),
        ("clickhouse", "Array(String)", None),
    ],
)
def test_each_connector_knows_its_own_json_types(name, data_type, kind, adapter_of):
    adapter, _table = adapter_of(name)
    assert adapter.json_column_kind(data_type) == kind


@pytest.mark.parametrize("name", DIALECTS)
def test_a_read_is_quoted_and_capped_at_the_price_of_a_walk(name, adapter_of):
    """A scan's price would cap the statement at a hundredth of what it takes."""

    adapter, table = adapter_of(name)
    if name == "postgres":
        adapter._server_version_num = lambda: 160000
    if name == "databricks":
        adapter.json_shape_probe(table)
    column = _column(data_type="VARCHAR")
    sql = adapter.json_shape_statement(table, column, map_parents=[], **_SHALLOW).sql
    meta, _columns = adapter.table_metadata(table)
    rows, size = meta.row_count, meta.byte_size
    if name == "trino":  # The catalog gives neither, and the free plan does.
        rows, size = adapter._planned_rows.get(table), adapter._scan_bytes[table]
    price = json_shape.walk_seconds(name, rows, size)
    assert adapter._walk_seconds[sql] == price
    assert adapter.query_estimate(sql) >= price


def test_the_price_of_a_walk():
    price = json_shape.walk_seconds
    least, rate = json_shape._WALK_RATES["postgres"]
    assert price("postgres", 0, 0) == price("postgres", 10, None) == least
    assert price("postgres", 100 * rate, 1) == 100
    assert price("postgres", 100 * rate, 1, 10.0) == 10
    # Few rows of large documents are priced by what they weigh.
    assert price("postgres", 5, 1024 * 100 * rate) == 100
    # A view has no size, and a quote of nothing would cap it at one second.
    assert price("postgres", None, None) == 60
    assert price("databricks", None, None, unsized=0.0) == 3


@pytest.mark.parametrize("name", ["redshift", "trino"])
def test_a_newline_excuses_every_identifier_but_an_email(name):
    """``$`` matches before a final newline there, so `12\\n` would read as a number.
    An email that holds a newline is still one, and its key is still a value."""

    sql = _statement(name)
    email = f"'^{json_shape._EMAIL}$'"
    others = f"'^({json_shape._IDENTIFIERS})$'"
    assert email in sql
    assert f"'{json_shape.IDENTIFIER_KEY}'" not in sql
    for at in range(len(sql)):
        if sql.startswith(others, at):
            assert "10)) = 0" in sql[at : at + len(others) + 45]
        if sql.startswith(email, at):
            assert "10)) = 0" not in sql[at : at + len(email) + 45]


def test_redshift_never_writes_an_object_out_to_see_if_it_is_empty():
    # The text of one over the VARCHAR limit fails the statement.
    assert "JSON_SERIALIZE" not in _statement("redshift")


def test_databricks_says_when_a_size_could_not_be_learned(adapter_of, fake_databricks):
    fake_databricks.connection.detail_error = RuntimeError("refused")
    adapter, table = adapter_of("databricks")
    column = _column(data_type="STRING")
    built = adapter.json_shape_statement(table, column, map_parents=[], **_SHALLOW)
    assert built.notes == ()
    adapter.json_shape_probe(table)
    built = adapter.json_shape_statement(table, column, map_parents=[], **_SHALLOW)
    assert len(built.notes) == 1
    assert "sampling is not applied" in built.notes[0]


def test_live_motherduck_reads_duckdbs_statement_at_its_own_price(tmp_path):
    import duckdb
    from adapters.test_connect_motherduck import DATABASE, _adapter

    path = tmp_path / f"{DATABASE}.duckdb"
    with duckdb.connect(str(path)) as connection:
        connection.execute("CREATE SCHEMA shop")
        connection.execute("CREATE TABLE shop.raw_log AS SELECT '{}' AS email")
    adapter, _recorder = _adapter(path)
    table = adapter.list_objects()[0].identifier
    built = adapter.json_shape_statement(
        table, _column(data_type="VARCHAR"), map_parents=[], **_SHALLOW
    )
    plain = DuckDBAdapter.json_shape_statement(
        adapter, table, _column(data_type="VARCHAR"), map_parents=[], **_SHALLOW
    )
    assert built == plain
    assert adapter.query_estimate(built.sql) == 2.0


@pytest.mark.parametrize(
    "segments", [[], ["ka"], ["k", "e", "m"], ["k3:kx", "ké\x00", "k1:e"]]
)
def test_a_path_survives_its_encoding(segments):
    assert json_shape.decode_path(json_shape.encode_path(segments)) == tuple(segments)


@pytest.mark.parametrize(
    ("data_type", "text", "native"),
    [
        ("VARCHAR", True, False),
        ("VARCHAR(20)", True, False),
        ("STRING", True, False),
        ("JSON", False, True),
        ("ARRAY<JSON>", False, False),
        ("ARRAY<STRING>", False, False),
        ("VARCHAR[]", False, False),
        ("VARCHAR(20)[]", False, False),
        ("ENUM('TEXT')", False, False),
        ("INTEGER", False, False),
    ],
)
def test_column_types(data_type, text, native):
    assert is_plain_text_type(data_type) is text
    assert is_json_type(data_type) is native


def test_a_bigquery_quote_is_the_whole_mebibytes_it_bills(fake_bq_client):
    """A budget equal to the quote has to be one the server accepts, and the server
    holds ``maximum_bytes_billed`` to bytes rounded up to a MiB."""

    mib = 1024 * 1024
    adapter = make_adapter(fake_bq_client)
    fake_bq_client.tables[CUSTOMERS].num_bytes = 37 * mib + 1
    sql = "SELECT COUNT(*) FROM `test-proj`.`shop`.`customers`"
    assert adapter.query_estimate(sql) == 38 * mib
