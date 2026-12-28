"""The statements behind `explore shape`: read-only, quoted, and with nothing a
column supplied written into them."""

from __future__ import annotations

import pytest
from adapters.test_connect_bigquery import make_adapter

from exmergo_dex_core.adapters import json_shape
from exmergo_dex_core.adapters.base import (
    ColumnMeta,
    is_json_type,
    is_plain_text_type,
)
from exmergo_dex_core.adapters.duckdb import DuckDBAdapter
from exmergo_dex_core.adapters.motherduck import MotherDuckAdapter
from exmergo_dex_core.config import BigQueryTarget
from exmergo_dex_core.errors import ShapeRefusedError
from exmergo_dex_core.guards.sql_guard import assert_select_only

CUSTOMERS = "test-proj.shop.customers"
_ARGS = {"depth": 12, "key_cap": 100, "limit": 4008}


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


def test_live_motherduck_does_not_inherit_the_unpriced_statement():
    assert callable(DuckDBAdapter.json_shape_statement)
    assert MotherDuckAdapter.json_shape_statement is None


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
