"""`explore lineage --columns` and `--column` (#1768): columns read from compiled SQL.

The tracer is a pure function of a graph and the SQL in it, so most of this hands
it one model at a time. What it claims is then held to DuckDB: a column dropped
from an input has to break the model exactly where the tracer said the model
names it.
"""

from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

pytest.importorskip("sqlglot")

from exmergo_dex_core.cli import main
from exmergo_dex_core.explore import column_lineage as tracing
from exmergo_dex_core.explore import lineage as lineage_mod
from exmergo_dex_core.explore.lineage import compose
from exmergo_dex_core.explore.lineage_select import LineageSelectorError

DIALECTS = (
    "duckdb",
    "bigquery",
    "snowflake",
    "databricks",
    "postgres",
    "redshift",
    "clickhouse",
    "trino",
)
ORDERS = ["id", "customer_id", "amount", "fx", "ccy", "status", "ts"]
RATES = ["ccy", "rate"]
KNOWN = {"source.shop.raw.orders": ORDERS, "source.shop.raw.rates": RATES}


def _read(sql: str, dialect: str = "duckdb", known: dict | None = None):
    """The model reading ``raw.orders`` and ``raw.rates`` with this SQL."""

    nodes = {
        uid: SimpleNamespace(
            kind="source",
            name=uid.rsplit(".", 1)[-1],
            materialization=None,
            raw={"relation_name": f"db.raw.{uid.rsplit('.', 1)[-1]}"},
        )
        for uid in KNOWN
    }
    nodes["m"] = SimpleNamespace(
        kind="model",
        name="m",
        materialization="table",
        raw={"relation_name": "db.dev.m", "compiled_code": sql},
    )
    tracer = tracing.Tracer(
        nodes, {"m": list(KNOWN)}, adapter=dialect, profiles=known or {}
    )
    tracer.read(["m"])
    return tracer.models["m"]


def _names(reads) -> set[str]:
    return {f"{r.node.rsplit('.', 1)[-1]}.{r.column}".lower() for r in reads}


def _values(sql: str, dialect: str = "duckdb", known: dict | None = None) -> dict:
    model = _read(sql, dialect, known)
    assert model.problems() == [], model.problems()
    return {key.lower(): _names(reads) for key, reads in model.values.items()}


def _codes(sql: str, dialect: str = "duckdb", known: dict | None = None) -> set:
    return {code for _, _, code in _read(sql, dialect, known).problems()}


# --- what the issue asks for -----------------------------------------------


@pytest.mark.parametrize("dialect", DIALECTS)
def test_an_alias_is_one_edge_and_an_expression_one_per_column_read(dialect):
    assert _values("select amount as order_total from db.raw.orders", dialect) == {
        "order_total": {"orders.amount"}
    }
    assert _values("select amount * fx as total from db.raw.orders", dialect) == {
        "total": {"orders.amount", "orders.fx"}
    }


@pytest.mark.parametrize("dialect", DIALECTS)
def test_a_star_through_a_cte_is_the_parents_columns_or_indeterminate(dialect):
    sql = "with s as (select * from db.raw.rates) select * from s"
    stored = {
        uid: [c.upper() if dialect == "snowflake" else c for c in columns]
        for uid, columns in KNOWN.items()
    }
    assert _values(sql, dialect, stored) == {
        "ccy": {"rates.ccy"},
        "rate": {"rates.rate"},
    }
    unknown = _read(sql, dialect)
    assert unknown.problems() == [(None, "value", "star_columns_unknown")]
    assert unknown.values == {} and unknown.status == "indeterminate"


@pytest.mark.parametrize("dialect", DIALECTS)
def test_a_model_over_a_recursive_cte_is_indeterminate(dialect):
    sql = (
        "with recursive t as (select id from db.raw.orders union all "
        "select t.id + 1 as id from t) select id from t"
    )
    model = _read(sql, dialect)
    assert model.problems() == [(None, "value", "recursive_cte")]
    assert not model.values


def test_with_recursive_over_a_cte_that_does_not_recurse_is_traced():
    sql = "with recursive t as (select id from db.raw.orders) select id from t"
    assert _values(sql) == {"id": {"orders.id"}}


# --- names -----------------------------------------------------------------


def test_a_named_column_through_an_unknown_star_has_one_place_to_come_from():
    sql = "with s as (select * from db.raw.orders) select id, amount + 1 as a from s"
    assert _values(sql) == {"id": {"orders.id"}, "a": {"orders.amount"}}


def test_an_unqualified_name_over_a_join_needs_the_columns_of_its_inputs():
    sql = "select rate from db.raw.orders o join db.raw.rates r on o.ccy = r.ccy"
    assert _codes(sql) == {"ambiguous_column"}
    # One input known not to hold it leaves the other; so does one that does.
    for uid in KNOWN:
        assert _values(sql, known={uid: KNOWN[uid]}) == {"rate": {"rates.rate"}}


def test_an_output_is_traced_whole_or_not_at_all():
    model = _read(
        "select o.amount * rate as total, o.id from db.raw.orders o "
        "join db.raw.rates r on o.ccy = r.ccy"
    )
    assert model.problems() == [("total", "value", "ambiguous_column")]
    assert {k: _names(v) for k, v in model.values.items()} == {"id": {"orders.id"}}
    assert model.status == "partial"


@pytest.mark.parametrize(
    ("join", "expected"),
    [
        ("join", {"orders.ccy"}),
        ("left join", {"orders.ccy"}),
        ("right join", {"rates.ccy"}),
        ("full join", {"orders.ccy", "rates.ccy"}),
    ],
)
def test_a_using_column_is_the_side_the_join_takes_it_from(join, expected):
    sql = f"select ccy from db.raw.orders {join} db.raw.rates using (ccy)"  # noqa: S608
    assert _values(sql, known=KNOWN) == {"ccy": expected}
    assert _names(_read(sql, known=KNOWN).rows) == {"orders.ccy", "rates.ccy"}


def test_another_alias_is_read_where_the_dialect_reads_it():
    sql = "select amount + 1 as b, b * 2 as c from db.raw.orders"
    stored = {k: [c.upper() for c in v] for k, v in KNOWN.items()}
    assert _values(sql, "snowflake", stored)["c"] == {"orders.amount"}
    # Not known to lack `b`, the source could hold it: two readings, no guess.
    assert _codes(sql, "snowflake") == {"ambiguous_column"}
    # BigQuery has no such reading, so `b` is a column of the table.
    assert _values(sql, "bigquery")["c"] == {"orders.b"}


def test_an_alias_named_as_its_own_column_reads_the_column():
    sql = "select amount * 2 as amount, amount + 1 as next from db.raw.orders"
    assert _values(sql, known=KNOWN) == {
        "amount": {"orders.amount"},
        "next": {"orders.amount"},
    }


def test_a_long_chain_of_aliases_is_read_once_each():
    chain = ", ".join(f"a{i} + a{max(i - 1, 0)} as a{i + 1}" for i in range(60))
    sql = f"select amount as a0, {chain} from db.raw.orders"  # noqa: S608
    assert _values(sql, known=KNOWN)["a60"] == {"orders.amount"}


def test_case_is_compared_as_the_dialect_compares_it():
    sql = "with s as (select ID, Amount from db.raw.orders) select id, AMOUNT from s"
    for dialect in ("duckdb", "bigquery", "snowflake", "databricks", "postgres"):
        assert _values(sql, dialect) == {
            "id": {"orders.id"},
            "amount": {"orders.amount"},
        }
    assert _codes(sql, "clickhouse") == {"unresolved_column"}
    quoted = 'select "Id" as a, id as b from db.raw.orders'
    model = _read(quoted, "postgres")
    assert {r.column for reads in model.values.values() for r in reads} == {"Id", "id"}


def test_a_correlated_subquery_reads_the_outer_query():
    model = _read(
        "select (select max(rate) from db.raw.rates where ccy = o.ccy) as best "
        "from db.raw.orders o",
        known=KNOWN,
    )
    assert _names(model.values["best"]) == {"rates.rate"}
    assert _names(model.rows) == {"rates.ccy", "orders.ccy"}


def test_a_subquery_sees_its_neighbour_only_where_the_dialect_lets_it():
    sql = "select s.y from db.raw.orders o, (select o.ccy as y from db.raw.rates) s"
    assert _values(sql, "duckdb") == {"y": {"orders.ccy"}}
    # Elsewhere `o` is out of scope, so it is a struct column of the table read.
    assert _values(sql, "bigquery") == {"y": {"rates.o"}}


def test_a_word_that_may_be_a_unit_is_never_read_as_a_column():
    sql = "select some_function(ts, week) as w from db.raw.orders"
    assert _codes(sql, "bigquery") == {"ambiguous_column"}
    assert _values(sql, "bigquery", KNOWN) == {"w": {"orders.ts"}}


# --- stars, sets and relations ---------------------------------------------


def test_star_modifiers():
    model = _read(
        "select * except (status, fx, ts, ccy) replace (amount * fx as amount) "
        "from db.raw.orders",
        "bigquery",
        KNOWN,
    )
    assert {k: _names(v) for k, v in model.values.items()} == {
        "id": {"orders.id"},
        "customer_id": {"orders.customer_id"},
        "amount": {"orders.amount", "orders.fx"},
    }
    # Excluded by name, so dropping it breaks the model.
    assert "orders.status" in _names(model.other)
    renamed = _values("select * rename (rate as r) from db.raw.rates", known=KNOWN)
    assert renamed == {"ccy": {"rates.ccy"}, "r": {"rates.rate"}}


def test_a_union_pairs_columns_by_position_named_or_not():
    sql = (
        "select id, amount as v from db.raw.orders union all "
        "select ccy, rate + 1 from db.raw.rates"
    )
    assert _values(sql) == {
        "id": {"orders.id", "rates.ccy"},
        "v": {"orders.amount", "rates.rate"},
    }
    model = _read(sql.replace("union all", "except"))
    assert _names(model.values["v"]) == {"orders.amount"}
    assert _names(model.rows) == {
        "orders.id",
        "orders.amount",
        "rates.ccy",
        "rates.rate",
    }


def test_a_column_list_renames_by_position():
    sql = "with t (a, b) as (select id, amount + 1 from db.raw.orders) select b from t"
    assert _values(sql) == {"b": {"orders.amount"}}


@pytest.mark.parametrize(
    ("dialect", "sql"),
    [
        (
            "bigquery",
            "select i.sku as x from db.raw.orders o, unnest(o.items) as i",
        ),
        ("bigquery", "select i.sku as x from db.raw.orders o, o.items as i"),
        (
            "snowflake",
            "select f.value:sku::string as x from db.raw.orders o, "
            "lateral flatten(input => o.items) f",
        ),
        (
            "snowflake",
            "select f.value as x from db.raw.orders o, table(flatten(o.items)) f",
        ),
        (
            "databricks",
            "select i as x from db.raw.orders lateral view explode(items) t as i",
        ),
        ("duckdb", "select t.i as x from db.raw.orders o, unnest(o.items) t(i)"),
        (
            "trino",
            "select t.i as x from db.raw.orders o cross join unnest(o.items) as t (i)",
        ),
        ("clickhouse", "select i as x from db.raw.orders array join items as i"),
    ],
)
def test_an_unnested_array_reads_the_array(dialect, sql):
    model = _read(sql, dialect, None)
    assert model.problems() == []
    assert {k.lower(): _names(v) for k, v in model.values.items()} == {
        "x": {"orders.items"}
    }
    # As many rows as elements.
    assert _names(model.rows) == {"orders.items"}


def test_a_field_of_a_struct_reads_the_struct_column():
    sql = "select payload.customer.id as c, o.payload.total from db.raw.orders o"
    assert _values(sql, "bigquery") == {
        "c": {"orders.payload"},
        "total": {"orders.payload"},
    }


def test_a_whole_row_is_every_column_where_they_are_known():
    sql = "select to_json_string(r) as j from db.raw.rates r"
    assert _values(sql, "bigquery", KNOWN) == {"j": {"rates.ccy", "rates.rate"}}
    assert _codes(sql, "bigquery") == {"whole_row"}


def test_a_scalar_with_is_an_expression_and_not_a_column():
    sql = "with 5 as n select n + amount as total from db.raw.orders"
    assert _values(sql, "clickhouse", KNOWN) == {"total": {"orders.amount"}}


# --- rows, and names with no use found --------------------------------------


def test_what_decides_rows_is_kept_apart_from_what_feeds_a_value():
    model = _read(
        "select o.id, sum(o.amount) as total, count(*) as n from db.raw.orders o "
        "join db.raw.rates r on o.ccy = r.ccy where o.status = 'paid' "
        "group by 1 having max(o.fx) > 0 order by max(o.ts)"
    )
    assert {k: _names(v) for k, v in model.values.items()} == {
        "id": {"orders.id"},
        "total": {"orders.amount"},
        "n": set(),
    }
    assert _names(model.rows) == {
        "orders.ccy",
        "rates.ccy",
        "orders.status",
        "orders.id",
        "orders.fx",
        "orders.ts",
    }
    assert model.status == "traced"


def test_a_filter_on_a_computed_column_reads_what_it_is_computed_from():
    sql = (
        "select id from (select id, row_number() over w as rn from db.raw.orders "
        "window w as (partition by customer_id order by ts desc)) where rn = 1"
    )
    model = _read(sql)
    assert _names(model.values["id"]) == {"orders.id"}
    assert _names(model.rows) == {"orders.customer_id", "orders.ts"}


def test_a_column_named_and_never_used_is_said():
    model = _read(
        "with s as (select id, status from db.raw.orders), "
        "u as (select rate from db.raw.rates) select id from s"
    )
    assert _names(model.other) == {"orders.status", "rates.rate"}


def test_an_order_by_an_expression_over_an_alias_is_not_guessed():
    sql = "select fx as amount from db.raw.orders order by {}"
    assert _names(_read(sql.format("amount"), known=KNOWN).rows) == {"orders.fx"}
    assert _read(sql.format("amount + 1"), known=KNOWN).row_failed == {
        "ambiguous_column"
    }
    only = "select fx as total from db.raw.orders order by total + 1"
    assert _names(_read(only, known=KNOWN).rows) == {"orders.fx"}


ROWS_AS_A_WHOLE = [
    "select distinct * from db.raw.rates",
    "select * from db.raw.rates union select * from db.raw.rates",
    "select * from db.raw.rates except select ccy, 0 as rate from db.raw.rates",
    "select ccy, 0 as rate from db.raw.rates intersect select * from db.raw.rates",
]


@pytest.mark.parametrize("inner", ROWS_AS_A_WHOLE)
def test_comparing_whole_rows_reads_every_column_for_the_rows(inner):
    sql = f"with s as ({inner}) select ccy from s"  # noqa: S608
    assert _names(_read(sql, known=KNOWN).rows) == {"rates.ccy", "rates.rate"}
    # With the columns unknown, that is said rather than left out.
    assert "star_columns_unknown" in _read(sql).row_failed


def test_union_all_and_distinct_on_compare_no_more_than_they_say():
    both = "select * from db.raw.rates union all select * from db.raw.rates"
    assert not _read(f"with s as ({both}) select ccy from s", known=KNOWN).rows  # noqa: S608
    model = _read("select distinct on (ccy) ccy, rate from db.raw.rates", known=KNOWN)
    assert _names(model.rows) == {"rates.ccy"}


@pytest.mark.parametrize("order", ["rate", "2", "rate + 1"])
def test_an_order_by_on_a_union_reads_its_outputs(order):
    both = "select * from db.raw.rates union all select * from db.raw.rates"
    for inner in (both, f"({both})"):
        sql = f"with s as ({inner} order by {order} limit 1) select ccy from s"  # noqa: S608
        model = _read(sql, known=KNOWN)
        assert _names(model.rows) == {"rates.rate"}, inner
        assert _names(model.values["ccy"]) == {"rates.ccy"}


@pytest.mark.parametrize("dialect", ["duckdb", "databricks"])
def test_order_by_all_reads_every_output(dialect):
    one = "select ccy, rate from db.raw.rates"
    for inner in (one, f"{one} union all {one}"):
        sql = f"with s as ({inner} order by all limit 1) select ccy from s"  # noqa: S608
        assert _names(_read(sql, dialect).rows) == {"rates.ccy", "rates.rate"}


def test_an_ordered_query_in_parentheses_keeps_the_outputs_it_names():
    model = _read("(select id as x, * from db.raw.orders) order by x")
    assert _names(model.values["x"]) == {"orders.id"}
    assert _names(model.rows) == {"orders.id"}
    assert model.problems() == [(None, "value", "star_columns_unknown")]


def test_the_right_side_of_except_is_never_a_value():
    model = _read(
        "select (select id from db.raw.orders except select amount from "
        "db.raw.orders) as x"
    )
    assert _names(model.values["x"]) == {"orders.id"}
    assert _names(model.rows) == {"orders.id", "orders.amount"}


def test_a_window_built_on_another_reads_both():
    windows = "window w1 as (partition by amount), w2 as (w1 order by id)"
    sql = f"select row_number() over w2 as rn from db.raw.orders {windows}"  # noqa: S608
    assert _values(sql) == {"rn": {"orders.amount", "orders.id"}}


def test_a_relation_is_compared_as_the_dialect_compares_it():
    sql = 'select id from "db"."raw"."Orders"'
    assert _codes(sql, "postgres") == {"relation_not_a_parent"}
    assert _values(sql, "duckdb") == {"id": {"orders.id"}}
    assert _codes("select id from db.raw.Orders", "bigquery") == {
        "relation_not_a_parent"
    }
    assert _values("select id from DB.Raw.ORDERS", "postgres") == {"id": {"orders.id"}}


def test_exists_reads_its_condition_and_not_its_list():
    model = _read(
        "select id from db.raw.orders o where exists "
        "(select * from db.raw.rates r where r.ccy = o.ccy)"
    )
    assert model.problems() == []
    assert _names(model.rows) == {"rates.ccy", "orders.ccy"}


# --- the model's own relation ----------------------------------------------


def test_an_incremental_filter_on_the_models_own_rows_is_no_edge():
    model = _read(
        "select id, ts from db.raw.orders where ts > (select max(ts) from db.dev.m)",
        known=KNOWN,
    )
    assert model.problems() == []
    assert _names(model.rows) == {"orders.ts"}


def test_a_value_from_the_models_own_rows_is_what_that_output_reads():
    held = "select id, amount from db.raw.orders union all select id, amount from "
    assert _values(held + "db.dev.m") == {
        "id": {"orders.id"},
        "amount": {"orders.amount"},
    }
    gone = (
        "select o.id, m.gone as g from db.raw.orders o "
        "left join db.dev.m m on o.id = m.id"
    )
    assert _codes(gone) == {"self_reference"}


# --- what is never traced --------------------------------------------------


@pytest.mark.parametrize(
    ("sql", "code"),
    [
        (
            "select * from db.raw.orders pivot (sum(amount) for status in ('a'))",
            "pivot",
        ),
        ("select max(columns(*)) from db.raw.orders", "star_transform"),
        ("select count(*) from db.raw.orders", "unnamed_output"),
        ("select a from read_csv('secret.csv')", "table_function"),
        ("select a from db.elsewhere.other", "relation_not_a_parent"),
        ("select id from raw.orders", "relation_not_a_parent"),
        ("select [x for x in items] as l from db.raw.orders", "unsupported_sql"),
        ("select amount, id as amount from db.raw.orders", "ambiguous_column"),
        ("select z.a from (select 1 as b) z", "unresolved_column"),
        ("create table x as select 1", "unsupported_sql"),
        ("select 1; select 2", "unsupported_sql"),
        ("select 'secret", "unparsed"),
        ("", "not_compiled"),
    ],
)
def test_every_refusal_has_its_reason(sql, code):
    model = _read(sql, known=KNOWN)
    assert {c for _, _, c in model.problems()} == {code}
    assert model.values == {} and model.status == "indeterminate"


def test_an_adapter_no_dialect_reads_is_said():
    assert _codes("select 1 as a", "fancydb") == {"dialect_unknown"}
    assert _codes("select 1 as a", "") == {"dialect_unknown"}


def test_the_parser_never_prints_the_sql_it_warns_about(caplog, capfd):
    _read("select 1 as a; alter session set secret_word = 'x'", "snowflake")
    assert "secret_word" not in caplog.text
    assert "secret_word" not in "".join(capfd.readouterr())


def test_the_parser_stays_quiet_until_the_last_reader_is_done():
    import logging

    logger = logging.getLogger("sqlglot")
    assert not logger.disabled
    first, second = tracing._quiet(), tracing._quiet()
    first.__enter__()
    second.__enter__()
    first.__exit__(None, None, None)
    assert logger.disabled
    second.__exit__(None, None, None)
    assert not logger.disabled


def test_a_fault_in_one_model_is_that_models_problem(monkeypatch):
    def broken(*_args, **_kwargs):
        raise RuntimeError("db.raw.orders")

    monkeypatch.setattr(tracing._Model, "query", broken)
    assert _codes("select id from db.raw.orders") == {"unsupported_sql"}


# --- held to DuckDB ----------------------------------------------------------

QUERIES = [
    "select id, amount * fx as total from db.raw.orders where status = 'paid'",
    "with s as (select * from db.raw.orders) select id, amount from s order by ts",
    "select o.*, rate from db.raw.orders o left join db.raw.rates using (ccy)",
    "select * exclude (status) replace (amount + 1 as amount) from db.raw.orders",
    "select customer_id, sum(amount) as a, count(*) as n from db.raw.orders "
    "group by all",
    "select id from db.raw.orders window w as (partition by customer_id order by ts) "
    "qualify row_number() over w = 1",
    "select id, amount from db.raw.orders union all select 1, rate from db.raw.rates",
    "select id from db.raw.orders o where ccy in (select r.ccy from db.raw.rates r "
    "where r.rate > o.fx)",
    "with a as (select id, status from db.raw.orders) select id from a",
    "select id, (select max(rate) from db.raw.rates r where r.ccy = o.ccy) as m "
    "from db.raw.orders o semi join db.raw.rates z on z.ccy = o.ccy",
    "select o.id, l.top from db.raw.orders o, lateral (select max(rate) as top from "
    "db.raw.rates r where r.ccy = o.ccy) l",
]


@pytest.mark.parametrize("sql", QUERIES)
def test_dropping_a_column_breaks_the_model_exactly_where_it_is_claimed(sql):
    duckdb = pytest.importorskip("duckdb")
    model = _read(sql, known=KNOWN)
    assert model.problems() == []
    claimed = _names(model.rows | model.other).union(
        *(_names(reads) for reads in model.values.values())
    )

    def outputs(without: str | None):
        connection = duckdb.connect()
        connection.execute("attach ':memory:' as db; create schema db.raw")
        for uid, columns in KNOWN.items():
            table = uid.rsplit(".", 1)[-1]
            kept = [c for c in columns if f"{table}.{c}" != without]
            types = ", ".join(
                f"{c} {'varchar' if c in ('ccy', 'status') else 'integer'}"
                for c in kept
            )
            connection.execute(f"create table db.raw.{table} ({types})")
        try:
            return [row[0] for row in connection.execute(f"describe {sql}").fetchall()]
        except duckdb.Error:
            return None
        finally:
            connection.close()

    base = outputs(None)
    assert base == list(model.outputs)
    breaks = {
        f"{uid.rsplit('.', 1)[-1]}.{column}"
        for uid, columns in KNOWN.items()
        for column in columns
        if outputs(f"{uid.rsplit('.', 1)[-1]}.{column}") != base
    }
    assert claimed == breaks


# --- the envelope ------------------------------------------------------------


def _node(name: str, parents: list[str], sql: str | None, **extra) -> tuple[str, dict]:
    version = extra.get("version")
    uid = f"model.shop.{name}" + (f".v{version}" if version is not None else "")
    stem = name if version is None else f"{name}_v{version}"
    return uid, {
        "unique_id": uid,
        "resource_type": "model",
        "name": name,
        "alias": stem,
        "package_name": "shop",
        "original_file_path": f"models/{stem}.sql",
        "relation_name": f'"db"."dev"."{stem}"',
        "compiled_code": sql,
        "config": {"materialized": "table"},
        "depends_on": {"nodes": parents},
        **extra,
    }


def _manifest() -> dict:
    raw = "source.shop.raw.orders"
    return {
        "metadata": {"project_name": "shop", "adapter_type": "duckdb"},
        "nodes": dict(
            [
                _node(
                    "stg_orders",
                    [raw],
                    "select id as order_id, amount, ccy, status from db.raw.orders",
                ),
                _node(
                    "paid",
                    ["model.shop.stg_orders"],
                    "select order_id, amount, ccy from db.dev.stg_orders "
                    "where status = 'paid'",
                    config={"materialized": "ephemeral"},
                    relation_name=None,
                ),
                _node(
                    "fct_orders",
                    ["model.shop.paid", "seed.shop.fx"],
                    "with __dbt__cte__paid as (select order_id, amount, ccy from "
                    "db.dev.stg_orders where status = 'paid') select p.order_id, "
                    "p.amount * fx.rate as total, 1 as one from __dbt__cte__paid p "
                    'join "db"."dev"."fx" fx on p.ccy = fx.ccy',
                ),
                _node("dim", [raw], "select id, name from db.raw.orders", version=1),
                _node("dim", [raw], "select id, city from db.raw.orders", version=2),
                _node(
                    "rpt",
                    ["model.shop.dim.v2", "model.shop.fct_orders"],
                    "select * from db.dev.dim_v2 d "
                    "left join db.dev.fct_orders f on d.id = f.order_id",
                ),
                _node("landing", [raw], "select * from db.raw.orders"),
                _node(
                    "on_landing",
                    ["model.shop.landing"],
                    "select id from db.dev.landing",
                ),
                _node("later", ["model.shop.stg_orders"], None),
                (
                    "seed.shop.fx",
                    {
                        "unique_id": "seed.shop.fx",
                        "resource_type": "seed",
                        "name": "fx",
                        "package_name": "shop",
                        "original_file_path": "seeds/fx.csv",
                        "relation_name": '"db"."dev"."fx"',
                        "config": {"materialized": "seed"},
                        "depends_on": {"nodes": []},
                    },
                ),
            ]
        ),
        "sources": {
            raw: {
                "unique_id": raw,
                "resource_type": "source",
                "name": "orders",
                "source_name": "raw",
                "package_name": "shop",
                "relation_name": '"db"."raw"."orders"',
                "columns": {"only_in_yaml": {"name": "only_in_yaml"}},
            }
        },
        "semantic_models": {
            "semantic_model.shop.orders": {
                "resource_type": "semantic_model",
                "name": "orders",
                "package_name": "shop",
                "depends_on": {"nodes": ["model.shop.fct_orders"]},
            }
        },
    }


def _data(manifest: dict | None = None, **options) -> dict:
    data = compose(manifest or _manifest(), **options).data()
    jsonschema = pytest.importorskip("jsonschema")
    for schema in (lineage_mod.schema(), lineage_mod.strict_schema()):
        # The envelope adds these two after the result's own data.
        jsonschema.Draft202012Validator(schema).validate(data | {"notes": []})
    return data


def _edges(data: dict) -> dict:
    short = lambda uid: uid.split(".", 2)[2]  # noqa: E731
    return {
        (short(edge["from"]), short(edge["to"])): edge
        for edge in data["edges"]
        if edge["kind"] in ("ref", "source")
    }


def _pairs(edge: dict) -> set[tuple[str, str]]:
    return {(pair["from"], pair["to"]) for pair in edge["columns"]}


def test_columns_extend_the_manifests_edges_and_add_none():
    plain, data = _data(), _data(columns=True)
    ends = [(e["from"], e["to"], e["kind"]) for e in plain["edges"]]
    assert [(e["from"], e["to"], e["kind"]) for e in data["edges"]] == ends
    edges = _edges(data)
    # An ephemeral parent dbt wrote into the SQL stays the parent.
    assert _pairs(edges["paid", "fct_orders"]) == {
        ("order_id", "order_id"),
        ("amount", "total"),
    }
    assert edges["paid", "fct_orders"]["row_columns"] == ["ccy"]
    assert ("stg_orders", "fct_orders") not in edges
    assert _pairs(edges["fx", "fct_orders"]) == {("rate", "total")}
    assert edges["stg_orders", "paid"]["row_columns"] == ["status"]
    # The version read, and never the other one.
    assert _pairs(edges["dim.v2", "rpt"]) == {("id", "id"), ("city", "city")}
    semantic = next(e for e in data["edges"] if e["kind"] == "semantic_model")
    assert set(semantic) == {"from", "to", "kind"}


def test_nothing_changes_without_the_flags():
    data = _data()
    for key in ("completeness", "indeterminate", "elided_column_edge_count"):
        assert key not in data
    assert all(set(edge) == {"from", "to", "kind"} for edge in data["edges"])
    assert not any("column_lineage" in node for node in data["nodes"])
    assert "column" not in data["selection"]


def test_what_is_not_traced_is_listed_and_the_payload_reads_incomplete():
    result = compose(_manifest(), columns=True)
    data = result.data()
    assert data["completeness"] == "incomplete"
    assert data["indeterminate"] == [
        {
            "node": "model.shop.landing",
            "column": None,
            "reads": "value",
            "reason_code": "star_columns_unknown",
        },
        {
            "node": "model.shop.later",
            "column": None,
            "reads": "value",
            "reason_code": "not_compiled",
        },
    ]
    edges = _edges(data)
    # Not read is not "reads nothing".
    assert edges["stg_orders", "later"]["columns"] is None
    assert edges["stg_orders", "later"]["row_columns"] is None
    # A column only the YAML names backs no edge; one a reader names does.
    assert _pairs(edges["raw.orders", "landing"]) == {("id", "id")}
    warning = next(w for w in result.warnings if "could not be traced" in w)
    assert "dbt compile" in warning and "explore profile" in warning
    assert {
        "code": "column_lineage_incomplete",
        "count": 2,
        "leaves_out": True,
    } in data["warning_codes"]


def test_a_node_says_how_far_its_sql_was_read():
    nodes = {n["id"]: n["column_lineage"] for n in _data(columns=True)["nodes"]}
    assert nodes["model.shop.fct_orders"] == {
        "status": "traced",
        "output_count": 3,
        "no_input": {"count": 1, "items": ["one"]},
    }
    assert nodes["model.shop.later"]["status"] == "indeterminate"
    assert nodes["model.shop.landing"]["status"] == "partial"
    assert nodes["seed.shop.fx"] is None
    assert nodes["source.shop.raw.orders"] is None


def test_a_complete_answer_says_so():
    data = _data(columns=True, select=["+fct_orders"])
    assert data["completeness"] == "complete" and data["indeterminate"] == []
    assert data["warning_codes"] == []


def test_a_seed_is_known_by_its_header():
    manifest = _manifest()
    uid, node = _node("rates", ["seed.shop.fx"], 'select * from "db"."dev"."fx"')
    manifest["nodes"][uid] = node
    assert _data(manifest, columns=True, select=["rates+"])["completeness"] == (
        "incomplete"
    )
    data = _data(
        manifest,
        columns=True,
        select=["+rates"],
        seed_columns={"seed.shop.fx": ["ccy", "rate"]},
    )
    assert data["completeness"] == "complete"
    assert _pairs(_edges(data)["fx", "rates"]) == {("ccy", "ccy"), ("rate", "rate")}


def test_caps_bind_and_are_counted_and_full_lifts_them(monkeypatch):
    monkeypatch.setattr(lineage_mod, "COLUMN_EDGE_CAP", 1)
    monkeypatch.setattr(lineage_mod, "INDETERMINATE_CAP", 1)
    data = _data(columns=True)
    assert all(len(e.get("columns") or []) <= 1 for e in data["edges"])
    assert data["elided_column_edge_count"] > 0
    assert len(data["indeterminate"]) == 1
    assert data["elided_indeterminate_count"] == 1
    # The cut changes what is shown, never the verdict or the count.
    assert data["completeness"] == "incomplete"
    assert data["warning_codes"][0]["count"] == 2
    full = _data(columns=True, full=True)
    assert full["elided_column_edge_count"] == full["elided_indeterminate_count"] == 0


# --- one column --------------------------------------------------------------


def test_a_column_is_followed_up_to_where_it_comes_from():
    data = _data(column="fct_orders.total")
    assert data["selection"]["column"] == {
        "node": "model.shop.fct_orders",
        "name": "total",
    }
    assert data["selection"]["upstream"] == -1
    edges = _edges(data)
    assert {ends: _pairs(edge) for ends, edge in edges.items()} == {
        ("raw.orders", "stg_orders"): {("amount", "amount")},
        ("stg_orders", "paid"): {("amount", "amount")},
        ("paid", "fct_orders"): {("amount", "total")},
        ("fx", "fct_orders"): {("rate", "total")},
    }
    assert data["completeness"] == "complete"
    assert set(_edges(_data(column="fct_orders.total", upstream=1))) == {
        ("paid", "fct_orders"),
        ("fx", "fct_orders"),
    }


def test_a_column_is_followed_down_to_what_reads_it():
    data = _data(column="raw.orders.status", downstream=True)
    edges = _edges(data)
    assert _pairs(edges["raw.orders", "stg_orders"]) == {("status", "status")}
    # A filter on it ends the walk: it decides that model's rows.
    assert edges["stg_orders", "paid"]["row_columns"] == ["status"]
    assert ("paid", "fct_orders") not in edges
    # A child with no SQL to read may read it, and is never left out.
    assert edges["stg_orders", "later"]["columns"] is None
    listed = {(p["node"], p["reason_code"]) for p in data["indeterminate"]}
    assert ("model.shop.later", "not_compiled") in listed
    assert data["completeness"] == "incomplete"


def test_following_a_column_down_ends_at_the_models_and_says_so():
    result = compose(_manifest(), column="fct_orders.total", downstream=True)
    assert any("semantic models" in note for note in result.notes)
    assert all(node["kind"] == "model" for node in result.nodes)


def test_a_column_is_followed_through_a_star_nobody_knows_the_columns_of():
    data = _data(column="on_landing.id")
    assert _pairs(_edges(data)["raw.orders", "landing"]) == {("id", "id")}
    assert data["completeness"] == "complete"


def test_a_column_that_cannot_be_confirmed_is_not_read_as_unused():
    result = compose(_manifest(), column="raw.orders.typo", downstream=True)
    listed = [entry["node"] for entry in result.indeterminate]
    assert "model.shop.landing" in listed
    manifest = _manifest()
    del manifest["nodes"]["model.shop.landing"]
    del manifest["nodes"]["model.shop.on_landing"]
    alone = compose(manifest, column="raw.orders.typo", downstream=True)
    assert any("cannot tell whether it has" in note for note in alone.notes)


@pytest.mark.parametrize(
    ("options", "named"),
    [
        ({"column": "total"}, "<model>.<column>"),
        ({"column": " "}, "empty"),
        ({"column": "+fct_orders.total"}, "<model>.<column>"),
        ({"column": "nope.total"}, "matches no model"),
        ({"column": "dim.id"}, "matches 2 nodes"),
        ({"column": "fct_orders.nope"}, "it has order_id, total, one"),
        ({"column": "fct_orders.total", "select": ["rpt"]}, "--select"),
        ({"column": "fct_orders.total", "compare": ["rpt", "paid"]}, "--compare"),
    ],
)
def test_a_column_it_cannot_follow_is_refused_by_name(options, named):
    with pytest.raises(LineageSelectorError, match=named.replace("+", r"\+")):
        compose(_manifest(), **options)


# --- over `dex demo` ---------------------------------------------------------


@pytest.fixture
def demo(tmp_path: Path, capsys) -> Path:
    pytest.importorskip("duckdb")
    assert main(["--repo-root", str(tmp_path), "demo"]) == 0
    path = tmp_path / "demo_project/dbt/target/manifest.json"
    manifest = json.loads(path.read_text(encoding="utf-8"))
    # As `dbt compile` leaves it, for the one model the test follows.
    node = manifest["nodes"]["model.analytics.stg_orders"]
    source = manifest["sources"]["source.analytics.shop.orders"]["relation_name"]
    node["compiled_code"] = f"select id as order_id, 'x_literal' as l from {source}"  # noqa: S608
    path.write_text(json.dumps(manifest), encoding="utf-8")
    capsys.readouterr()
    return tmp_path


def _cli(root: Path, capsys, *argv: str) -> dict:
    main(["--repo-root", str(root), "explore", "lineage", *argv])
    return json.loads(capsys.readouterr().out)


@pytest.mark.parametrize(
    ("argv", "options"),
    [
        (("--columns",), {"columns": True}),
        (("--column", "stg_orders.order_id"), {"column": "stg_orders.order_id"}),
        (
            ("--column", "shop.orders.id", "--downstream", "1"),
            {"column": "shop.orders.id", "downstream": 1},
        ),
        (
            ("--column", "shop.orders.id", "--json-paths"),
            {"column": "shop.orders.id", "json_paths": True},
        ),
    ],
)
def test_the_cli_and_the_engine_answer_alike(demo, capsys, argv, options):
    from exmergo_dex_core.engine import DexEngine
    from exmergo_dex_core.results import to_envelope

    payload = _cli(demo, capsys, *argv)
    assert payload["status"] == "ok", payload
    engine = DexEngine.from_repo(demo)
    try:
        assert to_envelope(engine.lineage(**options)).data == payload["data"]
    finally:
        engine.close()
    edge = _edges(payload["data"])["shop.orders", "stg_orders"]
    assert _pairs(edge) == {("id", "order_id")}
    assert "x_literal" not in json.dumps(payload)
    free = _cli(demo, capsys, *argv, "--values-free")["data"]
    assert free.pop("result_mode") == "values_free"
    assert free == payload["data"]


def test_the_columns_need_the_dialect_engine_and_say_so(demo, capsys, monkeypatch):
    from exmergo_dex_core.guards import dialect

    def absent() -> None:
        raise dialect.DialectDependencyError("needs sqlglot")

    monkeypatch.setattr(dialect, "ensure_available", absent)
    assert _cli(demo, capsys)["status"] == "ok"
    for argv in (("--columns",), ("--column", "stg_orders.order_id")):
        payload = _cli(demo, capsys, *argv)
        assert payload["status"] == "error"
        assert "needs sqlglot" in payload["errors"][0]


def test_plain_lineage_never_imports_sqlglot():
    code = (
        "import sys; from exmergo_dex_core.explore.lineage import compose; "
        "compose({}); sys.exit('sqlglot' in sys.modules)"
    )
    assert subprocess.run([sys.executable, "-c", code], check=False).returncode == 0  # noqa: S603


def test_the_seed_header_is_all_that_is_read(tmp_path):
    (tmp_path / "seeds").mkdir()
    (tmp_path / "seeds/fx.csv").write_text("\ufeffccy;rate\nUSD;1\n", encoding="utf-8")
    manifest = _manifest()
    manifest["nodes"]["seed.shop.fx"]["config"]["delimiter"] = ";"
    assert lineage_mod._seed_headers(manifest, tmp_path) == {
        "seed.shop.fx": ["ccy", "rate"]
    }
    (tmp_path / "seeds/fx.csv").unlink()
    assert lineage_mod._seed_headers(manifest, tmp_path) == {}


def test_a_seed_outside_the_project_is_never_opened(tmp_path):
    (tmp_path / "secret.csv").write_text("password\n", encoding="utf-8")
    project = tmp_path / "project"
    (project / "seeds").mkdir(parents=True)
    (project / "seeds/link.csv").symlink_to(tmp_path / "secret.csv")
    manifest = _manifest()
    seed = manifest["nodes"]["seed.shop.fx"]
    (project / "seeds/loop.csv").symlink_to(project / "seeds/loop.csv")
    outside = ("../secret.csv", str(tmp_path / "secret.csv"), "seeds/link.csv")
    for path in (*outside, "seeds/loop.csv"):
        seed["original_file_path"] = path
        assert lineage_mod._seed_headers(manifest, project) == {}
