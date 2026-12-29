"""The query firewall's decision matrix: what agent SQL may run, refuse, or be
rewritten. Pure unit tests over a hand-built cache; no database is touched, which
is the point: the policy is static analysis."""

from __future__ import annotations

import pytest
import sqlglot

from exmergo_dex_core.cache import ColumnProfile, Dataset, DexCache, PIIFlag
from exmergo_dex_core.config import QueryLimits
from exmergo_dex_core.guards.query_firewall import (
    QueryRefusedError,
    _query_outputs,
    assert_query_shape,
    inspect_query,
)


@pytest.fixture
def cache() -> DexCache:
    """Airbnb-shaped: RAW_HOSTS.NAME is flagged, RAW_LISTINGS is fully clear,
    and one inventory-only (unprofiled) table exists."""

    return DexCache(
        datasets=[
            Dataset(
                identifier="db.main.RAW_HOSTS",
                columns=[
                    ColumnProfile(name="ID", data_type="INTEGER"),
                    ColumnProfile(
                        name="NAME",
                        data_type="VARCHAR",
                        pii=PIIFlag(category="name", confidence=0.6),
                    ),
                ],
            ),
            Dataset(
                identifier="db.main.RAW_LISTINGS",
                columns=[
                    ColumnProfile(name="ID", data_type="INTEGER"),
                    ColumnProfile(name="HOST_ID", data_type="INTEGER"),
                ],
            ),
            Dataset(identifier="db.main.UNPROFILED"),  # inventory-only
        ]
    )


LIMITS = QueryLimits()


def _refusal(sql: str, cache: DexCache) -> str:
    with pytest.raises(QueryRefusedError) as excinfo:
        inspect_query(sql, cache, LIMITS)
    return str(excinfo.value)


# --- allowed: measuring aggregates and cleared values ---------------------------


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT 1",
        "SELECT COUNT(*) FROM RAW_HOSTS",
        "SELECT COUNT(NAME) FROM RAW_HOSTS",
        "SELECT COUNT(DISTINCT NAME) FROM RAW_HOSTS",
        "SELECT APPROX_COUNT_DISTINCT(NAME) FROM RAW_HOSTS",
        "SELECT AVG(LENGTH(NAME)) FROM RAW_HOSTS",
        "SELECT HOST_ID, COUNT(*) AS n FROM RAW_LISTINGS GROUP BY 1 ORDER BY 2 DESC",
        "SELECT * FROM RAW_LISTINGS",
        "SELECT MIN(ID), MAX(ID) FROM RAW_LISTINGS",  # min/max fine on cleared cols
        "SELECT COUNT(*) FROM RAW_HOSTS WHERE NAME = 'Ada'",  # values flow in
        "SELECT COUNT(*) FROM RAW_HOSTS GROUP BY NAME",  # group key not projected
        "SELECT COUNT(*) FILTER (WHERE NAME LIKE 'A%') FROM RAW_HOSTS",
        "SELECT COUNTIF(NAME LIKE 'A%') FROM RAW_HOSTS",
        "WITH x AS (SELECT NAME FROM RAW_HOSTS) SELECT COUNT(NAME) FROM x",
        "SELECT ID FROM (SELECT ID, NAME FROM RAW_HOSTS) t",
        "SELECT l.HOST_ID FROM RAW_LISTINGS l JOIN RAW_HOSTS h ON l.HOST_ID = h.ID",
        "SELECT ID FROM RAW_LISTINGS UNION ALL SELECT ID FROM RAW_HOSTS",
        "SELECT COUNT(*) OVER () FROM RAW_LISTINGS",
        "SELECT main.RAW_LISTINGS.ID FROM main.RAW_LISTINGS",  # qualified table
    ],
)
def test_allowed(sql: str, cache: DexCache):
    inspected = inspect_query(sql, cache, LIMITS)
    assert inspected.sql
    assert inspected.row_cap <= LIMITS.max_rows


def test_countif_allowed_on_bigquery(cache: DexCache):
    """BigQuery has no FILTER (WHERE ...) clause, so COUNTIF(cond) is its only
    batched filtered-count spelling; it must pass exactly like FILTER already
    does on engines that support it."""

    inspected = inspect_query(
        "select countif(name like 'A%') as names_starting_a from RAW_HOSTS",
        cache,
        LIMITS,
        dialect="bigquery",
    )
    assert inspected.sql


@pytest.mark.parametrize(
    "dialect",
    ["duckdb", "postgres", "snowflake", "databricks", "bigquery", "redshift", "trino"],
)
@pytest.mark.parametrize(
    "aggregate",
    ["BOOL_AND(NAME IS NULL)", "BOOL_OR(NAME LIKE 'A%')"],
)
def test_boolean_aggregates_over_a_flagged_column_measure(
    aggregate: str, dialect: str, cache: DexCache
):
    """sqlglot parses bool_and and bool_or into LogicalAnd and LogicalOr on every
    dialect, whose canonical names are logical_and and logical_or. With only
    the SQL spellings registered, every one of them was refused as carrying the
    flagged column, although each reduces it to a single boolean."""

    inspected = inspect_query(
        f"SELECT {aggregate} FROM RAW_HOSTS",  # noqa: S608
        cache,
        LIMITS,
        dialect=dialect,
    )
    assert inspected.sql


@pytest.mark.parametrize(
    "aggregate", ["EVERY(NAME IS NULL)", "GEOMETRIC_MEAN(LENGTH(NAME))"]
)
def test_trino_measuring_aggregates_over_a_flagged_column(
    aggregate: str, cache: DexCache
):
    inspected = inspect_query(
        f"SELECT {aggregate} FROM RAW_HOSTS",  # noqa: S608
        cache,
        LIMITS,
        dialect="trino",
    )
    assert inspected.sql
    # The sibling that returns a value from a row still carries the flag.
    assert "PII" in _refusal_in("SELECT ARBITRARY(NAME) FROM RAW_HOSTS", cache, "trino")


def _refusal_in(sql: str, cache: DexCache, dialect: str) -> str:
    with pytest.raises(QueryRefusedError) as excinfo:
        inspect_query(sql, cache, LIMITS, dialect=dialect)
    return str(excinfo.value)


@pytest.mark.parametrize(
    ("sql", "fragment"),
    [
        # system.query is on the shape check's external-read denylist, which
        # refuses it by name before the table-function rule is reached.
        (
            "SELECT * FROM TABLE(pg.system.query(query => 'SELECT 1'))",
            "function query is not permitted",
        ),
        (
            "SELECT * FROM TABLE(exclude_columns(input => TABLE(db.main.RAW_HOSTS), "
            "columns => DESCRIPTOR(NAME)))",
            "table function EXCLUDE_COLUMNS is not permitted",
        ),
    ],
)
def test_a_table_function_is_refused_by_name(sql: str, fragment: str, cache: DexCache):
    """TABLE(...) returns rows the cache never profiled, and Trino's
    system.query passes its text to a federated database unread. The refusal
    names the function, where it used to say "unnest of Anonymous"."""

    message = _refusal_in(sql, cache, "trino")
    assert fragment in message
    assert "Anonymous" not in message
    # The sibling the refusal points at is admitted.
    inspect_query(
        "SELECT COUNT(*) FROM db.main.RAW_LISTINGS", cache, LIMITS, dialect="trino"
    )


@pytest.mark.parametrize(
    ("sql", "expected_tables"),
    [
        (
            "WITH listings AS (SELECT ID FROM RAW_LISTINGS), "
            "hosts AS (SELECT ID FROM RAW_HOSTS) "
            "SELECT ID FROM listings UNION ALL SELECT ID FROM hosts",
            ["db.main.RAW_HOSTS", "db.main.RAW_LISTINGS"],
        ),
        (
            "WITH base AS (SELECT ID, HOST_ID FROM RAW_LISTINGS), "
            "host_ids AS (SELECT HOST_ID FROM base) "
            "SELECT HOST_ID FROM host_ids UNION ALL SELECT HOST_ID FROM base",
            ["db.main.RAW_LISTINGS"],
        ),
    ],
)
def test_multiple_ctes_resolve_across_set_operations(
    sql: str, expected_tables: list[str], cache: DexCache
):
    inspected = inspect_query(sql, cache, LIMITS)
    assert inspected.tables == expected_tables


_RECURSIVE_SPINE = """
WITH RECURSIVE chain(id) AS (
  SELECT ID FROM RAW_LISTINGS WHERE ID = 1
  UNION ALL
  SELECT l.ID FROM chain c JOIN RAW_LISTINGS l ON l.HOST_ID = c.id
)
SELECT * FROM chain
"""


def test_recursive_cte_self_reference_is_a_derived_source(cache: DexCache):
    """A WITH RECURSIVE self-reference is a derived source, not a warehouse
    relation, so the firewall no longer refuses it as missing from the cache."""

    inspected = inspect_query(_RECURSIVE_SPINE, cache, LIMITS)
    assert inspected.tables == ["db.main.RAW_LISTINGS"]
    assert inspected.sql


def test_ordinary_cte_beside_the_recursive_case_is_unchanged(cache: DexCache):
    """An ordinary (non-recursive) CTE still resolves only the tables it reads."""

    inspected = inspect_query(
        "WITH chain AS (SELECT ID FROM RAW_LISTINGS WHERE ID = 1) SELECT * FROM chain",
        cache,
        LIMITS,
    )
    assert inspected.tables == ["db.main.RAW_LISTINGS"]


def test_recursive_cte_taint_includes_the_recursive_member(cache: DexCache):
    """PII that enters only through the recursive member still taints the CTE."""

    sql = """
    WITH RECURSIVE chain(id) AS (
      SELECT ID FROM RAW_LISTINGS WHERE ID = 1
      UNION ALL
      SELECT h.NAME FROM chain c JOIN RAW_HOSTS h ON h.ID = c.id
    )
    SELECT * FROM chain
    """
    assert "PII-flagged" in _refusal(sql, cache)


def test_recursive_cte_taint_includes_the_anchor(cache: DexCache):
    """PII that enters only through the anchor still taints a self-reference."""

    sql = """
    WITH RECURSIVE chain(name) AS (
      SELECT NAME FROM RAW_HOSTS WHERE ID = 1
      UNION ALL
      SELECT c.name FROM chain c JOIN RAW_LISTINGS l ON l.HOST_ID = 1
    )
    SELECT * FROM chain
    """
    assert "PII-flagged" in _refusal(sql, cache)


def test_recursive_cte_still_refuses_an_unprofiled_relation(cache: DexCache):
    """A recursive member that reads a genuinely unprofiled relation is refused."""

    sql = """
    WITH RECURSIVE chain(id) AS (
      SELECT ID FROM RAW_LISTINGS WHERE ID = 1
      UNION ALL
      SELECT u.ID FROM chain c JOIN UNPROFILED u ON u.ID = c.id
    )
    SELECT * FROM chain
    """
    assert "not profiled" in _refusal(sql, cache).lower()


def test_recursive_cte_taint_follows_a_value_moved_between_columns(cache: DexCache):
    """PII that reaches a column only on a later iteration still taints it."""

    sql = """
    WITH RECURSIVE chain(a, b) AS (
      SELECT ID AS a, ID AS b FROM RAW_LISTINGS WHERE ID = 1
      UNION ALL
      SELECT c.b AS a, h.NAME AS b FROM chain c JOIN RAW_HOSTS h ON h.ID = c.a
    )
    SELECT a FROM chain
    """
    assert "PII-flagged" in _refusal(sql, cache)


_REORDERED_CHAIN = """
WITH RECURSIVE chain(b, a) AS (
  SELECT CAST(ID AS VARCHAR) AS a, NAME AS b FROM RAW_HOSTS
  UNION ALL
  SELECT '' AS x, '' AS y FROM chain WHERE FALSE
)
SELECT {column} FROM chain
"""


def test_recursive_cte_declared_columns_rename_by_position(cache: DexCache):
    """The declared list names the body's columns by position, so `a` holds
    NAME here and `b` holds the cleared id."""

    assert "PII-flagged" in _refusal(_REORDERED_CHAIN.format(column="a"), cache)
    inspected = inspect_query(_REORDERED_CHAIN.format(column="b"), cache, LIMITS)
    assert inspected.tables == ["db.main.RAW_HOSTS"]


def test_recursive_cte_declared_columns_follow_the_recursive_member(
    cache: DexCache,
):
    """A declared list combined with a recursive member that moves NAME into the
    second declared column: that column is refused, the other is allowed."""

    sql = """
    WITH RECURSIVE chain(b, a) AS (
      SELECT ID AS x, ID AS y FROM RAW_LISTINGS WHERE ID = 1
      UNION ALL
      SELECT h.ID, h.NAME FROM chain c JOIN RAW_HOSTS h ON h.ID = c.b
    )
    SELECT {column} FROM chain
    """
    assert "PII-flagged" in _refusal(sql.format(column="a"), cache)
    assert inspect_query(sql.format(column="b"), cache, LIMITS).sql


def test_recursive_cte_declared_list_of_a_different_length_is_conservative(
    cache: DexCache,
):
    """A list that does not match the body's width cannot be paired by position,
    so every column carries every taint."""

    sql = """
    WITH RECURSIVE chain(a) AS (
      SELECT ID, NAME FROM RAW_HOSTS
      UNION ALL
      SELECT '', '' FROM chain WHERE FALSE
    )
    SELECT a FROM chain
    """
    assert "PII-flagged" in _refusal(sql, cache)


def test_ordinary_cte_declared_columns_rename_by_position(cache: DexCache):
    """The same positional rename holds for a CTE that is not recursive."""

    sql = """
    WITH t(b, a) AS (
      SELECT CAST(ID AS VARCHAR) AS a, NAME AS b FROM RAW_HOSTS
    )
    SELECT {column} FROM t
    """
    assert "PII-flagged" in _refusal(sql.format(column="a"), cache)
    assert inspect_query(sql.format(column="b"), cache, LIMITS).sql


def test_recursive_reference_applies_its_column_alias_list(cache: DexCache):
    """`chain AS c(b, a, n)` renames the CTE's columns by position, so `c.a`
    holds `chain.b`, which holds NAME, and PII reaches `a` on the next pass."""

    sql = """
    WITH RECURSIVE chain(a, b, n) AS (
      SELECT CAST(ID AS VARCHAR) AS a, NAME AS b, 0 AS n FROM RAW_HOSTS
      UNION ALL
      SELECT c.a, c.b, c.n + 1 FROM chain AS c(b, a, n) WHERE c.n < 1
    )
    SELECT {column} FROM chain
    """
    assert "PII-flagged" in _refusal(sql.format(column="a"), cache)
    assert "PII-flagged" in _refusal(sql.format(column="b"), cache)
    assert inspect_query(sql.format(column="n"), cache, LIMITS).sql


def test_recursive_reference_with_an_identity_alias_list_keeps_clean_columns(
    cache: DexCache,
):
    """An alias list that keeps the order moves no taint, so `a` stays clear."""

    sql = """
    WITH RECURSIVE chain(a, b) AS (
      SELECT CAST(ID AS VARCHAR) AS a, NAME AS b FROM RAW_HOSTS
      UNION ALL
      SELECT c.a, c.b FROM chain AS c(a, b) WHERE FALSE
    )
    SELECT a FROM chain
    """
    assert inspect_query(sql, cache, LIMITS).tables == ["db.main.RAW_HOSTS"]


def test_cte_reference_applies_its_column_alias_list(cache: DexCache):
    """`FROM t AS r(b, a)` names t's columns by position, so `r.a` holds `t.b`."""

    sql = """
    WITH t(a, b) AS (
      SELECT CAST(ID AS VARCHAR) AS a, NAME AS b FROM RAW_HOSTS
    )
    SELECT r.{column} FROM t AS r(b, a)
    """
    assert "PII-flagged" in _refusal(sql.format(column="a"), cache)
    assert inspect_query(sql.format(column="b"), cache, LIMITS).sql


def test_cte_reference_alias_list_of_a_different_length_is_conservative(
    cache: DexCache,
):
    """A list that does not match the CTE's width cannot be paired by position,
    so every column carries every taint."""

    sql = """
    WITH t(a, b) AS (
      SELECT CAST(ID AS VARCHAR) AS a, NAME AS b FROM RAW_HOSTS
    )
    SELECT r.x FROM t AS r(x)
    """
    assert "PII-flagged" in _refusal(sql, cache)


def test_table_reference_alias_list_keeps_pii_held_under_any_name(cache: DexCache):
    """The cache does not record a table's column order, so a reordered list on
    a table cannot be paired by position: each name, new or old, stays held."""

    for column in ("name", "id"):
        sql = "SELECT t.{column} FROM RAW_HOSTS AS t(name, id)"
        assert "PII-flagged" in _refusal(sql.format(column=column), cache)
    assert "PII-flagged" in _refusal("SELECT NAME FROM RAW_HOSTS AS t(id, name)", cache)


def test_table_reference_alias_list_on_a_cleared_table_is_allowed(cache: DexCache):
    inspected = inspect_query("SELECT t.a FROM RAW_LISTINGS AS t(a, b)", cache, LIMITS)
    assert inspected.tables == ["db.main.RAW_LISTINGS"]


def test_inner_cte_shadowing_the_recursive_name_is_not_a_self_reference(
    cache: DexCache,
):
    """A reference bound to an inner CTE of the same name is not recursion, so
    the query takes the ordinary path, as it did before the recursive path."""

    sql = """
    WITH RECURSIVE chain AS (
      WITH chain AS (SELECT ID FROM RAW_LISTINGS)
      SELECT ID FROM chain
      UNION ALL
      SELECT ID FROM RAW_LISTINGS
    )
    SELECT ID FROM chain
    """
    inspected = inspect_query(sql, cache, LIMITS)
    assert inspected.tables == ["db.main.RAW_LISTINGS"]


def test_recursive_reference_beside_a_shadowed_one_is_still_recursive(
    cache: DexCache,
):
    """An inner CTE shadows the name only under its own WITH: a self-reference
    elsewhere in the body still resolves as the recursive source."""

    sql = """
    WITH RECURSIVE chain(id) AS (
      SELECT ID FROM RAW_LISTINGS
      UNION ALL
      SELECT x.id FROM (
        WITH chain AS (SELECT ID FROM RAW_LISTINGS) SELECT ID AS id FROM chain
      ) x JOIN chain c ON c.id = x.id
    )
    SELECT id FROM chain
    """
    assert inspect_query(sql, cache, LIMITS).tables == ["db.main.RAW_LISTINGS"]


def test_recursive_cte_body_in_redundant_parentheses_finds_its_anchor(
    cache: DexCache,
):
    """Extra parentheses around the body and no declared list: the anchor
    still names the columns the recursive member reads through the CTE."""

    sql = """
    WITH RECURSIVE chain AS ((
      SELECT ID AS id FROM RAW_LISTINGS WHERE ID = 1
      UNION ALL
      SELECT l.ID FROM chain c JOIN RAW_LISTINGS l ON l.HOST_ID = c.id
    ))
    SELECT * FROM chain
    """
    assert inspect_query(sql, cache, LIMITS).tables == ["db.main.RAW_LISTINGS"]


def test_recursive_cte_body_in_redundant_parentheses_keeps_taint(
    cache: DexCache,
):
    """The parenthesized body is still tainted by PII in either member."""

    anchor = """
    WITH RECURSIVE chain AS ((
      SELECT NAME AS name FROM RAW_HOSTS WHERE ID = 1
      UNION ALL
      SELECT c.name FROM chain c JOIN RAW_LISTINGS l ON l.HOST_ID = 1
    ))
    SELECT * FROM chain
    """
    member = """
    WITH RECURSIVE chain AS ((
      SELECT ID AS id FROM RAW_LISTINGS WHERE ID = 1
      UNION ALL
      SELECT h.NAME FROM chain c JOIN RAW_HOSTS h ON h.ID = c.id
    ))
    SELECT * FROM chain
    """
    assert "PII-flagged" in _refusal(anchor, cache)
    assert "PII-flagged" in _refusal(member, cache)


def test_recursive_cte_anchor_sees_the_body_with_scope(cache: DexCache):
    """A WITH inside the recursive body is in scope for its anchor."""

    sql = """
    WITH RECURSIVE chain(id) AS (
      WITH base AS (SELECT ID FROM RAW_LISTINGS)
      SELECT ID FROM base WHERE ID = 1
      UNION ALL
      SELECT l.ID FROM chain c JOIN RAW_LISTINGS l ON l.HOST_ID = c.id
    )
    SELECT * FROM chain
    """
    assert inspect_query(sql, cache, LIMITS).tables == ["db.main.RAW_LISTINGS"]


def test_recursive_cte_anchor_through_the_body_with_keeps_taint(
    cache: DexCache,
):
    """PII that reaches the anchor through the body's WITH still taints the CTE,
    and a body CTE that reads an unprofiled relation is still refused."""

    tainted = """
    WITH RECURSIVE chain(name) AS (
      WITH base AS (SELECT NAME FROM RAW_HOSTS)
      SELECT NAME FROM base
      UNION ALL
      SELECT c.name FROM chain c WHERE FALSE
    )
    SELECT name FROM chain
    """
    unprofiled = """
    WITH RECURSIVE chain(id) AS (
      WITH base AS (SELECT ID FROM UNPROFILED)
      SELECT ID FROM base
      UNION ALL
      SELECT c.id FROM chain c WHERE FALSE
    )
    SELECT id FROM chain
    """
    assert "PII-flagged" in _refusal(tainted, cache)
    assert "not profiled" in _refusal(unprofiled, cache).lower()


def test_recursive_with_reading_a_later_sibling_is_refused(cache: DexCache):
    """Under WITH RECURSIVE a CTE may read a sibling defined after it. CTEs are
    resolved in order here, so ``a`` would read the outer ``chain`` and miss
    the inner one's NAME. The forward reference is refused instead, while
    ``FROM chain c`` still binds to the outer recursive CTE."""

    sql = """
    WITH RECURSIVE chain(x, n) AS (
      SELECT CAST(ID AS TEXT), 0 FROM RAW_LISTINGS
      UNION ALL
      SELECT s.x, c.n + 1
      FROM chain c
      CROSS JOIN (
        WITH RECURSIVE
          a AS (SELECT x FROM chain),
          chain(x) AS (SELECT NAME FROM RAW_HOSTS)
        SELECT x FROM a
      ) s
      WHERE c.n < 1
    )
    SELECT x FROM chain
    """
    with pytest.raises(QueryRefusedError) as excinfo:
        inspect_query(sql, cache, LIMITS, dialect="postgres")
    assert "defined later" in str(excinfo.value)


@pytest.mark.parametrize(
    "sql",
    [
        "WITH RECURSIVE a AS (SELECT x FROM b), b(x) AS (SELECT NAME FROM RAW_HOSTS) "
        "SELECT x FROM a",
        # The later sibling shadows a cached table of the same name.
        "WITH RECURSIVE a AS (SELECT ID FROM RAW_LISTINGS), "
        "RAW_LISTINGS(ID) AS (SELECT NAME FROM RAW_HOSTS) SELECT ID FROM a",
    ],
)
def test_forward_sibling_reference_under_with_recursive_is_refused(
    sql: str, cache: DexCache
):
    assert "defined later" in _refusal(sql, cache)


def test_earlier_sibling_reference_under_with_recursive_is_allowed(
    cache: DexCache,
):
    sql = """
    WITH RECURSIVE base AS (SELECT ID FROM RAW_LISTINGS),
      chain(id) AS (
        SELECT ID FROM base
        UNION ALL
        SELECT c.id FROM chain c WHERE FALSE
      )
    SELECT id FROM chain
    """
    assert inspect_query(sql, cache, LIMITS).tables == ["db.main.RAW_LISTINGS"]


def _nested_recursive(levels: int, leaf: str) -> str:
    query = leaf
    for i in range(1, levels + 1):
        query = (
            f"WITH RECURSIVE c{i}(id) AS (({query}) "  # noqa: S608
            f"UNION ALL SELECT id FROM c{i} WHERE FALSE) SELECT id FROM c{i}"
        )
    return query


def test_shallow_nested_recursive_ctes_are_inspected(cache: DexCache):
    clear = _nested_recursive(3, "SELECT ID AS id FROM RAW_LISTINGS")
    tainted = _nested_recursive(3, "SELECT NAME AS id FROM RAW_HOSTS")
    assert inspect_query(clear, cache, LIMITS).tables == ["db.main.RAW_LISTINGS"]
    assert "PII-flagged" in _refusal(tainted, cache)


def test_deeply_nested_recursive_ctes_are_refused_not_inspected_forever(
    cache: DexCache,
):
    """Each evaluation of an outer recursive CTE evaluates the nested ones
    again, so the work doubles per level. Past a budget the query is refused."""

    sql = _nested_recursive(28, "SELECT ID AS id FROM RAW_LISTINGS")
    assert "too deeply" in _refusal(sql, cache)


@pytest.mark.parametrize(
    "sql",
    [
        # A plain SELECT body does not recurse, so the inner name is the table.
        "WITH RECURSIVE RAW_HOSTS AS (SELECT * FROM RAW_HOSTS) SELECT * FROM RAW_HOSTS",
        "WITH RECURSIVE RAW_HOSTS AS ((SELECT * FROM RAW_HOSTS)) "
        "SELECT * FROM RAW_HOSTS",
        # Neither does an EXCEPT or INTERSECT body.
        "WITH RECURSIVE RAW_HOSTS(id, name) AS ("
        "SELECT 9, 'y' EXCEPT SELECT id, name FROM RAW_HOSTS"
        ") SELECT name FROM RAW_HOSTS",
        "WITH RECURSIVE RAW_HOSTS(id, name) AS ("
        "SELECT 9, 'y' INTERSECT SELECT id, name FROM RAW_HOSTS"
        ") SELECT name FROM RAW_HOSTS",
    ],
)
def test_non_union_recursive_cte_named_like_a_pii_table_is_refused(
    sql: str, cache: DexCache
):
    """Under WITH RECURSIVE a body that is not a UNION does not recurse, so a
    reference to the CTE's own name reads the table of that name."""

    assert "PII-flagged" in _refusal(sql, cache)


@pytest.mark.parametrize(
    "sql",
    [
        # The table is read by the middle branch, on the left of the outer UNION.
        "WITH RECURSIVE RAW_HOSTS(id, name) AS ("
        "SELECT 0, 'x' UNION ALL SELECT id, name FROM RAW_HOSTS UNION ALL "
        "SELECT 9, 'y') SELECT name FROM RAW_HOSTS",
        "WITH RECURSIVE RAW_HOSTS(id, name) AS ("
        "SELECT 0, 'x' UNION SELECT id, name FROM RAW_HOSTS UNION "
        "SELECT 9, 'y') SELECT name FROM RAW_HOSTS",
        "WITH RECURSIVE RAW_HOSTS(id, name) AS ("
        "(SELECT 0, 'x' UNION ALL SELECT id, name FROM RAW_HOSTS) UNION ALL "
        "SELECT 9, 'y') SELECT name FROM RAW_HOSTS",
        "WITH RECURSIVE RAW_HOSTS(id, name) AS (("
        "SELECT 0, 'x' UNION ALL SELECT id, name FROM RAW_HOSTS UNION ALL "
        "SELECT 9, 'y')) SELECT name FROM RAW_HOSTS",
        # The table is read by the leftmost branch.
        "WITH RECURSIVE RAW_HOSTS(id, name) AS ("
        "SELECT id, name FROM RAW_HOSTS UNION ALL SELECT 9, 'y' UNION ALL "
        "SELECT 8, 'z') SELECT name FROM RAW_HOSTS",
    ],
)
def test_same_name_table_on_the_unions_left_side_is_refused(sql: str, cache: DexCache):
    """The UNION's left side is the non-recursive term, so a reference to the
    CTE's own name there reads the table of that name, wherever on that left
    side it sits."""

    assert "PII-flagged" in _refusal(sql, cache)


@pytest.mark.parametrize(
    "sql",
    [
        "WITH RECURSIVE customers AS (SELECT * FROM customers) SELECT * FROM customers",
        "WITH RECURSIVE customers AS (SELECT 1 AS id EXCEPT SELECT * FROM customers) "
        "SELECT * FROM customers",
        "WITH RECURSIVE customers(id, name) AS ("
        "SELECT 0, 'x' UNION ALL SELECT id, name FROM customers UNION ALL "
        "SELECT 9, 'y') SELECT name FROM customers",
    ],
)
def test_same_name_table_missing_from_the_cache_is_refused(sql: str, cache: DexCache):
    """A table that is not in the cache is refused the same way when a CTE of
    the same name under WITH RECURSIVE reads it."""

    assert "not in the exploration cache" in _refusal(sql, cache)


def test_legitimate_recursive_ctes_still_resolve_as_derived_sources(
    cache: DexCache,
):
    """A self-reference in the recursive member still binds to the CTE, for
    UNION ALL, UNION, a parenthesized body, and a three-branch UNION ALL."""

    queries = [
        _RECURSIVE_SPINE,
        """
        WITH RECURSIVE chain(id) AS (
          SELECT ID FROM RAW_LISTINGS WHERE ID = 1
          UNION
          SELECT l.ID FROM chain c JOIN RAW_LISTINGS l ON l.HOST_ID = c.id
        )
        SELECT * FROM chain
        """,
        """
        WITH RECURSIVE chain AS ((
          SELECT ID AS id FROM RAW_LISTINGS WHERE ID = 1
          UNION ALL
          SELECT l.ID FROM chain c JOIN RAW_LISTINGS l ON l.HOST_ID = c.id
        ))
        SELECT * FROM chain
        """,
        """
        WITH RECURSIVE chain(id) AS (
          SELECT ID FROM RAW_LISTINGS WHERE ID = 1
          UNION ALL
          SELECT ID FROM RAW_LISTINGS WHERE ID = 2
          UNION ALL
          SELECT c.id + 1 FROM chain c WHERE c.id < 3
        )
        SELECT * FROM chain
        """,
    ]
    for sql in queries:
        assert inspect_query(sql, cache, LIMITS).tables == ["db.main.RAW_LISTINGS"]
    tainted = """
    WITH RECURSIVE chain(name) AS (
      SELECT NAME FROM RAW_HOSTS WHERE ID = 1
      UNION ALL
      SELECT c.name FROM chain c
    )
    SELECT * FROM chain
    """
    assert "PII-flagged" in _refusal(tainted, cache)


# --- refused: value-carrying paths from flagged columns -------------------------


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT NAME FROM RAW_HOSTS",
        "SELECT MIN(NAME) FROM RAW_HOSTS",
        "SELECT MAX(NAME) FROM RAW_HOSTS",
        "SELECT ANY_VALUE(NAME) FROM RAW_HOSTS",
        "SELECT STRING_AGG(NAME, ',') FROM RAW_HOSTS",
        "SELECT ARRAY_AGG(NAME) FROM RAW_HOSTS",
        "SELECT SUBSTR(NAME, 1, 1) FROM RAW_HOSTS",
        "SELECT UPPER(NAME) FROM RAW_HOSTS",
        "SELECT NAME, COUNT(*) FROM RAW_HOSTS GROUP BY 1",  # projected group key
        "SELECT NAME LIKE 'A%' FROM RAW_HOSTS",  # per-row predicate is derived PII
        "SELECT CASE WHEN NAME IS NULL THEN 1 ELSE 0 END FROM RAW_HOSTS",
        "SELECT * FROM RAW_HOSTS",  # expansion includes the flagged column
        "SELECT RAW_HOSTS.* FROM RAW_HOSTS",
        "SELECT h.NAME FROM RAW_LISTINGS l JOIN RAW_HOSTS h ON l.HOST_ID = h.ID",
        "WITH x AS (SELECT NAME FROM RAW_HOSTS) SELECT NAME FROM x",  # CTE smuggle
        "WITH x AS (SELECT NAME AS n FROM RAW_HOSTS) SELECT n FROM x",  # aliased
        "SELECT t.NAME FROM (SELECT ID, NAME FROM RAW_HOSTS) t",  # subquery smuggle
        "SELECT (SELECT MIN(NAME) FROM RAW_HOSTS)",  # scalar subquery
        "SELECT ID FROM RAW_LISTINGS UNION ALL SELECT NAME FROM RAW_HOSTS",
        "SELECT some_unknown_udf(NAME) FROM RAW_HOSTS",  # unknown fn: fail closed
    ],
)
def test_refused_pii_carrying(sql: str, cache: DexCache):
    message = _refusal(sql, cache)
    assert "NAME" in message or "PII" in message


def test_refusal_names_column_category_and_fix(cache: DexCache):
    message = _refusal("SELECT MIN(NAME) FROM RAW_HOSTS", cache)
    assert "RAW_HOSTS.NAME" in message
    assert "(name)" in message  # the flag category
    assert "COUNT" in message  # the fix


@pytest.fixture
def twin_cache() -> DexCache:
    """A flagged entity-name column with an unflagged equivalent one table over,
    the shape that made the firewall a dead end in the field."""

    return DexCache(
        datasets=[
            Dataset(
                identifier="db.main.PRODUCTS",
                columns=[
                    ColumnProfile(name="ID", data_type="INTEGER"),
                    ColumnProfile(
                        name="NAME",
                        data_type="VARCHAR",
                        pii=PIIFlag(category="name", confidence=0.6),
                    ),
                ],
            ),
            Dataset(
                identifier="db.main.INVENTORY_ITEMS",
                columns=[
                    ColumnProfile(name="ID", data_type="INTEGER"),
                    ColumnProfile(name="PRODUCT_NAME", data_type="VARCHAR"),
                ],
            ),
        ]
    )


def test_pii_refusal_points_to_an_unflagged_equivalent_column(twin_cache: DexCache):
    message = _refusal("SELECT NAME FROM PRODUCTS", twin_cache)
    assert "PRODUCTS.NAME" in message  # still refused, flag intact
    assert "INVENTORY_ITEMS.PRODUCT_NAME" in message  # the lawful alternative
    assert "unflagged column may carry" in message


def test_pii_refusal_without_a_twin_still_refuses_cleanly(cache: DexCache):
    message = _refusal("SELECT NAME FROM RAW_HOSTS", cache)
    assert "RAW_HOSTS.NAME" in message
    assert "COUNT" in message  # the fix is still named
    assert "unflagged column may carry" not in message  # no false suggestion


# --- refused: shape, resolution, and introspection -------------------------------


@pytest.mark.parametrize("dialect", ["duckdb", "bigquery"])
@pytest.mark.parametrize(
    "sql",
    [
        "SELECT * FROM (DESCRIBE SELECT 1 AS due_at) AS d",
        "WITH d AS (DESCRIBE SELECT 1 AS due_at) SELECT * FROM d",
        "WITH unused AS (DESCRIBE SELECT 1 AS due_at) SELECT 1",
        "SELECT * FROM ((DESCRIBE SELECT 1 AS due_at)) AS d",
        "SELECT 1 UNION ALL (DESCRIBE SELECT 1 AS due_at)",
        "SELECT (DESCRIBE SELECT 1 AS due_at)",
        "SELECT COUNT((DESCRIBE SELECT 1 AS due_at))",
    ],
)
def test_nested_introspection_is_refused_before_taint_analysis(sql, dialect, cache):
    for inspect in (
        lambda: assert_query_shape(sql, dialect=dialect),
        lambda: inspect_query(sql, cache, LIMITS, dialect=dialect),
    ):
        with pytest.raises(QueryRefusedError, match="Describe") as exc:
            inspect()
        assert "explore profile" in str(exc.value)


@pytest.mark.parametrize("dialect", ["duckdb", "bigquery"])
@pytest.mark.parametrize(
    "sql",
    [
        "SELECT * FROM (DESCRIBE SELECT 1 AS due_at) AS d",
        "WITH d AS (DESCRIBE SELECT 1 AS due_at) SELECT * FROM d",
        "SELECT 1 UNION ALL (DESCRIBE SELECT 1 AS due_at)",
    ],
)
def test_taint_walker_defensively_refuses_unsupported_query_nodes(sql, dialect):
    # Parse independently: an early shape refusal must not hide a walker crash.
    tree = sqlglot.parse_one(sql, dialect=dialect)
    with pytest.raises(QueryRefusedError, match="Describe"):
        _query_outputs(tree, {}, {}, set(), dialect)


@pytest.mark.parametrize("dialect", ["duckdb", "bigquery"])
@pytest.mark.parametrize(
    "sql",
    [
        "WITH d AS (SELECT 1 AS due_at) SELECT due_at FROM d",
        "SELECT * FROM ((SELECT 1 AS due_at)) AS d",
        "SELECT 1 AS due_at UNION ALL SELECT 2 AS due_at",
        "WITH d AS (SELECT ID FROM RAW_LISTINGS) SELECT ID FROM d",
    ],
)
def test_supported_nested_queries_still_pass(sql, dialect, cache):
    assert inspect_query(sql, cache, LIMITS, dialect=dialect).sql


@pytest.mark.parametrize("dialect", ["duckdb", "bigquery"])
@pytest.mark.parametrize(
    ("sql", "message"),
    [
        ("WITH d AS (SELECT NAME FROM RAW_HOSTS) SELECT NAME FROM d", "PII-flagged"),
        ("WITH d AS (DELETE FROM RAW_HOSTS RETURNING ID) SELECT * FROM d", "write/DDL"),
        ("WITH d AS (SELECT query('SELECT 1')) SELECT * FROM d", "not permitted"),
    ],
)
def test_nested_shapes_do_not_weaken_existing_refusals(sql, message, dialect, cache):
    with pytest.raises(QueryRefusedError, match=message):
        inspect_query(sql, cache, LIMITS, dialect=dialect)


@pytest.mark.parametrize(
    ("sql", "fragment"),
    [
        ("SELECT nope FROM RAW_HOSTS", "nope"),
        ("SELECT ID FROM missing_table", "not in the exploration cache"),
        ("SELECT ID FROM UNPROFILED", "not profiled"),
        ("SELECT ID FROM RAW_LISTINGS l, RAW_HOSTS h", "ambiguous"),
        ("PRAGMA database_list", "Pragma"),
        ("DESCRIBE RAW_HOSTS", "Describe"),
        ("SELECT 1; SELECT 2", "exactly one statement"),
        ("INSERT INTO RAW_HOSTS VALUES (1, 'x')", "SELECT"),
        ("DELETE FROM RAW_HOSTS", "SELECT"),
        ("DROP TABLE RAW_HOSTS", "SELECT"),
        (
            "WITH x AS (SELECT 1) INSERT INTO RAW_HOSTS SELECT * FROM x",
            "SELECT",
        ),
    ],
)
def test_refused_shape_and_resolution(sql: str, fragment: str, cache: DexCache):
    assert fragment.lower() in _refusal(sql, cache).lower()


# --- refused: reading a table as it was --------------------------------------------


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT ID FROM db.main.RAW_LISTINGS FOR VERSION AS OF 3",
        "SELECT l.ID FROM db.main.RAW_LISTINGS l "
        "JOIN db.main.RAW_HOSTS FOR VERSION AS OF 3 h ON l.HOST_ID = h.ID",
        "WITH old AS (SELECT ID FROM db.main.RAW_LISTINGS FOR VERSION AS OF 3) "
        "SELECT ID FROM old",
        "SELECT ID FROM db.main.RAW_LISTINGS WHERE EXISTS "
        "(SELECT 1 FROM db.main.RAW_HOSTS FOR VERSION AS OF 3 WHERE NAME = 'x')",
        "SELECT ID FROM db.main.RAW_LISTINGS UNION ALL "
        "SELECT ID FROM db.main.RAW_LISTINGS FOR VERSION AS OF 3",
    ],
)
def test_time_travel_is_refused_in_every_position(sql: str, cache: DexCache):
    """A WHERE subquery projects nothing, but it can still test an old snapshot's
    values one predicate at a time, so the refusal does not wait for the
    projection to carry anything."""

    with pytest.raises(QueryRefusedError, match="time travel is not permitted"):
        inspect_query(sql, cache, LIMITS, dialect="trino")
    plain = sql.replace(" FOR VERSION AS OF 3", "")
    inspect_query(plain, cache, LIMITS, dialect="trino")


def test_time_travel_refusal_names_the_table_and_the_fix(cache: DexCache):
    with pytest.raises(QueryRefusedError) as excinfo:
        inspect_query(
            "SELECT * FROM db.main.RAW_LISTINGS VERSION AS OF 3",
            cache,
            LIMITS,
            dialect="databricks",
        )
    message = str(excinfo.value)
    assert "db.main.RAW_LISTINGS" in message
    assert "Query the current table" in message


def test_the_databricks_at_shorthand_never_reaches_the_warehouse_as_time_travel(
    cache: DexCache,
):
    """sqlglot reads Delta's `table@v3` shorthand as a parameter alias, not a
    version, and the firewall always sends its own re-rendering. Either the
    shorthand is refused or what is sent no longer asks for a version."""

    try:
        inspected = inspect_query(
            "SELECT ID FROM db.main.RAW_LISTINGS@v3",
            cache,
            LIMITS,
            dialect="databricks",
        )
    except QueryRefusedError:
        return
    assert "@" not in inspected.sql
    assert "VERSION" not in inspected.sql.upper()


# --- LIMIT rewriting -------------------------------------------------------------


def test_limit_injected_when_absent(cache: DexCache):
    inspected = inspect_query("SELECT ID FROM RAW_LISTINGS", cache, LIMITS)
    assert f"LIMIT {LIMITS.max_rows + 1}" in inspected.sql
    assert inspected.row_cap == LIMITS.max_rows
    assert inspected.capped_by_engine is True


def test_limit_clamped_when_above_cap(cache: DexCache):
    inspected = inspect_query("SELECT ID FROM RAW_LISTINGS LIMIT 5000", cache, LIMITS)
    assert f"LIMIT {LIMITS.max_rows + 1}" in inspected.sql
    assert inspected.capped_by_engine is True


def test_agent_limit_at_or_under_cap_is_respected(cache: DexCache):
    inspected = inspect_query("SELECT ID FROM RAW_LISTINGS LIMIT 5", cache, LIMITS)
    assert "LIMIT 5" in inspected.sql
    assert inspected.row_cap == 5
    assert inspected.capped_by_engine is False


def test_tables_are_reported_for_the_query_log(cache: DexCache):
    inspected = inspect_query(
        "SELECT l.HOST_ID FROM RAW_LISTINGS l JOIN RAW_HOSTS h ON l.HOST_ID = h.ID",
        cache,
        LIMITS,
    )
    assert inspected.tables == ["db.main.RAW_HOSTS", "db.main.RAW_LISTINGS"]


# --- the confidence threshold: sub-threshold flags warn, never block -------------


def _cache_with_confidence(confidence: float) -> DexCache:
    return DexCache(
        datasets=[
            Dataset(
                identifier="db.main.REGION",
                columns=[
                    ColumnProfile(name="R_REGIONKEY", data_type="INTEGER"),
                    ColumnProfile(
                        name="R_NAME",
                        data_type="VARCHAR",
                        pii=PIIFlag(category="name", confidence=confidence),
                    ),
                ],
            ),
        ]
    )


def test_sub_threshold_flag_projects_with_a_warning():
    inspected = inspect_query(
        "SELECT R_NAME FROM REGION", _cache_with_confidence(0.3), LIMITS
    )
    assert inspected.sql
    (warning,) = inspected.warnings
    assert "REGION.R_NAME" in warning
    assert "(name)" in warning
    assert "0.3" in warning and "0.5" in warning
    assert "pii_overrides" in warning


def test_threshold_boundary_is_inclusive():
    # 0.5 exactly blocks; just below allows with a warning. The boundary is >=.
    with pytest.raises(QueryRefusedError):
        inspect_query("SELECT R_NAME FROM REGION", _cache_with_confidence(0.5), LIMITS)
    inspected = inspect_query(
        "SELECT R_NAME FROM REGION", _cache_with_confidence(0.49), LIMITS
    )
    assert inspected.warnings


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT * FROM REGION",
        "WITH x AS (SELECT R_NAME FROM REGION) SELECT R_NAME FROM x",
        "SELECT t.R_NAME FROM (SELECT R_NAME FROM REGION) t",
    ],
)
def test_sub_threshold_warnings_survive_star_cte_and_subquery(sql: str):
    inspected = inspect_query(sql, _cache_with_confidence(0.3), LIMITS)
    assert any("REGION.R_NAME" in w for w in inspected.warnings)


def test_measuring_aggregate_over_sub_threshold_flag_carries_no_warning():
    # The statistic path is as clean as ever: no value crosses, nothing to flag.
    inspected = inspect_query(
        "SELECT COUNT(DISTINCT R_NAME) FROM REGION", _cache_with_confidence(0.3), LIMITS
    )
    assert inspected.warnings == []


def test_refusal_points_at_the_override_path(cache: DexCache):
    message = _refusal("SELECT NAME FROM RAW_HOSTS", cache)
    assert "pii_overrides" in message
    assert ".dex/config.yml" in message


# --- issue #217: the refusal names the override that would clear it -----------


def test_refusal_names_the_exact_override_entry(cache: DexCache):
    """Acceptance: a PII refusal includes the exact override entry for the
    named column, ready to paste under `pii_overrides:`."""

    message = _refusal("SELECT NAME FROM RAW_HOSTS", cache)
    assert "- {column: db.main.RAW_HOSTS.NAME}" in message


def test_refusal_omits_the_pattern_form_when_the_column_does_not_recur(
    cache: DexCache,
):
    # NAME is flagged only on RAW_HOSTS in this cache; nothing here suggests a
    # wider scope is safe, so no pattern form is offered.
    message = _refusal("SELECT NAME FROM RAW_HOSTS", cache)
    assert "column_name:" not in message
    assert "scope:" not in message


@pytest.fixture
def recurring_cache() -> DexCache:
    """The same column name, flagged at the same category, on two tables in
    one schema: the shape a pattern override actually fits."""

    return DexCache(
        datasets=[
            Dataset(
                identifier="db.main.RAW_HOSTS",
                columns=[
                    ColumnProfile(
                        name="NAME",
                        data_type="VARCHAR",
                        pii=PIIFlag(category="name", confidence=0.6),
                    ),
                ],
            ),
            Dataset(
                identifier="db.main.RAW_GUESTS",
                columns=[
                    ColumnProfile(
                        name="NAME",
                        data_type="VARCHAR",
                        pii=PIIFlag(category="name", confidence=0.6),
                    ),
                ],
            ),
        ]
    )


def test_refusal_includes_the_pattern_form_when_the_column_recurs(
    recurring_cache: DexCache,
):
    """Acceptance: the pattern form is included when the column shape
    suggests it recurs across tables."""

    message = _refusal("SELECT NAME FROM RAW_HOSTS", recurring_cache)
    assert "- {column: db.main.RAW_HOSTS.NAME}" in message
    assert "- {column_name: NAME, scope: db.main.*}" in message
    assert "recurs across tables" in message


def test_pattern_scope_is_never_wider_than_the_recurring_column_s_own_schema(
    recurring_cache: DexCache,
):
    # The suggested scope is this column's own schema with the table wild-
    # carded, not a blanket "*": dex never claims a wider blast radius than
    # the evidence (another flagged dataset in the same schema) supports.
    message = _refusal("SELECT NAME FROM RAW_HOSTS", recurring_cache)
    assert "scope: db.main.*" in message
    assert "scope: *" not in message


def test_recurrence_requires_the_same_category_not_just_the_same_name():
    # Two columns sharing a name but flagged under different categories are
    # not the same convention; suggesting a shared scope would be a guess.
    cache = DexCache(
        datasets=[
            Dataset(
                identifier="db.main.RAW_HOSTS",
                columns=[
                    ColumnProfile(
                        name="CODE",
                        data_type="VARCHAR",
                        pii=PIIFlag(category="name", confidence=0.6),
                    ),
                ],
            ),
            Dataset(
                identifier="db.main.RAW_ORDERS",
                columns=[
                    ColumnProfile(
                        name="CODE",
                        data_type="VARCHAR",
                        pii=PIIFlag(category="government_id", confidence=0.9),
                    ),
                ],
            ),
        ]
    )
    message = _refusal("SELECT CODE FROM RAW_HOSTS", cache)
    assert "column_name:" not in message


def test_refusal_suggests_one_entry_per_blocking_column(cache: DexCache):
    """Two columns refused together each get their own named suggestion, not
    one blended entry."""

    extended = DexCache(
        datasets=[
            Dataset(
                identifier=cache.datasets[0].identifier,
                columns=[
                    *cache.datasets[0].columns,
                    ColumnProfile(
                        name="EMAIL",
                        data_type="VARCHAR",
                        pii=PIIFlag(category="email", confidence=0.9),
                    ),
                ],
            ),
            *cache.datasets[1:],
        ]
    )
    message = _refusal("SELECT NAME, EMAIL FROM RAW_HOSTS", extended)
    assert "- {column: db.main.RAW_HOSTS.NAME}" in message
    assert "- {column: db.main.RAW_HOSTS.EMAIL}" in message


def test_stale_cache_refusal_hints_at_reprofiling():
    from exmergo_dex_core.cache import CACHE_SCHEMA_VERSION

    stale = _cache_with_confidence(0.6)
    stale.schema_version = CACHE_SCHEMA_VERSION - 1
    with pytest.raises(QueryRefusedError) as excinfo:
        inspect_query("SELECT R_NAME FROM REGION", stale, LIMITS)
    assert "re-profile" in str(excinfo.value)

    current = _cache_with_confidence(0.6)
    with pytest.raises(QueryRefusedError) as excinfo:
        inspect_query("SELECT R_NAME FROM REGION", current, LIMITS)
    assert "re-profile" not in str(excinfo.value)


def test_sub_threshold_column_qualifies_as_a_recovery_twin():
    cache = DexCache(
        datasets=[
            Dataset(
                identifier="db.main.PRODUCTS",
                columns=[
                    ColumnProfile(
                        name="NAME",
                        data_type="VARCHAR",
                        pii=PIIFlag(category="name", confidence=0.6),
                    ),
                ],
            ),
            Dataset(
                identifier="db.main.INVENTORY_ITEMS",
                columns=[
                    ColumnProfile(
                        name="PRODUCT_NAME",
                        data_type="VARCHAR",
                        pii=PIIFlag(category="name", confidence=0.3),
                    ),
                ],
            ),
        ]
    )
    with pytest.raises(QueryRefusedError) as excinfo:
        inspect_query("SELECT NAME FROM PRODUCTS", cache, LIMITS)
    assert "INVENTORY_ITEMS.PRODUCT_NAME" in str(excinfo.value)


# --- FROM-clause unnest: reshape without smuggling -------------------------------


@pytest.fixture
def json_cache() -> DexCache:
    """A JSON-bearing table: ATTRS is clear, PROFILE is flagged above the block
    threshold, and HINT sits below it (projects with a warning)."""

    return DexCache(
        datasets=[
            Dataset(
                identifier="db.main.RAW_HOSTS",
                columns=[
                    ColumnProfile(name="ID", data_type="INTEGER"),
                    ColumnProfile(name="ATTRS", data_type="JSON"),
                    ColumnProfile(
                        name="PROFILE",
                        data_type="JSON",
                        pii=PIIFlag(category="name", confidence=0.6),
                    ),
                    ColumnProfile(
                        name="HINT",
                        data_type="JSON",
                        pii=PIIFlag(category="name", confidence=0.3),
                    ),
                ],
            ),
        ]
    )


UNNEST_ALLOWED = [
    (
        "bigquery",
        "SELECT k, COUNT(*) AS n FROM RAW_HOSTS, UNNEST(JSON_KEYS(ATTRS)) AS k "
        "GROUP BY k ORDER BY n DESC",
    ),
    (
        "bigquery",
        "SELECT k, pos FROM RAW_HOSTS, UNNEST(JSON_KEYS(ATTRS)) AS k WITH OFFSET pos",
    ),
    (
        "bigquery",
        "SELECT e FROM RAW_HOSTS, UNNEST(JSON_EXTRACT_ARRAY(ATTRS, '$.tags')) AS e",
    ),
    ("bigquery", "SELECT e FROM RAW_HOSTS, UNNEST(ATTRS) AS e"),
    (
        "snowflake",
        "SELECT f.key, f.value FROM RAW_HOSTS, LATERAL FLATTEN(input => ATTRS) f",
    ),
    (
        "snowflake",
        "SELECT f.value FROM RAW_HOSTS, TABLE(FLATTEN(input => ATTRS)) f",
    ),
    (
        "snowflake",
        "SELECT f.value FROM RAW_HOSTS r, LATERAL FLATTEN(input => r.ATTRS:items) f",
    ),
    (
        "databricks",
        "SELECT k FROM RAW_HOSTS LATERAL VIEW EXPLODE(json_object_keys(ATTRS)) x AS k",
    ),
    (
        "databricks",
        "SELECT e.key, e.value FROM RAW_HOSTS, LATERAL variant_explode(ATTRS) e",
    ),
    (
        "databricks",
        "SELECT e.value FROM RAW_HOSTS, "
        "LATERAL explode(from_json(ATTRS, 'map<string,string>')) e",
    ),
    (
        "postgres",
        "SELECT k, COUNT(*) FROM RAW_HOSTS, jsonb_object_keys(ATTRS) AS k GROUP BY k",
    ),
    (
        "postgres",
        "SELECT e.k, e.v FROM RAW_HOSTS "
        "CROSS JOIN LATERAL jsonb_each(ATTRS) AS e(k, v)",
    ),
    ("postgres", "SELECT e FROM RAW_HOSTS, jsonb_array_elements(ATTRS) AS e"),
    ("redshift", "SELECT elem FROM RAW_HOSTS r, r.ATTRS AS elem"),
    ("redshift", "SELECT e FROM RAW_HOSTS r, r.ATTRS.items AS e"),
    ("redshift", "SELECT k, v FROM RAW_HOSTS r, UNPIVOT r.ATTRS AS v AT k"),
    (
        "duckdb",
        "SELECT k, COUNT(*) FROM RAW_HOSTS, UNNEST(json_keys(ATTRS)) AS u(k) "
        "GROUP BY k",
    ),
    ("duckdb", "SELECT unnest FROM RAW_HOSTS, UNNEST(json_keys(ATTRS))"),
    ("duckdb", "SELECT e FROM RAW_HOSTS, UNNEST(json_extract(ATTRS, '$.a')) AS u(e)"),
]


@pytest.mark.parametrize(("dialect", "sql"), UNNEST_ALLOWED)
def test_unnest_allowed(dialect: str, sql: str, json_cache: DexCache):
    inspected = inspect_query(sql, json_cache, LIMITS, dialect=dialect)
    assert inspected.tables == ["db.main.RAW_HOSTS"]
    assert not inspected.warnings


UNNEST_REFUSED = [
    (
        "databricks",
        "SELECT e.value FROM RAW_HOSTS, "
        "LATERAL explode(from_json((SELECT ATTRS FROM RAW_HOSTS), "
        "'map<string,string>')) e",
        "table or subquery",
    ),
    (
        "databricks",
        "SELECT e.value FROM RAW_HOSTS, "
        "LATERAL explode(from_json(some_udf(ATTRS), 'map<string,string>')) e",
        "not a permitted",
    ),
    (
        "bigquery",
        "SELECT e FROM RAW_HOSTS, UNNEST((SELECT ATTRS FROM RAW_HOSTS)) AS e",
        "not permitted",
    ),
    (
        "snowflake",
        "SELECT f.value FROM RAW_HOSTS, "
        "LATERAL FLATTEN(input => (SELECT ATTRS FROM RAW_HOSTS)) f",
        "table or subquery",
    ),
    (
        "databricks",
        "SELECT e.value FROM RAW_HOSTS, "
        "LATERAL explode((SELECT ATTRS FROM RAW_HOSTS)) e",
        "table or subquery",
    ),
    (
        "postgres",
        "SELECT k FROM RAW_HOSTS, "
        "jsonb_object_keys((SELECT ATTRS FROM RAW_HOSTS)) AS k",
        "table or subquery",
    ),
    ("duckdb", "SELECT e FROM RAW_HOSTS, UNNEST([1, 2]) AS u(e)", "not permitted"),
    (
        "bigquery",
        "SELECT e FROM RAW_HOSTS, UNNEST(GENERATE_ARRAY(1, 1000000)) AS e",
        "not permitted",
    ),
    (
        "bigquery",
        "SELECT e FROM RAW_HOSTS, UNNEST(SPLIT(ATTRS, ',')) AS e",
        "not permitted",
    ),
    (
        "postgres",
        "SELECT k FROM RAW_HOSTS, some_udf(ATTRS) AS k",
        "not permitted",
    ),
    (
        "bigquery",
        "SELECT k FROM UNNEST(JSON_KEYS(t.ATTRS)) AS k, RAW_HOSTS t",
        "unknown table or alias",
    ),
    (
        "bigquery",
        "SELECT k FROM RAW_HOSTS, UNNEST(JSON_KEYS(NOPE)) AS k",
        "not in any queried table's profile",
    ),
    (
        "duckdb",
        "SELECT 1 FROM RAW_HOSTS, UNNEST(json_keys(ATTRS)), UNNEST(json_keys(ATTRS))",
        "duplicate source alias",
    ),
    # An unknown qualifier does not even parse as navigation: sqlglot reads
    # x.ATTRS as a table reference, so the cache gate refuses it.
    (
        "redshift",
        "SELECT elem FROM RAW_HOSTS r, x.ATTRS AS elem",
        "not in the exploration cache",
    ),
]


@pytest.mark.parametrize(("dialect", "sql", "fragment"), UNNEST_REFUSED)
def test_unnest_refused(dialect: str, sql: str, fragment: str, json_cache: DexCache):
    with pytest.raises(QueryRefusedError) as excinfo:
        inspect_query(sql, json_cache, LIMITS, dialect=dialect)
    assert fragment.lower() in str(excinfo.value).lower()


UNNEST_PII_BLOCKED = [
    (
        "databricks",
        "SELECT e.value FROM RAW_HOSTS, "
        "LATERAL explode(from_json(PROFILE, 'map<string,string>')) e",
    ),
    ("bigquery", "SELECT k FROM RAW_HOSTS, UNNEST(JSON_KEYS(PROFILE)) AS k"),
    ("bigquery", "SELECT pos FROM RAW_HOSTS, UNNEST(PROFILE) AS e WITH OFFSET pos"),
    ("snowflake", "SELECT f.index FROM RAW_HOSTS, LATERAL FLATTEN(input => PROFILE) f"),
    ("databricks", "SELECT e.key FROM RAW_HOSTS, LATERAL variant_explode(PROFILE) e"),
    ("postgres", "SELECT k FROM RAW_HOSTS, jsonb_object_keys(PROFILE) AS k"),
    ("redshift", "SELECT v FROM RAW_HOSTS r, UNPIVOT r.PROFILE AS v AT k"),
    ("redshift", "SELECT k FROM RAW_HOSTS r, UNPIVOT r.PROFILE AS v AT k"),
    ("duckdb", "SELECT k FROM RAW_HOSTS, UNNEST(json_keys(PROFILE)) AS u(k)"),
    (
        "bigquery",
        "SELECT * FROM RAW_HOSTS, UNNEST(JSON_KEYS(ATTRS)) AS k",  # * pulls PROFILE
    ),
]


@pytest.mark.parametrize(("dialect", "sql"), UNNEST_PII_BLOCKED)
def test_unnest_output_carries_the_source_taint(
    dialect: str, sql: str, json_cache: DexCache
):
    with pytest.raises(QueryRefusedError) as excinfo:
        inspect_query(sql, json_cache, LIMITS, dialect=dialect)
    assert "PROFILE" in str(excinfo.value)


@pytest.mark.parametrize(
    ("dialect", "sql"),
    [
        (
            "bigquery",
            "SELECT COUNT(DISTINCT k) FROM RAW_HOSTS, UNNEST(JSON_KEYS(PROFILE)) AS k",
        ),
        (
            "snowflake",
            "SELECT COUNT(f.key) FROM RAW_HOSTS, LATERAL FLATTEN(input => PROFILE) f",
        ),
    ],
)
def test_measuring_aggregate_still_cuts_the_unnest_taint(
    dialect: str, sql: str, json_cache: DexCache
):
    inspected = inspect_query(sql, json_cache, LIMITS, dialect=dialect)
    assert inspected.tables == ["db.main.RAW_HOSTS"]


def test_sub_threshold_flag_flows_through_the_unnest_as_a_warning(
    json_cache: DexCache,
):
    inspected = inspect_query(
        "SELECT k FROM RAW_HOSTS, UNNEST(JSON_KEYS(HINT)) AS k",
        json_cache,
        LIMITS,
        dialect="bigquery",
    )
    assert any("HINT" in warning for warning in inspected.warnings)


# --- FROM-clause VALUES: literal rows, no cache needed ----------------------------


VALUES_ALLOWED = [
    (
        "duckdb",
        "SELECT ID, w.window_days FROM RAW_HOSTS "
        "CROSS JOIN (VALUES (7), (28)) AS w (window_days)",
    ),
    (
        "postgres",
        "SELECT h.ID, w.window_days FROM RAW_HOSTS h, "
        "(VALUES (7), (28)) AS w (window_days) WHERE w.window_days > 7",
    ),
    (
        "snowflake",
        "SELECT ID, n, label FROM RAW_HOSTS "
        "CROSS JOIN (VALUES (7, 'week'), (28, 'month')) AS w (n, label)",
    ),
    ("duckdb", "SELECT w.* FROM RAW_HOSTS, (VALUES (7), (28)) AS w (window_days)"),
    (
        "duckdb",
        "SELECT w.v FROM RAW_HOSTS, (VALUES (-1, NULL, TRUE, 'x')) AS w (v, a, b, c)",
    ),
    ("duckdb", "SELECT w.v FROM RAW_HOSTS, (VALUES (-(1))) AS w (v)"),
    (
        "clickhouse",
        "SELECT w.n FROM RAW_HOSTS, "
        "(VALUES (7, 'week'), (28, 'month')) AS w (n, label)",
    ),
]


@pytest.mark.parametrize(("dialect", "sql"), VALUES_ALLOWED)
def test_values_source_allowed(dialect: str, sql: str, json_cache: DexCache):
    inspected = inspect_query(sql, json_cache, LIMITS, dialect=dialect)
    assert inspected.tables == ["db.main.RAW_HOSTS"]
    assert not inspected.warnings


VALUES_REFUSED = [
    # A VALUES list with unnamed columns would resolve by a dialect's positional
    # default; the firewall will not guess names.
    ("duckdb", "SELECT * FROM RAW_HOSTS, (VALUES (7), (28)) AS w", "name its columns"),
    ("duckdb", "SELECT * FROM RAW_HOSTS, (VALUES (7), (28))", "name its columns"),
    # A row that reads a column or a subquery is a side door around resolution.
    (
        "duckdb",
        "SELECT w.v FROM RAW_HOSTS, (VALUES (PROFILE)) AS w (v)",
        "must be plain literals",
    ),
    (
        "duckdb",
        "SELECT w.v FROM RAW_HOSTS, "
        "(VALUES ((SELECT PROFILE FROM RAW_HOSTS))) AS w (v)",
        "must be plain literals",
    ),
    # Constant expressions are not literals either.
    (
        "duckdb",
        "SELECT w.v FROM RAW_HOSTS, (VALUES (1 + 1)) AS w (v)",
        "must be plain literals",
    ),
    (
        "duckdb",
        "SELECT w.v FROM RAW_HOSTS, (VALUES (UPPER('a'))) AS w (v)",
        "must be plain literals",
    ),
    (
        "duckdb",
        "SELECT w.v FROM RAW_HOSTS, (VALUES (-'x')) AS w (v)",
        "must be plain literals",
    ),
    (
        "duckdb",
        "SELECT w.v FROM RAW_HOSTS, (VALUES (DATE '2020-01-01')) AS w (v)",
        "must be plain literals",
    ),
    # Only a one-element tuple is unwrapped: a column cannot ride in a second slot.
    (
        "clickhouse",
        "SELECT w.v FROM RAW_HOSTS, (VALUES ((1, PROFILE))) AS w (v)",
        "must be plain literals",
    ),
    (
        "clickhouse",
        "SELECT w.v FROM RAW_HOSTS, (VALUES (1 + 1)) AS w (v)",
        "must be plain literals",
    ),
    # Its columns are the only names it has: a stray column is still unknown.
    (
        "duckdb",
        "SELECT w.nope FROM RAW_HOSTS, (VALUES (7)) AS w (window_days)",
        "does not exist",
    ),
]


@pytest.mark.parametrize(("dialect", "sql", "fragment"), VALUES_REFUSED)
def test_values_source_refused(
    dialect: str, sql: str, fragment: str, json_cache: DexCache
):
    with pytest.raises(QueryRefusedError) as excinfo:
        inspect_query(sql, json_cache, LIMITS, dialect=dialect)
    assert fragment.lower() in str(excinfo.value).lower()


def test_values_source_does_not_launder_a_flagged_column(json_cache: DexCache):
    """Joining a VALUES list changes nothing about what the tables carry: a
    flagged column projected beside it is still refused as itself."""

    with pytest.raises(QueryRefusedError) as excinfo:
        inspect_query(
            "SELECT PROFILE, w.window_days FROM RAW_HOSTS, "
            "(VALUES (7)) AS w (window_days)",
            json_cache,
            LIMITS,
            dialect="duckdb",
        )
    assert "PROFILE" in str(excinfo.value)


# --- what a statement reads, ahead of the guard ----------------------------------


def test_referenced_relations_names_what_the_statement_reads():
    """The pre-pass the on-demand profiler resolves against.

    It reports names, not verdicts, so it must agree with the firewall about what
    counts as a relation and stay silent about everything else.
    """

    from exmergo_dex_core.guards.sql_guard import referenced_relations

    assert referenced_relations("SELECT 1") == []
    assert referenced_relations("SELECT * FROM orders") == ["orders"]
    assert referenced_relations("SELECT * FROM db.main.orders") == ["db.main.orders"]
    # Joins and subqueries are read too, and each name appears once.
    assert referenced_relations(
        "SELECT * FROM a JOIN b ON a.id = b.id "
        "WHERE a.id IN (SELECT id FROM c) AND b.id IN (SELECT id FROM a)"
    ) == ["a", "b", "c"]


def test_referenced_relations_excludes_ctes_but_not_their_qualified_namesakes():
    """A CTE is defined by the statement, so calling one a relation would invent a
    missing table. Only an unqualified reference can be a CTE, so a qualified name
    of the same spelling is still a relation."""

    from exmergo_dex_core.guards.sql_guard import referenced_relations

    assert referenced_relations(
        "WITH orders AS (SELECT * FROM raw_orders) SELECT * FROM orders"
    ) == ["raw_orders"]
    assert referenced_relations(
        "WITH orders AS (SELECT 1 AS n) SELECT * FROM orders, db.main.orders"
    ) == ["db.main.orders"]


def test_referenced_relations_is_silent_where_it_cannot_speak():
    """Unparseable input belongs to the guards that parse for policy, and a
    table-valued function is not an object anyone could profile."""

    from exmergo_dex_core.guards.sql_guard import referenced_relations

    assert referenced_relations("SELECT FROM WHERE ((") == []
    assert (
        referenced_relations("SELECT * FROM generate_series(1, 10)", dialect="postgres")
        == []
    )


def test_refusal_says_why_a_refined_name_flag_still_blocks(cache: DexCache):
    """#647: a generic name flag value evidence could not settle says so, so the
    reader learns why the flag held rather than only that it did."""

    (hosts, *_rest) = cache.datasets
    hosts.columns[1].pii = PIIFlag(
        category="name", confidence=0.6, refinement="unsettled"
    )
    message = _refusal("SELECT NAME FROM RAW_HOSTS", cache)
    assert "value-shape evidence did not clear RAW_HOSTS.NAME (name)" in message
    assert "no shape rule settled whether its values name people" in message


def test_refusal_without_a_refinement_adds_no_verdict(cache: DexCache):
    message = _refusal("SELECT NAME FROM RAW_HOSTS", cache)
    assert "value-shape evidence" not in message


# --- a flagged column under another name, or under none ----------------------------

# Each shape is written over a table: RAW_HOSTS, whose NAME is flagged, must be
# refused, and CLEAR, the same two columns with no flag, must still run. The
# second half is what keeps the rule from refusing the syntax itself.
RENAMING_SHAPES = {
    "subquery column list": (
        "SELECT s.a FROM (SELECT ID AS a, NAME AS b FROM {t}) AS s(b, a)"
    ),
    "subquery list of another length": (
        "SELECT s.x FROM (SELECT NAME AS a, ID AS b FROM {t}) AS s(x)"
    ),
    "subquery list over a star": "SELECT s.a FROM (SELECT * FROM {t}) AS s(a, b)",
    "cte column list": (
        "WITH c(b, a) AS (SELECT ID AS a, NAME AS b FROM {t}) SELECT a FROM c"
    ),
    "list on a cte reference": (
        "WITH c AS (SELECT ID AS a, NAME AS b FROM {t}) SELECT r.a FROM c AS r(b, a)"
    ),
    "list over a union": (
        "SELECT s.a FROM (SELECT ID AS a, NAME AS b FROM {t} "
        "UNION ALL SELECT ID, NAME FROM {t}) AS s(b, a)"
    ),
    "table column list": "SELECT r.ID FROM {t} AS r(NAME, ID)",
    "table column list, new names": "SELECT r.x FROM {t} AS r(w, x)",
}

DUCKDB_SHAPES = {
    "union by name": (
        "SELECT a FROM (SELECT 0 AS b, 'x' AS a "
        "UNION ALL BY NAME SELECT NAME AS a, ID AS b FROM {t})"
    ),
    "union by name, column on one side": (
        "SELECT NAME FROM (SELECT 0 AS n UNION ALL BY NAME SELECT NAME FROM {t})"
    ),
    "star replace": "SELECT ID FROM (SELECT * REPLACE (NAME AS ID) FROM {t})",
    "qualified star replace": (
        "SELECT ID FROM (SELECT r.* REPLACE (r.NAME AS ID) FROM {t} AS r)"
    ),
    "star rename": "SELECT x FROM (SELECT * RENAME (NAME AS x) FROM {t})",
    "star exclude under a union": (
        "SELECT p FROM (SELECT * EXCLUDE (r) FROM (SELECT 1 AS p, 2 AS q, 3 AS r) "
        "UNION ALL SELECT * EXCLUDE (ID) FROM (SELECT ID, NAME, 1 AS z FROM {t}))"
    ),
    "columns by pattern": "SELECT COLUMNS('N.*') FROM {t}",
    "columns by lambda": "SELECT COLUMNS(c -> c LIKE 'N%') FROM {t}",
    "columns inside a function": "SELECT upper(COLUMNS('N.*')) FROM {t}",
    "column by position": "SELECT #2 FROM {t}",
    "column by position, inside an expression": "SELECT #2 || '' AS x FROM {t}",
}


@pytest.fixture
def clear_twin_cache(cache: DexCache) -> DexCache:
    cache.datasets.append(
        Dataset(
            identifier="db.main.CLEAR",
            columns=[
                ColumnProfile(name="ID", data_type="INTEGER"),
                ColumnProfile(name="NAME", data_type="VARCHAR"),
            ],
        )
    )
    return cache


def _assert_only_the_flag_decides(sql: str, cache: DexCache, dialect: str) -> None:
    with pytest.raises(QueryRefusedError, match="PII-flagged"):
        inspect_query(sql.format(t="RAW_HOSTS"), cache, LIMITS, dialect=dialect)
    assert inspect_query(sql.format(t="CLEAR"), cache, LIMITS, dialect=dialect)


@pytest.mark.parametrize("dialect", ["duckdb", "postgres", "redshift", "snowflake"])
@pytest.mark.parametrize("sql", RENAMING_SHAPES.values(), ids=RENAMING_SHAPES)
def test_a_column_list_does_not_hide_a_flag(
    sql: str, dialect: str, clear_twin_cache: DexCache
):
    _assert_only_the_flag_decides(sql, clear_twin_cache, dialect)


@pytest.mark.parametrize("sql", DUCKDB_SHAPES.values(), ids=DUCKDB_SHAPES)
def test_a_column_chosen_another_way_keeps_its_flag(
    sql: str, clear_twin_cache: DexCache
):
    _assert_only_the_flag_decides(sql, clear_twin_cache, "duckdb")


def test_a_snowflake_positional_reference_keeps_every_flag(clear_twin_cache: DexCache):
    _assert_only_the_flag_decides("SELECT $2 FROM {t}", clear_twin_cache, "snowflake")


def test_a_column_list_that_moves_no_flag_still_runs(cache: DexCache):
    """An exact list is followed by position, so the clean column stays clean."""

    sql = "SELECT s.x FROM (SELECT ID, NAME FROM RAW_HOSTS) AS s(x, y)"
    assert inspect_query(sql, cache, LIMITS)


def test_a_column_chosen_by_position_can_still_be_counted(cache: DexCache):
    assert inspect_query("SELECT COUNT(#2) FROM RAW_HOSTS", cache, LIMITS)


@pytest.mark.parametrize(
    "sql",
    [
        "WITH \"raw_Hosts\" AS (SELECT 'x' AS NAME) SELECT NAME FROM RAW_HOSTS",
        "WITH \"RAW_HOSTS\" AS (SELECT 'x' AS NAME) SELECT NAME FROM RAW_HOSTS",
        "WITH raw_hosts AS (SELECT 'x' AS NAME) SELECT NAME FROM \"RAW_HOSTS\"",
    ],
)
def test_a_quoted_cte_that_may_not_shadow_the_table_is_refused(sql, cache: DexCache):
    for dialect in ("duckdb", "postgres", "snowflake"):
        with pytest.raises(QueryRefusedError, match="may name the CTE"):
            inspect_query(sql, cache, LIMITS, dialect=dialect)


@pytest.mark.parametrize(
    "sql",
    [
        "WITH raw_hosts AS (SELECT 'x' AS NAME) SELECT NAME FROM RAW_HOSTS",
        'WITH "raw_hosts" AS (SELECT 1 AS n) SELECT n FROM "raw_hosts"',
        'WITH "Recent" AS (SELECT ID FROM RAW_HOSTS) SELECT ID FROM recent',
    ],
)
def test_a_cte_whose_name_is_not_in_doubt_is_read(sql: str, cache: DexCache):
    assert inspect_query(sql, cache, LIMITS, dialect="postgres")


def test_recursive_cte_star_keeps_alias_renaming_conservative(
    clear_twin_cache: DexCache,
):
    """A recursive CTE does not lose track that its columns came from a star,
    whose order in the cache is not promised to be the table's."""

    sql = (
        "WITH RECURSIVE c AS (SELECT * FROM {t} UNION ALL SELECT ID, NAME FROM c) "
        "SELECT r.a FROM c AS r(a, b)"
    )
    _assert_only_the_flag_decides(sql, clear_twin_cache, "duckdb")
