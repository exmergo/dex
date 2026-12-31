# ruff: noqa: S608 - compiled model SQL, read and never run
"""The JSON path on a column edge, and what reads each path of a column (#2128)."""

from __future__ import annotations

import json
import re
from pathlib import Path

import pytest

pytest.importorskip("sqlglot")

from exmergo_dex_core.explore import json_paths
from exmergo_dex_core.explore.json_paths import PRESENCE, touches
from exmergo_dex_core.explore.json_shape import parse_path
from exmergo_dex_core.explore.lineage import compose, strict_schema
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
RAW = "source.shop.raw.orders"


def manifest(
    models: dict[str, str | tuple[str, list[str]]], dialect: str = "duckdb"
) -> dict:
    """A manifest of models by name, each its SQL and its parents (the raw table when
    none is named)."""

    nodes, parent_map = {}, {}
    for name, given in models.items():
        sql, parents = given if isinstance(given, tuple) else (given, [])
        uid = f"model.shop.{name}"
        nodes[uid] = {
            "resource_type": "model",
            "name": name,
            "package_name": "shop",
            "unique_id": uid,
            "relation_name": f"db.dev.{name}",
            "compiled_code": sql,
            "config": {"materialized": "table"},
            "columns": {},
            "depends_on": {"nodes": [f"model.shop.{p}" for p in parents] or [RAW]},
        }
        parent_map[uid] = nodes[uid]["depends_on"]["nodes"]
    return {
        "metadata": {"adapter_type": dialect, "project_name": "shop"},
        "nodes": nodes,
        "sources": {
            RAW: {
                "resource_type": "source",
                "source_name": "raw",
                "name": "orders",
                "package_name": "shop",
                "unique_id": RAW,
                "relation_name": "db.raw.orders",
                "columns": {},
            }
        },
        "metrics": {},
        "semantic_models": {},
        "parent_map": parent_map,
    }


def answer(models, dialect: str = "duckdb", **options) -> dict:
    result = compose(
        manifest(models, dialect),
        column="raw.orders.payload",
        json_paths=True,
        full=True,
        **options,
    )
    return result.data()


def readers(models, dialect: str = "duckdb") -> dict[str, list[str]]:
    """Each path read, with its readers as ``model.column`` or ``model (rows)``."""

    found = answer(models, dialect)["json_paths"]
    out = {}
    for entry in found["paths"]:
        out[entry["path"]] = [
            r["node"].rsplit(".", 1)[-1]
            + (f".{r['column'].lower()}" if r["column"] else f" ({r['reads']})")
            + ("?" if r["presence_only"] else "")
            for r in entry["readers"]
        ]
    return out


def pairs(sql: str, dialect: str = "duckdb") -> set[tuple[str, str, str | None]]:
    data = compose(manifest({"m": sql}, dialect), columns=True, full=True).data()
    [edge] = data["edges"]
    return {
        (p["from"].lower(), p["to"].lower(), p.get("json_path"))
        for p in edge["columns"]
    }


def codes(models, dialect: str = "duckdb") -> set[tuple[str, str | None]]:
    found = answer(models, dialect)["json_paths"]
    assert (found["completeness"] == "incomplete") == bool(found["indeterminate"])
    return {(e["reason_code"], e["json_path"]) for e in found["indeterminate"]}


# --- what the issue asks for -----------------------------------------------

#: One statement, as each dialect spells it, in each of the ways it does.
SPELLINGS = [
    ("duckdb", "json_value(payload, '$.a.b')"),
    ("duckdb", "json_extract_string(payload, '$.a.b')"),
    ("duckdb", "payload->>'$.a.b'"),
    ("duckdb", "payload->'a'->>'b'"),
    ("duckdb", "coalesce(payload->'a'->>'b', 'x')"),
    ("duckdb", "json_extract_string(payload, '/a/b')"),
    ("duckdb", "cast(payload as json)->'a'->>'b'"),
    ("bigquery", "json_value(payload, '$.a.b')"),
    ("bigquery", "json_extract_scalar(payload, \"$['a']['b']\")"),
    ("bigquery", "json_value(json_query(payload, '$.a'), '$.b')"),
    ("bigquery", "string(parse_json(payload).a.b)"),
    ("bigquery", "lax_string(safe.parse_json(payload)['a']['b'])"),
    ("snowflake", "parse_json(payload):a.b::string"),
    ("snowflake", "get_path(parse_json(payload), 'a.b')::string"),
    ("snowflake", "json_extract_path_text(payload, 'a.b')"),
    ("snowflake", "get(parse_json(payload):a, 'b')::string"),
    ("databricks", "payload:a.b"),
    ("databricks", "get_json_object(payload, '$.a.b')"),
    ("databricks", "try_variant_get(parse_json(payload), '$.a.b', 'string')"),
    ("databricks", "from_json(payload, 'a struct<b:string>').a.b"),
    ("postgres", "payload::jsonb->'a'->>'b'"),
    ("postgres", "coalesce(payload->'a'->>'b', 'x')"),
    ("postgres", "payload::jsonb #>> '{a,b}'"),
    ("postgres", "payload::jsonb #>> array['a', 'b']"),
    ("postgres", "jsonb_extract_path_text(payload::jsonb, 'a', 'b')"),
    ("redshift", "json_extract_path_text(payload, 'a', 'b')"),
    ("redshift", "json_extract_path_text(payload, 'a', 'b', true)"),
    ("redshift", "json_parse(payload).a.b::varchar"),
    ("clickhouse", "JSONExtractString(payload, 'a', 'b')"),
    ("clickhouse", "JSON_VALUE(payload, '$.a.b')"),
    ("clickhouse", "JSONExtract(payload, 'a', 'b', 'String')"),
    ("trino", "json_extract_scalar(payload, '$.a.b')"),
    ("trino", "json_value(payload, 'lax $.a.b')"),
    ("trino", 'json_extract_scalar(json_parse(payload), \'$["a"]["b"]\')'),
]


@pytest.mark.parametrize("dialect, spelled", SPELLINGS)
def test_each_spelling_is_one_edge_with_the_same_path(dialect, spelled):
    sql = f"select {spelled} as b from db.raw.orders"
    assert pairs(sql, dialect) == {("payload", "b", "$.a.b")}
    assert readers({"m": sql}, dialect) == {"$.a.b": ["m.b"]}


PARSED = {
    "duckdb": ("cast(payload as json)", "doc->>'$.a.b'"),
    "bigquery": ("parse_json(payload)", "json_value(doc, '$.a.b')"),
    "snowflake": ("try_parse_json(payload)", "doc:a.b::string"),
    "databricks": ("parse_json(payload)", "doc:a.b::string"),
    "postgres": ("payload::jsonb", "doc->'a'->>'b'"),
    "redshift": ("json_parse(payload)", "doc.a.b"),
    "clickhouse": ("ifNull(payload, '')", "JSONExtractString(doc, 'a', 'b')"),
    "trino": ("json_parse(payload)", "json_extract_scalar(doc, '$.a.b')"),
}


@pytest.mark.parametrize("dialect", DIALECTS)
def test_a_parse_in_one_cte_and_a_read_in_the_next_is_the_same_edge(dialect):
    parse, read = PARSED[dialect]
    sql = (
        f"with p as (select {parse} as doc from db.raw.orders) "
        f"select {read} as b from p"
    )
    assert pairs(sql, dialect) == {("payload", "b", "$.a.b")}
    assert readers({"m": sql}, dialect) == {"$.a.b": ["m.b"]}


def test_a_coalesce_over_two_paths_is_an_edge_for_each():
    sql = "select coalesce(payload->>'a', payload->>'b') as x from db.raw.orders"
    assert pairs(sql) == {("payload", "x", "$.a"), ("payload", "x", "$.b")}


LISTS = [
    (
        "bigquery",
        "select json_value(i, '$.sku') as sku from db.raw.orders, "
        "unnest(json_query_array(payload, '$.items')) as i",
    ),
    (
        "bigquery",
        "select string(i.sku) as sku from db.raw.orders, "
        "unnest(json_query_array(parse_json(payload).items)) as i",
    ),
    (
        "duckdb",
        "select i->>'sku' as sku from db.raw.orders, "
        "unnest(cast(payload->'items' as json[])) as u(i)",
    ),
    (
        "duckdb",
        "select i->>'sku' as sku from (select unnest(from_json(payload->'items', "
        "'[\"json\"]')) as i from db.raw.orders)",
    ),
    (
        "duckdb",
        "select i->>'sku' as sku from (select unnest(json_extract(payload, "
        "'$.items[*]')) as i from db.raw.orders)",
    ),
    (
        "duckdb",
        "select e.value->>'sku' as sku from db.raw.orders, "
        "json_each(payload, '$.items') as e",
    ),
    (
        "snowflake",
        "select f.value:sku::string as sku from db.raw.orders, "
        "lateral flatten(input => parse_json(payload):items) f",
    ),
    (
        "snowflake",
        "select f.value:sku::string as sku from db.raw.orders, "
        "lateral flatten(input => parse_json(payload), path => 'items') f",
    ),
    (
        "databricks",
        "select i:sku as sku from db.raw.orders "
        "lateral view explode(from_json(payload:items, 'array<string>')) x as i",
    ),
    (
        "databricks",
        "select e.value:sku::string as sku from db.raw.orders, "
        "lateral variant_explode(parse_json(payload):items) e",
    ),
    (
        "postgres",
        "select e->>'sku' as sku from db.raw.orders, "
        "jsonb_array_elements(payload::jsonb->'items') e",
    ),
    (
        "clickhouse",
        "select JSONExtractString(i, 'sku') as sku from db.raw.orders "
        "array join JSONExtractArrayRaw(payload, 'items') as i",
    ),
    (
        "trino",
        "select json_extract_scalar(i, '$.sku') as sku from db.raw.orders "
        "cross join unnest(cast(json_extract(payload, '$.items') as array(json))) "
        "as u(i)",
    ),
]


@pytest.mark.parametrize("dialect, sql", LISTS)
def test_a_column_of_an_unnested_list_is_a_path_under_the_list(dialect, sql):
    found = readers({"m": sql}, dialect)
    assert found["$.items[].sku"] == ["m.sku"], found
    assert set(found) <= {"$.items[].sku", "$.items[]"}, found
    assert ("payload", "sku", "$.items[].sku") in pairs(sql, dialect)


def test_a_list_unnested_in_the_select_list_decides_the_rows():
    sql = "select id, unnest(cast(payload->'items' as json[])) as i from db.raw.orders"
    assert readers({"m": sql}) == {"$.items[]": ["m.i", "m (rows)?"]}
    [edge] = compose(manifest({"m": sql}), columns=True).data()["edges"]
    assert edge["row_columns"] == ["payload"]


def test_a_json_element_lends_no_column_to_a_name_beside_it():
    """Without a profile of the source, `id` could be a field of a struct element. An
    element of a JSON array has no fields to lend."""

    of_json = "select id from db.raw.orders, unnest(json_query_array(payload)) as i"
    assert codes({"m": of_json}, "bigquery") == set()
    of_structs = "select id from db.raw.orders, unnest(items) as i"
    assert codes({"m": of_structs}, "bigquery") == {("ambiguous_column", None)}


def test_a_column_passed_on_whole_is_followed_to_the_model_that_reads_a_path():
    models = {
        "stg": "select id, payload as raw_payload from db.raw.orders",
        "fct": ("select raw_payload->>'$.zone' as zone from db.dev.stg", ["stg"]),
    }
    data = answer(models)
    assert readers(models) == {"$.zone": ["fct.zone"]}
    assert data["json_paths"]["passed_on"] == [
        {"node": "model.shop.stg", "column": "raw_payload"}
    ]
    assert data["json_paths"]["whole_readers"] == []
    [edge] = [e for e in data["edges"] if e["to"] == "model.shop.fct"]
    assert edge["columns"] == [
        {
            "from": "raw_payload",
            "to": "zone",
            "json_path": "$.zone",
            "json_origins": [{"node": RAW, "column": "payload", "json_path": "$.zone"}],
        }
    ]


def test_a_part_handed_on_and_read_further_is_the_whole_path():
    models = {
        "stg": "select payload->'customer' as customer from db.raw.orders",
        "dim": ("select customer->>'id' as id from db.dev.stg", ["stg"]),
        "mart": ("select id from db.dev.dim", ["dim"]),
    }
    # `mart` selects a column already taken out, which reads no path itself.
    assert readers(models) == {
        "$.customer": ["stg.customer"],
        "$.customer.id": ["dim.id"],
    }


@pytest.mark.parametrize(
    "dialect, read",
    [
        ("duckdb", "json_extract(payload, '$.' || field)"),
        ("duckdb", "payload->field"),
        ("bigquery", "json_value(payload, concat('$.', field))"),
        ("bigquery", "json_value(payload, @path)"),
        ("snowflake", "get(parse_json(payload), field)"),
        ("clickhouse", "JSONExtractString(payload, field)"),
    ],
)
def test_a_path_built_at_run_time_is_indeterminate(dialect, read):
    sql = f"select {read} as x from db.raw.orders"
    assert codes({"m": sql}, dialect) == {("json_path_not_literal", None)}
    data = compose(manifest({"m": sql}, dialect), columns=True).data()
    assert data["completeness"] == "incomplete"
    assert [e["reason_code"] for e in data["indeterminate"]] == [
        "json_path_not_literal"
    ]
    # The column itself is known, and stays an edge.
    assert ("payload", "x", None) in pairs(sql, dialect)


def test_each_path_is_listed_once_with_everything_that_reads_it():
    models = {
        "a": "select payload->>'zone' as z from db.raw.orders "
        "where payload->>'status' = 'open'",
        "b": "select upper(payload->>'zone') as z2, payload->>'zone' as z3 "
        "from db.raw.orders",
    }
    assert readers(models) == {
        "$.status": ["a (rows)"],
        "$.zone": ["a.z", "b.z2", "b.z3"],
    }


# --- what is not a path -----------------------------------------------------


@pytest.mark.parametrize(
    "dialect, sql, code",
    [
        ("duckdb", "json_extract(payload, '$..a')", "json_path_unsupported"),
        (
            "clickhouse",
            "simpleJSONExtractString(payload, 'a')",
            "json_path_unsupported",
        ),
        ("duckdb", "json_transform(payload, '{}')", "json_function_unsupported"),
        ("duckdb", "replace(payload, 'NaN', '0')->>'a'", "json_text_rewritten"),
    ],
)
def test_what_no_path_can_be_told_for_says_why(dialect, sql, code):
    found = codes({"m": f"select {sql} as x from db.raw.orders"}, dialect)
    assert found == {(code, None)}


def test_an_unknown_part_keeps_what_is_known_of_it():
    sql = "select payload->'by_user'->user_id as x from db.raw.orders"
    assert codes({"m": sql}) == {("json_path_not_literal", "$.by_user")}


@pytest.mark.parametrize(
    "dialect, read",
    [
        ("bigquery", "customer.address.city"),
        ("duckdb", "customer['city']"),
        ("snowflake", "tags[0]"),
        ("duckdb", "tags[i]"),
    ],
)
def test_a_struct_or_an_array_is_no_json_path(dialect, read):
    sql = f"select {read} as x from db.raw.orders"
    assert {path for _, _, path in pairs(sql, dialect)} == {None}
    data = compose(manifest({"m": sql}, dialect), columns=True).data()
    assert data["completeness"] == "complete"


def test_a_document_built_from_columns_is_not_read_by_path():
    sql = "select json_object('a', amount)->>'a' as x from db.raw.orders"
    assert pairs(sql) == {("amount", "x", None)}
    data = compose(manifest({"m": sql}), columns=True).data()
    assert data["completeness"] == "complete"


# --- the document as a whole ------------------------------------------------


@pytest.mark.parametrize(
    "sql",
    [
        "select md5(payload) as h from db.raw.orders",
        "select distinct payload from db.raw.orders",
        "select id, row_number() over (partition by payload) as n from db.raw.orders",
        # The fields of the type are read, and no path names them.
        "select cast(payload::json as struct(zone varchar)) as s from db.raw.orders",
        'select from_json(payload, \'{"zone": "VARCHAR"}\') as s from db.raw.orders',
    ],
)
def test_a_real_use_of_the_document_reads_it_whole(sql):
    found = answer({"m": sql})["json_paths"]
    assert found["whole_readers"] and found["paths"] == []


@pytest.mark.parametrize(
    "dialect, sql",
    [
        ("duckdb", "select id from db.raw.orders where payload is not null"),
        ("duckdb", "select id from db.raw.orders where json_valid(payload)"),
        ("duckdb", "select count(payload) as n from db.raw.orders"),
        (
            "trino",
            "select id from db.raw.orders where try(json_parse(payload)) is null",
        ),
    ],
)
def test_a_null_or_validity_test_reads_no_path(dialect, sql):
    found = answer({"m": sql}, dialect)["json_paths"]
    assert found["whole_readers"] == found["paths"] == found["passed_on"] == []
    assert found["completeness"] == "complete"


def test_a_key_asked_for_by_name_is_a_read_of_it():
    sql = "select id from db.raw.orders where jsonb_exists(payload::jsonb, {})"
    assert readers({"m": sql.format("'a'")}, "postgres") == {"$.a": ["m (rows)?"]}
    unknown = codes({"m": sql.format("field")}, "postgres")
    assert unknown == {("json_path_not_literal", None)}


@pytest.mark.parametrize(
    "unused, code, path",
    [
        ("json_extract(payload, field)", "json_path_not_literal", None),
        ("payload->'a'->field", "json_path_not_literal", "$.a"),
    ],
)
def test_an_unknown_path_nothing_uses_is_still_said(unused, code, path):
    sql = (
        f"with p as (select payload->'a' as doc, {unused} as unused "
        "from db.raw.orders) select doc->>'x' as x from p"
    )
    assert codes({"m": sql}) == {(code, path)}


def test_a_use_of_a_whole_part_is_not_hidden_by_a_read_inside_it():
    sql = (
        "with p as (select payload->'a' as doc, md5(payload->'a') as unused, "
        "md5(payload) as h from db.raw.orders) select doc->>'x' as x from p"
    )
    found = answer({"m": sql})["json_paths"]
    assert [p["path"] for p in found["paths"]] == ["$.a", "$.a.x"]
    assert [r["reads"] for r in found["whole_readers"]] == ["other"]


def test_a_length_or_a_null_test_of_a_path_reads_that_it_is_there():
    models = {
        "m": "select json_array_length(payload->'items') as n from db.raw.orders "
        "where payload->'customer' is not null"
    }
    assert readers(models) == {"$.customer": ["m (rows)?"], "$.items[]": ["m.n?"]}


# --- an arrow inside a call -------------------------------------------------


@pytest.mark.parametrize("dialect", ["duckdb", "postgres"])
def test_an_arrow_inside_a_call_is_not_a_lambda(dialect):
    """sqlglot reads ``f(payload -> 'a')`` as a lambda, which hid the column."""

    sql = "select coalesce(payload -> 'a', null) as x from db.raw.orders"
    assert pairs(sql, dialect) == {("payload", "x", "$.a")}


def test_a_lambda_is_still_one():
    sql = "select list_transform(tags, t -> 'x') as x from db.raw.orders"
    assert pairs(sql) == {("tags", "x", None)}


def test_every_arrow_of_an_expression_inside_a_call_is_read():
    sql = "select bool_or(payload -> 'a' = payload -> 'b') as x from db.raw.orders"
    assert pairs(sql, "postgres") == {("payload", "x", "$.a"), ("payload", "x", "$.b")}


@pytest.mark.parametrize(
    "call",
    [
        "list_unique(payload -> '$.items[*]')",
        "list_transform(payload -> '$.items[*]', x -> x)",
    ],
)
def test_an_arrow_where_no_function_is_taken_is_an_extraction(call):
    sql = f"select {call} as x from db.raw.orders"
    assert pairs(sql) == {("payload", "x", "$.items[]")}


# --- keys, and the model's own relation -------------------------------------


@pytest.mark.parametrize(
    "dialect, read, path",
    [
        ("duckdb", "payload->>'a.b'", '$."a.b"'),
        ("duckdb", "payload->>'$.\"a[#-1]\"'", '$."a[#-1]"'),
        ("duckdb", "payload->>'$.items[#-1].sku'", "$.items[].sku"),
        ("bigquery", "json_value(payload, '$.\"a.b\".c')", '$."a.b".c'),
        ("bigquery", "json_value(payload, '$.a[0].b')", "$.a[].b"),
        ("bigquery", "string(parse_json(payload).Customer.Id)", "$.Customer.Id"),
        ("snowflake", 'parse_json(payload):"a b"[0]:c::string', '$."a b"[].c'),
        ("databricks", "payload:items[*].sku", "$.items[].sku"),
        ("duckdb", "payload->>'$.by_user.*.name'", "$.by_user.*.name"),
        (
            "clickhouse",
            "JSONExtractString(payload, 'items', 1, 'sku')",
            "$.items[].sku",
        ),
    ],
)
def test_a_path_is_written_as_the_shape_writes_it(dialect, read, path):
    sql = f"select {read} as x from db.raw.orders"
    assert pairs(sql, dialect) == {("payload", "x", path)}
    parse_path(path)


def test_an_element_from_the_end_is_an_element_or_said_to_be_unknown():
    # An older sqlglot reads `-1 ->> 'sku'` first, and then there is no path to give.
    sql = "select payload->'items'->-1->>'sku' as x from db.raw.orders"
    assert pairs(sql) == {("payload", "x", "$.items[].sku")} or codes({"m": sql}) == {
        ("json_path_not_literal", "$.items")
    }


def test_the_models_own_relation_stands_for_what_it_was_read_from():
    sql = (
        "select coalesce(o.payload, t.doc) as doc, t.doc->>'zone' as zone "
        "from db.raw.orders o left join db.dev.m t on o.id = t.id"
    )
    assert readers({"m": sql})["$.zone"] == ["m.zone"]


def test_a_model_that_nests_its_own_document_ends():
    sql = (
        "select coalesce(o.payload, t.doc->'inner') as doc "
        "from db.raw.orders o left join db.dev.m t on o.id = t.id"
    )
    assert answer({"m": sql})["json_paths"]["path_count"] > 0


def test_a_model_that_nests_its_own_document_two_ways_ends_and_says_so():
    sql = (
        "select coalesce(o.payload, t.doc->'left', t.doc->'right') as doc "
        "from db.raw.orders o left join db.dev.m t on o.id = t.id"
    )
    assert codes({"m": sql}) == {("json_path_unsupported", None)}


def test_a_parent_behind_the_models_other_columns_is_not_lost_at_the_bound():
    others = [f"t.c{i + 1} as c{i}" for i in range(30)]
    sql = (
        "select coalesce(t.c0, t.doc->'left', t.doc->'right') as doc, "
        f"{', '.join(others)}, o.payload as c30 "
        "from db.raw.orders o left join db.dev.m t on o.id = t.id"
    )
    found = answer({"m": sql})["json_paths"]
    unknown = {(e["column"], e["reason_code"]) for e in found["indeterminate"]}
    assert ("doc", "json_path_unsupported") in unknown


# --- Dex's own macros -------------------------------------------------------

MACROS = (
    Path(json_paths.__file__).parents[1] / "transform/assets/macros/dex_payload.sql"
)


def _rendered(dialect: str) -> tuple[str, str]:
    """``dex_payload`` and ``dex_payload_value`` as dbt compiles them."""

    jinja2 = pytest.importorskip("jinja2")

    text = re.sub(r"\{% test .*?\{% endtest %\}", "", MACROS.read_text(), flags=re.S)
    env = jinja2.Environment(extensions=["jinja2.ext.do"])

    class Adapter:
        def dispatch(self, name):
            held = env.globals
            return held.get(f"{dialect}__{name}") or held[f"default__{name}"]

    env.globals["adapter"] = Adapter()
    module = env.from_string(text).make_module()
    for name in dir(module):
        if "dex_payload" in name:
            env.globals[name] = getattr(module, name)
    module = env.from_string(text).make_module()
    parsed = str(module.dex_payload("payload")).strip()
    value = str(module.dex_payload_value("doc", ["customer", "a.b"], "timestamp"))
    return parsed, value.strip()


@pytest.mark.parametrize("dialect", DIALECTS)
def test_the_staging_dex_writes_reads_its_paths_and_nothing_else(dialect):
    parsed, value = _rendered(dialect)
    sql = (
        f"with p as (select {parsed} as doc from db.raw.orders) "
        f"select doc, {value} as at from p"
    )
    found = answer({"stg": sql}, dialect)["json_paths"]
    assert [entry["path"] for entry in found["paths"]] == ['$.customer."a.b"'], found
    assert found["whole_readers"] == [] and found["completeness"] == "complete", found
    assert [e["column"].lower() for e in found["passed_on"]] == ["doc"]


# --- comparing a read with a path that moved --------------------------------


@pytest.mark.parametrize(
    "read, state, moved, expected",
    [
        ("$.customer.id", "", "$.customer.id", True),
        ("$.customer.id", "", "$.customer", True),
        ("$.customer", "", "$.customer.id", True),
        ("$", "", "$.customer.id", True),
        ("$.customer", PRESENCE, "$.customer.id", False),
        ("$.customer", PRESENCE, "$.customer", True),
        ("$.zone", "", "$.customer", False),
        ("$.items[].sku", "", "$.items[].sku", True),
        ("$.items[].sku", "", "$.items[].price", False),
        ("$.by_user.alice", "", "$.by_user.*", True),
        ("$.Zone", "", "$.zone", True),
    ],
)
def test_a_read_touches_what_is_at_below_or_above_it(read, state, moved, expected):
    assert touches(parse_path(read), state, parse_path(moved)) is expected


# --- the payload ------------------------------------------------------------


def test_the_payload_is_the_published_one_and_holds_no_value():
    jsonschema = pytest.importorskip("jsonschema")
    models = {
        "a": "select payload->>'zone' as z, payload->field as f, payload as p, "
        "md5(payload) as h from db.raw.orders where payload->>'status' = 'zq7x'",
        "b": ("select p->>'x' as x from db.dev.a", ["a"]),
    }
    data = {**answer(models), "notes": []}
    jsonschema.validate(data, strict_schema())
    assert "zq7x" not in json.dumps(data)
    whole = compose(manifest(models), columns=True, full=True).data()
    jsonschema.validate({**whole, "notes": []}, strict_schema())


def test_an_old_manifest_makes_the_answer_incomplete():
    found = answer({"m": "select id from db.raw.orders"}, newer_files=2)["json_paths"]
    assert found["completeness"] == "incomplete"
    assert found["reason_codes"] == ["manifest_stale"]


def test_a_model_with_no_compiled_sql_makes_the_answer_incomplete():
    assert codes({"m": ""}) == {("not_compiled", None)}


def test_the_caps_are_counted():
    listed = ", ".join(f"payload->>'k{i}' as k{i}" for i in range(250))
    models = {"m": f"select {listed} from db.raw.orders"}
    data = compose(
        manifest(models), column="raw.orders.payload", json_paths=True
    ).data()
    assert data["json_paths"]["path_count"] == 250
    assert len(data["json_paths"]["paths"]) == 200
    assert data["elided_json_path_count"] == 50


@pytest.mark.parametrize(
    "options",
    [
        {},
        {"column": "raw.orders.payload", "upstream": True},
        {"column": "raw.orders.payload", "downstream": 1},
    ],
)
def test_a_request_the_answer_cannot_be_given_for_is_refused(options):
    with pytest.raises(LineageSelectorError, match="--json-paths"):
        compose(manifest({"m": "select 1"}), json_paths=True, **options)
