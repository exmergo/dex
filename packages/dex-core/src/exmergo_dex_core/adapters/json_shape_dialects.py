"""The JSON shape statements of the connectors that are neither DuckDB nor BigQuery.

Each dialect differs in how it parses a document and steps from an object or an
array into its children, so each builder here writes that part alone: a ``nodes``
relation with one row per value in the document. :func:`_counted` turns it into the
rows :mod:`.json_shape` describes, and is the same text for every dialect.

``nodes`` has ``rid`` (any value one source row keeps to itself), ``depth``, ``pc``
(the encoded path), ``parent`` (the encoded path of the object or array holding it),
``raw_key``, ``mapped`` (1 where the key reads as a value), ``t`` (the JSON type) and
the 0/1 columns of :data:`_FLAGS`. A row's state is a node of its own, at depth -1
with the state as its path. :func:`_counted` reads ``nodes`` once, because several of
these engines run a CTE again at every reference to it.

**Integers.** A number is one when it is written with no fraction and no exponent and
fits 64 bits, which is what DuckDB and BigQuery report. An engine that parses ``1.0``
or ``1e3`` into a whole number cannot tell it from ``1``; its builder says so.
"""

from __future__ import annotations

from collections.abc import Callable, Sequence

from .json_shape import (
    ELEMENTS,
    FORMAT_COLUMNS,
    IDENTIFIER_KEY,
    KEY,
    MAP_VALUES,
    STRING_FORMATS,
    digests,
    final_select,
    identifier_key_where_dollar_skips_a_newline,
)

#: What each node says of itself. The formats, then whether it holds something below
#: the depth the walk stopped at.
_FLAGS = (*FORMAT_COLUMNS.values(), "cut")

#: The largest and smallest number that fits a signed or an unsigned 64 bits.
_INT64_MIN = "-9223372036854775808"
_UINT64_MAX = "18446744073709551615"
#: Short enough to compare as a decimal in every dialect.
_WHOLE = "^-?[0-9]{1,20}$"

#: The deepest walk Redshift plans: 8 took six seconds to plan, 9 did not finish.
REDSHIFT_MAX_DEPTH = 8

_WHITESPACE = "' ' || chr(9) || chr(10) || chr(13)"


def _counted(key_cap: int, limit: int) -> str:
    """Everything after ``nodes``: one pass that counts rows per path and type, rows
    per path, and distinct keys per object."""

    every = ", ".join(f"MIN({f}) AS {f}" for f in _FLAGS[:-1]) + ", MAX(cut) AS cut"
    sums = ", ".join(f"SUM({f}) AS {f}" for f in _FLAGS)
    return f"""
items AS (
  SELECT GROUPING(rid) AS of_keys, GROUPING(t) AS of_path, depth, pc, t, parent,
    mapped, raw_key, {every}
  FROM nodes
  GROUP BY GROUPING SETS (
    (rid, depth, pc, t), (rid, depth, pc), (depth, parent, mapped, raw_key))),
labelled AS (
  SELECT CASE WHEN of_keys = 1 THEN 'k' WHEN depth < 0 THEN 's' ELSE 'n' END AS row_tag,
    CASE WHEN depth < 0 THEN 0 ELSE depth END AS at_depth,
    CASE WHEN of_keys = 0 THEN pc WHEN mapped = 1
      THEN CONCAT(parent, '1:{MAP_VALUES}') ELSE parent END AS path,
    CASE WHEN of_keys = 1 THEN CASE WHEN mapped = 1 THEN 'm' ELSE 'l' END
      WHEN depth < 0 THEN '' WHEN of_path = 1 THEN '*' ELSE t END AS type,
    {", ".join(_FLAGS)}
  FROM items
  WHERE (of_keys = 1 AND raw_key IS NOT NULL)
    OR (of_keys = 0 AND (depth >= 0 OR of_path = 0))),
found AS (
  SELECT row_tag, at_depth AS depth, path, type, COUNT(*) AS n, {sums}
  FROM labelled GROUP BY row_tag, at_depth, path, type)
{final_select("found", key_cap, limit, tag="row_tag")}"""  # noqa: S608 - fixed text and integers


def _tallied(key_cap: int, limit: int) -> str:
    """Everything after ``items``, for a dialect that keeps a row's nodes in one array.

    ``items`` has one row per distinct fact of a source row, so counting them counts
    source rows and nothing is grouped by row. That is what keeps the memory a read
    takes to its paths and not its rows, on engines that do not spill a grouping to
    disk. ``extra`` is the key of a ``k`` fact. A format is counted by its opposite:
    an ``x`` fact says the row holds a value at the path that does not match the
    format ``extra``, because a row matches when every value there does."""

    formats = ", ".join(
        f"SUM(CASE WHEN fact = 'n' AND type IN ('string', 'number') THEN hits "
        f"WHEN fact = 'x' AND extra = '{f}' THEN -hits ELSE 0 END) AS {f}"
        for f in _FLAGS[:-1]
    )
    return f"""
tallied AS (
  SELECT fact, at_depth, path, type, extra, CAST(COUNT(*) AS BIGINT) AS hits
  FROM items GROUP BY fact, at_depth, path, type, extra),
found AS (
  SELECT CASE WHEN fact IN ('x', 'c') THEN 'n' ELSE fact END AS row_tag,
    at_depth AS depth, path, type,
    SUM(CASE fact WHEN 'k' THEN 1 WHEN 'x' THEN 0 WHEN 'c' THEN 0 ELSE hits END) AS n,
    {formats}, SUM(CASE WHEN fact = 'c' THEN hits ELSE 0 END) AS cut
  FROM tallied
  GROUP BY CASE WHEN fact IN ('x', 'c') THEN 'n' ELSE fact END, at_depth, path, type)
{final_select("found", key_cap, limit, tag="row_tag")}"""  # noqa: S608 - fixed text


def _flag(condition: str) -> str:
    return f"CASE WHEN {condition} THEN 1 ELSE 0 END"


def _formats(whole: str, matches: Callable[[str], str]) -> dict[str, str]:
    """The condition behind each format column. ``whole`` holds for a number that is
    an integer, and ``matches`` says whether the node is a string whose text matches a
    pattern."""

    conditions = {c: matches(STRING_FORMATS[n]) for n, c in FORMAT_COLUMNS.items()}
    conditions["integers"] = f"({whole}) OR ({conditions['integers']})"
    return conditions


def _format_flags(whole: str, matches: Callable[[str], str]) -> str:
    """The format conditions as 0/1 columns."""

    return ", ".join(f"{_flag(c)} AS {f}" for f, c in _formats(whole, matches).items())


def _in_64_bits(text: str, decimal: str) -> str:
    """Whether ``text``, already known to be a short whole number, fits 64 bits.
    The caller's CASE keeps the cast away from text that is not one. The bounds are
    cast from text too: not every dialect takes a literal that wide."""

    low, high = f"'{_INT64_MIN}'", f"'{_UINT64_MAX}'"
    value, least, most = (f"CAST({t} AS {decimal})" for t in (text, low, high))
    return f"{value} BETWEEN {least} AND {most}"


def _state(null: str, empty: str, valid: str) -> str:
    return (
        f"CASE WHEN {null} THEN 'null' WHEN {empty} THEN 'empty' "
        f"WHEN {valid} THEN 'valid' ELSE 'invalid' END"
    )


def _no_flags() -> str:
    return ", ".join(f"0 AS {f}" for f in _FLAGS)


def postgres_statement(
    source: str,
    column: str,
    *,
    checked: bool,
    depth: int,
    map_parents: Sequence[str],
    key_cap: int,
    limit: int,
) -> str:
    """The Postgres statement: a recursive walk over ``jsonb``.

    ``checked`` tests each value with ``pg_input_is_valid``, which Postgres 16
    added. The type refuses the ``\\u0000`` and the lone surrogates no Postgres text
    can hold, and reads ``1e3`` as the integer 1000.

    A node's children come from ``jsonb_object_keys`` and ``generate_series``, which
    hand back a row at a time, and never from ``jsonb_each`` or
    ``jsonb_array_elements``. Those return a table, and Postgres keeps a little
    memory for every such call until the statement ends, which on a large table ran a
    small server out of it.
    """

    hashed = "encode(sha256(convert_to(w.pc, 'UTF8')), 'hex')"
    forced = f"{hashed} IN ({digests(map_parents)})" if map_parents else "FALSE"
    is_map = f"({forced} OR w.k ~ '{IDENTIFIER_KEY}')"
    valid = "pg_input_is_valid(txt, 'jsonb')" if checked else "TRUE"
    empty = f"btrim(txt, {_WHITESPACE}) = ''"
    whole = (
        "CASE WHEN jt = 'number' AND raw ~ '"
        f"{_WHOLE}' THEN {_in_64_bits('raw', 'numeric')} ELSE FALSE END"
    )
    flags = _format_flags(whole, lambda p: f"jt = 'string' AND str ~ '{p}'")
    more = (
        f"depth = {int(depth)} AND CASE jt "
        "WHEN 'object' THEN node <> CAST('{}' AS jsonb) "
        "WHEN 'array' THEN jsonb_array_length(node) > 0 ELSE FALSE END"
    )
    return f"""
WITH RECURSIVE base AS MATERIALIZED (
  SELECT rid, txt, {_state("txt IS NULL", empty, valid)} AS state
  FROM (SELECT row_number() OVER () AS rid, CAST({column} AS text) AS txt
    FROM {source}) AS source_rows),
walk AS (
  SELECT rid, 0 AS depth, CAST(txt AS jsonb) AS node, '' AS pc,
    CAST(NULL AS text) AS parent, CAST(NULL AS text) AS raw_key, 0 AS mapped
  FROM base WHERE state = 'valid'
  UNION ALL
  SELECT rid, depth, node, parent || CAST(octet_length(seg) AS text) || ':' || seg,
    parent, raw_key, mapped
  FROM (
    SELECT w.rid, w.depth + 1 AS depth, w.pc AS parent, w.k AS raw_key,
      CASE WHEN w.k IS NULL THEN w.node -> w.i ELSE w.node -> w.k END AS node,
      {_flag(f"w.k IS NOT NULL AND {is_map}")} AS mapped,
      CASE WHEN w.k IS NULL THEN '{ELEMENTS}' WHEN {is_map} THEN '{MAP_VALUES}'
        ELSE '{KEY}' || w.k END AS seg
    FROM (SELECT rid, depth, node, pc,
        jsonb_object_keys(CASE WHEN jsonb_typeof(node) = 'object' THEN node
          ELSE CAST('{{}}' AS jsonb) END) AS k,
        generate_series(0, CASE WHEN jsonb_typeof(node) = 'array'
          THEN jsonb_array_length(node) ELSE 0 END - 1) AS i
      FROM walk
      WHERE depth < {int(depth)} AND jsonb_typeof(node) IN ('object', 'array')
    ) AS w) AS stepped),
nodes AS (
  SELECT rid, depth, pc, parent, raw_key, mapped, jt AS t, {flags},
    {_flag(more)} AS cut
  FROM (SELECT walk.*, jsonb_typeof(node) AS jt, CAST(node AS text) AS raw,
      CASE WHEN jsonb_typeof(node) = 'string' THEN node #>> '{{}}' END AS str
    FROM walk) AS read_nodes
  UNION ALL
  SELECT rid, -1, state, NULL, NULL, 0, '', {_no_flags()} FROM base),
{_counted(key_cap, limit)}"""  # noqa: S608 - quoted identifiers only


def _unrolled(depth: int, step: Callable[[str], str], root: str) -> tuple[str, str]:
    """A walk with one CTE per level: the CTEs, and the union of all of them."""

    ctes = f"lv0 AS ({root})"
    for level in range(1, depth + 1):
        ctes += f",\nlv{level} AS ({step(f'lv{level - 1}')})"
    union = " UNION ALL ".join(
        f"SELECT {level} AS depth, lv{level}.* FROM lv{level}"  # noqa: S608
        for level in range(depth + 1)
    )
    return ctes, union


def snowflake_statement(
    source: str,
    column: str,
    *,
    native: bool,
    depth: int,
    map_parents: Sequence[str],
    key_cap: int,
    limit: int,
) -> str:
    """The Snowflake statement: ``FLATTEN`` once per level.

    A recursive CTE cannot be the input of ``FLATTEN``, so the walk is unrolled.
    ``'d'`` keeps the last of a repeated key instead of refusing the document. The
    parser reads ``1.0`` as the integer 1, so it counts as one here. A ``VARIANT``
    can hold a date or a binary, which JSON has no type for: it reads as a string.
    """

    if native:
        parsed = f"CAST({column} AS VARIANT) AS doc"
        state = "CASE WHEN doc IS NULL THEN 'null' ELSE 'valid' END"
    else:
        parsed = f"{column} AS txt, TRY_PARSE_JSON({column}, 'd') AS doc"
        empty = f"TRIM(txt, {_WHITESPACE}) = ''"
        state = _state("txt IS NULL", empty, "doc IS NOT NULL")
    forced = f"SHA2(x.pc, 256) IN ({digests(map_parents)})" if map_parents else "FALSE"
    is_map = f"({forced} OR REGEXP_LIKE(f.key, '{IDENTIFIER_KEY}'))"

    def step(before: str) -> str:
        return f"""
  SELECT rid, node, parent || TO_VARCHAR(OCTET_LENGTH(seg)) || ':' || seg AS pc,
    parent, raw_key, mapped
  FROM (SELECT x.rid, f.value AS node, x.pc AS parent, f.key AS raw_key,
      {_flag(f"f.key IS NOT NULL AND {is_map}")} AS mapped,
      CASE WHEN f.key IS NULL THEN '{ELEMENTS}' WHEN {is_map} THEN '{MAP_VALUES}'
        ELSE '{KEY}' || f.key END AS seg
    FROM {before} AS x, LATERAL FLATTEN(INPUT => x.node) AS f)"""  # noqa: S608

    ctes, union = _unrolled(
        depth,
        step,
        "SELECT rid, doc AS node, '' AS pc, CAST(NULL AS VARCHAR) AS parent, "
        "CAST(NULL AS VARCHAR) AS raw_key, 0 AS mapped FROM base "
        "WHERE state = 'valid'",
    )
    whole = (
        f"CASE WHEN jt = 'INTEGER' AND REGEXP_LIKE(str, '{_WHOLE}') "
        f"THEN {_in_64_bits('str', 'DECIMAL(38, 0)')} ELSE FALSE END"
    )
    flags = _format_flags(whole, lambda p: f"t = 'string' AND REGEXP_LIKE(str, '{p}')")
    more = (
        f"depth = {int(depth)} AND CASE jt WHEN 'OBJECT' "
        "THEN ARRAY_SIZE(OBJECT_KEYS(node)) > 0 "
        "WHEN 'ARRAY' THEN ARRAY_SIZE(node) > 0 ELSE FALSE END"
    )
    return f"""
WITH base AS (
  SELECT ROW_NUMBER() OVER (ORDER BY NULL) AS rid, doc, {state} AS state
  FROM (SELECT {parsed} FROM {source})),
{ctes},
nodes AS (
  SELECT rid, depth, pc, parent, raw_key, mapped, t, {flags}, {_flag(more)} AS cut
  FROM (SELECT every_node.*, TYPEOF(node) AS jt, TO_VARCHAR(node) AS str,
      CASE TYPEOF(node) WHEN 'OBJECT' THEN 'object' WHEN 'ARRAY' THEN 'array'
        WHEN 'BOOLEAN' THEN 'boolean' WHEN 'NULL_VALUE' THEN 'null'
        WHEN 'INTEGER' THEN 'number' WHEN 'DECIMAL' THEN 'number'
        WHEN 'DOUBLE' THEN 'number' ELSE 'string' END AS t
    FROM ({union}) AS every_node)
  UNION ALL
  SELECT rid, -1, state, NULL, NULL, 0, '', {_no_flags()} FROM base),
{_counted(key_cap, limit)}"""  # noqa: S608 - quoted identifiers only


def redshift_statement(
    source: str,
    column: str,
    *,
    native: bool,
    depth: int,
    map_parents: Sequence[str],
    key_cap: int,
    limit: int,
) -> str:
    """The Redshift statement: ``UNPIVOT`` over ``SUPER`` once per level.

    A recursive CTE may not unpivot itself, so the walk is unrolled, and the planner
    refuses a plan that grows faster than the depth. So a level reads the one before
    it once and carries every row found so far, and the last level is the whole walk:

    - each row is taken twice, once to be kept (``own``) and once for its children;
    - an array goes in as an object with one member and an object's member comes out
      as an array of one, so one ``UNPIVOT`` and one unnesting serve both.

    Even so, planning time doubles from one level to the next, and from
    :data:`REDSHIFT_MAX_DEPTH` on it does not end. The adapter refuses a deeper walk.

    ``CAN_JSON_PARSE`` refuses a document that repeats a key in one object, and
    ``1e3`` parses to the whole number 1000, so it counts as an integer here.
    """

    if native:
        parsed = f"{column} AS doc"
        state = "CASE WHEN doc IS NULL THEN 'null' ELSE 'valid' END"
    else:
        parsed = (
            f"{column} AS txt, CASE WHEN CAN_JSON_PARSE({column}) "
            f"THEN JSON_PARSE({column}) END AS doc"
        )
        empty = f"BTRIM(txt, {_WHITESPACE}) = ''"
        state = _state("txt IS NULL", empty, "CAN_JSON_PARSE(txt)")
    forced = (
        f"SHA2(parent, 256) IN ({digests(map_parents)})" if map_parents else "FALSE"
    )
    identifier = identifier_key_where_dollar_skips_a_newline(
        "raw_key ~ '{}'", "STRPOS(raw_key, CHR(10)) = 0"
    )
    is_map = f"({forced} OR {identifier})"

    wide = "VARCHAR(65535)"
    walk = f"""lv0 AS (
  SELECT rid, doc AS node, 0 AS depth, CAST('' AS {wide}) AS pc,
    CAST(NULL AS {wide}) AS parent, CAST(NULL AS {wide}) AS raw_key, 0 AS mapped
  FROM base WHERE state = 'valid')"""  # noqa: S608
    for level in range(1, depth + 1):
        walk += f""",
lv{level} AS (
  SELECT rid, node, depth, CASE WHEN own = 1 THEN pc ELSE
        CAST(parent || CAST(OCTET_LENGTH(seg) AS VARCHAR) || ':' || seg AS {wide})
        END AS pc, parent, raw_key, mapped
    FROM (SELECT rid, node, own, depth, pc, parent, raw_key,
        CASE WHEN own = 1 THEN mapped WHEN raw_key IS NOT NULL AND {is_map} THEN 1
          ELSE 0 END AS mapped,
        CASE WHEN raw_key IS NULL THEN '{ELEMENTS}' WHEN {is_map}
          THEN '{MAP_VALUES}' ELSE '{KEY}' || raw_key END AS seg
      FROM (SELECT m.rid, m.own, m.pc, m.mapped,
          CASE WHEN m.own = 1 THEN m.node ELSE member END AS node,
          CASE WHEN m.own = 1 THEN m.depth ELSE {level} END AS depth,
          CASE WHEN m.own = 1 THEN m.parent ELSE m.pc END AS parent,
          CASE WHEN m.own = 1 THEN m.raw_key ELSE m.member_key END AS raw_key
        FROM (SELECT b.rid, b.own, b.node, b.depth, b.pc, b.parent, b.raw_key,
            b.mapped,
            CASE WHEN b.jt = 'object' THEN CAST(k AS {wide}) END AS member_key,
            CASE WHEN b.own = 0 AND b.jt = 'array' THEN v ELSE ARRAY(v) END AS members
          FROM (SELECT x.*, twice.own, JSON_TYPEOF(x.node) AS jt,
              CASE WHEN twice.own = 1 THEN OBJECT('e', 1)
                WHEN x.depth < {level - 1} THEN NULL
                WHEN JSON_TYPEOF(x.node) = 'object' THEN x.node
                WHEN JSON_TYPEOF(x.node) = 'array' THEN OBJECT('e', x.node) END AS box
            FROM lv{level - 1} AS x
            CROSS JOIN (SELECT 1 AS own UNION ALL SELECT 0) AS twice) AS b,
            UNPIVOT b.box AS v AT k) AS m, m.members AS member) AS children
      ) AS stepped)"""  # noqa: S608
    whole = (
        f"CASE WHEN t = 'number' AND str ~ '{_WHOLE}' "
        f"THEN {_in_64_bits('str', 'DECIMAL(38, 0)')} ELSE FALSE END"
    )
    flags = _format_flags(
        whole,
        lambda p: f"t = 'string' AND str ~ '{p}' AND STRPOS(str, CHR(10)) = 0",
    )
    more = (
        f"depth = {int(depth)} AND CASE t WHEN 'object' "
        "THEN JSON_SIZE(node) > 2 "
        "WHEN 'array' THEN GET_ARRAY_LENGTH(node) > 0 ELSE FALSE END"
    )
    return f"""
WITH base AS (
  SELECT ROW_NUMBER() OVER () AS rid, doc, {state} AS state
  FROM (SELECT {parsed} FROM {source}) AS source_rows),
{walk},
nodes AS (
  SELECT rid, depth, pc, parent, raw_key, mapped, t, {flags}, {_flag(more)} AS cut
  FROM (SELECT lv{int(depth)}.*, JSON_TYPEOF(node) AS t,
      CASE WHEN JSON_TYPEOF(node) IN ('string', 'number') AND JSON_SIZE(node) < 1000
        THEN CAST(node AS VARCHAR(1000)) END AS str
    FROM lv{int(depth)}) AS read_nodes
  UNION ALL
  SELECT rid, -1, state, NULL, NULL, 0, '', {_no_flags()} FROM base),
{_counted(key_cap, limit)}"""  # noqa: S608 - quoted identifiers only


def _arrays(depth: int, step: Callable[[str], str]) -> str:
    """A walk that carries every level in one row, as the arrays ``lv0`` to
    ``lv<depth>``. ``walk0`` is the caller's."""

    return "".join(
        f",\nwalk{level} AS (SELECT walk{level - 1}.*, {step(f'lv{level - 1}')} "  # noqa: S608
        f"AS lv{level} FROM walk{level - 1})"
        for level in range(1, depth + 1)
    )


def databricks_statement(
    source: str,
    column: str,
    *,
    native: bool,
    depth: int,
    map_parents: Sequence[str],
    key_cap: int,
    limit: int,
) -> str:
    """The Databricks statement: the walk as arrays of ``VARIANT`` per row.

    ``try_parse_json`` stops at the end of the first value and ignores what follows
    it, so ``2024-01-02`` parses as 2024. The text is one document only if it is
    also one inside an array and inside an object.
    """

    if native:
        parsed = f"{column} AS doc"
        state = "CASE WHEN doc IS NULL THEN 'null' ELSE 'valid' END"
    else:
        whole_text = (
            f"try_parse_json(concat('[', {column}, ']')) IS NOT NULL AND "
            f"try_parse_json(concat('{{\"d\":', {column}, '}}')) IS NOT NULL"
        )
        parsed = (
            f"{column} AS txt, CASE WHEN {whole_text} "
            f"THEN try_parse_json({column}) END AS doc"
        )
        empty = f"trim(BOTH {_WHITESPACE} FROM txt) = ''"
        state = _state("txt IS NULL", empty, "doc IS NOT NULL")
    forced = f"sha2(x.pc, 256) IN ({digests(map_parents)})" if map_parents else "FALSE"
    is_map = f"({forced} OR e.key RLIKE '{IDENTIFIER_KEY}')"
    segment = f"CASE WHEN {is_map} THEN '{MAP_VALUES}' ELSE concat('{KEY}', e.key) END"
    member = (
        "named_struct('node', e.value, 'pc', concat(x.pc, "
        f"CAST(octet_length({segment}) AS STRING), ':', {segment}), 'parent', x.pc, "
        f"'raw_key', e.key, 'mapped', {_flag(is_map)})"
    )
    element = (
        f"named_struct('node', e, 'pc', concat(x.pc, '1:{ELEMENTS}'), 'parent', x.pc, "
        "'raw_key', CAST(NULL AS STRING), 'mapped', 0)"
    )
    node_type = (
        "ARRAY<STRUCT<node: VARIANT, pc: STRING, parent: STRING, "
        "raw_key: STRING, mapped: INT>>"
    )

    def step(before: str) -> str:
        return (
            f"flatten(transform({before}, x -> CASE "
            "WHEN schema_of_variant(x.node) LIKE 'OBJECT<%' THEN transform("
            f"map_entries(CAST(x.node AS MAP<STRING, VARIANT>)), e -> {member}) "
            "WHEN schema_of_variant(x.node) LIKE 'ARRAY<%' THEN transform("
            f"CAST(x.node AS ARRAY<VARIANT>), e -> {element}) "
            f"ELSE CAST(array() AS {node_type}) END))"
        )

    whole = (
        "CASE WHEN jt = 'BIGINT' THEN TRUE "
        f"WHEN jt IN ('DECIMAL(19,0)', 'DECIMAL(20,0)') AND str RLIKE '{_WHOLE}' "
        f"THEN {_in_64_bits('str', 'DECIMAL(38, 0)')} ELSE FALSE END"
    )
    flags = _format_flags(whole, lambda p: f"t = 'string' AND str RLIKE '{p}'")
    more = (
        f"depth = {int(depth)} AND t IN ('object', 'array') "
        "AND to_json(node) NOT IN ('{}', '[]')"
    )
    levels = ", ".join(
        f"transform(lv{level}, x -> named_struct('depth', {level}, 'node', x.node, "
        "'pc', x.pc, 'parent', x.parent, 'raw_key', x.raw_key, 'mapped', x.mapped))"
        for level in range(depth + 1)
    )
    state_node = (
        "array(named_struct('depth', -1, 'node', CAST(NULL AS VARIANT), 'pc', state, "
        "'parent', CAST(NULL AS STRING), 'raw_key', CAST(NULL AS STRING), 'mapped', 0))"
    )
    return f"""
WITH walk0 AS (
  SELECT monotonically_increasing_id() AS rid, {state} AS state,
    CASE WHEN doc IS NULL THEN CAST(array() AS {node_type})
      ELSE array(named_struct('node', doc, 'pc', '', 'parent', CAST(NULL AS STRING),
        'raw_key', CAST(NULL AS STRING), 'mapped', 0)) END AS lv0
  FROM (SELECT {parsed} FROM {source})){_arrays(depth, step)},
exploded AS (
  SELECT rid, explode(concat({state_node}, {levels})) AS item FROM walk{depth}),
typed AS (
  SELECT rid, item.depth, item.pc, item.parent, item.raw_key, item.mapped, item.node,
    schema_of_variant(item.node) AS jt
  FROM exploded),
nodes AS (
  SELECT rid, depth, pc, parent, raw_key, mapped, t, {flags}, {_flag(more)} AS cut
  FROM (SELECT typed.*, CAST(node AS STRING) AS str,
      CASE WHEN depth < 0 THEN '' WHEN jt LIKE 'OBJECT<%' THEN 'object'
        WHEN jt LIKE 'ARRAY<%' THEN 'array' WHEN jt = 'BOOLEAN' THEN 'boolean'
        WHEN jt = 'VOID' THEN 'null' WHEN jt IN ('BIGINT', 'DOUBLE', 'FLOAT')
          OR jt LIKE 'DECIMAL(%' THEN 'number' ELSE 'string' END AS t
    FROM typed)),
{_counted(key_cap, limit)}"""  # noqa: S608 - quoted identifiers only


def trino_statement(
    source: str,
    column: str,
    *,
    native: bool,
    depth: int,
    map_parents: Sequence[str],
    key_cap: int,
    limit: int,
) -> str:
    """The Trino statement: the walk as arrays of ``JSON`` per row.

    Trino runs a CTE again at every reference and bounds a recursive one at ten
    steps, so the whole walk stays in one row. No function names a JSON value's
    type, and its text starts with a character that does.
    """

    if native:
        parsed = f"{column} AS doc"
        state = "CASE WHEN doc IS NULL THEN 'null' ELSE 'valid' END"
    else:
        parsed = f"{column} AS txt, TRY(json_parse({column})) AS doc"
        empty = f"trim(BOTH {_WHITESPACE} FROM txt) = ''"
        state = _state("txt IS NULL", empty, "doc IS NOT NULL")
    forced = (
        f"lower(to_hex(sha256(to_utf8(x.pc)))) IN ({digests(map_parents)})"
        if map_parents
        else "FALSE"
    )
    identifier = identifier_key_where_dollar_skips_a_newline(
        "regexp_like(e[1], '{}')", "strpos(e[1], chr(10)) = 0"
    )
    is_map = f"({forced} OR {identifier})"
    segment = f"CASE WHEN {is_map} THEN '{MAP_VALUES}' ELSE '{KEY}' || e[1] END"
    row = "node JSON, pc VARCHAR, parent VARCHAR, raw_key VARCHAR, mapped INTEGER"
    member = (
        f"CAST(ROW(e[2], x.pc || CAST(length(to_utf8({segment})) AS VARCHAR) || ':' "
        f"|| {segment}, x.pc, e[1], {_flag(is_map)}) AS ROW({row}))"
    )
    element = (
        f"CAST(ROW(e, x.pc || '1:{ELEMENTS}', x.pc, CAST(NULL AS VARCHAR), 0) "
        f"AS ROW({row}))"
    )
    first = "substr(json_format({}), 1, 1)"

    def step(before: str) -> str:
        return (
            f"flatten(transform({before}, x -> CASE {first.format('x.node')} "
            "WHEN '{' THEN transform(map_entries("
            f"CAST(x.node AS MAP(VARCHAR, JSON))), e -> {member}) "
            "WHEN '[' THEN transform("
            f"CAST(x.node AS ARRAY(JSON)), e -> {element}) "
            f"ELSE CAST(ARRAY[] AS ARRAY(ROW({row}))) END))"
        )

    # Two comparisons and no BETWEEN, which Trino cannot compile inside a lambda.
    low, high, value = (
        f"CAST({text} AS DECIMAL(38, 0))"
        for text in (f"'{_INT64_MIN}'", f"'{_UINT64_MAX}'", "x.raw")
    )
    whole = (
        f"CASE WHEN x.t = 'number' AND regexp_like(x.raw, '{_WHOLE}') "
        f"THEN {value} >= {low} AND {value} <= {high} ELSE FALSE END"
    )
    fact_row = (
        "fact VARCHAR, at_depth INTEGER, path VARCHAR, type VARCHAR, extra VARCHAR"
    )

    def fact(name: str, path: str, kind: str, extra: str = "''") -> str:
        return (
            f"CAST(ROW('{name}', x.depth, {path}, {kind}, {extra}) AS ROW({fact_row}))"
        )

    none = f"CAST(ARRAY[] AS ARRAY(ROW({fact_row})))"
    fails = " || ".join(
        f"IF({condition}, {none}, ARRAY[" + fact("x", "x.pc", "x.t", f"'{name}'") + "])"
        for name, condition in _formats(
            whole,
            lambda p: (
                f"x.t = 'string' AND regexp_like(x.str, '{p}') "
                "AND strpos(x.str, chr(10)) = 0"
            ),
        ).items()
    )
    of_key = fact(
        "k",
        f"IF(x.mapped = 1, x.parent || '1:{MAP_VALUES}', x.parent)",
        "IF(x.mapped = 1, 'm', 'l')",
        "x.raw_key",
    )
    levels = " || ".join(
        f"transform(lv{level}, x -> CAST(ROW({level}, x.node, x.pc, x.parent, "
        f"x.raw_key, x.mapped, json_format(x.node)) "
        f"AS ROW(depth INTEGER, {row}, raw VARCHAR)))"
        for level in range(depth + 1)
    )
    typed_row = (
        "depth INTEGER, pc VARCHAR, parent VARCHAR, raw_key VARCHAR, mapped INTEGER, "
        "raw VARCHAR, t VARCHAR, str VARCHAR"
    )
    return f"""
WITH walk0 AS (
  SELECT {state} AS state,
    CASE WHEN doc IS NULL THEN CAST(ARRAY[] AS ARRAY(ROW({row})))
      ELSE ARRAY[CAST(ROW(doc, '', NULL, NULL, 0) AS ROW({row}))] END AS lv0
  FROM (SELECT {parsed} FROM {source}) AS source_rows){_arrays(depth, step)},
walked AS (SELECT state, {levels} AS nodes FROM walk{depth}),
typed AS (
  SELECT state, transform(nodes, x -> CAST(ROW(x.depth, x.pc, x.parent, x.raw_key,
      x.mapped, x.raw, CASE substr(x.raw, 1, 1) WHEN '{{' THEN 'object'
        WHEN '[' THEN 'array' WHEN '"' THEN 'string' WHEN 't' THEN 'boolean'
        WHEN 'f' THEN 'boolean' WHEN 'n' THEN 'null' ELSE 'number' END,
      IF(substr(x.raw, 1, 1) = '"', CAST(x.node AS VARCHAR))) AS ROW({typed_row})))
      AS nodes
  FROM walked),
items AS (
  SELECT i.fact, i.at_depth, i.path, i.type, i.extra
  FROM typed CROSS JOIN UNNEST(
    ARRAY[CAST(ROW('s', 0, state, '', '') AS ROW({fact_row}))] || array_distinct(
      flatten(transform(nodes, x -> ARRAY[{fact("n", "x.pc", "x.t")},
          {fact("n", "x.pc", "'*'")}]
        || IF(x.raw_key IS NULL, {none}, ARRAY[{of_key}])
        || IF(x.t IN ('string', 'number'), {fails}, {none})
        || IF(x.depth = {int(depth)} AND x.t IN ('object', 'array')
          AND length(x.raw) > 2, ARRAY[{fact("c", "x.pc", "x.t")}], {none})))))
    AS i (fact, at_depth, path, type, extra)),
{_tallied(key_cap, limit)}"""  # noqa: S608 - quoted identifiers only


def clickhouse_statement(
    source: str,
    column: str,
    *,
    depth: int,
    map_parents: Sequence[str],
    key_cap: int,
    limit: int,
) -> str:
    """The ClickHouse statement: the walk as arrays of raw JSON text per row.

    ``allow_simdjson = 0`` picks the parser that reads a number wider than 64 bits;
    the default one refuses the document that holds it. A child's text comes back
    rewritten, ``1.0`` as ``1``, so such a number counts as an integer here. A
    native ``JSON`` column is read through its text, where the second setting keeps a
    64-bit integer a number.
    """

    empty = "trimBoth(assumeNotNull(txt), ' \\t\\n\\r') = ''"
    state = _state("txt IS NULL", empty, "isValidJSON(assumeNotNull(txt))")
    forced = (
        f"lower(hex(SHA256(x.2))) IN ({digests(map_parents)})"
        if map_parents
        else "FALSE"
    )
    is_map = f"({forced} OR match(e.1, '{IDENTIFIER_KEY}'))"
    segment = f"if({is_map}, '{MAP_VALUES}', concat('{KEY}', e.1))"
    member = (
        f"(e.2, concat(x.2, toString(length({segment})), ':', {segment}), "
        f"x.2, toNullable(e.1), toUInt8({is_map}))"
    )
    element = (
        f"(e, concat(x.2, '1:{ELEMENTS}'), x.2, CAST(NULL, 'Nullable(String)'), "
        "toUInt8(0))"
    )
    node_type = "Array(Tuple(String, String, String, Nullable(String), UInt8))"

    def step(before: str) -> str:
        return (
            f"arrayFlatten(arrayMap(x -> arrayConcat("
            f"arrayMap(e -> {member}, JSONExtractKeysAndValuesRaw(x.1)), "
            f"arrayMap(e -> {element}, JSONExtractArrayRaw(x.1))), {before}))"
        )

    # A typed node is (depth, path, parent, raw key, mapped, raw text, type, string).
    whole = (
        f"CASE WHEN x.7 = 'number' AND match(x.6, '{_WHOLE}') "
        f"THEN {_in_64_bits('x.6', 'Decimal(38, 0)')} ELSE FALSE END"
    )
    fails = ", ".join(
        f"if({condition}, '', '{name}')"
        for name, condition in _formats(
            whole, lambda p: f"x.7 = 'string' AND match(x.8, '{p}')"
        ).items()
    )
    levels = ", ".join(
        f"arrayMap(x -> (toInt32({level}), x.2, x.3, x.4, x.5, x.1, "
        f"toString(JSONType(x.1))), lv{level})"
        for level in range(depth + 1)
    )
    return f"""
WITH walk0 AS (
  SELECT {state} AS state,
    CAST(if(state = 'valid', [(assumeNotNull(txt), '', '',
      CAST(NULL, 'Nullable(String)'), toUInt8(0))], []), '{node_type}') AS lv0
  FROM (SELECT CAST({column}, 'Nullable(String)') AS txt FROM {source})
  ){_arrays(depth, step)},
walked AS (SELECT state, arrayConcat({levels}) AS nodes FROM walk{depth}),
typed AS (
  SELECT state, arrayMap(x -> (x.1, x.2, x.3, x.4, x.5, x.6,
      transform(x.7, ['Object', 'Array', 'String', 'Bool', 'Null'],
        ['object', 'array', 'string', 'boolean', 'null'], 'number'),
      if(x.7 = 'String', JSONExtractString(x.6), '')), nodes) AS nodes
  FROM walked),
facts AS (
  SELECT arrayJoin(arrayConcat([('s', toInt32(0), state, '', '')], arrayDistinct(
    arrayFlatten(arrayMap(x -> arrayConcat(
      [('n', x.1, x.2, x.7, ''), ('n', x.1, x.2, '*', '')],
      if(x.4 IS NULL, [], [('k', x.1,
        if(x.5 = 1, concat(x.3, '1:{MAP_VALUES}'), x.3), if(x.5 = 1, 'm', 'l'),
        ifNull(x.4, ''))]),
      if(x.7 IN ('string', 'number'), arrayMap(f -> ('x', x.1, x.2, x.7, f),
        arrayFilter(f -> f != '', [{fails}])), []),
      if(x.1 = {int(depth)} AND x.7 IN ('object', 'array') AND JSONLength(x.6) > 0,
        [('c', x.1, x.2, x.7, '')], [])), nodes))))) AS item
  FROM typed),
items AS (
  SELECT item.1 AS fact, item.2 AS at_depth, item.3 AS path, item.4 AS type,
    item.5 AS extra
  FROM facts),
{_tallied(key_cap, limit)}
SETTINGS allow_simdjson = 0, output_format_json_quote_64bit_integers = 0"""  # noqa: S608
