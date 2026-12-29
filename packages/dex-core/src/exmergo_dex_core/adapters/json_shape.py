"""The statement behind ``explore shape``: what one read of a JSON column returns.

One statement per read. SQL walks every document to a stated depth and counts;
:mod:`..explore.json_shape` decides which objects are maps and assembles the
payload, so the map rule is written once and every connector gives one answer.

A connector joins by defining ``json_shape_statement`` on its adapter, returning a
:class:`JsonShapeStatement` whose result has :data:`COLUMNS`. It is an optional
method found with ``getattr``, never a protocol member, so a host's own adapter
that has not grown it stays a valid adapter and the command refuses on it. One whose
warehouse has its own name for a JSON column also defines ``json_column_kind``
(:func:`.base.json_column_kind`). This module holds the DuckDB and BigQuery
statements; :mod:`.json_shape_dialects` holds the others.

Three kinds of row come back, told apart by ``tag``:

- ``s``: one per row state (``path`` is ``valid``, ``null``, ``empty`` or
  ``invalid``), with the rows in it.
- ``k``: distinct keys. ``type`` ``l`` counts the listed keys of the object at
  ``path``, and comes back only above the cap; ``type`` ``m`` counts the withheld
  keys behind the map path ``path``.
- ``n``: one per path and JSON type, with the rows holding that type there, and
  one per path with ``type`` ``*``, with the rows where the path is present.

A path is encoded, never rendered in SQL: each segment is ``<bytes>:<segment>``,
where a segment is ``k<key>`` for a listed key, ``e`` for an array's elements and
``m`` for a map's values. The length prefix is what keeps a key holding any
character from being read as structure.
"""

from __future__ import annotations

import hashlib
from collections.abc import Sequence
from dataclasses import dataclass

#: The columns every statement returns, in order.
COLUMNS = (
    "tag",
    "depth",
    "path",
    "type",
    "n",
    "integers",
    "numbers",
    "iso_dates",
    "iso_timestamps",
    "uuids",
    "cut",
    "total_paths",
)

#: The format columns, by the name the payload gives each.
FORMAT_COLUMNS = {
    "integer": "integers",
    "number": "numbers",
    "iso_date": "iso_dates",
    "iso_timestamp": "iso_timestamps",
    "uuid": "uuids",
}

ELEMENTS = "e"
MAP_VALUES = "m"
KEY = "k"

_UUID = "[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}"
_DATE = "[0-9]{4}-(0[1-9]|1[0-2])-(0[1-9]|[12][0-9]|3[01])"

#: A key that reads as an identifier, so a value rather than a field name: digits
#: with their separators (an id, a phone number, a year and month), a UUID, 16 or
#: more hexadecimal characters, a date with anything after it, an email. RE2, and
#: free of backslashes and quotes, so every dialect takes it as it stands.
_EMAIL = "[^@ ]+@[^@ ]+[.][^@ ]+"
_IDENTIFIERS = (
    "[+-]?[0-9][0-9 ().:/_-]*"
    f"|{_UUID}"
    "|[0-9a-fA-F]{16,}"
    "|[0-9]{4}-[0-9]{2}-[0-9]{2}.*"
)
IDENTIFIER_KEY = f"^({_IDENTIFIERS}|{_EMAIL})$"


def identifier_key_where_dollar_skips_a_newline(matches: str, no_newline: str) -> str:
    """:data:`IDENTIFIER_KEY` for a dialect whose ``$`` also matches before a newline
    that ends the text. ``matches`` has a ``{}`` for the pattern, and ``no_newline``
    holds where the key has none.

    Only an email may hold a newline and still be an identifier, so only the others
    are refused one: refusing it to both would list such an email as a field name.
    """

    others = matches.replace("{}", f"^({_IDENTIFIERS})$")
    email = matches.replace("{}", f"^{_EMAIL}$")
    return f"(({others} AND {no_newline}) OR {email})"


#: What a string's text reads as. ``integer`` and ``number`` leave out a leading
#: zero (``007``), which a cast would drop.
STRING_FORMATS = {
    "integer": "^-?(0|[1-9][0-9]*)$",
    "number": "^-?(0|[1-9][0-9]*)([.][0-9]+)?([eE][+-]?[0-9]+)?$",
    "iso_date": f"^{_DATE}$",
    "iso_timestamp": (
        f"^{_DATE}[T ][0-9]{{2}}:[0-9]{{2}}(:[0-9]{{2}}([.][0-9]+)?)?"
        " ?(Z|[+-][0-9]{2}(:?[0-9]{2})?)?$"
    ),
    "uuid": f"^{_UUID}$",
}
#: A JSON number written with no fraction and no exponent.
_WHOLE_NUMBER = "^-?[0-9]+$"


@dataclass(frozen=True)
class JsonShapeStatement:
    """One read of the column: the SELECT, the sample it reads, if any, and what the
    caller should know about how it reads."""

    sql: str
    sample_percent: float | None = None
    notes: tuple[str, ...] = ()


#: Per connector priced in time: the least one read takes, in seconds, and the rows a
#: second it walks. Parsing and walking a document costs far more than scanning it, so
#: the scan rate a query is priced at would quote a read at a hundredth of its time,
#: and the quote is also what caps the statement. Each rate is about half of what a
#: small warehouse did over documents of 700 bytes and 37 values; Snowflake's and
#: MotherDuck's were not measured at that size and take the common one.
_WALK_RATES = {
    "postgres": (1.0, 1_000),
    "redshift": (20.0, 2_500),
    "clickhouse": (2.0, 6_000),
    "trino": (3.0, 4_000),
    "databricks": (3.0, 8_000),
    "snowflake": (4.0, 8_000),
    "motherduck": (2.0, 8_000),
}
#: Stored bytes counted as one row, so a table of few and large documents is not
#: priced by its rows alone.
_BYTES_PER_ROW = 1024
#: What a read of a relation with no size in the catalog, such as a view, is quoted.
_UNSIZED_SECONDS = 60.0


def walk_seconds(
    connector: str,
    rows: int | None,
    stored_bytes: int | None,
    sample_percent: float | None = None,
    *,
    unsized: float = _UNSIZED_SECONDS,
) -> float:
    """The price of one read on a connector priced in time. A heuristic, from the
    catalog's row count and size."""

    least, rate = _WALK_RATES[connector]
    if rows is None and stored_bytes is None:
        return max(unsized, least)
    walked = max(rows or 0, (stored_bytes or 0) / _BYTES_PER_ROW)
    return max(walked * (sample_percent or 100.0) / 100.0 / rate, least)


def encode_path(segments: Sequence[str]) -> str:
    """The encoded form of a path's segments, as the statements write it."""

    return "".join(f"{len(s.encode('utf-8'))}:{s}" for s in segments)


def decode_path(encoded: str) -> tuple[str, ...]:
    """The segments of an encoded path."""

    raw = encoded.encode("utf-8")
    segments: list[str] = []
    at = 0
    while at < len(raw):
        colon = raw.index(b":", at)
        end = colon + 1 + int(raw[at:colon])
        segments.append(raw[colon + 1 : end].decode("utf-8"))
        at = end
    return tuple(segments)


#: Rows one read returns at most. Each path has a presence row, at most six types and
#: a map count, so this holds 5,000 paths and the row states. The same for every
#: ``--max-paths``: a small path cap must not cut the rows that name the maps, which
#: is what ends the reads.
ROW_LIMIT = 8 * 5000 + 8


def digests(map_parents: Sequence[str]) -> str:
    # The parents go in as digests of their encoded paths. A path holds key names
    # the column supplied, and a digest needs no escaping in any dialect.
    return ", ".join(
        f"'{hashlib.sha256(p.encode('utf-8')).hexdigest()}'" for p in map_parents
    )


def final_select(source: str, key_cap: int, limit: int, *, tag: str = "tag") -> str:
    # ``tag`` is the name ``source`` gives that column: Redshift reserves the word.
    # Row states first, then the objects over the cap, shallowest first: before a
    # map is known its keys crowd the result, and the limit may cut paths but must
    # never cut the row that names the map. The total is a window over the same
    # rows, so the walk is referenced once.
    return f"""
SELECT {tag}, depth, path, type, n, integers, numbers, iso_dates, iso_timestamps,
  uuids, cut,
  SUM(CASE WHEN {tag} = 'n' AND type = '*' THEN 1 ELSE 0 END) OVER () AS total_paths
FROM {source}
WHERE NOT ({tag} = 'k' AND type = 'l' AND n <= {int(key_cap)})
ORDER BY CASE WHEN {tag} = 's' THEN 0 WHEN {tag} = 'k' AND type = 'l' THEN 1 ELSE 2 END,
  depth, path, {tag}, type
LIMIT {int(limit)}"""  # noqa: S608 - fixed text and integers


def duckdb_statement(
    source: str,
    column: str,
    *,
    depth: int,
    map_parents: Sequence[str],
    key_cap: int,
    limit: int,
) -> str:
    """The DuckDB statement: a recursive walk over ``json_each``.

    ``source`` and ``column`` arrive quoted. DuckDB's parser is laxer than JSON
    (it accepts ``NaN`` and a trailing comma), so such a row counts as valid.
    """

    forced = f"sha256(w.pc) IN ({digests(map_parents)})" if map_parents else "FALSE"
    is_map = f"({forced} OR regexp_matches(e.key, '{IDENTIFIER_KEY}'))"
    segment = (
        f"CASE WHEN w.jt = 'ARRAY' THEN '{ELEMENTS}' WHEN {is_map} THEN '{MAP_VALUES}' "
        f"ELSE '{KEY}' || e.key END"
    )
    whole = "jt IN ('BIGINT', 'UBIGINT', 'HUGEINT', 'UHUGEINT')"

    def text(name: str) -> str:
        """Whether every string this row holds at the path reads as ``name``."""

        pattern = STRING_FORMATS[name]
        return f"bool_and(jt = 'VARCHAR' AND regexp_matches(node ->> '$', '{pattern}'))"

    return f"""
WITH RECURSIVE source_rows AS (
  SELECT row_number() OVER () AS rid, CAST({column} AS VARCHAR) AS txt FROM {source}),
base AS MATERIALIZED (
  SELECT rid, state, CASE WHEN state = 'valid' THEN CAST(txt AS JSON) END AS doc
  FROM (SELECT rid, txt,
      CASE WHEN txt IS NULL THEN 'null'
           WHEN trim(txt, ' ' || chr(9) || chr(10) || chr(13)) = '' THEN 'empty'
           WHEN json_valid(txt) THEN 'valid' ELSE 'invalid' END AS state
    FROM source_rows)),
walk AS (
  SELECT rid, 0 AS depth, doc AS node, json_type(doc) AS jt, '' AS pc,
    CAST(NULL AS VARCHAR) AS parent, CAST(NULL AS VARCHAR) AS raw_key, FALSE AS mapped
  FROM base WHERE state = 'valid'
  UNION ALL
  SELECT rid, depth, node, jt, parent || CAST(strlen(seg) AS VARCHAR) || ':' || seg,
    parent, raw_key, mapped
  FROM (
    SELECT w.rid, w.depth + 1 AS depth, e.value AS node, e.type AS jt,
      {segment} AS seg, w.pc AS parent,
      CASE WHEN w.jt = 'OBJECT' THEN e.key END AS raw_key,
      w.jt = 'OBJECT' AND {is_map} AS mapped
    FROM walk AS w, json_each(w.node) AS e
    WHERE w.depth < {int(depth)} AND w.jt IN ('OBJECT', 'ARRAY'))),
typed AS MATERIALIZED (
  SELECT rid, depth, pc,
    CASE jt WHEN 'OBJECT' THEN 'object' WHEN 'ARRAY' THEN 'array'
      WHEN 'VARCHAR' THEN 'string' WHEN 'BOOLEAN' THEN 'boolean'
      WHEN 'NULL' THEN 'null' ELSE 'number' END AS t,
    bool_and({whole}) OR {text("integer")} AS is_integer,
    {text("number")} AS is_number,
    {text("iso_date")} AS is_date,
    {text("iso_timestamp")} AS is_timestamp,
    {text("uuid")} AS is_uuid,
    bool_or(depth = {int(depth)} AND (
      (jt = 'OBJECT' AND len(json_keys(node)) > 0)
      OR (jt = 'ARRAY' AND json_array_length(node) > 0))) AS is_cut
  FROM walk GROUP BY 1, 2, 3, 4),
found AS (
  SELECT 's' AS tag, 0 AS depth, state AS path, '' AS type, count(*) AS n,
    0 AS integers, 0 AS numbers, 0 AS iso_dates, 0 AS iso_timestamps, 0 AS uuids,
    0 AS cut
  FROM base GROUP BY state
  UNION ALL
  SELECT 'n', depth, pc, t, count(*), count_if(is_integer), count_if(is_number),
    count_if(is_date), count_if(is_timestamp), count_if(is_uuid), count_if(is_cut)
  FROM typed GROUP BY depth, pc, t
  UNION ALL
  SELECT 'n', depth, pc, '*', count(DISTINCT rid), 0, 0, 0, 0, 0, 0
  FROM typed GROUP BY depth, pc
  UNION ALL
  SELECT 'k', depth, CASE WHEN mapped THEN parent || '1:{MAP_VALUES}' ELSE parent END,
    CASE WHEN mapped THEN 'm' ELSE 'l' END, count(DISTINCT raw_key), 0, 0, 0, 0, 0, 0
  FROM walk WHERE raw_key IS NOT NULL GROUP BY depth, parent, mapped)
{final_select("found", key_cap, limit)}"""  # noqa: S608 - quoted identifiers only


def bigquery_statement(
    source: str,
    column: str,
    *,
    native: bool,
    depth: int,
    map_parents: Sequence[str],
    key_cap: int,
    limit: int,
) -> str:
    """The BigQuery statement: the walk unrolled to ``depth`` as arrays per row.

    ``source`` (with its sample clause) and ``column`` arrive quoted. BigQuery
    expands a CTE at every reference, so each level reads the one before it once
    and the walk stays linear in the depth. ``JSON_KEYS`` quotes a key that holds
    a dot, a quote or a backslash, so such a key is unquoted before it is used.
    """

    if native:
        parsed = f"{column} AS doc"
        state = "CASE WHEN doc IS NULL THEN 'null' ELSE 'valid' END"
    else:
        parsed = (
            f"{column} AS txt, "
            f"SAFE.PARSE_JSON({column}, wide_number_mode => 'round') AS doc"
        )
        state = (
            "CASE WHEN txt IS NULL THEN 'null' "
            "WHEN TRIM(txt, ' \\t\\n\\r') = '' THEN 'empty' "
            "WHEN doc IS NULL THEN 'invalid' ELSE 'valid' END"
        )
    key = "IF(STARTS_WITH(k, '\"'), STRING(PARSE_JSON(k)), k)"
    forced = (
        f"TO_HEX(SHA256(x.pc)) IN ({digests(map_parents)})" if map_parents else "FALSE"
    )
    is_map = f"({forced} OR REGEXP_CONTAINS({key}, r'{IDENTIFIER_KEY}'))"
    segment = f"IF({is_map}, '{MAP_VALUES}', CONCAT('{KEY}', {key}))"
    levels = ""
    for level in range(1, depth + 1):
        before = f"lv{level - 1}"
        levels += f""",
walk{level} AS (SELECT *, ARRAY(SELECT AS STRUCT * FROM (
    SELECT x.node[{key}] AS node,
      CONCAT(x.pc, CAST(BYTE_LENGTH({segment}) AS STRING), ':', {segment}) AS pc,
      x.pc AS parent, {key} AS raw_key, {is_map} AS mapped
    FROM UNNEST({before}) AS x, UNNEST(JSON_KEYS(x.node, 1)) AS k
    WHERE JSON_TYPE(x.node) = 'object'
    UNION ALL
    SELECT element, CONCAT(x.pc, '1:{ELEMENTS}'), x.pc,
      CAST(NULL AS STRING), FALSE
    FROM UNNEST({before}) AS x, UNNEST(JSON_QUERY_ARRAY(x.node)) AS element
    WHERE JSON_TYPE(x.node) = 'array')) AS lv{level}
  FROM walk{level - 1})"""  # noqa: S608 - fixed text and integers
    nodes = " UNION ALL ".join(
        f"SELECT {level} AS depth, x.* FROM UNNEST(lv{level}) AS x"  # noqa: S608
        for level in range(depth + 1)
    )

    def text(name: str) -> str:
        """Whether every string this row holds at the path reads as ``name``."""

        return (
            "LOGICAL_AND(COALESCE(REGEXP_CONTAINS(SAFE.STRING(y.node), "
            f"r'{STRING_FORMATS[name]}'), FALSE))"
        )

    whole = (
        "LOGICAL_AND(JSON_TYPE(y.node) = 'number' "
        f"AND REGEXP_CONTAINS(TO_JSON_STRING(y.node), r'{_WHOLE_NUMBER}'))"
    )
    return f"""
WITH source_rows AS (SELECT {parsed} FROM {source}),
walk0 AS (
  SELECT {state} AS state,
    IF(doc IS NULL, [], [STRUCT(doc AS node, '' AS pc, CAST(NULL AS STRING) AS parent,
      CAST(NULL AS STRING) AS raw_key, FALSE AS mapped)]) AS lv0
  FROM source_rows){levels},
per_row AS (
  SELECT ARRAY(SELECT AS STRUCT * FROM (
    SELECT 's' AS tag, 0 AS depth, state AS path, '' AS type,
      CAST(NULL AS STRING) AS raw_key, FALSE AS is_integer, FALSE AS is_number,
      FALSE AS is_date, FALSE AS is_timestamp, FALSE AS is_uuid, FALSE AS is_cut
    UNION ALL
    SELECT 'n', y.depth, y.pc, JSON_TYPE(y.node), CAST(NULL AS STRING),
      {whole} OR {text("integer")}, {text("number")}, {text("iso_date")},
      {text("iso_timestamp")}, {text("uuid")},
      LOGICAL_OR(y.depth = {int(depth)} AND (
        ARRAY_LENGTH(JSON_KEYS(y.node, 1)) > 0
        OR COALESCE(ARRAY_LENGTH(JSON_QUERY_ARRAY(y.node)), 0) > 0))
    FROM ({nodes}) AS y GROUP BY 2, 3, 4
    UNION ALL
    SELECT DISTINCT 'n', y.depth, y.pc, '*', CAST(NULL AS STRING),
      FALSE, FALSE, FALSE, FALSE, FALSE, FALSE
    FROM ({nodes}) AS y
    UNION ALL
    SELECT DISTINCT 'k', y.depth,
      IF(y.mapped, CONCAT(y.parent, '1:{MAP_VALUES}'), y.parent),
      IF(y.mapped, 'm', 'l'), y.raw_key, FALSE, FALSE, FALSE, FALSE, FALSE, FALSE
    FROM ({nodes}) AS y WHERE y.raw_key IS NOT NULL)) AS items
  FROM walk{depth}),
grouped AS (
  SELECT i.tag, i.depth, i.path, i.type, i.raw_key, COUNT(*) AS n,
    COUNTIF(i.is_integer) AS integers, COUNTIF(i.is_number) AS numbers,
    COUNTIF(i.is_date) AS iso_dates, COUNTIF(i.is_timestamp) AS iso_timestamps,
    COUNTIF(i.is_uuid) AS uuids, COUNTIF(i.is_cut) AS cut
  FROM per_row, UNNEST(items) AS i GROUP BY 1, 2, 3, 4, 5),
found AS (
  SELECT tag, depth, path, type, IF(tag = 'k', COUNT(*), SUM(n)) AS n,
    SUM(integers) AS integers, SUM(numbers) AS numbers, SUM(iso_dates) AS iso_dates,
    SUM(iso_timestamps) AS iso_timestamps, SUM(uuids) AS uuids, SUM(cut) AS cut
  FROM grouped GROUP BY tag, depth, path, type)
{final_select("found", key_cap, limit)}"""  # noqa: S608 - quoted identifiers only
