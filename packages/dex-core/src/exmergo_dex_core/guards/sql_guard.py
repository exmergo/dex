"""What a statement structurally is: read-only, and what it reads.

The read-only adapter connection already makes writes impossible at the engine.
This guard is the second layer: it parses generated SQL and refuses anything that
is not a single read-only SELECT, so a bug in SQL generation cannot turn into a
write or a multi-statement injection even on a connection that happened to be
writable. Every statement the explore engine sends routes through here.

Alongside that, :func:`referenced_relations` answers the parse-level question of
which relations a statement will ask the connection for, and
:func:`split_statements` answers where one statement in a file ends and the next
begins. Both decide nothing; they exist so a caller can resolve, profile, or
separate what it holds before a policy gate that needs the pieces runs. All three
live here rather than in the firewall because none needs the exploration cache,
which is what lets a caller with no dialect engine reach them.
"""

# TODO: should we use scoped read-only roles instead of SQL semantics inspection?

from __future__ import annotations

import re
from enum import Enum

import sqlglot
from sqlglot import expressions as exp
from sqlglot.tokens import TokenType

from ..errors import DexError, RequestError


class RefusalReason(str, Enum):
    """Why a statement was refused, named rather than left as a node type.

    ``Command`` is sqlglot's catch-all for statements it models no node for, so
    ``CALL proc()``, ``EXEC``, and ``EXECUTE IMMEDIATE`` all arrive as the same
    class and a message quoting that class tells a host nothing it can act on.
    These are the names, read from the statement's leading keyword.

    A code rather than prose because a host branches on it. The message still
    carries the detail; this carries the decision.
    """

    MULTI_STATEMENT = "multi_statement"
    WRITE = "write"
    DDL = "ddl"
    STORED_PROCEDURE_OR_CALL = "stored_procedure_or_call"
    DYNAMIC_SQL = "dynamic_sql"
    UNAPPROVED_FUNCTION = "unapproved_function"
    EXTERNAL_ACCESS = "external_access"
    NOT_A_QUERY = "not_a_query"


class NotSelectOnlyError(DexError):
    """Raised when SQL is not a single read-only SELECT statement.

    ``reason`` is populated on every refusal this module raises. It defaults to
    ``None`` for a caller constructing one by hand, which is a state a host reads
    as "unclassified" rather than as any particular refusal.
    """

    def __init__(self, message: str, *, reason: RefusalReason | None = None):
        super().__init__(message)
        self.reason = reason


def _read_only_roots() -> tuple[type, ...]:
    # SELECT covers aggregates/profiling; WITH wraps a SELECT; a set operation
    # (UNION/INTERSECT/EXCEPT) of SELECTs is read-only; Subquery wraps one;
    # DESCRIBE/PRAGMA are read-only introspection. Built tolerant of sqlglot
    # version differences in how set operations are classed.
    candidates = [
        exp.Select,
        exp.With,
        exp.Subquery,
        exp.Describe,
        exp.Pragma,
        getattr(exp, "SetOperation", None),
        getattr(exp, "Union", None),
        getattr(exp, "Intersect", None),
        getattr(exp, "Except", None),
    ]
    return tuple(c for c in candidates if isinstance(c, type))


# Statement types that write or otherwise mutate; their presence anywhere in the
# parse tree fails the guard, which also catches a write smuggled into a CTE.
_FORBIDDEN = tuple(
    c
    for c in (
        getattr(exp, "Insert", None),
        getattr(exp, "Update", None),
        getattr(exp, "Delete", None),
        getattr(exp, "Drop", None),
        getattr(exp, "Create", None),
        getattr(exp, "Alter", None),
        getattr(exp, "AlterTable", None),
        getattr(exp, "Merge", None),
        getattr(exp, "TruncateTable", None),
        getattr(exp, "Command", None),
    )
    if isinstance(c, type)
)

_ALLOWED_ROOTS = _read_only_roots()


#: Functions that reach past the relations a statement names: a file on the
#: server, a URL, another database, or SQL held in a string. A SELECT calling one
#: is read-only in shape and still reads something nothing profiled, or sends a
#: value somewhere dex cannot see, so the shape check alone cannot admit it.
#: Matched by name on every dialect, because the names do not collide with
#: anything a dialect uses for ordinary work, and lowercase, since ClickHouse
#: spells them in camel case.
_EXTERNAL_READ_FUNCTIONS = frozenset(
    {
        # Postgres: server files, large objects, and SQL held in a string.
        "pg_read_file",
        "pg_read_binary_file",
        "pg_stat_file",
        "set_config",
        # ClickHouse table functions over files, URLs and other databases.
        "file",
        "filecluster",
        "url",
        "urlcluster",
        "gcs",
        "hudi",
        "deltalake",
        "deltalakecluster",
        "postgresql",
        "jdbc",
        "odbc",
        "mongodb",
        "redis",
        "executable",
        "cluster",
        "clusterallreplicas",
        "merge",
        # DuckDB.
        "glob",
        "getenv",
        "query",
        "query_table",
        "st_read",
        "sniff_csv",
        "delta_scan",
        # BigQuery, Snowflake, Databricks.
        "external_query",
        "infer_schema",
        "http_request",
    }
)

#: Families matched by prefix, where the dialect keeps adding members
#: (``read_csv_auto``, ``s3Cluster``, ``icebergS3``, ``dblink_exec``).
_EXTERNAL_READ_PREFIXES = (
    "read_",  # DuckDB read_csv/json/parquet/text/blob; Databricks read_files/kafka
    "parquet_",
    "iceberg",
    "sqlite_",
    "postgres_",
    "mysql",
    "dblink",
    "lo_",
    "pg_ls_",
    "query_to_xml",
    "table_to_xml",
    "schema_to_xml",
    "database_to_xml",
    "cursor_to_xml",
    "remote",
    "s3",
    "hdfs",
    "azureblob",
)


def function_name(node: exp.Func) -> str:
    """The name a function was called by, lowercase."""

    # AnonymousAggFunc and CombinedAggFunc are how sqlglot parses every
    # ClickHouse aggregate it has no canonical class for; like Anonymous they
    # carry the written name in `this`, and their own sql_name() is the class
    # name ("anonymous_agg_func"), which would match nothing and silently make
    # every such aggregate carry.
    if isinstance(node, (exp.Anonymous, exp.AnonymousAggFunc, exp.CombinedAggFunc)):
        return str(node.this).lower()
    return node.sql_name().lower()


def external_read_function(root: exp.Expression) -> str | None:
    """The first function in ``root`` that reads outside the named relations.

    Over every function node, typed ones included: sqlglot models DuckDB's
    ``read_csv`` as its own class rather than as an anonymous call, so a check
    over anonymous calls alone would miss the one the advisory was about.
    """

    for node in root.find_all(exp.Func):
        name = function_name(node)
        if name in _EXTERNAL_READ_FUNCTIONS or name.startswith(_EXTERNAL_READ_PREFIXES):
            return name
    return None


def assert_select_only(
    sql: str, *, dialect: str = "duckdb", deny_external_reads: bool = True
) -> str:
    """Return ``sql`` unchanged if it is a single read-only query; else raise.

    Multi-statement input (``;``-chained) is refused outright: profiling never
    needs more than one statement, and allowing several is how a DDL/DML slips in.
    A read or write node anywhere in the tree (not just at the root) fails it.

    A call to a function that reads a file, a URL, another database, or SQL held
    in a string is refused too, wherever it sits, and no configuration lifts
    that: the setting that could would live in a file an agent may write. The
    one caller that turns it off is the authoring check on dbt model SQL, which
    dbt runs under the user's own profile and whose values never come back
    through dex; it warns there instead (``deny_external_reads=False``).
    """

    statements = [s for s in sqlglot.parse(sql, dialect=dialect) if s is not None]
    if len(statements) != 1:
        raise NotSelectOnlyError(
            f"expected exactly one statement, parsed {len(statements)}",
            reason=RefusalReason.MULTI_STATEMENT,
        )

    root = statements[0]
    if not isinstance(root, _ALLOWED_ROOTS):
        raise NotSelectOnlyError(
            f"only read-only SELECT statements are allowed, got {type(root).__name__}",
            reason=classify_refusal(root),
        )
    if _FORBIDDEN:
        forbidden = next(root.find_all(*_FORBIDDEN), None)
        if forbidden is not None:
            raise NotSelectOnlyError(
                f"write/DDL statement is not allowed: {type(forbidden).__name__}",
                reason=classify_refusal(forbidden),
            )
    if deny_external_reads:
        called = external_read_function(root)
        if called is not None:
            raise NotSelectOnlyError(
                f"function {called} is not permitted: it reads a file, a URL, "
                "another database, or SQL held in a string, none of which the "
                "exploration cache profiled or the PII firewall can see. Query "
                "cached tables and views",
                reason=RefusalReason.UNAPPROVED_FUNCTION,
            )
    return sql


#: The leading keyword of a `Command` node, mapped to what it actually is. A
#: procedural call and a dynamic statement are different problems for a host:
#: the first names something the warehouse may or may not allow, the second is
#: SQL that does not exist yet and therefore cannot be reviewed at all.
_COMMAND_REASONS: dict[str, RefusalReason] = {
    "CALL": RefusalReason.STORED_PROCEDURE_OR_CALL,
    "EXEC": RefusalReason.STORED_PROCEDURE_OR_CALL,
    "EXECUTE": RefusalReason.DYNAMIC_SQL,
    "PREPARE": RefusalReason.DYNAMIC_SQL,
    "DECLARE": RefusalReason.DYNAMIC_SQL,
    "BEGIN": RefusalReason.DYNAMIC_SQL,
}

_DDL_NODES = tuple(
    c
    for c in (
        getattr(exp, "Drop", None),
        getattr(exp, "Create", None),
        getattr(exp, "Alter", None),
        getattr(exp, "AlterTable", None),
        getattr(exp, "TruncateTable", None),
    )
    if isinstance(c, type)
)

# Scripting statements sqlglot models with a node of their own on some dialects
# (BigQuery's DECLARE) and leaves as a `Command` on others.
_SCRIPTING_NODES = tuple(
    c for c in (getattr(exp, "Declare", None),) if isinstance(c, type)
)


def classify_refusal(node: exp.Expression) -> RefusalReason:
    """Name what this node is, for a refusal a host can branch on.

    Read from the node class where sqlglot models one, and from the leading
    keyword where it does not, which is the whole reason this exists: every
    procedural and dynamic form on every dialect collapses into ``Command``, and
    the difference between them is exactly what a guarded build has to report.
    """

    if isinstance(node, _DDL_NODES):
        return RefusalReason.DDL
    if isinstance(node, _SCRIPTING_NODES):
        return RefusalReason.DYNAMIC_SQL
    if isinstance(node, exp.Command):
        keyword = str(node.this or "").strip().split()[0].upper() if node.this else ""
        return _COMMAND_REASONS.get(keyword, RefusalReason.NOT_A_QUERY)
    if _FORBIDDEN and isinstance(node, _FORBIDDEN):
        return RefusalReason.WRITE
    return RefusalReason.NOT_A_QUERY


_LEADING_COMMENTS = re.compile(r"\A(?:\s+|--[^\n]*(?:\n|\Z)|/\*.*?\*/)*", re.DOTALL)


def leading_keyword_refusal(sql: str) -> RefusalReason | None:
    """Name a procedural or dynamic statement from the keyword it starts with.

    For text sqlglot cannot parse as one statement: a scripting block is several
    statements on one dialect and a syntax error on another, and it is still a
    scripting block.
    """

    preamble = _LEADING_COMMENTS.match(sql)
    words = sql[preamble.end() if preamble else 0 :].split(None, 1)
    return _COMMAND_REASONS.get(words[0].rstrip(";").upper()) if words else None


def referenced_relations(sql: str, *, dialect: str = "duckdb") -> list[str]:
    """The physical relations a statement reads, as written, in order.

    A parse-level fact rather than a policy: it says which names a statement will
    ask the connection for, so a caller can resolve or profile them before the
    firewall adjudicates. The firewall stays the authority on what a query may
    read, and this never widens or narrows that.

    CTE names are excluded, because a CTE is defined by the statement itself
    rather than looked up in the connection, so treating one as a relation
    invents a missing table. Only an unqualified reference can be a CTE, so a
    qualified name of the same spelling is still a relation.

    Unparseable input returns an empty list rather than raising: the guards that
    parse for policy own that refusal, and duplicating it here would give one bad
    statement two different error messages depending on who looked first.
    """

    try:
        parsed = sqlglot.parse_one(sql, read=dialect)
    except Exception:
        return []

    ctes = {cte.alias_or_name.lower() for cte in parsed.find_all(exp.CTE)}
    names: list[str] = []
    for table in parsed.find_all(exp.Table):
        name = _relation_name(table, ctes)
        if name and name not in names:
            names.append(name)
    return names


def aliased_relations(sql: str, *, dialect: str = "duckdb") -> list[tuple[str, str]]:
    """Each physical relation a statement reads under an alias, as
    ``(alias, relation)`` pairs in order, with the relation as written.

    The same relations as :func:`referenced_relations`, so CTEs and table-valued
    functions are left out, and unparseable input returns an empty list.
    """

    try:
        parsed = sqlglot.parse_one(sql, read=dialect)
    except Exception:
        return []

    ctes = {cte.alias_or_name.lower() for cte in parsed.find_all(exp.CTE)}
    pairs: list[tuple[str, str]] = []
    for table in parsed.find_all(exp.Table):
        name = _relation_name(table, ctes)
        if name and table.alias and (table.alias, name) not in pairs:
            pairs.append((table.alias, name))
    return pairs


def _relation_name(table: exp.Table, ctes: set[str]) -> str | None:
    # A plain identifier only. A table-valued function (a set-returning
    # function, TABLE(FLATTEN(...))) parses as a Table node whose `this` is a
    # call, and reporting one as a relation would send a caller off to resolve
    # or profile something that is not an object.
    if not isinstance(table.this, exp.Identifier):
        return None
    parts = (table.args.get("catalog"), table.args.get("db"), table.this)
    name = ".".join(part.name for part in parts if part)
    if not name or not table.name:
        return None
    if name == table.name and name.lower() in ctes:
        return None
    return name


# What a line has to start with to be read as a statement of its own. Narrower
# than what the firewall accepts, and deliberately: a continuation line like
# `from orders` parses as a complete query on DuckDB, so without this a statement
# split across two unterminated lines becomes two statements that both run and one
# of which answers a question nobody asked.
_STATEMENT_STARTS = frozenset(
    {TokenType.SELECT, TokenType.WITH, TokenType.L_PAREN},
)

_TERMINATE_HINT = (
    "This file has no semicolons, so every line is read as one statement; "
    "terminate statements with `;` to let one span several lines"
)


def split_statements(text: str, *, dialect: str = "duckdb") -> list[tuple[str, int]]:
    """Cut a file of SQL into statements, each with the line it starts on.

    Two spellings are accepted because both are what people already have on disk:
    a semicolon-separated file, and a file of one statement per line. Which one is
    in front of it is decided by the text, not by a flag: a top-level semicolon
    anywhere means semicolon-separated, and its absence means line-per-statement.

    Boundaries come from the tokenizer rather than from ``str.split(";")``, so a
    semicolon inside a string literal or a comment is text and not a boundary. The
    raw source is sliced rather than regenerated from the parse tree, because the
    firewall and the query ledger must see the statement the caller wrote.

    Line mode is the only one that validates here, and the asymmetry is the point.
    Without terminators a statement that fails to parse means the *boundaries* are
    ambiguous, so the failure cannot honestly be pinned on one statement and the
    whole file is refused naming the line. With terminators the boundaries are
    unambiguous, so an unparseable statement is left to the caller's own guard,
    which refuses it individually and lets its neighbors run.

    Raises :class:`~..errors.RequestError` on text this cannot be cut apart.
    """

    try:
        tokens = sqlglot.tokenize(text, read=dialect)
    except sqlglot.errors.TokenError as exc:
        raise RequestError(f"could not read the SQL: {exc}") from exc

    if any(token.token_type is TokenType.SEMICOLON for token in tokens):
        bounds = [
            (token.start, token.end + 1)
            for token in tokens
            if token.token_type is TokenType.SEMICOLON
        ]
        cut = []
        start = 0
        for stop, resume in [*bounds, (len(text), len(text))]:
            chunk = text[start:stop]
            if chunk.strip():
                leading = len(chunk) - len(chunk.lstrip())
                cut.append(
                    (chunk.strip(), text.count("\n", 0, start + leading) + 1),
                )
            start = resume
    else:
        cut = []
        for number, line in enumerate(text.splitlines(), start=1):
            stripped = line.strip()
            if not stripped:
                continue
            try:
                on_line = sqlglot.tokenize(stripped, read=dialect)
            except sqlglot.errors.TokenError as exc:
                raise RequestError(f"line {number} could not be read: {exc}") from exc
            if not on_line:
                continue
            if on_line[0].token_type not in _STATEMENT_STARTS:
                raise RequestError(
                    f"line {number} does not begin a statement (it starts with "
                    f"{on_line[0].text!r}). {_TERMINATE_HINT}"
                )
            try:
                sqlglot.parse_one(stripped, read=dialect)
            except sqlglot.errors.SqlglotError as exc:
                raise RequestError(
                    f"line {number} is not a complete statement: {exc}. "
                    f"{_TERMINATE_HINT}"
                ) from exc
            cut.append((stripped, number))

    if not cut:
        raise RequestError("no SQL statements found")
    return cut
