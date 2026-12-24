"""Versioned statement policy for hosts running untrusted dbt projects."""

from __future__ import annotations

from typing import Any

_COMMON = {
    "stored_procedure_or_call": ["CALL", "EXEC"],
    "dynamic_sql": ["EXECUTE", "PREPARE", "DECLARE", "BEGIN", "scripting blocks"],
    "external_access": ["external readers and scanners"],
    "unapproved_function": ["unknown or qualified function without exact approval"],
    "multi_statement": ["multiple statements"],
    "write": ["DML"],
    "ddl": ["DDL"],
    "not_a_query": ["unreadable or non-query SQL"],
}
_FORMS = {
    "duckdb": (
        ["query", "query_table"],
        ["file and URL relations", "read_*", "parquet_*", "database scanners"],
    ),
    "bigquery": ([], ["EXTERNAL_QUERY", "ML.*", "AI.*", "EXTERNAL_OBJECT_TRANSFORM"]),
    "snowflake": (
        ["IDENTIFIER", "TO_QUERY"],
        ["@stage", "CORTEX.*", "AI_*", "GET_*_URL"],
    ),
}


def classification(connector: str, requested: bool) -> dict[str, Any]:
    forms = {}
    if connector in _FORMS:
        dynamic, external = _FORMS[connector]
        forms = {key: list(values) for key, values in _COMMON.items()}
        forms["dynamic_sql"].extend(dynamic)
        forms["external_access"].extend(external)
    return {
        "contract": "guarded-subset",
        "version": 1,
        "covered": bool(forms),
        "requested": requested,
        "enforced": requested and bool(forms),
        "forms": forms,
        "limitations": [
            "Compilation, macros and materializations may execute other statements.",
            "Runtime rendering may differ from compilation.",
            "Builtin shadowing, approved functions and views are opaque.",
            "Hosts must isolate execution and restrict warehouse grants.",
        ],
    }


def refusal(sql: str, dialect: str, approved: set[str]) -> str | None:
    """Prefer named refusals even for syntax parsed as an opaque command."""
    import sqlglot
    from sqlglot import exp
    from sqlglot.tokens import TokenType

    from .sql_guard import NotSelectOnlyError, assert_select_only, function_name

    if dialect not in _FORMS:
        return "unsupported_connector"
    tokens = sqlglot.tokenize(sql, read=dialect)
    if not tokens:
        return "not_a_query"
    first = tokens[0].text.upper()
    if first in {"CALL", "EXEC"}:
        return "stored_procedure_or_call"
    if first in {
        "EXECUTE",
        "EXECUTE IMMEDIATE",
        "PREPARE",
        "DECLARE",
        "BEGIN",
        "IF",
        "WHILE",
        "FOR",
        "LOOP",
        "REPEAT",
        "LET",
    }:
        return "dynamic_sql"

    # Preserve qualifiers and spelling before the parser normalizes builtins.
    from .sql_guard import _EXTERNAL_READ_FUNCTIONS, _EXTERNAL_READ_PREFIXES

    def external(name: str) -> bool:
        # The exploration firewall's remote* prefix also matches ordinary UDFs.
        return name in _EXTERNAL_READ_FUNCTIONS or any(
            name.startswith(p) for p in _EXTERNAL_READ_PREFIXES if p != "remote"
        )

    calls = set()
    for i, token in enumerate(tokens):
        if token.token_type != TokenType.L_PAREN or i == 0:
            continue
        j = i - 1
        parts = [tokens[j].text.lower()]
        while j >= 2 and tokens[j - 1].token_type == TokenType.DOT:
            j -= 2
            parts.insert(0, tokens[j].text.lower())
        if dialect == "bigquery":
            parts = ".".join(parts).split(".")
        name = parts[-1]
        if name in {v.lower() for v in _FORMS[dialect][0]}:
            return "dynamic_sql"
        if dialect == "bigquery" and (
            set(parts[:-1]) & {"ml", "ai"}
            or name in {"external_query", "external_object_transform"}
        ):
            return "external_access"
        if dialect == "snowflake" and (
            "cortex" in parts[:-1]
            or name.startswith("ai_")
            or (name.startswith("get_") and name.endswith("_url"))
        ):
            return "external_access"
        if external(name):
            return "external_access"
        if len(parts) > 1:
            calls.add(".".join(parts))

    try:
        assert_select_only(sql, dialect=dialect, deny_external_reads=False)
    except NotSelectOnlyError as exc:
        return exc.reason.value if exc.reason else "not_a_query"
    root = sqlglot.parse_one(sql, read=dialect)
    for table in root.find_all(exp.Table):
        if dialect == "snowflake" and table.name.startswith("@"):
            return "external_access"
        if dialect == "duckdb" and any(
            c in table.name for c in ("/", "\\", ".", ":", "*", "?")
        ):
            return "external_access"
        if dialect == "duckdb" and isinstance(table.this, exp.Identifier):
            start = table.this.meta.get("start")
            if start is not None and sql[start] == "'":
                return "external_access"
    if not isinstance(root, (exp.Query, exp.Subquery)):
        return "not_a_query"
    for func in root.find_all(exp.Func):
        name = function_name(func).lower()
        if external(name):
            return "external_access"
        if isinstance(func, exp.Anonymous):
            parent = func.parent
            if (isinstance(parent, exp.Dot) and parent.expression is func) or (
                isinstance(parent, exp.Table) and parent.db
            ):
                # Require a full qualified spelling even if the parser
                # represents the function differently from its tokens.
                if not any(call.endswith("." + func.name.lower()) for call in calls):
                    return "unapproved_function"
                continue
            else:
                calls.add(func.name.lower())
    return "unapproved_function" if calls - approved else None
