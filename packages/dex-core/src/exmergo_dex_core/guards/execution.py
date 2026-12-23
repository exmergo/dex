"""What actually stops a guarded build overrunning, per connector.

`transform build` refuses a prod target, prices the run from a free dry run, and
takes the confirm handshake. All three happen in this process. A host running the
build in a sandbox is asking a different question: once dex has handed the work
to a dbt subprocess, what does the *provider* enforce, and what does it not.

The two answers differ more than they look. On BigQuery the binding control is
``maximum_bytes_billed``, and it is written into the project's ``profiles.yml``
by ``transform init`` from the ceiling configured at that moment, so a later
``--budget`` does not move it and a hand-written profile may not carry it at all.
On the compute-time connectors it is a statement timeout in the same file. On
Postgres and ClickHouse dex winds the confirmed budget into environment variables
the subprocess reads, which is the one case where the cap follows the budget of
the run. On DuckDB nothing provider-side binds anything, because there is no
provider: the file is opened read-only, and that is a different guarantee from a
spend control.

So this reads the rendered profile rather than reporting what dex would have
written. A control dex intended and the project does not carry is not a control,
and reporting it would be the specific failure this module exists to prevent: a
build that reports it was capped when it was not.

**A target named ``dev`` is not by itself evidence of anything.** ``binding`` is
the field that says whether any provider-side control was actually found, and it
is false far more often than a reader expects.
"""

from __future__ import annotations

import re
from pathlib import Path
from typing import Any

from pydantic import BaseModel, Field

from ..envelope import EstimateQuality, Paradigm, paradigm_unit


class ProviderControl(BaseModel):
    """One control the warehouse itself enforces on a build statement.

    ``source`` is where the value came from and is the field that decides how
    much it is worth: ``profile`` means it is written into the project's
    ``profiles.yml`` and is whatever was configured when that file was rendered,
    ``budget`` means dex winds the confirmed budget of *this* run into it, and
    ``connection`` means the adapter sets it on the handle it opens.
    """

    name: str
    binds: str
    source: str
    unit: str | None = None
    value: float | None = None
    detail: str | None = None


#: The name and version the statement classification is published under. The
#: shipped conformance vectors carry the same name, and a host checks its own
#: reading of a refusal against them.
STATEMENT_CLASSIFICATION_CONTRACT = "statement-classification"
STATEMENT_CLASSIFICATION_VERSION = 1


class ClassifiedRefusal(BaseModel):
    """One kind of statement the guarded subset refuses on a connector.

    ``reason`` is the code a refusal carries and ``forms`` is what the engine
    recognizes as that kind on this connector, so coverage is read rather than
    assumed from the reason's name.
    """

    reason: str
    forms: list[str]


class StatementClassification(BaseModel):
    """Which statements the engine can refuse on this connector, and whether
    this project's builds are held to that.

    ``enforceable`` says the connector declares a classification and ships
    conformance vectors for it. ``enforced`` says this project's configuration
    turns it on, and is never true where ``enforceable`` is false. ``uncovered``
    names what reading statements before a build cannot see.
    """

    contract: str = STATEMENT_CLASSIFICATION_CONTRACT
    version: int = STATEMENT_CLASSIFICATION_VERSION
    enforceable: bool = False
    enforced: bool = False
    refuses: list[ClassifiedRefusal] = Field(default_factory=list)
    uncovered: list[str] = Field(default_factory=list)


class GuardedExecution(BaseModel):
    """What a guarded build can and cannot be held to on this connector.

    ``binding`` is the headline: whether anything provider-side was actually
    found to enforce a limit on the statements this build will run. ``controls``
    is the evidence for it and ``unsupported`` is what this connector cannot be
    asked for at all, named rather than left to be inferred from an absence.
    """

    connector: str
    paradigm: Paradigm | None = None
    estimate_quality: EstimateQuality | None = None
    binding: bool = False
    controls: list[ProviderControl] = Field(default_factory=list)
    unsupported: list[str] = Field(default_factory=list)
    notes: list[str] = Field(default_factory=list)
    statement_classification: StatementClassification = Field(
        default_factory=StatementClassification
    )

    def data(self) -> dict[str, Any]:
        return {
            "connector": self.connector,
            "paradigm": self.paradigm.value if self.paradigm else None,
            "estimate_quality": (
                self.estimate_quality.value if self.estimate_quality else None
            ),
            "binding": self.binding,
            "unsupported": self.unsupported,
            "controls": [c.model_dump(exclude_none=True) for c in self.controls],
            "statement_classification": self.statement_classification.model_dump(),
        }


#: Per connector: the profile keys that carry a provider-side limit, and what
#: each binds. Keyed by connector rather than by paradigm because two
#: compute-time connectors cap by different mechanisms, and handing one of them
#: the other's key would report a build as capped when nothing capped it.
_PROFILE_CONTROLS: dict[str, list[tuple[str, str, str]]] = {
    "bigquery": [("maximum_bytes_billed", "statement", "bytes")],
    "snowflake": [
        ("query_tag", "statement", ""),
        ("statement_timeout_in_seconds", "statement", "seconds"),
    ],
    "databricks": [("session_properties", "session", "seconds")],
    "redshift": [("statement_timeout", "statement", "seconds")],
    "postgres": [("keepalives_idle", "connection", "seconds")],
}

#: Per connector whose server-side cap `transform build` winds down from the
#: confirmed budget: what that cap is called on the server. Keyed exactly like
#: ``transform.build._CAP_ENV_BUILDERS``, which injects it; a connector listed
#: there and not here would build capped and report no control, and the
#: reverse would report a cap nothing injected.
_BUDGET_CONTROLS: dict[str, str] = {
    "postgres": "statement_timeout",
    "clickhouse": "max_execution_time and max_bytes_to_read",
    "trino": "query_max_run_time and query_max_scan_physical_bytes",
}

#: Coverage each connector structurally cannot give a guarded build, stated by
#: name. An empty list would read as full coverage, which is never true.
_UNSUPPORTED: dict[str, list[str]] = {
    "bigquery": [
        "no server-side wall-clock cap on a build statement: the control is "
        "bytes billed, so a slow query inside the byte cap is not bounded by time"
    ],
    "snowflake": [
        "no bytes-scanned cap: the guarded quantity is warehouse time, so a "
        "statement that reads more than expected inside its timeout is not refused",
        "the warehouse bills uptime rather than statement time: a 60-second "
        "minimum each time it resumes, then every second until AUTO_SUSPEND "
        "suspends it after idling, which no statement-level control avoids; dex "
        "settles that from a model of Snowflake's billing rules, not a meter",
    ],
    "databricks": [
        "no bytes-scanned cap, and the estimate is a floor rather than a "
        "prediction, so the budget bounds time and not volume"
    ],
    "redshift": [
        "no bytes-scanned cap; Serverless additionally bills a 60-second wake "
        "minimum that no statement-level control avoids"
    ],
    "postgres": [
        "nothing is billed in currency, so the guarded quantity is load on the "
        "operational database rather than spend"
    ],
    "clickhouse": [
        "time alone is checked only at block boundaries, which is why the byte "
        "cap is set alongside it rather than instead of it"
    ],
    "trino": [
        "the physical-bytes cap is enforced on an interval of about a second and "
        "some catalogs report no physical input at all, so the run-time cap is "
        "the one that always binds",
        "a federated catalog's own database is bounded only through Trino's "
        "time cap on the statement that reaches it, not by anything set on that "
        "database",
    ],
    "duckdb": [
        "no provider-side spend control of any kind exists: DuckDB is a local "
        "file with no service to enforce a limit, so a build is bounded by the "
        "machine and by dex's own wall-clock watchdog and by nothing else"
    ],
}


def guarded_execution_preflight(
    adapter: Any,
    *,
    project_dir: Path | str | None = None,
    target: str = "dev",
    config: Any = None,
) -> GuardedExecution:
    """What the provider will enforce on this project's next guarded build.

    ``adapter`` supplies the connector, its paradigm, and how good its estimates
    are. ``project_dir`` is read for the rendered profile, and omitting it means
    the report describes the connector rather than this project: ``binding`` is
    then false and a note says why, because "dex did not look" and "nothing binds"
    are different answers and only one of them is safe to act on.

    Free, connectionless, and read-only. It opens no warehouse connection and
    spends nothing on any connector.
    """

    connector = str(getattr(adapter, "name", "") or "")
    paradigm = getattr(adapter, "paradigm", None)
    report = GuardedExecution(
        connector=connector,
        paradigm=paradigm if isinstance(paradigm, Paradigm) else None,
        estimate_quality=(
            adapter_quality
            if isinstance(
                adapter_quality := getattr(adapter, "estimate_quality", None),
                EstimateQuality,
            )
            else None
        ),
        unsupported=list(_UNSUPPORTED.get(connector, [])),
        statement_classification=statement_classification(
            connector,
            enforced=bool(
                getattr(getattr(config, "guards", None), "guarded_subset", False)
            ),
        ),
    )
    if not report.statement_classification.enforceable:
        report.unsupported.append(
            "no statement classification is declared for this connector, so a "
            "build here cannot be held to the guarded subset"
        )

    if connector == "duckdb":
        report.controls.append(
            ProviderControl(
                name="read_only",
                binds="connection",
                source="connection",
                detail="the database file is opened read-only, which bounds what "
                "dex reads and bounds nothing a dbt build writes to the dev target",
            )
        )
        report.notes.append(
            "a dev target on DuckDB is a local file. Nothing here is a spend "
            "control, and the absence is the report rather than an omission from it"
        )
        return report

    if project_dir is None:
        report.notes.append(
            "no project was read, so this describes the connector and not the "
            "build: run this from the project to learn what its profile actually sets"
        )
        return report

    from ..transform.dev_target import target_output

    project = Path(project_dir)
    output = target_output(project, target)
    if not output:
        report.notes.append(
            f"no '{target}' output found in the project's profiles.yml, so dex "
            "could not read what binds this build"
        )
        return report

    unit = paradigm_unit(report.paradigm)
    for key, binds, key_unit in _PROFILE_CONTROLS.get(connector, []):
        if key not in output:
            continue
        value = output[key]
        numeric: float | None = None
        detail = None
        if isinstance(value, dict):
            # Databricks carries the timeout inside session_properties.
            for inner, inner_value in value.items():
                if isinstance(inner_value, (int, float)):
                    numeric = float(inner_value)
                    detail = str(inner)
                    break
            if numeric is None:
                continue
        elif isinstance(value, (int, float)):
            numeric = float(value)
        else:
            # A tag or a string setting says something ran under dex, not that
            # anything was capped, so it is not counted as a control.
            continue
        report.controls.append(
            ProviderControl(
                name=detail or key,
                binds=binds,
                source="profile",
                unit=key_unit or unit,
                value=numeric,
                detail=(
                    "written into profiles.yml when the project was initialized, "
                    "from the ceiling configured then; a later --budget does not "
                    "move it"
                ),
            )
        )

    budget_control = _BUDGET_CONTROLS.get(connector)
    if budget_control is not None:
        from ..transform.dev_target import missing_cap_references
        from ..transform.init import BUILD_CAP_REFERENCES

        missing = missing_cap_references(project, target, connector)
        if missing:
            report.notes.append(
                f"this profile's {BUILD_CAP_REFERENCES[connector][0]} do not "
                f"reference {' or '.join(missing)}, so nothing winds the budget "
                "into a server-side cap: the budget bounds the estimate and "
                "nothing bounds a statement that outruns it"
            )
        else:
            ceiling = getattr(getattr(config, "budget", None), "ceiling", None)
            report.controls.append(
                ProviderControl(
                    name=budget_control,
                    binds="statement",
                    source="budget",
                    unit=unit,
                    value=float(ceiling) if isinstance(ceiling, (int, float)) else None,
                    detail="wound into the dbt subprocess environment from this "
                    "run's confirmed budget, so it follows the budget rather than "
                    "the profile",
                )
            )

    report.binding = bool(report.controls)
    if not report.binding:
        report.notes.append(
            "no provider-side control was found in this project's profile, so "
            "the confirmed budget bounds the estimate and nothing bounds a "
            "statement that outruns it. Re-run `transform init`, or set the cap "
            "in profiles.yml by hand"
        )
    return report


class StatementVerdict(BaseModel):
    """Whether one compiled statement may run under the guarded subset.

    ``node`` names the dbt node the statement compiled from, because a refusal a
    reviewer cannot locate in the project is a refusal they cannot act on.
    """

    node: str
    allowed: bool
    reason: str | None = None
    detail: str | None = None


def guarded_statement_verdict(
    sql: str,
    *,
    node: str,
    dialect: str,
    approved_functions: frozenset[str] | set[str] | None = None,
    guarded_subset: bool = False,
) -> StatementVerdict:
    """Adjudicate one compiled model statement for a guarded build.

    Two layers. The structural one is the same SELECT-only guard every statement
    dex sends already passes, so a compiled model carrying a ``CALL``, an
    ``EXECUTE IMMEDIATE``, a write, or DDL is refused with the reason named
    rather than with a parser's node type.

    The second is the function allowlist, and it runs **only when a caller
    supplies one**. An empty or absent set leaves it off, which is what keeps an
    interactive build working against a warehouse full of local functions the
    engine has never heard of. sqlglot parses a function it does not model as an
    anonymous call, so the check is over exactly those: a dialect builtin is
    modelled and never reaches it, and a project's own UDF does.

    ``guarded_subset`` holds the statement to what a build may run with nobody
    watching it: one query, over relations, calling the dialect's own functions
    and the ones the caller approved. The allowlist is then always on, so an
    absent one approves nothing, and a statement that reaches outside the
    warehouse is refused whatever the allowlist says.
    """

    import sqlglot
    from sqlglot import expressions as exp

    from .sql_guard import NotSelectOnlyError, assert_select_only

    if guarded_subset:
        return _guarded_subset_verdict(
            sql, node=node, dialect=dialect, approved_functions=approved_functions
        )

    try:
        # A compiled model is the user's own, run by dbt under the user's own
        # profile, so the external-read denylist that guards dex's own reads is
        # not applied here; the allowlist below is this surface's function policy.
        assert_select_only(sql, dialect=dialect, deny_external_reads=False)
    except NotSelectOnlyError as exc:
        return StatementVerdict(
            node=node,
            allowed=False,
            reason=exc.reason.value if exc.reason else None,
            detail=str(exc),
        )
    except Exception as exc:
        return StatementVerdict(
            node=node,
            allowed=False,
            reason="not_a_query",
            detail=f"could not be parsed, so it could not be adjudicated: {exc}",
        )

    if not approved_functions:
        return StatementVerdict(node=node, allowed=True)

    try:
        parsed = sqlglot.parse_one(sql, read=dialect)
    except Exception:
        return StatementVerdict(
            node=node,
            allowed=False,
            reason="not_a_query",
            detail="could not be parsed for the function allowlist",
        )
    unapproved = _unapproved_functions(parsed, approved_functions, exp)
    if unapproved:
        return _unapproved_function_verdict(node, unapproved)
    return StatementVerdict(node=node, allowed=True)


def _unapproved_functions(parsed: Any, approved: Any, exp: Any) -> list[str]:
    allowed = {name.lower() for name in approved or ()}
    called = {
        str(call.this).lower() for call in parsed.find_all(exp.Anonymous) if call.this
    }
    return sorted(called - allowed)


def _unapproved_function_verdict(node: str, unapproved: list[str]) -> StatementVerdict:
    return StatementVerdict(
        node=node,
        allowed=False,
        reason="unapproved_function",
        detail=(
            "calls "
            + ", ".join(unapproved)
            + ", which guards.approved_functions does not list"
        ),
    )


class _ConnectorSubset(BaseModel):
    """How one connector spells what the guarded subset refuses.

    The shared external-read denylist in ``sql_guard`` applies to every
    connector. These are the forms it cannot know: a function family named by
    its namespace, and SQL or a relation named by a string or a variable.
    """

    #: Qualified function names, lowercase, matched by prefix.
    external_prefixes: tuple[str, ...] = ()
    #: Functions that run SQL held in a string.
    dynamic_functions: frozenset[str] = frozenset()
    #: What each refusal recognizes here, for the preflight declaration.
    procedure_forms: tuple[str, ...]
    dynamic_forms: tuple[str, ...]
    external_forms: tuple[str, ...]


#: The connectors whose guarded subset is declared, and held to the shipped
#: conformance vectors. A connector absent from here has no declared coverage,
#: and a build that asks for the guarded subset on it is refused.
_GUARDED_SUBSET: dict[str, _ConnectorSubset] = {
    "duckdb": _ConnectorSubset(
        external_prefixes=("http_",),
        dynamic_functions=frozenset({"query", "query_table"}),
        procedure_forms=("CALL",),
        dynamic_forms=("EXECUTE", "PREPARE", "query()", "query_table()"),
        external_forms=(
            "read_* and the other file, URL and attached-database functions",
            "http_* functions",
            "a relation named by a file path or a URL",
        ),
    ),
    "bigquery": _ConnectorSubset(
        external_prefixes=("ml.", "ai.", "obj.", "external_object_transform"),
        procedure_forms=("CALL",),
        dynamic_forms=("EXECUTE IMMEDIATE", "DECLARE", "BEGIN"),
        external_forms=(
            "EXTERNAL_QUERY",
            "the ML., AI. and OBJ. function families",
            "EXTERNAL_OBJECT_TRANSFORM",
        ),
    ),
    "snowflake": _ConnectorSubset(
        external_prefixes=("snowflake.cortex.", "ai_", "system$"),
        procedure_forms=("CALL",),
        dynamic_forms=("EXECUTE IMMEDIATE", "DECLARE", "BEGIN", "IDENTIFIER()"),
        external_forms=(
            "the SNOWFLAKE.CORTEX., AI_ and SYSTEM$ function families",
            "INFER_SCHEMA",
            "a stage read (@stage)",
        ),
    ),
}

_DATA_FILE_SUFFIXES = (
    ".csv",
    ".tsv",
    ".parquet",
    ".json",
    ".jsonl",
    ".ndjson",
    ".gz",
    ".zst",
    ".xlsx",
    ".db",
    ".duckdb",
    ".sqlite",
)

_CALLED_NAME = re.compile(r"\A([\w$.`\"\[\]]+)\s*\(")


def _qualified_function_name(func: Any, dialect: str, exp: Any) -> str | None:
    """The name a function was called by, namespace included, lowercase.

    ``SNOWFLAKE.CORTEX.COMPLETE(...)`` parses as a call to ``COMPLETE`` under
    two dots, and ``ML.GENERATE_TEXT(...)`` as a node whose own name has lost
    the ``ML``, so the name is read back from the SQL the call renders to.
    """

    outer = func
    while isinstance(outer.parent, exp.Dot) and outer.parent.expression is outer:
        outer = outer.parent
    # A table function keeps its namespace on the table that wraps it.
    if isinstance(outer.parent, exp.Table) and outer.parent.this is outer:
        outer = outer.parent
    try:
        rendered = outer.sql(dialect=dialect)
    except Exception:
        return None
    called = _CALLED_NAME.match(rendered)
    return re.sub(r"[`\"\[\]]", "", called.group(1)).lower() if called else None


def _external_access(root: Any, dialect: str, exp: Any) -> str | None:
    """What in ``root`` reaches outside the warehouse's own relations, if anything."""

    from .sql_guard import external_read_function

    subset = _GUARDED_SUBSET.get(dialect, _NO_SUBSET)
    called = external_read_function(root)
    if called is not None:
        return f"function {called}"
    if subset.external_prefixes:
        for func in root.find_all(exp.Func):
            name = _qualified_function_name(func, dialect, exp)
            if name and name.startswith(subset.external_prefixes):
                return f"function {name}"
    for table in root.find_all(exp.Table):
        name = str(table.name or "")
        if name.startswith("@"):
            return f"stage {name}"
        if (
            isinstance(table.this, exp.Identifier)
            and not table.db
            and (
                "/" in name
                or "\\" in name
                or name.lower().endswith(_DATA_FILE_SUFFIXES)
            )
        ):
            return f"file or URL {name}"
    return None


def _dynamic_sql(root: Any, dialect: str, exp: Any) -> str | None:
    """What in ``root`` is SQL, or a relation, that does not exist until it runs."""

    from .sql_guard import function_name

    dynamic_identifier = getattr(exp, "DynamicIdentifier", None)
    if dynamic_identifier is not None and root.find(dynamic_identifier) is not None:
        return "IDENTIFIER() names a relation when the statement runs"
    dynamic = _GUARDED_SUBSET.get(dialect, _NO_SUBSET).dynamic_functions
    for func in root.find_all(exp.Func):
        name = function_name(func)
        if name in dynamic:
            return f"function {name} runs SQL held in a string"
    return None


_NO_SUBSET = _ConnectorSubset(procedure_forms=(), dynamic_forms=(), external_forms=())

#: What adjudicating statements before a build cannot see, on any connector.
_UNCOVERED = [
    "a statement a macro or a materialization issues while a node runs "
    "(run_query, a statement block) is not read: only each node's compiled SQL "
    "and its hooks are",
    "a function the dialect defines is trusted by name, so a project function "
    "created under a builtin's name is not told apart from it",
    "whether an approved function reaches the network is not known to the "
    "engine: approving it is the host's statement that it does not",
]


def statement_classification(
    connector: str, *, enforced: bool = False
) -> StatementClassification:
    """The statement classification ``connector`` declares, if it declares one.

    ``enforced`` is the caller's configuration, reported only where there is a
    classification to enforce.
    """

    subset = _GUARDED_SUBSET.get(connector)
    if subset is None:
        return StatementClassification()
    return StatementClassification(
        enforceable=True,
        enforced=enforced,
        refuses=[
            ClassifiedRefusal(
                reason="stored_procedure_or_call", forms=list(subset.procedure_forms)
            ),
            ClassifiedRefusal(reason="dynamic_sql", forms=list(subset.dynamic_forms)),
            ClassifiedRefusal(
                reason="external_access", forms=list(subset.external_forms)
            ),
            ClassifiedRefusal(
                reason="unapproved_function",
                forms=[
                    "any function the dialect does not define and "
                    "guards.approved_functions does not list"
                ],
            ),
        ],
        uncovered=list(_UNCOVERED),
    )


def _guarded_subset_verdict(
    sql: str,
    *,
    node: str,
    dialect: str,
    approved_functions: frozenset[str] | set[str] | None,
) -> StatementVerdict:
    import sqlglot
    from sqlglot import expressions as exp

    from .sql_guard import (
        _ALLOWED_ROOTS,
        _FORBIDDEN,
        RefusalReason,
        classify_refusal,
        leading_keyword_refusal,
    )

    def refused(reason: RefusalReason, detail: str) -> StatementVerdict:
        return StatementVerdict(
            node=node, allowed=False, reason=reason.value, detail=detail
        )

    try:
        statements = [s for s in sqlglot.parse(sql, read=dialect) if s is not None]
    except Exception as exc:
        return refused(
            leading_keyword_refusal(sql) or RefusalReason.NOT_A_QUERY,
            f"could not be parsed, so it could not be adjudicated: {exc}",
        )
    if len(statements) != 1:
        return refused(
            leading_keyword_refusal(sql) or RefusalReason.MULTI_STATEMENT,
            f"expected exactly one statement, parsed {len(statements)}",
        )

    root = statements[0]
    queries = tuple(c for c in _ALLOWED_ROOTS if c not in (exp.Describe, exp.Pragma))
    if not isinstance(root, queries):
        reason = classify_refusal(root)
        return refused(
            reason,
            f"only a query may run in the guarded subset, and this is {reason.value}",
        )
    forbidden = next(root.find_all(*_FORBIDDEN), None) if _FORBIDDEN else None
    if forbidden is not None:
        return refused(
            classify_refusal(forbidden),
            f"write/DDL statement is not allowed: {type(forbidden).__name__}",
        )
    dynamic = _dynamic_sql(root, dialect, exp)
    if dynamic is not None:
        return refused(
            RefusalReason.DYNAMIC_SQL,
            f"{dynamic}, so what would run cannot be read before it runs",
        )
    external = _external_access(root, dialect, exp)
    if external is not None:
        return refused(
            RefusalReason.EXTERNAL_ACCESS,
            f"{external} reaches outside the warehouse's own relations, which "
            "the guarded subset does not allow and no allowlist lifts",
        )
    unapproved = _unapproved_functions(root, approved_functions, exp)
    if unapproved:
        return _unapproved_function_verdict(node, unapproved)
    return StatementVerdict(node=node, allowed=True)
